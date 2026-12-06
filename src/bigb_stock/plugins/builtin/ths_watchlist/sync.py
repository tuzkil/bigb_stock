"""同花顺云端自选股单向只读同步与软停用保护服务（bigb_stock.plugins.builtin.ths_watchlist.sync）。

所属层级：内置业务集成同步层（操作第三层 PostgreSQL 业务库与 ``manual_watch.json`` 导出）。
核心安全与数据保护红线：
1. **静态加密与零泄露**：Cookie 经 ``BIGB_ENCRYPTION_KEY`` 派生的 Fernet 密钥对称加密后存入
   ``ths_sync_state``；``get_status()``、日志与报错信息严禁泄露明文或密文 Cookie；
2. **单向软停用保护**：当用户在同花顺 App 移出自选时，本服务**仅**将 ``source='ths'`` 的本地记录
   软停用（``enabled=False, ths_removed=True``），绝不物理删除，绝不覆盖本地积累的
   ``user_note``、买卖/止损价位或 ``stock_profiles`` 个股档案；
3. **来源严格隔离**：人工/微信/AI 创建的自选（``source != 'ths'``）永远不被同花顺同步覆盖或停用；
4. **过期优雅降级**：Cookie 失效时仅将同步状态切为 ``expired`` 并推送提醒，完整保留现有全部本地监控条目；
5. **盯盘联动**：同步完成后按需重新导出 ``workspace/manual_watch.json``，触发 ``bigb-monitor`` 秒级热重载。
"""

from __future__ import annotations

import base64
import hashlib
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from cryptography.fernet import Fernet, InvalidToken
from loguru import logger

from bigb_stock.core.config import redact_secrets, register_secret
from bigb_stock.core.contracts import AlertMessage
from bigb_stock.core.notifier import NotificationRouter
from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.plugins.builtin.ths_watchlist.client import (
    ThsAuthExpiredError,
    ThsClientError,
    ThsCloudClient,
)
from bigb_stock.storage_pg.exporter import export_manual_watch_json
from bigb_stock.storage_pg.repo import BigBRepository

DEFAULT_THS_GROUP = "同花顺自选"


def _derive_fernet_key(secret: str) -> bytes:
    """将任意密钥字符串规整为合法的 32 字节 urlsafe-base64 Fernet 密钥。

    说明：若输入本身已是标准 Fernet 密钥（urlsafe-base64 解码后恰为 32 字节）则直接使用；
    否则对其做 SHA-256 摘要后再编码为 32 字节 Fernet 密钥，兼容任意口令格式配置。
    """
    raw = secret.strip().encode("utf-8")
    if not raw:
        raise ValueError("encryption key must not be empty")
    try:
        decoded = base64.urlsafe_b64decode(raw)
        if len(decoded) == 32:
            return raw
    except Exception:
        pass
    return base64.urlsafe_b64encode(hashlib.sha256(raw).digest())


def resolve_ths_encryption_key(explicit_key: str | None = None) -> str:
    """按优先级解析 Cookie 加密密钥并自动注册至全局日志脱敏器。

    查找顺序：显式入参 ``explicit_key`` > ``BIGB_ENCRYPTION_KEY`` > ``BIGB_COOKIE_ENC_KEY``
    > ``BIGB_API_JWT_SECRET`` > ``BIGB_WEB_AUTH_SECRET``；全部缺失时返回空字符串。
    """
    if explicit_key and explicit_key.strip():
        register_secret(explicit_key)
        return explicit_key.strip()
    for env_name in (
        "BIGB_ENCRYPTION_KEY",
        "BIGB_COOKIE_ENC_KEY",
        "BIGB_API_JWT_SECRET",
        "BIGB_WEB_AUTH_SECRET",
    ):
        val = os.getenv(env_name, "").strip()
        if val:
            register_secret(val)
            return val
    return ""


def encrypt_cookie(raw_cookie: str, encryption_key: str) -> str:
    """使用 Fernet 对称加密同花顺明文 Cookie，返回可安全入库的 ASCII 密文字符串。"""
    cookie = (raw_cookie or "").strip()
    if not cookie:
        raise ValueError("raw_cookie must not be empty")
    register_secret(cookie)
    fernet = Fernet(_derive_fernet_key(encryption_key))
    return fernet.encrypt(cookie.encode("utf-8")).decode("ascii")


def decrypt_cookie(cookie_encrypted: str, encryption_key: str) -> str:
    """解密库中存储的同花顺 Cookie 密文并立即注册明文脱敏；密钥变更或密文损坏时抛出 ``ThsAuthExpiredError``。"""
    if not cookie_encrypted:
        raise ThsAuthExpiredError("no encrypted cookie stored")
    fernet = Fernet(_derive_fernet_key(encryption_key))
    try:
        plain = fernet.decrypt(cookie_encrypted.encode("ascii")).decode("utf-8")
    except InvalidToken as exc:
        raise ThsAuthExpiredError("failed to decrypt stored Tonghuashun cookie") from exc
    register_secret(plain)
    return plain


class ThsWatchlistSyncService:
    """同花顺云端自选股单向只读同步服务（带软停用安全护栏）。

    安全承诺：
    - Cookie 落库前在 ``ths_sync_state`` 中使用 ``BIGB_ENCRYPTION_KEY`` 执行 Fernet 加密；
    - ``get_status()`` 与日志永不返回或输出明文/密文 Cookie；
    - 云端移出自选时仅对 ``source='ths'`` 记录执行软停用（``enabled=False, ths_removed=True``），
      绝不删除或覆盖用户的 ``user_note``、自定义买卖价位或 ``stock_profiles``；
    - ``source != 'ths'``（人工 / 微信 / AI）条目完全不受影响；
    - Cookie 过期自动将状态流转为 ``expired`` 并推送 ``error`` 告警通知。
    """

    def __init__(
        self,
        repo: BigBRepository,
        *,
        client: ThsCloudClient | None = None,
        notifier: NotificationRouter | None = None,
        manual_watch_path: str | Path | None = None,
        encryption_key: str | None = None,
        default_group: str = DEFAULT_THS_GROUP,
    ) -> None:
        """初始化同花顺单向同步服务。

        参数:
            repo: 第三层 PostgreSQL 业务仓储实例。
            client: 可选同花顺云端 HTTP 客户端（便于测试注入离线桩）。
            notifier: 可选通知路由器，用于在 Cookie 过期时推送运维提醒。
            manual_watch_path: 可选 ``workspace/manual_watch.json`` 导出路径；配置后同步成功会自动刷新导出文件。
            encryption_key: 可选显式加密密钥，未传时从环境变量解析。
            default_group: 远端未带分组名时的默认分组。
        """
        self.repo = repo
        self.client = client or ThsCloudClient(default_group=default_group)
        self.notifier = notifier
        self.manual_watch_path = Path(manual_watch_path) if manual_watch_path is not None else None
        self._explicit_key = encryption_key
        self.default_group = default_group

    def _require_encryption_key(self) -> str:
        """获取有效加密密钥，若环境变量与入参均未配置则抛出明确提示。"""
        key = resolve_ths_encryption_key(self._explicit_key)
        if not key:
            raise ValueError(
                "BIGB_ENCRYPTION_KEY (or BIGB_COOKIE_ENC_KEY) must be configured for Tonghuashun cookie encryption"
            )
        return key

    def save_cookie(self, raw_cookie: str) -> dict[str, Any]:
        """加密并持久化同花顺 Cookie 至 ``ths_sync_state``，同时将同步状态重置为 ``active``。"""
        key = self._require_encryption_key()
        encrypted = encrypt_cookie(raw_cookie, key)
        self.repo.upsert_ths_sync_state(
            cookie_encrypted=encrypted,
            status="active",
            last_error="",
        )
        return self.get_status()

    def get_status(self) -> dict[str, Any]:
        """返回面向前端与 CLI 的安全状态摘要（严禁暴露明文或密文 Cookie）。"""
        state = self.repo.get_ths_sync_state()
        if state is None:
            return {
                "configured": False,
                "has_cookie": False,
                "status": "unconfigured",
                "last_sync_at": "",
                "last_error": "",
                "synced_count": 0,
                "updated_at": "",
            }
        return state.public_dict()

    def _notify_cookie_expired(self, reason: str) -> None:
        """经脱敏后向外部通知通道推送 Cookie 过期提醒，引导用户在 Web 运维页续期。"""
        safe_reason = redact_secrets(reason)
        if self.notifier is not None:
            self.notifier.dispatch(
                AlertMessage(
                    level="error",
                    title="同花顺云端自选同步 Cookie 已过期",
                    body=(
                        f"同花顺自选单向同步鉴权失效（{safe_reason}）。"
                        "请在 Web 看板【系统与运维】页重新更新 Cookie；"
                        "期间已完整保留全部本地自选、备注与价位，未做任何删除。"
                    ),
                )
            )

    def sync_once(self, *, raw_cookie: str | None = None) -> dict[str, Any]:
        """执行一次幂等的同花顺云端自选单向只读拉取与本地软停用同步。

        执行流程：
        1. 解析明文 Cookie（优先使用临时传入的 ``raw_cookie``，否则解密 ``ths_sync_state``）；
        2. 拉取云端自选并区分处理鉴权过期（置 ``expired`` + 发告警）与瞬时错误（置 ``error``）；
        3. 对远端代码执行 ``SymbolNormalizer`` 规范化并校验其存在于本地 ``stock_dim`` 股票维表（防止非 A 股/无效代码污染外键）；
        4. 新增缺失条目或重新激活此前软停用的 ``source='ths'`` 条目（不覆写备注与价位）；
        5. 对云端已移出的 ``source='ths'`` 条目执行软停用（``enabled=False, ths_removed=True``）；
        6. 若配置了 ``manual_watch_path`` 则立即原子导出 ``manual_watch.json`` 联动 ``bigb-monitor`` 热重载。
        """
        cookie_plain = (raw_cookie or "").strip()
        if cookie_plain:
            register_secret(cookie_plain)
        else:
            state = self.repo.get_ths_sync_state()
            if state is None or not state.cookie_encrypted:
                return {
                    "ok": False,
                    "status": "unconfigured",
                    "error": "Tonghuashun cookie not configured",
                    "synced_count": 0,
                    "added": [],
                    "reactivated": [],
                    "soft_disabled": [],
                    "skipped": [],
                    "exported_path": None,
                }
            try:
                key = self._require_encryption_key()
                cookie_plain = decrypt_cookie(state.cookie_encrypted, key)
            except ThsAuthExpiredError as exc:
                safe_err = redact_secrets(str(exc))
                self.repo.upsert_ths_sync_state(status="expired", last_error=safe_err)
                self._notify_cookie_expired(safe_err)
                return {
                    "ok": False,
                    "status": "expired",
                    "error": safe_err,
                    "synced_count": 0,
                    "added": [],
                    "reactivated": [],
                    "soft_disabled": [],
                    "skipped": [],
                    "exported_path": None,
                }

        try:
            remote_stocks = self.client.fetch_watchlist(cookie_plain)
        except ThsAuthExpiredError as exc:
            safe_err = redact_secrets(str(exc))
            logger.warning(f"Tonghuashun cookie expired: {safe_err}")
            self.repo.upsert_ths_sync_state(status="expired", last_error=safe_err)
            self._notify_cookie_expired(safe_err)
            return {
                "ok": False,
                "status": "expired",
                "error": safe_err,
                "synced_count": 0,
                "added": [],
                "reactivated": [],
                "soft_disabled": [],
                "skipped": [],
                "exported_path": None,
            }
        except ThsClientError as exc:
            safe_err = redact_secrets(str(exc))
            logger.warning(f"Tonghuashun sync transient error: {safe_err}")
            self.repo.upsert_ths_sync_state(status="error", last_error=safe_err)
            return {
                "ok": False,
                "status": "error",
                "error": safe_err,
                "synced_count": 0,
                "added": [],
                "reactivated": [],
                "soft_disabled": [],
                "skipped": [],
                "exported_path": None,
            }

        # 规范化远端代码并过滤未收录于本地 stock_dim 股票维表的标的（如港美股/板块指数），避免违反数据库外键
        remote_keys: dict[tuple[str, str], str] = {}
        skipped: list[str] = []
        for entry in remote_stocks:
            try:
                sym = SymbolNormalizer.normalize(entry.raw_code, asset_type="stock")
            except ValueError:
                skipped.append(entry.raw_code)
                continue
            if self.repo.get_stock_dim(sym.code, sym.exchange) is None:
                skipped.append(sym.full_code)
                continue
            remote_keys[(sym.code, sym.exchange)] = entry.group_name or self.default_group

        added: list[str] = []
        reactivated: list[str] = []
        soft_disabled: list[str] = []

        # 1. 新增云端自选，或重新启用此前被软停用的同花顺来源条目（仅局部 patch 状态字段，绝不覆写备注与价位）
        for (code, exch), grp in sorted(remote_keys.items()):
            existing = self.repo.get_watch_item(code, exch)
            full_code = f"{code}.{exch}"
            if existing is None:
                self.repo.upsert_watch_item(
                    {
                        "code": code,
                        "exchange": exch,
                        "group_name": grp,
                        "source": "ths",
                        "enabled": True,
                        "ths_removed": False,
                    },
                    actor="ths",
                )
                added.append(full_code)
            elif existing.source == "ths" and (not existing.enabled or existing.ths_removed):
                # 仅恢复启用标记与移除标记，完整保留用户历史填写的买卖价位与备注
                self.repo.patch_watch_item(
                    code,
                    exch,
                    {"enabled": True, "ths_removed": False},
                    actor="ths",
                )
                reactivated.append(full_code)

        # 2. 单向软停用保护：仅对云端已移出的 source='ths' 条目置 enabled=False & ths_removed=True，
        #    绝不物理删除、绝不触碰 manual/wechat/ai 来源条目，也绝不清空 user_note / 价位 / stock_profiles
        for item in self.repo.list_watch_items(enabled_only=False):
            if item.source != "ths":
                continue
            if (item.code, item.exchange) not in remote_keys:
                if item.enabled or not item.ths_removed:
                    self.repo.patch_watch_item(
                        item.code,
                        item.exchange,
                        {"enabled": False, "ths_removed": True},
                        actor="ths",
                    )
                    soft_disabled.append(item.full_code)

        # 同步落库后立即重新导出 manual_watch.json，使 bigb-monitor 按 mtime 无重启热感知变更
        exported_path: str | None = None
        if self.manual_watch_path is not None:
            exp = export_manual_watch_json(self.repo, self.manual_watch_path)
            exported_path = str(exp["path"])

        self.repo.upsert_ths_sync_state(
            status="active",
            last_sync_at=datetime.now(UTC),
            last_error="",
            synced_count=len(remote_keys),
        )
        return {
            "ok": True,
            "status": "active",
            "error": None,
            "synced_count": len(remote_keys),
            "added": added,
            "reactivated": reactivated,
            "soft_disabled": soft_disabled,
            "skipped": skipped,
            "exported_path": exported_path,
        }


def run_ths_poc(
    raw_cookie: str,
    *,
    client: ThsCloudClient | None = None,
) -> dict[str, Any]:
    """同花顺云端自选只读连通性 PoC 验证函数（对应 CLI：``bigb ths poc``，不写入数据库）。

    参数:
        raw_cookie: 待验证的同花顺个人 Cookie（入口自动脱敏注册，异常信息均经 ``redact_secrets`` 清洗）。
        client: 可选注入的 ``ThsCloudClient`` 测试桩。

    返回:
        包含连通状态、规范化后自选清单 ``normalized`` 与无法识别代码 ``skipped`` 的诊断字典。
    """
    cookie = (raw_cookie or "").strip()
    if not cookie:
        return {
            "ok": False,
            "status": "unconfigured",
            "count": 0,
            "normalized": [],
            "skipped": [],
            "error": "empty cookie",
        }
    register_secret(cookie)
    cli = client or ThsCloudClient()
    try:
        items = cli.fetch_watchlist(cookie)
    except ThsAuthExpiredError as exc:
        return {
            "ok": False,
            "status": "expired",
            "count": 0,
            "normalized": [],
            "skipped": [],
            "error": redact_secrets(str(exc)),
        }
    except Exception as exc:
        return {
            "ok": False,
            "status": "error",
            "count": 0,
            "normalized": [],
            "skipped": [],
            "error": redact_secrets(str(exc)),
        }

    normalized: list[dict[str, Any]] = []
    skipped: list[str] = []
    for it in items:
        try:
            sym = SymbolNormalizer.normalize(it.raw_code, asset_type="stock")
            normalized.append(
                {
                    "code": sym.code,
                    "exchange": sym.exchange,
                    "full_code": sym.full_code,
                    "name": it.name,
                    "group_name": it.group_name,
                }
            )
        except ValueError:
            skipped.append(it.raw_code)

    return {
        "ok": True,
        "status": "active",
        "count": len(normalized),
        "normalized": normalized,
        "skipped": skipped,
        "error": None,
    }
