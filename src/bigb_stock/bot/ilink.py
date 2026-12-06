"""微信官方 ClawBot iLink HTTP 轻客户端、Fernet 凭证加密存储与告警推送通道模块。

架构定位与核心流程：
1. **凭证加密存储（`ILinkCredentialStore`）**：
   - 使用 `cryptography.fernet.Fernet`（AES-128-CBC + HMAC-SHA256 认证加密）将 `bot_token`、`bot_id`、
     `user_id`、`sync_cursor` 加密落盘至 `$BIGB_HOME/workspace/ilink_credentials.enc`。
   - 通过临时文件 `chmod 0600` + `os.replace` 原子替换落盘，防止进程崩溃损坏密文或权限过宽。
   - 所有加载或新获取的 `bot_token` 与主密钥均注册到 `register_secret`，确保全链路日志零明文泄露。
2. **扫码登录与长轮询（`ILinkClient`）**：
   - `get_bot_qrcode` 申请登录二维码 → `poll_qrcode_status` 轮询扫码确认，一旦 `confirmed` 自动加密持久化凭证。
   - `get_updates` 携带 `get_updates_buf` 游标长轮询拉取入站消息，每次游标推进后自动持久化防止重启重放。
3. **图文消息发送与优雅降级（`send_message`）**：
   - 有附图时按「申请上传票据 `getuploadurl` → HTTP PUT 二进制图 → 发送图片消息」三步发图；
   - 若图片上传或发图任一环节失败，自动标记 `degraded_to_text=True` 并附加降级提示继续发送纯文本正文，确保交易提醒必达。
4. **通道适配与 PoC 验收**：提供 `WeChatBotChannel`（对接盘中监控/复盘通知系统）与 `run_ilink_poc` 端到端验收函数。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import random
import tempfile
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import padding as sym_padding
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from loguru import logger

from bigb_stock.bot.qr_render import render_qr_svg_data_uri
from bigb_stock.core.config import AppConfig, load_secrets_env, register_secret
from bigb_stock.core.contracts import AlertMessage

# 微信 ClawBot iLink 官方默认网关、协议版本（2.1.3 -> 0x00020103 = 131331）与 C2C 媒体 CDN 基址（国内直连）
DEFAULT_ILINK_BASE_URL = "https://ilinkai.weixin.qq.com"
DEFAULT_ILINK_CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"
ILINK_CHANNEL_VERSION = "2.1.3"
ILINK_CLIENT_VERSION_CODE = str((2 << 16) | (1 << 8) | 3)  # "131331"
# 加密凭证在 workspace 目录下的默认文件名
DEFAULT_CREDENTIALS_FILENAME = "ilink_credentials.enc"


def _derive_fernet_key(secret: str) -> bytes:
    """将任意密钥规范化为合法 32 字节 URL-safe base64 Fernet Key。

    说明:
        若调用方已提供标准 Fernet 密钥（解码后恰好 32 字节），则原样保留；
        否则对其做 SHA-256 摘要再做 URL-safe base64 编码，确保任意长度口令均可用于 Fernet 加解密。
    """
    raw = secret.strip().encode("utf-8")
    try:
        decoded = base64.urlsafe_b64decode(raw)
        if len(decoded) == 32:
            return raw
    except Exception:
        pass
    return base64.urlsafe_b64encode(hashlib.sha256(raw).digest())


def resolve_encryption_key(cfg: AppConfig | None = None, *, explicit_key: str | None = None) -> str:
    """按优先级解析 iLink 凭证本地加密主密钥并自动注册至全局脱敏器。

    回退顺序:
        1. `explicit_key` 显式传参；
        2. 环境变量 `BIGB_ENCRYPTION_KEY`；
        3. `$BIGB_HOME/config/secrets.env` 或环境变量中的 `BIGB_ENCRYPTION_KEY` / `BIGB_COOKIE_ENC_KEY` /
           `BIGB_API_JWT_SECRET` / `BIGB_WEB_AUTH_SECRET`；
        4. `AppConfig` 缓存的旧版加密键回退字段。
    """
    if explicit_key and explicit_key.strip():
        register_secret(explicit_key)
        return explicit_key.strip()
    env_k = os.getenv("BIGB_ENCRYPTION_KEY", "").strip()
    if env_k:
        register_secret(env_k)
        return env_k
    if cfg is not None:
        secrets = load_secrets_env(home=cfg.bigb_home)
        for key_name in ("BIGB_ENCRYPTION_KEY", "BIGB_COOKIE_ENC_KEY", "BIGB_API_JWT_SECRET", "BIGB_WEB_AUTH_SECRET"):
            val = (os.getenv(key_name) or secrets.get(key_name) or "").strip()
            if val:
                register_secret(val)
                return val
        if cfg.cookie_enc_key:
            return cfg.cookie_enc_key
        if cfg.web_auth_secret:
            return cfg.web_auth_secret
    fallback = os.getenv("BIGB_COOKIE_ENC_KEY", "").strip() or os.getenv("BIGB_API_JWT_SECRET", "").strip()
    if fallback:
        register_secret(fallback)
    return fallback


@dataclass(slots=True)
class ILinkCredential:
    """微信 iLink 会话凭证数据对象，承载鉴权 Token、绑定账号及长轮询游标。"""

    bot_token: str = ""
    bot_id: str = ""
    user_id: str = ""
    base_url: str = DEFAULT_ILINK_BASE_URL
    sync_cursor: str = ""
    last_context_token: str = ""
    updated_at: str = ""

    @property
    def is_valid(self) -> bool:
        """判断是否已持有非空 `bot_token`（即已完成扫码绑定）。"""
        return bool(self.bot_token.strip())

    def public_summary(self) -> dict[str, Any]:
        """返回可安全暴露给前端/API 的脱敏连接状态摘要（严禁包含 `bot_token` 明文）。"""
        return {
            "connected": self.is_valid,
            "bound": self.is_valid,
            "has_token": self.is_valid,
            "has_context_token": bool(self.last_context_token.strip()),
            "bot_id": self.bot_id,
            "user_id": self.user_id,
            "account_id": self.user_id or self.bot_id,
            "base_url": self.base_url,
            "updated_at": self.updated_at,
        }


class ILinkCredentialStore:
    """使用 cryptography.fernet 加密落盘微信 iLink 凭证（0600 权限，原子替换）。"""

    def __init__(self, path: str | Path, *, encryption_key: str) -> None:
        """初始化加密存储路径与 Fernet 引擎；缺失加密主密钥时直接报错拒绝明文降级。"""
        self.path = Path(path)
        if not encryption_key or not encryption_key.strip():
            raise ValueError("encryption_key is required for ILinkCredentialStore (set BIGB_ENCRYPTION_KEY)")
        self._fernet = Fernet(_derive_fernet_key(encryption_key))

    def save(self, cred: ILinkCredential) -> Path:
        """将凭证 JSON 用 Fernet 加密后经同目录临时文件 `0600` 权限原子替换落盘。"""
        if cred.bot_token:
            register_secret(cred.bot_token)
        payload = asdict(cred)
        payload["updated_at"] = cred.updated_at or datetime.now(UTC).isoformat()
        token_bytes = self._fernet.encrypt(json.dumps(payload, ensure_ascii=False).encode("utf-8"))

        # 先写同目录临时文件并收紧至 0600，再 os.replace 原子覆盖，防止半写入文件与权限窗口泄露
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".ilink_cred.", suffix=".tmp", dir=str(self.path.parent))
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(token_bytes)
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, self.path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise
        return self.path

    def load(self) -> ILinkCredential | None:
        """读取并解密本地凭证文件；文件不存在、密文损坏或密钥不匹配时记录告警并返回 `None`。"""
        if not self.path.exists():
            return None
        try:
            raw = self.path.read_bytes()
            decrypted = self._fernet.decrypt(raw)
            data = json.loads(decrypted.decode("utf-8"))
            cred = ILinkCredential(
                bot_token=str(data.get("bot_token") or ""),
                bot_id=str(data.get("bot_id") or ""),
                user_id=str(data.get("user_id") or ""),
                base_url=str(data.get("base_url") or DEFAULT_ILINK_BASE_URL),
                sync_cursor=str(data.get("sync_cursor") or ""),
                last_context_token=str(data.get("last_context_token") or ""),
                updated_at=str(data.get("updated_at") or ""),
            )
            if cred.bot_token:
                register_secret(cred.bot_token)
            return cred
        except (InvalidToken, ValueError, OSError) as exc:
            logger.warning(f"解密 iLink 凭证失败 ({self.path}): {exc}")
            return None

    def clear(self) -> None:
        """删除本地加密凭证文件（用于主动解绑或重置授权）。"""
        if self.path.exists():
            self.path.unlink()


@dataclass(frozen=True, slots=True)
class QRCodeSession:
    """扫码登录会话信息：包含轮询句柄 `qrcode`、二维码内容、离线 SVG 图与过期秒数。"""

    qrcode: str
    qrcode_img_content: str
    expires_in: int = 300
    status: str = "wait"

    def to_dict(self) -> dict[str, Any]:
        """转换为可 JSON 序列化的字典返回给前端渲染可扫描二维码图像。"""
        d = asdict(self)
        content = (self.qrcode_img_content or "").strip()
        if content.startswith("data:image/"):
            d["qrcode_svg_data_uri"] = content
        elif content:
            try:
                d["qrcode_svg_data_uri"] = render_qr_svg_data_uri(content)
            except Exception:
                d["qrcode_svg_data_uri"] = ""
        else:
            d["qrcode_svg_data_uri"] = ""
        return d


@dataclass(frozen=True, slots=True)
class QRCodeStatus:
    """二维码授权轮询结果（状态机：wait -> scaned/scanned -> confirmed | expired）。"""

    status: str  # wait | scaned | scanned | confirmed | expired
    bot_token: str = ""
    bot_id: str = ""
    user_id: str = ""
    base_url: str = DEFAULT_ILINK_BASE_URL

    def public_dict(self) -> dict[str, Any]:
        """返回给 API / 前端的脱敏轮询结果（不回传敏感 `bot_token`）。"""
        return {
            "status": self.status,
            "connected": self.status == "confirmed" and bool(self.bot_token),
            "bot_id": self.bot_id,
            "user_id": self.user_id,
            "base_url": self.base_url,
        }


@dataclass(frozen=True, slots=True)
class InboundMessage:
    """标准化后的微信入站用户消息对象。"""

    msg_id: str
    from_user_id: str
    text: str
    context_token: str = ""
    create_time: int = 0
    raw: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        """序列化核心消息字段（省略原始网关大字典 `raw`）。"""
        return {
            "msg_id": self.msg_id,
            "from_user_id": self.from_user_id,
            "text": self.text,
            "context_token": self.context_token,
            "create_time": self.create_time,
        }


@dataclass(frozen=True, slots=True)
class UpdatesResult:
    """单次长轮询 `getupdates` 返回结果：消息列表与下一轮同步游标。"""

    messages: list[InboundMessage]
    next_cursor: str
    raw: dict[str, Any]


@dataclass(frozen=True, slots=True)
class UploadTicket:
    """微信媒体上传预签名票据（由 `getuploadurl` 下发，用于 PUT 上传和发图引用）。"""

    upload_url: str
    media_id: str
    file_key: str
    aes_key: str = ""
    raw: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class SendResult:
    """统一消息发送回执：明确记录图文投递结果与是否触发纯文本降级。"""

    ok: bool
    image_sent: bool = False
    text_sent: bool = False
    degraded_to_text: bool = False
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """转换为字典结构。"""
        return asdict(self)


class ILinkClient:
    """微信官方 ClawBot iLink HTTP 轻客户端（支持 httpx.Client 注入以实现 100% 离线测试）。"""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_ILINK_BASE_URL,
        bot_token: str = "",
        bot_id: str = "",
        user_id: str = "",
        credential_store: ILinkCredentialStore | None = None,
        http_client: httpx.Client | None = None,
        timeout_sec: float = 15.0,
    ) -> None:
        """初始化客户端：优先使用显式入参，缺省字段自动从本地加密 `credential_store` 回填。"""
        self._store = credential_store
        self._http_client = http_client
        self._timeout_sec = float(timeout_sec)

        loaded = credential_store.load() if credential_store is not None else None
        self.credential = ILinkCredential(
            bot_token=bot_token or (loaded.bot_token if loaded else ""),
            bot_id=bot_id or (loaded.bot_id if loaded else ""),
            user_id=user_id or (loaded.user_id if loaded else ""),
            base_url=(base_url or (loaded.base_url if loaded else DEFAULT_ILINK_BASE_URL)).rstrip("/"),
            sync_cursor=loaded.sync_cursor if loaded else "",
            last_context_token=loaded.last_context_token if loaded else "",
            updated_at=loaded.updated_at if loaded else "",
        )
        if self.credential.bot_token:
            register_secret(self.credential.bot_token)

    @classmethod
    def from_config(
        cls,
        cfg: AppConfig,
        *,
        encryption_key: str | None = None,
        http_client: httpx.Client | None = None,
    ) -> ILinkClient:
        """从 `AppConfig` 解析加密主密钥并构建带加密持久化存储的客户端实例。"""
        enc_key = resolve_encryption_key(cfg, explicit_key=encryption_key)
        store = (
            ILinkCredentialStore(cfg.workspace_dir / DEFAULT_CREDENTIALS_FILENAME, encryption_key=enc_key)
            if enc_key
            else None
        )
        return cls(credential_store=store, http_client=http_client)

    @property
    def base_url(self) -> str:
        """返回规范化后（无尾部斜杠）的 iLink 网关基址。"""
        return self.credential.base_url.rstrip("/")

    @property
    def is_authenticated(self) -> bool:
        """当前客户端是否持有有效登录凭证。"""
        return self.credential.is_valid

    def reload_credential(self) -> bool:
        """从本地加密凭证文件重新加载最新绑定态（用于 CLI 扫码后无需重启 API 即可热感知）。"""
        if self._store is None:
            return self.is_authenticated
        loaded = self._store.load()
        if loaded is not None and loaded.is_valid:
            self.credential = loaded
            return True
        return self.is_authenticated

    def status_dict(self) -> dict[str, Any]:
        """返回脱敏后的微信通道连接状态字典。"""
        return self.credential.public_summary()

    @staticmethod
    def _gen_wechat_uin() -> str:
        """按微信 iLink 协议生成随机 uint32 十进制字符串的 Base64（`X-WECHAT-UIN`）。"""
        val = str(random.randint(1, 0xFFFFFFFF)).encode("ascii")
        return base64.b64encode(val).decode("ascii")

    def _headers(self, *, authenticated: bool = True) -> dict[str, str]:
        """构造微信官方 OpenClaw iLink 协议头（含 `iLink-App-Id`、`iLink-App-ClientVersion`、`X-WECHAT-UIN`）。"""
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": f"openclaw-weixin/{ILINK_CHANNEL_VERSION}",
            "iLink-App-Id": "bot",
            "iLink-App-ClientVersion": ILINK_CLIENT_VERSION_CODE,
            "X-WECHAT-UIN": self._gen_wechat_uin(),
        }
        if authenticated and self.credential.bot_token:
            headers["AuthorizationType"] = "ilink_bot_token"
            headers["Authorization"] = f"Bearer {self.credential.bot_token}"
        return headers

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        authenticated: bool = True,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        """统一执行 JSON HTTP 请求并校验顶层响应为字典对象（支持复用外部注入的 `httpx.Client`）。"""
        url = path if path.startswith("http") else f"{self.base_url}/{path.lstrip('/')}"
        for attempt in range(2):
            client = self._http_client or httpx.Client(timeout=timeout_sec or self._timeout_sec)
            close_after = self._http_client is None
            try:
                resp = client.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    headers=self._headers(authenticated=authenticated),
                    timeout=timeout_sec or self._timeout_sec,
                )
                resp.raise_for_status()
                data = resp.json()
                if not isinstance(data, dict):
                    raise RuntimeError(f"iLink unexpected non-object response: {type(data).__name__}")
                return data
            except (httpx.ConnectError, httpx.ReadError, httpx.RemoteProtocolError) as exc:
                if attempt == 0 and self._http_client is None:
                    logger.debug(f"iLink HTTP transient error on {path}, retrying once: {exc}")
                    time.sleep(0.4)
                    continue
                raise
            finally:
                if close_after:
                    client.close()
        raise RuntimeError(f"iLink request failed after retry: {path}")

    def _persist_credential(self) -> None:
        """更新凭证时间戳并加密落盘（仅当配置了加密存储且 `bot_token` 非空时执行）。"""
        self.credential.updated_at = datetime.now(UTC).isoformat()
        if self._store is not None and self.credential.bot_token:
            self._store.save(self.credential)

    # ------------------------------------------------------------------
    # 二维码扫码授权与长轮询拉取消息
    # ------------------------------------------------------------------

    def get_bot_qrcode(self, *, bot_type: str = "3") -> QRCodeSession:
        """向 iLink 网关申请一张新的扫码登录二维码会话（无需鉴权）。"""
        data = self._request_json(
            "GET",
            "/ilink/bot/get_bot_qrcode",
            params={"bot_type": bot_type},
            authenticated=False,
        )
        return QRCodeSession(
            qrcode=str(data.get("qrcode") or ""),
            qrcode_img_content=str(data.get("qrcode_img_content") or data.get("qrcode_url") or ""),
            expires_in=int(data.get("expires_in") or 300),
            status=str(data.get("status") or "wait"),
        )

    def poll_qrcode_status(self, qrcode: str, *, timeout_sec: float = 35.0) -> QRCodeStatus:
        """长轮询二维码扫码状态；超时按 `wait` 平滑返回，用户确认授权后立刻脱敏并加密落盘 `bot_token`。"""
        try:
            data = self._request_json(
                "GET",
                "/ilink/bot/get_qrcode_status",
                params={"qrcode": qrcode},
                authenticated=False,
                timeout_sec=timeout_sec,
            )
        except httpx.TimeoutException:
            return QRCodeStatus(status="wait", base_url=self.base_url)
        st = str(data.get("status") or "wait").strip().lower()
        tok = str(data.get("bot_token") or "")
        bid = str(data.get("ilink_bot_id") or data.get("bot_id") or "")
        uid = str(data.get("ilink_user_id") or data.get("user_id") or "")
        burl = str(data.get("baseurl") or data.get("base_url") or self.base_url).rstrip("/")

        # 授权确认后同步更新内存凭证、动态网关地址，并立即 Fernet 加密落盘
        if st == "confirmed" and tok:
            register_secret(tok)
            self.credential.bot_token = tok
            self.credential.bot_id = bid or self.credential.bot_id
            self.credential.user_id = uid or self.credential.user_id
            self.credential.base_url = burl or self.credential.base_url
            self._persist_credential()

        return QRCodeStatus(
            status=st,
            bot_token=tok,
            bot_id=bid,
            user_id=uid,
            base_url=burl,
        )

    def get_updates(
        self,
        *,
        cursor: str | None = None,
        timeout_sec: float = 35.0,
    ) -> UpdatesResult:
        """长轮询拉取新入站消息，并在同步游标前进时自动加密持久化以防重启后重复消费。"""
        eff_cursor = self.credential.sync_cursor if cursor is None else cursor
        try:
            data = self._request_json(
                "POST",
                "/ilink/bot/getupdates",
                json_body={"get_updates_buf": eff_cursor, "base_info": {"channel_version": ILINK_CHANNEL_VERSION}},
                authenticated=True,
                timeout_sec=timeout_sec,
            )
        except httpx.TimeoutException:
            # 长轮询空闲超时属正常心跳周期，静默返回空列表供下一轮无缝续连
            return UpdatesResult(messages=[], next_cursor=eff_cursor, raw={})
        next_cursor = str(data.get("get_updates_buf") or data.get("next_cursor") or eff_cursor)
        raw_msgs = data.get("msgs") if isinstance(data.get("msgs"), list) else data.get("messages")
        messages: list[InboundMessage] = []
        if isinstance(raw_msgs, list):
            for item in raw_msgs:
                if not isinstance(item, dict):
                    continue
                text = self._extract_inbound_text(item)
                from_uid = str(item.get("from_user_id") or item.get("sender_id") or "")
                ctx_tok = str(item.get("context_token") or "")
                mid = str(item.get("message_id") or item.get("msg_id") or uuid.uuid4().hex)
                ctime = int(item.get("create_time_ms") or item.get("create_time") or 0)
                messages.append(
                    InboundMessage(
                        msg_id=mid,
                        from_user_id=from_uid,
                        text=text,
                        context_token=ctx_tok,
                        create_time=ctime,
                        raw=item,
                    )
                )

        # 游标或最新 context_token 发生变化时加密落盘，确保重启不重复消费且主动推送可自动带上会话上下文
        latest_ctx = next((m.context_token for m in reversed(messages) if m.context_token), "")
        dirty = False
        if next_cursor and next_cursor != self.credential.sync_cursor:
            self.credential.sync_cursor = next_cursor
            dirty = True
        if latest_ctx and latest_ctx != self.credential.last_context_token:
            self.credential.last_context_token = latest_ctx
            dirty = True
        if dirty:
            self._persist_credential()

        return UpdatesResult(messages=messages, next_cursor=next_cursor, raw=data)

    @staticmethod
    def _extract_inbound_text(item: dict[str, Any]) -> str:
        """兼容多版本 iLink 入站结构（顶层 `text`、嵌套 `item_list[].text_item.text` 与回退 `content`）提取纯文本。"""
        if isinstance(item.get("text"), str):
            return item["text"].strip()
        item_list = item.get("item_list")
        if isinstance(item_list, list):
            parts: list[str] = []
            for part in item_list:
                if not isinstance(part, dict):
                    continue
                text_item = part.get("text_item")
                if isinstance(text_item, dict) and text_item.get("text"):
                    parts.append(str(text_item["text"]))
                elif isinstance(part.get("text"), str):
                    parts.append(part["text"])
            if parts:
                return "\n".join(parts).strip()
        return str(item.get("content") or "").strip()

    def send_typing(self, to_user_id: str, *, context_token: str = "", status: int = 1) -> bool:
        """向微信客户端发送「正在输入」状态提示（弱依赖辅助交互，失败仅记 debug 日志不抛异常）。"""
        eff_ctx = context_token or self.credential.last_context_token
        try:
            self._request_json(
                "POST",
                "/ilink/bot/sendtyping",
                json_body={
                    "ilink_user_id": to_user_id,
                    "context_token": eff_ctx,
                    "status": int(status),
                    "base_info": {"channel_version": ILINK_CHANNEL_VERSION},
                },
                authenticated=True,
            )
            return True
        except Exception as exc:
            logger.debug(f"iLink send_typing skipped: {exc}")
            return False

    # ------------------------------------------------------------------
    # 媒体上传与图文消息发送（含图片失败自动纯文本降级机制）
    # ------------------------------------------------------------------

    @staticmethod
    def _aes_ecb_pkcs7_encrypt(plaintext: bytes, key_bytes: bytes) -> bytes:
        """按微信 iLink C2C 媒体协议执行 AES-128-ECB + PKCS7 加密。"""
        padder = sym_padding.PKCS7(128).padder()
        padded = padder.update(plaintext) + padder.finalize()
        cipher = Cipher(algorithms.AES(key_bytes), modes.ECB())
        encryptor = cipher.encryptor()
        return encryptor.update(padded) + encryptor.finalize()

    def get_upload_url(
        self,
        to_user_id: str,
        *,
        media_type: int = 1,
        file_size: int = 0,
        encrypted_size: int = 0,
        file_md5: str = "",
        aes_key_hex: str = "",
    ) -> UploadTicket:
        """向 iLink 申请媒体对象上传预签名 URL / `upload_param`（`media_type=1` 表示图片）。"""
        file_key = uuid.uuid4().hex
        eff_enc_size = int(encrypted_size) if encrypted_size > 0 else ((int(file_size) // 16) + 1) * 16
        data = self._request_json(
            "POST",
            "/ilink/bot/getuploadurl",
            json_body={
                "to_user_id": to_user_id,
                "media_type": int(media_type),
                "filekey": file_key,
                "rawsize": int(file_size),
                "filesize": eff_enc_size,
                "rawfilemd5": file_md5,
                "aeskey": aes_key_hex,
                "no_need_thumb": True,
                "base_info": {"channel_version": ILINK_CHANNEL_VERSION},
            },
            authenticated=True,
        )
        direct_url = str(data.get("upload_url") or data.get("upload_full_url") or "").strip()
        upload_param = str(data.get("upload_param") or "").strip()
        if not direct_url and not upload_param:
            raise RuntimeError(f"iLink get_upload_url missing upload_url/upload_param: {data}")
        resolved_url = (
            direct_url
            if direct_url
            else f"{DEFAULT_ILINK_CDN_BASE_URL}/upload?encrypted_query_param={quote(upload_param, safe='')}&filekey={quote(file_key, safe='')}"
        )
        return UploadTicket(
            upload_url=resolved_url,
            media_id=str(data.get("media_id") or upload_param or file_key),
            file_key=str(data.get("filekey") or file_key),
            aes_key=str(data.get("aeskey") or aes_key_hex),
            raw=data,
        )

    def upload_image_bytes(
        self,
        to_user_id: str,
        image_bytes: bytes,
        *,
        content_type: str = "image/png",
    ) -> UploadTicket:
        """计算图片 MD5、申请预签名票据并上传（兼容直连 PUT 与微信 C2C AES-128-ECB CDN POST）。"""
        if not image_bytes:
            raise ValueError("image_bytes must not be empty")
        md5_hex = hashlib.md5(image_bytes).hexdigest()  # noqa: S324
        aes_key_raw = os.urandom(16)
        aes_key_hex = aes_key_raw.hex()
        encrypted_bytes = self._aes_ecb_pkcs7_encrypt(image_bytes, aes_key_raw)

        ticket = self.get_upload_url(
            to_user_id,
            media_type=1,
            file_size=len(image_bytes),
            encrypted_size=len(encrypted_bytes),
            file_md5=md5_hex,
            aes_key_hex=aes_key_hex,
        )
        use_cdn_post = (
            "novac2c.cdn.weixin.qq.com" in ticket.upload_url
            or "encrypted_query_param=" in ticket.upload_url
            or (bool(ticket.raw.get("upload_param")) and not bool(ticket.raw.get("upload_url")))
        )
        client = self._http_client or httpx.Client(timeout=self._timeout_sec)
        close_after = self._http_client is None
        try:
            if use_cdn_post:
                resp = client.post(
                    ticket.upload_url,
                    content=encrypted_bytes,
                    headers={"Content-Type": "application/octet-stream"},
                    timeout=self._timeout_sec,
                )
                resp.raise_for_status()
                dl_param = str(resp.headers.get("x-encrypted-param") or ticket.media_id).strip()
                aes_key_b64 = base64.b64encode(aes_key_hex.encode("ascii")).decode("ascii")
                return UploadTicket(
                    upload_url=ticket.upload_url,
                    media_id=dl_param,
                    file_key=ticket.file_key,
                    aes_key=aes_key_b64,
                    raw={**ticket.raw, "mid_size": len(encrypted_bytes), "cdn_mode": True},
                )
            resp = client.put(
                ticket.upload_url,
                content=image_bytes,
                headers={"Content-Type": content_type},
                timeout=self._timeout_sec,
            )
            resp.raise_for_status()
            return ticket
        finally:
            if close_after:
                client.close()

    def send_text(self, to_user_id: str, text: str, *, context_token: str = "") -> dict[str, Any]:
        """发送纯文本微信消息（`item_list.type=1` 文本消息体）。"""
        eff_ctx = context_token or self.credential.last_context_token
        payload = {
            "msg": {
                "from_user_id": self.credential.bot_id,
                "to_user_id": to_user_id,
                "client_id": uuid.uuid4().hex,
                "message_type": 2,
                "message_state": 2,
                "context_token": eff_ctx,
                "item_list": [{"type": 1, "text_item": {"text": text}}],
            },
            "base_info": {"channel_version": ILINK_CHANNEL_VERSION},
        }
        return self._request_json("POST", "/ilink/bot/sendmessage", json_body=payload, authenticated=True)

    def _send_uploaded_image(self, to_user_id: str, ticket: UploadTicket, *, context_token: str = "") -> dict[str, Any]:
        """使用已上传完成的 `UploadTicket` 投递图片消息（`item_list.type=2` 图片消息体）。"""
        eff_ctx = context_token or self.credential.last_context_token
        media_obj: dict[str, Any] = {
            "encrypt_query_param": ticket.media_id,
            "aes_key": ticket.aes_key,
            "encrypt_type": 1,
        }
        img_item: dict[str, Any] = {
            "media": media_obj,
            "filekey": ticket.file_key,
        }
        if ticket.raw.get("mid_size"):
            img_item["mid_size"] = int(ticket.raw["mid_size"])
        payload = {
            "msg": {
                "from_user_id": self.credential.bot_id,
                "to_user_id": to_user_id,
                "client_id": uuid.uuid4().hex,
                "message_type": 2,
                "message_state": 2,
                "context_token": eff_ctx,
                "item_list": [{"type": 2, "image_item": img_item}],
            },
            "base_info": {"channel_version": ILINK_CHANNEL_VERSION},
        }
        return self._request_json("POST", "/ilink/bot/sendmessage", json_body=payload, authenticated=True)

    def send_message(
        self,
        to_user_id: str,
        *,
        text: str = "",
        image_bytes: bytes | None = None,
        image_path: str | Path | None = None,
        context_token: str = "",
    ) -> SendResult:
        """统一消息发送：有图时先上传发图（失败自动降级纯文本卡片），再发正文，保证关键信息必达。"""
        raw_img = image_bytes
        if raw_img is None and image_path is not None:
            p = Path(image_path)
            if p.exists():
                raw_img = p.read_bytes()

        image_sent = False
        degraded = False
        img_err: str | None = None

        # 1) 优先尝试上传并发送 K 线图；遇到网络或媒体网关异常时捕获并切入纯文本降级模式
        if raw_img:
            try:
                ticket = self.upload_image_bytes(to_user_id, raw_img)
                self._send_uploaded_image(to_user_id, ticket, context_token=context_token)
                image_sent = True
            except Exception as exc:
                img_err = str(exc)
                degraded = True
                logger.warning(f"iLink 图片发送失败，自动降级为纯文本卡片: {exc}")

        # 2) 若图片降级，则在正文顶部插入醒目提示，确保用户知悉缺图原因且数据不丢失
        final_text = text.strip()
        if degraded:
            notice = "[图表上传失败，已降级为纯文本输出]"
            final_text = f"{notice}\n{final_text}" if final_text else notice

        text_sent = False
        text_err: str | None = None
        if final_text:
            try:
                self.send_text(to_user_id, final_text, context_token=context_token)
                text_sent = True
            except Exception as exc:
                text_err = str(exc)
                logger.error(f"iLink 文本发送失败: {exc}")

        # 3) 判定最终可达性：只要无待发项失败（或图片降级后文本成功送达）即视为整体送达成功
        ok = (image_sent or not raw_img or degraded) and (text_sent or not final_text)
        if raw_img and not image_sent and not text_sent:
            ok = False
        return SendResult(
            ok=ok,
            image_sent=image_sent,
            text_sent=text_sent,
            degraded_to_text=degraded,
            error=text_err or (img_err if not ok else None),
        )


class WeChatBotChannel:
    """NotifierChannel 兼容的微信 ClawBot iLink 推送通道（支持图文发送与自动纯文本降级）。"""

    name = "wechat"

    def __init__(
        self,
        client: ILinkClient,
        *,
        default_user_id: str | None = None,
    ) -> None:
        """绑定底层 `ILinkClient` 与可选默认推送接收人（未指定时回退使用已绑定的 `credential.user_id`）。"""
        self._client = client
        self._default_user_id = default_user_id

    @property
    def target_user_id(self) -> str:
        """解析实际接收告警推送的微信用户 ID。"""
        return (self._default_user_id or self._client.credential.user_id or "").strip()

    @property
    def enabled(self) -> bool:
        """通道是否就绪：需同时完成扫码鉴权且具备有效目标用户 ID。"""
        return bool(self._client.is_authenticated and self.target_user_id)

    def send(self, msg: AlertMessage) -> bool:
        """将系统统一 `AlertMessage` 组装为图文消息并通过 iLink 推送（最多附带首张存在的图片）。"""
        if not self.enabled:
            return False
        body_parts = [f"【{msg.title}】", msg.body]
        if msg.tv_url:
            body_parts.append(f"TradingView: {msg.tv_url}")
        text = "\n\n".join(part for part in body_parts if part)

        first_image: Path | None = None
        for raw_p in msg.image_paths:
            p = Path(raw_p)
            if p.exists():
                first_image = p
                break

        res = self._client.send_message(
            self.target_user_id,
            text=text,
            image_path=first_image,
        )
        return res.ok


def run_ilink_poc(
    client: ILinkClient,
    *,
    poll_timeout_sec: float = 120.0,
    poll_interval_sec: float = 2.0,
    test_image_bytes: bytes | None = None,
    wait_echo: bool = False,
    on_qrcode: Any | None = None,
) -> dict[str, Any]:
    """M3 iLink PoC 验证流程：扫码登录 → 发送测试文本 → 发送测试 K 线图 → 可选回声验收。

    返回:
        结构化验收报告字典，包含分项布尔指标与最终结论 `verdict`（`PASS` / `TEXT_ONLY` / `FAIL`）。
    """
    report: dict[str, Any] = {
        "qrcode_ok": False,
        "auth_ok": False,
        "text_send_ok": False,
        "image_send_ok": False,
        "degraded_to_text": False,
        "inbound_echo_ok": None,
        "verdict": "FAIL",
        "details": {},
    }

    # 阶段 1：若本地尚无有效凭证，申请二维码并循环轮询等待手机微信确认授权
    if not client.is_authenticated:
        qr = client.get_bot_qrcode()
        report["qrcode_ok"] = bool(qr.qrcode)
        report["details"]["qrcode"] = qr.to_dict()
        if on_qrcode is not None:
            on_qrcode(qr)

        deadline = time.monotonic() + max(1.0, poll_timeout_sec)
        while time.monotonic() < deadline:
            st = client.poll_qrcode_status(qr.qrcode)
            report["details"]["auth_status"] = st.public_dict()
            if st.status == "confirmed" and st.bot_token:
                report["auth_ok"] = True
                break
            if st.status == "expired":
                report["details"]["error"] = "QR code expired before confirmation"
                return report
            time.sleep(max(0.05, poll_interval_sec))
    else:
        report["qrcode_ok"] = True
        report["auth_ok"] = True

    if not report["auth_ok"]:
        report["details"]["error"] = "Timed out waiting for QR code confirmation"
        return report

    target_uid = client.credential.user_id
    if not target_uid:
        report["details"]["error"] = "Missing user_id after authentication"
        return report

    # 阶段 2：纯文本推送连通性验收
    txt_res = client.send_message(target_uid, text="bigb_stock M3 iLink PoC 文本推送验收 ✅")
    report["text_send_ok"] = txt_res.text_sent

    # 阶段 3：图片上传与图文发送验收（未传入自定义图时使用内置 1×1 合法 PNG 占位图）
    png_payload = test_image_bytes or base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8/5+hHgAHggJ/PchI7wAAAABJRU5ErkJggg=="
    )
    img_res = client.send_message(
        target_uid,
        text="bigb_stock M3 iLink PoC 图表推送验收",
        image_bytes=png_payload,
    )
    report["image_send_ok"] = img_res.image_sent
    report["degraded_to_text"] = img_res.degraded_to_text

    # 阶段 4（可选）：等待用户回复验证双向长轮询通道畅通
    if wait_echo:
        try:
            upd = client.get_updates(timeout_sec=min(15.0, poll_timeout_sec))
            report["inbound_echo_ok"] = len(upd.messages) > 0
            report["details"]["inbound_count"] = len(upd.messages)
        except Exception as exc:
            report["inbound_echo_ok"] = False
            report["details"]["inbound_error"] = str(exc)

    if report["text_send_ok"] and report["image_send_ok"]:
        report["verdict"] = "PASS"
    elif report["text_send_ok"]:
        report["verdict"] = "TEXT_ONLY"
    else:
        report["verdict"] = "FAIL"
    return report
