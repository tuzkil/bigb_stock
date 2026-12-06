"""多通道告警推送与严重度分级路由模块（Bark / 飞书 / 控制台兜底）。

所属层级：
    Core 基础设施层，供盘后复盘（``review``）、盘中盯盘（``monitor``）及系统监控统一调用。

核心设计：
    1. **通道协议解耦（``NotifierChannel``）**：统一 ``send(msg: AlertMessage) -> bool`` 接口，
       支持依赖注入外部 ``httpx.Client`` 以便单测 Mock 与连接池复用；
    2. **Bark 强提醒通道（``BarkChannel``）**：面向 iOS 端盘中关键触发与心跳失联告警，
       对 ``trigger`` / ``critical`` / ``error`` 级别自动下发高优先级（支持 iOS 关键告警穿透静音）；
    3. **飞书富媒体通道（``FeishuChannel``）**：面向盘后复盘卡片与带 K 线截图消息，
       内置 ``tenant_access_token`` 内存缓存（提前 60 秒续期）与图片先传后引机制；
    4. **分级路由与兜底（``NotificationRouter``）**：高危告警双发（Bark 主发 + 飞书留痕），
       常规/复盘消息优先飞书（未启用时降级 Bark）；若所有外部通道均未启用或推送失败，
       强制回退到 ``ConsoleChannel``，确保告警永不静默丢失。
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Protocol, runtime_checkable
from urllib.parse import quote

import httpx
from loguru import logger

from bigb_stock.core.config import BarkConfig, FeishuConfig
from bigb_stock.core.contracts import AlertMessage


@runtime_checkable
class NotifierChannel(Protocol):
    """通知通道统一协议。"""

    name: str

    def send(self, msg: AlertMessage) -> bool:
        """推送单条告警消息，返回是否发送成功。"""
        ...


class ConsoleChannel:
    """本地调试与离线兜底回显通道（记录已发消息并写入日志）。"""

    name = "console"

    def __init__(self) -> None:
        """初始化控制台通道与内存消息历史列表（便于测试断言）。"""
        self.sent: list[AlertMessage] = []

    def send(self, msg: AlertMessage) -> bool:
        """将消息追加至内存列表并以日志形式输出。"""
        self.sent.append(msg)
        logger.info(f"[{msg.level.upper()}] {msg.title} | {msg.body}")
        return True


class BarkChannel:
    """iOS Bark 直连推送通道，用于盘中强提醒告警与异常/心跳告警。"""

    name = "bark"

    def __init__(self, cfg: BarkConfig, client: httpx.Client | None = None) -> None:
        """初始化 Bark 通道。

        Args:
            cfg: Bark 服务地址、设备密钥及提示音配置。
            client: 可选注入的 ``httpx.Client``（未传入时在每次 ``send`` 内按需创建并关闭）。
        """
        self._cfg = cfg
        self._client = client

    @property
    def enabled(self) -> bool:
        """判断通道是否已就绪（需开启开关、配置设备密钥且非示例占位符）。"""
        return bool(
            self._cfg.enabled
            and self._cfg.device_key
            and "YOUR_" not in self._cfg.device_key
        )

    def send(self, msg: AlertMessage) -> bool:
        """向 Bark 服务端发送推送请求。

        高严重度消息（``trigger`` / ``critical`` / ``error``）会启用配置的
        ``critical_level``（当为 ``"critical"`` 时同时将音量设为 1.0 以穿透静音）；
        若消息附带 ``tv_url`` 则写入跳转链接，点击通知可直接打开图表。
        """
        if not self.enabled:
            return False

        base = self._cfg.server_url.rstrip("/")
        key = self._cfg.device_key.strip("/")
        endpoint = f"{base}/{key}"
        payload: dict[str, object] = {
            "title": msg.title,
            "body": msg.body,
            "group": self._cfg.group,
            "sound": self._cfg.sound,
        }
        # 根据消息级别映射 Bark 通知打断级别（关键告警穿透免打扰）
        if msg.level in {"trigger", "critical", "error"}:
            payload["level"] = self._cfg.critical_level
            if self._cfg.critical_level == "critical":
                payload["volume"] = 1.0
        else:
            payload["level"] = "active"

        if msg.tv_url:
            payload["url"] = msg.tv_url

        client = self._client or httpx.Client(timeout=10.0)
        close_after = self._client is None
        try:
            resp = client.post(endpoint, json=payload)
            resp.raise_for_status()
            return True
        except Exception as exc:
            # 外部异常日志已由全局 SecretRedactor 自动脱敏，不会泄露 endpoint 中的 device_key
            logger.error(f"Bark 推送失败: {exc}")
            return False
        finally:
            if close_after:
                client.close()


class FeishuChannel:
    """飞书自建应用直连推送通道，支持 K 线图片上传与结构化富文本（post）消息。"""

    name = "feishu"

    TOKEN_URL = "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal"
    IMAGE_URL = "https://open.feishu.cn/open-apis/im/v1/images"
    MSG_URL = "https://open.feishu.cn/open-apis/im/v1/messages"

    def __init__(self, cfg: FeishuConfig, client: httpx.Client | None = None) -> None:
        """初始化飞书通道及租户 Token 内存缓存。"""
        self._cfg = cfg
        self._client = client
        self._token: str = ""
        self._token_expire_at: float = 0.0

    @property
    def enabled(self) -> bool:
        """判断飞书通道是否配置完整（开关开启、凭据与接收方齐全且非示例占位符）。"""
        return bool(
            self._cfg.enabled
            and self._cfg.app_id
            and self._cfg.app_secret
            and self._cfg.receive_id
            and "YOUR_" not in self._cfg.app_id
        )

    def _get_token(self, client: httpx.Client) -> str:
        """获取并缓存飞书 ``tenant_access_token``（距过期不足 60 秒时自动刷新）。"""
        now = time.time()
        # 预留 60 秒安全缓冲，防止请求发出途中 Token 刚巧失效
        if self._token and now < self._token_expire_at - 60:
            return self._token
        resp = client.post(
            self.TOKEN_URL,
            json={"app_id": self._cfg.app_id, "app_secret": self._cfg.app_secret},
        )
        resp.raise_for_status()
        data = resp.json()
        if data.get("code", 0) != 0:
            raise RuntimeError(f"Feishu token error: {data}")
        self._token = str(data["tenant_access_token"])
        self._token_expire_at = now + float(data.get("expire", 7200))
        return self._token

    def _upload_image(self, client: httpx.Client, token: str, image_path: Path) -> str | None:
        """将本地 PNG 复盘图表上传至飞书媒体接口，换取可嵌入消息的 ``image_key``。

        若文件不存在或飞书返回非零业务码，返回 ``None``（不中断主体文字推送）。
        """
        if not image_path.exists():
            return None
        with image_path.open("rb") as f:
            resp = client.post(
                self.IMAGE_URL,
                headers={"Authorization": f"Bearer {token}"},
                data={"image_type": "message"},
                files={"image": (image_path.name, f, "image/png")},
            )
        resp.raise_for_status()
        data = resp.json()
        if data.get("code", 0) != 0:
            logger.warning(f"Feishu 图片上传失败: {data}")
            return None
        return data.get("data", {}).get("image_key")

    def send(self, msg: AlertMessage) -> bool:
        """发送飞书富文本（``msg_type="post"``）消息，按序组装正文段落、TV 链接与附图。"""
        if not self.enabled:
            return False

        client = self._client or httpx.Client(timeout=15.0)
        close_after = self._client is None
        try:
            token = self._get_token(client)
            # 先将所有存在的本地图表上传换取 image_key，单张失败不影响文本发送
            image_keys: list[str] = []
            for raw_path in msg.image_paths:
                key = self._upload_image(client, token, Path(raw_path))
                if key:
                    image_keys.append(key)

            # 将纯文本正文按非空行拆分为飞书 post 段落块，再附加链接与内嵌图片块
            content_blocks: list[list[dict[str, str]]] = []
            for line in msg.body.splitlines():
                if line.strip():
                    content_blocks.append([{"tag": "text", "text": line}])
            if msg.tv_url:
                content_blocks.append([{"tag": "a", "text": "在 TradingView 查看结构", "href": msg.tv_url}])
            for ik in image_keys:
                content_blocks.append([{"tag": "img", "image_key": ik}])

            post_payload = {
                "zh_cn": {
                    "title": msg.title,
                    "content": content_blocks or [[{"tag": "text", "text": msg.title}]],
                }
            }
            resp = client.post(
                f"{self.MSG_URL}?receive_id_type={quote(self._cfg.receive_id_type)}",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "receive_id": self._cfg.receive_id,
                    "msg_type": "post",
                    "content": json.dumps(post_payload, ensure_ascii=False),
                },
            )
            resp.raise_for_status()
            data = resp.json()
            if data.get("code", 0) != 0:
                logger.error(f"Feishu 发送消息失败: {data}")
                return False
            return True
        except Exception as exc:
            logger.error(f"Feishu 推送异常: {exc}")
            return False
        finally:
            if close_after:
                client.close()


class NotificationRouter:
    """按消息严重度分级的通知路由器。

    路由策略：
        - ``review`` / ``info``：优先推送飞书（承载长复盘卡片与 K 线图），飞书不可用时降级到 Bark；
        - ``trigger`` / ``critical`` / ``error``：高优强提醒走 Bark，并同步镜像到飞书留痕；
        - 兜底保证：若上述外部通道均未启用或全部发送失败，自动回落至 ``ConsoleChannel``。
    """

    def __init__(
        self,
        feishu: FeishuChannel | None = None,
        bark: BarkChannel | None = None,
        fallback_console: ConsoleChannel | None = None,
    ) -> None:
        """组装通知路由器的各目标通道。"""
        self._feishu = feishu
        self._bark = bark
        self._console = fallback_console or ConsoleChannel()

    def dispatch(self, msg: AlertMessage) -> dict[str, bool]:
        """按消息级别将告警分发到对应通道，返回各尝试通道的 ``{通道名: 是否成功}`` 字典。"""
        results: dict[str, bool] = {}
        if msg.level in {"trigger", "critical", "error"}:
            # 高优实时告警：Bark 负责强提醒触达，飞书负责同步归档可检索
            if self._bark and self._bark.enabled:
                results["bark"] = self._bark.send(msg)
            if self._feishu and self._feishu.enabled:
                results["feishu"] = self._feishu.send(msg)
        else:
            # 复盘与常规信息：优先富文本飞书，未开启时回退 Bark 避免信息丢失
            if self._feishu and self._feishu.enabled:
                results["feishu"] = self._feishu.send(msg)
            elif self._bark and self._bark.enabled:
                results["bark"] = self._bark.send(msg)

        # 所有外部通道均未成功（未启用或网络失败）时强制降级到本地控制台日志
        if not any(results.values()):
            results["console"] = self._console.send(msg)
        return results
