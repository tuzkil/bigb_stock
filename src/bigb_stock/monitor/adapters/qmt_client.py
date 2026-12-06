"""Windows NUC 极薄 QMT 行情桥接客户端适配器（bigb_stock.monitor.adapters.qmt_client）。

所属层级：盘中实时监控接入层（``bigb-monitor``，严格零重依赖）。
架构定位：当部署在局域网 Windows NUC 上的极薄 ``qmt-bridge`` 启用时，本适配器以
Bearer Token 鉴权高速拉取柜台直连实时快照；局域网 RTT < 0.5ms，且一旦超时或断连
直接抛出异常，由 ``MonitorRunner`` 快速降级切换至东财/通达信免费备源并推送断流告警。
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime
from typing import TYPE_CHECKING

import httpx

from bigb_stock.core.contracts import QuoteTick
from bigb_stock.markets import TZ_SHANGHAI

if TYPE_CHECKING:
    from bigb_stock.core.config import NucBridgeConfig


class QMTBridgeAdapter:
    """连接 Windows 物理 NUC 上极薄 qmt-bridge 的客户端适配器。

    同局域网延迟 < 0.5 ms；若超时或断连直接抛异常供 MonitorRunner 秒切免费备源并发 Bark 告警。
    """

    name = "qmt"

    def __init__(
        self,
        cfg: NucBridgeConfig,
        poll_interval_sec: float = 1.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        """初始化 QMT 局域网桥接适配器。

        参数:
            cfg: NUC 桥接地址、端口与鉴权 Token 配置。
            poll_interval_sec: 轮询间隔秒数（默认 1.0 秒，适合内网高频轮询）。
            client: 可选外部注入或 Mock 的异步 HTTP 客户端。
        """
        self._cfg = cfg
        self.poll_interval_sec = poll_interval_sec
        self._client = client

    async def fetch_once(self, symbols: list[str]) -> list[QuoteTick]:
        """向 ``qmt-bridge`` 的 ``/quotes`` 接口拉取单帧实时快照并反序列化为 ``QuoteTick``。"""
        if not symbols:
            return []
        url = f"http://{self._cfg.host}:{self._cfg.port}/quotes"
        headers = {"Authorization": f"Bearer {self._cfg.token}"} if self._cfg.token else {}
        # 局域网桥接严格设定 3 秒短超时，防止 NUC 休眠/断网时长时间卡住主循环
        client = self._client or httpx.AsyncClient(timeout=3.0)
        close_after = self._client is None
        try:
            resp = await client.get(url, params={"symbols": ",".join(symbols)}, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
            now_iso = datetime.now(TZ_SHANGHAI).isoformat()
            # 统一补齐缺省时间戳并标注来源为 "qmt"
            return [
                QuoteTick.from_dict({**q, "timestamp": q.get("timestamp") or now_iso, "source": "qmt"})
                for q in payload.get("quotes", [])
            ]
        finally:
            if close_after:
                await client.aclose()

    async def stream(self, symbols_fn) -> AsyncIterator[QuoteTick]:
        """持续轮询 QMT 桥接接口并产出 ``QuoteTick`` 流；任意异常均透传触发双源容灾。"""
        while True:
            symbols = list(symbols_fn())
            if symbols:
                for tick in await self.fetch_once(symbols):
                    yield tick
            await asyncio.sleep(self.poll_interval_sec)
