"""通达信 pytdx 纯 Linux 免费备源行情适配器（bigb_stock.monitor.adapters.tdx）。

所属层级：盘中实时监控接入层（``bigb-monitor``，严格零重依赖）。
架构要点：
- 作为东方财富 HTTP 源异常时的同级免费备源，直接走通达信二进制行情协议（TCP 7709 端口）；
- 内置多组公网行情主站列表，顺序尝试连接实现节点级容灾；
- ``pytdx`` 为同步阻塞 socket 库，调用时通过 ``asyncio.to_thread`` 下放线程池并采用延迟导入，
  既不阻塞主事件循环与 TV Webhook，也避免未安装 ``pytdx`` 时影响模块导入。
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime

from bigb_stock.core.contracts import QuoteTick
from bigb_stock.markets import TZ_SHANGHAI, CNAStockMarket

# 默认通达信公网行情主站列表（深圳/上海/杭州多地冗余）
DEFAULT_TDX_HOSTS = [
    ("119.147.212.81", 7709),
    ("114.80.63.12", 7709),
    ("60.12.136.250", 7709),
]


class TdxPollAdapter:
    """通达信 ``pytdx`` 纯 Linux 免费备源行情适配器。"""

    name = "tdx"

    def __init__(
        self,
        poll_interval_sec: float = 3.0,
        hosts: list[tuple[str, int]] | None = None,
    ) -> None:
        """初始化通达信行情轮询适配器。

        参数:
            poll_interval_sec: 轮询周期秒数（默认 3 秒）。
            hosts: 可选自定义通达信行情服务器 ``(host, port)`` 列表。
        """
        self.poll_interval_sec = poll_interval_sec
        self.hosts = hosts or DEFAULT_TDX_HOSTS
        self._market = CNAStockMarket()

    def _fetch_sync(self, symbols: list[str]) -> list[QuoteTick]:
        """同步建立短连接批量拉取通达信五档快照并转换为标准化 ``QuoteTick``。

        异常:
            ConnectionError: 全部备选通达信节点均连接失败时抛出。
        """
        # 延迟导入可选依赖 pytdx，避免未安装时阻断 monitor 包加载
        from pytdx.hq import TdxHq_API  # type: ignore[import-not-found]

        req = [self._market.to_tdx(s) for s in symbols]
        api = TdxHq_API(heartbeat=False, auto_retry=False)
        # 顺序遍历候选主站并捕获单节点超时/网络异常，防止首个失效节点中断整个备选列表
        connected = False
        for host, port in self.hosts:
            try:
                if api.connect(host, port, time_out=2.0):
                    connected = True
                    break
            except Exception:
                continue
        if not connected:
            raise ConnectionError("unable to connect any TDX quote server")
        try:
            raw = api.get_security_quotes(req) or []
            now_iso = datetime.now(TZ_SHANGHAI).isoformat()
            ticks: list[QuoteTick] = []
            for item in raw:
                mkt_id = int(item.get("market", 0))
                code = str(item.get("code", ""))
                # 通达信市场编号约定：1 为上交所 SH，0 为深交所 SZ
                sym = f"{code}.{'SH' if mkt_id == 1 else 'SZ'}"
                last = float(item.get("price") or 0.0)
                if last <= 0:
                    continue
                ticks.append(
                    QuoteTick(
                        market="CN_A",
                        symbol=sym,
                        timestamp=now_iso,
                        last_price=last,
                        open_price=float(item.get("open") or last),
                        high_price=float(item.get("high") or last),
                        low_price=float(item.get("low") or last),
                        pre_close=float(item.get("last_close") or last),
                        volume=float(item.get("vol") or 0.0) * 100.0,  # 手 -> 股
                        amount=float(item.get("amount") or 0.0),
                        bid1=float(item.get("bid1") or 0.0),
                        ask1=float(item.get("ask1") or 0.0),
                        source="tdx",
                    )
                )
            return ticks
        finally:
            # 无论成功或解析报错均主动断开 TCP 连接，防止句柄泄漏
            api.disconnect()

    async def fetch_once(self, symbols: list[str]) -> list[QuoteTick]:
        """在工作线程中执行同步通达信行情抓取，避免阻塞主 ``asyncio`` 事件循环。"""
        if not symbols:
            return []
        return await asyncio.to_thread(self._fetch_sync, symbols)

    async def stream(self, symbols_fn) -> AsyncIterator[QuoteTick]:
        """持续按 ``poll_interval_sec`` 拉取通达信快照并产出 ``QuoteTick`` 流。"""
        while True:
            symbols = list(symbols_fn())
            if symbols:
                for tick in await self.fetch_once(symbols):
                    yield tick
            await asyncio.sleep(self.poll_interval_sec)
