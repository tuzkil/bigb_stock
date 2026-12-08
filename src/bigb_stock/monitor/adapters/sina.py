"""新浪免费实时行情批量轮询适配器（bigb_stock.monitor.adapters.sina）。

所属层级：盘中实时监控接入层（``bigb-monitor``，严格零重依赖，仅使用 ``httpx``）。
定位与优势：与腾讯同级的免费直连批量快照备源，强制携带 ``Referer: https://finance.sina.com.cn/``
与浏览器 ``User-Agent`` 规避 403，GBK 解码并支持沪/深/北交。
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

import httpx
from loguru import logger

from bigb_stock.core.contracts import QuoteTick
from bigb_stock.markets import TZ_SHANGHAI, CNAStockMarket

_SINA_LINE_RE = re.compile(r'hq_str_(sh|sz|bj)(\d{6})="([^"]*)"', re.IGNORECASE)
_DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Referer": "https://finance.sina.com.cn/",
}


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    s = str(val).strip()
    if not s or s == "-":
        return default
    try:
        f = float(s)
        return default if f != f else f
    except (TypeError, ValueError):
        return default


def _to_sina_code(symbol: str, market: CNAStockMarket) -> str:
    norm = market.normalize_symbol(symbol)
    code, exch = norm.split(".", 1)
    return f"{exch.lower()}{code}"


def parse_sina_quotes(text: str, ts_iso: str | None = None) -> list[QuoteTick]:
    """解析新浪 ``hq.sinajs.cn`` 批量行情响应为标准 ``QuoteTick`` 列表。

    字段映射（逗号分隔）：
    - ``[1]`` 今开、``[2]`` 昨收、``[3]`` 现价、``[4]`` 最高、``[5]`` 最低；
    - ``[6]`` 买一价、``[7]`` 卖一价、``[8]`` 成交量（A 股个股单位为股）、``[9]`` 成交额（元）。
    """
    now_iso = ts_iso or datetime.now(TZ_SHANGHAI).isoformat()
    ticks: list[QuoteTick] = []
    for m in _SINA_LINE_RE.finditer(text or ""):
        exch = m.group(1).upper()
        code = m.group(2)
        body = m.group(3)
        if not body:
            continue
        f = body.split(",")
        if len(f) < 10:
            continue
        last = _safe_float(f[3], 0.0)
        if last <= 0:
            continue
        open_px = _safe_float(f[1], last) or last
        pre_close = _safe_float(f[2], last) or last
        high_px = _safe_float(f[4], last) or last
        low_px = _safe_float(f[5], last) or last
        bid1 = _safe_float(f[6], 0.0)
        ask1 = _safe_float(f[7], 0.0)
        vol_shares = _safe_float(f[8], 0.0)
        amount_yuan = _safe_float(f[9], 0.0)

        ticks.append(
            QuoteTick(
                market="CN_A",
                symbol=f"{code}.{exch}",
                timestamp=now_iso,
                last_price=last,
                open_price=open_px,
                high_price=high_px,
                low_price=low_px,
                pre_close=pre_close,
                volume=vol_shares,
                amount=amount_yuan,
                bid1=bid1,
                ask1=ask1,
                vol_ratio=1.0,
                source="sina",
            )
        )
    return ticks


class SinaPollAdapter:
    """新浪 ``hq.sinajs.cn`` 免费批量实时快照适配器（携带 Referer，GBK 解码）。"""

    name = "sina"
    URL_PREFIX = "https://hq.sinajs.cn/list="

    def __init__(
        self,
        poll_interval_sec: float = 3.0,
        *,
        batch_size: int = 60,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.poll_interval_sec = poll_interval_sec
        self.batch_size = max(1, min(int(batch_size), 100))
        self._client = client
        self._market = CNAStockMarket()

    async def fetch_once(self, symbols: list[str]) -> list[QuoteTick]:
        if not symbols:
            return []
        q_codes: list[str] = []
        for s in symbols:
            try:
                q_codes.append(_to_sina_code(s, self._market))
            except ValueError:
                continue
        if not q_codes:
            return []

        client = self._client or httpx.AsyncClient(timeout=5.0, headers=_DEFAULT_HEADERS)
        close_after = self._client is None
        ticks: list[QuoteTick] = []
        try:
            for i in range(0, len(q_codes), self.batch_size):
                chunk = q_codes[i : i + self.batch_size]
                resp = await client.get(f"{self.URL_PREFIX}{','.join(chunk)}", headers=_DEFAULT_HEADERS)
                resp.raise_for_status()
                text = resp.content.decode("gbk", errors="replace")
                ticks.extend(parse_sina_quotes(text))
            return ticks
        finally:
            if close_after:
                await client.aclose()

    async def stream(self, symbols_fn) -> AsyncIterator[QuoteTick]:
        while True:
            symbols = list(symbols_fn())
            if symbols:
                try:
                    for tick in await self.fetch_once(symbols):
                        yield tick
                except Exception as exc:
                    logger.warning(f"Sina 轮询失败: {exc}")
                    raise
            await asyncio.sleep(self.poll_interval_sec)
