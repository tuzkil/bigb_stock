"""腾讯免费实时行情批量轮询适配器（bigb_stock.monitor.adapters.tencent）。

所属层级：盘中实时监控接入层（``bigb-monitor``，严格零重依赖，仅使用 ``httpx``）。
定位与优势：免费直连高稳定主源，单次 HTTP GET 可批量拉取 60 只标的完整五档、成交量额、
换手率与量比，支持沪/深/北交（``bj920xxx``）及指数，解析过程对停牌/竞价空值安全容错。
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

_TENCENT_LINE_RE = re.compile(r'v_(sh|sz|bj)(\d{6})="([^"]*)"', re.IGNORECASE)
_DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
}


def _safe_float(val: Any, default: float = 0.0) -> float:
    """将文本字段容错转为浮点数，遇到 ``""`` / ``"-"`` / ``None`` / ``NaN`` 安全回退默认值。"""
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


def _to_tencent_code(symbol: str, market: CNAStockMarket) -> str:
    """将标准证券代码转换为腾讯接口前缀格式（如 ``000001.SZ`` -> ``sz000001``）。"""
    norm = market.normalize_symbol(symbol)
    code, exch = norm.split(".", 1)
    return f"{exch.lower()}{code}"


def parse_tencent_quotes(text: str, ts_iso: str | None = None) -> list[QuoteTick]:
    """解析腾讯 ``qt.gtimg.cn`` 批量行情响应为标准 ``QuoteTick`` 列表（纯函数，便于单测）。

    字段映射（按 ``~`` 切分）：
    - ``[3]`` 现价、``[4]`` 昨收、``[5]`` 今开、``[33]`` 最高、``[34]`` 最低；
    - ``[6]`` 成交量（手 -> ×100 换算为股）；
    - ``[9]`` 买一价、``[19]`` 卖一价、``[49]`` 量比；
    - ``[35]`` 形如 ``现价/成交量(手)/成交额(元)``，优先取精确元金额，缺失时回退 ``[37] × 10000``。
    """
    now_iso = ts_iso or datetime.now(TZ_SHANGHAI).isoformat()
    ticks: list[QuoteTick] = []
    for m in _TENCENT_LINE_RE.finditer(text or ""):
        exch = m.group(1).upper()
        code = m.group(2)
        body = m.group(3)
        if not body:
            continue
        f = body.split("~")
        if len(f) < 38:
            continue
        last = _safe_float(f[3], 0.0)
        if last <= 0:
            continue
        pre_close = _safe_float(f[4], last) or last
        open_px = _safe_float(f[5], last) or last
        high_px = _safe_float(f[33], last) or last
        low_px = _safe_float(f[34], last) or last
        vol_shares = _safe_float(f[6], 0.0) * 100.0  # 手 -> 股

        amount_yuan = 0.0
        if len(f) > 35 and "/" in f[35]:
            segs = f[35].split("/")
            if len(segs) >= 3:
                amount_yuan = _safe_float(segs[2], 0.0)
        if amount_yuan <= 0 and len(f) > 37:
            amount_yuan = _safe_float(f[37], 0.0) * 10000.0  # 万元 -> 元

        bid1 = _safe_float(f[9], 0.0) if len(f) > 9 else 0.0
        ask1 = _safe_float(f[19], 0.0) if len(f) > 19 else 0.0
        vol_ratio = _safe_float(f[49], 1.0) if len(f) > 49 else 1.0
        if vol_ratio <= 0:
            vol_ratio = 1.0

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
                vol_ratio=vol_ratio,
                source="tencent",
            )
        )
    return ticks


class TencentPollAdapter:
    """腾讯 ``qt.gtimg.cn`` 免费批量实时快照适配器（单请求最多 60 只，GBK 解码）。"""

    name = "tencent"
    URL_PREFIX = "https://qt.gtimg.cn/q="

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
        """按 ``batch_size`` 分批请求腾讯快照并汇总解析为标准 ``QuoteTick`` 列表。"""
        if not symbols:
            return []
        q_codes: list[str] = []
        for s in symbols:
            try:
                q_codes.append(_to_tencent_code(s, self._market))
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
                resp = await client.get(f"{self.URL_PREFIX}{','.join(chunk)}")
                resp.raise_for_status()
                text = resp.content.decode("gbk", errors="replace")
                ticks.extend(parse_tencent_quotes(text))
            return ticks
        finally:
            if close_after:
                await client.aclose()

    async def stream(self, symbols_fn) -> AsyncIterator[QuoteTick]:
        """持续按 ``poll_interval_sec`` 轮询监控标的池并产出 ``QuoteTick`` 流。"""
        while True:
            symbols = list(symbols_fn())
            if symbols:
                try:
                    for tick in await self.fetch_once(symbols):
                        yield tick
                except Exception as exc:
                    logger.warning(f"Tencent 轮询失败: {exc}")
                    raise
            await asyncio.sleep(self.poll_interval_sec)
