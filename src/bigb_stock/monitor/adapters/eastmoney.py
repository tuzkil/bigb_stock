"""东方财富免费实时行情批量轮询适配器（bigb_stock.monitor.adapters.eastmoney）。

所属层级：盘中实时监控接入层（``bigb-monitor``，严格零重依赖，仅使用 ``httpx``）。
定位与优势：一期纯 Linux/NAS 环境首选免费主行情源，单次 HTTP GET 即可通过 ``secids``
参数批量拉取整批盯盘标的快照，国内直连无需代理、低带宽且低封禁风险。
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

import httpx
from loguru import logger

from bigb_stock.core.contracts import QuoteTick
from bigb_stock.markets import TZ_SHANGHAI, CNAStockMarket


def _safe_float(val: Any, default: float = 0.0) -> float:
    """安全转换东财数值字段，防止停牌或集合竞价返回 ``"-"`` 时抛出 ``ValueError`` 导致整批崩溃。"""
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


def parse_eastmoney_quotes(payload: dict[str, Any], ts_iso: str | None = None) -> list[QuoteTick]:
    """解析东方财富 ``ulist`` 批量快照响应，独立纯函数便于单测覆盖。

    字段映射说明（东财 ``push2`` 约定）：
    - ``f12``: 证券代码；``f13``: 市场标识（``1``=沪市, ``0``=深市, ``2``=北交所）；
    - ``f2``: 最新价；``f17/f15/f16/f18``: 今开/最高/最低/昨收；
    - ``f5``: 成交量（单位为手，需乘 100 换算为股以与 ``amount`` 元统一求 VWAP）；
    - ``f6``: 成交额（元）；``f10``: 盘中量比。

    参数:
        payload: 东财接口返回的 JSON 字典。
        ts_iso: 可选指定 ISO 时间戳，未传时默认采用上海当前时间。

    返回:
        过滤掉停牌/无效价格（``last_price <= 0``）与非法代码后的 ``QuoteTick`` 列表。
    """
    now_iso = ts_iso or datetime.now(TZ_SHANGHAI).isoformat()
    mkt = CNAStockMarket()
    data = payload.get("data") or {}
    diff = data.get("diff") or []
    ticks: list[QuoteTick] = []
    for item in diff:
        code = str(item.get("f12") or "")
        if not code:
            continue
        sec_type = str(item.get("f13") or "")
        # 仅在有效市场编码集合 {0, 1, 2} 内拼接前缀，交由市场规范器转标准 code.EXCH
        raw_code = f"{sec_type}.{code}" if sec_type in {"0", "1", "2"} else code
        try:
            symbol = mkt.normalize_symbol(raw_code)
        except ValueError:
            continue
        last = _safe_float(item.get("f2"), 0.0)
        if last <= 0:
            continue
        ticks.append(
            QuoteTick(
                market="CN_A",
                symbol=symbol,
                timestamp=now_iso,
                last_price=last,
                open_price=_safe_float(item.get("f17"), last) or last,
                high_price=_safe_float(item.get("f15"), last) or last,
                low_price=_safe_float(item.get("f16"), last) or last,
                pre_close=_safe_float(item.get("f18"), last) or last,
                volume=_safe_float(item.get("f5"), 0.0) * 100.0,  # 手 -> 股
                amount=_safe_float(item.get("f6"), 0.0),  # 元
                vol_ratio=_safe_float(item.get("f10"), 1.0) or 1.0,
                source="eastmoney",
            )
        )
    return ticks


class EastmoneyPollAdapter:
    """一期纯 Linux 首选免费实时快照适配器（单个 HTTP 请求拉整批盯盘标的）。"""

    name = "eastmoney"
    URL = "https://push2.eastmoney.com/api/qt/ulist.np/get"

    def __init__(self, poll_interval_sec: float = 3.0, client: httpx.AsyncClient | None = None) -> None:
        """初始化东财批量轮询适配器。

        参数:
            poll_interval_sec: 轮询间隔秒数（默认 3 秒）。
            client: 可选外部复用或 Mock 的 ``httpx.AsyncClient``；为 ``None`` 时按请求创建并及时关闭。
        """
        self.poll_interval_sec = poll_interval_sec
        self._client = client
        self._market = CNAStockMarket()

    async def fetch_once(self, symbols: list[str]) -> list[QuoteTick]:
        """发起单次批量快照请求并解析为标准化 ``QuoteTick`` 列表。"""
        if not symbols:
            return []
        secids = ",".join(self._market.to_eastmoney(s) for s in symbols)
        # fltt=2 返回真实浮点价（而非放大 100 倍整数），invt=2 为标准列表模式
        params = {
            "fltt": "2",
            "invt": "2",
            "fields": "f2,f5,f6,f10,f12,f13,f15,f16,f17,f18",
            "secids": secids,
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
            "Referer": "https://quote.eastmoney.com/",
        }
        client = self._client or httpx.AsyncClient(timeout=5.0, headers=headers)
        close_after = self._client is None
        try:
            resp = await client.get(self.URL, params=params, headers=headers)
            resp.raise_for_status()
            return parse_eastmoney_quotes(resp.json())
        finally:
            if close_after:
                await client.aclose()

    async def stream(self, symbols_fn) -> AsyncIterator[QuoteTick]:
        """持续按 ``poll_interval_sec`` 轮询当前热重载标的池并逐条产出 ``QuoteTick``。

        异常约定：网络或解析失败时不吞异常，记录告警后直接上抛，
        使 ``MonitorRunner`` 累计数连续失败并在达阈值后自动切换备源。
        """
        while True:
            symbols = list(symbols_fn())
            if symbols:
                try:
                    for tick in await self.fetch_once(symbols):
                        yield tick
                except Exception as exc:
                    logger.warning(f"Eastmoney 轮询失败: {exc}")
                    raise
            await asyncio.sleep(self.poll_interval_sec)
