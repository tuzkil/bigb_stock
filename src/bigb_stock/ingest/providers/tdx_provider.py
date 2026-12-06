"""通达信免费主站池批量行情适配器（``pytdx``）。

所属层级：Tier 1 行情采集层（``ingest.providers``）。
核心定位与采集机制：
1. 作为 Free 档宽基指数日线（``index_daily``）主源，避免消耗 Tushare 积分；
   当全部通达信主站不可用时，由上层 ``IngestPipeline`` 自动无缝回退至 ``BaoStockBatchProvider``；
2. 建连前先通过纯 TCP 握手测速（``probe_fastest_hosts``）择优挑选最快节点，规避僵死主站；
3. 按通达信协议分页（每页上限 800 根，由近及远翻页）拼接并按日期升序排序，
   利用相邻收盘价精确推导 ``pre_close``、``change`` 与 ``pct_chg``，同时将成交额换算为标准千元与元。
"""

from __future__ import annotations

import socket
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer

# 默认同步的 5 大 A 股宽基指数
DEFAULT_INDEX_CODES: tuple[str, ...] = (
    "000001.SH",
    "399001.SZ",
    "000300.SH",
    "000905.SH",
    "000852.SH",
)

# 常用通达信免费主站池（仅作免费档指数日线及按需历史 K 线拉取）
DEFAULT_TDX_HOSTS: tuple[tuple[str, int], ...] = (
    ("119.147.212.81", 7709),
    ("114.80.63.12", 7709),
    ("114.80.63.35", 7709),
    ("180.153.39.51", 7709),
    ("60.12.136.250", 7709),
    ("218.75.126.9", 7709),
    ("115.238.90.165", 7709),
    ("124.160.88.183", 7709),
    ("101.227.73.20", 7709),
    ("101.227.77.254", 7709),
    ("119.147.164.60", 7709),
    ("14.215.128.18", 7709),
)


def probe_fastest_hosts(
    hosts: Sequence[tuple[str, int]] = DEFAULT_TDX_HOSTS,
    *,
    timeout_sec: float = 1.2,
    top_k: int = 3,
) -> list[tuple[str, int]]:
    """通过并发 TCP 握手测速对通达信主站池择优（最坏耗时约等于单次超时，杜绝串行卡顿）。"""
    host_list = list(hosts)
    if not host_list:
        return []

    def _probe_one(hp: tuple[str, int]) -> tuple[float, tuple[str, int]] | None:
        t0 = time.monotonic()
        try:
            with socket.create_connection(hp, timeout=timeout_sec):
                return (time.monotonic() - t0, hp)
        except OSError:
            return None

    scored: list[tuple[float, tuple[str, int]]] = []
    max_workers = min(len(host_list), 12)
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(_probe_one, hp) for hp in host_list]
        for fut in as_completed(futures):
            res = fut.result()
            if res is not None:
                scored.append(res)
    scored.sort(key=lambda x: x[0])
    return [item[1] for item in scored[:top_k]]


def _norm_tdx_date(raw_bar: dict[str, Any]) -> str:
    """兼容 ``pytdx`` 不同接口返回的日期字段（``datetime`` / ``date`` / ``year+month+day``），统一转为 ``YYYYMMDD``。"""
    dt = str(raw_bar.get("datetime") or raw_bar.get("date") or "").strip()
    if len(dt) >= 10 and dt[4] == "-" and dt[7] == "-":
        return dt[:10].replace("-", "")
    digits = "".join(ch for ch in dt if ch.isdigit())
    if len(digits) >= 8:
        return digits[:8]
    y = int(raw_bar.get("year") or 0)
    m = int(raw_bar.get("month") or 0)
    d = int(raw_bar.get("day") or 0)
    if y > 0 and m > 0 and d > 0:
        return f"{y:04d}{m:02d}{d:02d}"
    raise ValueError(f"invalid TDX bar date: {raw_bar!r}")


def _to_float(val: Any, default: float = 0.0) -> float:
    """安全将字段转为浮点数，处理空值、解析失败及 NaN。"""
    if val is None or val == "":
        return default
    try:
        f = float(val)
        return default if f != f else f
    except (TypeError, ValueError):
        return default


class TdxBatchProvider:
    """通达信免费主站池批量适配器（主要用于 Free 档 index_daily 与按需分钟 K 线）。

    支持通过 ``bar_fetcher`` 注入录制样本函数，确保单元测试零外网依赖。
    """

    name = "tdx"
    capabilities = frozenset({"index_daily", "intraday_bar"})

    def __init__(
        self,
        hosts: Sequence[tuple[str, int]] = DEFAULT_TDX_HOSTS,
        *,
        timeout_sec: float = 5.0,
        bar_fetcher: Callable[[int, str, int, int], list[dict[str, Any]]] | None = None,
    ) -> None:
        """初始化通达信批量适配器。

        参数：
        - ``hosts``：候选通达信主站 ``(ip, port)`` 列表；
        - ``timeout_sec``：单节点连接与读取超时秒数；
        - ``bar_fetcher``：可选回调 ``(market, code, category, count) -> raw_bars``，用于单测注入。
        """
        self._hosts = tuple(hosts)
        self._timeout_sec = timeout_sec
        self._bar_fetcher = bar_fetcher

    def _connect_api(self):
        """测速选出最快候选主站并建立 ``TdxHq_API`` 连接；全部不可用时抛出 ``RuntimeError``。"""
        from pytdx.hq import TdxHq_API  # type: ignore[import-not-found]

        candidates = probe_fastest_hosts(self._hosts, timeout_sec=min(1.5, self._timeout_sec))
        # 若测速阶段全部超时（例如偶发抖动），兜底直接尝试前 3 个配置节点
        if not candidates:
            candidates = list(self._hosts[:3])

        api = TdxHq_API(heartbeat=False, auto_retry=True)
        for host, port in candidates:
            try:
                if api.connect(host, port, time_out=self._timeout_sec):
                    return api
            except Exception as exc:
                logger.debug(f"TDX 节点连接失败 {host}:{port}: {exc}")
        raise RuntimeError("所有通达信主站节点均无法连接")

    def _fetch_index_bars_live(
        self,
        market: int,
        code: str,
        count: int,
    ) -> list[dict[str, Any]]:
        """直连通达信主站分页拉取指数日线原始 bar 列表，并在结束时安全断开连接。

        通达信协议单次最多返回 800 根 K 线，且 ``start=0`` 表示最近一段，
        每次翻页将更早历史片段前置拼接（``list(raw) + bars``）以维持由远及近顺序。
        """
        api = self._connect_api()
        try:
            # category=9 为日线
            bars: list[dict[str, Any]] = []
            start = 0
            page = 800
            while len(bars) < count:
                chunk_size = min(page, count - len(bars))
                raw = api.get_index_bars(9, market, code, start, chunk_size)
                if not raw:
                    break
                # 更早批次拼在头部，保证整体按时间先后排列
                bars = list(raw) + bars
                if len(raw) < chunk_size:
                    break
                start += len(raw)
            return bars
        finally:
            try:
                api.disconnect()
            except Exception:
                pass

    def fetch(self, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        """拉取宽基指数日线并按日期区间过滤、补算前收与涨跌幅。

        参数：
        - ``table``：当前支持 ``"index_daily"``（``"intraday_bar"`` 预留给 M4 重采样引擎）；
        - ``index_codes``：目标指数代码列表，默认使用 ``DEFAULT_INDEX_CODES``；
        - ``start_date`` / ``end_date`` / ``trade_date``：筛选日期范围（闭区间）；
        - ``count``：向主站回溯拉取的 K 线根数，默认 800 根（约 3 年多交易日）。

        返回：
        - 单位与字段已对齐 ``index_daily`` 标准的字典列表。
        """
        if table not in self.capabilities:
            raise ValueError(f"unsupported table for tdx: {table}")

        if table == "index_daily":
            codes = list(kwargs.get("index_codes") or DEFAULT_INDEX_CODES)
            td_fallback = str(kwargs.get("trade_date") or "").replace("-", "")[:8]
            s_date = str(kwargs.get("start_date") or td_fallback).replace("-", "")[:8]
            e_date = str(kwargs.get("end_date") or td_fallback).replace("-", "")[:8]
            count = int(kwargs.get("count") or 800)

            rows: list[dict[str, Any]] = []
            for raw_code in codes:
                sym = SymbolNormalizer.normalize(raw_code, asset_type="index")
                tdx_mkt, tdx_code = SymbolNormalizer.to_tdx(sym)
                if self._bar_fetcher is not None:
                    raw_bars = list(self._bar_fetcher(tdx_mkt, tdx_code, 9, count))
                else:
                    raw_bars = self._fetch_index_bars_live(tdx_mkt, tdx_code, count)

                # 按日期升序以便推算精确 pre_close / change / pct_chg（在日期过滤前完成链式递推）
                parsed: list[tuple[str, dict[str, Any]]] = []
                for b in raw_bars:
                    try:
                        td = _norm_tdx_date(b)
                    except ValueError:
                        continue
                    parsed.append((td, b))
                parsed.sort(key=lambda x: x[0])

                prev_close: float | None = None
                for td, b in parsed:
                    op = _to_float(b.get("open"))
                    hi = _to_float(b.get("high"))
                    lo = _to_float(b.get("low"))
                    cl = _to_float(b.get("close"))
                    vol = _to_float(b.get("vol") if b.get("vol") is not None else b.get("volume"))
                    # 通达信 amount 单位为元；index_daily 约定 amount 为千元、amount_yuan 为元
                    amt_yuan = _to_float(b.get("amount_yuan") if b.get("amount_yuan") is not None else b.get("amount"))
                    amt_k = round(amt_yuan / 1000.0, 4)
                    # 首根无前收时以开盘价兜底，确保涨跌额/涨跌幅字段非 NaN
                    pc = _to_float(b.get("pre_close")) if b.get("pre_close") else (prev_close if prev_close is not None else op)
                    chg = round(cl - pc, 4) if pc > 0 else 0.0
                    pct = round((cl / pc - 1.0) * 100.0, 4) if pc > 0 else 0.0
                    prev_close = cl

                    if s_date and td < s_date:
                        continue
                    if e_date and td > e_date:
                        continue
                    rows.append(
                        {
                            "code": sym.code,
                            "exchange": sym.exchange,
                            "asset_type": "index",
                            "trade_date": td,
                            "open": op,
                            "high": hi,
                            "low": lo,
                            "close": cl,
                            "pre_close": pc,
                            "change": chg,
                            "pct_chg": pct,
                            "vol": vol,
                            "amount": amt_k,
                            "amount_yuan": amt_yuan,
                        }
                    )
            return rows

        raise NotImplementedError("intraday_bar batch fetch is reserved for M4 resampling engine")
