"""BaoStock 免费历史精补与指数备源适配器。

所属层级：Tier 1 行情采集层（``ingest.providers``）。
核心职责：
1. ``hist_st_flags``：按股逐日拉取历史 ``isST`` 与 ``tradestatus``，彻底消除使用当前
   ``stock_basic.name`` 推算历史 ST 状态带来的前视偏差（未来函数）；
2. ``index_daily``：作为 Free 档宽基指数日线的自动兜底备源（通达信主站池失败时回退）；
3. ``intraday_bar``：按需拉取历史不复权分钟 K 线。

重要约束：
- BaoStock 底层基于全局单 TCP 连接状态，**严禁多线程并发调用**，必须在单次
  ``login() -> 串行查询 -> finally: logout()`` 会话内顺序执行；
- 所有 K 线统一使用 ``adjustflag="3"``（不复权）抓取，保持行情湖无漂移复权红线。
"""

from __future__ import annotations

from typing import Any

from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer

# 默认采集的核心 A 股宽基指数（上证、深证、沪深300、中证500、中证1000）
DEFAULT_INDEX_CODES: tuple[str, ...] = (
    "000001.SH",
    "399001.SZ",
    "000300.SH",
    "000905.SH",
    "000852.SH",
)


def _to_float(val: Any, default: float = 0.0) -> float:
    """安全将字符串或任意值转为浮点数；对空值、无效格式及 NaN 返回默认值。"""
    if val is None or val == "":
        return default
    try:
        f = float(val)
        return default if f != f else f
    except (TypeError, ValueError):
        return default


class BaoStockBatchProvider:
    """BaoStock 免费精补与备源（单连接串行，严禁多线程并发）。

    职责：
    1. hist_st_flags：补齐逐日历史 isST 与 tradestatus（根治静态 current name 未来函数）
    2. index_daily：Free 档宽基指数日线备源（当通达信主站不可用时自动无缝回退）
    3. intraday_bar：按需拉取历史分钟 K 线
    """

    name = "baostock"
    capabilities = frozenset({"hist_st_flags", "index_daily", "intraday_bar"})

    def __init__(self, *, bs_module: Any = None) -> None:
        """初始化适配器；支持通过 ``bs_module`` 注入 Mock 对象实现离线单元测试。"""
        self._bs_module = bs_module

    def _bs(self):
        """惰性获取 ``baostock`` 模块，避免未安装该依赖的环境在导入期报错。"""
        if self._bs_module is not None:
            return self._bs_module
        import baostock as bs

        return bs

    @staticmethod
    def _to_iso(d: str) -> str:
        """将紧凑日期 ``YYYYMMDD``（或带短横线格式）转换为 BaoStock 要求的 ``YYYY-MM-DD``。"""
        s = d.replace("-", "")[:8]
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"

    def fetch(self, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        """按表名串行抓取 BaoStock 数据，并在 ``finally`` 中确保登出释放单连接会话。

        参数：
        - ``table``：``"index_daily"``、``"hist_st_flags"`` 或 ``"intraday_bar"``；
        - ``start_date`` / ``end_date`` / ``trade_date``：查询日期区间；
        - ``index_codes``（仅 ``index_daily``）：目标指数代码列表，默认使用 ``DEFAULT_INDEX_CODES``；
        - ``symbols`` / ``symbol``（``hist_st_flags`` / ``intraday_bar``）：个股代码列表；
        - ``frequency``（仅 ``intraday_bar``）：K 线周期，默认 ``"60"``（60 分钟）。

        返回：
        - 原始或已单位对齐的记录字典列表。
        """
        if table not in self.capabilities:
            raise ValueError(f"unsupported table for baostock: {table}")

        bs = self._bs()
        td_fallback = str(kwargs.get("trade_date") or "").replace("-", "")[:8]
        start_raw = str(kwargs.get("start_date") or td_fallback)
        end_raw = str(kwargs.get("end_date") or td_fallback)
        start_date = self._to_iso(start_raw)
        end_date = self._to_iso(end_raw)

        # 分支 1：宽基指数日线（统一换算 amount 为千元、保留 amount_yuan 为元）
        if table == "index_daily":
            codes: list[Any] = list(kwargs.get("index_codes") or DEFAULT_INDEX_CODES)
            fields = "date,code,open,high,low,close,preclose,volume,amount,pctChg"
            rows: list[dict[str, Any]] = []
            lg = bs.login()
            if str(lg.error_code) != "0":
                raise RuntimeError(f"BaoStock login failed: {lg.error_msg}")
            try:
                for raw_code in codes:
                    sym = SymbolNormalizer.normalize(raw_code, asset_type="index")
                    bs_code = SymbolNormalizer.to_baostock(sym)
                    rs = bs.query_history_k_data_plus(
                        bs_code,
                        fields,
                        start_date=start_date,
                        end_date=end_date,
                        frequency="d",
                        adjustflag="3",  # 不复权：宽基指数本身无复权，显式固定为 3
                    )
                    if str(rs.error_code) != "0":
                        logger.warning(f"BaoStock 指数查询失败 {bs_code}: {rs.error_msg}")
                        continue
                    while rs.next():
                        rec = dict(zip(rs.fields, rs.get_row_data(), strict=False))
                        op = _to_float(rec.get("open"))
                        hi = _to_float(rec.get("high"))
                        lo = _to_float(rec.get("low"))
                        cl = _to_float(rec.get("close"))
                        pc = _to_float(rec.get("preclose"))
                        vol = _to_float(rec.get("volume"))
                        # BaoStock amount 为元，换算为 index_daily 标准千元 + 元
                        amt_yuan = _to_float(rec.get("amount"))
                        amt_k = round(amt_yuan / 1000.0, 4)
                        chg = round(cl - pc, 4) if pc > 0 else 0.0
                        pct = _to_float(rec.get("pctChg")) if rec.get("pctChg") not in (None, "") else (
                            round((cl / pc - 1.0) * 100.0, 4) if pc > 0 else 0.0
                        )
                        rows.append(
                            {
                                "code": sym.code,
                                "exchange": sym.exchange,
                                "asset_type": "index",
                                "trade_date": str(rec.get("date") or "").replace("-", "")[:8],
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
            finally:
                bs.logout()
            return rows

        # 分支 2：个股历史 ST/停牌状态或分钟 K 线（要求显式传入 symbols 或 symbol）
        symbols: list[Any] = list(kwargs.get("symbols") or [])
        if not symbols and kwargs.get("symbol"):
            symbols = [kwargs["symbol"]]
        if not symbols:
            return []

        frequency = "d" if table == "hist_st_flags" else str(kwargs.get("frequency", "60"))
        fields = (
            "date,code,tradestatus,isST"
            if table == "hist_st_flags"
            else "date,time,code,open,high,low,close,volume,amount"
        )

        rows = []
        lg = bs.login()
        if str(lg.error_code) != "0":
            raise RuntimeError(f"BaoStock login failed: {lg.error_msg}")
        try:
            for sym in symbols:
                bs_code = SymbolNormalizer.to_baostock(sym, asset_type="stock")
                rs = bs.query_history_k_data_plus(
                    bs_code,
                    fields,
                    start_date=start_date,
                    end_date=end_date,
                    frequency=frequency,
                    adjustflag="3",  # 不复权
                )
                if str(rs.error_code) != "0":
                    logger.warning(f"BaoStock 查询失败 {bs_code}: {rs.error_msg}")
                    continue
                while rs.next():
                    vals = rs.get_row_data()
                    rows.append(dict(zip(rs.fields, vals, strict=False)))
        finally:
            bs.logout()
        return rows
