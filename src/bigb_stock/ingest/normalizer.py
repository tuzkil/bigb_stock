"""多源行情数据统一清洗与标准化网关（DataNormalizer）。

所属层级：Tier 1 行情湖入湖清洗层（``ingest``）。
核心架构红线：
1. **统一证券主键与零 ``ts_code`` 存储**：所有上游记录（Tushare / 通达信 / BaoStock /
   东方财富等）必须在此网关完成代码剥离与标准化，统一落盘为联合主键 ``(code, exchange)``
   + ``asset_type`` + 8 位紧凑日期 ``YYYYMMDD``，严禁向 Parquet 行情湖写入 ``ts_code`` 列；
2. **统一金额与派生字段口径**：
   - ``daily_kline.amount_yuan`` 统一换算为元（自动识别 Tushare 千元与通用元单位），并补算
     ``amplitude_pct``；
   - 免费东财资金流 ``moneyflow_em`` 与 Pro ``moneyflow`` 分离清洗，永不混表；
3. **主键幂等去重与确定性排序**：每张表均按主键字典去重并按主键升序输出，保证同一批数据的
   Parquet 文件内容可复现；
4. **入湖前轻量质量门禁**：通过 ``check_quality`` 检测空分区、行数异常、主键重复与收盘价失效比例。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from bigb_stock.core.symbols import AssetType, NormalizedSymbol, SymbolNormalizer
from bigb_stock.ingest.local_calc import compute_amplitude_pct


@dataclass(frozen=True, slots=True)
class QualityReport:
    """单分区数据标准化后的轻量质量校验报告。

    字段说明：
    - ``table``：逻辑表名；
    - ``row_count``：当前分区记录数；
    - ``duplicate_count``：检测到的 ``(code, exchange, trade_date)`` 主键重复行数；
    - ``null_close_ratio``：日线收盘价 ``<= 0`` 的异常行占比（仅 ``daily_kline`` 统计）；
    - ``warnings``：触发的异常提示列表。
    """

    table: str
    row_count: int
    duplicate_count: int
    null_close_ratio: float
    warnings: list[str]

    @property
    def ok(self) -> bool:
        """无任何质量告警时返回 ``True``。"""
        return not self.warnings


def _norm_date(val: Any) -> str:
    """将日期对象或字符串严格标准化为 8 位 ``YYYYMMDD``；无法解析时抛出 ``ValueError``。"""
    if isinstance(val, datetime):
        return val.strftime("%Y%m%d")
    if isinstance(val, date):
        return val.strftime("%Y%m%d")
    s = str(val or "").strip().replace("-", "")
    if len(s) >= 8 and s[:8].isdigit():
        return s[:8]
    raise ValueError(f"invalid trade_date: {val!r}")


def _norm_optional_date(val: Any) -> str | None:
    """标准化可选日期字段（如 ``delist_date`` / ``out_date``），空值或非法值返回 ``None``。"""
    if val is None or val == "":
        return None
    try:
        return _norm_date(val)
    except ValueError:
        return None


def _to_float(val: Any, default: float = 0.0) -> float:
    """安全转为浮点数，空值、无法解析字符串及 ``NaN`` 统一回退为 ``default``。"""
    if val is None or val == "":
        return default
    try:
        f = float(val)
        return default if f != f else f
    except (TypeError, ValueError):
        return default


def _to_optional_float(val: Any) -> float | None:
    """安全转为可选浮点数（保留 ``None`` 以区分“上游未提供/停牌缺失”与数值 ``0.0``）。"""
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if f != f else f
    except (TypeError, ValueError):
        return None


def _to_int(val: Any, default: int = 0) -> int:
    """安全转为整数（经浮点四舍五入），空值、非法值及 ``NaN`` 返回 ``default``。"""
    if val is None or val == "":
        return default
    try:
        f = float(val)
        return default if f != f else int(round(f))
    except (TypeError, ValueError):
        return default


def _extract_symbol(
    row: dict[str, Any],
    *,
    asset_type: AssetType = "stock",
    source: str | None = None,
    raw_keys: tuple[str, ...] = ("ts_code", "symbol", "code"),
) -> NormalizedSymbol | None:
    """从原始记录中按优先级提取并规范化证券标识，无法识别时返回 ``None``。

    提取顺序：
    1. 若同时存在 ``code`` 与 ``exchange`` 列，直接联合解析；
    2. 否则依次尝试 ``raw_keys``（默认 ``ts_code`` -> ``symbol`` -> ``code``）。
    """
    # 若已具备标准 (code, exchange) 列则优先组合解析
    if row.get("code") and row.get("exchange"):
        try:
            return SymbolNormalizer.normalize(
                str(row["code"]),
                exchange=str(row["exchange"]),
                asset_type=asset_type,
                source=source,
            )
        except ValueError:
            pass

    for key in raw_keys:
        val = row.get(key)
        if val is None or str(val).strip() == "":
            continue
        try:
            return SymbolNormalizer.normalize(str(val), asset_type=asset_type, source=source)
        except ValueError:
            continue
    return None


class DataNormalizer:
    """统一标准化网关：多源对齐 (code, exchange, asset_type) + YYYYMMDD，成交额统一元，存储零 ts_code。"""

    def __init__(self, market: str = "CN_A") -> None:
        """初始化标准化网关（默认面向中国 A 股市场 ``CN_A``）。"""
        self._market = market

    def normalize_daily_kline(
        self,
        rows: list[dict[str, Any]],
        source: str,
        amount_unit: str | None = None,
    ) -> list[dict[str, Any]]:
        """标准化不复权个股日线（``daily_kline``）。

        处理要点：
        - Tushare ``daily.amount`` 默认单位为千元（``k_yuan``），自动乘以 1000 统一至 ``amount_yuan``；
        - 若输入已含 ``amount_yuan`` 列则直接使用，避免二次放大；
        - 同步计算 ``amplitude_pct`` 振幅字段，并按 ``(code, exchange, trade_date)`` 去重排序。
        """
        if amount_unit is None:
            amount_unit = "k_yuan" if source == "tushare" else "yuan"
        amount_mult = 1000.0 if amount_unit == "k_yuan" else 1.0

        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(row, asset_type="stock", source=source)
            if sym is None:
                continue
            td = _norm_date(row.get("trade_date") or row.get("date"))
            op = _to_float(row.get("open"))
            hi = _to_float(row.get("high"))
            lo = _to_float(row.get("low"))
            cl = _to_float(row.get("close"))
            pc = _to_float(row.get("pre_close") if row.get("pre_close") is not None else row.get("preclose"))
            vol = _to_float(row.get("vol") if row.get("vol") is not None else row.get("volume"))
            if row.get("amount_yuan") is not None:
                amt_yuan = _to_float(row.get("amount_yuan"))
            else:
                amt_yuan = _to_float(row.get("amount")) * amount_mult

            rec = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": sym.asset_type,
                "trade_date": td,
                "open": op,
                "high": hi,
                "low": lo,
                "close": cl,
                "pre_close": pc,
                "vol": vol,
                "amount_yuan": amt_yuan,
                "amplitude_pct": compute_amplitude_pct(hi, lo, pc, op),
                "source": source,
            }
            seen[(sym.code, sym.exchange, td)] = rec
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_adj_factor(
        self,
        rows: list[dict[str, Any]],
        source: str,
    ) -> list[dict[str, Any]]:
        """标准化每日复权因子（``adj_factor``）；自动剔除 ``<= 0`` 的非法因子防止动态前复权除零。"""
        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(row, asset_type="stock", source=source)
            if sym is None:
                continue
            td = _norm_date(row.get("trade_date"))
            factor = _to_float(row.get("adj_factor"), default=-1.0)
            # 复权因子必须严格为正，否则会导致 PointInTimeReader 动态前复权价格失真或除零
            if factor <= 0:
                continue
            seen[(sym.code, sym.exchange, td)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": sym.asset_type,
                "trade_date": td,
                "adj_factor": factor,
                "source": source,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_daily_basic(
        self,
        rows: list[dict[str, Any]],
        source: str,
    ) -> list[dict[str, Any]]:
        """标准化每日基本面与市值指标（``daily_basic``），量比与股本列保留可选空值语义。"""
        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(row, asset_type="stock", source=source)
            if sym is None:
                continue
            td = _norm_date(row.get("trade_date"))
            seen[(sym.code, sym.exchange, td)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": sym.asset_type,
                "trade_date": td,
                "turnover_rate": _to_float(row.get("turnover_rate")),
                "turnover_rate_f": _to_float(row.get("turnover_rate_f")),
                "volume_ratio": _to_optional_float(row.get("volume_ratio")),
                "total_share": _to_optional_float(row.get("total_share")),
                "float_share": _to_optional_float(row.get("float_share")),
                "free_share": _to_optional_float(row.get("free_share")),
                "total_mv": _to_float(row.get("total_mv")),
                "circ_mv": _to_float(row.get("circ_mv")),
                "source": source,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_hist_st_flags(
        self,
        rows: list[dict[str, Any]],
        source: str = "baostock",
    ) -> list[dict[str, Any]]:
        """标准化逐日历史 ST 与交易状态表（``hist_st_flags``），用于无前视偏差的因果回测过滤。"""
        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(
                row,
                asset_type="stock",
                source=source,
                raw_keys=("code", "ts_code", "symbol"),
            )
            if sym is None:
                continue
            td = _norm_date(row.get("date") or row.get("trade_date"))
            raw_st = str(row.get("isST") if row.get("isST") is not None else row.get("is_st", "0")).strip()
            raw_status = str(
                row.get("tradestatus")
                if row.get("tradestatus") is not None
                else row.get("trade_status", row.get("is_trading", "1"))
            ).strip()
            seen[(sym.code, sym.exchange, td)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": sym.asset_type,
                "trade_date": td,
                "is_st": raw_st in {"1", "true", "True", "TRUE"},
                "is_trading": raw_status in {"1", "true", "True", "TRUE"},
                "source": source,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_stk_limit(
        self,
        rows: list[dict[str, Any]],
        source: str = "tushare",
    ) -> list[dict[str, Any]]:
        """标准化个股每日涨跌停价表（``stk_limit``，兼容 Pro 官方源与 Free 档本地精确公式源）。"""
        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(row, asset_type="stock", source=source)
            if sym is None:
                continue
            td = _norm_date(row.get("trade_date"))
            seen[(sym.code, sym.exchange, td)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": sym.asset_type,
                "trade_date": td,
                "up_limit": round(_to_float(row.get("up_limit")), 4),
                "down_limit": round(_to_float(row.get("down_limit")), 4),
                "pre_close": round(_to_float(row.get("pre_close")), 4),
                "source": source,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_index_daily(
        self,
        rows: list[dict[str, Any]],
        source: str = "tushare",
    ) -> list[dict[str, Any]]:
        """标准化宽基指数日线（``index_daily``），保留千元 ``amount`` 与元 ``amount_yuan`` 双列并补算振幅。"""
        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(row, asset_type="index", source=source)
            if sym is None:
                continue
            td = _norm_date(row.get("trade_date") or row.get("date"))
            op = _to_float(row.get("open"))
            hi = _to_float(row.get("high"))
            lo = _to_float(row.get("low"))
            cl = _to_float(row.get("close"))
            pc = _to_float(row.get("pre_close"))
            amt = _to_float(row.get("amount"))
            amt_yuan = _to_float(row.get("amount_yuan")) if row.get("amount_yuan") is not None else amt * 1000.0
            seen[(sym.code, sym.exchange, td)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": "index",
                "trade_date": td,
                "open": op,
                "high": hi,
                "low": lo,
                "close": cl,
                "pre_close": pc,
                "change": _to_float(row.get("change")),
                "pct_chg": _to_float(row.get("pct_chg")),
                "vol": _to_float(row.get("vol") if row.get("vol") is not None else row.get("volume")),
                "amount": amt,
                "amount_yuan": amt_yuan,
                "amplitude_pct": compute_amplitude_pct(hi, lo, pc, op),
                "source": source,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_moneyflow(
        self,
        rows: list[dict[str, Any]],
        source: str = "tushare",
    ) -> list[dict[str, Any]]:
        """标准化 Tushare Pro 个股资金流（``moneyflow``，分档买卖量额结构，与东财口径物理隔离）。"""
        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(row, asset_type="stock", source=source)
            if sym is None:
                continue
            td = _norm_date(row.get("trade_date"))
            seen[(sym.code, sym.exchange, td)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": sym.asset_type,
                "trade_date": td,
                "buy_sm_vol": _to_int(row.get("buy_sm_vol")),
                "buy_sm_amount": _to_float(row.get("buy_sm_amount")),
                "sell_sm_vol": _to_int(row.get("sell_sm_vol")),
                "sell_sm_amount": _to_float(row.get("sell_sm_amount")),
                "buy_md_vol": _to_int(row.get("buy_md_vol")),
                "buy_md_amount": _to_float(row.get("buy_md_amount")),
                "sell_md_vol": _to_int(row.get("sell_md_vol")),
                "sell_md_amount": _to_float(row.get("sell_md_amount")),
                "buy_lg_vol": _to_int(row.get("buy_lg_vol")),
                "buy_lg_amount": _to_float(row.get("buy_lg_amount")),
                "sell_lg_vol": _to_int(row.get("sell_lg_vol")),
                "sell_lg_amount": _to_float(row.get("sell_lg_amount")),
                "buy_elg_vol": _to_int(row.get("buy_elg_vol")),
                "buy_elg_amount": _to_float(row.get("buy_elg_amount")),
                "sell_elg_vol": _to_int(row.get("sell_elg_vol")),
                "sell_elg_amount": _to_float(row.get("sell_elg_amount")),
                "net_mf_vol": _to_int(row.get("net_mf_vol")),
                "net_mf_amount": _to_float(row.get("net_mf_amount")),
                "source": source,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_moneyflow_em(
        self,
        rows: list[dict[str, Any]],
        source: str = "eastmoney",
    ) -> list[dict[str, Any]]:
        """标准化免费东财资金流（严格写入隔离表 moneyflow_em，单位统一万元）。"""
        seen: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in rows:
            sym = _extract_symbol(row, asset_type="stock", source=source)
            if sym is None:
                continue
            td = _norm_date(row.get("trade_date") or row.get("date"))
            seen[(sym.code, sym.exchange, td)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": "stock",
                "trade_date": td,
                "main_net_wan": round(_to_float(row.get("main_net_wan")), 4),
                "elg_net_wan": round(_to_float(row.get("elg_net_wan")), 4),
                "lg_net_wan": round(_to_float(row.get("lg_net_wan")), 4),
                "md_net_wan": round(_to_float(row.get("md_net_wan")), 4),
                "sm_net_wan": round(_to_float(row.get("sm_net_wan")), 4),
                "main_net_pct": round(_to_float(row.get("main_net_pct")), 4),
                "mf_turnover_wan": round(_to_float(row.get("mf_turnover_wan")), 4),
                "source": source,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_sw_classify(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """标准化申万行业中文名称字典（sw_classify）。"""
        seen: dict[tuple[str, str], dict[str, Any]] = {}
        for row in rows:
            raw_idx = str(row.get("index_code") or "").strip()
            if not raw_idx:
                continue
            try:
                sec = SymbolNormalizer.normalize(raw_idx, asset_type="sector", source="tushare")
            except ValueError:
                continue
            seen[(sec.code, sec.exchange)] = {
                "sector_code": sec.code,
                "sector_exchange": sec.exchange,
                "index_code": sec.full_code,
                "industry_name": str(row["industry_name"]) if row.get("industry_name") is not None else None,
                "parent_code": str(row["parent_code"]) if row.get("parent_code") is not None else None,
                "level": str(row["level"]) if row.get("level") is not None else None,
                "industry_code": str(row["industry_code"]) if row.get("industry_code") is not None else None,
                "is_pub": str(row["is_pub"]) if row.get("is_pub") is not None else None,
                "src": str(row.get("src") or "SW2021"),
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_stock_company(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """标准化上市公司信息表（省/市/主营业务）。"""
        seen: dict[tuple[str, str], dict[str, Any]] = {}
        for row in rows:
            raw_ts = row.get("ts_code")
            if raw_ts:
                try:
                    sym = SymbolNormalizer.normalize(str(raw_ts), asset_type="stock")
                except ValueError:
                    continue
            else:
                sym = _extract_symbol(row, asset_type="stock")
                if sym is None:
                    continue
            seen[(sym.code, sym.exchange)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": "stock",
                "chairman": str(row["chairman"]) if row.get("chairman") is not None else None,
                "manager": str(row["manager"]) if row.get("manager") is not None else None,
                "province": str(row["province"]) if row.get("province") is not None else None,
                "city": str(row["city"]) if row.get("city") is not None else None,
                "main_business": str(row["main_business"]) if row.get("main_business") is not None else None,
                "business_scope": str(row["business_scope"]) if row.get("business_scope") is not None else None,
                "setup_date": _norm_optional_date(row.get("setup_date")),
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_stock_basic(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """标准化股票基础维度表（``stock_basic``），自动派生板块 ``board`` 并剔除 ``ts_code``。"""
        seen: dict[tuple[str, str], dict[str, Any]] = {}
        for row in rows:
            raw_ts = row.get("ts_code")
            if raw_ts:
                try:
                    sym = SymbolNormalizer.normalize(str(raw_ts), asset_type="stock")
                except ValueError:
                    continue
            else:
                sym = _extract_symbol(row, asset_type="stock")
                if sym is None:
                    continue
            seen[(sym.code, sym.exchange)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": "stock",
                "board": sym.board,
                "name": str(row["name"]) if row.get("name") is not None else None,
                "area": str(row["area"]) if row.get("area") is not None else None,
                "industry": str(row["industry"]) if row.get("industry") is not None else None,
                "market": str(row["market"]) if row.get("market") is not None else None,
                "list_status": str(row["list_status"]) if row.get("list_status") is not None else None,
                "list_date": _norm_optional_date(row.get("list_date")),
                "delist_date": _norm_optional_date(row.get("delist_date")),
                "is_hs": str(row["is_hs"]) if row.get("is_hs") is not None else None,
            }
        return [seen[k] for k in sorted(seen.keys())]

    def normalize_sw_members(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """标准化申万行业历史成分变更表（``sw_members``），同时规范化行业代码与成分股代码。"""
        out: list[dict[str, Any]] = []
        for row in rows:
            raw_idx = str(row.get("index_code") or "").strip()
            raw_con = str(row.get("con_code") or "").strip()
            try:
                sec = SymbolNormalizer.normalize(raw_idx, asset_type="sector", source="tushare")
                if raw_con:
                    mem = SymbolNormalizer.normalize(raw_con, asset_type="stock")
                else:
                    mem_opt = _extract_symbol(row, asset_type="stock")
                    if mem_opt is None:
                        continue
                    mem = mem_opt
            except ValueError:
                continue
            out.append(
                {
                    "sector_code": sec.code,
                    "sector_exchange": sec.exchange,
                    "index_code": sec.full_code,
                    "code": mem.code,
                    "exchange": mem.exchange,
                    "asset_type": "stock",
                    "in_date": _norm_optional_date(row.get("in_date")),
                    "out_date": _norm_optional_date(row.get("out_date")),
                    "is_new": str(row["is_new"]) if row.get("is_new") is not None else None,
                }
            )
        out.sort(key=lambda r: (r["sector_code"], r["code"], r["exchange"], r["in_date"] or ""))
        return out

    def normalize_namechange(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """标准化股票历史更名表（``namechange``），支撑按历史日期精确反推 ST/摘帽状态。"""
        out: list[dict[str, Any]] = []
        for row in rows:
            sym = _extract_symbol(row, asset_type="stock")
            if sym is None:
                continue
            out.append(
                {
                    "code": sym.code,
                    "exchange": sym.exchange,
                    "asset_type": "stock",
                    "name": str(row["name"]) if row.get("name") is not None else None,
                    "start_date": _norm_optional_date(row.get("start_date")),
                    "end_date": _norm_optional_date(row.get("end_date")),
                    "ann_date": _norm_optional_date(row.get("ann_date")),
                    "change_reason": str(row["change_reason"]) if row.get("change_reason") is not None else None,
                }
            )
        out.sort(key=lambda r: (r["code"], r["exchange"], r["start_date"] or ""))
        return out

    def normalize_trade_cal(
        self,
        rows: list[dict[str, Any]],
        default_exchange: str = "SSE",
    ) -> list[dict[str, Any]]:
        """标准化交易所交易日历（``trade_cal``），统一布尔开市标记与上一交易日字段。"""
        seen: dict[tuple[str, str], dict[str, Any]] = {}
        for row in rows:
            cd = _norm_optional_date(row.get("cal_date") or row.get("trade_date"))
            if not cd:
                continue
            ex = str(row.get("exchange") or default_exchange).strip().upper()
            raw_open = row.get("is_open")
            if isinstance(raw_open, bool):
                is_open = raw_open
            else:
                is_open = str(raw_open).strip().lower() in {"1", "true", "t"}
            seen[(ex, cd)] = {
                "exchange": ex,
                "cal_date": cd,
                "is_open": is_open,
                "pretrade_date": _norm_optional_date(row.get("pretrade_date")),
            }
        return [seen[k] for k in sorted(seen.keys())]

    def check_quality(
        self,
        table: str,
        rows: list[dict[str, Any]],
        min_rows: int = 1000,
    ) -> QualityReport:
        """在分区落盘前执行轻量级数据质量门禁检查。

        检查项：
        1. 分区非空校验；
        2. 全市场核心表（``daily_kline`` / ``daily_basic`` / ``adj_factor``）最小行数下限；
        3. ``(code, exchange, trade_date)`` 联合主键唯一性；
        4. ``daily_kline`` 收盘价异常（``<= 0``）比例不得超过 5%。
        """
        warnings: list[str] = []
        n = len(rows)
        if n == 0:
            warnings.append(f"{table}: empty partition")
            return QualityReport(table, 0, 0, 1.0, warnings)
        if table in {"daily_kline", "daily_basic", "adj_factor"} and n < min_rows:
            warnings.append(f"{table}: row count {n} < {min_rows}")

        keys = [(r.get("code"), r.get("exchange"), r.get("trade_date")) for r in rows]
        dup_cnt = len(keys) - len(set(keys))
        if dup_cnt > 0:
            warnings.append(f"{table}: detected {dup_cnt} duplicate (code, exchange, trade_date)")

        null_close_ratio = 0.0
        if table == "daily_kline":
            bad = sum(1 for r in rows if _to_float(r.get("close"), 0.0) <= 0)
            null_close_ratio = bad / n
            if null_close_ratio > 0.05:
                warnings.append(f"{table}: invalid close ratio {null_close_ratio:.2%} > 5%")

        return QualityReport(
            table=table,
            row_count=n,
            duplicate_count=dup_cnt,
            null_close_ratio=round(null_close_ratio, 4),
            warnings=warnings,
        )
