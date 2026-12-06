"""按股/年 Parquet 逐笔明细库高速查询、筹码分布与主力大单攻击时间轴引擎（DuckDB 驱动）。

所属层级：``bigb_stock.l2`` 查询与微结构分析层（严格只读，零常驻后台内存）。
核心性能优势：
- 因为原始逐笔已转置为 ``<store_dir>/<EXCHANGE>/<CODE>/<YYYY>.parquet``，查询单只股票跨月/跨年的
  逐笔成交时，``L2TickStore`` 仅定位并顺读该股票对应年份的 1~N 个文件，彻底避免全市场扫描与解压，
  机械硬盘亦可达到 0.1~0.5 秒响应、单次内存占用 < 150 MB；
- 支持一键生成轻量级只读 DuckDB 视图文件（``l2_ticks.duckdb``，仅数 KB），方便在 DataGrip /
  DBeaver / Python 中直接编写标准 SQL 分析任意标的与时间段。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from bigb_stock.core.symbols import NormalizedSymbol, SymbolNormalizer
from bigb_stock.l2.aggregator import DEFAULT_LARGE_ORDER_YUAN, DEFAULT_SUPER_ORDER_YUAN
from bigb_stock.l2.parser import empty_l2_ticks_df


def _parse_time_filter_to_ms(raw: str | int | None) -> int | None:
    """将时间筛选条件（如 ``"09:30:00"`` / ``"09:30"`` / ``93000000``）转为 ``HHMMSSmmm`` 毫秒整数。"""
    if raw is None:
        return None
    if isinstance(raw, int):
        return raw * 1000 if raw <= 240000 else raw
    s = str(raw).strip()
    if not s:
        return None
    if ":" in s:
        parts = s.split(".")[0].split(":")
        h = int(parts[0])
        m = int(parts[1]) if len(parts) > 1 else 0
        sec = int(parts[2]) if len(parts) > 2 else 0
        ms = int(s.split(".")[1][:3].ljust(3, "0")) if "." in s else 0
        return (h * 10000 + m * 100 + sec) * 1000 + ms
    val = int(s)
    return val * 1000 if val <= 240000 else val


def format_time_ms(ms: int) -> str:
    """将 ``HHMMSSmmm`` 毫秒整数格式化为可读时间字符串 ``HH:MM:SS``。"""
    sec_total = int(ms) // 1000
    hh = sec_total // 10000
    mm = (sec_total % 10000) // 100
    ss = sec_total % 100
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


class L2TickStore:
    """按「股票 + 年份」组织的 Level-2 逐笔明细只读查询引擎（嵌入式 DuckDB，零后台常驻）。"""

    def __init__(
        self,
        store_dir: str | Path,
        *,
        memory_limit: str = "512MB",
        threads: int = 2,
    ) -> None:
        """初始化逐笔存储目录与 DuckDB 低内存约束（适配飞牛 8GB RAM 环境）。"""
        self.store_dir = Path(store_dir)
        self.memory_limit = memory_limit
        self.threads = max(1, int(threads))

    def _connect(self) -> duckdb.DuckDBPyConnection:
        """打开带严格内存与线程上限的内存级只读 DuckDB 会话。"""
        con = duckdb.connect(":memory:")
        con.execute(f"SET memory_limit='{self.memory_limit}'")
        con.execute(f"SET threads={self.threads}")
        return con

    @staticmethod
    def _norm_sym(symbol: str | NormalizedSymbol) -> NormalizedSymbol:
        """按股票语义归一化证券代码（支持 ``002677`` / ``002677.SZ`` / ``sz002677`` 等）。"""
        if isinstance(symbol, NormalizedSymbol):
            return symbol
        return SymbolNormalizer.normalize(symbol, asset_type="stock")

    def list_symbol_files(
        self,
        symbol: str | NormalizedSymbol,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> list[Path]:
        """精确定位目标股票在指定日期区间内需要读取的年度 Parquet 文件列表（不扫描其他股票）。"""
        sym = self._norm_sym(symbol)
        sym_dir = self.store_dir / sym.exchange / sym.code
        if not sym_dir.exists():
            return []
        y_start = int(start_date.replace("-", "")[:4]) if start_date else 0
        y_end = int(end_date.replace("-", "")[:4]) if end_date else 9999
        matched: list[Path] = []
        for p in sorted(sym_dir.glob("*.parquet")):
            if p.stem.isdigit() and y_start <= int(p.stem) <= y_end:
                matched.append(p)
        return matched

    def query_ticks(
        self,
        symbol: str | NormalizedSymbol,
        start_date: str,
        end_date: str | None = None,
        *,
        side: str | None = None,
        min_amount_yuan: float | None = None,
        min_parent_yuan: float | None = None,
        start_time: str | int | None = None,
        end_time: str | int | None = None,
        limit: int | None = None,
    ) -> pl.DataFrame:
        """按证券与日期区间毫秒级查询逐笔成交明细（支持方向、成交额/母单额与时段过滤）。

        参数：
            symbol: 证券代码（如 ``"002677.SZ"`` 或 ``"600732"``）。
            start_date: 起始交易日（``YYYYMMDD`` 或 ``YYYY-MM-DD``）。
            end_date: 结束交易日（缺省等于 ``start_date``）。
            side: 可选内外盘方向筛选（``"B"`` / ``"S"``）。
            min_amount_yuan: 可选单笔成交额下限（元）。
            min_parent_yuan: 可选主动方原始母单规模下限（元，自动兼容有/无 ``order_volume``）。
            start_time / end_time: 可选日内时段边界（如 ``"09:30:00"`` ~ ``"10:00:00"``）。
            limit: 可选最大返回条数。
        """
        s_clean = start_date.replace("-", "").strip()[:8]
        e_clean = (end_date or start_date).replace("-", "").strip()[:8]
        files = self.list_symbol_files(symbol, start_date=s_clean, end_date=e_clean)
        if not files:
            return empty_l2_ticks_df()

        file_list = [str(p) for p in files]
        where_parts = ["trade_date >= ?", "trade_date <= ?"]
        params: list[Any] = [s_clean, e_clean]

        if side:
            where_parts.append("side = ?")
            params.append(side.strip().upper())
        if min_amount_yuan is not None and min_amount_yuan > 0:
            where_parts.append("amount >= ?")
            params.append(float(min_amount_yuan))
        if min_parent_yuan is not None and min_parent_yuan > 0:
            # 主动方原始母单金额：优先用 order_volume * (order_price > 0 ? order_price : price)，无委托量时回退单笔额
            parent_expr = """
                CASE
                    WHEN side = 'B' AND buy_order_volume > 0
                        THEN CAST(buy_order_volume AS DOUBLE) * CASE WHEN buy_order_price > 0 THEN buy_order_price ELSE price END
                    WHEN side = 'S' AND sale_order_volume > 0
                        THEN CAST(sale_order_volume AS DOUBLE) * CASE WHEN sale_order_price > 0 THEN sale_order_price ELSE price END
                    ELSE amount
                END
            """
            where_parts.append(f"({parent_expr}) >= ?")
            params.append(float(min_parent_yuan))

        t_start = _parse_time_filter_to_ms(start_time)
        t_end = _parse_time_filter_to_ms(end_time)
        if t_start is not None:
            where_parts.append("trade_time_ms >= ?")
            params.append(t_start)
        if t_end is not None:
            where_parts.append("trade_time_ms <= ?")
            params.append(t_end)

        limit_sql = f" LIMIT {int(limit)}" if (limit is not None and int(limit) > 0) else ""
        sql = f"""
            SELECT *
            FROM read_parquet({file_list!r}, hive_partitioning=false, union_by_name=true)
            WHERE {" AND ".join(where_parts)}
            ORDER BY trade_date, trade_time_ms, tran_id
            {limit_sql}
        """
        con = self._connect()
        try:
            return con.sql(sql, params=params).pl()
        finally:
            con.close()

    def volume_profile(
        self,
        symbol: str | NormalizedSymbol,
        start_date: str,
        end_date: str | None = None,
        *,
        bins: int = 24,
        large_order_yuan: float = DEFAULT_LARGE_ORDER_YUAN,
    ) -> dict[str, Any]:
        """计算单只股票指定区间内的分价筹码分布（Volume Profile）、POC 筹码峰与 70% 价值区。"""
        sym = self._norm_sym(symbol)
        df = self.query_ticks(sym, start_date, end_date)
        if df.is_empty():
            return {
                "symbol": sym.full_code,
                "start_date": start_date.replace("-", "")[:8],
                "end_date": (end_date or start_date).replace("-", "")[:8],
                "total_vol": 0,
                "total_amount_yuan": 0.0,
                "poc_price": None,
                "value_area_low": None,
                "value_area_high": None,
                "bins": [],
            }

        p_min = float(df["price"].min())
        p_max = float(df["price"].max())
        n_bins = max(1, int(bins))
        span = p_max - p_min
        step = span / n_bins if span > 1e-9 else 0.01

        is_b = pl.col("side") == "B"
        is_s = pl.col("side") == "S"
        buy_ref = pl.when(pl.col("buy_order_price") > 0).then(pl.col("buy_order_price")).otherwise(pl.col("price"))
        sale_ref = pl.when(pl.col("sale_order_price") > 0).then(pl.col("sale_order_price")).otherwise(pl.col("price"))
        buy_parent = (
            pl.when(pl.col("buy_order_volume") > 0)
            .then(pl.col("buy_order_volume").cast(pl.Float64) * buy_ref)
            .otherwise(pl.col("amount"))
        )
        sale_parent = (
            pl.when(pl.col("sale_order_volume") > 0)
            .then(pl.col("sale_order_volume").cast(pl.Float64) * sale_ref)
            .otherwise(pl.col("amount"))
        )
        amt = pl.col("amount")
        large_signed = (
            pl.when(is_b & (buy_parent >= large_order_yuan))
            .then(amt)
            .when(is_s & (sale_parent >= large_order_yuan))
            .then(-amt)
            .otherwise(0.0)
        )

        bin_idx = (
            ((pl.col("price") - p_min) / step).floor().cast(pl.Int32).clip(0, n_bins - 1)
            if span > 1e-9
            else pl.lit(0, dtype=pl.Int32)
        )
        grouped = (
            df.with_columns(bin_idx.alias("_bin"))
            .group_by("_bin")
            .agg(
                pl.col("volume").sum().alias("vol"),
                amt.sum().alias("amount_yuan"),
                pl.when(is_b).then(amt).otherwise(0.0).sum().alias("active_buy_yuan"),
                pl.when(is_s).then(amt).otherwise(0.0).sum().alias("active_sell_yuan"),
                large_signed.sum().alias("large_net_yuan"),
            )
            .sort("_bin")
        )

        total_vol = int(df["volume"].sum())
        total_amt = float(df["amount"].sum())
        rows = grouped.to_dicts()
        bin_list: list[dict[str, Any]] = []
        for r in rows:
            bi = int(r["_bin"])
            lo = round(p_min + bi * step, 4)
            hi = round(p_min + (bi + 1) * step, 4) if span > 1e-9 else round(p_min, 4)
            v = int(r["vol"])
            bin_list.append(
                {
                    "price_low": lo,
                    "price_high": hi,
                    "price_mid": round((lo + hi) / 2.0, 4),
                    "vol": v,
                    "amount_yuan": round(float(r["amount_yuan"]), 2),
                    "active_buy_yuan": round(float(r["active_buy_yuan"]), 2),
                    "active_sell_yuan": round(float(r["active_sell_yuan"]), 2),
                    "large_net_yuan": round(float(r["large_net_yuan"]), 2),
                    "vol_share_pct": round(v / total_vol * 100.0, 2) if total_vol > 0 else 0.0,
                }
            )

        # POC（成交量最大价位）与 70% 价值区（按成交量降序累计至 70% 覆盖的价位上下界）
        poc_bin = max(bin_list, key=lambda x: x["vol"])
        sorted_by_vol = sorted(bin_list, key=lambda x: x["vol"], reverse=True)
        acc = 0
        va_bins: list[dict[str, Any]] = []
        for item in sorted_by_vol:
            va_bins.append(item)
            acc += item["vol"]
            if total_vol > 0 and acc / total_vol >= 0.70:
                break

        return {
            "symbol": sym.full_code,
            "start_date": start_date.replace("-", "")[:8],
            "end_date": (end_date or start_date).replace("-", "")[:8],
            "total_vol": total_vol,
            "total_amount_yuan": round(total_amt, 2),
            "poc_price": poc_bin["price_mid"],
            "value_area_low": min(b["price_low"] for b in va_bins),
            "value_area_high": max(b["price_high"] for b in va_bins),
            "bins": bin_list,
        }

    def whale_timeline(
        self,
        symbol: str | NormalizedSymbol,
        trade_date: str,
        *,
        min_parent_yuan: float = DEFAULT_SUPER_ORDER_YUAN,
        window_sec: int = 60,
        top_k: int = 20,
    ) -> list[dict[str, Any]]:
        """提取单只股票单日的主力大单/特大单攻击时间轴（可直接作为客观事实喂给 AI 复盘）。

        将母单规模 >= ``min_parent_yuan``（默认 100 万元）的主动成交按 ``window_sec`` 秒窗口聚合，
        返回金额最大的 ``top_k`` 次主力集中进攻/出货事件（含抢筹加价/折价砸盘标签）。
        """
        df = self.query_ticks(symbol, trade_date, trade_date, min_parent_yuan=min_parent_yuan)
        if df.is_empty():
            return []

        w_sec = max(1, int(window_sec))
        # 将 HHMMSSmmm 换算为当日秒数再按窗口分桶，避免 59 秒进位失真
        sec_of_day = (
            (pl.col("trade_time_ms") // 10_000_000) * 3600
            + ((pl.col("trade_time_ms") % 10_000_000) // 100_000) * 60
            + ((pl.col("trade_time_ms") % 100_000) // 1000)
        )
        bucket_sec = (sec_of_day // w_sec) * w_sec

        is_agg_b = (pl.col("side") == "B") & (pl.col("buy_order_price") > (pl.col("price") + 1e-6))
        is_agg_s = (
            (pl.col("side") == "S")
            & (pl.col("sale_order_price") > 0.0)
            & (pl.col("sale_order_price") < (pl.col("price") - 1e-6))
        )

        grouped = (
            df.filter(pl.col("side").is_in(["B", "S"]))
            .with_columns(bucket_sec.alias("_bsec"))
            .group_by(["_bsec", "side"])
            .agg(
                pl.col("trade_time_ms").min().alias("first_ms"),
                pl.col("trade_time_ms").max().alias("last_ms"),
                pl.len().alias("tick_count"),
                pl.col("volume").sum().alias("total_vol"),
                pl.col("amount").sum().alias("amount_yuan"),
                pl.col("price").first().alias("start_price"),
                pl.col("price").last().alias("end_price"),
                pl.when(is_agg_b | is_agg_s).then(pl.col("amount")).otherwise(0.0).sum().alias("agg_yuan"),
            )
            .sort("amount_yuan", descending=True)
            .head(max(1, int(top_k)))
            .sort("first_ms")
        )

        events: list[dict[str, Any]] = []
        for r in grouped.to_dicts():
            amt_yuan = float(r["amount_yuan"])
            vol = int(r["total_vol"])
            agg_ratio = (float(r["agg_yuan"]) / amt_yuan) if amt_yuan > 0 else 0.0
            side = str(r["side"])
            if side == "B":
                label = "主动抢筹扫单" if agg_ratio >= 0.5 else "主动大单买入"
            else:
                label = "主动折价砸盘" if agg_ratio >= 0.5 else "主动大单卖出"
            events.append(
                {
                    "time_start": format_time_ms(int(r["first_ms"])),
                    "time_end": format_time_ms(int(r["last_ms"])),
                    "side": side,
                    "label": label,
                    "amount_wan": round(amt_yuan / 10_000.0, 2),
                    "vol": vol,
                    "tick_count": int(r["tick_count"]),
                    "vwap": round(amt_yuan / vol, 4) if vol > 0 else 0.0,
                    "start_price": round(float(r["start_price"]), 4),
                    "end_price": round(float(r["end_price"]), 4),
                    "aggressive_ratio": round(agg_ratio, 4),
                }
            )
        return events

    def create_duckdb_view(self, db_path: str | Path) -> Path:
        """在指定路径创建/刷新极轻 DuckDB 视图库（仅数 KB），供 DataGrip / SQL 直接查全量逐笔明细。

        视图清单：
        - ``l2_ticks``：映射 ``<store_dir>/*/*/*.parquet`` 全部按股/年逐笔明细。
        """
        target = Path(db_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        glob_pat = str(self.store_dir.resolve() / "*" / "*" / "*.parquet")
        # 严格校验单引号防 SQL 字面量破坏
        safe_pat = glob_pat.replace("'", "''")
        con = duckdb.connect(str(target))
        try:
            con.execute(
                f"""
                CREATE OR REPLACE VIEW l2_ticks AS
                SELECT *
                FROM read_parquet('{safe_pat}', hive_partitioning=false, union_by_name=true)
                """
            )
        finally:
            con.close()
        return target
