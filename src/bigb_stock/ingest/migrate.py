"""历史种子 Parquet 行情湖无损架构迁移引擎。

所属层级：Tier 1 行情湖初始化与离线迁移层（``ingest``）。
核心职责：
1. 将历史多源种子目录（可能含旧版 ``ts_code``、混杂日期格式、千元成交额等）向量化重写为
   bigb_stock 统一架构：``(code, exchange, asset_type)`` + 8 位紧凑 ``YYYYMMDD`` +
   ``amount_yuan``（元）+ ``amplitude_pct``，并在落盘前通过断言强校验零 ``ts_code`` 泄漏；
2. 支持多级种子目录按优先级升序合并（靠后目录覆盖重叠日期/记录）；
3. 支持 ``overwrite=False`` 幂等断点续跑与 ``ThreadPoolExecutor`` 分区并发加速；
4. 迁移结束后同步回写各表最新水位至 DuckDB 元数据目录（``db/catalog.duckdb``）。
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

from bigb_stock.ingest.storage import MetaCatalog, partition_path, write_df_parquet_atomic

# 默认参与迁移的 7 张按日分区核心行情表
DAILY_TABLES: tuple[str, ...] = (
    "daily_kline",
    "adj_factor",
    "daily_basic",
    "stk_limit",
    "index_daily",
    "moneyflow",
    "hist_st_flags",
)

# 合法交易所后缀白名单（沪/深/北/中证指数/申万行业）
_VALID_EXCHANGES = ("SH", "SZ", "BJ", "CSI", "SI")

# Pro 资金流表中需强制转为 Int64 的成交量列
_MONEYFLOW_VOL_COLS: tuple[str, ...] = (
    "buy_sm_vol",
    "sell_sm_vol",
    "buy_md_vol",
    "sell_md_vol",
    "buy_lg_vol",
    "sell_lg_vol",
    "buy_elg_vol",
    "sell_elg_vol",
    "net_mf_vol",
)

# Pro 资金流表中需强制转为 Float64 的成交额列
_MONEYFLOW_AMT_COLS: tuple[str, ...] = (
    "buy_sm_amount",
    "sell_sm_amount",
    "buy_md_amount",
    "sell_md_amount",
    "buy_lg_amount",
    "sell_lg_amount",
    "buy_elg_amount",
    "sell_elg_amount",
    "net_mf_amount",
)

# Pro 资金流落盘后的固定列顺序（保证跨年份分区 Schema 一致）
_MONEYFLOW_ORDERED_COLS: tuple[str, ...] = (
    "buy_sm_vol",
    "buy_sm_amount",
    "sell_sm_vol",
    "sell_sm_amount",
    "buy_md_vol",
    "buy_md_amount",
    "sell_md_vol",
    "sell_md_amount",
    "buy_lg_vol",
    "buy_lg_amount",
    "sell_lg_vol",
    "sell_lg_amount",
    "buy_elg_vol",
    "buy_elg_amount",
    "sell_elg_vol",
    "sell_elg_amount",
    "net_mf_vol",
    "net_mf_amount",
)


@dataclass
class MigrationReport:
    """种子行情湖迁移汇总报告。

    字段说明：
    - ``tables``：各日频分区表的天数、总行数、剔除异常行数、跳过天数与起止日期统计；
    - ``base_tables``：基础维表（``trade_cal`` / ``stock_basic`` / ``sw_members`` / ``namechange``）统计；
    - ``catalog_dates``：已写入 ``catalog.duckdb`` 的各表最新同步日期；
    - ``elapsed_sec``：本次迁移总耗时（秒）。
    """

    tables: dict[str, dict[str, Any]] = field(default_factory=dict)
    base_tables: dict[str, dict[str, Any]] = field(default_factory=dict)
    catalog_dates: dict[str, str] = field(default_factory=dict)
    elapsed_sec: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        """转换为结构化字典供 CLI 打印或写入审计日志。"""
        return {
            "tables": self.tables,
            "base_tables": self.base_tables,
            "catalog_dates": self.catalog_dates,
            "elapsed_sec": round(self.elapsed_sec, 2),
        }


def _date_col_to_yyyymmdd(df: pl.DataFrame, col: str, alias: str | None = None) -> pl.Expr:
    """构造 Polars 向量化日期标准化表达式：兼容 Date/Datetime 与字符串列，统一输出 8 位 ``YYYYMMDD``。"""
    target = alias or col
    dtype = df.schema.get(col)
    if dtype in (pl.Date, pl.Datetime):
        return pl.col(col).dt.strftime("%Y%m%d").alias(target)
    return (
        pl.col(col)
        .cast(pl.Utf8)
        .str.strip_chars()
        .str.replace_all("-", "")
        .str.slice(0, 8)
        .alias(target)
    )


def _split_symbol_columns(
    df: pl.DataFrame,
    raw_col: str = "ts_code",
    *,
    code_alias: str = "code",
    exchange_alias: str = "exchange",
) -> pl.DataFrame:
    """将 ``CODE.EXCH`` 复合代码列向量化拆分为独立的 ``code`` 与大写 ``exchange`` 列。

    若源表已经采用新架构（无 ``raw_col`` 但已有目标双列），则仅做去空白与大写规范化。
    """
    if code_alias in df.columns and exchange_alias in df.columns and raw_col not in df.columns:
        return df.with_columns(
            pl.col(code_alias).cast(pl.Utf8).str.strip_chars().alias(code_alias),
            pl.col(exchange_alias).cast(pl.Utf8).str.strip_chars().str.to_uppercase().alias(exchange_alias),
        )
    if raw_col not in df.columns:
        raise KeyError(f"missing symbol column {raw_col!r} (available={df.columns})")
    parts = pl.col(raw_col).cast(pl.Utf8).str.strip_chars().str.split_exact(".", 1)
    return df.with_columns(
        parts.struct.field("field_0").str.strip_chars().alias(code_alias),
        parts.struct.field("field_1").str.strip_chars().str.to_uppercase().alias(exchange_alias),
    )


def _filter_valid_codes(df: pl.DataFrame, code_col: str = "code", exch_col: str = "exchange") -> tuple[pl.DataFrame, int]:
    """过滤非 6 位纯数字代码或非法交易所后缀的脏记录，返回 ``(清洗后 DF, 剔除行数)``。"""
    before = df.height
    filtered = df.filter(
        pl.col(code_col).is_not_null()
        & pl.col(code_col).str.contains(r"^\d{6}$")
        & pl.col(exch_col).is_in(list(_VALID_EXCHANGES))
    )
    return filtered, before - filtered.height


def _amplitude_expr() -> pl.Expr:
    """构造 Polars 向量化振幅计算表达式，口径与 ``local_calc.compute_amplitude_pct`` 严格一致。"""
    # 前收无效（<= 0，如新股首日）时自动回退至开盘价作为基准分母
    denom = pl.when(pl.col("pre_close") > 0).then(pl.col("pre_close")).otherwise(pl.col("open"))
    return (
        pl.when(denom > 0)
        .then(((pl.col("high") - pl.col("low")) / denom * 100.0).round(4))
        .otherwise(0.0)
        .cast(pl.Float64)
        .alias("amplitude_pct")
    )


def _transform_daily_partition(table: str, df: pl.DataFrame, part_date: str) -> tuple[pl.DataFrame, int]:
    """按目标表 Schema 向量化转换单日分区 DataFrame，去重排序并强制校验零 ``ts_code`` 泄漏。"""
    if df.is_empty():
        return df, 0

    work = _split_symbol_columns(df, "ts_code")
    work, dropped = _filter_valid_codes(work)
    work = work.with_columns(_date_col_to_yyyymmdd(work, "trade_date", "trade_date"))

    source_expr = (
        pl.col("source").cast(pl.Utf8).fill_null("tushare").alias("source")
        if "source" in work.columns
        else pl.lit("tushare", dtype=pl.Utf8).alias("source")
    )

    if table == "daily_kline":
        amt_expr = (
            pl.col("amount_yuan").cast(pl.Float64).alias("amount_yuan")
            if "amount_yuan" in work.columns
            else (pl.col("amount").cast(pl.Float64) * 1000.0).alias("amount_yuan")
        )
        out = (
            work.with_columns(
                pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
                pl.col("open").cast(pl.Float64),
                pl.col("high").cast(pl.Float64),
                pl.col("low").cast(pl.Float64),
                pl.col("close").cast(pl.Float64),
                pl.col("pre_close").cast(pl.Float64),
                pl.col("vol").cast(pl.Float64),
                amt_expr,
                source_expr,
            )
            .with_columns(_amplitude_expr())
            .select(
                [
                    "code",
                    "exchange",
                    "asset_type",
                    "trade_date",
                    "open",
                    "high",
                    "low",
                    "close",
                    "pre_close",
                    "vol",
                    "amount_yuan",
                    "amplitude_pct",
                    "source",
                ]
            )
        )
    elif table == "adj_factor":
        out = work.with_columns(
            pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
            pl.col("adj_factor").cast(pl.Float64),
            source_expr,
        ).select(["code", "exchange", "asset_type", "trade_date", "adj_factor", "source"])
    elif table == "daily_basic":
        share_exprs = [
            (
                pl.col(c).cast(pl.Float64).alias(c)
                if c in work.columns
                else pl.lit(None, dtype=pl.Float64).alias(c)
            )
            for c in ("total_share", "float_share", "free_share")
        ]
        out = work.with_columns(
            pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
            pl.col("turnover_rate").cast(pl.Float64),
            pl.col("turnover_rate_f").cast(pl.Float64),
            pl.col("volume_ratio").cast(pl.Float64),
            *share_exprs,
            pl.col("total_mv").cast(pl.Float64),
            pl.col("circ_mv").cast(pl.Float64),
            source_expr,
        ).select(
            [
                "code",
                "exchange",
                "asset_type",
                "trade_date",
                "turnover_rate",
                "turnover_rate_f",
                "volume_ratio",
                "total_share",
                "float_share",
                "free_share",
                "total_mv",
                "circ_mv",
                "source",
            ]
        )
    elif table == "stk_limit":
        out = work.with_columns(
            pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
            pl.col("up_limit").cast(pl.Float64),
            pl.col("down_limit").cast(pl.Float64),
            pl.col("pre_close").cast(pl.Float64),
            source_expr,
        ).select(
            [
                "code",
                "exchange",
                "asset_type",
                "trade_date",
                "up_limit",
                "down_limit",
                "pre_close",
                "source",
            ]
        )
    elif table == "index_daily":
        amt_yuan_expr = (
            pl.col("amount_yuan").cast(pl.Float64).alias("amount_yuan")
            if "amount_yuan" in work.columns
            else (pl.col("amount").cast(pl.Float64) * 1000.0).alias("amount_yuan")
        )
        out = (
            work.with_columns(
                pl.lit("index", dtype=pl.Utf8).alias("asset_type"),
                pl.col("open").cast(pl.Float64),
                pl.col("high").cast(pl.Float64),
                pl.col("low").cast(pl.Float64),
                pl.col("close").cast(pl.Float64),
                pl.col("pre_close").cast(pl.Float64),
                pl.col("change").cast(pl.Float64),
                pl.col("pct_chg").cast(pl.Float64),
                pl.col("vol").cast(pl.Float64),
                pl.col("amount").cast(pl.Float64),
                amt_yuan_expr,
                source_expr,
            )
            .with_columns(_amplitude_expr())
            .select(
                [
                    "code",
                    "exchange",
                    "asset_type",
                    "trade_date",
                    "open",
                    "high",
                    "low",
                    "close",
                    "pre_close",
                    "change",
                    "pct_chg",
                    "vol",
                    "amount",
                    "amount_yuan",
                    "amplitude_pct",
                    "source",
                ]
            )
        )
    elif table == "moneyflow":
        cast_exprs: list[pl.Expr] = [
            pl.col(c).cast(pl.Int64).alias(c) for c in _MONEYFLOW_VOL_COLS
        ] + [
            pl.col(c).cast(pl.Float64).alias(c) for c in _MONEYFLOW_AMT_COLS
        ]
        out = work.with_columns(
            pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
            *cast_exprs,
            source_expr,
        ).select(["code", "exchange", "asset_type", "trade_date", *_MONEYFLOW_ORDERED_COLS, "source"])
    elif table == "hist_st_flags":
        st_source_expr = (
            pl.col("source").cast(pl.Utf8).fill_null("tushare_namechange").alias("source")
            if "source" in work.columns
            else pl.lit("tushare_namechange", dtype=pl.Utf8).alias("source")
        )
        out = work.with_columns(
            pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
            pl.col("is_st").cast(pl.Boolean),
            pl.col("is_trading").cast(pl.Boolean),
            st_source_expr,
        ).select(["code", "exchange", "asset_type", "trade_date", "is_st", "is_trading", "source"])
    else:
        raise ValueError(f"unsupported daily table for migration: {table}")

    # 联合主键去重并升序排列，保障不同历史分区结构完全一致
    out = out.unique(subset=["code", "exchange", "trade_date"], keep="last").sort(
        ["code", "exchange", "trade_date"]
    )
    # 架构红线守卫：严禁 ts_code 列进入行情湖 Parquet 文件
    if "ts_code" in out.columns:
        raise AssertionError(f"ts_code leaked into migrated {table} partition {part_date}")
    return out, dropped


def _collect_daily_sources(source_dirs: Sequence[Path], table: str) -> dict[str, Path]:
    """按 ``source_dirs`` 顺序扫描某张日频表的所有历史分区，靠后目录在同日期上覆盖靠前目录。"""
    by_date: dict[str, Path] = {}
    for root in source_dirs:
        tdir = root / table
        if not tdir.exists():
            continue
        for p in sorted(tdir.glob("date=*/data.parquet")):
            td = p.parent.name[5:]
            by_date[td] = p
    return by_date


def _migrate_single_partition(
    table: str,
    part_date: str,
    src_path: Path,
    target_raw_dir: Path,
    overwrite: bool,
) -> tuple[str, int, int, bool, str]:
    """迁移单个日频分区并在 ``overwrite=False`` 时支持跳过已有分区实现幂等续跑。

    返回 ``(分区日期, 最终行数, 剔除异常行数, 是否跳过, 数据来源标签)``。
    """
    dst = partition_path(target_raw_dir, table, part_date)
    if dst.exists() and not overwrite:
        # 断点续跑跳过模式：仅轻读两列获取行数与来源，无需重新转换写入
        existing = pl.read_parquet(dst, columns=["code", "source"])
        src_val = str(existing["source"][0]) if existing.height > 0 else "tushare"
        return part_date, existing.height, 0, True, src_val

    df = pl.read_parquet(src_path)
    out, dropped = _transform_daily_partition(table, df, part_date)
    write_df_parquet_atomic(dst, out)
    src_val = str(out["source"][0]) if out.height > 0 and "source" in out.columns else "tushare"
    return part_date, out.height, dropped, False, src_val


def _migrate_trade_cal(source_dirs: Sequence[Path], target_raw_dir: Path) -> dict[str, Any]:
    """合并多个种子目录中的交易日历（``trade_cal``），按 ``(exchange, cal_date)`` 去重后原子落盘。"""
    frames: list[pl.DataFrame] = []
    for root in source_dirs:
        cand = root / "trade_cal" / "exchange=SSE" / "data.parquet"
        if not cand.exists():
            cand = root / "trade_cal" / "data.parquet"
        if not cand.exists():
            continue
        raw = pl.read_parquet(cand)
        is_open_dtype = raw.schema.get("is_open")
        if is_open_dtype == pl.Boolean:
            open_expr = pl.col("is_open").cast(pl.Boolean).alias("is_open")
        else:
            open_expr = (
                pl.col("is_open")
                .cast(pl.Utf8)
                .str.to_lowercase()
                .is_in(["1", "true", "t"])
                .alias("is_open")
            )
        pre_expr = (
            _date_col_to_yyyymmdd(raw, "pretrade_date", "pretrade_date")
            if "pretrade_date" in raw.columns
            else pl.lit(None, dtype=pl.Utf8).alias("pretrade_date")
        )
        exch_expr = (
            pl.col("exchange").cast(pl.Utf8).fill_null("SSE").alias("exchange")
            if "exchange" in raw.columns
            else pl.lit("SSE", dtype=pl.Utf8).alias("exchange")
        )
        norm = raw.select(
            [
                exch_expr,
                _date_col_to_yyyymmdd(raw, "cal_date", "cal_date"),
                open_expr,
                pre_expr,
            ]
        )
        frames.append(norm)

    if not frames:
        return {"rows": 0, "dropped_invalid": 0}

    merged = (
        pl.concat(frames, how="vertical")
        .filter(pl.col("cal_date").is_not_null() & pl.col("cal_date").str.contains(r"^\d{8}$"))
        .unique(subset=["exchange", "cal_date"], keep="last")
        .sort(["exchange", "cal_date"])
    )
    dst = target_raw_dir / "trade_cal" / "exchange=SSE" / "data.parquet"
    write_df_parquet_atomic(dst, merged)
    return {
        "rows": merged.height,
        "dropped_invalid": 0,
        "min_date": str(merged["cal_date"].min()),
        "max_date": str(merged["cal_date"].max()),
    }


def _board_expr() -> pl.Expr:
    """根据 ``(exchange, code)`` 前缀规则向量化派生上市板块：``bse`` / ``star`` / ``chinext`` / ``main``。"""
    return (
        pl.when(pl.col("exchange") == "BJ")
        .then(pl.lit("bse"))
        .when((pl.col("exchange") == "SH") & pl.col("code").str.starts_with("68"))
        .then(pl.lit("star"))
        .when((pl.col("exchange") == "SZ") & pl.col("code").str.starts_with("30"))
        .then(pl.lit("chinext"))
        .when(
            ((pl.col("exchange") == "SH") & pl.col("code").str.starts_with("60"))
            | ((pl.col("exchange") == "SZ") & pl.col("code").str.starts_with("00"))
        )
        .then(pl.lit("main"))
        .otherwise(pl.lit(None, dtype=pl.Utf8))
        .alias("board")
    )


def _migrate_stock_basic(source_dirs: Sequence[Path], target_raw_dir: Path) -> dict[str, Any]:
    """合并迁移 ``basic`` / ``stock_basic`` 维表，剔除 ``ts_code`` 并统一派生 ``board`` 列。"""
    frames: list[pl.DataFrame] = []
    dropped_total = 0
    for root in source_dirs:
        for rel in ("basic/data.parquet", "stock_basic/data.parquet"):
            cand = root / rel
            if not cand.exists():
                continue
            raw = pl.read_parquet(cand)
            # 先剔除旧表中的交易所长名列（如 SSE/SZSE/BSE），统一以证券代码后缀解析标准 SH/SZ/BJ
            if "ts_code" in raw.columns and "exchange" in raw.columns:
                raw = raw.drop("exchange")
            work = _split_symbol_columns(raw, "ts_code")
            work, dropped = _filter_valid_codes(work)
            dropped_total += dropped

            def _opt_str(c: str, df: pl.DataFrame = work) -> pl.Expr:
                """安全选取可选字符串列，源表缺列时补全为类型化的 ``Utf8`` 空列。"""
                if c in df.columns:
                    return pl.col(c).cast(pl.Utf8).alias(c)
                return pl.lit(None, dtype=pl.Utf8).alias(c)

            def _opt_date(c: str, df: pl.DataFrame = work) -> pl.Expr:
                """安全选取可选日期列并转为 ``YYYYMMDD``，源表缺列时补全为空字符串列。"""
                if c in df.columns:
                    return _date_col_to_yyyymmdd(df, c, c)
                return pl.lit(None, dtype=pl.Utf8).alias(c)

            norm = work.with_columns(
                pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
                _board_expr(),
            ).select(
                [
                    "code",
                    "exchange",
                    "asset_type",
                    "board",
                    _opt_str("name"),
                    _opt_str("area"),
                    _opt_str("industry"),
                    _opt_str("market"),
                    _opt_str("list_status"),
                    _opt_date("list_date"),
                    _opt_date("delist_date"),
                    _opt_str("is_hs"),
                ]
            )
            frames.append(norm)

    if not frames:
        return {"rows": 0, "dropped_invalid": dropped_total}

    merged = (
        pl.concat(frames, how="vertical")
        .unique(subset=["code", "exchange"], keep="last")
        .sort(["code", "exchange"])
    )
    assert "ts_code" not in merged.columns
    dst = target_raw_dir / "stock_basic" / "data.parquet"
    write_df_parquet_atomic(dst, merged)
    return {"rows": merged.height, "dropped_invalid": dropped_total}


def _migrate_sw_members(source_dirs: Sequence[Path], target_raw_dir: Path) -> dict[str, Any]:
    """迁移申万行业成分表（取最高优先级种子目录），拆分行业与成分股双代码并禁止 ``con_code`` 残留。"""
    src: Path | None = None
    for root in source_dirs:
        cand = root / "sw_members" / "data.parquet"
        if cand.exists():
            src = cand
    if src is None:
        return {"rows": 0, "dropped_invalid": 0}

    raw = pl.read_parquet(src)
    work = _split_symbol_columns(raw, "con_code", code_alias="code", exchange_alias="exchange")
    work = _split_symbol_columns(
        work, "index_code", code_alias="sector_code", exchange_alias="sector_exchange"
    )
    work, dropped = _filter_valid_codes(work, "code", "exchange")
    work, dropped_sec = _filter_valid_codes(work, "sector_code", "sector_exchange")

    out = work.with_columns(
        pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
        (pl.col("sector_code") + "." + pl.col("sector_exchange")).alias("index_code"),
        _date_col_to_yyyymmdd(work, "in_date", "in_date")
        if "in_date" in work.columns
        else pl.lit(None, dtype=pl.Utf8).alias("in_date"),
        _date_col_to_yyyymmdd(work, "out_date", "out_date")
        if "out_date" in work.columns
        else pl.lit(None, dtype=pl.Utf8).alias("out_date"),
        pl.col("is_new").cast(pl.Utf8).alias("is_new")
        if "is_new" in work.columns
        else pl.lit(None, dtype=pl.Utf8).alias("is_new"),
    ).select(
        [
            "sector_code",
            "sector_exchange",
            "index_code",
            "code",
            "exchange",
            "asset_type",
            "in_date",
            "out_date",
            "is_new",
        ]
    ).sort(["sector_code", "code", "exchange", "in_date"])

    assert "ts_code" not in out.columns and "con_code" not in out.columns
    dst = target_raw_dir / "sw_members" / "data.parquet"
    write_df_parquet_atomic(dst, out)
    return {"rows": out.height, "dropped_invalid": dropped + dropped_sec}


def _migrate_namechange(source_dirs: Sequence[Path], target_raw_dir: Path) -> dict[str, Any]:
    """迁移股票历史更名表（``namechange``），拆分 ``ts_code`` 为 ``(code, exchange)`` 并统一日期列。"""
    src: Path | None = None
    for root in source_dirs:
        cand = root / "namechange" / "data.parquet"
        if cand.exists():
            src = cand
    if src is None:
        return {"rows": 0, "dropped_invalid": 0}

    raw = pl.read_parquet(src)
    work = _split_symbol_columns(raw, "ts_code")
    work, dropped = _filter_valid_codes(work)

    out = work.with_columns(
        pl.lit("stock", dtype=pl.Utf8).alias("asset_type"),
        pl.col("name").cast(pl.Utf8).alias("name"),
        _date_col_to_yyyymmdd(work, "start_date", "start_date")
        if "start_date" in work.columns
        else pl.lit(None, dtype=pl.Utf8).alias("start_date"),
        _date_col_to_yyyymmdd(work, "end_date", "end_date")
        if "end_date" in work.columns
        else pl.lit(None, dtype=pl.Utf8).alias("end_date"),
        _date_col_to_yyyymmdd(work, "ann_date", "ann_date")
        if "ann_date" in work.columns
        else pl.lit(None, dtype=pl.Utf8).alias("ann_date"),
        pl.col("change_reason").cast(pl.Utf8).alias("change_reason")
        if "change_reason" in work.columns
        else pl.lit(None, dtype=pl.Utf8).alias("change_reason"),
    ).select(
        [
            "code",
            "exchange",
            "asset_type",
            "name",
            "start_date",
            "end_date",
            "ann_date",
            "change_reason",
        ]
    ).sort(["code", "exchange", "start_date"])

    assert "ts_code" not in out.columns
    dst = target_raw_dir / "namechange" / "data.parquet"
    write_df_parquet_atomic(dst, out)
    return {"rows": out.height, "dropped_invalid": dropped}


def migrate_seed_parquet(
    source_dirs: Sequence[str | Path],
    target_raw_dir: str | Path,
    catalog_db_path: str | Path | None = None,
    *,
    overwrite: bool = False,
    workers: int = 4,
    tables: Sequence[str] = DAILY_TABLES,
) -> MigrationReport:
    """一次性无损重写历史种子 Parquet 分区与基础维表至统一 (code, exchange, asset_type) + YYYYMMDD 架构。

    Args:
        source_dirs: 按优先级升序排列的种子数据根目录列表（靠后的目录在重叠日期/记录上优先）。
        target_raw_dir: 目标行情湖目录（如 BIGB_HOME/data/raw）。
        catalog_db_path: 目标元数据库路径（如 BIGB_HOME/db/catalog.duckdb）；提供时同步写入各表最新日期。
        overwrite: 是否覆盖已存在的目标分区（默认 False，支持幂等断点续跑）。
        workers: 分区并发重写线程数。
        tables: 需要迁移的日频表列表。
    """
    t0 = time.monotonic()
    src_paths = [Path(p).expanduser().resolve() for p in source_dirs]
    for p in src_paths:
        if not p.exists():
            raise FileNotFoundError(f"seed source directory not found: {p}")

    target_dir = Path(target_raw_dir).expanduser().resolve()
    target_dir.mkdir(parents=True, exist_ok=True)
    report = MigrationReport()

    # 1. 基础维表
    report.base_tables["trade_cal"] = _migrate_trade_cal(src_paths, target_dir)
    report.base_tables["stock_basic"] = _migrate_stock_basic(src_paths, target_dir)
    report.base_tables["sw_members"] = _migrate_sw_members(src_paths, target_dir)
    report.base_tables["namechange"] = _migrate_namechange(src_paths, target_dir)
    logger.info(f"基础维表迁移完成: {report.base_tables}")

    # 2. 日频分区表
    latest_sources: dict[str, tuple[str, str]] = {}
    for table in tables:
        by_date = _collect_daily_sources(src_paths, table)
        if not by_date:
            report.tables[table] = {
                "days": 0,
                "rows": 0,
                "dropped_invalid": 0,
                "skipped_days": 0,
                "min_date": None,
                "max_date": None,
            }
            continue

        ordered_items = sorted(by_date.items())
        total_rows = 0
        total_dropped = 0
        skipped_days = 0
        max_date = ordered_items[-1][0]
        max_source = "tushare"

        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futures = [
                pool.submit(_migrate_single_partition, table, td, p, target_dir, overwrite)
                for td, p in ordered_items
            ]
            for fut in futures:
                td, n_rows, n_dropped, was_skipped, src_val = fut.result()
                total_rows += n_rows
                total_dropped += n_dropped
                if was_skipped:
                    skipped_days += 1
                if td == max_date:
                    max_source = src_val

        report.tables[table] = {
            "days": len(ordered_items),
            "rows": total_rows,
            "dropped_invalid": total_dropped,
            "skipped_days": skipped_days,
            "min_date": ordered_items[0][0],
            "max_date": max_date,
        }
        latest_sources[table] = (max_date, max_source)
        logger.info(
            f"[{table}] 迁移完成: {len(ordered_items)} 天 ({ordered_items[0][0]}..{max_date}), "
            f"共 {total_rows:,} 行, 剔除异常 {total_dropped} 行"
        )

    # 3. 更新 catalog.duckdb 元数据目录
    if catalog_db_path is not None:
        with MetaCatalog(catalog_db_path) as catalog:
            for table, (last_td, src_val) in latest_sources.items():
                catalog.update_last_date(table, last_td, source=src_val)
                report.catalog_dates[table] = last_td

    report.elapsed_sec = time.monotonic() - t0
    logger.info(f"种子行情湖迁移全部完成，耗时 {report.elapsed_sec:.2f}s")
    return report
