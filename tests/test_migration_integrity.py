from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest

from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.ingest.pipeline import IngestPipeline
from bigb_stock.ingest.storage import MetaCatalog, list_partition_dates

BIGB_HOME = Path(os.getenv("BIGB_HOME") or (Path.home() / "bigb_stock"))
RAW_DIR = BIGB_HOME / "data" / "raw"
CATALOG_DB = BIGB_HOME / "db" / "catalog.duckdb"
QFQ_REF_PATH = BIGB_HOME / "workspace" / "golden_baseline" / "qfq_reference.json"

DAILY_TABLES: tuple[str, ...] = (
    "daily_kline",
    "adj_factor",
    "daily_basic",
    "stk_limit",
    "index_daily",
    "moneyflow",
    "hist_st_flags",
)

def _has_local_lake() -> bool:
    try:
        return RAW_DIR.exists() and QFQ_REF_PATH.exists()
    except PermissionError:
        return False


pytestmark = pytest.mark.skipif(
    not _has_local_lake(),
    reason="Local migrated data lake or golden qfq_reference.json not accessible",
)


def test_all_seven_daily_tables_have_1192_days_and_exact_row_counts() -> None:
    ref = json.loads(QFQ_REF_PATH.read_text(encoding="utf-8"))
    expected_counts = ref["table_row_counts_20220104_20261204"]

    con = duckdb.connect()
    try:
        for tbl in DAILY_TABLES:
            dates = list_partition_dates(RAW_DIR, tbl)
            assert len(dates) == 1192, f"{tbl}: expected 1192 partitions, got {len(dates)}"
            assert dates[0] == "20220104", f"{tbl}: min partition {dates[0]} != 20220104"
            assert dates[-1] == "20261204", f"{tbl}: max partition {dates[-1]} != 20261204"

            glob_pat = str(RAW_DIR / tbl / "date=*" / "data.parquet")
            row = con.execute(
                f"""
                SELECT
                    COUNT(*) AS row_count,
                    COUNT(DISTINCT code || '.' || exchange) AS distinct_symbols,
                    COUNT(DISTINCT trade_date) AS distinct_dates,
                    MIN(trade_date) AS min_date,
                    MAX(trade_date) AS max_date,
                    SUM(CASE WHEN NOT regexp_matches(CAST(trade_date AS VARCHAR), '^[0-9]{{8}}$') THEN 1 ELSE 0 END) AS bad_dates,
                    SUM(CASE WHEN NOT regexp_matches(CAST(code AS VARCHAR), '^[0-9]{{6}}$') THEN 1 ELSE 0 END) AS bad_codes,
                    SUM(CASE WHEN exchange IS NULL OR asset_type IS NULL THEN 1 ELSE 0 END) AS null_keys
                FROM read_parquet('{glob_pat}', hive_partitioning=false)
                """
            ).fetchone()
            assert row is not None
            exp = expected_counts[tbl]
            assert row[0] == exp["row_count"], f"{tbl}: row_count {row[0]} != {exp['row_count']}"
            assert row[1] == exp["distinct_symbols"], f"{tbl}: distinct_symbols {row[1]} != {exp['distinct_symbols']}"
            assert row[2] == 1192, f"{tbl}: distinct_dates {row[2]} != 1192"
            assert row[3] == "20220104", f"{tbl}: min_date {row[3]}"
            assert row[4] == "20261204", f"{tbl}: max_date {row[4]}"
            assert row[5] == 0, f"{tbl}: found {row[5]} non-YYYYMMDD trade_date rows"
            assert row[6] == 0, f"{tbl}: found {row[6]} non-6-digit code rows"
            assert row[7] == 0, f"{tbl}: found {row[7]} null exchange/asset_type rows"
    finally:
        con.close()


def test_zero_ts_code_column_across_every_migrated_parquet_file() -> None:
    all_parquets = sorted(RAW_DIR.rglob("*.parquet"))
    # 1192 * 7 daily partitions + at least 4 base tables = 8348+ files
    assert len(all_parquets) >= 1192 * 7 + 4

    offenders: list[str] = []
    missing_std_cols: list[str] = []
    for p in all_parquets:
        names = set(pq.read_schema(p).names)
        if "ts_code" in names or "con_code" in names:
            offenders.append(str(p))
        table_name = p.relative_to(RAW_DIR).parts[0]
        if table_name in DAILY_TABLES:
            required = {"code", "exchange", "asset_type", "trade_date"}
            if not required.issubset(names):
                missing_std_cols.append(f"{p}: missing {required - names}")

    assert offenders == [], f"Found ts_code/con_code columns in migrated Parquet files: {offenders[:10]}"
    assert missing_std_cols == [], f"Missing required columns: {missing_std_cols[:10]}"


def test_daily_kline_amplitude_and_daily_basic_turnover_and_shares() -> None:
    con = duckdb.connect()
    try:
        # 1. daily_kline: amplitude_pct non-null and mathematically exact
        kline_glob = str(RAW_DIR / "daily_kline" / "date=*" / "data.parquet")
        k_res = con.execute(
            f"""
            SELECT
                SUM(CASE WHEN amplitude_pct IS NULL THEN 1 ELSE 0 END) AS null_amp,
                MAX(ABS(
                    amplitude_pct - COALESCE(
                        (high - low) / NULLIF(CASE WHEN pre_close > 0 THEN pre_close ELSE open END, 0) * 100.0,
                        0.0
                    )
                )) AS max_amp_diff,
                SUM(CASE WHEN amount_yuan IS NULL THEN 1 ELSE 0 END) AS null_amt
            FROM read_parquet('{kline_glob}', hive_partitioning=false)
            """
        ).fetchone()
        assert k_res is not None
        assert k_res[0] == 0, f"daily_kline has {k_res[0]} null amplitude_pct rows"
        # Exact 4-decimal rounding guarantees |rounded - exact| <= 0.00005 (+ float eps)
        assert float(k_res[1]) <= 0.00005 + 1e-9, f"daily_kline amplitude_pct max diff {k_res[1]} > 5e-5"
        assert k_res[2] == 0, f"daily_kline has {k_res[2]} null amount_yuan rows"

        # 2. daily_basic: turnover_rate & turnover_rate_f 0-null, share columns present
        basic_glob = str(RAW_DIR / "daily_basic" / "date=*" / "data.parquet")
        sample_cols = set(pq.read_schema(RAW_DIR / "daily_basic" / "date=20261204" / "data.parquet").names)
        assert {"turnover_rate", "turnover_rate_f", "total_share", "float_share", "free_share"}.issubset(sample_cols)
        b_res = con.execute(
            f"""
            SELECT
                SUM(CASE WHEN turnover_rate IS NULL THEN 1 ELSE 0 END) AS null_tr,
                SUM(CASE WHEN turnover_rate_f IS NULL THEN 1 ELSE 0 END) AS null_trf,
                COUNT(total_share) AS non_null_total_share,
                COUNT(float_share) AS non_null_float_share,
                COUNT(free_share) AS non_null_free_share
            FROM read_parquet('{basic_glob}', hive_partitioning=false)
            """
        ).fetchone()
        assert b_res is not None
        assert b_res[0] == 0, f"daily_basic has {b_res[0]} null turnover_rate rows"
        assert b_res[1] == 0, f"daily_basic has {b_res[1]} null turnover_rate_f rows"
        assert b_res[2] > 3_000_000
        assert b_res[3] > 3_000_000
        assert b_res[4] > 3_000_000

        # 3. index_daily asset_type == 'index'
        idx_glob = str(RAW_DIR / "index_daily" / "date=*" / "data.parquet")
        bad_idx = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{idx_glob}', hive_partitioning=false) WHERE asset_type != 'index'"
        ).fetchone()
        assert bad_idx is not None and bad_idx[0] == 0
    finally:
        con.close()


def test_base_tables_and_catalog_duckdb_completeness() -> None:
    # Base tables
    for rel in (
        "trade_cal/exchange=SSE/data.parquet",
        "stock_basic/data.parquet",
        "sw_members/data.parquet",
        "namechange/data.parquet",
    ):
        assert (RAW_DIR / rel).exists(), f"Missing migrated base table: {rel}"

    # Catalog DuckDB sync_meta
    assert CATALOG_DB.exists()
    with MetaCatalog(CATALOG_DB) as meta:
        for tbl in DAILY_TABLES:
            assert meta.get_last_date(tbl) == "20261204", f"catalog sync_meta[{tbl}] != 20261204"

    # Zero gaps across 20220104..20261204
    cfg = AppConfig(raw_dir=RAW_DIR, db_path=CATALOG_DB)
    pipe = IngestPipeline(cfg, SourcesConfig())
    plan = pipe.plan_gaps("20220104", "20261204", tables=DAILY_TABLES)
    for tbl in DAILY_TABLES:
        assert plan[tbl]["covered_days"] == 1192
        assert plan[tbl]["missing_count"] == 0


def test_dynamic_qfq_reference_matches_legacy_to_zero_diff() -> None:
    ref = json.loads(QFQ_REF_PATH.read_text(encoding="utf-8"))
    reader = PointInTimeReader(RAW_DIR)

    symbols = list(ref["symbols"])
    df = reader.load_bars_up_to(
        as_of_date=ref["as_of_date"],
        start_date=ref["start_date"],
        symbols=symbols,
        adj=ref["adj"],
    )
    assert not df.is_empty()

    fields = (
        "open",
        "high",
        "low",
        "close",
        "pre_close",
        "vol",
        "amount_yuan",
        "adj_factor",
        "adj_open",
        "adj_high",
        "adj_low",
        "adj_close",
    )

    max_abs_diff = 0.0
    for sym, spec in ref["stocks"].items():
        sub = df.filter(df["full_code"] == sym).sort("trade_date").to_dicts()
        ref_bars = spec["bars"]
        assert len(sub) == len(ref_bars) == spec["row_count"], f"{sym}: row count mismatch"
        for got, exp in zip(sub, ref_bars, strict=True):
            assert got["trade_date"] == exp["trade_date"]
            assert got["code"] == spec["code"]
            assert got["exchange"] == spec["exchange"]
            assert got["asset_type"] == "stock"
            for fld in fields:
                diff = abs(float(got[fld]) - float(exp[fld]))
                if diff > max_abs_diff:
                    max_abs_diff = diff
                assert diff < 1e-6, (
                    f"{sym} {exp['trade_date']} {fld}: got={got[fld]} exp={exp[fld]} diff={diff}"
                )

    # Also verify index_daily 000001.SH (collision pair with 000001.SZ!)
    idx_df = reader.load_optional_table_up_to(
        "index_daily",
        as_of_date=ref["as_of_date"],
        start_date=ref["start_date"],
        symbols=["000001.SH"],
    )
    assert idx_df is not None
    idx_rows = idx_df.sort("trade_date").to_dicts()
    ref_idx = ref["index_daily"]["000001.SH"]["bars"]
    assert len(idx_rows) == len(ref_idx)
    for got, exp in zip(idx_rows, ref_idx, strict=True):
        assert got["trade_date"] == exp["trade_date"]
        assert got["code"] == "000001" and got["exchange"] == "SH" and got["asset_type"] == "index"
        for fld in ("open", "high", "low", "close", "pre_close", "change", "pct_chg", "vol", "amount"):
            diff = abs(float(got[fld]) - float(exp[fld]))
            if diff > max_abs_diff:
                max_abs_diff = diff
            assert diff < 1e-6, f"000001.SH {exp['trade_date']} {fld}: got={got[fld]} exp={exp[fld]}"

    assert max_abs_diff < 1e-6
