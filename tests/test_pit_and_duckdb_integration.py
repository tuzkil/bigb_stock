from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from bigb_stock.core.pit_reader import OutcomeReader, PointInTimeReader
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic


def test_pit_reader_causality_dynamic_qfq_and_collision_isolation(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"

    # Write T1=20261120 (pre-ex-div) and T2=20261123 (post-ex-div: 2-for-1 split, adj_factor doubles)
    write_parquet_atomic(
        partition_path(raw_dir, "daily_kline", "20261120"),
        [
            {
                "code": "000001",
                "exchange": "SZ",
                "asset_type": "stock",
                "trade_date": "20261120",
                "open": 20.0,
                "high": 21.0,
                "low": 19.8,
                "close": 20.8,
                "pre_close": 20.0,
                "vol": 1000.0,
                "amount_yuan": 20_800_000.0,
                "amplitude_pct": 6.0,
            },
            {
                "code": "002727",
                "exchange": "SZ",
                "asset_type": "stock",
                "trade_date": "20261120",
                "open": 10.0,
                "high": 10.5,
                "low": 9.9,
                "close": 10.4,
                "pre_close": 10.0,
                "vol": 1000.0,
                "amount_yuan": 10_400_000.0,
                "amplitude_pct": 6.0,
            },
        ],
    )
    write_parquet_atomic(
        partition_path(raw_dir, "daily_kline", "20261123"),
        [
            {
                "code": "000001",
                "exchange": "SZ",
                "asset_type": "stock",
                "trade_date": "20261123",
                "open": 10.4,
                "high": 10.6,
                "low": 10.2,
                "close": 10.5,
                "pre_close": 10.4,
                "vol": 2000.0,
                "amount_yuan": 21_000_000.0,
                "amplitude_pct": 3.8462,
            },
            {
                "code": "002727",
                "exchange": "SZ",
                "asset_type": "stock",
                "trade_date": "20261123",
                "open": 12.0,
                "high": 12.5,
                "low": 11.9,
                "close": 12.4,
                "pre_close": 10.4,
                "vol": 2000.0,
                "amount_yuan": 24_800_000.0,
                "amplitude_pct": 5.7692,
            },
        ],
    )
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", "20261120"),
        [
            {"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": "20261120", "adj_factor": 1.0},
            {"code": "002727", "exchange": "SZ", "asset_type": "stock", "trade_date": "20261120", "adj_factor": 1.0},
        ],
    )
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", "20261123"),
        [
            {"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": "20261123", "adj_factor": 2.0},
            {"code": "002727", "exchange": "SZ", "asset_type": "stock", "trade_date": "20261123", "adj_factor": 1.0},
        ],
    )
    # Index 000001.SH in index_daily must never collide with 000001.SZ
    write_parquet_atomic(
        partition_path(raw_dir, "index_daily", "20261120"),
        [
            {
                "code": "000001",
                "exchange": "SH",
                "asset_type": "index",
                "trade_date": "20261120",
                "open": 3300.0,
                "high": 3350.0,
                "low": 3290.0,
                "close": 3340.0,
                "pre_close": 3300.0,
                "vol": 1e8,
                "amount": 5e8,
                "amount_yuan": 5e11,
                "amplitude_pct": 1.8182,
            }
        ],
    )

    reader = PointInTimeReader(raw_dir)

    # 1. Strict causality at as_of_date=20261120: never sees 20261123 or future adj_factor=2.0
    df_t1 = reader.load_bars_up_to(as_of_date="20261120", symbols=["000001.SZ"], adj="dynamic_qfq")
    assert df_t1.height == 1
    assert df_t1["trade_date"].to_list() == ["20261120"]
    assert df_t1["full_code"].to_list() == ["000001.SZ"]
    assert df_t1["adj_close"].to_list() == [pytest.approx(20.8)]

    # 2. At as_of_date=20261123, dynamic_qfq rescales 20261120 close 20.8 -> 10.4 (seamless with 10.4 open!)
    df_t2 = reader.load_bars_up_to(as_of_date="20261123", symbols=[("000001", "SZ")], adj="dynamic_qfq")
    assert df_t2.height == 2
    assert df_t2["adj_close"].to_list() == [pytest.approx(10.4), pytest.approx(10.5)]

    # 3. Collision isolation: querying 000001.SH in daily_kline returns 0 rows; in index_daily returns 3340.0
    assert reader.load_bars_up_to(as_of_date="20261120", symbols=["000001.SH"], adj="raw").is_empty()
    idx_df = reader.load_optional_table_up_to("index_daily", as_of_date="20261120", symbols=["000001.SH"])
    assert idx_df is not None and idx_df.height == 1
    assert idx_df["full_code"].to_list() == ["000001.SH"]
    assert idx_df["close"].to_list() == [pytest.approx(3340.0)]

    # 4. Ambiguous symbol filter without exchange raises ValueError
    with pytest.raises(ValueError, match="ambiguous"):
        reader.load_bars_up_to(as_of_date="20261120", symbols=["000001"], adj="raw")

    # 5. OutcomeReader reads forward bars cleanly
    out_reader = OutcomeReader(raw_dir)
    fwd = out_reader.load_forward_bars("20261123", "20261123", symbols=["000001.SZ"])
    assert fwd.height == 1
    assert fwd["adj_close"].to_list() == [pytest.approx(21.0)]

    # 6. LightGBM ranker import sanity when available
    if importlib.util.find_spec("lightgbm") is not None and importlib.util.find_spec("bigb_stock.ranker") is not None:
        from bigb_stock.ranker import LGBMRanker

        lgbm = LGBMRanker()
        assert lgbm.name == "lgbm"


def test_pit_and_outcome_readers_drop_missing_adj_factor_instead_of_coalescing_to_1(tmp_path: Path) -> None:
    """复权因子缺失或非正时严禁静默按 1.0 处理（防止高因子股票出现 -90% 假断崖）。"""
    raw_dir = tmp_path / "raw"
    for td, close in (("20261120", 10.0), ("20261123", 10.2)):
        write_parquet_atomic(
            partition_path(raw_dir, "daily_kline", td),
            [
                {
                    "code": "600519",
                    "exchange": "SH",
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": close,
                    "high": close,
                    "low": close,
                    "close": close,
                    "pre_close": 10.0,
                    "vol": 1000.0,
                    "amount_yuan": 10_000_000.0,
                    "amplitude_pct": 0.0,
                }
            ],
        )
    # 20261120 有效因子 50.0；20261123 故意缺少 600519 的复权因子（仅含其他股票）
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", "20261120"),
        [{"code": "600519", "exchange": "SH", "asset_type": "stock", "trade_date": "20261120", "adj_factor": 50.0}],
    )
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", "20261123"),
        [{"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": "20261123", "adj_factor": 1.0}],
    )

    pit = PointInTimeReader(raw_dir)
    hfq_df = pit.load_bars_up_to("20261123", symbols=["600519.SH"], adj="hfq")
    assert hfq_df["trade_date"].to_list() == ["20261120"]
    assert hfq_df["adj_close"].to_list() == [pytest.approx(500.0)]

    qfq_df = pit.load_bars_up_to("20261123", symbols=["600519.SH"], adj="dynamic_qfq")
    assert qfq_df["trade_date"].to_list() == ["20261120"]
    assert qfq_df["adj_close"].to_list() == [pytest.approx(10.0)]

    out = OutcomeReader(raw_dir)
    fwd_df = out.load_forward_bars("20261120", "20261123", symbols=["600519.SH"])
    assert fwd_df["trade_date"].to_list() == ["20261120"]
    assert fwd_df["adj_close"].to_list() == [pytest.approx(500.0)]
