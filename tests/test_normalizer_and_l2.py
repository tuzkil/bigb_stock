from __future__ import annotations

import io
import tarfile
import zipfile
from pathlib import Path

import polars as pl

from bigb_stock.core.calendar import TradingCalendar
from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.pit_reader import list_partition_files
from bigb_stock.ingest.base import ProviderRegistry
from bigb_stock.ingest.local_calc import (
    build_local_stk_limit_rows,
    calc_local_stk_limit,
    compute_amplitude_pct,
)
from bigb_stock.ingest.normalizer import DataNormalizer
from bigb_stock.ingest.pipeline import IngestPipeline, compress_date_ranges
from bigb_stock.ingest.providers.l2_local_provider import L2LocalArchiveProvider


def test_data_normalizer_schema_amplitude_and_quality_checks() -> None:
    norm = DataNormalizer(market="CN_A")
    k_rows = norm.normalize_daily_kline(
        [
            {
                "ts_code": "sz.002727",
                "trade_date": "2026-11-23",
                "open": 11.0,
                "high": 11.8,
                "low": 10.9,
                "close": 11.64,
                "pre_close": 10.95,
                "vol": 10000,
                "amount": 11500,  # Tushare k-yuan -> 11,500,000 yuan
            },
            # Duplicate key deduplication
            {
                "ts_code": "002727.SZ",
                "trade_date": "20261123",
                "open": 11.0,
                "high": 11.8,
                "low": 10.9,
                "close": 11.64,
                "pre_close": 10.95,
                "vol": 10000,
                "amount": 11500,
            },
        ],
        source="tushare",
    )
    assert len(k_rows) == 1
    row = k_rows[0]
    assert "ts_code" not in row
    assert row["code"] == "002727"
    assert row["exchange"] == "SZ"
    assert row["asset_type"] == "stock"
    assert row["trade_date"] == "20261123"
    assert row["amount_yuan"] == 11_500_000.0
    assert row["amplitude_pct"] == round((11.8 - 10.9) / 10.95 * 100.0, 4)
    assert row["source"] == "tushare"

    # Amplitude fallback to open when pre_close <= 0
    assert compute_amplitude_pct(12.0, 10.0, 0.0, 10.0) == 20.0
    assert compute_amplitude_pct(12.0, 10.0, None, 10.0) == 20.0

    # Local limit calculation
    assert calc_local_stk_limit(10.05, "002727", "SZ", is_st=False) == (11.06, 9.05)
    assert calc_local_stk_limit(10.00, "600519", "SH", is_st=True) == (10.50, 9.50)
    assert calc_local_stk_limit(10.00, "300750", "SZ", is_st=False) == (12.00, 8.00)
    assert calc_local_stk_limit(10.00, "688111", "SH", is_st=False) == (12.00, 8.00)
    assert calc_local_stk_limit(10.00, "920000", "BJ", is_st=False) == (13.00, 7.00)

    lim_rows = build_local_stk_limit_rows(k_rows, st_flags={("002727", "SZ"): False})
    assert len(lim_rows) == 1 and lim_rows[0]["up_limit"] == 12.05

    st_rows = norm.normalize_hist_st_flags(
        [
            {"code": "sh.600519", "date": "2026-11-23", "isST": "0", "tradestatus": "1"},
            {"code": "sz.000001", "date": "2026-11-23", "isST": "1", "tradestatus": "1"},
        ]
    )
    assert all("ts_code" not in r for r in st_rows)
    assert st_rows[0]["is_st"] is True and (st_rows[0]["code"], st_rows[0]["exchange"]) == ("000001", "SZ")
    assert st_rows[1]["is_st"] is False and (st_rows[1]["code"], st_rows[1]["exchange"]) == ("600519", "SH")

    qr = norm.check_quality("daily_kline", k_rows, min_rows=1000)
    assert qr.ok is False and any("< 1000" in w for w in qr.warnings)


def test_provider_registry_capability_routing() -> None:
    class DummyProv:
        name = "tushare"
        capabilities = frozenset({"daily_kline"})

        def fetch(self, table: str, **kwargs):
            return []

    reg = ProviderRegistry()
    reg.register(DummyProv())
    assert reg.resolve_for_table("daily_kline", {"daily_kline": "tushare"}).name == "tushare"


def test_l2_archive_streaming_zip_and_targz(tmp_path: Path) -> None:
    csv_hit = (
        "time,price,volume,amount,side\n"
        "09:25:00,10.0,2000,20000,B\n"
        "09:35:00,10.2,30000,306000,B\n"
        "10:00:00,10.1,5000,50500,S\n"
    )
    csv_noise = "time,price,volume,amount,side\n09:30:00,5.0,100,500,B\n"

    # 1. .zip targeted extraction
    zip_path = tmp_path / "20261123.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("002727.SZ.csv", csv_hit)
        zf.writestr("600000.SH.csv", csv_noise)

    prov = L2LocalArchiveProvider(tmp_path, large_order_yuan=200_000.0)
    res_zip = prov.fetch("l2_archive", trade_date="20261123", symbols=["002727.SZ"])
    assert len(res_zip) == 1
    r = res_zip[0]
    assert "ts_code" not in r
    assert (r["code"], r["exchange"]) == ("002727", "SZ")
    assert r["l2_tick_count"] == 3
    assert r["l2_auction_volume"] == 2000.0
    assert r["l2_net_inflow_yuan"] == (20000.0 + 306000.0) - 50500.0
    assert r["l2_large_net_inflow_yuan"] == 306000.0

    # 2. .tar.gz targeted extraction
    tgz_path = tmp_path / "20261124.tar.gz"
    with tarfile.open(tgz_path, "w:gz") as tf:
        b1 = csv_hit.encode("utf-8")
        ti1 = tarfile.TarInfo("sz002727.csv")
        ti1.size = len(b1)
        tf.addfile(ti1, io.BytesIO(b1))

    res_tgz = prov.fetch("l2_archive", trade_date="20261124", symbols=["002727.SZ"])
    assert len(res_tgz) == 1 and res_tgz[0]["l2_tick_count"] == 3


def test_list_partition_files_gap_plan_and_base_merges(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    for d in ("20240102", "20240103", "20261019"):
        p = raw_dir / "daily_kline" / f"date={d}" / "data.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"PAR1")

    all_parts = list_partition_files(raw_dir, "daily_kline")
    assert [p.parent.name[5:] for p in all_parts] == ["20240102", "20240103", "20261019"]

    cutoff_parts = list_partition_files(raw_dir, "daily_kline", start_date="20240103", up_to="20240103")
    assert [p.parent.name[5:] for p in cutoff_parts] == ["20240103"]

    cal = TradingCalendar(["20220104", "20220105", "20240102", "20240103", "20261019", "20261020"])
    assert compress_date_ranges(["20220104", "20220105", "20261020"], cal.dates) == [
        "20220104..20220105",
        "20261020",
    ]

    cfg = AppConfig(raw_dir=raw_dir, db_path=tmp_path / "catalog.duckdb", workspace_dir=tmp_path / "workspace")
    pipe = IngestPipeline(cfg, SourcesConfig(batch_routing={"daily_kline": "tushare", "stk_limit": "tushare"}))
    plan = pipe.plan_gaps(
        start_date="2022-01-01",
        end_date="2026-10-20",
        tables=("daily_kline", "stk_limit"),
        calendar=cal,
    )
    assert plan["daily_kline"]["raw_days"] == 3
    assert plan["daily_kline"]["covered_days"] == 3
    assert plan["daily_kline"]["missing_count"] == 3
    assert plan["daily_kline"]["missing_ranges"] == ["20220104..20220105", "20261020"]
    assert plan["stk_limit"]["missing_count"] == 6
    assert plan["stk_limit"]["missing_ranges"] == ["20220104..20261020"]

    # Verify trade_cal merge never truncates historical dates
    n1 = pipe._merge_and_write_trade_cal(
        [{"exchange": "SSE", "cal_date": "20100104", "is_open": 1, "pretrade_date": "20091231"}]
    )
    n2 = pipe._merge_and_write_trade_cal(
        [{"exchange": "SSE", "cal_date": "20261204", "is_open": 1, "pretrade_date": "20261203"}]
    )
    assert n1 == 1 and n2 == 2
    cal_df = pl.read_parquet(raw_dir / "trade_cal" / "exchange=SSE" / "data.parquet")
    assert set(cal_df["cal_date"].to_list()) == {"20100104", "20261204"}

    # Verify stock_basic merge preserves delisted stocks when fresh fetch only returns listed stocks
    pipe._merge_and_write_stock_basic(
        [
            {
                "ts_code": "000001.SZ",
                "name": "平安银行",
                "list_status": "L",
                "list_date": "19910403",
                "delist_date": None,
            },
            {
                "ts_code": "000003.SZ",
                "name": "PT金田A",
                "list_status": "D",
                "list_date": "19910703",
                "delist_date": "20020614",
            },
        ]
    )
    cnt = pipe._merge_and_write_stock_basic(
        [
            {
                "ts_code": "000001.SZ",
                "name": "平安银行",
                "list_status": "L",
                "list_date": "19910403",
                "delist_date": None,
            }
        ]
    )
    assert cnt == 2
    sb_df = pl.read_parquet(raw_dir / "stock_basic" / "data.parquet")
    assert "ts_code" not in sb_df.columns
    assert set(sb_df["code"].to_list()) == {"000001", "000003"}
