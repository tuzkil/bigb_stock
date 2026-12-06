from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest
from click.testing import CliRunner

from bigb_stock.cli import cli
from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.ingest.base import ProviderRegistry
from bigb_stock.ingest.local_calc import calc_stk_limit, cross_validate_stk_limit
from bigb_stock.ingest.pipeline import IngestPipeline
from bigb_stock.ingest.providers import (
    BaoStockBatchProvider,
    EastmoneyBatchProvider,
    TdxBatchProvider,
    TushareBatchProvider,
)
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic
from bigb_stock.signal.dual_v2 import DualV2Params, DualV2Scanner
from bigb_stock.signal.vpa_monthly import VPAMonthlyParams, VPAMonthlyScanner

BIGB_HOME = Path(os.getenv("BIGB_HOME") or (Path.home() / "bigb_stock"))
RAW_DIR = BIGB_HOME / "data" / "raw"


def _has_real_lake() -> bool:
    try:
        return (RAW_DIR / "stk_limit" / "date=20261204" / "data.parquet").exists()
    except PermissionError:
        return False


def test_calc_stk_limit_exchange_rules_unit() -> None:
    # Main board normal 10%
    assert calc_stk_limit(10.05, "002727", "SZ", is_st=False, trade_date="20261204") == (11.06, 9.05)
    # Main board ST: 5% before 2026-07-06, 10% on/after 2026-07-06, 5% when date omitted
    assert calc_stk_limit(10.00, "600519", "SH", is_st=True) == (10.50, 9.50)
    assert calc_stk_limit(10.00, "600519", "SH", is_st=True, trade_date="20260703") == (10.50, 9.50)
    assert calc_stk_limit(10.00, "600519", "SH", is_st=True, trade_date="20260706") == (11.00, 9.00)
    assert calc_stk_limit(10.00, "600519", "SH", is_st=True, trade_date="20261204") == (11.00, 9.00)
    # Unreformed S share stays 5%
    assert calc_stk_limit(10.00, "600182", "SH", is_st=False, trade_date="20261204", name="S佳通") == (10.50, 9.50)
    # ChiNext & STAR 20%
    assert calc_stk_limit(10.00, "300750", "SZ", is_st=True, trade_date="20260601") == (12.00, 8.00)
    assert calc_stk_limit(10.00, "688111", "SH", is_st=False, trade_date="20261204") == (12.00, 8.00)
    # BSE 30% with ROUND_DOWN for up_limit and ROUND_UP for down_limit:
    # 10.03 * 1.30 = 13.039 -> 13.03; 10.03 * 0.70 = 7.021 -> 7.03
    assert calc_stk_limit(10.03, "920000", "BJ", is_st=False, trade_date="20261204") == (13.03, 7.03)
    # IPO no-limit window returns (0.0, 0.0) and is skipped by build_local_stk_limit_rows / cross_validate_stk_limit
    tdays = ["20261130", "20261201", "20261202", "20261203", "20261204", "20261207"]
    assert calc_stk_limit(20.0, "603999", "SH", trade_date="20261204", list_date="20261130", trading_dates=tdays) == (0.0, 0.0)
    assert calc_stk_limit(20.0, "603999", "SH", trade_date="20261207", list_date="20261130", trading_dates=tdays) == (22.0, 18.0)
    assert calc_stk_limit(20.0, "920999", "BJ", trade_date="20261130", list_date="20261130", trading_dates=tdays) == (0.0, 0.0)
    assert calc_stk_limit(20.0, "920999", "BJ", trade_date="20261201", list_date="20261130", trading_dates=tdays) == (26.0, 14.0)

    from bigb_stock.ingest.local_calc import build_local_stk_limit_rows

    built = build_local_stk_limit_rows(
        [
            {"code": "603999", "exchange": "SH", "trade_date": "20261204", "pre_close": 20.0},
            {"code": "002727", "exchange": "SZ", "trade_date": "20261204", "pre_close": 10.05},
        ],
        list_date_map={("603999", "SH"): "20261130", ("002727", "SZ"): "20140702"},
        trading_dates=tdays,
    )
    assert len(built) == 1 and built[0]["code"] == "002727"
    cv = cross_validate_stk_limit(
        [
            {"code": "603999", "exchange": "SH", "trade_date": "20261204", "up_limit": 999.0, "down_limit": 0.01},
            {"code": "002727", "exchange": "SZ", "trade_date": "20261204", "up_limit": 11.06, "down_limit": 9.05},
        ],
        [
            {"code": "603999", "exchange": "SH", "trade_date": "20261204", "pre_close": 20.0},
            {"code": "002727", "exchange": "SZ", "trade_date": "20261204", "pre_close": 10.05},
        ],
        list_date_map={("603999", "SH"): "20261130", ("002727", "SZ"): "20140702"},
        trading_dates=tdays,
    )
    assert cv["compared"] == 1 and cv["exact_matches"] == 1 and cv["skipped_ipo_no_limit"] == 1


@pytest.mark.skipif(not _has_real_lake(), reason="Local migrated data lake not accessible")
def test_local_calc_stk_limit_matches_real_pro_20261204_ge_99_9pct() -> None:
    td = "20261204"
    off_rows = pl.read_parquet(RAW_DIR / "stk_limit" / f"date={td}" / "data.parquet").to_dicts()
    kline_rows = pl.read_parquet(RAW_DIR / "daily_kline" / f"date={td}" / "data.parquet").to_dicts()
    st_df = pl.read_parquet(RAW_DIR / "hist_st_flags" / f"date={td}" / "data.parquet")
    sb_df = pl.read_parquet(RAW_DIR / "stock_basic" / "data.parquet")

    name_map = {
        (str(r["code"]), str(r["exchange"])): str(r["name"])
        for r in sb_df.to_dicts()
        if r.get("code") and r.get("exchange") and r.get("name")
    }
    # Exclude newly listed IPOs (< 10 calendar days before 20261204) whose first 5 days have no price limits
    mature_keys = {
        (str(r["code"]), str(r["exchange"]))
        for r in sb_df.to_dicts()
        if r.get("code") and r.get("exchange") and str(r.get("list_date") or "19900101") <= "20261124"
    }
    st_flags = {
        (str(r["code"]), str(r["exchange"])): bool(r.get("is_st", False))
        for r in st_df.to_dicts()
    }
    mature_off = [r for r in off_rows if (str(r["code"]), str(r["exchange"])) in mature_keys]
    mature_kline = [r for r in kline_rows if (str(r["code"]), str(r["exchange"])) in mature_keys]

    res = cross_validate_stk_limit(mature_off, mature_kline, st_flags=st_flags, name_map=name_map)
    assert res["compared"] >= 5000
    assert res["match_rate"] >= 0.999, f"Expected >= 99.9% match rate, got {res}"

    # Also verify full universe without name_map stays >= 99.9%
    res_no_name = cross_validate_stk_limit(mature_off, mature_kline, st_flags=st_flags)
    assert res_no_name["match_rate"] >= 0.999, f"Expected >= 99.9% without name_map, got {res_no_name}"


class _FakeTushareProClient:
    """Recorded offline fixture replacing Tushare pro_api (zero network)."""

    def __init__(self, *, adj_dates: set[str] | None = None) -> None:
        self.stock_basic_statuses: list[str] = []
        self.index_daily_calls = 0
        self.stk_limit_calls = 0
        self.moneyflow_calls = 0
        self.adj_dates = adj_dates

    def trade_cal(self, exchange: str = "SSE", start_date: str = "", end_date: str = "") -> pd.DataFrame:
        return pd.DataFrame(
            [
                {"exchange": "SSE", "cal_date": "20261201", "is_open": 1, "pretrade_date": "20261130"},
                {"exchange": "SSE", "cal_date": "20261202", "is_open": 1, "pretrade_date": "20261201"},
                {"exchange": "SSE", "cal_date": "20261203", "is_open": 1, "pretrade_date": "20261202"},
                {"exchange": "SSE", "cal_date": "20261204", "is_open": 1, "pretrade_date": "20261203"},
            ]
        )

    def stock_basic(self, exchange: str = "", list_status: str = "L", fields: str = "") -> pd.DataFrame:
        self.stock_basic_statuses.append(list_status)
        if list_status == "L":
            return pd.DataFrame(
                [
                    {
                        "ts_code": "000001.SZ",
                        "symbol": "000001",
                        "name": "平安银行",
                        "area": "深圳",
                        "industry": "银行",
                        "market": "主板",
                        "exchange": "SZSE",
                        "list_status": "L",
                        "list_date": "19910403",
                        "delist_date": None,
                        "is_hs": "S",
                    },
                    {
                        "ts_code": "600519.SH",
                        "symbol": "600519",
                        "name": "贵州茅台",
                        "area": "贵州",
                        "industry": "白酒",
                        "market": "主板",
                        "exchange": "SSE",
                        "list_status": "L",
                        "list_date": "20010827",
                        "delist_date": None,
                        "is_hs": "H",
                    },
                ]
            )
        return pd.DataFrame()

    def namechange(self, **kwargs: Any) -> pd.DataFrame:
        return pd.DataFrame()

    def daily(self, trade_date: str) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "ts_code": "000001.SZ",
                    "trade_date": trade_date,
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.9,
                    "close": 10.4,
                    "pre_close": 10.0,
                    "vol": 100_000.0,
                    "amount": 104_000.0,  # k-yuan
                },
                {
                    "ts_code": "600519.SH",
                    "trade_date": trade_date,
                    "open": 1500.0,
                    "high": 1530.0,
                    "low": 1490.0,
                    "close": 1520.0,
                    "pre_close": 1500.0,
                    "vol": 20_000.0,
                    "amount": 3_040_000.0,
                },
            ]
        )

    def adj_factor(self, trade_date: str) -> pd.DataFrame:
        if self.adj_dates is not None and trade_date not in self.adj_dates:
            return pd.DataFrame()
        return pd.DataFrame(
            [
                {"ts_code": "000001.SZ", "trade_date": trade_date, "adj_factor": 120.0},
                {"ts_code": "600519.SH", "trade_date": trade_date, "adj_factor": 8.5},
            ]
        )

    def daily_basic(self, trade_date: str, fields: str = "") -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "ts_code": "000001.SZ",
                    "trade_date": trade_date,
                    "turnover_rate": 1.2,
                    "turnover_rate_f": 2.4,
                    "volume_ratio": 1.1,
                    "total_share": 1_940_000.0,
                    "float_share": 1_940_000.0,
                    "free_share": 970_000.0,
                    "total_mv": 20_000_000.0,
                    "circ_mv": 20_000_000.0,
                },
                {
                    "ts_code": "600519.SH",
                    "trade_date": trade_date,
                    "turnover_rate": 0.4,
                    "turnover_rate_f": 0.9,
                    "volume_ratio": 1.0,
                    "total_share": 125_000.0,
                    "float_share": 125_000.0,
                    "free_share": 55_000.0,
                    "total_mv": 190_000_000.0,
                    "circ_mv": 190_000_000.0,
                },
            ]
        )

    def index_daily(self, **kwargs: Any) -> pd.DataFrame:
        self.index_daily_calls += 1
        return pd.DataFrame()

    def stk_limit(self, trade_date: str) -> pd.DataFrame:
        self.stk_limit_calls += 1
        return pd.DataFrame()

    def moneyflow(self, trade_date: str) -> pd.DataFrame:
        self.moneyflow_calls += 1
        return pd.DataFrame()


class _FakeBaoStockModule:
    """Recorded offline BaoStock fixture for index_daily failover testing."""

    class _LoginRes:
        error_code = "0"
        error_msg = "success"

    class _QueryRes:
        def __init__(self, rows: list[list[str]]) -> None:
            self.error_code = "0"
            self.error_msg = "success"
            self.fields = ["date", "code", "open", "high", "low", "close", "preclose", "volume", "amount", "pctChg"]
            self._rows = rows
            self._idx = -1

        def next(self) -> bool:
            self._idx += 1
            return self._idx < len(self._rows)

        def get_row_data(self) -> list[str]:
            return self._rows[self._idx]

    def login(self):
        return self._LoginRes()

    def logout(self):
        return None

    def query_history_k_data_plus(self, bs_code: str, fields: str, **kwargs: Any):
        return self._QueryRes(
            [
                ["2026-12-04", bs_code, "3300.0", "3350.0", "3290.0", "3340.0", "3300.0", "500000000", "900000000000", "1.21"]
            ]
        )


def test_free_mode_end_to_end_fixtures_schema_parity_and_moneyflow_em_isolation(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    db_path = tmp_path / "catalog.duckdb"
    ws_dir = tmp_path / "workspace"

    # Pre-seed a delisted stock (list_status='D') in local stock_basic to prove Free mode preserves it
    write_parquet_atomic(
        raw_dir / "stock_basic" / "data.parquet",
        [
            {
                "code": "000003",
                "exchange": "SZ",
                "asset_type": "stock",
                "board": "main",
                "name": "PT金田A",
                "area": "深圳",
                "industry": "综合",
                "market": "主板",
                "list_status": "D",
                "list_date": "19910703",
                "delist_date": "20020614",
                "is_hs": "N",
            }
        ],
    )

    fake_pro = _FakeTushareProClient()

    def fake_tdx_bars(mkt: int, code: str, category: int, count: int) -> list[dict[str, Any]]:
        return [
            {
                "datetime": "2026-12-03 15:00",
                "open": 3280.0,
                "high": 3310.0,
                "low": 3270.0,
                "close": 3300.0,
                "vol": 4.8e8,
                "amount": 8.5e11,
            },
            {
                "datetime": "2026-12-04 15:00",
                "open": 3305.0,
                "high": 3350.0,
                "low": 3295.0,
                "close": 3340.0,
                "vol": 5.2e8,
                "amount": 9.2e11,
            },
        ]

    def fake_em_http(url: str, timeout: float) -> dict[str, Any]:
        return {
            "data": {
                "total": 2,
                "diff": [
                    {
                        "f12": "000001",
                        "f13": 0,
                        "f14": "平安银行",
                        "f6": 104_000_000.0,   # yuan -> 10,400 wan
                        "f62": 15_000_000.0,   # yuan -> 1,500 wan
                        "f184": 14.42,
                        "f66": 10_000_000.0,
                        "f72": 5_000_000.0,
                        "f78": -3_000_000.0,
                        "f84": -12_000_000.0,
                    },
                    {
                        "f12": "600519",
                        "f13": 1,
                        "f14": "贵州茅台",
                        "f6": 3_040_000_000.0,
                        "f62": -25_000_000.0,
                        "f184": -0.82,
                        "f66": -15_000_000.0,
                        "f72": -10_000_000.0,
                        "f78": 5_000_000.0,
                        "f84": 20_000_000.0,
                    },
                ],
            }
        }

    reg = ProviderRegistry()
    reg.register(TushareBatchProvider(token="dummy_tok", interval_sec=0.0, tier="free", pro_client=fake_pro))
    reg.register(TdxBatchProvider(bar_fetcher=fake_tdx_bars))
    reg.register(BaoStockBatchProvider(bs_module=_FakeBaoStockModule()))
    reg.register(EastmoneyBatchProvider(http_get_json=fake_em_http))

    cfg = AppConfig(raw_dir=raw_dir, db_path=db_path, workspace_dir=ws_dir)
    src_cfg = SourcesConfig(
        tushare_tier="free",
        batch_routing={
            "trade_cal": "tushare",
            "stock_basic": "tushare",
            "daily_kline": "tushare",
            "adj_factor": "tushare",
            "daily_basic": "tushare",
            "index_daily": "tushare",  # Free mode MUST downgrade tushare -> tdx -> baostock!
            "stk_limit": "tushare",
            "moneyflow": "tushare",
            "moneyflow_em": "eastmoney",
        },
    )
    pipe = IngestPipeline(cfg, src_cfg, registry=reg)
    pipe.sync_base_tables()

    # 1. Free mode stock_basic fetches ONLY 'L' and merges/preserves existing local 'D' delisted rows
    assert fake_pro.stock_basic_statuses == ["L"]
    sb_df = pl.read_parquet(raw_dir / "stock_basic" / "data.parquet")
    assert set(sb_df["code"].to_list()) == {"000001", "000003", "600519"}
    delisted_row = sb_df.filter(pl.col("code") == "000003").to_dicts()[0]
    assert delisted_row["list_status"] == "D" and delisted_row["delist_date"] == "20020614"

    # 2. Free mode daily sync
    res = pipe.sync_range(start_date="20261204", end_date="20261204")
    assert res["tier"] == "free"
    assert res["alignment"]["aligned"] is True
    # Tushare paid endpoints MUST NOT be called in free mode
    assert fake_pro.index_daily_calls == 0
    assert fake_pro.stk_limit_calls == 0
    assert fake_pro.moneyflow_calls == 0

    # Verify schemas & sources across all free-mode tables
    idx_df = pl.read_parquet(partition_path(raw_dir, "index_daily", "20261204"))
    assert idx_df.height == 5
    assert set(idx_df["source"].to_list()) == {"tdx"}
    assert set(idx_df["asset_type"].to_list()) == {"index"}
    assert "ts_code" not in idx_df.columns

    lim_df = pl.read_parquet(partition_path(raw_dir, "stk_limit", "20261204"))
    assert lim_df.height == 2
    assert set(lim_df["source"].to_list()) == {"local_calc"}
    assert set(lim_df.columns) == {"code", "exchange", "asset_type", "trade_date", "up_limit", "down_limit", "pre_close", "source"}

    # 3. Physical isolation: moneyflow_em written, Pro moneyflow NEVER created or touched!
    mf_em_path = partition_path(raw_dir, "moneyflow_em", "20261204")
    assert mf_em_path.exists()
    assert not (raw_dir / "moneyflow").exists()
    # Explicitly trying to sync 'moneyflow' under free mode must still refuse to write it
    pipe.sync_range(start_date="20261204", end_date="20261204", tables=("moneyflow",))
    assert not (raw_dir / "moneyflow").exists()

    # 4. PointInTimeReader transparent dual-source moneyflow read
    reader = PointInTimeReader(raw_dir)
    assert reader.load_moneyflow_up_to("20261204", tier="pro") is None
    mf_free = reader.load_moneyflow_up_to("20261204", tier="free")
    assert mf_free is not None and mf_free.height == 2
    row_pa = mf_free.filter(pl.col("full_code") == "000001.SZ").to_dicts()[0]
    assert row_pa["main_net_wan"] == pytest.approx(1500.0)
    assert row_pa["mf_turnover_wan"] == pytest.approx(10400.0)
    assert row_pa["source"] == "eastmoney"
    # Auto falls back to moneyflow_em when moneyflow absent
    mf_auto = reader.load_moneyflow_up_to("20261204", tier="auto")
    assert mf_auto is not None and mf_auto.height == 2

    # 5. TDX failure automatically falls back to BaoStock for index_daily
    raw_fb = tmp_path / "raw_fb"
    write_parquet_atomic(
        raw_fb / "trade_cal" / "exchange=SSE" / "data.parquet",
        [{"exchange": "SSE", "cal_date": "20261204", "is_open": True, "pretrade_date": "20261203"}],
    )

    def failing_tdx(*args: Any, **kwargs: Any):
        raise ConnectionError("all TDX nodes unreachable")

    reg_fb = ProviderRegistry()
    reg_fb.register(TushareBatchProvider(token="dummy", interval_sec=0.0, tier="free", pro_client=fake_pro))
    reg_fb.register(TdxBatchProvider(bar_fetcher=failing_tdx))
    reg_fb.register(BaoStockBatchProvider(bs_module=_FakeBaoStockModule()))
    pipe_fb = IngestPipeline(
        AppConfig(raw_dir=raw_fb, db_path=tmp_path / "fb.duckdb", workspace_dir=tmp_path / "ws_fb"),
        src_cfg,
        registry=reg_fb,
    )
    pipe_fb.sync_range(start_date="20261204", end_date="20261204", tables=("index_daily",))
    idx_fb = pl.read_parquet(partition_path(raw_fb, "index_daily", "20261204"))
    assert idx_fb.height == 5 and set(idx_fb["source"].to_list()) == {"baostock"}


def test_dual_v2_and_vpa_monthly_consume_moneyflow_em_in_free_mode(tmp_path: Path) -> None:
    """Verify both strategies run cleanly against isolated moneyflow_em when Pro moneyflow does not exist."""
    raw = tmp_path / "raw"
    n_days = 80
    dates = [f"2025{(i // 22) + 1:02d}{(i % 22) + 1:02d}" for i in range(n_days)]
    last_td = dates[-1]

    sb_rows = [
        {
            "code": f"6000{i:02d}",
            "exchange": "SH",
            "asset_type": "stock",
            "board": "main",
            "name": f"样本股{i}",
            "industry": f"行业{i % 4}",
            "market": "主板",
            "list_status": "L",
            "list_date": "20200101",
        }
        for i in range(10)
    ]
    write_parquet_atomic(raw / "stock_basic" / "data.parquet", sb_rows)

    idx_rows = []
    for d_i, td in enumerate(dates):
        px = 1000.0 * (1.0 + 0.003 * d_i)
        amt = 5e8 if d_i < 50 else 7.5e8
        for code, exch in [("000001", "SH"), ("399001", "SZ"), ("000300", "SH"), ("000905", "SH"), ("000852", "SH")]:
            idx_rows.append(
                {
                    "code": code,
                    "exchange": exch,
                    "asset_type": "index",
                    "trade_date": td,
                    "open": px * 0.998,
                    "high": px * 1.005,
                    "low": px * 0.995,
                    "close": px,
                    "pre_close": px * 0.998,
                    "pct_chg": 0.3,
                    "vol": 1e7,
                    "amount": amt,
                    "amount_yuan": amt * 1000.0,
                }
            )
    write_parquet_atomic(partition_path(raw, "index_daily", last_td), idx_rows)

    k_rows, db_rows, mf_em_rows = [], [], []
    for s_i, sb in enumerate(sb_rows):
        for d_i, td in enumerate(dates):
            c = 20.0 * (1.0 + 0.0025 * d_i) + 0.1 * (s_i % 3)
            k_rows.append(
                {
                    "code": sb["code"],
                    "exchange": sb["exchange"],
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": c * 0.995,
                    "high": c * 1.02,
                    "low": c * 0.985,
                    "close": c,
                    "pre_close": c * 0.995,
                    "vol": 100_000.0,
                    "amount_yuan": 1.2e8,
                    "amplitude_pct": 3.5,
                }
            )
            db_rows.append(
                {
                    "code": sb["code"],
                    "exchange": sb["exchange"],
                    "asset_type": "stock",
                    "trade_date": td,
                    "turnover_rate": 3.0,
                    "turnover_rate_f": 3.0,
                    "volume_ratio": 1.0,
                    "total_share": 40_000.0,
                    "float_share": 35_000.0,
                    "free_share": 30_000.0,
                    "circ_mv": 800_000.0,
                    "total_mv": 900_000.0,
                    "source": "tushare",
                }
            )
            mf_em_rows.append(
                {
                    "code": sb["code"],
                    "exchange": sb["exchange"],
                    "asset_type": "stock",
                    "trade_date": td,
                    "main_net_wan": 800.0 + s_i * 50.0,
                    "mf_turnover_wan": 12_000.0,
                    "source": "eastmoney",
                }
            )
    write_parquet_atomic(partition_path(raw, "daily_kline", last_td), k_rows)
    write_parquet_atomic(partition_path(raw, "daily_basic", last_td), db_rows)
    write_parquet_atomic(partition_path(raw, "moneyflow_em", last_td), mf_em_rows)
    assert not (raw / "moneyflow").exists()

    reader = PointInTimeReader(raw)
    dual_res = DualV2Scanner(reader, DualV2Params(), moneyflow_tier="free").scan_date(last_td)
    assert dual_res["trade_date"] == last_td

    vpa_res = VPAMonthlyScanner(reader, VPAMonthlyParams(), moneyflow_tier="free").scan_date(last_td)
    assert vpa_res["macro_regime"]["macro_state"] == "BULL"
    assert len(vpa_res["picks"]) == 8
    # Confirm non-zero mf10_pct flowed in from moneyflow_em (not all zeros!)
    assert any(p["mf10_pct"] > 0.0 for p in vpa_res["picks"])


def test_three_day_adj_factor_gap_blocks_evening_and_hourly_drip_sync_auto_unblocks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Simulate a 3-day adj_factor lag behind daily_kline:
    - Alignment gate blocks signal/rank/review during batch evening;
    - 3 hourly drip-sync calls catch up 1 day each;
    - Day 3 catch-up reaches alignment and automatically triggers evening pipeline!"""
    home = tmp_path / "bigb_home"
    raw_dir = home / "data" / "raw"
    cfg_dir = home / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "settings.toml").write_text("", encoding="utf-8")
    (cfg_dir / "sources.toml").write_text('tushare_tier = "free"\n', encoding="utf-8")
    (cfg_dir / "secrets.env").write_text("BIGB_TUSHARE_TOKEN=dummy_free_token_12345\n", encoding="utf-8")

    days = ["20261201", "20261202", "20261203", "20261204"]
    write_parquet_atomic(
        raw_dir / "trade_cal" / "exchange=SSE" / "data.parquet",
        [{"exchange": "SSE", "cal_date": d, "is_open": True, "pretrade_date": days[max(0, i - 1)]} for i, d in enumerate(days)],
    )
    write_parquet_atomic(
        raw_dir / "stock_basic" / "data.parquet",
        [
            {
                "code": "000001",
                "exchange": "SZ",
                "asset_type": "stock",
                "board": "main",
                "name": "平安银行",
                "list_status": "L",
                "list_date": "19910403",
            }
        ],
    )
    for d in days:
        write_parquet_atomic(
            partition_path(raw_dir, "daily_kline", d),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": d,
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.9,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "vol": 100_000.0,
                    "amount_yuan": 102_000_000.0,
                    "amplitude_pct": 6.0,
                    "source": "tushare",
                }
            ],
        )
        write_parquet_atomic(
            partition_path(raw_dir, "daily_basic", d),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": d,
                    "turnover_rate": 1.2,
                    "turnover_rate_f": 2.4,
                    "volume_ratio": 1.0,
                    "total_share": 1_000_000.0,
                    "float_share": 1_000_000.0,
                    "free_share": 500_000.0,
                    "total_mv": 10_000_000.0,
                    "circ_mv": 10_000_000.0,
                    "source": "tushare",
                }
            ],
        )
        write_parquet_atomic(
            partition_path(raw_dir, "stk_limit", d),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": d,
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "pre_close": 10.0,
                    "source": "local_calc",
                }
            ],
        )
        write_parquet_atomic(
            partition_path(raw_dir, "index_daily", d),
            [
                {
                    "code": "000001",
                    "exchange": "SH",
                    "asset_type": "index",
                    "trade_date": d,
                    "open": 3300.0,
                    "high": 3320.0,
                    "low": 3290.0,
                    "close": 3310.0,
                    "pre_close": 3300.0,
                    "change": 10.0,
                    "pct_chg": 0.3,
                    "vol": 5e8,
                    "amount": 9e8,
                    "amount_yuan": 9e11,
                    "amplitude_pct": 0.9091,
                    "source": "tdx",
                }
            ],
        )

    # Only D0=20261201 has adj_factor -> 3-day gap (20261202, 20261203, 20261204 missing!)
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", "20261201"),
        [
            {
                "code": "000001",
                "exchange": "SZ",
                "asset_type": "stock",
                "trade_date": "20261201",
                "adj_factor": 120.0,
                "source": "tushare",
            }
        ],
    )

    # Track calls to signal/rank/review CLI commands
    stage_calls: list[str] = []
    import bigb_stock.cli as cli_mod
    import bigb_stock.ingest.pipeline as pipe_mod

    monkeypatch.setattr(cli_mod.signal_run, "callback", lambda *a, **kw: stage_calls.append("signal"))
    monkeypatch.setattr(cli_mod.rank_run, "callback", lambda *a, **kw: stage_calls.append("rank"))
    monkeypatch.setattr(cli_mod.review_run, "callback", lambda *a, **kw: stage_calls.append("review"))

    # Inject offline Tushare provider into build_default_registry so CLI drip-sync uses zero network
    fake_pro = _FakeTushareProClient()
    orig_build_reg = pipe_mod.build_default_registry

    def _offline_registry(cfg_arg: AppConfig, src_arg: SourcesConfig) -> ProviderRegistry:
        reg = orig_build_reg(cfg_arg, src_arg)
        reg.register(TushareBatchProvider(token="dummy", interval_sec=0.0, tier="free", pro_client=fake_pro))
        return reg

    monkeypatch.setattr(pipe_mod, "build_default_registry", _offline_registry)

    runner = CliRunner()

    # Step 0: Evening run with 3-day gap MUST block signal/rank/review
    r0 = runner.invoke(
        cli,
        ["--home", str(home), "batch", "evening", "--date", "20261204", "--skip-sync", "--no-shortline", "--no-notify"],
    )
    assert r0.exit_code == 0, r0.output
    out0 = json.loads(r0.output)
    assert out0["status"] == "blocked_unaligned"
    assert out0["alignment"]["aligned"] is False
    assert out0["alignment"]["missing_adj_dates"] == ["20261202", "20261203", "20261204"]
    assert stage_calls == []
    st0 = json.loads((home / "workspace" / "batch_status.json").read_text(encoding="utf-8"))
    assert st0["status"] == "blocked_unaligned" and st0["aligned"] is False

    # Hour 1 drip-sync: catches up 20261202 only -> still unaligned -> does NOT trigger evening
    r1 = runner.invoke(
        cli,
        ["--home", str(home), "ingest", "drip-sync", "--max-days", "1", "--end-date", "20261204", "--no-notify"],
    )
    assert r1.exit_code == 0, r1.output
    out1 = json.loads(r1.output)
    assert out1["synced_dates"] == ["20261202"]
    assert out1["remaining_missing"] == 2
    assert out1["aligned"] is False
    assert out1["evening_triggered"] is False
    assert stage_calls == []

    # Hour 2 drip-sync: catches up 20261203 only -> still unaligned -> does NOT trigger evening
    r2 = runner.invoke(
        cli,
        ["--home", str(home), "ingest", "drip-sync", "--max-days", "1", "--end-date", "20261204", "--no-notify"],
    )
    assert r2.exit_code == 0, r2.output
    out2 = json.loads(r2.output)
    assert out2["synced_dates"] == ["20261203"]
    assert out2["remaining_missing"] == 1
    assert out2["aligned"] is False
    assert out2["evening_triggered"] is False
    assert stage_calls == []

    # Hour 3 drip-sync: catches up 20261204 -> aligned! -> AUTO-TRIGGERS signal -> rank -> review!
    r3 = runner.invoke(
        cli,
        ["--home", str(home), "ingest", "drip-sync", "--max-days", "1", "--end-date", "20261204", "--no-notify"],
    )
    assert r3.exit_code == 0, r3.output
    # CLI prints batch_evening JSON followed by drip-sync JSON; parse last JSON object
    decoder = json.JSONDecoder()
    objs: list[dict[str, Any]] = []
    idx = 0
    txt = r3.output.strip()
    while idx < len(txt):
        while idx < len(txt) and txt[idx].isspace():
            idx += 1
        if idx >= len(txt):
            break
        obj, end_idx = decoder.raw_decode(txt, idx)
        objs.append(obj)
        idx = end_idx
    assert len(objs) == 2
    evening_out, drip_out = objs[0], objs[1]
    assert evening_out["status"] == "completed"
    assert drip_out["synced_dates"] == ["20261204"]
    assert drip_out["remaining_missing"] == 0
    assert drip_out["aligned"] is True
    assert drip_out["ready_for_evening"] is True
    assert drip_out["evening_triggered"] is True
    assert stage_calls == ["signal", "rank", "review"]
    st3 = json.loads((home / "workspace" / "batch_status.json").read_text(encoding="utf-8"))
    assert st3["last_completed_date"] == "20261204"
    assert st3["status"] == "completed"
    assert st3["aligned"] is True

    # Hour 4 drip-sync: already aligned -> instant no-op (zero extra fetches, zero re-trigger)
    r4 = runner.invoke(
        cli,
        ["--home", str(home), "ingest", "drip-sync", "--max-days", "1", "--end-date", "20261204", "--no-notify"],
    )
    assert r4.exit_code == 0, r4.output
    out4 = json.loads(r4.output)
    assert out4["status"] == "aligned"
    assert out4["synced_dates"] == []
    assert out4["evening_triggered"] is False
    assert stage_calls == ["signal", "rank", "review"]


def test_alignment_gate_rejects_partial_row_coverage_and_mismatched_source(tmp_path: Path) -> None:
    """即使 adj_factor 分区文件存在，行覆盖率不足 99% 或主源不一致也必须被对齐闸门拦截。"""
    raw_dir = tmp_path / "raw"
    td = "20261204"
    write_parquet_atomic(
        partition_path(raw_dir, "daily_kline", td),
        [
            {"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": td, "close": 10.0, "source": "tushare"},
            {"code": "600519", "exchange": "SH", "asset_type": "stock", "trade_date": td, "close": 1500.0, "source": "tushare"},
        ],
    )
    # 场景 1：仅覆盖 1/2 (50% < 99%)
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", td),
        [{"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": td, "adj_factor": 1.0, "source": "tushare"}],
    )
    pipe = IngestPipeline(AppConfig(bigb_home=tmp_path, raw_dir=raw_dir), SourcesConfig())
    st_cov = pipe.check_adj_factor_alignment(trade_date=td)
    assert st_cov.aligned is False and st_cov.coverage_rate == pytest.approx(0.5)

    # 场景 2：覆盖 100% 但主源不一致（kline=tushare vs adj=eastmoney）
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", td),
        [
            {"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": td, "adj_factor": 1.0, "source": "eastmoney"},
            {"code": "600519", "exchange": "SH", "asset_type": "stock", "trade_date": td, "adj_factor": 50.0, "source": "eastmoney"},
        ],
    )
    st_src = pipe.check_adj_factor_alignment(trade_date=td)
    assert st_src.aligned is False and "主源不一致" in st_src.reason

    # 场景 3：100% 覆盖且同源 -> 放行
    write_parquet_atomic(
        partition_path(raw_dir, "adj_factor", td),
        [
            {"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": td, "adj_factor": 1.0, "source": "tushare"},
            {"code": "600519", "exchange": "SH", "asset_type": "stock", "trade_date": td, "adj_factor": 50.0, "source": "tushare"},
        ],
    )
    st_ok = pipe.check_adj_factor_alignment(trade_date=td)
    assert st_ok.aligned is True and st_ok.coverage_rate == pytest.approx(1.0)
