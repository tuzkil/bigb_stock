from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.signal.vpa_monthly import (
    VPAMonthlyParams,
    VPAMonthlyScanner,
    build_vpa_stock_exit_plan,
    format_vpa_monthly_report,
)


def test_build_vpa_stock_exit_plan_board_and_engine_scaling() -> None:
    bull_main = build_vpa_stock_exit_plan(
        engine_type="BULL_MIDCAP_EMA20",
        board="主板",
        ref_price=20.0,
        qfq_ema10=19.5,
        qfq_ema20=19.0,
        qfq_ma20=18.8,
    )
    assert bull_main["sl_pct"] == -9.0
    assert bull_main["sl_ref_price"] == 18.20
    assert bull_main["tp_ema10_activate_pct"] == 22.0
    assert bull_main["tp_trail_activate_pct"] == 28.0
    assert bull_main["tp_trail_drawdown_pct"] == 12.0
    assert bull_main["entry_price_band"] == [18.80, 21.20]

    bull_chi = build_vpa_stock_exit_plan(
        engine_type="BULL_MIDCAP_EMA20",
        board="创业板",
        ref_price=30.0,
        qfq_ema10=29.0,
        qfq_ema20=28.0,
        qfq_ma20=27.5,
    )
    assert bull_chi["sl_pct"] == -11.0
    assert bull_chi["tp_ema10_activate_pct"] == 28.0
    assert bull_chi["tp_trail_activate_pct"] == 35.0
    assert bull_chi["tp_trail_drawdown_pct"] == 15.0

    rng_main = build_vpa_stock_exit_plan(
        engine_type="RANGE_LOWPOS_SPRING",
        board="主板",
        ref_price=10.0,
        qfq_ema10=10.1,
        qfq_ema20=10.2,
        qfq_ma20=10.3,
    )
    assert rng_main["sl_pct"] == -13.0
    assert rng_main["sl_ref_price"] == 8.70
    assert rng_main["tp_ema10_activate_pct"] is None
    assert rng_main["tp_trail_activate_pct"] == 28.0


def _write_synthetic_raw_dir(tmp_path: Path, trend: str) -> Path:
    raw = tmp_path / "raw"
    n_days = 90
    base_dates = [f"2025{(i // 22) + 1:02d}{(i % 22) + 1:02d}" for i in range(n_days)]

    # 1. stock_basic using standardized (code, exchange, asset_type, board) schema
    sb_rows = []
    for i in range(12):
        code = f"6000{i:02d}" if i < 6 else f"3000{i:02d}"
        exch = "SH" if i < 6 else "SZ"
        sb_rows.append(
            {
                "code": code,
                "exchange": exch,
                "asset_type": "stock",
                "board": "main" if i < 6 else "chinext",
                "name": f"测试股{i}",
                "industry": f"行业{i % 5}",
                "market": "主板" if i < 6 else "创业板",
                "list_status": "L",
                "list_date": "20200101",
            }
        )
    # Add STAR (excluded) and ST (excluded)
    sb_rows.append(
        {
            "code": "688001",
            "exchange": "SH",
            "asset_type": "stock",
            "board": "star",
            "name": "科创测试",
            "industry": "半导体",
            "market": "科创板",
            "list_status": "L",
            "list_date": "20200101",
        }
    )
    sb_rows.append(
        {
            "code": "000099",
            "exchange": "SZ",
            "asset_type": "stock",
            "board": "main",
            "name": "*ST测试",
            "industry": "综合",
            "market": "主板",
            "list_status": "L",
            "list_date": "20200101",
        }
    )
    (raw / "stock_basic").mkdir(parents=True, exist_ok=True)
    pl.DataFrame(sb_rows).write_parquet(raw / "stock_basic" / "data.parquet")

    # 1b. namechange
    (raw / "namechange").mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [
            {
                "code": "600000",
                "exchange": "SH",
                "asset_type": "stock",
                "name": "旧名股0",
                "start_date": "20200101",
                "end_date": "20241231",
                "ann_date": "20200101",
            },
            {
                "code": "600000",
                "exchange": "SH",
                "asset_type": "stock",
                "name": "测试股0",
                "start_date": "20250101",
                "end_date": None,
                "ann_date": "20250101",
            },
        ]
    ).write_parquet(raw / "namechange" / "data.parquet")

    # 2. index_daily
    idx_rows = []
    idx_codes = [
        ("000001", "SH"),
        ("399001", "SZ"),
        ("000300", "SH"),
        ("000905", "SH"),
        ("000852", "SH"),
    ]
    for d_i, td in enumerate(base_dates):
        if trend == "bull":
            px = 1000.0 * (1.0 + 0.003 * d_i)
            amt = 5e8 if d_i < 60 else 7.5e8
        elif trend == "bear":
            px = 1000.0 * (1.0 - 0.003 * d_i)
            amt = 7e8 if d_i < 60 else 4.5e8
        else:
            px = 1000.0 + 5.0 * np.sin(d_i / 4.0) + (2.0 if d_i == n_days - 1 else 0.0)
            amt = 6e8 if d_i < 60 else 5.8e8
        for code, exch in idx_codes:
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
                    "pct_chg": 0.2,
                    "vol": 1e7,
                    "amount": amt,
                    "amount_yuan": amt * 1000.0,
                }
            )
    (raw / "index_daily" / f"date={base_dates[-1]}").mkdir(parents=True, exist_ok=True)
    pl.DataFrame(idx_rows).write_parquet(raw / "index_daily" / f"date={base_dates[-1]}" / "data.parquet")

    # 3. daily_kline & daily_basic
    k_rows, db_rows = [], []
    for sym_i, r in enumerate(sb_rows):
        code, exch = r["code"], r["exchange"]
        for d_i, td in enumerate(base_dates):
            if trend == "bull":
                c = 20.0 * (1.0 + 0.0025 * d_i) + 0.1 * (sym_i % 3)
            else:
                c = (25.0 if d_i < 30 else 18.0) + 0.05 * np.sin(d_i + sym_i)
            o = c * 0.995 if (d_i % 2 == 0) else c * 1.002
            h = c * 1.02
            lo = c * 0.985
            trf = 3.5 if d_i < 80 else 2.4
            k_rows.append(
                {
                    "code": code,
                    "exchange": exch,
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": o,
                    "high": h,
                    "low": lo,
                    "close": c,
                    "pre_close": o,
                    "vol": 100000.0,
                    "amount_yuan": 1.2e8,
                    "amplitude_pct": round((h - lo) / o * 100.0, 4),
                }
            )
            db_rows.append(
                {
                    "code": code,
                    "exchange": exch,
                    "asset_type": "stock",
                    "trade_date": td,
                    "turnover_rate": trf,
                    "turnover_rate_f": trf,
                    "volume_ratio": 1.0,
                    "total_share": 40000.0,
                    "float_share": 35000.0,
                    "free_share": 30000.0,
                    "circ_mv": 800000.0,
                    "total_mv": 900000.0,
                    "source": "tushare",
                }
            )
    (raw / "daily_kline" / f"date={base_dates[-1]}").mkdir(parents=True, exist_ok=True)
    (raw / "daily_basic" / f"date={base_dates[-1]}").mkdir(parents=True, exist_ok=True)
    pl.DataFrame(k_rows).write_parquet(raw / "daily_kline" / f"date={base_dates[-1]}" / "data.parquet")
    pl.DataFrame(db_rows).write_parquet(raw / "daily_basic" / f"date={base_dates[-1]}" / "data.parquet")
    return raw


def test_vpa_monthly_scanner_bull_and_bear_modes(tmp_path: Path) -> None:
    raw_bull = _write_synthetic_raw_dir(tmp_path / "b1", trend="bull")
    scanner_bull = VPAMonthlyScanner(PointInTimeReader(raw_bull), VPAMonthlyParams())
    res_bull = scanner_bull.scan_date("20250502", mode="hybrid")

    assert res_bull["macro_regime"]["macro_state"] == "BULL"
    assert res_bull["dual_mode_status"]["plan_A_bull_only"]["triggered"] is True
    assert res_bull["active_execution"]["target_pos_pct"] == 100.0
    assert len(res_bull["picks"]) == 8

    picked_codes = set()
    for p in res_bull["picks"]:
        assert "ts_code" not in p
        assert f"{p['code']}.{p['exchange']}" == p["full_code"]
        picked_codes.add(p["full_code"])
    assert "688001.SH" not in picked_codes
    assert "000099.SZ" not in picked_codes

    ind_counts: dict[str, int] = {}
    for p in res_bull["picks"]:
        ind_counts[p["industry"]] = ind_counts.get(p["industry"], 0) + 1
    assert max(ind_counts.values()) <= 2
    txt = format_vpa_monthly_report(res_bull)
    assert "【已触发!】" in txt

    raw_bear = _write_synthetic_raw_dir(tmp_path / "b2", trend="bear")
    scanner_bear = VPAMonthlyScanner(PointInTimeReader(raw_bear), VPAMonthlyParams())
    res_bear = scanner_bear.scan_date("20250502", mode="hybrid")
    assert res_bear["macro_regime"]["macro_state"] == "BEAR_BELOW_EMA20"
    assert res_bear["active_execution"]["target_pos_pct"] == 0.0
    assert res_bear["picks"] == []
    assert len(res_bear["watchlist"]) > 0

    with pytest.raises(ValueError):
        scanner_bear.scan_date("20250502", mode="invalid")
