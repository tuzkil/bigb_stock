from __future__ import annotations

import polars as pl

from bigb_stock.core.calendar import TradingCalendar
from bigb_stock.core.contracts import SignalOutcome, SignalSnapshot
from bigb_stock.eval_lab.attribution import (
    compute_factor_attribution,
    format_attribution_markdown,
)
from bigb_stock.eval_lab.outcomes import (
    backfill_outcomes_in_memory,
    compute_signal_outcome_from_forward_bars,
    join_snapshots_and_outcomes,
    tag_top20_labels,
)
from bigb_stock.eval_lab.walkforward import (
    compute_purge_cutoff,
    evaluate_rankers_walkforward,
    format_walkforward_markdown,
)
from bigb_stock.ranker import RegimeSwitch, ScorecardRanker, WhiteboxRanker, is_index_above_ma


def test_outcome_backfill_and_top20_positive_protection() -> None:
    fwd_locked = [
        {"trade_date": "20261102", "open": 11.0, "high": 11.0, "low": 11.0, "close": 11.0, "pre_close": 10.0}
    ]
    out_locked = compute_signal_outcome_from_forward_bars("002727.SZ", "20261101", fwd_locked)
    assert out_locked.t1_buyable is False and out_locked.label_status == "unbuyable"

    fwd_ok = [
        {
            "trade_date": f"202611{i + 2:02d}",
            "open": 10.0 + i * 0.1,
            "high": 10.5 + i * 0.1,
            "low": 9.8 + i * 0.1,
            "close": 10.2 + i * 0.1,
            "pre_close": 10.0 + max(0, i - 1) * 0.1,
        }
        for i in range(20)
    ]
    out_ok = compute_signal_outcome_from_forward_bars("002727.SZ", "20261101", fwd_ok)
    assert out_ok.t1_buyable is True
    assert out_ok.label_status == "complete"
    assert out_ok.ret_20d == round((12.1 / 10.0 - 1.0) * 100.0, 2)
    assert out_ok.max_drawdown_5d is not None and out_ok.max_drawdown_5d < 0

    bear_outcomes = [
        SignalOutcome(symbol=f"00000{i}.SZ", signal_date="20260401", t1_buyable=True, ret_20d=-float(i + 1))
        for i in range(5)
    ]
    tag_top20_labels(bear_outcomes)
    assert all(o.is_top20_20d is False for o in bear_outcomes)


def test_attribution_regime_and_walkforward() -> None:
    joined = []
    for _q_month, base_day in (("202501", "20250105"), ("202504", "20250405"), ("202507", "20250705")):
        for i in range(10):
            high_rps = 80.0 + i if i >= 7 else 25.0 + i * 2
            ret = 15.0 + i if i >= 7 else -2.0 + i * 0.3
            joined.append(
                {
                    "symbol": f"0000{i:02d}.SZ",
                    "signal_date": f"{base_day}",
                    "close": 10.0,
                    "rps_20": high_rps,
                    "rps_60": high_rps,
                    "vol_ratio": 3.0,
                    "close_pos": 0.85 if i >= 7 else 0.45,
                    "body_ratio": 0.7,
                    "upper_shadow_ratio": 0.1,
                    "dist_to_supply_pct": 12.0,
                    "range_pos_250d": 0.4,
                    "sector_rps": 75.0,
                    "market_breadth20": 0.6,
                    "t1_buyable": True,
                    "ret_20d": ret,
                    "max_drawdown_20d": -3.0,
                    "is_top20_20d": i >= 8,
                }
            )

    stats = compute_factor_attribution(joined, ["rps_20", "close_pos", "vol_ratio"])
    assert stats[0].factor in {"rps_20", "close_pos"}
    assert stats[0].cliffs_delta > 0.5
    md_attr = format_attribution_markdown(stats)
    assert "Cliff's Δ" in md_attr

    weak_snaps = [SignalSnapshot(symbol="002727.SZ", signal_date="20261123", market_breadth20=0.20)]
    dec = RegimeSwitch(breadth_floor=0.35, allow_zero_picks=True).evaluate(weak_snaps, index_above_ma20=False)
    assert dec.allow_picks is False and dec.max_picks_allowed == 0

    bm = evaluate_rankers_walkforward(
        joined,
        rankers=[WhiteboxRanker(), ScorecardRanker()],
        top_k_per_day=3,
        min_train_quarters=1,
    )
    assert len(bm) == 3
    by_name = {b.method_name: b for b in bm}
    assert by_name["whitebox"].mean_return_pct > by_name["baseline_all"].mean_return_pct
    assert by_name["scorecard"].mean_return_pct > by_name["baseline_all"].mean_return_pct
    assert "四路样本外滚动对比报告" in format_walkforward_markdown(bm)


def test_purge_window_5d_horizon_excess_return_and_index_ma() -> None:
    snaps = [
        {"symbol": "002727.SZ", "signal_date": "20261101"},
        {"symbol": "600519.SH", "signal_date": "20261101"},
    ]
    fwd_ok = [
        {
            "trade_date": f"202611{i + 2:02d}",
            "open": 10.0,
            "high": 10.5,
            "low": 9.9,
            "close": 11.0 if i == 4 else 10.2,
            "pre_close": 10.0,
        }
        for i in range(6)
    ]
    fwd_st_locked = [
        {"trade_date": "20261102", "open": 10.50, "high": 10.50, "low": 10.50, "close": 10.50, "pre_close": 10.0}
    ]
    idx_bars = [
        {"trade_date": f"202611{i + 2:02d}", "open": 3000.0, "close": 3060.0 if i == 4 else 3000.0}
        for i in range(6)
    ]
    outcomes = backfill_outcomes_in_memory(
        snap_rows=snaps,
        forward_bars_by_sym={"002727.SZ": fwd_ok, "600519.SH": fwd_st_locked},
        index_forward_bars=idx_bars,
        limit_map={("600519.SH", "20261102"): 10.50},
        st_map={("600519.SH", "20261102"): True},
    )
    assert outcomes[0].t1_buyable is True
    assert outcomes[0].ret_5d == 10.0
    assert outcomes[0].excess_ret_5d == 8.0
    assert outcomes[1].t1_buyable is False and outcomes[1].t1_status == "one_price_limit_up"

    cal = TradingCalendar([f"202503{d:02d}" for d in range(1, 30)] + ["20250401", "20250402"])
    cutoff_20 = compute_purge_cutoff("20250401", 20, calendar=cal)
    assert cutoff_20 < "20250315"

    class CaptureTrainRanker:
        name = "capture"

        def __init__(self) -> None:
            self.seen_train_dates: list[str] = []
            self.target_used: str = ""

        def fit(self, rows, target_col="is_top20_20d"):
            self.target_used = target_col
            self.seen_train_dates.extend(str(r["signal_date"]) for r in rows)

        def rank(self, snapshots, max_picks=5):
            return []

    rows_wf = [
        {
            "symbol": "000001.SZ",
            "signal_date": "20250110",
            "t1_buyable": True,
            "ret_5d": 5.0,
            "max_drawdown_5d": -1.0,
            "is_top20_5d": True,
        },
        {
            "symbol": "000002.SZ",
            "signal_date": "20250328",
            "t1_buyable": True,
            "ret_5d": 9.0,
            "max_drawdown_5d": -2.0,
            "is_top20_5d": True,
        },
        {
            "symbol": "000003.SZ",
            "signal_date": "20250401",
            "t1_buyable": True,
            "ret_5d": 4.0,
            "max_drawdown_5d": -1.5,
            "is_top20_5d": False,
        },
    ]
    cap = CaptureTrainRanker()
    bm_5d = evaluate_rankers_walkforward(
        rows_wf,
        rankers=[cap],
        horizon="5d",
        min_train_quarters=1,
        calendar=cal,
        purge_trading_days=5,
    )
    assert bm_5d[0].horizon == "5d"
    assert cap.target_used == "is_top20_5d"
    assert "20250110" in cap.seen_train_dates
    assert "20250328" not in cap.seen_train_dates

    assert is_index_above_ma([100.0] * 19 + [105.0], ma_days=20) is True
    assert is_index_above_ma([100.0] * 19 + [90.0], ma_days=20) is False
    assert is_index_above_ma([], ma_days=20) is True


def test_join_snapshots_and_outcomes_avoids_ret_20d_collision() -> None:
    snaps = []
    outcomes = []
    for idx, (sym, past_ret, fwd_ret, is_top) in enumerate(
        [
            ("000001.SZ", 30.0, -5.0, False),
            ("000002.SZ", 20.0, 1.0, False),
            ("000003.SZ", 10.0, 8.0, False),
            ("000004.SZ", 2.0, 22.0, True),
        ]
    ):
        snaps.append(
            SignalSnapshot(symbol=sym, signal_date="20250401", ret_20d=past_ret, rps_20=50.0 + idx).to_dict()
        )
        outcomes.append(
            SignalOutcome(
                symbol=sym,
                signal_date="20250401",
                t1_buyable=True,
                ret_5d=fwd_ret / 2.0,
                ret_20d=fwd_ret,
                max_drawdown_20d=-2.0,
                is_top20_20d=is_top,
            ).to_dict()
        )

    joined_df = join_snapshots_and_outcomes(pl.DataFrame(snaps), pl.DataFrame(outcomes))
    assert "fwd_ret_20d" in joined_df.columns
    assert "fwd_ret_5d" in joined_df.columns
    assert "ret_20d_right" not in joined_df.columns

    joined_rows = joined_df.to_dicts()
    stats = compute_factor_attribution(
        joined_rows,
        ["ret_20d"],
        target_flag="is_top20_20d",
        return_col="fwd_ret_20d",
    )
    assert len(stats) == 1
    assert stats[0].rank_ic < -0.5

    bm = evaluate_rankers_walkforward(
        joined_rows,
        rankers=[WhiteboxRanker()],
        top_k_per_day=1,
        horizon="20d",
        return_col="fwd_ret_20d",
    )
    by_name = {b.method_name: b for b in bm}
    assert by_name["baseline_all"].mean_return_pct == 6.5
    assert by_name["baseline_all"].win_rate_pct == 75.0
