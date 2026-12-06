from __future__ import annotations

from pathlib import Path
from typing import Any

from bigb_stock.core.config import AppConfig
from bigb_stock.core.contracts import DailyPick
from bigb_stock.core.notifier import ConsoleChannel, NotificationRouter
from bigb_stock.review.levels import compute_objective_anchors
from bigb_stock.review.pipeline import ReviewPipeline
from bigb_stock.review.profiles import classify_archetype
from bigb_stock.review.tradingview import build_tradingview_url, export_tv_watchlist
from bigb_stock.signal.bar_patterns import compute_causal_bar_patterns
from bigb_stock.signal.features import (
    assign_cross_sectional_rps,
    compute_sector_strength_for_date,
    compute_single_stock_features,
)


def _make_sample_bars(n: int = 70) -> list[dict[str, Any]]:
    bars: list[dict[str, Any]] = []
    base = 10.0
    for i in range(n):
        td = f"2026{(i // 28) + 7:02d}{(i % 28) + 1:02d}"
        c = base + (i % 7) * 0.1 - (0.2 if i in (15, 35) else 0.0)
        vol = 1000.0
        if i >= n - 2:
            c = 11.40 + (i - (n - 2)) * 0.30
            vol = 4200.0
        bars.append(
            {
                "trade_date": td,
                "open": round(c - 0.15, 2),
                "high": round(c + 0.12, 2),
                "low": round(c - 0.25, 2),
                "close": round(c, 2),
                "pre_close": round(c - 0.20, 2),
                "vol": vol,
                "amount_yuan": vol * 100.0 * c,
                "turnover_rate": 4.2,
                "circ_mv": 500_000.0,
            }
        )
    return bars


def test_bar_patterns_strict_causality() -> None:
    bars = _make_sample_bars(65)
    opens = [b["open"] for b in bars]
    highs = [b["high"] for b in bars]
    lows = [b["low"] for b in bars]
    closes = [b["close"] for b in bars]

    t_pat = compute_causal_bar_patterns(opens, highs, lows, closes)
    t_feat = compute_single_stock_features(bars, symbol="002727.SZ")
    assert t_feat is not None
    assert t_feat["entry_source"] in {"vol_price", "hybrid"}

    # Appending extreme future bars must not affect past t slice
    future_bars = bars + [
        {**bars[-1], "trade_date": "20261201", "high": 99.0, "low": 2.0, "close": 50.0, "vol": 99999.0}
    ]
    sliced = future_bars[: len(bars)]
    t_pat_again = compute_causal_bar_patterns(
        [b["open"] for b in sliced],
        [b["high"] for b in sliced],
        [b["low"] for b in sliced],
        [b["close"] for b in sliced],
    )
    assert t_pat == t_pat_again
    assert t_pat.breakout_20d is True

    # RPS percentile ranking
    rows = [{"ret_20d": 10.0, "ret_60d": 5.0}, {"ret_20d": 20.0, "ret_60d": 15.0}]
    assign_cross_sectional_rps(rows)
    assert rows[0]["rps_20"] == 0.0 and rows[1]["rps_20"] == 100.0


def test_review_pipeline_retry_and_fallback(tmp_path: Path) -> None:
    bars = _make_sample_bars(70)
    anchors = compute_objective_anchors(bars, "002727.SZ")
    assert anchors["close"] > 0 and anchors["ema20"] > 0
    assert classify_archetype(500_000.0, 3.2, 0.35, 0) == "range_oscillator"
    assert build_tradingview_url("002727.SZ").endswith("SZSE:002727")

    wl = export_tv_watchlist(["002727.SZ", "600519.SH"], tmp_path / "wl.txt")
    assert "SZSE:002727" in wl.read_text(encoding="utf-8")

    cfg = AppConfig(bigb_home=tmp_path, workspace_dir=tmp_path / "workspace")
    pick = DailyPick(
        symbol="002727.SZ",
        name="一心堂",
        signal_date="20261123",
        rank=1,
        score=85.0,
        ranker_name="whitebox",
    )

    class RetrySuccessLLM:
        def __init__(self) -> None:
            self.calls = 0

        def generate_plan_json(self, prompt, image_path, schema):
            self.calls += 1
            if self.calls == 1:
                return {
                    "archetype": "mid_small_elastic",
                    "open_min_pct": -2.0,
                    "open_max_pct": 4.0,
                    "buy_zone_low": 11.20,
                    "buy_zone_high": 11.45,
                    "breakout_price": 12.00,
                    "stop_loss_price": 11.50,  # invalid: stop > buy_zone_low
                    "target_price": 12.80,
                    "min_intraday_vol_ratio": 1.2,
                    "require_above_vwap": True,
                    "summary": "bad",
                    "risk_warnings": [],
                    "notes": "",
                }
            return {
                "archetype": "mid_small_elastic",
                "open_min_pct": -2.0,
                "open_max_pct": 4.0,
                "buy_zone_low": 11.20,
                "buy_zone_high": 11.45,
                "breakout_price": 12.00,
                "stop_loss_price": 10.80,
                "target_price": 12.80,
                "min_intraday_vol_ratio": 1.2,
                "require_above_vwap": True,
                "summary": "回踩11.2-11.45企稳承接",
                "risk_warnings": ["注意前高压力"],
                "notes": "retry ok",
            }

    con = ConsoleChannel()
    llm_ok = RetrySuccessLLM()
    pipe = ReviewPipeline(
        cfg,
        llm_client=llm_ok,
        notifier=NotificationRouter(fallback_console=con),
        archetypes={},
    )
    plan_ok = pipe.review_single_pick(pick, bars, plan_date="20261124", render_chart=False)
    assert llm_ok.calls == 2
    assert plan_ok.status == "active"
    assert plan_ok.is_fallback is False
    assert (tmp_path / "workspace" / "stock_profiles" / "002727.SZ.md").exists()

    class AlwaysFailLLM:
        def generate_plan_json(self, prompt, image_path, schema):
            raise RuntimeError("proxy timeout")

    pipe_fb = ReviewPipeline(
        cfg,
        llm_client=AlwaysFailLLM(),
        notifier=NotificationRouter(fallback_console=con),
        archetypes={},
    )
    plan_fb = pipe_fb.review_single_pick(pick, bars, plan_date="20261124", render_chart=False)
    assert plan_fb.status == "fallback"
    assert plan_fb.is_fallback is True
    assert "[规则兜底]" in plan_fb.summary

    saved = pipe_fb.save_and_notify("20261123", "20261124", [plan_fb])
    assert saved.exists()
    assert (tmp_path / "workspace" / "watchlists" / "tv_20261124.txt").exists()


def test_sector_strength_sw_and_fallback() -> None:
    bars_a = [
        {"trade_date": f"202611{10 + i:02d}", "adj_close": 10.0 + i * 0.2, "close": 10.0 + i * 0.2}
        for i in range(6)
    ] + [{"trade_date": "20261125", "adj_close": 1.0, "close": 1.0}]
    bars_b = [
        {"trade_date": f"202611{10 + i:02d}", "adj_close": 10.0 - i * 0.1, "close": 10.0 - i * 0.1}
        for i in range(6)
    ]

    stock_bars = {"002727.SZ": bars_a, "600519.SH": bars_b}
    sym_ind = {"002727.SZ": "医药", "600519.SH": "白酒"}

    # Fallback mode: equal-weighted industry returns when sw_index is absent
    res_fb = compute_sector_strength_for_date("20261115", stock_bars, sym_ind)
    assert res_fb["002727.SZ"][0] == "医药"
    assert res_fb["002727.SZ"][1] > 0.0 and res_fb["002727.SZ"][2] == 100.0
    assert res_fb["600519.SH"][1] < 0.0 and res_fb["600519.SH"][2] == 0.0

    # Shenwan index + dynamic members with (code, exchange) + in_date/out_date causality
    sw_idx = {
        "801150.SI": [{"trade_date": f"202611{10 + i:02d}", "close": 1000.0 + i * 20.0} for i in range(6)],
        "801120.SI": [{"trade_date": f"202611{10 + i:02d}", "close": 2000.0 - i * 10.0} for i in range(6)],
    }
    sw_members = [
        {"index_code": "801150.SI", "code": "002727", "exchange": "SZ", "in_date": "20240101", "out_date": ""},
        {"index_code": "801150.SI", "code": "600519", "exchange": "SH", "in_date": "20261120", "out_date": ""},
        {"index_code": "801120.SI", "code": "600519", "exchange": "SH", "in_date": "20240101", "out_date": "20261120"},
    ]
    res_sw = compute_sector_strength_for_date("20261115", stock_bars, sym_ind, sw_idx, sw_members)
    assert res_sw["002727.SZ"] == ("801150.SI", 10.0, 100.0)
    assert res_sw["600519.SH"] == ("801120.SI", -2.5, 0.0)


def test_review_pipeline_uses_plan_date_for_next_day_st_limit(tmp_path: Path) -> None:
    """7 月 3 日复盘次日（2026-07-06）ST 标的时，次日涨跌停标尺必须按 2026-07-06 生效的 10% 计算。"""
    bars = [
        {"trade_date": f"202606{d:02d}", "open": 10.0, "high": 10.2, "low": 9.8, "close": 10.0}
        for d in range(1, 25)
    ] + [{"trade_date": "20260703", "open": 10.0, "high": 10.2, "low": 9.8, "close": 10.0, "is_st": True}]
    cfg = AppConfig(bigb_home=tmp_path, workspace_dir=tmp_path / "workspace")
    pick = DailyPick(
        symbol="600519.SH",
        name="*ST测试",
        signal_date="20260703",
        rank=1,
        score=80.0,
        ranker_name="whitebox",
    )
    seen_prompts: list[str] = []

    class CaptureLLM:
        def generate_plan_json(self, prompt, image_path, schema):
            seen_prompts.append(prompt)
            raise RuntimeError("trigger fallback after capturing prompt")

    pipe = ReviewPipeline(cfg, llm_client=CaptureLLM())
    pipe.review_single_pick(pick, bars=bars, plan_date="20260706", render_chart=False)
    assert seen_prompts and '"next_limit_up": 11.0' in seen_prompts[0] and '"next_limit_down": 9.0' in seen_prompts[0]
