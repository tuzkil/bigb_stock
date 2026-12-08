from __future__ import annotations

import io
import math
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from bigb_stock.indicators.builtin import (
    DEFAULT_DUAL_BOLL_INSTANCES,
    IndicatorInstance,
    compute_indicators,
    list_builtin_templates,
)
from bigb_stock.indicators.chart_renderer import render_pro_chart_png
from bigb_stock.indicators.tdx_intraday import TdxIntradayProvider
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.review.pa_features import compute_pa_features

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def _make_trend_and_pa_bars() -> list[dict[str, Any]]:
    """Deterministic 50-bar OHLCV+AMP+TRF series exercising EMA20 gaps, H1/H2, barbwire, climax, and pivots."""
    bars: list[dict[str, Any]] = []
    # Phase 1 (0..19): steady bull trend with EMA20 gap bars (lo > ema20)
    price = 10.0
    for i in range(20):
        o = price
        c = price + 0.22 + (0.04 if i % 3 == 0 else 0.0)
        h = c + 0.08
        lo = o - 0.04
        pc = bars[-1]["close"] if bars else o
        bars.append(
            {
                "trade_date": f"202609{i + 1:02d}",
                "open": round(o, 4),
                "high": round(h, 4),
                "low": round(lo, 4),
                "close": round(c, 4),
                "pre_close": round(pc, 4),
                "vol": 15_000.0 + i * 200.0,
                "amount_yuan": (15_000.0 + i * 200.0) * 100.0 * c,
                "pct_chg": round((c / pc - 1.0) * 100.0, 4),
                "amplitude_pct": round((h - lo) / pc * 100.0, 4),
                "turnover_rate": 2.1,
                "turnover_rate_f": 4.2,
            }
        )
        price = c

    # Phase 2 (20..26): clean bull H1 -> pullback -> H2 sequence above EMA20 (creates confirmed swing high & low)
    seq_ohlc = [
        (14.80, 15.10, 14.50, 14.60),  # 20: pullback bar (lower low) -> starts pullback
        (14.60, 14.95, 14.40, 14.70),  # 21: lower low
        (14.70, 15.05, 14.65, 14.98),  # 22: high > prev high -> H1! (below origin high 15.10 -> stays in pullback)
        (14.95, 14.98, 14.55, 14.65),  # 23: second leg pullback
        (14.65, 15.20, 14.60, 15.15),  # 24: high > prev high -> H2! (clears origin high)
        (15.15, 15.55, 15.10, 15.50),  # 25: peak swing high
        (15.45, 15.48, 15.15, 15.20),  # 26: retreat
    ]
    for idx, (o, h, lo, c) in enumerate(seq_ohlc):
        pc = bars[-1]["close"]
        bars.append(
            {
                "trade_date": f"202610{idx + 1:02d}",
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "pre_close": pc,
                "vol": 18_000.0,
                "amount_yuan": 18_000.0 * 100.0 * c,
                "pct_chg": round((c / pc - 1.0) * 100.0, 4),
                "amplitude_pct": round((h - lo) / pc * 100.0, 4),
                "turnover_rate": 2.5,
                "turnover_rate_f": 5.0,
            }
        )

    # Phase 3 (27..32): tight overlapping barbwire cluster including clear doji bars
    bw_ohlc = [
        (15.20, 15.40, 15.05, 15.22),  # 27: doji (body=0.02, rng=0.35 -> body_ratio=0.057 <= 0.25)
        (15.21, 15.38, 15.08, 15.19),  # 28: doji overlapping >=85%
        (15.18, 15.39, 15.06, 15.21),  # 29: doji overlapping >=85% -> is_barbwire=True!
        (15.20, 15.37, 15.07, 15.23),  # 30: barbwire continues
        (15.22, 15.36, 15.08, 15.20),  # 31: barbwire continues
        (15.20, 15.38, 15.10, 15.25),  # 32: barbwire continues
    ]
    for idx, (o, h, lo, c) in enumerate(bw_ohlc):
        pc = bars[-1]["close"]
        bars.append(
            {
                "trade_date": f"202610{10 + idx:02d}",
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "pre_close": pc,
                "vol": 12_000.0,
                "amount_yuan": 12_000.0 * 100.0 * c,
                "pct_chg": round((c / pc - 1.0) * 100.0, 4),
                "amplitude_pct": round((h - lo) / pc * 100.0, 4),
                "turnover_rate": 1.6,
                "turnover_rate_f": 3.2,
            }
        )

    # Phase 4 (33): giant bull climax bar (rng=1.50 >> 2*atr~0.35, body_ratio=1.35/1.50=0.90 >= 0.60)
    pc = bars[-1]["close"]
    bars.append(
        {
            "trade_date": "20261020",
            "open": 15.30,
            "high": 16.75,
            "low": 15.25,
            "close": 16.65,
            "pre_close": pc,
            "vol": 45_000.0,
            "amount_yuan": 45_000.0 * 100.0 * 16.65,
            "pct_chg": round((16.65 / pc - 1.0) * 100.0, 4),
            "amplitude_pct": round((16.75 - 15.25) / pc * 100.0, 4),
            "turnover_rate": 6.0,
            "turnover_rate_f": 12.0,
        }
    )

    # Phase 5 (34..44): post-climax consolidation confirming pivot high at bar 33 and swing low
    tail_ohlc = [
        (16.60, 16.62, 16.10, 16.20),
        (16.20, 16.30, 15.80, 15.90),
        (15.90, 16.00, 15.55, 15.65),
        (15.65, 15.80, 15.40, 15.50),  # swing low candidate
        (15.55, 15.95, 15.50, 15.90),
        (15.90, 16.20, 15.80, 16.10),
        (16.10, 16.35, 16.00, 16.30),
        (16.30, 16.50, 16.15, 16.45),
        (16.45, 16.60, 16.25, 16.50),
        (16.50, 16.70, 16.35, 16.60),
        (16.60, 16.80, 16.45, 16.72),
    ]
    for idx, (o, h, lo, c) in enumerate(tail_ohlc):
        pc = bars[-1]["close"]
        bars.append(
            {
                "trade_date": f"202611{idx + 1:02d}",
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "pre_close": pc,
                "vol": 20_000.0,
                "amount_yuan": 20_000.0 * 100.0 * c,
                "pct_chg": round((c / pc - 1.0) * 100.0, 4),
                "amplitude_pct": round((h - lo) / pc * 100.0, 4),
                "turnover_rate": 2.8,
                "turnover_rate_f": 5.6,
            }
        )
    return bars


def test_builtin_multi_instance_dual_boll_ma_ema_and_volatility_suite() -> None:
    bars = _make_trend_and_pa_bars()
    templates = {t["template_id"] for t in list_builtin_templates()}
    assert {"BOLL", "MA", "EMA", "ATR", "ATR_PCT", "HV", "BBW", "AMP", "TR", "TRF"} <= templates

    # Default preset produces dual Bollinger + MA5 + EMA20 + ATR_PCT14
    default_res = compute_indicators(bars)
    assert default_res["count"] == len(bars)
    assert [o["instance_id"] for o in default_res["overlays"]] == ["boll_20_1", "boll_20_2", "ma_5", "ema_20"]
    assert [p["instance_id"] for p in default_res["panes"]] == ["atr_pct_14"]
    assert len(DEFAULT_DUAL_BOLL_INSTANCES) == 5

    # Full multi-instance stack: 2 BOLLs + 3 MAs + 2 EMAs + ATR + ATR_PCT + 2 HVs + BBW + AMP + TR + TRF
    instances = [
        IndicatorInstance("boll_1x", "BOLL", {"length": 20, "mult": 1.0}, {"color": "#2962ff"}),
        IndicatorInstance("boll_2x", "BOLL", {"length": 20, "mult": 2.0}, {"color": "#ff9800"}),
        IndicatorInstance("ma_5", "MA", {"length": 5}),
        IndicatorInstance("ma_10", "MA", {"length": 10}),
        IndicatorInstance("ma_20", "MA", {"length": 20}),
        IndicatorInstance("ema_12", "EMA", {"length": 12}),
        IndicatorInstance("ema_20", "EMA", {"length": 20}),
        IndicatorInstance("atr_14", "ATR", {"length": 14}),
        IndicatorInstance("atr_pct_14", "ATR_PCT", {"length": 14}),
        IndicatorInstance("hv_10", "HV", {"length": 10, "annualization": 252}),
        IndicatorInstance("hv_20", "HV", {"length": 20, "annualization": 252}),
        IndicatorInstance("bbw_20_2", "BBW", {"length": 20, "mult": 2.0}),
        IndicatorInstance("amp", "AMP"),
        IndicatorInstance("tr", "TR"),
        IndicatorInstance("trf", "TRF"),
    ]
    res = compute_indicators(bars, instances)
    ov_map = {o["instance_id"]: o for o in res["overlays"]}
    pn_map = {p["instance_id"]: p for p in res["panes"]}

    assert len(ov_map) == 7 and len(pn_map) == 8

    # Mathematical invariants on the final bar
    b1 = ov_map["boll_1x"]["latest"]
    b2 = ov_map["boll_2x"]["latest"]
    ma20 = ov_map["ma_20"]["latest"]["ma"]
    assert b1["mid"] == pytest.approx(b2["mid"], abs=1e-4)
    assert b1["mid"] == pytest.approx(ma20, abs=1e-4)
    assert b2["upper"] > b1["upper"] > b1["mid"] > b1["lower"] > b2["lower"]
    assert (b2["upper"] - b2["mid"]) == pytest.approx(2.0 * (b1["upper"] - b1["mid"]), abs=2e-3)

    # BBW == (upper - lower) / mid * 100
    exp_bbw = (b2["upper"] - b2["lower"]) / b2["mid"] * 100.0
    assert pn_map["bbw_20_2"]["latest"]["bbw"] == pytest.approx(exp_bbw, abs=1e-2)

    # ATR_PCT == ATR / close * 100
    atr_last = pn_map["atr_14"]["latest"]["atr"]
    atr_pct_last = pn_map["atr_pct_14"]["latest"]["atr_pct"]
    assert atr_last > 0
    assert atr_pct_last == pytest.approx(atr_last / bars[-1]["close"] * 100.0, abs=1e-2)

    # HV exact verification on last 20 log returns
    closes = [b["close"] for b in bars]
    lrets = [math.log(closes[i] / closes[i - 1]) for i in range(len(closes) - 20, len(closes))]
    mean_lr = sum(lrets) / 20.0
    std_lr = math.sqrt(sum((x - mean_lr) ** 2 for x in lrets) / 19.0)
    exp_hv20 = std_lr * math.sqrt(252.0) * 100.0
    assert pn_map["hv_20"]["latest"]["hv"] == pytest.approx(exp_hv20, abs=1e-3)
    assert pn_map["hv_10"]["latest"]["hv"] > 0

    # AMP / TR / TRF passthrough
    assert pn_map["amp"]["latest"]["amp"] == pytest.approx(bars[-1]["amplitude_pct"], abs=1e-4)
    assert pn_map["tr"]["latest"]["tr"] == pytest.approx(2.8, abs=1e-4)
    assert pn_map["trf"]["latest"]["trf"] == pytest.approx(5.6, abs=1e-4)

    # Duplicate instance_id & unsupported template guards
    with pytest.raises(ValueError, match="duplicate"):
        compute_indicators(bars, [IndicatorInstance("dup", "MA", {"length": 5}), IndicatorInstance("dup", "MA", {"length": 10})])
    with pytest.raises(ValueError, match="unsupported"):
        IndicatorInstance("bad", "NONEXISTENT")


def test_tdx_intraday_provider_cache_ttl_and_baostock_fallback() -> None:
    now_mono = {"t": 1000.0}
    now_wall = {"dt": datetime(2026, 12, 4, 10, 30, 0, tzinfo=TZ_SHANGHAI)}  # Friday intraday
    tdx_calls = {"n": 0, "fail": False}
    bs_calls = {"n": 0}

    def fake_tdx(code: str, exchange: str, category: int, count: int) -> list[dict[str, Any]]:
        tdx_calls["n"] += 1
        if tdx_calls["fail"]:
            raise RuntimeError("TDX timeout")
        return [
            {
                "datetime": "2026-12-04 10:29",
                "open": 10.0,
                "high": 10.1,
                "low": 9.95,
                "close": 10.05,
                "vol": 120.0,
                "source": "tdx",
            }
        ]

    def fake_bs(code: str, exchange: str, freq: str, start_date: str, end_date: str) -> list[dict[str, Any]]:
        bs_calls["n"] += 1
        return [
            {
                "datetime": "2026-12-04 10:30",
                "open": 10.05,
                "high": 10.15,
                "low": 10.0,
                "close": 10.12,
                "vol": 300.0,
                "source": "baostock",
            }
        ]

    prov = TdxIntradayProvider(
        intraday_ttl_sec=10.0,
        post_market_ttl_sec=28800.0,
        tdx_fetcher=fake_tdx,
        baostock_fetcher=fake_bs,
        clock=lambda: now_mono["t"],
        now_fn=lambda: now_wall["dt"],
    )

    # 1. Intraday TTL (10s): call 1 miss, call 2 at +5s hit, call 3 at +12s miss
    r1 = prov("000001", "SZ", 240)
    assert len(r1) == 1 and r1[0]["source"] == "tdx" and tdx_calls["n"] == 1
    now_mono["t"] += 5.0
    r2 = prov("000001", "SZ", 240)
    assert len(r2) == 1 and tdx_calls["n"] == 1 and prov.cache_stats()["hits"] == 1
    now_mono["t"] += 7.0  # total +12s > 10s intraday TTL
    prov("000001", "SZ", 240)
    assert tdx_calls["n"] == 2

    # 2. Post-market TTL (28800s): remains cached after 1 hour
    now_wall["dt"] = datetime(2026, 12, 4, 19, 0, 0, tzinfo=TZ_SHANGHAI)
    now_mono["t"] += 3600.0
    prov("000001", "SZ", 240)
    assert tdx_calls["n"] == 2 and prov.cache_stats()["hits"] == 2

    # 3. TDX failure falls back cleanly to BaoStock
    prov.clear_cache()
    tdx_calls["fail"] = True
    r_fb = prov.fetch_bars("000001", "SZ", freq="5m", count=100)
    assert len(r_fb) == 1 and r_fb[0]["source"] == "baostock" and bs_calls["n"] == 1

    # 4. Deeper historical 5m request with start_date triggers BaoStock when TDX returns fewer bars
    prov.clear_cache()
    tdx_calls["fail"] = False
    r_deep = prov.fetch_bars("000001", "SZ", freq="5m", count=500, start_date="20261001", end_date="20261204")
    assert len(r_deep) == 1 and r_deep[0]["source"] == "baostock" and bs_calls["n"] == 2


def test_pa_features_strictly_causal_barbwire_climax_ema_gap_h1_h2_and_magnets() -> None:
    bars = _make_trend_and_pa_bars()
    rep = compute_pa_features(bars)
    assert rep.bar_count == len(bars)
    assert len(rep.per_bar) == len(bars)

    # 1. EMA20 gap bars detected during bull trend phase
    assert any(r["ema20_gap_side"] == "above" and r["ema20_gap_streak"] >= 3 for r in rep.per_bar[:20])

    # 2. Causal H1 and H2 pullback states detected
    pb_states = [r["pullback_state"] for r in rep.per_bar[20:26]]
    assert "H1" in pb_states and "H2" in pb_states
    assert pb_states.index("H1") < pb_states.index("H2")

    # 3. Barbwire cluster detected on overlapping doji phase (bars 27..32)
    assert any(r["is_barbwire"] and r["barbwire_streak"] >= 2 for r in rep.per_bar[27:33])

    # 4. Climax bar detected on giant bull bar (bar 33)
    assert rep.per_bar[33]["is_climax_bar"] is True
    assert rep.per_bar[33]["climax_direction"] == "bull"
    assert rep.per_bar[33]["body_ratio"] >= 0.85

    # 5. Confirmed causal pivots & measured-move magnets present
    assert len(rep.swing_highs) >= 1 and len(rep.swing_lows) >= 1
    assert all(p["confirmed_at"] == p["index"] + 2 for p in rep.swing_highs + rep.swing_lows)
    magnet_kinds = {m["kind"] for m in rep.measured_move_magnets}
    assert {"ema", "resistance", "support", "measured_move_up", "measured_move_down"} <= magnet_kinds

    # 6. STRICT ZERO-LOOKAHEAD PROOF: dramatically mutate bars[35:] -> per_bar[:35] must remain byte-for-byte identical!
    cutoff = 35
    mutated = [dict(b) for b in bars]
    for j in range(cutoff, len(mutated)):
        mutated[j]["open"] = 999.0
        mutated[j]["high"] = 1200.0
        mutated[j]["low"] = 1.0
        mutated[j]["close"] = 1100.0

    rep_prefix = compute_pa_features(bars[:cutoff])
    rep_mutated = compute_pa_features(mutated)
    assert rep_mutated.per_bar[:cutoff] == rep_prefix.per_bar
    assert [p for p in rep_mutated.swing_highs if p["confirmed_at"] < cutoff] == rep_prefix.swing_highs
    assert [p for p in rep_mutated.swing_lows if p["confirmed_at"] < cutoff] == rep_prefix.swing_lows


def test_render_pro_chart_png_dark_theme_dual_boll_watch_and_pa_overlays(tmp_path: Path) -> None:
    import matplotlib.image as mpimg

    bars = _make_trend_and_pa_bars()
    ind_res = compute_indicators(
        bars,
        [
            *DEFAULT_DUAL_BOLL_INSTANCES,
            IndicatorInstance("hv_20", "HV", {"length": 20}, {"color": "#ab47bc"}),
        ],
    )
    pa_dict = compute_pa_features(bars).to_dict()
    watch = {
        "buy_zone_low": 15.60,
        "buy_zone_high": 16.00,
        "breakout_price": 16.80,
        "stop_loss_price": 15.10,
    }
    out_file = tmp_path / "charts" / "000001_SZ_1D.png"

    png_no_pa = render_pro_chart_png(
        bars,
        code="000001",
        exchange="SZ",
        name="平安银行",
        timeframe="1D",
        indicator_result=ind_res,
        watch_item=watch,
        pa_features=None,
    )
    png_with_pa = render_pro_chart_png(
        bars,
        code="000001",
        exchange="SZ",
        name="平安银行",
        timeframe="1D",
        indicator_result=ind_res,
        watch_item=watch,
        pa_features=pa_dict,
        output_path=out_file,
    )

    assert png_with_pa.startswith(PNG_MAGIC)
    assert len(png_with_pa) > 20_000
    assert out_file.exists() and out_file.read_bytes() == png_with_pa
    assert list(out_file.parent.glob("*.tmp")) == []

    # Verify TradingView dark background #131722 (RGB ~ 19, 23, 34 -> ~0.075, 0.090, 0.133)
    img_no_pa = mpimg.imread(io.BytesIO(png_no_pa))
    img = mpimg.imread(io.BytesIO(png_with_pa))
    r0, g0, b0 = float(img[0, 0, 0]), float(img[0, 0, 1]), float(img[0, 0, 2])
    assert r0 == pytest.approx(19 / 255.0, abs=0.02)
    assert g0 == pytest.approx(23 / 255.0, abs=0.02)
    assert b0 == pytest.approx(34 / 255.0, abs=0.02)

    # Verify passing PAFeaturesReport.to_dict() actually renders distinct PA overlay pixels!
    assert float((abs(img - img_no_pa)).sum()) > 10.0


def test_macd_and_multi_period_ma_ema_and_png_render() -> None:
    bars = _make_trend_and_pa_bars()
    assert "MACD" in {t["template_id"] for t in list_builtin_templates()}

    instances = [
        IndicatorInstance("ma_multi", "MA", {"lengths": [5, 10, 20, 60]}),
        IndicatorInstance("ema_multi", "EMA", {"lengths": "12,26,55"}),
        IndicatorInstance("macd_std", "MACD", {"fast": 12, "slow": 26, "signal": 9}),
        IndicatorInstance("macd_fast", "MACD", {"fast": 6, "slow": 13, "signal": 5}),
    ]
    res = compute_indicators(bars, instances)
    ov = {o["instance_id"]: o for o in res["overlays"]}
    pn = {p["instance_id"]: p for p in res["panes"]}

    assert ov["ma_multi"]["label"] == "MA(5,10,20,60)"
    assert list(ov["ma_multi"]["series"].keys()) == ["ma_5", "ma_10", "ma_20", "ma_60"]
    assert ov["ema_multi"]["label"] == "EMA(12,26,55)"
    assert list(ov["ema_multi"]["series"].keys()) == ["ema_12", "ema_26", "ema_55"]

    assert pn["macd_std"]["label"] == "MACD(12,26,9)"
    assert pn["macd_fast"]["label"] == "MACD(6,13,5)"
    m_lat = pn["macd_std"]["latest"]
    assert m_lat["dif"] is not None and m_lat["dea"] is not None and m_lat["hist"] is not None
    assert m_lat["hist"] == pytest.approx(2.0 * (m_lat["dif"] - m_lat["dea"]), abs=1e-3)

    png = render_pro_chart_png(
        bars,
        code="000001",
        exchange="SZ",
        name="平安银行",
        timeframe="1D",
        indicator_result=res,
    )
    assert png.startswith(PNG_MAGIC) and len(png) > 20_000


def test_indicator_custom_style_colors_linestyle_linewidth_and_visibility_png() -> None:
    bars = _make_trend_and_pa_bars()
    styled = [
        IndicatorInstance(
            "boll_styled",
            "BOLL",
            {"length": 20, "mult": 2.0},
            {
                "color": "#2962ff",
                "lineStyle": "dashed",
                "lineWidth": 2,
                "colors": {"upper": "#ef5350", "mid": "#ffd54f", "lower": "#26a69a"},
            },
            visible=True,
        ),
        IndicatorInstance(
            "ma_styled",
            "MA",
            {"lengths": [5, 20]},
            {"lineStyle": "dotted", "lineWidth": 3, "colors": {"ma_5": "#ffeb3b", "ma_20": "#e040fb"}},
            visible=True,
        ),
        IndicatorInstance(
            "macd_styled",
            "MACD",
            {"fast": 12, "slow": 26, "signal": 9},
            {"lineStyle": "solid", "lineWidth": 2, "colors": {"dif": "#ff9800", "dea": "#00bcd4"}},
            visible=True,
        ),
        IndicatorInstance(
            "hidden_ema",
            "EMA",
            {"length": 10},
            {"color": "#ffffff"},
            visible=False,
        ),
    ]
    res_visible = compute_indicators(bars, styled)
    png_visible = render_pro_chart_png(
        bars,
        code="000001",
        exchange="SZ",
        name="平安银行",
        timeframe="1D",
        indicator_result=res_visible,
    )
    assert png_visible.startswith(PNG_MAGIC) and len(png_visible) > 20_000

    # Hiding all overlays/panes must yield a strictly different PNG without errors
    res_hidden = compute_indicators(
        bars,
        [IndicatorInstance(x.instance_id, x.template_id, x.params, x.style, visible=False) for x in styled],
    )
    png_hidden = render_pro_chart_png(
        bars,
        code="000001",
        exchange="SZ",
        name="平安银行",
        timeframe="1D",
        indicator_result=res_hidden,
    )
    assert png_hidden.startswith(PNG_MAGIC)
    assert png_hidden != png_visible


def test_intraday_eastmoney_fallback_watchlist_1m_store_native_freq_and_daily_lru_cache(tmp_path: Path) -> None:
    """验证东财 HTTPS 分钟兜底、自选股 1m 增量原子仓（零 ts_code）、冷股原生频率直拉及单股日线 LRU 缓存。"""
    import json

    import polars as pl

    from bigb_stock.api.bars_service import clear_daily_bars_cache, load_resampled_bars
    from bigb_stock.core.config import AppConfig
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.indicators.tdx_intraday import _normalize_em_kline
    from bigb_stock.ingest.intraday_store import (
        intraday_1m_path,
        load_stored_1m_bars,
        sync_watchlist_intraday_1m,
        upsert_symbol_1m_bars,
    )
    from bigb_stock.ingest.storage import write_parquet_atomic

    # 1. Eastmoney kline parser & TDX->Eastmoney 1m fallback
    parsed_em = _normalize_em_kline("2026-12-04 09:35,10.00,10.12,10.15,9.98,1250,1260000.0,1.70,1.20,0.12,0.55")
    assert parsed_em is not None
    assert parsed_em["datetime"] == "2026-12-04 09:35" and parsed_em["vol"] == 1250.0 and parsed_em["source"] == "eastmoney"

    em_calls: list[tuple[str, int]] = []

    def fail_tdx(code: str, exch: str, cat: int, cnt: int) -> list[dict[str, Any]]:
        raise RuntimeError("TDX 7709 blocked")

    def fake_em(code: str, exch: str, freq: str, cnt: int) -> list[dict[str, Any]]:
        em_calls.append((freq, cnt))
        if freq == "60m":
            return [
                {"datetime": "2026-12-04 10:30", "open": 10.0, "high": 10.2, "low": 9.95, "close": 10.15, "vol": 4000.0, "amount": 4040000.0, "source": "eastmoney"},
                {"datetime": "2026-12-04 11:30", "open": 10.15, "high": 10.3, "low": 10.1, "close": 10.25, "vol": 3500.0, "amount": 3570000.0, "source": "eastmoney"},
            ]
        return [
            {"datetime": f"2026-12-04 09:{31 + i:02d}", "open": 10.0 + i * 0.01, "high": 10.05 + i * 0.01, "low": 9.99, "close": 10.02 + i * 0.01, "vol": 200.0, "amount": 200000.0, "source": "eastmoney"}
            for i in range(10)
        ]

    prov = TdxIntradayProvider(
        tdx_fetcher=fail_tdx,
        eastmoney_fetcher=fake_em,
        enable_baostock_fallback=False,
    )
    em_1m = prov.fetch_bars("002439", "SZ", freq="1m", count=100)
    assert len(em_1m) == 10 and em_1m[0]["source"] == "eastmoney"

    # 2. Seed minimal daily lake (daily_kline + adj_factor + daily_basic) for 002439.SZ and 000001.SZ
    raw_dir = tmp_path / "data" / "raw"
    ws_dir = tmp_path / "workspace"
    ws_dir.mkdir(parents=True)
    for d_idx, td in enumerate(("20261201", "20261202", "20261203", "20261204")):
        write_parquet_atomic(
            raw_dir / "daily_kline" / f"date={td}" / "data.parquet",
            [
                {
                    "code": "002439",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": 10.0 + d_idx * 0.1,
                    "high": 10.3 + d_idx * 0.1,
                    "low": 9.9 + d_idx * 0.1,
                    "close": 10.2 + d_idx * 0.1,
                    "pre_close": 10.0 + max(0, d_idx - 1) * 0.1,
                    "vol": 10000.0,
                    "amount_yuan": 10200000.0,
                }
            ],
        )
        write_parquet_atomic(
            raw_dir / "adj_factor" / f"date={td}" / "data.parquet",
            [{"code": "002439", "exchange": "SZ", "trade_date": td, "adj_factor": 2.0}],
        )
        write_parquet_atomic(
            raw_dir / "daily_basic" / f"date={td}" / "data.parquet",
            [
                {
                    "code": "002439",
                    "exchange": "SZ",
                    "trade_date": td,
                    "turnover_rate": 2.0,
                    "turnover_rate_f": 4.0,
                    "float_share": 5000.0,
                    "free_share": 2500.0,
                }
            ],
        )

    # 3. Cold stock 60m fetches native freq="60m" directly (NOT 4800 1m bars!)
    clear_daily_bars_cache()
    reader = PointInTimeReader(raw_dir)
    em_calls.clear()
    res_60m = load_resampled_bars(reader, code="002439", exchange="SZ", tf="60m", adj="qfq", limit=120, intraday_provider=prov)
    assert res_60m["count"] == 2 and res_60m["data_source"] == "live"
    assert em_calls == [("60m", 160)]

    # 4. Watchlist 1m sync persists to data/raw/intraday_1m/symbol=002439.SZ/data.parquet with ZERO ts_code
    (ws_dir / "manual_watch.json").write_text(
        json.dumps({"items": [{"code": "002439", "exchange": "SZ", "enabled": True}]}),
        encoding="utf-8",
    )
    cfg = AppConfig(bigb_home=tmp_path, raw_dir=raw_dir, workspace_dir=ws_dir)
    sync_res = sync_watchlist_intraday_1m(cfg, provider=prov, count=240, pause_sec=0.0, include_pg=False)
    assert sync_res["ok"] is True and sync_res["synced"] == 1 and sync_res["total_added_bars"] == 10
    p_1m = intraday_1m_path(raw_dir, "002439", "SZ")
    assert p_1m.exists()
    df_1m = pl.read_parquet(p_1m)
    assert "ts_code" not in df_1m.columns
    assert set(df_1m.columns) >= {"code", "exchange", "trade_date", "datetime", "open", "high", "low", "close", "vol", "amount"}

    # Re-upsert overlapping bars -> idempotent dedup, no duplicate rows
    dup_res = upsert_symbol_1m_bars(raw_dir, "002439", "SZ", em_1m)
    assert dup_res["added"] == 0 and dup_res["total_rows"] == 10
    assert len(load_stored_1m_bars(raw_dir, "002439", "SZ", up_to_date="20261203")) == 0

    # 5. Stored 1m serves 5m even when live provider completely fails (graceful offline degradation)
    def broken_provider(code: str, exch: str, cnt: int) -> list[dict[str, Any]]:
        raise RuntimeError("offline")

    res_local_5m = load_resampled_bars(
        reader,
        code="002439",
        exchange="SZ",
        tf="5m",
        adj="qfq",
        limit=60,
        intraday_provider=broken_provider,
    )
    assert res_local_5m["count"] == 2 and res_local_5m["data_source"] == "local_1m"

    # 6. Daily LRU cache hits across 1W -> 1M -> 1D switching without re-scanning Parquet
    clear_daily_bars_cache()
    orig_load = reader.load_bars_up_to
    load_calls = {"n": 0}

    def counted_load(*args: Any, **kwargs: Any):
        load_calls["n"] += 1
        return orig_load(*args, **kwargs)

    reader.load_bars_up_to = counted_load  # type: ignore[method-assign]
    r_m = load_resampled_bars(reader, code="002439", exchange="SZ", tf="1M", adj="qfq", limit=60)
    r_w = load_resampled_bars(reader, code="002439", exchange="SZ", tf="1W", adj="qfq", limit=60)
    r_d = load_resampled_bars(reader, code="002439", exchange="SZ", tf="1D", adj="raw", limit=60)
    assert r_m["count"] == 1 and r_w["count"] == 1 and r_d["count"] == 4
    assert load_calls["n"] == 1


def test_http_intraday_parsers_l2_flow_alert_and_l2_bar_1m_bridge(tmp_path: Path) -> None:
    from bigb_stock.api.bars_service import clear_daily_bars_cache, load_resampled_bars
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.indicators.tdx_intraday import (
        _normalize_em_kline,
        _normalize_kaipanla_trend,
        _normalize_sina_kline,
        _normalize_tencent_mkline,
    )
    from bigb_stock.ingest.storage import write_parquet_atomic

    # 1. Verify live-verified HTTP intraday normalizers (Tencent O-C-H-L, Sina shares->hands, Kaipanla 1m, EM close=0 guard)
    tc = _normalize_tencent_mkline(["202612071045", "12.09", "12.11", "12.12", "12.08", "4781.00", {}, "0.25"])
    assert tc is not None and tc["datetime"] == "2026-12-07 10:45"
    assert tc["open"] == 12.09 and tc["close"] == 12.11 and tc["high"] == 12.12 and tc["low"] == 12.08 and tc["vol"] == 4781.0
    assert _normalize_tencent_mkline(["202612070931", "12.15", "0.0", "12.15", "12.15", "100"]) is None

    sn = _normalize_sina_kline({"day": "2026-12-07 10:40:00", "open": "12.08", "high": "12.11", "low": "12.07", "close": "12.09", "volume": "179900"})
    assert sn is not None and sn["datetime"] == "2026-12-07 10:40" and sn["vol"] == 1799.0

    kp = _normalize_kaipanla_trend("20261207", [["09:30", 12.15, 12.15, 8365, 0], ["09:31", 12.10, 12.14, 24251, 2]])
    assert len(kp) == 2 and kp[1]["datetime"] == "2026-12-07 09:31" and kp[1]["open"] == 12.15 and kp[1]["close"] == 12.10

    assert _normalize_em_kline("2026-12-07 09:31,12.15,0.0,12.15,12.15,8365,10163475.0,0") is None

    # 2. HTTP-primary cascade: Tencent -> Sina -> Kaipanla
    prov = TdxIntradayProvider(
        tencent_fetcher=lambda c, e, f, n: [tc] if f == "5m" else [],
        sina_fetcher=lambda c, e, f, n: [sn] if f == "15m" else [],
        kaipanla_fetcher=lambda c, e, f, n: kp if f == "1m" else [],
        enable_baostock_fallback=False,
    )
    assert prov.fetch_bars("000001", "SZ", freq="5m", count=10)[0]["source"] == "tencent"
    assert prov.fetch_bars("000001", "SZ", freq="15m", count=10)[0]["source"] == "sina"
    assert prov.fetch_bars("000001", "SZ", freq="1m", count=10)[0]["source"] == "kaipanla"

    # 3. L2_FLOW indicator: daily_net + 5d/20d cumulative + high-vol distribution marker + PNG render
    assert "L2_FLOW" in {t["template_id"] for t in list_builtin_templates()}
    bars: list[dict[str, Any]] = []
    for i in range(25):
        td = f"202510{i + 1:02d}"
        # Rally +35% over 20 bars, normal amount=1e8; bar 24 surges 3x volume with heavy net outflow (-12%)
        px = 10.0 * (1.0 + i * 0.018)
        amt = 3.0e8 if i == 24 else 1.0e8
        net_ratio = -0.12 if i == 24 else (-0.05 if i >= 20 else 0.04)
        bars.append(
            {
                "trade_date": td,
                "time": f"2025-10-{i + 1:02d}",
                "open": round(px * 0.99, 2),
                "high": round(px * 1.02, 2),
                "low": round(px * 0.98, 2),
                "close": round(px, 2),
                "vol": 100000.0,
                "amount_yuan": amt,
                "l2_total_amount_yuan": amt,
                "l2_total_large_net_yuan": amt * net_ratio,
                "l2_total_large_net_ratio": net_ratio,
            }
        )
    res_l2 = compute_indicators(
        bars,
        [IndicatorInstance("l2_1", "L2_FLOW", {"short": 5, "long": 20})],
    )
    assert len(res_l2["panes"]) == 1
    pane = res_l2["panes"][0]
    assert pane["label"] == "L2_FLOW(5,20)"
    assert pane["series"]["daily_net"][-1] == -12.0
    assert pane["series"]["cum_short"][-1] is not None and pane["series"]["cum_short"][-1] < -6.0
    assert pane["series"]["cum_long"][-1] is not None
    assert len(res_l2["markers"]) == 1
    assert res_l2["markers"][0]["index"] == 24 and "派发" in res_l2["markers"][0]["text"]

    # Hidden L2_FLOW emits no markers
    res_hidden = compute_indicators(
        bars,
        [IndicatorInstance("l2_1", "L2_FLOW", {"short": 5, "long": 20}, visible=False)],
    )
    assert res_hidden["markers"] == []

    # PNG rendering with L2_FLOW subpane + distribution marker succeeds
    png = render_pro_chart_png(bars, code="000006", exchange="SZ", name="深振业A", indicator_result=res_l2)
    assert png.startswith(b"\x89PNG\r\n\x1a\n") and len(png) > 5000

    # 3b. L2_FLOW quiet base accumulation markers: T3 (吸筹 cyan) & T4 (强吸 gold) + cooldown guard
    def _make_base_bars(act_high: float) -> list[dict[str, Any]]:
        out_b: list[dict[str, Any]] = []
        for i in range(48):
            px = 12.0 - i * 0.2 if i < 10 else 10.0 + (i % 3) * 0.04
            out_b.append(
                {
                    "trade_date": f"202504{i + 1:02d}",
                    "time": f"2025-04-{i + 1:02d}",
                    "open": round(px - 0.05, 4),
                    "high": round(px + 0.08, 4),
                    "low": round(px - 0.08, 4),
                    "close": round(px, 4),
                    "vol": 60000.0,
                    "amount_yuan": 6e7,
                    "l2_total_amount_yuan": 6e7,
                    "l2_total_large_net_yuan": 1.2e6,
                    "l2_total_large_net_ratio": 0.02,
                    "l2_active_buy_ratio": act_high if i >= 20 else 0.48,
                }
            )
        return out_b

    t3_res = compute_indicators(_make_base_bars(0.525), [IndicatorInstance("l2_t3", "L2_FLOW", {"short": 5, "long": 20})])
    t3_buys = [m for m in t3_res["markers"] if m["direction"] == "BUY"]
    assert len(t3_buys) == 2 and (t3_buys[1]["index"] - t3_buys[0]["index"]) >= 12
    assert t3_buys[0]["position"] == "belowBar" and t3_buys[0]["color"] == "#22d3ee" and "吸筹" in t3_buys[0]["text"]

    t4_res = compute_indicators(_make_base_bars(0.56), [IndicatorInstance("l2_t4", "L2_FLOW", {"short": 5, "long": 20})])
    t4_buys = [m for m in t4_res["markers"] if m["direction"] == "BUY"]
    assert len(t4_buys) == 2 and (t4_buys[1]["index"] - t4_buys[0]["index"]) >= 12
    assert t4_buys[0]["position"] == "belowBar" and t4_buys[0]["color"] == "#fbbf24" and "强吸" in t4_buys[0]["text"]

    # 4. bars_service bridges l2_daily_micro (incl. l2_active_buy_ratio) into 1D bars AND l2_bar_1m for replay
    raw_dir = tmp_path / "data" / "raw"
    td = "20251014"
    write_parquet_atomic(
        raw_dir / "daily_kline" / f"date={td}" / "data.parquet",
        [{"code": "000006", "exchange": "SZ", "asset_type": "stock", "trade_date": td, "open": 13.2, "high": 14.1, "low": 13.0, "close": 13.79, "pre_close": 13.13, "vol": 2400000.0, "amount_yuan": 32.63e8}],
    )
    write_parquet_atomic(
        raw_dir / "adj_factor" / f"date={td}" / "data.parquet",
        [{"code": "000006", "exchange": "SZ", "trade_date": td, "adj_factor": 1.0}],
    )
    write_parquet_atomic(
        raw_dir / "l2_daily_micro" / f"date={td}" / "data.parquet",
        [{"code": "000006", "exchange": "SZ", "trade_date": td, "l2_total_amount_yuan": 32.63e8, "l2_total_large_net_yuan": -5.48e8, "l2_large_net_ratio": -0.068, "l2_passive_large_net_ratio": -0.10, "l2_total_large_net_ratio": -0.168, "l2_large_vs_large_ratio": 0.24, "l2_active_buy_ratio": 0.535}],
    )
    write_parquet_atomic(
        raw_dir / "l2_bar_1m" / f"date={td}" / "data.parquet",
        [
            {"code": "000006", "exchange": "SZ", "trade_date": td, "minute": "09:31", "open": 13.2, "high": 13.4, "low": 13.1, "close": 13.35, "vol": 500000, "amount_yuan": 6650000.0},
            {"code": "000006", "exchange": "SZ", "trade_date": td, "minute": "09:32", "open": 13.35, "high": 13.5, "low": 13.3, "close": 13.45, "vol": 400000, "amount_yuan": 5360000.0},
        ],
    )

    write_parquet_atomic(
        raw_dir / "daily_kline" / "date=20220104" / "data.parquet",
        [{"code": "000006", "exchange": "SZ", "asset_type": "stock", "trade_date": "20220104", "open": 4.4, "high": 4.5, "low": 4.3, "close": 4.45, "pre_close": 4.4, "vol": 100000.0, "amount_yuan": 4.45e7}],
    )
    write_parquet_atomic(
        raw_dir / "adj_factor" / "date=20220104" / "data.parquet",
        [{"code": "000006", "exchange": "SZ", "trade_date": "20220104", "adj_factor": 1.0}],
    )
    clear_daily_bars_cache()
    reader = PointInTimeReader(raw_dir)
    # limit=0 加载全量可用历史（跨多年不截断）
    d_all = load_resampled_bars(reader, code="000006", exchange="SZ", tf="1D", adj="qfq", limit=0)
    assert d_all["count"] == 2
    assert d_all["bars"][0]["trade_date"] == "20220104"
    assert d_all["bars"][1]["trade_date"] == td and d_all["bars"][1]["l2_total_large_net_ratio"] == -0.168
    assert d_all["bars"][1]["l2_active_buy_ratio"] == 0.535

    def _boom(c: str, e: str, n: int) -> list[dict[str, Any]]:
        raise RuntimeError("offline")

    m1 = load_resampled_bars(reader, code="000006", exchange="SZ", tf="1m", adj="qfq", limit=0, as_of_date=td, intraday_provider=_boom)
    assert m1["count"] == 2 and m1["data_source"] == "l2_bar_1m" and m1["bars"][0]["vol"] == 5000.0
