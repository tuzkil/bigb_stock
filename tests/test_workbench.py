from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl

from bigb_stock.eval_lab.workbench_data import FEATURE_META, simulate_e4_exit
from bigb_stock.eval_lab.workbench_distill import (
    backtest_blackbox_2026,
    distill_annotations,
    load_annotations,
    save_annotation_atomic,
)
from bigb_stock.workbench.server import WorkbenchApp, WorkbenchPaths, create_workbench_server


def test_simulate_e4_exit_respects_t1_and_split() -> None:
    o = np.array([0.0, 2.0, 12.0, 10.0, 10.0])
    h = np.array([3.0, 22.0, 13.0, 11.0, 11.0])
    lo = np.array([-2.0, 1.0, 9.0, 9.0, 9.0])
    c = np.array([2.0, 18.0, 10.0, 10.0, 10.0])

    res = simulate_e4_exit(o, h, lo, c, sl=-8.0, t3_below_ema20_exit=False, t3_below_ema20_flag=False)
    assert res.split_offset == 1
    assert res.sell_offset == 2
    assert res.net_ret_pct > 13.0


def _write_synthetic_bundle(tmp_path: Path) -> WorkbenchPaths:
    wb = tmp_path / "workbench"
    ds_path = wb / "datasets" / "dual_a2_b2_2022_2025.json"
    ann_path = wb / "annotations" / "default.json"
    bb_path = wb / "blackbox_2026.parquet"
    ds_path.parent.mkdir(parents=True, exist_ok=True)
    ann_path.parent.mkdir(parents=True, exist_ok=True)

    cards = []
    for i in range(8):
        is_good = i < 4
        eng = "A2" if i % 2 == 0 else "B2"
        bars = [
            {
                "time": f"2024-03-{d + 1:02d}",
                "open": 10.0 + d * 0.2,
                "high": 10.5 + d * 0.2,
                "low": 9.8 + d * 0.2,
                "close": 10.2 + d * 0.2,
                "volume": 10000.0,
                "amount_wan": 5000.0,
                "turnover_rate": 2.0,
                "ema20": 10.0,
                "ma5": 10.1,
                "ma20": 10.0,
            }
            for d in range(6)
        ]
        feats = {k: 1.0 for k in FEATURE_META}
        feats["turnover_rate"] = 1.6 if is_good else 3.6
        feats["sw_rps"] = 85.0 if is_good else 25.0
        cards.append(
            {
                "card_id": f"{eng}_20240301_00000{i}_SZ",
                "engine": eng,
                "engine_label": "A2·右侧低位点火" if eng == "A2" else "B2·左侧超跌共振",
                "code": f"00000{i}",
                "exchange": "SZ",
                "full_code": f"00000{i}.SZ",
                "symbol_name": f"测试股{i}",
                "industry": "半导体",
                "signal_date": "2024-03-02",
                "signal_date_raw": "20240302",
                "outcome_bucket": "win" if is_good else "fail",
                "strategy_ret_pct": 18.5 if is_good else -7.5,
                "e0_ret_pct": 15.0 if is_good else -7.5,
                "hold20_ret_pct": 14.0 if is_good else -9.0,
                "mfe20_pct": 24.0 if is_good else 2.0,
                "hold_days": 8,
                "score": 5.0 if is_good else 1.0,
                "exit_reason": "移动追踪止盈离场" if is_good else "硬止损-8%",
                "t_index": 1,
                "buy_index": 2,
                "buy_price": 10.4,
                "split_sell_index": None,
                "split_sell_price": None,
                "sell_index": 5,
                "sell_price": 11.2,
                "pre_closes": [9.5, 9.6, 9.7, 9.8, 9.9],
                "features": feats,
                "bars": bars,
            }
        )

    ds_path.write_text(
        json.dumps({"schema_version": 1, "feature_labels": FEATURE_META, "cards": cards}, ensure_ascii=False),
        encoding="utf-8",
    )

    bb_rows = []
    for i in range(10):
        good_pattern = i < 5
        bb_rows.append(
            {
                "engine": "A2" if i % 2 == 0 else "B2",
                "code": f"60000{i}",
                "exchange": "SH",
                "full_code": f"60000{i}.SH",
                "trade_date": "20260203",
                "score": 4.0,
                "strategy_ret_pct": 14.0 if good_pattern else -6.0,
                "e0_ret_pct": 12.0 if good_pattern else -6.0,
                "hold20_ret_pct": 10.0 if good_pattern else -7.0,
                "mfe20_pct": 22.0 if good_pattern else 3.0,
                "hold_days": 10,
                **{k: 1.0 for k in FEATURE_META},
                "turnover_rate": 1.8 if good_pattern else 3.5,
                "sw_rps": 82.0 if good_pattern else 20.0,
            }
        )
    pl.DataFrame(bb_rows).write_parquet(bb_path)
    return WorkbenchPaths(dataset_path=ds_path, annotations_path=ann_path, blackbox_path=bb_path)


def test_distill_and_blackbox_pipeline(tmp_path: Path) -> None:
    paths = _write_synthetic_bundle(tmp_path)
    cards = json.loads(paths.dataset_path.read_text(encoding="utf-8"))["cards"]

    for i, c in enumerate(cards):
        save_annotation_atomic(
            paths.annotations_path,
            c["card_id"],
            {
                "attitude": "good" if i < 4 else "bad",
                "tags": ["好形态"] if i < 4 else ["量能太杂"],
                "price_field": "close",
                "manual_buy_idx": 1,
                "manual_buy_date": c["bars"][1]["time"],
                "manual_buy_price": 10.4,
                "manual_sell_idx": 5,
                "manual_sell_date": c["bars"][5]["time"],
                "manual_sell_price": 11.2,
                "manual_ret_pct": 7.54,
            },
        )

    notes = load_annotations(paths.annotations_path)
    assert len(notes) == 8

    rep = distill_annotations(paths.dataset_path, paths.annotations_path)
    assert rep["ready_for_rules"] is True
    assert rep["counts"]["good"] == 4
    assert rep["counts"]["bad"] == 4
    assert rep["counts"]["skipped"] == 0
    assert rep["manual_summary"]["count"] == 8
    assert rep["sell_tuning_summary"]["count"] == 8
    assert len(rep["suggested_rules"]) >= 1

    save_annotation_atomic(
        paths.annotations_path,
        cards[0]["card_id"],
        {
            "attitude": "good",
            "skipped": True,
            "manual_buy_idx": 1,
            "manual_sell_idx": 5,
            "manual_ret_pct": 7.54,
        },
    )
    rep_after_skip = distill_annotations(paths.dataset_path, paths.annotations_path)
    assert rep_after_skip["counts"]["skipped"] == 1
    assert rep_after_skip["counts"]["good"] == 3
    assert rep_after_skip["sell_tuning_summary"]["count"] == 7

    save_annotation_atomic(
        paths.annotations_path,
        cards[1]["card_id"],
        {
            "attitude": "good",
            "adopted_strategy": True,
            "manual_buy_idx": cards[1]["buy_index"],
            "manual_sell_idx": cards[1]["sell_index"],
            "manual_ret_pct": cards[1]["strategy_ret_pct"],
        },
    )
    rep_after_adopt = distill_annotations(paths.dataset_path, paths.annotations_path)
    assert rep_after_adopt["counts"]["adopted_strategy"] == 1
    assert rep_after_adopt["sell_tuning_summary"]["adopted_count"] == 1
    assert rep_after_adopt["sell_tuning_summary"]["custom_sell_count"] == 6

    bb = backtest_blackbox_2026(paths.blackbox_path, rep["suggested_rules"])
    assert bb["baseline"]["n"] == 10
    assert bb["filtered"]["n"] == 5
    assert bb["filtered"]["avg_ret"] > bb["baseline"]["avg_ret"]


def test_feature_meta_includes_trend_fields() -> None:
    assert "ma60_dist_pct" in FEATURE_META
    assert "ma60_slope_10d" in FEATURE_META
    assert "ema20_vs_ma60_pct" in FEATURE_META


def test_workbench_http_endpoints(tmp_path: Path) -> None:
    paths = _write_synthetic_bundle(tmp_path)
    app = WorkbenchApp(paths)

    st, ct, raw = app.handle_get("/api/dataset")
    assert st == 200 and "application/json" in ct
    cards = json.loads(raw.decode("utf-8"))["dataset"]["cards"]
    assert len(cards) == 8
    assert isinstance(cards[0]["pre_closes"], list)

    st, ct, raw = app.handle_get("/")
    assert st == 200 and "text/html" in ct
    html = raw.decode("utf-8")
    assert "lightweight-charts.standalone.production.js" in html
    assert "bigb_wb_indicators_v1" in html
    assert "computeIndicatorData" in html
    assert "btn-step-back" in html
    assert "btn-quick-buy" in html
    assert "btn-quick-sell" in html
    assert "btn-sell-here" in html
    assert "btn-adopt-strategy" in html
    assert "adoptStrategyPoints" in html
    assert "btn-skip-card" in html
    assert "filter-gain" in html
    assert "sell_tuning_summary" in html

    st, _, raw = app.handle_get("/static/lightweight-charts.standalone.production.js")
    assert st == 200 and len(raw) > 50_000
    assert b"TradingView" in raw[:2000]

    st, _, _ = app.handle_get("/static/../server.py")
    assert st in (403, 404)

    st, _, raw = app.handle_post(
        "/api/annotation",
        {"card_id": "A2_20240301_000000_SZ", "attitude": "good", "tags": ["好形态"]},
    )
    assert st == 200 and json.loads(raw.decode("utf-8"))["ok"] is True

    st, _, raw = app.handle_post(
        "/api/backtest2026",
        {"rules": [{"feature": "sw_rps", "op": ">=", "threshold": 50.0}]},
    )
    assert st == 200
    assert json.loads(raw.decode("utf-8"))["filtered"]["n"] == 5

    server = create_workbench_server(host="127.0.0.1", port=0, paths=paths)
    assert server.server_address[1] > 0
    server.server_close()
