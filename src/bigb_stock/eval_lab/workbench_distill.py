"""离线审阅工作台（Workbench）标注持久化、经验蒸馏与 2026 黑盒回测模块。

所属层级：``eval_lab`` 离线事后评测层。
核心数据流：
1. 人工在审阅工作台浏览器端对 2022~2025 分层样本信号卡打标（好机会/该过滤/不确定、手动买卖点、卖点调优、归因标签），
   经由 ``save_annotation_atomic`` 原子写入本地 ``annotations.json``；
2. ``distill_annotations`` 聚合人工判断与客观因子，采用 Cliff's Delta 自动提炼高区分度的白盒过滤规则，
   并汇总人工手动卖点的盘面微观特征（高点回撤、均线破位、放量滞涨、上影线等）以反哺出场规则调优；
3. ``backtest_blackbox_2026`` 将提炼出的过滤规则严格样本外地应用于锁定的 ``blackbox_2026.parquet``，
   仅返回整体与分引擎（A2/B2）聚合指标，防止审阅阶段“偷看 2026 个股明细”导致过拟合。
"""

from __future__ import annotations

import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from bigb_stock.eval_lab.attribution import cliffs_delta
from bigb_stock.eval_lab.workbench_data import FEATURE_META

# 单笔完整买卖双边交易成本估算（佣金+印花税+滑点，单位：%）
COST_PCT = 0.15


def _atomic_write_json(path: Path, data: Any) -> None:
    """以“同目录临时文件 + os.replace”方式原子写入 JSON，避免异常中断或并发写入导致标注文件损坏。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def load_annotations(annotations_path: Path) -> dict[str, dict[str, Any]]:
    """读取人工审阅标注字典（按 ``card_id`` 索引）；文件尚未创建或内容异常时返回空字典。"""
    if not annotations_path.exists():
        return {}
    raw = json.loads(annotations_path.read_text(encoding="utf-8"))
    return raw if isinstance(raw, dict) else {}


def save_annotation_atomic(annotations_path: Path, card_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    """清洗规范化单张信号卡的人工审阅载荷，并与历史标注合并后原子落盘。

    保留态度评价（good/bad/unsure）、跳过状态、是否采纳策略卖点、标签列表、手动买卖点位、
    卖点快照及文字备注，并自动附加 UTC ISO-8601 时间戳。
    """
    all_notes = load_annotations(annotations_path)
    snap_raw = payload.get("sell_snapshot")
    cleaned = {
        "card_id": card_id,
        "attitude": str(payload.get("attitude") or ""),
        "skipped": bool(payload.get("skipped", False)),
        "adopted_strategy": bool(payload.get("adopted_strategy", False)),
        "tags": [str(t) for t in (payload.get("tags") or []) if str(t).strip()],
        "price_field": str(payload.get("price_field") or "close"),
        "manual_buy_idx": payload.get("manual_buy_idx"),
        "manual_buy_date": payload.get("manual_buy_date"),
        "manual_buy_price": payload.get("manual_buy_price"),
        "manual_sell_idx": payload.get("manual_sell_idx"),
        "manual_sell_date": payload.get("manual_sell_date"),
        "manual_sell_price": payload.get("manual_sell_price"),
        "manual_ret_pct": payload.get("manual_ret_pct"),
        "sell_snapshot": snap_raw if isinstance(snap_raw, dict) else None,
        "note": str(payload.get("note") or ""),
        "updated_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    all_notes[card_id] = cleaned
    _atomic_write_json(annotations_path, all_notes)
    return cleaned


def _extract_sell_snapshot(card: dict[str, Any], ann: dict[str, Any]) -> dict[str, Any]:
    """抽取或按 K 线序列兜底重算人工手动卖点处的盘面微观特征快照。

    用途：将交易者凭盘感点选的理想卖点量化为客观盘面状态（持仓天数、相对持仓期最高价回撤、
    是否跌破 MA5/MA10/EMA20、5 日量比、上影线占比、是否收阴线以及相对默认策略的超额收益），
    供后续统计卖点共性规律、迭代止盈规则。
    """
    bars: list[dict[str, Any]] = card.get("bars") or []
    sell_idx = int(ann["manual_sell_idx"])
    buy_idx = int(ann["manual_buy_idx"]) if ann.get("manual_buy_idx") is not None else int(card.get("buy_index", 0))
    manual_ret = float(ann["manual_ret_pct"])
    strat_ret = float(card.get("strategy_ret_pct", 0.0))

    # 优先复用前端提交的卖点快照；若历史标注缺失快照字段，则基于卡片内 K 线数据确定性重算
    raw_snap = ann.get("sell_snapshot")
    if isinstance(raw_snap, dict) and "drawdown_from_peak_pct" in raw_snap:
        snap = dict(raw_snap)
    else:
        hold_days = max(1, sell_idx - buy_idx + 1)
        seg = bars[max(0, buy_idx) : min(len(bars), sell_idx + 1)]
        peak_high = max((float(b["high"]) for b in seg), default=float(ann.get("manual_sell_price") or 0.0))
        sell_px = float(ann.get("manual_sell_price") or (bars[sell_idx]["close"] if sell_idx < len(bars) else 0.0))
        dd_peak = round((sell_px / peak_high - 1.0) * 100.0, 2) if peak_high > 0 else 0.0
        sb = bars[sell_idx] if 0 <= sell_idx < len(bars) else {}
        s_close = float(sb.get("close", sell_px))
        s_open = float(sb.get("open", s_close))
        s_high = float(sb.get("high", s_close))
        s_low = float(sb.get("low", s_close))
        ma5_val = sb.get("ma5")
        ema20_val = sb.get("ema20")
        # 拼接窗口前预热收盘价 pre_closes，确保即便卖点靠近窗口左边界也能准确算出 MA10
        hist_closes = [float(x) for x in (card.get("pre_closes") or [])] + [float(b["close"]) for b in bars[: sell_idx + 1]]
        ma10_val = float(np.mean(hist_closes[-10:])) if len(hist_closes) >= 10 else None
        prev_vols = [float(b.get("volume", 0.0)) for b in bars[max(0, sell_idx - 5) : sell_idx]]
        avg_prev_vol = float(np.mean(prev_vols)) if prev_vols else 0.0
        vol_ratio_5d = round(float(sb.get("volume", 0.0)) / avg_prev_vol, 2) if avg_prev_vol > 0 else 1.0
        span = max(s_high - s_low, 1e-6)
        upper_shadow_pct = round((s_high - max(s_open, s_close)) / span * 100.0, 1)
        snap = {
            "hold_days": hold_days,
            "gain_from_buy_pct": round(manual_ret, 2),
            "drawdown_from_peak_pct": dd_peak,
            "below_ma5": bool(ma5_val is not None and s_close < float(ma5_val)),
            "below_ma10": bool(ma10_val is not None and s_close < ma10_val),
            "below_ema20": bool(ema20_val is not None and s_close < float(ema20_val)),
            "vol_ratio_5d": vol_ratio_5d,
            "upper_shadow_pct": upper_shadow_pct,
            "is_bear_bar": bool(s_close < s_open),
            "vs_strategy_pct": round(manual_ret - strat_ret, 2),
        }

    # 兼容新旧卡片字段命名（full_code / symbol / code+exchange）
    full_code = str(card.get("full_code") or card.get("symbol") or "")
    if not full_code and card.get("code") and card.get("exchange"):
        full_code = f"{card['code']}.{card['exchange']}"
    return {
        "card_id": card["card_id"],
        "full_code": full_code,
        "symbol_name": card.get("symbol_name", ""),
        "engine": card.get("engine", ""),
        "signal_date": card.get("signal_date", ""),
        "sell_date": ann.get("manual_sell_date") or (bars[sell_idx]["time"] if 0 <= sell_idx < len(bars) else ""),
        "sell_price": ann.get("manual_sell_price"),
        "manual_ret_pct": round(manual_ret, 2),
        "strategy_ret_pct": round(strat_ret, 2),
        "extra_gain_pct": round(manual_ret - strat_ret, 2),
        "adopted_strategy": bool(ann.get("adopted_strategy", False)),
        "hold_days": int(snap.get("hold_days") or max(1, sell_idx - buy_idx + 1)),
        "drawdown_from_peak_pct": float(snap.get("drawdown_from_peak_pct") or 0.0),
        "below_ma5": bool(snap.get("below_ma5", False)),
        "below_ma10": bool(snap.get("below_ma10", False)),
        "below_ema20": bool(snap.get("below_ema20", False)),
        "vol_ratio_5d": float(snap.get("vol_ratio_5d") or 1.0),
        "upper_shadow_pct": float(snap.get("upper_shadow_pct") or 0.0),
        "is_bear_bar": bool(snap.get("is_bear_bar", False)),
    }


def _round_threshold(val: float) -> float:
    """按阈值绝对值量级自适应四舍五入（>=10 保留 1 位小数，其余保留 2 位），提升规则可读性。"""
    if abs(val) >= 10:
        return round(val, 1)
    return round(val, 2)


def distill_annotations(dataset_path: Path, annotations_path: Path) -> dict[str, Any]:
    """从人工审阅标注中蒸馏交易直觉，生成态度统计、买卖点偏差分析、卖点规律与候选量化过滤规则。

    工作流程：
    1. 遍历审阅卡片并关联人工标注，剔除 ``skipped`` 样本，分别归类好机会/该过滤/不确定、手动买卖点配对与卖点快照；
    2. 统计不同主观态度组及各归因标签的实际策略表现，验证盘感是否与事后收益一致；
    3. 当「好机会」与「该过滤」均满 3 张时，对全量客观特征计算 Cliff's Delta，
       以两组中位数的中点作为分割阈值生成白盒候选规则（优先选取 ``|delta| >= 0.20`` 的前 4 条）；
    4. 聚合人工卖点快照特征（高点回撤、破均线比例、阴线占比、量比），为出场策略升级提供依据。
    """
    bundle = json.loads(dataset_path.read_text(encoding="utf-8"))
    cards: list[dict[str, Any]] = bundle.get("cards", [])
    feature_labels: dict[str, str] = bundle.get("feature_labels") or FEATURE_META
    annotations = load_annotations(annotations_path)

    by_attitude: dict[str, list[dict[str, Any]]] = {"good": [], "bad": [], "unsure": []}
    manual_paired: list[tuple[dict[str, Any], dict[str, Any]]] = []
    sell_records: list[dict[str, Any]] = []
    tag_rets: dict[str, list[float]] = {}
    reviewed = 0
    skipped_count = 0
    adopted_count = 0

    for card in cards:
        ann = annotations.get(card["card_id"])
        if not ann:
            continue
        # 被明确跳过的卡片不计入已审阅统计，也不参与经验蒸馏
        if bool(ann.get("skipped")):
            skipped_count += 1
            continue
        att = str(ann.get("attitude") or "")
        tags = ann.get("tags") or []
        is_adopted = bool(ann.get("adopted_strategy", False))
        has_manual = ann.get("manual_buy_idx") is not None or ann.get("manual_sell_idx") is not None
        has_note = bool(str(ann.get("note") or "").strip())
        if att or tags or has_manual or has_note or is_adopted:
            reviewed += 1
        if is_adopted:
            adopted_count += 1
        if att in by_attitude:
            by_attitude[att].append(card)
        for tag in tags:
            tag_rets.setdefault(tag, []).append(float(card["strategy_ret_pct"]))
        if ann.get("manual_buy_idx") is not None and ann.get("manual_sell_idx") is not None and ann.get("manual_ret_pct") is not None:
            manual_paired.append((card, ann))
        if ann.get("manual_sell_idx") is not None and ann.get("manual_ret_pct") is not None:
            sell_records.append(_extract_sell_snapshot(card, ann))

    def _summarize(group: list[dict[str, Any]]) -> dict[str, Any]:
        """计算某分组卡片的策略收益均值、中位数、胜率与 20 日最大潜能涨幅均值。"""
        if not group:
            return {"count": 0, "avg_ret": 0.0, "median_ret": 0.0, "win_rate": 0.0, "avg_mfe20": 0.0}
        rets = np.array([float(c["strategy_ret_pct"]) for c in group], dtype=float)
        mfes = np.array([float(c["mfe20_pct"]) for c in group], dtype=float)
        return {
            "count": len(group),
            "avg_ret": round(float(np.mean(rets)), 2),
            "median_ret": round(float(np.median(rets)), 2),
            "win_rate": round(float(np.mean(rets > 0) * 100.0), 1),
            "avg_mfe20": round(float(np.mean(mfes)), 2),
        }

    # 统计完整标记了手动买点+卖点的交易对比（人工择时 vs 默认策略）
    manual_summary: dict[str, Any] = {
        "count": len(manual_paired),
        "avg_manual_ret": 0.0,
        "avg_strategy_ret": 0.0,
        "delta_ret": 0.0,
        "manual_win_rate": 0.0,
        "strategy_win_rate": 0.0,
        "avg_buy_offset_days": 0.0,
        "avg_sell_offset_days": 0.0,
    }
    if manual_paired:
        m_rets = np.array([float(a["manual_ret_pct"]) for _, a in manual_paired], dtype=float)
        s_rets = np.array([float(c["strategy_ret_pct"]) for c, _ in manual_paired], dtype=float)
        b_offs = [int(a["manual_buy_idx"]) - int(c["buy_index"]) for c, a in manual_paired]
        s_offs = [int(a["manual_sell_idx"]) - int(c["sell_index"]) for c, a in manual_paired]
        manual_summary = {
            "count": len(manual_paired),
            "avg_manual_ret": round(float(np.mean(m_rets)), 2),
            "avg_strategy_ret": round(float(np.mean(s_rets)), 2),
            "delta_ret": round(float(np.mean(m_rets) - np.mean(s_rets)), 2),
            "manual_win_rate": round(float(np.mean(m_rets > 0) * 100.0), 1),
            "strategy_win_rate": round(float(np.mean(s_rets > 0) * 100.0), 1),
            "avg_buy_offset_days": round(float(np.mean(b_offs)), 1),
            "avg_sell_offset_days": round(float(np.mean(s_offs)), 1),
        }

    tag_stats = [
        {
            "tag": tag,
            "count": len(vals),
            "avg_ret": round(float(np.mean(vals)), 2),
            "win_rate": round(float(np.mean(np.array(vals) > 0) * 100.0), 1),
        }
        for tag, vals in sorted(tag_rets.items(), key=lambda kv: (-len(kv[1]), kv[0]))
    ]

    # 基于人工标注的「好机会」vs「该过滤」自动提炼高区分度因子规则（至少各 3 张保证基础统计意义）
    good_cards = by_attitude["good"]
    bad_cards = by_attitude["bad"]
    suggested_rules: list[dict[str, Any]] = []
    feature_insights: list[dict[str, Any]] = []
    ready_for_rules = len(good_cards) >= 3 and len(bad_cards) >= 3

    if ready_for_rules:
        ranked_feats: list[dict[str, Any]] = []
        for feat, label in feature_labels.items():
            g_vals = [float(c["features"][feat]) for c in good_cards if feat in c.get("features", {})]
            b_vals = [float(c["features"][feat]) for c in bad_cards if feat in c.get("features", {})]
            if len(g_vals) < 3 or len(b_vals) < 3:
                continue
            delta = float(cliffs_delta(g_vals, b_vals))
            g_med = float(np.median(g_vals))
            b_med = float(np.median(b_vals))
            if abs(g_med - b_med) < 1e-9:
                continue
            # 以好机会组与过滤组中位数的中点作为自然分割阈值，方向指向保留好机会组
            op = ">=" if g_med > b_med else "<="
            threshold = _round_threshold((g_med + b_med) / 2.0)
            ranked_feats.append(
                {
                    "feature": feat,
                    "label": label,
                    "op": op,
                    "threshold": threshold,
                    "delta": round(delta, 3),
                    "abs_delta": abs(delta),
                    "good_median": round(g_med, 2),
                    "bad_median": round(b_med, 2),
                }
            )
        ranked_feats.sort(key=lambda x: x["abs_delta"], reverse=True)
        feature_insights = ranked_feats[:8]
        # 优先选取效应量 |delta| >= 0.20 的前 4 条强区分规则；若均偏弱则兜底展示前 2 条供参考
        suggested_rules = [r for r in ranked_feats if r["abs_delta"] >= 0.20][:4]
        if not suggested_rules and ranked_feats:
            suggested_rules = ranked_feats[:2]

    hint = ""
    if not ready_for_rules:
        hint = f"当前已标「好机会」{len(good_cards)}张、「该过滤」{len(bad_cards)}张，各标满 3 张即可自动提炼量化规则。"

    # 汇总所有包含手动卖点标注的卡片盘面共性，用于评估出场止盈策略优化方向
    sell_tuning_summary: dict[str, Any] = {
        "count": len(sell_records),
        "adopted_count": sum(1 for r in sell_records if r.get("adopted_strategy")),
        "custom_sell_count": sum(1 for r in sell_records if not r.get("adopted_strategy")),
        "avg_sell_ret": 0.0,
        "avg_strategy_ret": 0.0,
        "avg_extra_gain": 0.0,
        "median_hold_days": 0.0,
        "median_drawdown_from_peak_pct": 0.0,
        "avg_drawdown_from_peak_pct": 0.0,
        "below_ma5_pct": 0.0,
        "below_ma10_pct": 0.0,
        "below_ema20_pct": 0.0,
        "bear_bar_pct": 0.0,
        "avg_vol_ratio_5d": 0.0,
        "records": sell_records,
    }
    if sell_records:
        sr_rets = np.array([r["manual_ret_pct"] for r in sell_records], dtype=float)
        st_rets = np.array([r["strategy_ret_pct"] for r in sell_records], dtype=float)
        dds = np.array([r["drawdown_from_peak_pct"] for r in sell_records], dtype=float)
        holds = np.array([r["hold_days"] for r in sell_records], dtype=float)
        vrs = np.array([r["vol_ratio_5d"] for r in sell_records], dtype=float)
        sell_tuning_summary.update(
            {
                "avg_sell_ret": round(float(np.mean(sr_rets)), 2),
                "avg_strategy_ret": round(float(np.mean(st_rets)), 2),
                "avg_extra_gain": round(float(np.mean(sr_rets - st_rets)), 2),
                "median_hold_days": round(float(np.median(holds)), 1),
                "median_drawdown_from_peak_pct": round(float(np.median(dds)), 2),
                "avg_drawdown_from_peak_pct": round(float(np.mean(dds)), 2),
                "below_ma5_pct": round(float(np.mean([r["below_ma5"] for r in sell_records]) * 100.0), 1),
                "below_ma10_pct": round(float(np.mean([r["below_ma10"] for r in sell_records]) * 100.0), 1),
                "below_ema20_pct": round(float(np.mean([r["below_ema20"] for r in sell_records]) * 100.0), 1),
                "bear_bar_pct": round(float(np.mean([r["is_bear_bar"] for r in sell_records]) * 100.0), 1),
                "avg_vol_ratio_5d": round(float(np.mean(vrs)), 2),
            }
        )

    return {
        "counts": {
            "total": len(cards),
            "reviewed": reviewed,
            "skipped": skipped_count,
            "adopted_strategy": adopted_count,
            "good": len(good_cards),
            "bad": len(bad_cards),
            "unsure": len(by_attitude["unsure"]),
            "manual_paired": len(manual_paired),
        },
        "attitude_summary": {
            "good": _summarize(good_cards),
            "bad": _summarize(bad_cards),
            "unsure": _summarize(by_attitude["unsure"]),
        },
        "manual_summary": manual_summary,
        "sell_tuning_summary": sell_tuning_summary,
        "tag_stats": tag_stats,
        "feature_insights": feature_insights,
        "suggested_rules": suggested_rules,
        "ready_for_rules": ready_for_rules,
        "hint": hint,
    }


def _calc_metrics(sub: pl.DataFrame) -> dict[str, Any]:
    """计算信号子集的核心聚合回测指标（样本数、均值/中位收益、胜率、大亏率、20%潜能率及 E0 基准收益）。"""
    if sub.is_empty():
        return {"n": 0, "avg_ret": 0.0, "median_ret": 0.0, "win_rate": 0.0, "big_loss_rate": 0.0, "tp20_rate": 0.0, "e0_avg_ret": 0.0}
    rets = sub["strategy_ret_pct"].to_numpy().astype(float)
    e0s = sub["e0_ret_pct"].to_numpy().astype(float)
    mfes = sub["mfe20_pct"].to_numpy().astype(float)
    return {
        "n": int(sub.height),
        "avg_ret": round(float(np.mean(rets)), 2),
        "median_ret": round(float(np.median(rets)), 2),
        "win_rate": round(float(np.mean(rets > 0.0) * 100.0), 1),
        "big_loss_rate": round(float(np.mean(rets <= -8.0) * 100.0), 1),
        "tp20_rate": round(float(np.mean(mfes >= 20.0) * 100.0), 1),
        "e0_avg_ret": round(float(np.mean(e0s)), 2),
    }


def backtest_blackbox_2026(blackbox_path: Path, rules: list[dict[str, Any]]) -> dict[str, Any]:
    """在锁定的 2026 黑盒样本集上执行严格样本外规则回测（仅输出聚合指标，不暴露个股明细）。

    安全与防过拟合设计：
    - 仅接受白名单比较运算符（``>=``/``<=``/``>``/``<``）及 Parquet 表中实际存在的特征列名，
      自动忽略非法或未知字段，避免动态表达式注入；
    - 返回全量基线、过滤后指标、净提升（delta）、信号保留率以及 A2/B2 分引擎对比。
    """
    if not blackbox_path.exists():
        raise FileNotFoundError(f"2026 blackbox file missing: {blackbox_path}")
    bb = pl.read_parquet(blackbox_path)

    # 逐条校验规则特征名与比较符白名单，合成为 Polars 逻辑与过滤表达式
    expr = pl.lit(True)
    applied_rules: list[dict[str, Any]] = []
    valid_cols = set(bb.columns)
    for r in rules:
        feat = str(r.get("feature") or "")
        op = str(r.get("op") or "")
        if feat not in valid_cols or op not in {">=", "<=", ">", "<"}:
            continue
        thr = float(r["threshold"])
        if op == ">=":
            expr = expr & (pl.col(feat) >= thr)
        elif op == "<=":
            expr = expr & (pl.col(feat) <= thr)
        elif op == ">":
            expr = expr & (pl.col(feat) > thr)
        else:
            expr = expr & (pl.col(feat) < thr)
        applied_rules.append({"feature": feat, "label": FEATURE_META.get(feat, feat), "op": op, "threshold": thr})

    filtered = bb.filter(expr)
    base_all = _calc_metrics(bb)
    filt_all = _calc_metrics(filtered)
    keep_pct = round(filt_all["n"] / base_all["n"] * 100.0, 1) if base_all["n"] > 0 else 0.0

    # 分引擎（A2 右侧点火 vs B2 左侧超跌）单独评估规则迁移效果
    by_engine: dict[str, Any] = {}
    for eng in ("A2", "B2"):
        b_eng = _calc_metrics(bb.filter(pl.col("engine") == eng))
        f_eng = _calc_metrics(filtered.filter(pl.col("engine") == eng))
        by_engine[eng] = {"baseline": b_eng, "filtered": f_eng}

    return {
        "applied_rules": applied_rules,
        "keep_pct": keep_pct,
        "baseline": base_all,
        "filtered": filt_all,
        "delta": {
            "avg_ret": round(filt_all["avg_ret"] - base_all["avg_ret"], 2),
            "win_rate": round(filt_all["win_rate"] - base_all["win_rate"], 1),
            "big_loss_rate": round(filt_all["big_loss_rate"] - base_all["big_loss_rate"], 1),
        },
        "by_engine": by_engine,
    }
