"""个人经典复盘案例知识库核心服务与冻结快照对比模块。

所属层级：``cases`` 业务服务层（写入 PostgreSQL 业务库，只读访问本地行情湖）。
核心架构约束与数据流：
1. **客观特征冻结（0% AI 参与）**：入库时通过 ``PointInTimeReader`` 严格按 ``end_date`` 截断读取
   区间行情（前置 75 自然日预热窗保证指标收敛），重采样为目标周期动态前复权 K 线，并确定性冻结
   双布林带、EMA20、ATR%、BBW、HV、自由换手率、Al Brooks 裸 K 特征及大盘情绪快照到 PG；
2. **图表快照冻结**：自动渲染高清暗色 PNG K 线图至 ``workspace/case_charts/<case_id>.png`` 并持久化路径，
   确保历史复盘画面永久定格，不随未来除权或代码逻辑改动而漂移；
3. **跨股相似匹配与原值对比**：采用归一化加权距离（排除绝对股价干扰）确定性检索最接近的历史正反面案例，
   输出纯客观的原值对比表（结构化字典 + Markdown），严格与下游 AI 点评解读保持两段物理隔离。
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.cases.schemas import (
    DEFAULT_TEMPLATE_VERSION,
    VALID_OUTCOME_TAGS,
    validate_date_ymd,
    validate_structured_content,
)
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.indicators.builtin import (
    DEFAULT_DUAL_BOLL_INSTANCES,
    IndicatorInstance,
    compute_indicators,
)
from bigb_stock.indicators.chart_renderer import render_pro_chart_png
from bigb_stock.indicators.resampler import parse_timeframe, resample_daily_bars
from bigb_stock.review.pa_features import PAFeaturesReport, compute_pa_features
from bigb_stock.storage_pg.repo import BigBRepository, CaseKnowledgeRecord

# 图表渲染回调函数类型别名（便于单测注入 Mock 渲染器跳过 matplotlib 绘图开销）
ChartRendererFn = Callable[..., bytes]

# 用于相似度匹配与原值对比表的核心客观特征规格：(key, 中文标签, 单位, 归一化尺度, 权重)
_COMPARE_METRICS: tuple[tuple[str, str, str, float, float], ...] = (
    ("close", "收盘价", "元", 50.0, 0.0),  # 仅展示原值，不参与跨股相似度（防止绝对股价干扰）
    ("pct_chg", "涨跌幅", "%", 4.0, 1.0),
    ("amplitude_pct", "振幅(AMP)", "%", 4.0, 1.2),
    ("turnover_rate", "名义换手(TR)", "%", 5.0, 1.0),
    ("turnover_rate_f", "自由换手(TRF)", "%", 8.0, 1.4),
    ("boll_20_2_width_pct", "布林带宽(BBW)", "%", 10.0, 1.3),
    ("boll_20_2_pos", "布林位置(%B)", "", 0.4, 1.5),
    ("ema20_dist_pct", "偏离EMA20", "%", 6.0, 1.3),
    ("atr14_pct", "ATR%(14)", "%", 2.5, 1.1),
    ("ret_5d_pct", "5日涨幅", "%", 8.0, 1.0),
    ("ret_20d_pct", "20日涨幅", "%", 15.0, 1.0),
    ("body_ratio", "实体占比", "", 0.35, 1.1),
    ("close_pos", "收盘位置", "", 0.35, 1.1),
)


def _to_float(val: Any) -> float | None:
    """安全将任意值转为有限浮点数；对 ``None``、空字符串、``NaN``、``Inf`` 及非法类型统一返回 ``None``。"""
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if (f != f or math.isinf(f)) else f
    except (TypeError, ValueError):
        return None


def _flatten_numeric_features(snapshot: Mapping[str, Any]) -> dict[str, float]:
    """将含嵌套字典（如 ``pa_features``）的特征快照扁平化为单层有限数值字典。

    若顶层与嵌套字典存在同名字段，以顶层显式值优先，避免子字典覆盖主指标。
    """
    out: dict[str, float] = {}
    for key, val in snapshot.items():
        if isinstance(val, Mapping):
            for sk, sv in val.items():
                fv = _to_float(sv)
                if fv is not None and sk not in out:
                    out[sk] = fv
        else:
            fv = _to_float(val)
            if fv is not None:
                out[key] = fv
    return out


def extract_feature_snapshot(
    bars: Sequence[Mapping[str, Any]],
    *,
    indicator_result: Mapping[str, Any] | None = None,
    pa_report: PAFeaturesReport | Mapping[str, Any] | None = None,
    market_sentiment: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """基于区间 K 线、多实例指标与裸 K 特征确定性冻结客观特征快照（0% AI 参与）。

    调用方可预先传入已算好的 ``indicator_result`` 与 ``pa_report`` 以避免重复计算；
    未传入时内部按默认双布林带（20,2 与 20,1）、BBW(20)、HV(20) 及 Al Brooks 裸 K 特征自动补算。
    """
    if not bars:
        return {"bar_count": 0}

    # 以案例区间最后一根 K 线（即案例截止/关键信号日）作为快照冻结锚点
    last = bars[-1]
    ind = indicator_result
    if ind is None:
        ind = compute_indicators(
            bars,
            [
                *DEFAULT_DUAL_BOLL_INSTANCES,
                IndicatorInstance("bbw_20", "BBW", {"length": 20, "mult": 2.0}),
                IndicatorInstance("hv_20", "HV", {"length": 20}),
            ],
        )

    pa_dict: dict[str, Any]
    if pa_report is None:
        pa_dict = compute_pa_features(list(bars)).to_dict()
    elif isinstance(pa_report, PAFeaturesReport):
        pa_dict = pa_report.to_dict()
    else:
        pa_dict = dict(pa_report)

    close = _to_float(last.get("close"))
    open_p = _to_float(last.get("open"))
    high_p = _to_float(last.get("high"))
    low_p = _to_float(last.get("low"))
    pct_chg = _to_float(last.get("pct_chg"))
    amp_pct = _to_float(last.get("amplitude_pct"))
    tr = _to_float(last.get("turnover_rate"))
    trf = _to_float(last.get("turnover_rate_f"))

    # 从指标结果中提取布林带、EMA20、ATR%、BBW、HV
    ov_by_id = {str(o.get("instance_id")): o for o in ind.get("overlays", [])}
    pane_by_id = {str(p.get("instance_id")): p for p in ind.get("panes", [])}

    boll2_latest = (ov_by_id.get("boll_20_2") or {}).get("latest") or {}
    boll1_latest = (ov_by_id.get("boll_20_1") or {}).get("latest") or {}
    ema20_latest = (ov_by_id.get("ema_20") or {}).get("latest") or {}
    atr_pct_latest = (pane_by_id.get("atr_pct_14") or {}).get("latest") or {}
    bbw_latest = (pane_by_id.get("bbw_20") or {}).get("latest") or {}
    hv_latest = (pane_by_id.get("hv_20") or {}).get("latest") or {}

    b2_up = _to_float(boll2_latest.get("upper"))
    b2_mid = _to_float(boll2_latest.get("mid"))
    b2_lo = _to_float(boll2_latest.get("lower"))
    b1_up = _to_float(boll1_latest.get("upper"))
    b1_lo = _to_float(boll1_latest.get("lower"))

    boll2_width = _to_float(bbw_latest.get("bbw"))
    if boll2_width is None and b2_up is not None and b2_lo is not None and b2_mid and b2_mid > 0:
        boll2_width = round((b2_up - b2_lo) / b2_mid * 100.0, 4)

    boll2_pos = (
        round((close - b2_lo) / (b2_up - b2_lo), 4)
        if (close is not None and b2_up is not None and b2_lo is not None and b2_up > b2_lo)
        else None
    )
    boll1_pos = (
        round((close - b1_lo) / (b1_up - b1_lo), 4)
        if (close is not None and b1_up is not None and b1_lo is not None and b1_up > b1_lo)
        else None
    )

    pa_latest = pa_dict.get("latest") or {}
    ema20 = _to_float(ema20_latest.get("ema")) or _to_float(pa_latest.get("ema20"))
    ema20_dist_pct = (
        round((close / ema20 - 1.0) * 100.0, 4) if (close is not None and ema20 is not None and ema20 > 0) else None
    )

    ret_5d: float | None = None
    if len(bars) >= 6 and close is not None:
        c5 = _to_float(bars[-6].get("close"))
        if c5 and c5 > 0:
            ret_5d = round((close / c5 - 1.0) * 100.0, 4)

    ret_20d: float | None = None
    if len(bars) >= 21 and close is not None:
        c20 = _to_float(bars[-21].get("close"))
        if c20 and c20 > 0:
            ret_20d = round((close / c20 - 1.0) * 100.0, 4)

    pa_summary = {
        "body_ratio": _to_float(pa_latest.get("body_ratio")),
        "upper_shadow_ratio": _to_float(pa_latest.get("upper_shadow_ratio")),
        "lower_shadow_ratio": _to_float(pa_latest.get("lower_shadow_ratio")),
        "close_pos": _to_float(pa_latest.get("close_pos")),
        "is_doji": bool(pa_latest.get("is_doji", False)),
        "is_barbwire": bool(pa_latest.get("is_barbwire", False)),
        "barbwire_streak": int(pa_latest.get("barbwire_streak", 0)),
        "is_climax_bar": bool(pa_latest.get("is_climax_bar", False)),
        "pullback_state": str(pa_latest.get("pullback_state") or "NONE"),
        "ema20_gap_streak": int(pa_latest.get("ema20_gap_streak", 0)),
        "swing_high_count": len(pa_dict.get("swing_highs") or []),
        "swing_low_count": len(pa_dict.get("swing_lows") or []),
    }

    snapshot: dict[str, Any] = {
        "bar_count": len(bars),
        "trade_date": str(last.get("trade_date") or ""),
        "open": open_p,
        "high": high_p,
        "low": low_p,
        "close": close,
        "pct_chg": pct_chg,
        "amplitude_pct": amp_pct,
        "turnover_rate": tr,
        "turnover_rate_f": trf,
        "boll_20_2_width_pct": boll2_width,
        "boll_20_2_pos": boll2_pos,
        "boll_20_1_pos": boll1_pos,
        "ema20": ema20,
        "ema20_dist_pct": ema20_dist_pct,
        "atr14_pct": _to_float(atr_pct_latest.get("atr_pct")),
        "hv20": _to_float(hv_latest.get("hv")),
        "ret_5d_pct": ret_5d,
        "ret_20d_pct": ret_20d,
        "body_ratio": pa_summary["body_ratio"],
        "close_pos": pa_summary["close_pos"],
        "pa_features": pa_summary,
    }
    if market_sentiment:
        snapshot["market_sentiment"] = dict(market_sentiment)
    return snapshot


def compute_feature_similarity(
    current_features: Mapping[str, Any],
    case_features: Mapping[str, Any],
) -> tuple[float, int, list[dict[str, Any]]]:
    """基于归一化数值距离计算两个客观特征快照的相似度（0.0..1.0，确定性 0% AI）。

    算法说明：
    - 仅在双方均存在有效数值的核心指标上计算标准化绝对差 ``|cur - case| / scale``；
    - 单指标标准化距离截断上限为 ``5.0``，防止单个极端离群指标（如暴涨停或异常换手）淹没整体形态相似度；
    - 加权平均距离经 ``1 / (1 + mean_dist)`` 映射至 ``(0, 1]``，数值越接近 1.0 表示客观量价结构越相似。

    返回：``(相似度分数, 参与加权计算的特征数, 逐项差值明细列表)``。
    """
    cur_map = _flatten_numeric_features(current_features)
    case_map = _flatten_numeric_features(case_features)

    weighted_dist = 0.0
    weight_sum = 0.0
    matched = 0
    diffs: list[dict[str, Any]] = []

    for key, label, unit, scale, weight in _COMPARE_METRICS:
        cv = cur_map.get(key)
        kv = case_map.get(key)
        if cv is None or kv is None:
            continue
        diff = round(cv - kv, 4)
        # 仅 weight > 0 的尺度无关相对指标参与跨股距离累计（如 close 的权重为 0.0）
        if weight > 0 and scale > 0:
            norm_d = min(abs(cv - kv) / scale, 5.0)
            weighted_dist += norm_d * weight
            weight_sum += weight
            matched += 1
        diffs.append(
            {
                "metric": key,
                "label": label,
                "unit": unit,
                "current": round(cv, 4),
                "case": round(kv, 4),
                "diff": diff,
            }
        )

    if weight_sum <= 0:
        return 0.0, 0, diffs
    mean_dist = weighted_dist / weight_sum
    similarity = round(1.0 / (1.0 + mean_dist), 4)
    return similarity, matched, diffs


def build_case_comparison(
    current_snapshot: Mapping[str, Any],
    case_record: CaseKnowledgeRecord | Mapping[str, Any],
) -> dict[str, Any]:
    """生成当前标的与历史经典案例的确定性原值对比表（严格与 AI 点评分离）。

    返回内容包括：
    - ``similarity`` / ``matched_features``: 归一化特征相似度及匹配维度数；
    - ``case_summary``: 历史案例元信息、固定格式结构化复盘文案与冻结截图路径；
    - ``raw_diff_table`` / ``raw_markdown_table``: 客观指标原值及绝对/百分比差值对照；
    - ``pa_comparison``: 裸 K 关键价格行为状态（回调状态、铁丝网震荡、高潮 K 线）并排对照。
    """
    case_dict = case_record.to_dict() if isinstance(case_record, CaseKnowledgeRecord) else dict(case_record)
    case_snap = case_dict.get("feature_snapshot") or {}

    cur_map = _flatten_numeric_features(current_snapshot)
    case_map = _flatten_numeric_features(case_snap)
    similarity, matched_features, _ = compute_feature_similarity(current_snapshot, case_snap)

    raw_diff_table: list[dict[str, Any]] = []
    md_lines = [
        "| 指标 | 当前标的 | 历史案例 | 差值 (当前-案例) |",
        "| :--- | ---: | ---: | ---: |",
    ]
    for key, label, unit, _scale, _weight in _COMPARE_METRICS:
        cv = cur_map.get(key)
        kv = case_map.get(key)
        if cv is None and kv is None:
            continue
        diff = round(cv - kv, 4) if (cv is not None and kv is not None) else None
        diff_pct = (
            round((cv - kv) / abs(kv) * 100.0, 2)
            if (cv is not None and kv is not None and abs(kv) > 1e-9)
            else None
        )
        raw_diff_table.append(
            {
                "metric": key,
                "label": label,
                "unit": unit,
                "current": round(cv, 4) if cv is not None else None,
                "case": round(kv, 4) if kv is not None else None,
                "diff": diff,
                "diff_pct": diff_pct,
            }
        )
        c_str = f"{cv:.2f}{unit}" if cv is not None else "N/A"
        k_str = f"{kv:.2f}{unit}" if kv is not None else "N/A"
        d_str = f"{diff:+.2f}{unit}" if diff is not None else "N/A"
        md_lines.append(f"| {label} | {c_str} | {k_str} | {d_str} |")

    # 并排汇总当前标的与历史冻结案例的关键裸 K（Price Action）结构状态
    cur_pa = current_snapshot.get("pa_features") or {}
    case_pa = case_snap.get("pa_features") or {}
    pa_comparison = {
        "current_pullback_state": cur_pa.get("pullback_state", "NONE"),
        "case_pullback_state": case_pa.get("pullback_state", "NONE"),
        "current_is_barbwire": bool(cur_pa.get("is_barbwire", False)),
        "case_is_barbwire": bool(case_pa.get("is_barbwire", False)),
        "current_is_climax_bar": bool(cur_pa.get("is_climax_bar", False)),
        "case_is_climax_bar": bool(case_pa.get("is_climax_bar", False)),
    }

    return {
        "similarity": similarity,
        "matched_features": matched_features,
        "case_summary": {
            "id": case_dict.get("id"),
            "code": case_dict.get("code"),
            "exchange": case_dict.get("exchange"),
            "full_code": case_dict.get("full_code") or f"{case_dict.get('code')}.{case_dict.get('exchange')}",
            "name": case_dict.get("name"),
            "title": case_dict.get("title"),
            "outcome_tag": case_dict.get("outcome_tag"),
            "timeframe": case_dict.get("timeframe"),
            "start_date": case_dict.get("start_date"),
            "end_date": case_dict.get("end_date"),
            "tags": list(case_dict.get("tags") or []),
            "template_version": case_dict.get("template_version"),
            "structured_content": dict(case_dict.get("structured_content") or {}),
            "chart_image_path": case_dict.get("chart_image_path", ""),
        },
        "raw_diff_table": raw_diff_table,
        "pa_comparison": pa_comparison,
        "raw_markdown_table": "\n".join(md_lines),
    }


class CaseService:
    """个人经典复盘案例知识库服务（固定模板校验 + 特征与暗色截图冻结 + 相似度匹配与原值对比）。"""

    def __init__(
        self,
        repo: BigBRepository,
        reader: PointInTimeReader | None = None,
        *,
        chart_renderer: ChartRendererFn = render_pro_chart_png,
        workspace_dir: str | Path | None = None,
    ) -> None:
        """初始化案例知识库服务，注入 PG 仓储、只读行情读取器、暗色图表渲染器与工作区目录。"""
        self.repo = repo
        self.reader = reader
        self.chart_renderer = chart_renderer
        self.workspace_dir = Path(workspace_dir) if workspace_dir is not None else None

    def _case_charts_dir(self) -> Path | None:
        """获取并自动创建冻结案例截图目录（``workspace/case_charts``）；未配置工作区时返回 ``None``。"""
        if self.workspace_dir is None:
            return None
        d = self.workspace_dir / "case_charts"
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _load_interval_bars(
        self,
        code: str,
        exchange: str,
        start_date: str,
        end_date: str,
        timeframe: str,
    ) -> list[dict[str, Any]]:
        """通过 ``PointInTimeReader`` 严格按 ``end_date`` 截断加载案例区间 K 线并重采样为动态前复权序列。

        说明：
        - 仅支持日线及以上周期（日/周/月等），分钟级周期由调用方直接传入 ``bars``；
        - 向前额外拉取 75 自然日预热数据，确保案例起点处的 BOLL(20)/EMA20/ATR14/ret_20d 无冷启动空值；
        - 按 ``end_date`` 截止动态计算前复权（``adj="qfq"``），确保快照价格与截止日真实盘口一致且不漂移。
        """
        if self.reader is None:
            return []
        parsed = parse_timeframe(timeframe)
        if parsed.is_intraday:
            return []
        # 额外回看 75 自然日（约 50+ 交易日）确保 BOLL(20)/EMA20/ATR14/ret_20d 预热充分
        start_dt = datetime.strptime(start_date, "%Y%m%d").date()
        warmup_start = (start_dt - timedelta(days=75)).strftime("%Y%m%d")
        try:
            bars_pl = self.reader.load_bars_up_to(
                as_of_date=end_date,
                start_date=warmup_start,
                symbols=[(code, exchange)],
                adj="hfq",
                columns=["code", "exchange", "trade_date", "open", "high", "low", "close", "pre_close", "vol", "amount_yuan", "adj_factor"],
            )
        except FileNotFoundError:
            return []
        if bars_pl.is_empty():
            return []

        try:
            db_pl = self.reader.load_daily_basic_up_to(
                as_of_date=end_date,
                start_date=warmup_start,
                symbols=[(code, exchange)],
                columns=["code", "exchange", "trade_date", "turnover_rate", "turnover_rate_f", "float_share", "free_share"],
            )
            merged = bars_pl.join(db_pl, on=["code", "exchange", "trade_date"], how="left").sort("trade_date")
        except FileNotFoundError:
            merged = bars_pl.sort("trade_date")

        return resample_daily_bars(merged.to_dicts(), tf=parsed.canonical, adj="qfq")

    def _load_market_sentiment(self, end_date: str) -> dict[str, Any] | None:
        """读取案例截止日的大盘情绪快照（表缺失或读取异常时静默返回 ``None``，不阻断入库）。"""
        if self.reader is None:
            return None
        try:
            df = self.reader.load_optional_table_up_to("market_sentiment", as_of_date=end_date, start_date=end_date)
            if df is not None and not df.is_empty():
                return dict(df.to_dicts()[-1])
        except Exception:
            pass
        return None

    def save_case(
        self,
        payload: Mapping[str, Any],
        *,
        bars: Sequence[Mapping[str, Any]] | None = None,
        instances: Sequence[IndicatorInstance | Mapping[str, Any]] | None = None,
        market_sentiment: Mapping[str, Any] | None = None,
        render_chart: bool = True,
    ) -> CaseKnowledgeRecord:
        """校验模板结构、自动冻结区间客观特征与暗色 K 线截图并写入案例库。

        完整入库流水线：
        1. 规范化联合主键 ``(code, exchange)``，校验区间日期、标题、结果标签、周期与 ``v1`` 结构化文案；
        2. 从股票静态维表自动补全名称、申万行业与地域信息；
        3. 若调用方未显式提供 ``feature_snapshot``，则基于区间 K 线确定性冻结指标、裸 K 与情绪快照；
        4. 先写入 PG 取得自增 ``case.id``，随后渲染冻结高清暗色 PNG 截图到 ``workspace/case_charts/<id>.png``
           并回写路径（截图失败仅记录告警并降级，不影响案例主数据落盘）。
        """
        sym = SymbolNormalizer.normalize(
            str(payload.get("code") or payload.get("full_code") or ""),
            exchange=str(payload["exchange"]) if payload.get("exchange") else None,
            asset_type="stock",
        )
        start_ymd = validate_date_ymd(str(payload.get("start_date") or ""), "start_date")
        end_ymd = validate_date_ymd(str(payload.get("end_date") or ""), "end_date")
        if start_ymd > end_ymd:
            raise ValueError(f"start_date ({start_ymd}) must be <= end_date ({end_ymd})")

        title = str(payload.get("title") or "").strip()
        if not title:
            raise ValueError("case title must not be empty")

        outcome_tag = str(payload.get("outcome_tag") or "other").strip().lower()
        if outcome_tag not in VALID_OUTCOME_TAGS:
            raise ValueError(f"invalid outcome_tag {outcome_tag!r}; expected one of {sorted(VALID_OUTCOME_TAGS)}")

        timeframe = parse_timeframe(str(payload.get("timeframe") or "1D")).canonical
        template_version = str(payload.get("template_version") or DEFAULT_TEMPLATE_VERSION).strip()
        structured = validate_structured_content(
            payload.get("structured_content") or {},
            template_version=template_version,
        )

        # 自动补全维表信息（调用方显式传值优先，否则回退至 stock_dim 静态元信息）
        dim = self.repo.get_stock_dim(sym.code, sym.exchange)
        name = str(payload.get("name") or (dim.name if dim else sym.full_code))
        industry = str(payload.get("industry") or (dim.industry if dim else ""))
        area = str(payload.get("area") or (dim.area if dim else ""))
        tags = [str(t).strip() for t in (payload.get("tags") or []) if str(t).strip()]

        # 冻结客观特征快照（支持外部预计算透传，或基于区间 K 线确定性自动提取）
        active_bars = list(bars) if bars is not None else self._load_interval_bars(
            sym.code, sym.exchange, start_ymd, end_ymd, timeframe
        )
        ind_result: dict[str, Any] | None = None
        pa_report: PAFeaturesReport | None = None
        if payload.get("feature_snapshot"):
            feature_snapshot = dict(payload["feature_snapshot"])
        elif active_bars:
            ind_list = list(instances) if instances is not None else [
                *DEFAULT_DUAL_BOLL_INSTANCES,
                IndicatorInstance("bbw_20", "BBW", {"length": 20, "mult": 2.0}),
                IndicatorInstance("hv_20", "HV", {"length": 20}),
            ]
            ind_result = compute_indicators(active_bars, ind_list)
            pa_report = compute_pa_features(active_bars)
            sent = market_sentiment if market_sentiment is not None else self._load_market_sentiment(end_ymd)
            feature_snapshot = extract_feature_snapshot(
                active_bars,
                indicator_result=ind_result,
                pa_report=pa_report,
                market_sentiment=sent,
            )
        else:
            feature_snapshot = {"bar_count": 0}

        rec = self.repo.create_case(
            {
                "code": sym.code,
                "exchange": sym.exchange,
                "name": name,
                "industry": industry,
                "area": area,
                "timeframe": timeframe,
                "start_date": start_ymd,
                "end_date": end_ymd,
                "title": title,
                "outcome_tag": outcome_tag,
                "tags": tags,
                "template_version": template_version,
                "structured_content": structured,
                "feature_snapshot": feature_snapshot,
                "chart_image_path": str(payload.get("chart_image_path") or ""),
            }
        )

        # 冻结区间高清暗色 PNG 截图到 workspace/case_charts/<case_id>.png（仅在尚未指定外部图路径时执行）
        charts_dir = self._case_charts_dir()
        if render_chart and active_bars and charts_dir is not None and not rec.chart_image_path:
            out_png = charts_dir / f"{rec.id}.png"
            try:
                if ind_result is None:
                    ind_result = compute_indicators(active_bars, instances or DEFAULT_DUAL_BOLL_INSTANCES)
                if pa_report is None:
                    pa_report = compute_pa_features(active_bars)
                self.chart_renderer(
                    active_bars,
                    code=sym.code,
                    exchange=sym.exchange,
                    name=name,
                    timeframe=timeframe,
                    indicator_result=ind_result,
                    pa_features=pa_report,
                    output_path=out_png,
                )
                rec = self.repo.patch_case(rec.id, {"chart_image_path": str(out_png)})
            except Exception as exc:
                logger.warning(f"案例 {rec.id} 冻结截图跳过: {exc}")

        return rec

    def get_case(self, case_id: int) -> CaseKnowledgeRecord | None:
        """按主键 ID 查询单条复盘案例记录，不存在时返回 ``None``。"""
        return self.repo.get_case(case_id)

    def list_cases(
        self,
        *,
        code: str | None = None,
        exchange: str | None = None,
        tag: str | None = None,
        outcome_tag: str | None = None,
        industry: str | None = None,
        limit: int = 50,
    ) -> list[CaseKnowledgeRecord]:
        """按证券代码、标签、结果分类或申万行业多维筛选历史案例列表。"""
        return self.repo.list_cases(
            code=code,
            exchange=exchange,
            tag=tag,
            outcome_tag=outcome_tag,
            industry=industry,
            limit=limit,
        )

    def patch_case(self, case_id: int, patch: Mapping[str, Any]) -> CaseKnowledgeRecord:
        """局部更新已有案例；若修改了 ``structured_content`` 或 ``outcome_tag``，强制重走模板与枚举校验。"""
        existing = self.repo.get_case(case_id)
        if existing is None:
            raise KeyError(f"case not found: {case_id}")
        clean = dict(patch)
        if "structured_content" in clean:
            ver = str(clean.get("template_version") or existing.template_version or DEFAULT_TEMPLATE_VERSION)
            clean["structured_content"] = validate_structured_content(clean["structured_content"], template_version=ver)
        if "outcome_tag" in clean:
            ot = str(clean["outcome_tag"]).strip().lower()
            if ot not in VALID_OUTCOME_TAGS:
                raise ValueError(f"invalid outcome_tag: {ot!r}")
            clean["outcome_tag"] = ot
        return self.repo.patch_case(case_id, clean)

    def delete_case(self, case_id: int) -> bool:
        """按主键 ID 删除案例记录，返回是否实际删除成功。"""
        return self.repo.delete_case(case_id)

    def match_similar_cases(
        self,
        current_features: Mapping[str, Any],
        *,
        top_k: int = 3,
        outcome_tag: str | None = None,
        industry: str | None = None,
        tag: str | None = None,
    ) -> list[dict[str, Any]]:
        """按客观特征归一化相似度匹配最接近的历史正反面经典案例。

        按条件预筛最多 500 条候选案例，逐一计算与当前特征快照的确定性相似度，
        最终按相似度降序（并列按案例 ID 升序确保稳定排序）截取前 ``top_k`` 条返回。
        """
        candidates = self.repo.list_cases(
            tag=tag,
            outcome_tag=outcome_tag,
            industry=industry,
            limit=500,
        )
        scored: list[dict[str, Any]] = []
        for rec in candidates:
            sim, matched, diffs = compute_feature_similarity(current_features, rec.feature_snapshot)
            scored.append(
                {
                    "case": rec.to_dict(),
                    "similarity": sim,
                    "matched_features": matched,
                    "feature_diffs": diffs,
                }
            )
        scored.sort(key=lambda item: (-float(item["similarity"]), int(item["case"]["id"])))
        return scored[: max(1, int(top_k))]

    def compare_with_case(
        self,
        current_snapshot: Mapping[str, Any],
        case_id: int,
    ) -> dict[str, Any]:
        """读取指定历史案例并与当前标的快照执行确定性冻结原值对比；案例不存在时抛出 ``KeyError``。"""
        rec = self.repo.get_case(case_id)
        if rec is None:
            raise KeyError(f"case not found: {case_id}")
        return build_case_comparison(current_snapshot, rec)
