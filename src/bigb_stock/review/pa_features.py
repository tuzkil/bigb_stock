"""Al Brooks 可观察裸 K 价格行为（Price Action）严格因果特征提取模块。

本模块属于盘后复盘与图表面板的客观特征计算层，核心设计原则包括：
1. **严格因果（Zero-Lookahead）铁律**：第 `i` 根 K 线的全部形态指标、均线/波幅、
   铁丝网、高潮 K 与 H1/H2/L1/L2 回踩计数，以及在 `confirmed_at == i` 确认的波段点，
   均只依赖历史切片 `0..i`，彻底杜绝回测与复盘中的未来函数泄漏；
2. **A 股特色量价透传**：将日振幅 `amplitude_pct` 与双换手率（名义 `turnover_rate` /
   自由流通 `turnover_rate_f`）一并写入逐 K 特征，辅助识别主力真实换手与筹码结构；
3. **双端复用输出**：产出结构化逐 K 明细（供 AI 复盘提示词作为不可篡改原值引用）、
   K 线图叠加标注（`markers`）及基于已确认波段的 1x 测量移动磁体（`measured_move_magnets`）。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class PAFeaturesReport:
    """严格因果（零前视）Al Brooks 可观察价格行为特征汇总报告。

    Attributes:
        bar_count: 输入 K 线总根数。
        latest: 最新一根（末日）K 线的完整价格行为特征字典；空序列时为空字典。
        per_bar: 逐根 K 线的因果特征字典列表，与输入序列一一对应。
        swing_highs: 已完成右侧延迟确认的波段高点列表（含 `index`、`confirmed_at`、`time`、`price`）。
        swing_lows: 已完成右侧延迟确认的波段低点列表（字段同上）。
        measured_move_magnets: 基于最新 EMA 与已确认波段极值推导的价格磁体（含 1x 测量目标与中轴）。
        markers: 可直接叠加在图表上的离散事件标注（H1/H2/L1/L2、高潮 `CLX+`/`CLX-`、铁丝网 `BW`）。
    """

    bar_count: int
    latest: dict[str, Any]
    per_bar: list[dict[str, Any]]
    swing_highs: list[dict[str, Any]]
    swing_lows: list[dict[str, Any]]
    measured_move_magnets: list[dict[str, Any]]
    markers: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        """转换为普通嵌套字典，便于 JSON 序列化与提示词摘要拼装。"""
        return asdict(self)


def _bar_time(bar: dict[str, Any], idx: int) -> str:
    """兼容日线与分钟线多种时间键名，提取单根 K 线的标准化时间标签；缺失时回退序号。"""
    for key in ("timestamp", "trade_date", "date", "time"):
        val = bar.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return str(idx)


def _overlap_ratio(hi_a: float, lo_a: float, hi_b: float, lo_b: float) -> float:
    """计算两根 K 线价格区间的重叠率（重叠长度 / 较短一根的振幅，范围 `0.0 ~ 1.0`）。

    用于铁丝网（Barbwire）横盘密集成交区识别；对一字板或高低相等的零振幅 K 线做退化保护：
    只要其价位落入另一根 K 线高低范围内即视为 100% 重叠。
    """
    span_a = max(hi_a - lo_a, 0.0)
    span_b = max(hi_b - lo_b, 0.0)
    denom = min(span_a, span_b)
    if denom <= 1e-12:
        # 零振幅平盘 K 线（如一字涨跌停或极端十字星）落入邻近 K 线区间内即计为完全重叠
        mid = hi_a if span_a <= 1e-12 else hi_b
        other_lo, other_hi = (lo_b, hi_b) if span_a <= 1e-12 else (lo_a, hi_a)
        return 1.0 if (other_lo <= mid <= other_hi) else 0.0
    ov = max(0.0, min(hi_a, hi_b) - max(lo_a, lo_b))
    return ov / denom


def compute_pa_features(
    bars: Sequence[dict[str, Any]],
    *,
    ema_period: int = 20,
    atr_period: int = 14,
    pivot_left: int = 3,
    pivot_right: int = 2,
    barbwire_overlap_min: float = 0.50,
    climax_atr_mult: float = 2.0,
) -> PAFeaturesReport:
    """在 OHLCV + 振幅/双换手序列上计算严格因果的 Al Brooks 可观察价格行为特征。

    零未来函数保证（Zero-Lookahead Guarantee）：
    索引 `i` 处的全部逐 K 特征值，以及确认时刻满足 `confirm_idx <= i` 的所有波段高低点，
    均严格仅由 `bars[0..i]` 推导，绝不引用任何 `j > i` 的未来数据。

    Args:
        bars: 按时间升序排列的 K 线字典序列（需含 `open`/`high`/`low`/`close`，
            可选 `amplitude_pct`、`turnover_rate`、`turnover_rate_f`）。
        ema_period: 趋势中轴 EMA 周期，默认 `20`。
        atr_period: 滑动平均真实波幅 ATR 周期，默认 `14`。
        pivot_left: 确认波段高低点所需的左侧比较根数，默认 `3`。
        pivot_right: 确认波段高低点所需的右侧延迟确认根数，默认 `2`。
        barbwire_overlap_min: 铁丝网相邻 K 线最小重叠率阈值，默认 `0.50`。
        climax_atr_mult: 高潮 K 线全振幅相对前一日 ATR 的最小倍数阈值，默认 `2.0`。

    Returns:
        包含逐 K 因果特征、已确认波段点、磁体目标与图表标注的 `PAFeaturesReport`。
    """
    n = len(bars)
    if n == 0:
        return PAFeaturesReport(
            bar_count=0,
            latest={},
            per_bar=[],
            swing_highs=[],
            swing_lows=[],
            measured_move_magnets=[],
            markers=[],
        )

    opens = [float(b.get("open", 0.0)) for b in bars]
    highs = [float(b.get("high", 0.0)) for b in bars]
    lows = [float(b.get("low", 0.0)) for b in bars]
    closes = [float(b.get("close", 0.0)) for b in bars]
    times = [_bar_time(b, i) for i, b in enumerate(bars)]

    alpha = 2.0 / (max(1, ema_period) + 1.0)
    ema_vals: list[float] = []
    tr_vals: list[float] = []
    atr_vals: list[float] = []

    per_bar: list[dict[str, Any]] = []
    markers: list[dict[str, Any]] = []
    swing_highs: list[dict[str, Any]] = []
    swing_lows: list[dict[str, Any]] = []

    # 连续状态计数器：EMA20 悬空缺口 K 连续天数（正=上方，负=下方）与铁丝网持续天数
    ema_gap_streak = 0
    barbwire_streak = 0

    # 严格因果 H1/H2（多头回调）与 L1/L2（空头反弹）计数状态机变量
    in_bull_pullback = False
    bull_pullback_origin_high = highs[0]
    h_count = 0

    in_bear_pullback = False
    bear_pullback_origin_low = lows[0]
    l_count = 0

    for i in range(n):
        # 1. 单根 K 线几何特征：实体比、上下影线比、收盘在全振幅中的相对位置与十字星判定
        o, h, lo, c = opens[i], highs[i], lows[i], closes[i]
        rng = max(h - lo, 0.0)
        body = abs(c - o)
        if rng > 1e-12:
            body_ratio = body / rng
            upper_shadow_ratio = max(h - max(o, c), 0.0) / rng
            lower_shadow_ratio = max(min(o, c) - lo, 0.0) / rng
            close_pos = (c - lo) / rng
        else:
            # 一字板或无波动平盘 K 线做除零保护，收盘位置取中点 0.5
            body_ratio = 0.0
            upper_shadow_ratio = 0.0
            lower_shadow_ratio = 0.0
            close_pos = 0.5
        # 实体占比 <= 25% 或零振幅平盘均记为十字星（Doji），用于铁丝网及犹豫结构识别
        is_doji = (rng <= 1e-12) or (body_ratio <= 0.25)

        # 2. 因果递推 EMA20（仅依赖历史值 ema_vals[i - 1] 与当前收盘价）
        ema = c if i == 0 else (alpha * c + (1.0 - alpha) * ema_vals[i - 1])
        ema_vals.append(ema)

        # 3. 因果真实波幅 TR 与前向滑动窗口 ATR14（初期窗口不足 atr_period 时按已有根数均摊）
        if i == 0:
            tr = rng
        else:
            pc = closes[i - 1]
            tr = max(h - lo, abs(h - pc), abs(lo - pc))
        tr_vals.append(tr)
        win_start = max(0, i - atr_period + 1)
        atr = sum(tr_vals[win_start : i + 1]) / (i - win_start + 1)
        atr_vals.append(atr)

        # 4. 因果 EMA20 Gap Bar：整根 K 线（含上下影线）完全脱离均线一侧，表征强单边惯性
        if lo > ema:
            ema_gap_side: str | None = "above"
            ema_gap_streak = ema_gap_streak + 1 if ema_gap_streak > 0 else 1
        elif h < ema:
            ema_gap_side = "below"
            ema_gap_streak = ema_gap_streak - 1 if ema_gap_streak < 0 else -1
        else:
            ema_gap_side = None
            ema_gap_streak = 0

        # 5. 因果铁丝网（Barbwire）识别：近 3 根 [i-2, i-1, i] 高度重叠 + 含十字星 + 存在三方共同价格交集
        is_barbwire = False
        if i >= 2:
            ov1 = _overlap_ratio(highs[i - 2], lows[i - 2], highs[i - 1], lows[i - 1])
            ov2 = _overlap_ratio(highs[i - 1], lows[i - 1], h, lo)
            has_doji = (
                is_doji
                or bool(per_bar[i - 1]["is_doji"])
                or bool(per_bar[i - 2]["is_doji"])
            )
            cluster_overlap = min(highs[i - 2], highs[i - 1], h) >= max(lows[i - 2], lows[i - 1], lo)
            if ov1 >= barbwire_overlap_min and ov2 >= barbwire_overlap_min and has_doji and cluster_overlap:
                is_barbwire = True
        barbwire_streak = barbwire_streak + 1 if is_barbwire else 0

        # 6. 因果高潮 K（Climax Bar）：刻意以前一日 ATR 为基准，防止当日巨幅波动抬高分母导致漏判；
        #    同时要求实体占比 >= 60%，排除单纯长影线洗盘 K 线
        ref_atr = atr_vals[i - 1] if i > 0 else atr
        is_climax_bar = bool(
            i >= 3
            and ref_atr > 1e-12
            and rng >= climax_atr_mult * ref_atr
            and body_ratio >= 0.60
        )
        climax_direction: str | None = None
        if is_climax_bar:
            climax_direction = "bull" if c >= o else "bear"

        # 7. 因果 H1/H2（多头趋势回踩买点）与 L1/L2（空头趋势反弹卖点）状态机
        pullback_state = "NONE"
        if i > 0:
            # 多头语境（当前或前一根收盘站上 EMA20）下的回调计数：先出现低点下移/阴线进入回调，
            # 随后每出现一次上破前一根高点即累加 H1/H2；若创回调前新高则视为趋势重启并清零计数
            if c >= ema or closes[i - 1] >= ema_vals[i - 1]:
                if h > bull_pullback_origin_high and not in_bull_pullback:
                    bull_pullback_origin_high = h
                if lows[i] < lows[i - 1] or c < o:
                    if not in_bull_pullback:
                        bull_pullback_origin_high = max(highs[max(0, i - 3) : i])
                    in_bull_pullback = True
                if in_bull_pullback and h > highs[i - 1]:
                    h_count += 1
                    if h_count == 1:
                        pullback_state = "H1"
                    elif h_count == 2:
                        pullback_state = "H2"
                    if h >= bull_pullback_origin_high:
                        in_bull_pullback = False
                        h_count = 0
                        bull_pullback_origin_high = h
            else:
                in_bull_pullback = False
                h_count = 0

            # 空头语境（当前或前一根收盘位于 EMA20 下方）下的反弹计数：对称记录 L1/L2，
            # 若在均线穿插日已记为 H1/H2，则保持多头优先不覆盖 pullback_state
            if c < ema or closes[i - 1] < ema_vals[i - 1]:
                if lo < bear_pullback_origin_low and not in_bear_pullback:
                    bear_pullback_origin_low = lo
                if highs[i] > highs[i - 1] or c > o:
                    if not in_bear_pullback:
                        bear_pullback_origin_low = min(lows[max(0, i - 3) : i])
                    in_bear_pullback = True
                if in_bear_pullback and lo < lows[i - 1]:
                    l_count += 1
                    if pullback_state == "NONE":
                        if l_count == 1:
                            pullback_state = "L1"
                        elif l_count == 2:
                            pullback_state = "L2"
                    if lo <= bear_pullback_origin_low:
                        in_bear_pullback = False
                        l_count = 0
                        bear_pullback_origin_low = lo
            else:
                in_bear_pullback = False
                l_count = 0

        # 8. 严格因果波段点延迟确认：候选中枢 p 必须等到右侧 pivot_right 根走完（即当前 i == p + pivot_right）
        #    才确认成立，显式记录 confirmed_at=i 杜绝任何未来函数泄漏
        p = i - pivot_right
        if p >= pivot_left:
            left_h = highs[p - pivot_left : p]
            right_h = highs[p + 1 : i + 1]
            if highs[p] >= max(left_h) and highs[p] > max(right_h):
                swing_highs.append(
                    {
                        "index": p,
                        "confirmed_at": i,
                        "time": times[p],
                        "price": round(highs[p], 4),
                    }
                )
            left_l = lows[p - pivot_left : p]
            right_l = lows[p + 1 : i + 1]
            if lows[p] <= min(left_l) and lows[p] < min(right_l):
                swing_lows.append(
                    {
                        "index": p,
                        "confirmed_at": i,
                        "time": times[p],
                        "price": round(lows[p], 4),
                    }
                )

        # 透传 A 股日振幅与名义/自由流通双换手率原值，供复盘 SOP 结合筹码结构综合研判
        amp = bars[i].get("amplitude_pct")
        tr_nom = bars[i].get("turnover_rate")
        tr_free = bars[i].get("turnover_rate_f")
        row = {
            "index": i,
            "time": times[i],
            "open": round(o, 4),
            "high": round(h, 4),
            "low": round(lo, 4),
            "close": round(c, 4),
            "body_ratio": round(body_ratio, 4),
            "upper_shadow_ratio": round(upper_shadow_ratio, 4),
            "lower_shadow_ratio": round(lower_shadow_ratio, 4),
            "close_pos": round(close_pos, 4),
            "is_doji": is_doji,
            "ema20": round(ema, 4),
            "atr14": round(atr, 4),
            "ema20_gap_side": ema_gap_side,
            "ema20_gap_streak": ema_gap_streak,
            "is_barbwire": is_barbwire,
            "barbwire_streak": barbwire_streak,
            "is_climax_bar": is_climax_bar,
            "climax_direction": climax_direction,
            "pullback_state": pullback_state,
            "h_count": h_count,
            "l_count": l_count,
            "amplitude_pct": round(float(amp), 4) if amp is not None else None,
            "turnover_rate": round(float(tr_nom), 4) if tr_nom is not None else None,
            "turnover_rate_f": round(float(tr_free), 4) if tr_free is not None else None,
        }
        per_bar.append(row)

        # 生成轻量图表离散事件标注：铁丝网仅在首根触发（streak==1）时打标，避免震荡区间满屏重叠
        if pullback_state in {"H1", "H2", "L1", "L2"}:
            markers.append(
                {
                    "index": i,
                    "time": times[i],
                    "label": pullback_state,
                    "position": "belowBar" if pullback_state.startswith("H") else "aboveBar",
                    "price": round(lo if pullback_state.startswith("H") else h, 4),
                    "kind": "pullback",
                }
            )
        if is_climax_bar:
            markers.append(
                {
                    "index": i,
                    "time": times[i],
                    "label": "CLX+" if climax_direction == "bull" else "CLX-",
                    "position": "aboveBar" if climax_direction == "bull" else "belowBar",
                    "price": round(h if climax_direction == "bull" else lo, 4),
                    "kind": "climax",
                }
            )
        if is_barbwire and barbwire_streak == 1:
            markers.append(
                {
                    "index": i,
                    "time": times[i],
                    "label": "BW",
                    "position": "aboveBar",
                    "price": round(h, 4),
                    "kind": "barbwire",
                }
            )

    # 9. 推导价格磁体与 1x 测量移动（Measured Move）目标：严格仅使用已完成因果确认的最近波段高低点与末日 EMA
    magnets: list[dict[str, Any]] = [
        {"label": f"EMA{ema_period}", "price": round(ema_vals[-1], 4), "kind": "ema"}
    ]
    if swing_highs:
        magnets.append(
            {
                "label": "LastSwingHigh",
                "price": swing_highs[-1]["price"],
                "kind": "resistance",
            }
        )
    if swing_lows:
        magnets.append(
            {
                "label": "LastSwingLow",
                "price": swing_lows[-1]["price"],
                "kind": "support",
            }
        )
    if swing_highs and swing_lows:
        sh = float(swing_highs[-1]["price"])
        sl = float(swing_lows[-1]["price"])
        if sh > sl:
            leg = sh - sl
            magnets.extend(
                [
                    {"label": "MM_Up_1x", "price": round(sh + leg, 4), "kind": "measured_move_up"},
                    {
                        # 向下 1x 测量目标钳位至 0.01，避免深幅震荡股推导出非正价格
                        "label": "MM_Down_1x",
                        "price": round(max(sl - leg, 0.01), 4),
                        "kind": "measured_move_down",
                    },
                    {"label": "Range_Mid", "price": round((sh + sl) / 2.0, 4), "kind": "midpoint"},
                ]
            )

    return PAFeaturesReport(
        bar_count=n,
        latest=dict(per_bar[-1]),
        per_bar=per_bar,
        swing_highs=swing_highs,
        swing_lows=swing_lows,
        measured_move_magnets=magnets,
        markers=markers,
    )
