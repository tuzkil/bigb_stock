"""服务端暗色专业 K 线 PNG 渲染器。

所属层级：
    指标与视觉产出层（``bigb_stock.indicators``），用于复盘报告配图、微信/通知附图及 CLI 离线导出。

核心工程与视觉设计：
    1. **线程安全无头渲染**：直接使用 Matplotlib 面向对象 API（``Figure`` + ``FigureCanvasAgg``），
       避免全局 ``pyplot`` 状态机在 FastAPI/多线程环境下相互串画或内存泄漏。
    2. **TradingView 暗色终端美学**：深色底板配合 A 股红涨绿跌配色；通过等距整数 X 轴消除周末与午休断层；
       跨平台探测并缓存中文字体，防止 Linux/NAS 容器中出现中文方块乱码。
    3. **多图层客观叠加**：主图支持双布林带透明通道、多条 MA/EMA、自选计划价位（买区色带、突破线、止损线）
       及裸 K 客观形态标注；副图支持成交量与最多 3 个动态指标面板；顶部标题栏纯展示原始客观数据（0% AI 参与）。
    4. **原子落盘**：写入临时文件后通过 ``os.replace`` 原子切换，确保消费端绝不读到半截损坏的 PNG。
"""

from __future__ import annotations

import io
import os
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

# TradingView 暗色专业终端配色（遵循 A 股红涨绿跌视觉规范）
_BG_COLOR = "#131722"
_GRID_COLOR = "#2a2e39"
_TEXT_COLOR = "#d1d4dc"
_MUTED_COLOR = "#787b86"
_UP_COLOR = "#ef5350"
_DOWN_COLOR = "#26a69a"
_BUY_ZONE_COLOR = "#2962ff"
_BREAKOUT_COLOR = "#00bcd4"
_STOP_LOSS_COLOR = "#ff5252"

# 未显式指定颜色的主图叠加指标轮换调色板
_OVERLAY_PALETTE: tuple[str, ...] = (
    "#2962ff",
    "#ff9800",
    "#ffd54f",
    "#e040fb",
    "#26c6da",
    "#ab47bc",
    "#66bb6a",
)

# 跨平台中文字体探测优先级：Linux/NAS 容器(Noto) -> macOS(PingFang/Hiragino) -> Windows(微软雅黑/黑体)
_CJK_FONT_CANDIDATES: tuple[str, ...] = (
    "Noto Sans CJK SC",
    "Noto Sans CJK JP",
    "Noto Sans SC",
    "PingFang SC",
    "Hiragino Sans GB",
    "Heiti TC",
    "STHeiti",
    "Microsoft YaHei",
    "SimHei",
    "Arial Unicode MS",
)

# PNG 文件头 8 字节魔数，用于校验最终图像字节流完整性
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
# 进程级字体探测缓存，避免每次出图重复扫描系统字体库
_DETECTED_FONT: str | None = None


def _pick_cjk_font() -> str:
    """探测系统中首个可用的中文字体并做进程级缓存；若均未安装则回退至 ``DejaVu Sans``。"""
    global _DETECTED_FONT
    if _DETECTED_FONT is not None:
        return _DETECTED_FONT
    try:
        from matplotlib import font_manager

        installed = {f.name for f in font_manager.fontManager.ttflist}
        for cand in _CJK_FONT_CANDIDATES:
            if cand in installed:
                _DETECTED_FONT = cand
                return _DETECTED_FONT
    except Exception:
        pass
    _DETECTED_FONT = "DejaVu Sans"
    return _DETECTED_FONT


def _to_float(val: Any) -> float | None:
    """将任意值安全转换为浮点数，对 ``None``、空串、``NaN`` 及非法类型返回 ``None``。"""
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if f != f else f
    except (TypeError, ValueError):
        return None


def _bar_label(bar: Mapping[str, Any], timeframe: str) -> str:
    """按周期格式化 X 轴刻度标签：分钟线展示 ``MM-DD HH:MM``，日线及以上展示 ``YY-MM-DD``。"""
    dt = str(bar.get("datetime") or "").strip()
    if dt and timeframe.endswith("m"):
        return dt[5:16] if len(dt) >= 16 else dt
    td = str(bar.get("trade_date") or dt).replace("-", "")
    if len(td) >= 8 and td[:8].isdigit():
        return f"{td[2:4]}-{td[4:6]}-{td[6:8]}"
    return td


def _write_bytes_atomic(path: Path, data: bytes) -> Path:
    """先写入同目录临时文件再 ``os.replace`` 原子替换目标路径，防止并发读到截断的 PNG 文件。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".chart.", suffix=".png.tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return path


def _slice_series(vals: Sequence[float | None], start_idx: int, n_bars: int) -> list[float | None]:
    """将指标/特征序列裁切对齐至当前视口 ``[start_idx : start_idx + n_bars]``；长度不足时右对齐并左侧补 ``None``。"""
    if len(vals) >= start_idx + n_bars:
        return list(vals[start_idx : start_idx + n_bars])
    if len(vals) == n_bars:
        return list(vals)
    # 兜底右对齐尾部（兼容调用方传入已预裁切或较短特征数组）
    if len(vals) > n_bars:
        return list(vals[-n_bars:])
    pad = [None] * (n_bars - len(vals))
    return pad + list(vals)


def render_pro_chart_png(
    bars: Sequence[Mapping[str, Any]],
    *,
    code: str,
    exchange: str,
    name: str = "",
    timeframe: str = "1D",
    indicator_result: Mapping[str, Any] | None = None,
    watch_item: Mapping[str, Any] | None = None,
    pa_features: Mapping[str, Any] | None = None,
    output_path: str | Path | None = None,
    max_bars: int = 120,
    figsize: tuple[float, float] = (12.0, 7.2),
    dpi: int = 130,
) -> bytes:
    """服务端 TradingView 暗色专业 K 线 PNG 渲染器（无头 OO Agg 后端，线程安全）。

    支持：
    - 任意颗粒度周期（1D/1W/1M/3D/8m 等无非交易时段断层）；
    - 多实例叠加指标（如双布林带 BOLL(20,1.0)+BOLL(20,2.0)、多条 MA/EMA）与副图面板（ATR%/HV/BBW/AMP/TR/TRF）；
    - 买区半透明色带、突破线、止损线与右侧价签；
    - 裸 K 客观特征标注（铁丝网区间、高潮柱、H1/H2 回调、波段高低点与等距目标）。

    Args:
        bars: 按时间升序排列的 K 线字典序列。
        code: 证券代码（如 ``"600519"``）。
        exchange: 交易所代码（如 ``"SH"``）。
        name: 证券中文简称（用于标题栏展示）。
        timeframe: 周期标签（如 ``"1D"``、``"8m"``），同时影响 X 轴刻度格式。
        indicator_result: ``compute_indicators`` 或 ``evaluate_dsl`` 返回的统一指标协议字典。
        watch_item: 可选自选计划项，提供买区上下沿、突破价与止损价水平线。
        pa_features: 可选裸 K 价格行为特征报告（支持对象 ``.to_dict()`` 或原始字典）。
        output_path: 可选输出 PNG 文件路径，提供时自动以原子方式落盘。
        max_bars: 视口最多展示的尾部 K 线根数（默认 120 根，兼顾清晰度与走势视野）。
        figsize: 基础画布尺寸 ``(宽, 高)`` 英寸；每增加一个副图自动加高 ``1.15`` 英寸。
        dpi: 输出清晰度（默认 130 DPI，适配手机端高清阅读与较低体积）。

    Returns:
        校验过 PNG 魔数的完整图像字节流。

    Raises:
        ValueError: 当 ``bars`` 为空时抛出。
        RuntimeError: 当渲染器产出的字节流未通过 PNG 头校验时抛出。
    """
    if not bars:
        raise ValueError("cannot render chart from empty bars")

    import matplotlib

    # 强制切换无头 Agg 后端，并使用面向对象 Figure/FigureCanvasAgg 避免 pyplot 全局状态竞争
    matplotlib.use("Agg")
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure
    from matplotlib.patches import Rectangle

    # 裁切尾部最新 max_bars 根 K 线作为绘制视口，记住起始偏移以同步裁切各指标序列
    total_bars = len(bars)
    n_show = min(max(1, int(max_bars)), total_bars)
    start_idx = total_bars - n_show
    view_bars = list(bars[start_idx:])

    # 仅保留 visible=True 的图层，副图最多展示 3 个以防画布纵向过度拉伸
    visible_overlays = [
        o for o in (indicator_result or {}).get("overlays", []) if o.get("visible", True)
    ]
    visible_panes = [
        p for p in (indicator_result or {}).get("panes", []) if p.get("visible", True)
    ][:3]

    # 配置中文字体及负号正常显示（unicode_minus=False 防止中文字体下负号显示为方块）
    font_name = _pick_cjk_font()
    matplotlib.rcParams["font.sans-serif"] = [font_name, "DejaVu Sans"]
    matplotlib.rcParams["axes.unicode_minus"] = False

    # 动态布局：主图(5.0) + 成交量(1.4) + N 个副图(各 1.5)，右侧预留 9% 边距放价签与右置 Y 轴
    n_sub = len(visible_panes)
    height_ratios = [5.0, 1.4] + [1.5] * n_sub
    fig_h = figsize[1] + 1.15 * n_sub
    fig = Figure(figsize=(figsize[0], fig_h), dpi=dpi, facecolor=_BG_COLOR)
    FigureCanvasAgg(fig)
    gs = fig.add_gridspec(
        nrows=2 + n_sub,
        ncols=1,
        height_ratios=height_ratios,
        hspace=0.08,
        left=0.05,
        right=0.91,
        top=0.90,
        bottom=0.08,
    )

    ax_main = fig.add_subplot(gs[0, 0], facecolor=_BG_COLOR)
    ax_vol = fig.add_subplot(gs[1, 0], sharex=ax_main, facecolor=_BG_COLOR)
    sub_axes = [
        fig.add_subplot(gs[2 + i, 0], sharex=ax_main, facecolor=_BG_COLOR)
        for i in range(n_sub)
    ]

    # 统一全部子图暗色网格、右置价格轴与极简边框风格
    all_axes = [ax_main, ax_vol, *sub_axes]
    for ax in all_axes:
        ax.set_facecolor(_BG_COLOR)
        ax.grid(True, color=_GRID_COLOR, linestyle=":", linewidth=0.6, alpha=0.8)
        ax.yaxis.tick_right()
        ax.tick_params(colors=_TEXT_COLOR, labelsize=8.5)
        for spine_name, spine in ax.spines.items():
            spine.set_color(_GRID_COLOR if spine_name in {"bottom", "right"} else _BG_COLOR)

    # 1. 绘制 K 线与成交量（使用等距整数索引 xs=0..n_show-1，天然消除休市/午休时间断层）
    xs = list(range(n_show))
    opens: list[float] = []
    highs: list[float] = []
    lows: list[float] = []
    closes: list[float] = []
    vols: list[float] = []

    candle_w = 0.62 if n_show <= 100 else 0.54
    for i, b in enumerate(view_bars):
        op = _to_float(b.get("open")) or 0.0
        hi = _to_float(b.get("high")) or op
        lo = _to_float(b.get("low")) or op
        cl = _to_float(b.get("close")) or op
        vol = _to_float(b.get("vol")) or 0.0
        opens.append(op)
        highs.append(hi)
        lows.append(lo)
        closes.append(cl)
        vols.append(vol)

        # 红涨绿跌：平盘（close == open）归为阳线配色
        color = _UP_COLOR if cl >= op else _DOWN_COLOR
        ax_main.vlines(i, lo, hi, color=color, linewidth=1.0, zorder=3)
        body_lo = min(op, cl)
        # 十字星/一字板设置极小实体兜底高度，防止矩形退化为 0 像素不可见
        body_h = max(abs(cl - op), max((hi - lo) * 0.015, 1e-4))
        rect = Rectangle(
            (i - candle_w / 2.0, body_lo),
            candle_w,
            body_h,
            facecolor=color,
            edgecolor=color,
            linewidth=0.6,
            zorder=4,
        )
        ax_main.add_patch(rect)
        ax_vol.bar(i, vol, width=candle_w, color=color, alpha=0.72, zorder=3)

    ax_vol.set_ylabel("VOL", color=_MUTED_COLOR, fontsize=8)
    ax_vol.yaxis.set_label_position("left")

    _LS_MAP = {"solid": "-", "dashed": "--", "dotted": ":", "-": "-", "--": "--", ":": ":", "-.": "-."}
    # 2. 绘制主图多实例叠加指标（双布林带 / 多均线）
    legend_parts: list[str] = []
    for idx, ov in enumerate(visible_overlays):
        style = ov.get("style") or {}
        color = str(style.get("color") or _OVERLAY_PALETTE[idx % len(_OVERLAY_PALETTE)])
        custom_colors = style.get("colors") if isinstance(style.get("colors"), Mapping) else {}
        lw = float(style.get("lineWidth") or style.get("line_width") or 1.15)
        raw_ls = str(style.get("lineStyle") or style.get("line_style") or "-").strip().lower()
        ls = _LS_MAP.get(raw_ls, "-")
        label = str(ov.get("label") or ov.get("instance_id") or "")
        series = ov.get("series") or {}
        tid = str(ov.get("template_id") or "").upper()

        if tid == "BOLL":
            # 布林带专属渲染：上下轨主线 + 中轨点线 + 低透明度通道背景填充（zorder=2 置于 K 线下方）
            up_s = _slice_series(series.get("upper", []), start_idx, n_show)
            mid_s = _slice_series(series.get("mid", []), start_idx, n_show)
            lo_s = _slice_series(series.get("lower", []), start_idx, n_show)
            valid_x = [i for i in xs if up_s[i] is not None and lo_s[i] is not None]
            if valid_x:
                up_y = [float(up_s[i]) for i in valid_x]
                mid_y = [float(mid_s[i]) for i in valid_x if mid_s[i] is not None]
                lo_y = [float(lo_s[i]) for i in valid_x]
                up_color = str(custom_colors.get("upper") or color)
                mid_color = str(custom_colors.get("mid") or color)
                lo_color = str(custom_colors.get("lower") or color)
                ax_main.plot(valid_x, up_y, color=up_color, linewidth=lw, linestyle=ls, alpha=0.88, zorder=5)
                ax_main.plot(valid_x, lo_y, color=lo_color, linewidth=lw, linestyle=ls, alpha=0.88, zorder=5)
                if len(mid_y) == len(valid_x):
                    ax_main.plot(valid_x, mid_y, color=mid_color, linewidth=lw * 0.85, linestyle=":", alpha=0.65, zorder=4)
                fill_alpha = float(style.get("fill_alpha", 0.06))
                if fill_alpha > 0:
                    ax_main.fill_between(valid_x, lo_y, up_y, color=mid_color, alpha=fill_alpha, zorder=2)
                legend_parts.append(label)
        else:
            # 通用单/多曲线主图叠加（单条或同实例多周期 MA/EMA、DSL 自定义主图线等）
            multi_palette = ("#ffd54f", "#4fc3f7", "#ff8a65", "#ba68c8", "#81c784", "#f06292", "#4db6ac", "#e0e0e0")
            s_items = list(series.items())
            for s_idx, (s_key, s_vals) in enumerate(s_items):
                sliced = _slice_series(s_vals, start_idx, n_show)
                valid_x = [i for i in xs if sliced[i] is not None]
                if valid_x:
                    ys = [float(sliced[i]) for i in valid_x]
                    line_color = str(
                        custom_colors.get(s_key)
                        or (multi_palette[s_idx % len(multi_palette)] if len(s_items) > 1 else color)
                    )
                    ax_main.plot(valid_x, ys, color=line_color, linewidth=lw, linestyle=ls, alpha=0.92, zorder=5)
            legend_parts.append(label)

    # 3. 绘制自选计划价位（买区色带、突破线、止损线），右侧价签设 clip_on=False 允许落在图外留白区
    if watch_item:
        bz_lo = _to_float(watch_item.get("buy_zone_low"))
        bz_hi = _to_float(watch_item.get("buy_zone_high"))
        brk = _to_float(watch_item.get("breakout_price"))
        sl = _to_float(watch_item.get("stop_loss_price"))
        x_tag = max(0, n_show - 1)

        if bz_lo is not None and bz_hi is not None and bz_hi >= bz_lo > 0:
            ax_main.axhspan(bz_lo, bz_hi, color=_BUY_ZONE_COLOR, alpha=0.16, zorder=1)
            ax_main.axhline(bz_lo, color=_BUY_ZONE_COLOR, linestyle=":", linewidth=0.8, alpha=0.7)
            ax_main.axhline(bz_hi, color=_BUY_ZONE_COLOR, linestyle=":", linewidth=0.8, alpha=0.7)
            ax_main.text(
                x_tag + 0.6,
                (bz_lo + bz_hi) / 2.0,
                f"买区 {bz_lo:.2f}-{bz_hi:.2f}",
                color="#82b1ff",
                fontsize=7.8,
                va="center",
                clip_on=False,
            )
        if brk is not None and brk > 0:
            ax_main.axhline(brk, color=_BREAKOUT_COLOR, linestyle="--", linewidth=1.1, alpha=0.9, zorder=6)
            ax_main.text(
                x_tag + 0.6,
                brk,
                f"突破 {brk:.2f}",
                color=_BREAKOUT_COLOR,
                fontsize=7.8,
                va="center",
                clip_on=False,
            )
        if sl is not None and sl > 0:
            ax_main.axhline(sl, color=_STOP_LOSS_COLOR, linestyle="--", linewidth=1.1, alpha=0.9, zorder=6)
            ax_main.text(
                x_tag + 0.6,
                sl,
                f"止损 {sl:.2f}",
                color=_STOP_LOSS_COLOR,
                fontsize=7.8,
                va="center",
                clip_on=False,
            )

    # 4. 绘制裸 K 客观特征标注（铁丝网、高潮柱、波段高低点、H1/H2、等距目标）
    if pa_features:
        pa_dict = pa_features.to_dict() if hasattr(pa_features, "to_dict") else pa_features
        # 4a. 高潮柱 / 铁丝网区间 / H1-H2 回调索引标注（兼容 per_bar 与 bars 字段）
        per_bar = pa_dict.get("per_bar") or pa_dict.get("bars") or pa_dict.get("bar_features")
        if isinstance(per_bar, Sequence):
            pb_view = _slice_series(per_bar, start_idx, n_show)  # type: ignore[arg-type]
            for i, feat in enumerate(pb_view):
                if not isinstance(feat, Mapping):
                    continue
                if feat.get("is_climax_bar") or feat.get("is_climax"):
                    ax_main.scatter(i, highs[i] * 1.006, marker="v", color="#ffca28", s=26, zorder=7)
                if feat.get("is_barbwire"):
                    ax_main.axvspan(i - 0.45, i + 0.45, color="#9e9e9e", alpha=0.09, zorder=1)
                pb_lbl = str(feat.get("pullback_state") or feat.get("pullback_signal") or "").upper()
                if pb_lbl in {"H1", "H2"}:
                    ax_main.text(
                        i,
                        lows[i] * 0.992,
                        pb_lbl,
                        color="#69f0ae",
                        fontsize=7.5,
                        ha="center",
                        va="top",
                        fontweight="bold",
                        zorder=7,
                    )
                elif pb_lbl in {"L1", "L2"}:
                    ax_main.text(
                        i,
                        highs[i] * 1.008,
                        pb_lbl,
                        color="#ff8a80",
                        fontsize=7.5,
                        ha="center",
                        va="bottom",
                        fontweight="bold",
                        zorder=7,
                    )

        # 4b. 磁体 / 等距行情目标位（兼容 measured_move_magnets / measured_moves / magnets）
        raw_mags = (
            pa_dict.get("measured_move_magnets")
            or pa_dict.get("measured_moves")
            or pa_dict.get("magnets")
            or []
        )
        plotted_mags = 0
        for mag in raw_mags:
            if plotted_mags >= 3:
                break
            if isinstance(mag, Mapping):
                if str(mag.get("kind") or "") == "ema":
                    continue
                tgt = _to_float(mag.get("target_price") or mag.get("price"))
                if tgt is not None and tgt > 0:
                    ax_main.axhline(tgt, color="#ce93d8", linestyle="-.", linewidth=0.9, alpha=0.72, zorder=5)
                    plotted_mags += 1

    # 4c. 绘制指标层产出的信号标记（如 L2_FLOW 高位放量派发红标）
    ind_markers = (indicator_result or {}).get("markers") or []
    for mk in ind_markers:
        if not isinstance(mk, Mapping):
            continue
        raw_idx = mk.get("index")
        if not isinstance(raw_idx, int):
            continue
        vi = raw_idx - start_idx
        if 0 <= vi < n_show:
            mk_color = str(mk.get("color") or "#ff5252")
            mk_text = str(mk.get("text") or mk.get("label") or "")
            is_above = str(mk.get("position") or "aboveBar") == "aboveBar"
            y_pos = highs[vi] * 1.012 if is_above else lows[vi] * 0.988
            ax_main.scatter(vi, y_pos, marker="v" if is_above else "^", color=mk_color, s=34, zorder=8)
            if mk_text:
                ax_main.text(
                    vi,
                    highs[vi] * 1.022 if is_above else lows[vi] * 0.978,
                    mk_text,
                    color=mk_color,
                    fontsize=7.2,
                    ha="center",
                    va="bottom" if is_above else "top",
                    fontweight="bold",
                    zorder=8,
                )

    # 5. 绘制副图多实例指标（MACD/L2_FLOW/ATR%/HV/BBW/AMP/TR/TRF）
    for ax_sub, pane_obj in zip(sub_axes, visible_panes, strict=True):
        style = pane_obj.get("style") or {}
        color = str(style.get("color") or "#26c6da")
        custom_colors = style.get("colors") if isinstance(style.get("colors"), Mapping) else {}
        lw = float(style.get("lineWidth") or style.get("line_width") or 1.15)
        raw_ls = str(style.get("lineStyle") or style.get("line_style") or "-").strip().lower()
        ls = _LS_MAP.get(raw_ls, "-")
        label = str(pane_obj.get("label") or pane_obj.get("instance_id") or "")
        series = pane_obj.get("series") or {}
        tpl_upper = str(pane_obj.get("template_id") or "").upper()
        is_macd = tpl_upper == "MACD" or "hist" in series
        is_l2_flow = tpl_upper == "L2_FLOW" or "daily_net" in series
        if is_macd or is_l2_flow:
            ax_sub.axhline(0.0, color=_GRID_COLOR, linestyle="--", linewidth=0.7, zorder=1)
            hist_key = "daily_net" if is_l2_flow else "hist"
            if hist_key in series:
                h_sliced = _slice_series(series[hist_key], start_idx, n_show)
                hx = [i for i in xs if h_sliced[i] is not None]
                if hx:
                    hy = [float(h_sliced[i]) for i in hx]
                    hcolors = [_UP_COLOR if v >= 0 else _DOWN_COLOR for v in hy]
                    ax_sub.bar(hx, hy, width=0.58, color=hcolors, alpha=0.68, zorder=2)
            line_pairs = (
                (("cum_short", "#ffb300"), ("cum_long", "#4fc3f7"))
                if is_l2_flow
                else (("dif", "#ffb300"), ("dea", "#4fc3f7"))
            )
            for key, default_lc in line_pairs:
                if key in series:
                    sliced = _slice_series(series[key], start_idx, n_show)
                    valid_x = [i for i in xs if sliced[i] is not None]
                    if valid_x:
                        lc = str(custom_colors.get(key) or default_lc)
                        ax_sub.plot(valid_x, [float(sliced[i]) for i in valid_x], color=lc, linewidth=lw, linestyle=ls, zorder=4)
        else:
            for s_vals in series.values():
                sliced = _slice_series(s_vals, start_idx, n_show)
                valid_x = [i for i in xs if sliced[i] is not None]
                if valid_x:
                    ys = [float(sliced[i]) for i in valid_x]
                    ax_sub.plot(valid_x, ys, color=color, linewidth=lw, linestyle=ls, zorder=4)
                    ax_sub.fill_between(valid_x, ys, min(ys), color=color, alpha=0.08, zorder=2)
        ax_sub.set_ylabel(label, color=_TEXT_COLOR, fontsize=8)
        ax_sub.yaxis.set_label_position("left")

    # 6. X 轴日期刻度（仅在最底部坐标轴显示）
    step_tick = max(1, n_show // 8)
    tick_pos = list(range(0, n_show, step_tick))
    if (n_show - 1) not in tick_pos:
        tick_pos.append(n_show - 1)
    tick_labels = [_bar_label(view_bars[p], timeframe) for p in tick_pos]

    bottom_ax = all_axes[-1]
    for ax in all_axes[:-1]:
        ax.tick_params(axis="x", labelbottom=False)
    bottom_ax.set_xticks(tick_pos)
    bottom_ax.set_xticklabels(tick_labels, fontsize=8, color=_TEXT_COLOR)
    ax_main.set_xlim(-1.0, n_show + 1.0)

    # 7. 顶部客观事实原值标题栏（0% AI 参与）
    last = view_bars[-1]
    full_code = f"{code}.{exchange.upper()}"
    c_val = _to_float(last.get("close")) or 0.0
    o_val = _to_float(last.get("open")) or 0.0
    h_val = _to_float(last.get("high")) or 0.0
    l_val = _to_float(last.get("low")) or 0.0
    pct_val = _to_float(last.get("pct_chg"))
    amp_val = _to_float(last.get("amplitude_pct"))
    tr_val = _to_float(last.get("turnover_rate"))
    trf_val = _to_float(last.get("turnover_rate_f"))

    title_line = f"{full_code} {name}  [{timeframe}]".strip()
    stats_parts = [
        f"O:{o_val:.2f} H:{h_val:.2f} L:{l_val:.2f} C:{c_val:.2f}",
    ]
    if pct_val is not None:
        stats_parts.append(f"CHG:{pct_val:+.2f}%")
    if amp_val is not None:
        stats_parts.append(f"AMP:{amp_val:.2f}%")
    if tr_val is not None:
        stats_parts.append(f"TR:{tr_val:.2f}%")
    if trf_val is not None:
        stats_parts.append(f"TRF:{trf_val:.2f}%")

    fig.text(0.05, 0.955, title_line, color=_TEXT_COLOR, fontsize=12, fontweight="bold")
    fig.text(0.05, 0.922, "  |  ".join(stats_parts), color="#90caf9", fontsize=8.8)
    if legend_parts:
        fig.text(0.91, 0.922, "Overlays: " + " · ".join(legend_parts[:6]), color=_MUTED_COLOR, fontsize=8.0, ha="right")

    # 8. 导出 PNG 字节流并校验文件头魔数，按需原子落盘
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=dpi, facecolor=_BG_COLOR)
    png_bytes = buf.getvalue()
    if not png_bytes.startswith(_PNG_MAGIC):
        raise RuntimeError("chart renderer did not produce valid PNG bytes")

    if output_path is not None:
        _write_bytes_atomic(Path(output_path), png_bytes)

    return png_bytes
