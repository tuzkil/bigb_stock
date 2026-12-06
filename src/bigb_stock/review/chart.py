"""盘后复盘无头（Headless）K 线静态图表渲染模块。

本模块面向批处理容器与 NAS 无桌面环境，使用 Matplotlib `Agg` 离屏后端与 `mplfinance`
绘制含 MA5/MA20/MA60 均线、成交量副图及客观供需参考线的 PNG 图片。产出的图片同时
供给多模态视觉大模型（Vision LLM）审图与盘后通知推送附图。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from loguru import logger


def render_kline_chart(
    bars: list[dict[str, Any]],
    symbol: str,
    name: str,
    anchors: dict[str, float],
    out_path: str | Path,
    max_bars: int = 90,
) -> Path | None:
    """无头渲染含均线、成交量与关键支撑/阻力参考线的 K 线图（Agg 后端）。

    Args:
        bars: 标的日线 OHLCV 字典列表，支持因果前复权字段（`adj_open` 等）及原始字段。
        symbol: 统一证券标识，用于图表标题展示。
        name: 标的中文简称，用于图表标题展示。
        anchors: `compute_objective_anchors` 产出的客观标尺字典，用于叠加水平虚线。
        out_path: PNG 输出路径，父目录不存在时自动创建。
        max_bars: 最多绘制的最近 K 线根数，默认 90 根以兼顾趋势上下文与视觉清晰度。

    Returns:
        成功出图时返回目标 `Path`；缺少绘图依赖或有效 K 线不足 5 根时安全降级返回 `None`。
    """
    # 延迟导入重型绘图库并强制切换 Agg 无头后端，避免在无 GUI 容器或未安装绘图包时导入报错
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import mplfinance as mpf
        import pandas as pd
    except ImportError as exc:
        logger.warning(f"未安装 mplfinance/matplotlib/pandas，跳过出图: {exc}")
        return None

    # 严格按交易日升序截取尾部窗口，确保时间轴单调递增且图像聚焦近期结构
    ordered = sorted(bars, key=lambda r: str(r["trade_date"]))[-max_bars:]
    if len(ordered) < 5:
        return None

    # 优先使用因果前复权价绘制连续形态，避免除权缺口干扰均线与视觉模型判断
    df = pd.DataFrame(
        {
            "Date": pd.to_datetime([str(r["trade_date"]) for r in ordered]),
            "Open": [float(r.get("adj_open") or r["open"]) for r in ordered],
            "High": [float(r.get("adj_high") or r["high"]) for r in ordered],
            "Low": [float(r.get("adj_low") or r["low"]) for r in ordered],
            "Close": [float(r.get("adj_close") or r["close"]) for r in ordered],
            "Volume": [float(r.get("vol") or 0.0) for r in ordered],
        }
    ).set_index("Date")

    # 叠加客观结构水平虚线：绿=最近需求支撑，红=最近供给阻力，蓝=EMA20 趋势锚
    hlines_vals: list[float] = []
    hlines_colors: list[str] = []
    for key, col in (("nearest_demand", "green"), ("nearest_supply", "red"), ("ema20", "blue")):
        v = anchors.get(key)
        if v and v > 0:
            hlines_vals.append(float(v))
            hlines_colors.append(col)

    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    hlines = dict(hlines=hlines_vals, colors=hlines_colors, linewidths=0.9, linestyle="--") if hlines_vals else None

    try:
        style = mpf.make_mpf_style(base_mpf_style="charles", gridstyle=":", y_on_right=True)
        kwargs: dict[str, Any] = {
            "type": "candle",
            "mav": (5, 20, 60),
            "volume": True,
            "title": f"{symbol} {name}",
            "style": style,
            "figsize": (11, 6.5),
            "savefig": dict(fname=str(out), dpi=130, bbox_inches="tight"),
        }
        if hlines is not None:
            kwargs["hlines"] = hlines
        mpf.plot(df, **kwargs)
    finally:
        # 批处理逐只出图后必须立即关闭全部 figure，防止 Matplotlib 内存累积突破 NAS 容器上限
        plt.close("all")

    return out
