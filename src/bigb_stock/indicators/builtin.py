"""多实例声明式内置技术指标计算引擎。

所属层级：
    指标计算层（``bigb_stock.indicators``），为 Web 终端图表接口、服务端 PNG 渲染器与策略特征分析提供
    统一、无状态的技术指标计算能力。

核心设计特性：
    1. **无限多实例叠加**：每个指标通过 ``IndicatorInstance(instance_id, template_id, params, style, ...)``
       声明，同一模板可任意叠加多个实例（例如经典双布林带 ``BOLL(20,1.0)`` + ``BOLL(20,2.0)`` 或多周期均线）。
    2. **严格因果与数值稳定性**：全部滑窗与递推均仅依赖当前及历史 K 线，零前视泄漏；对 ``NaN``/``Inf``、
       非正收盘价（对数收益/除零）及浮点极小负方差（``max(var, 0.0)``）做显式防御。
    3. **标准绘图输出协议**：统一返回 ``{"count", "times", "overlays", "panes", "markers"}``，与自定义公式
       ``dsl.evaluate_dsl`` 输出完全对齐，前端与 PNG 渲染器可零差异消费。
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

# 指标渲染画布归属：main=主图叠加、sub=独立副图、auto=沿用模板默认设置
PaneMode = Literal["main", "sub", "auto"]

# 内置指标模板元数据注册表（布林带默认采用 ddof=0 总体标准差，与 TradingView/通达信口径一致）
BUILTIN_TEMPLATES: dict[str, dict[str, Any]] = {
    "BOLL": {
        "name": "Bollinger Bands",
        "default_pane": "main",
        "default_params": {"length": 20, "mult": 2.0, "source": "close", "ddof": 0},
        "series_keys": ("upper", "mid", "lower"),
    },
    "MA": {
        "name": "Simple Moving Average",
        "default_pane": "main",
        "default_params": {"length": 20, "source": "close"},
        "series_keys": ("ma",),
    },
    "EMA": {
        "name": "Exponential Moving Average",
        "default_pane": "main",
        "default_params": {"length": 20, "source": "close"},
        "series_keys": ("ema",),
    },
    "MACD": {
        "name": "Moving Average Convergence Divergence",
        "default_pane": "sub",
        "default_params": {"fast": 12, "slow": 26, "signal": 9, "source": "close"},
        "series_keys": ("dif", "dea", "hist"),
    },
    "ATR": {
        "name": "Average True Range",
        "default_pane": "sub",
        "default_params": {"length": 14, "method": "rma"},
        "series_keys": ("atr",),
    },
    "ATR_PCT": {
        "name": "ATR % of Close",
        "default_pane": "sub",
        "default_params": {"length": 14, "method": "rma"},
        "series_keys": ("atr_pct",),
    },
    "HV": {
        "name": "Historical Volatility (Annualized %)",
        "default_pane": "sub",
        "default_params": {"length": 20, "annualization": 252},
        "series_keys": ("hv",),
    },
    "BBW": {
        "name": "Bollinger BandWidth (%)",
        "default_pane": "sub",
        "default_params": {"length": 20, "mult": 2.0, "source": "close", "ddof": 0},
        "series_keys": ("bbw",),
    },
    "AMP": {
        "name": "Bar Amplitude (%)",
        "default_pane": "sub",
        "default_params": {},
        "series_keys": ("amp",),
    },
    "TR": {
        "name": "Turnover Rate (%)",
        "default_pane": "sub",
        "default_params": {},
        "series_keys": ("tr",),
    },
    "TRF": {
        "name": "Free-Float Turnover Rate (%)",
        "default_pane": "sub",
        "default_params": {},
        "series_keys": ("trf",),
    },
    "L2_FLOW": {
        "name": "L2 Net Accumulation, Quiet Base Buying & High-Vol Distribution Alert (%)",
        "default_pane": "sub",
        "default_params": {
            "short": 5,
            "long": 20,
            "runup_pct": 25.0,
            "vol_mult": 1.8,
            "day_sell_pct": -6.0,
            "cum_sell_pct": -3.0,
            "acc_amp10_max": 2.6,
            "acc_act5_min": 0.52,
            "acc_act10_min": 0.51,
            "acc_cooldown": 12,
            "acc_min_amount_yuan": 2e7,
        },
        "series_keys": ("daily_net", "cum_short", "cum_long"),
    },
}


@dataclass(frozen=True, slots=True)
class IndicatorInstance:
    """单个声明式指标实例（支持同模板无限多实例叠加，如双布林带、多条均线、多周期波动率）。

    Attributes:
        instance_id: 实例唯一标识（同一批次计算中不可重复，如 ``"boll_20_1"``）。
        template_id: 模板名称（自动标准化为大写，必须存在于 ``BUILTIN_TEMPLATES``）。
        params: 覆盖模板默认参数的配置字典（如 ``{"length": 20, "mult": 1.0}``）。
        style: 渲染样式配置（颜色、线宽、线型、填充透明度等）。
        visible: 是否在图表中可见（不可见实例仍会计算最新值，但可由渲染端跳过绘制）。
        pane: 画布归属模式（``"main"`` / ``"sub"`` / ``"auto"``）。
    """

    instance_id: str
    template_id: str
    params: dict[str, Any] = field(default_factory=dict)
    style: dict[str, Any] = field(default_factory=dict)
    visible: bool = True
    pane: PaneMode = "auto"

    def __post_init__(self) -> None:
        """构造后校验模板合法性、实例 ID 非空与画布枚举值，并规范化字符串大小写与空白。"""
        tid = str(self.template_id or "").strip().upper()
        if tid not in BUILTIN_TEMPLATES:
            raise ValueError(
                f"unsupported indicator template_id {self.template_id!r}; "
                f"supported={sorted(BUILTIN_TEMPLATES)}"
            )
        iid = str(self.instance_id or "").strip()
        if not iid:
            raise ValueError("instance_id must not be empty")
        if self.pane not in {"main", "sub", "auto"}:
            raise ValueError(f"invalid pane {self.pane!r}; expected 'main', 'sub', or 'auto'")
        # frozen=True 数据类需通过 object.__setattr__ 写回归一化后的只读字段
        object.__setattr__(self, "template_id", tid)
        object.__setattr__(self, "instance_id", iid)

    @property
    def resolved_pane(self) -> Literal["main", "sub"]:
        """解析最终渲染画布位置：若为 ``"auto"`` 则回落至模板默认画布。"""
        if self.pane in {"main", "sub"}:
            return self.pane
        return BUILTIN_TEMPLATES[self.template_id]["default_pane"]

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> IndicatorInstance:
        """从外部 JSON/字典配置反序列化构造 ``IndicatorInstance``。"""
        return cls(
            instance_id=str(raw["instance_id"]),
            template_id=str(raw["template_id"]),
            params=dict(raw.get("params") or {}),
            style=dict(raw.get("style") or {}),
            visible=bool(raw.get("visible", True)),
            pane=raw.get("pane", "auto"),  # type: ignore[arg-type]
        )

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典，便于接口透传与配置持久化。"""
        return {
            "instance_id": self.instance_id,
            "template_id": self.template_id,
            "params": dict(self.params),
            "style": dict(self.style),
            "visible": self.visible,
            "pane": self.pane,
        }


# 默认“双布林带 + 双均线 + ATR%”多实例经典预设：
# 主图同时叠加 1σ 趋势内轨与 2σ 极值外轨，搭配 MA5/EMA20，副图展示标准化波动率 ATR%(14)
DEFAULT_DUAL_BOLL_INSTANCES: tuple[IndicatorInstance, ...] = (
    IndicatorInstance(
        instance_id="boll_20_1",
        template_id="BOLL",
        params={"length": 20, "mult": 1.0},
        style={"color": "#2962ff", "line_style": "--", "fill_alpha": 0.08},
        visible=True,
        pane="main",
    ),
    IndicatorInstance(
        instance_id="boll_20_2",
        template_id="BOLL",
        params={"length": 20, "mult": 2.0},
        style={"color": "#ff9800", "line_style": "-", "fill_alpha": 0.05},
        visible=True,
        pane="main",
    ),
    IndicatorInstance(
        instance_id="ma_5",
        template_id="MA",
        params={"length": 5},
        style={"color": "#ffd54f", "line_width": 1.1},
        visible=True,
        pane="main",
    ),
    IndicatorInstance(
        instance_id="ema_20",
        template_id="EMA",
        params={"length": 20},
        style={"color": "#e040fb", "line_width": 1.4},
        visible=True,
        pane="main",
    ),
    IndicatorInstance(
        instance_id="atr_pct_14",
        template_id="ATR_PCT",
        params={"length": 14},
        style={"color": "#26c6da", "line_width": 1.2},
        visible=True,
        pane="sub",
    ),
)


def _to_float(val: Any) -> float | None:
    """安全转为有限浮点数；对 ``None``、空字符串、``NaN`` 与 ``±Inf`` 一律返回 ``None`` 以防指标污染。"""
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if (f != f or math.isinf(f)) else f
    except (TypeError, ValueError):
        return None


def _extract_source(bars: Sequence[Mapping[str, Any]], source: str = "close") -> list[float | None]:
    """从 K 线序列提取价格计算源，支持常规 OHLC 字段以及合成价 ``hl2``（高低均价）与 ``hlc3``（典型价）。"""
    src = str(source or "close").strip().lower()
    if src == "hl2":
        return [
            (h + lo) / 2.0
            if (h := _to_float(b.get("high"))) is not None and (lo := _to_float(b.get("low"))) is not None
            else None
            for b in bars
        ]
    if src == "hlc3":
        return [
            (h + lo + c) / 3.0
            if (h := _to_float(b.get("high"))) is not None
            and (lo := _to_float(b.get("low"))) is not None
            and (c := _to_float(b.get("close"))) is not None
            else None
            for b in bars
        ]
    return [_to_float(b.get(src)) for b in bars]


def _calc_sma(values: Sequence[float | None], length: int) -> list[float | None]:
    """计算严格满窗因果简单移动平均（SMA）；窗口内出现任意缺失值则对应位置输出 ``None``。"""
    n = max(1, int(length))
    out: list[float | None] = [None] * len(values)
    for i in range(n - 1, len(values)):
        window = values[i - n + 1 : i + 1]
        if any(v is None for v in window):
            continue
        out[i] = round(sum(float(v) for v in window if v is not None) / n, 4)
    return out


def _calc_ema(values: Sequence[float | None], length: int) -> list[float | None]:
    """计算指数移动平均（EMA，平滑因子 ``alpha = 2 / (n + 1)``），首个非空点直接作为初始递推种子。"""
    n = max(1, int(length))
    alpha = 2.0 / (n + 1.0)
    out: list[float | None] = [None] * len(values)
    prev: float | None = None
    for i, v in enumerate(values):
        if v is None:
            continue
        if prev is None:
            prev = float(v)
        else:
            prev = alpha * float(v) + (1.0 - alpha) * prev
        out[i] = round(prev, 4)
    return out


def _calc_macd(
    values: Sequence[float | None],
    *,
    fast: int = 12,
    slow: int = 26,
    signal: int = 9,
) -> tuple[list[float | None], list[float | None], list[float | None]]:
    """计算 A 股标准 MACD（DIF、DEA 与 ×2 柱状图 HIST），全程双精度递推防累积舍入漂移。"""
    n_fast = max(1, int(fast))
    n_slow = max(1, int(slow))
    n_sig = max(1, int(signal))
    a_fast = 2.0 / (n_fast + 1.0)
    a_slow = 2.0 / (n_slow + 1.0)
    a_sig = 2.0 / (n_sig + 1.0)

    n = len(values)
    dif: list[float | None] = [None] * n
    dea: list[float | None] = [None] * n
    hist: list[float | None] = [None] * n

    ema_f: float | None = None
    ema_s: float | None = None
    ema_d: float | None = None
    for i, v in enumerate(values):
        if v is None:
            continue
        fv = float(v)
        ema_f = fv if ema_f is None else (a_fast * fv + (1.0 - a_fast) * ema_f)
        ema_s = fv if ema_s is None else (a_slow * fv + (1.0 - a_slow) * ema_s)
        d = ema_f - ema_s
        ema_d = d if ema_d is None else (a_sig * d + (1.0 - a_sig) * ema_d)
        dif[i] = round(d, 4)
        dea[i] = round(ema_d, 4)
        hist[i] = round(2.0 * (d - ema_d), 4)
    return dif, dea, hist


def _resolve_multi_lengths(params: Mapping[str, Any]) -> list[int]:
    """解析 MA/EMA 的单周期 `length` 或多周期 `lengths`（列表或逗号分隔串），返回保序去重正整数列表。"""
    raw = params.get("lengths")
    items: list[Any] = []
    if isinstance(raw, str):
        items = [tok.strip() for tok in raw.replace("，", ",").replace(" ", ",").split(",") if tok.strip()]
    elif isinstance(raw, Sequence):
        items = list(raw)
    parsed: list[int] = []
    for item in items:
        try:
            v = int(float(item))
        except (TypeError, ValueError):
            continue
        if v >= 1 and v not in parsed:
            parsed.append(v)
        if len(parsed) >= 12:
            break
    if parsed:
        return parsed
    return [max(1, int(params.get("length", 20)))]


def _calc_boll(
    values: Sequence[float | None],
    length: int,
    mult: float,
    ddof: int = 0,
) -> tuple[list[float | None], list[float | None], list[float | None]]:
    """计算布林带三轨 ``(upper, mid, lower)``。

    数值稳定性细节：
        - ``denom = max(1, n - ddof)`` 防止极端参数下除零；
        - ``math.sqrt(max(var, 0.0))`` 抵御浮点微小负方差引发的数学域异常。
    """
    n = max(2, int(length))
    upper: list[float | None] = [None] * len(values)
    mid: list[float | None] = [None] * len(values)
    lower: list[float | None] = [None] * len(values)
    denom = max(1, n - int(ddof))

    for i in range(n - 1, len(values)):
        window = values[i - n + 1 : i + 1]
        if any(v is None for v in window):
            continue
        nums = [float(v) for v in window if v is not None]
        mean = sum(nums) / n
        var = sum((x - mean) ** 2 for x in nums) / denom
        std = math.sqrt(max(var, 0.0))
        mid[i] = round(mean, 4)
        upper[i] = round(mean + mult * std, 4)
        lower[i] = round(mean - mult * std, 4)
    return upper, mid, lower


def _calc_true_range(bars: Sequence[Mapping[str, Any]]) -> list[float | None]:
    """计算单根 K 线真实波幅 ``TR = max(H - L, |H - prev_C|, |L - prev_C|)``。

    首根 K 线优先读取行情自带的 ``pre_close``，若缺失则退化为当根 ``H - L``，保证因果无前视。
    """
    tr: list[float | None] = [None] * len(bars)
    prev_c: float | None = None
    for i, b in enumerate(bars):
        h = _to_float(b.get("high"))
        lo = _to_float(b.get("low"))
        c = _to_float(b.get("close"))
        pc = prev_c if prev_c is not None else _to_float(b.get("pre_close"))
        if h is not None and lo is not None:
            if pc is not None and pc > 0:
                tr[i] = max(h - lo, abs(h - pc), abs(lo - pc))
            else:
                tr[i] = h - lo
        if c is not None:
            prev_c = c
    return tr


def _calc_atr(bars: Sequence[Mapping[str, Any]], length: int, method: str = "rma") -> list[float | None]:
    """计算平均真实波幅（ATR），支持 Wilder 平滑（``rma``，默认）与简单均线（``sma``）两种口径。"""
    n = max(1, int(length))
    tr = _calc_true_range(bars)
    out: list[float | None] = [None] * len(bars)
    if method.lower() == "sma":
        return _calc_sma(tr, n)

    # Wilder RMA: 首个有效值取前 n 根有效 TR 均值，后续按 atr[i] = (atr[i-1]*(n-1) + tr[i]) / n 递推
    valid_seed: list[float] = []
    rma: float | None = None
    for i, v in enumerate(tr):
        if v is None:
            continue
        if rma is None:
            valid_seed.append(v)
            if len(valid_seed) == n:
                rma = sum(valid_seed) / n
                out[i] = round(rma, 4)
        else:
            rma = (rma * (n - 1) + v) / n
            out[i] = round(rma, 4)
    return out


def _calc_hv(values: Sequence[float | None], length: int, annualization: int = 252) -> list[float | None]:
    """计算年化历史波动率（HV，单位 ``%``）：基于连续对数收益率的滚动样本标准差乘以 ``sqrt(annualization)*100``。

    仅在相邻两根价格均严格大于 0 时计算对数收益，规避停牌零值或负复权价导致的 ``math.log`` 报错。
    """
    n = max(2, int(length))
    ann = max(1, int(annualization))
    log_rets: list[float | None] = [None] * len(values)
    for i in range(1, len(values)):
        cur = values[i]
        prev = values[i - 1]
        if cur is not None and prev is not None and cur > 0 and prev > 0:
            log_rets[i] = math.log(cur / prev)

    out: list[float | None] = [None] * len(values)
    scale = math.sqrt(ann) * 100.0
    for i in range(n, len(values)):
        window = log_rets[i - n + 1 : i + 1]
        if any(v is None for v in window):
            continue
        nums = [float(v) for v in window if v is not None]
        mean = sum(nums) / n
        # 金融年化历史波动率采用无偏样本方差（分母 n - 1），并用 max(var, 0.0) 保护浮点精度
        var = sum((x - mean) ** 2 for x in nums) / (n - 1)
        out[i] = round(math.sqrt(max(var, 0.0)) * scale, 4)
    return out


def _calc_amp(bars: Sequence[Mapping[str, Any]]) -> list[float | None]:
    """提取或补算单根 K 线振幅百分比 ``(high - low) / ref_price * 100``。

    优先复用上游重采样器给出的精确 ``amplitude_pct``；缺失时按 ``pre_close -> 前收盘 -> 当根开盘`` 顺序回退基准价。
    """
    out: list[float | None] = [None] * len(bars)
    prev_c: float | None = None
    for i, b in enumerate(bars):
        existing = _to_float(b.get("amplitude_pct"))
        if existing is not None:
            out[i] = round(existing, 4)
        else:
            h = _to_float(b.get("high"))
            lo = _to_float(b.get("low"))
            pc = _to_float(b.get("pre_close")) or prev_c or _to_float(b.get("open"))
            if h is not None and lo is not None and pc is not None and pc > 0:
                out[i] = round((h - lo) / pc * 100.0, 4)
        c = _to_float(b.get("close"))
        if c is not None:
            prev_c = c
    return out


def _calc_l2_flow(
    bars: Sequence[Mapping[str, Any]],
    times: Sequence[Any],
    *,
    short: int = 5,
    long: int = 20,
    runup_pct: float = 25.0,
    vol_mult: float = 1.8,
    day_sell_pct: float = -6.0,
    cum_sell_pct: float = -3.0,
    acc_amp10_max: float = 2.6,
    acc_act5_min: float = 0.52,
    acc_act10_min: float = 0.51,
    acc_cooldown: int = 12,
    acc_min_amount_yuan: float = 2e7,
    instance_id: str = "l2_flow",
    emit_markers: bool = True,
) -> tuple[list[float | None], list[float | None], list[float | None], list[dict[str, Any]]]:
    """计算 L2 全口径净吸筹柱、短/长滚动累计净吸筹线及双边实证主图标记（严格因果）。

    双边标记均经 2022-2025 全市场 4 年统计检验：
    - **高位放量派发（红标 `派发`）**：近 20 根涨幅 >= 25%、放量 >= 1.8 倍、当日净吸 <= -6% 且短窗累计 <= -3%
      （8,895 样本：后 10 日超额 -4.54%、暴跌率 36.3%）。
    - **低位贴 EMA20 静默吸筹（青标 `吸筹` / 金标 `强吸`）**：低位横盘（ret20 -12%~+12%、60日区间下 60%）、
      紧贴 EMA20（当日偏离 -3%~+5%、5日均偏离 <= 3.5%、EMA20 10日斜率 >= -2%）、当日非大跌（> -3%），
      叠加低波收口（10日均振幅 <= 2.6%）与 L2 全口径主动买占优（5日 >= 52% & 10日 >= 51%）；
      22,971 样本：20日超额 +1.80%、4/4 年正超额、10日暴跌率仅 1.9%（强吸档 +2.44%）。
    """
    n = len(bars)
    s_win = max(2, int(short))
    l_win = max(s_win + 1, int(long))
    cooldown = max(1, int(acc_cooldown))

    daily_net: list[float | None] = [None] * n
    cum_short: list[float | None] = [None] * n
    cum_long: list[float | None] = [None] * n
    net_yuans: list[float | None] = [None] * n
    l2_amts: list[float | None] = [None] * n
    closes: list[float | None] = [None] * n
    highs: list[float | None] = [None] * n
    lows: list[float | None] = [None] * n
    amts: list[float | None] = [None] * n
    act_buys: list[float | None] = [None] * n

    for i, b in enumerate(bars):
        closes[i] = _to_float(b.get("close"))
        highs[i] = _to_float(b.get("high"))
        lows[i] = _to_float(b.get("low"))
        amts[i] = _to_float(b.get("amount_yuan") if b.get("amount_yuan") is not None else b.get("amount"))
        act_buys[i] = _to_float(b.get("l2_active_buy_ratio"))
        nr = _to_float(b.get("l2_total_large_net_ratio"))
        ny = _to_float(b.get("l2_total_large_net_yuan"))
        la = _to_float(b.get("l2_total_amount_yuan"))
        if nr is None and ny is not None and la is not None and la > 0:
            nr = ny / la
        if nr is not None:
            daily_net[i] = round(nr * 100.0, 2)
        net_yuans[i] = ny
        l2_amts[i] = la

    ema20 = _calc_ema(closes, 20)
    ema_dists: list[float | None] = [
        ((c / e - 1.0) * 100.0) if (c is not None and e is not None and c > 0 and e > 0) else None
        for c, e in zip(closes, ema20, strict=True)
    ]

    def _rolling_cum(idx: int, win: int) -> float | None:
        if idx < win - 1 or daily_net[idx] is None:
            return None
        start = idx - win + 1
        win_daily = daily_net[start : idx + 1]
        if any(v is None for v in win_daily):
            return None
        win_ny = net_yuans[start : idx + 1]
        win_la = l2_amts[start : idx + 1]
        if all(v is not None for v in win_ny) and all(v is not None and v > 0 for v in win_la):
            tot_amt = sum(float(v) for v in win_la if v is not None)
            tot_net = sum(float(v) for v in win_ny if v is not None)
            if tot_amt > 0:
                return round(tot_net / tot_amt * 100.0, 2)
        return round(sum(float(v) for v in win_daily if v is not None) / win, 2)

    alert_markers: list[dict[str, Any]] = []
    last_acc_idx = -10**6
    for i in range(n):
        cum_short[i] = _rolling_cum(i, s_win)
        cum_long[i] = _rolling_cum(i, l_win)

        if not emit_markers or i < 20:
            continue
        c_now = closes[i]
        c_prev20 = closes[i - 20]
        a_now = amts[i]
        if c_now is None or c_prev20 is None or c_now <= 0 or c_prev20 <= 0 or a_now is None or a_now <= 0:
            continue
        ret20 = (c_now / c_prev20 - 1.0) * 100.0

        # 1. 高位放量派发警报（红色下箭头）
        dn = daily_net[i]
        cs = cum_short[i]
        if dn is not None and cs is not None and ret20 >= runup_pct and dn <= day_sell_pct and cs <= cum_sell_pct:
            prior_amts = [float(amts[j]) for j in range(i - 20, i) if amts[j] is not None and amts[j] > 0]
            if len(prior_amts) >= 10:
                ma_amt20 = sum(prior_amts) / len(prior_amts)
                if ma_amt20 > 0 and a_now >= ma_amt20 * vol_mult:
                    alert_markers.append(
                        {
                            "index": i,
                            "time": times[i],
                            "direction": "SELL",
                            "position": "aboveBar",
                            "color": "#ff5252",
                            "shape": "arrowDown",
                            "text": f"派发 {dn:.1f}%",
                            "instance_id": instance_id,
                        }
                    )
                    continue

        # 2. 低位贴 EMA20 缩口 + L2 全口径主动买占优（青色 `吸筹` / 金色 `强吸`）
        if i < 29 or (i - last_acc_idx) < cooldown or a_now < acc_min_amount_yuan:
            continue
        c_prev1 = closes[i - 1]
        if c_prev1 is None or c_prev1 <= 0:
            continue
        pct1 = (c_now / c_prev1 - 1.0) * 100.0
        if pct1 <= -3.0 or not (-12.0 <= ret20 <= 12.0):
            continue

        ed = ema_dists[i]
        e_now = ema20[i]
        e_prev10 = ema20[i - 10]
        if ed is None or e_now is None or e_prev10 is None or e_prev10 <= 0:
            continue
        if not (-3.0 <= ed <= 5.0):
            continue
        ema_slope10 = (e_now / e_prev10 - 1.0) * 100.0
        if ema_slope10 < -2.0:
            continue
        ed_win5 = ema_dists[i - 4 : i + 1]
        if any(v is None for v in ed_win5):
            continue
        hug5 = sum(abs(float(v)) for v in ed_win5 if v is not None) / 5.0
        if hug5 > 3.5:
            continue

        c_win60 = [float(v) for v in closes[max(0, i - 59) : i + 1] if v is not None and v > 0]
        if len(c_win60) < 20:
            continue
        hi60 = max(c_win60)
        lo60 = min(c_win60)
        pos60 = (c_now - lo60) / (hi60 - lo60 + 1e-9) if hi60 > lo60 else 0.0
        if pos60 > 0.60:
            continue

        ab10 = act_buys[i - 9 : i + 1]
        if any(v is None for v in ab10):
            continue
        act10 = sum(float(v) for v in ab10 if v is not None) / 10.0
        act5 = sum(float(v) for v in ab10[-5:] if v is not None) / 5.0

        amps10: list[float] = []
        for j in range(i - 9, i + 1):
            hj, lj, cj = highs[j], lows[j], closes[j]
            if hj is None or lj is None or cj is None or cj <= 0:
                break
            amps10.append((hj - lj) / cj * 100.0)
        if len(amps10) < 10:
            continue
        amp10 = sum(amps10) / 10.0

        is_strong_t4 = (
            amp10 <= max(3.0, acc_amp10_max)
            and act5 >= max(0.55, acc_act5_min)
            and act10 >= max(0.52, acc_act10_min)
        )
        is_std_t3 = amp10 <= acc_amp10_max and act5 >= acc_act5_min and act10 >= acc_act10_min
        if is_strong_t4 or is_std_t3:
            last_acc_idx = i
            alert_markers.append(
                {
                    "index": i,
                    "time": times[i],
                    "direction": "BUY",
                    "position": "belowBar",
                    "color": "#fbbf24" if is_strong_t4 else "#22d3ee",
                    "shape": "arrowUp",
                    "text": f"{'强吸' if is_strong_t4 else '吸筹'} {act5 * 100:.0f}%",
                    "instance_id": instance_id,
                }
            )

    return daily_net, cum_short, cum_long, alert_markers


def _format_label(inst: IndicatorInstance, merged_params: dict[str, Any]) -> str:
    """根据模板类型与合并后参数生成简洁的图例展示标签（如 ``BOLL(20,2.0)``、``MA(5,10,20,60)``、``MACD(12,26,9)``、``L2_FLOW(5,20)``）。"""
    tid = inst.template_id
    if tid == "BOLL":
        return f"BOLL({merged_params['length']},{merged_params['mult']})"
    if tid == "BBW":
        return f"BBW({merged_params['length']},{merged_params['mult']})"
    if tid == "MACD":
        return f"MACD({merged_params['fast']},{merged_params['slow']},{merged_params['signal']})"
    if tid == "L2_FLOW":
        return f"L2_FLOW({merged_params['short']},{merged_params['long']})"
    if tid in {"MA", "EMA"}:
        if merged_params.get("lengths"):
            lens = _resolve_multi_lengths(merged_params)
            return f"{tid}({','.join(str(x) for x in lens)})"
        return f"{tid}({merged_params['length']})"
    if tid in {"ATR", "HV"}:
        return f"{tid}({merged_params['length']})"
    if tid == "ATR_PCT":
        return f"ATR%({merged_params['length']})"
    return tid


def _latest_non_null(series_map: dict[str, list[float | None]]) -> dict[str, float | None]:
    """从指标各子序列中逆序检索最后一个非空数值，供图例实时读数与 AI 摘要卡片展示。"""
    latest: dict[str, float | None] = {}
    for key, vals in series_map.items():
        val = None
        for item in reversed(vals):
            if item is not None:
                val = item
                break
        latest[key] = val
    return latest


def compute_indicators(
    bars: Sequence[Mapping[str, Any]],
    instances: Sequence[IndicatorInstance | Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """多实例声明式内置指标计算引擎。

    支持任意数量同类/异类指标实例（如双布林带 ``BOLL(20,1.0)`` + ``BOLL(20,2.0)``、多条 ``MA``/``EMA``、
    多窗口 ``ATR``/``ATR_PCT``/``HV``/``BBW`` 及 ``AMP``/``TR``/``TRF`` 透传），
    返回标准绘图协议 ``{"count", "times", "overlays", "panes", "markers"}``。

    Args:
        bars: 按时间升序排列的 K 线字典序列（日线或分钟线均可）。
        instances: 指标实例声明列表；为 ``None`` 时使用 ``DEFAULT_DUAL_BOLL_INSTANCES``。

    Returns:
        包含主图叠加（``overlays``）、副图面板（``panes``）、标注（``markers``）与统一时间轴的字典。

    Raises:
        ValueError: 当实例列表中存在重复 ``instance_id`` 或不支持的 ``template_id`` 时抛出。
    """
    # 1. 归一化全部实例配置并强制校验 instance_id 唯一性，避免前端图层键冲突
    norm_instances: list[IndicatorInstance] = []
    raw_list = DEFAULT_DUAL_BOLL_INSTANCES if instances is None else instances
    seen_ids: set[str] = set()
    for item in raw_list:
        inst = item if isinstance(item, IndicatorInstance) else IndicatorInstance.from_dict(item)
        if inst.instance_id in seen_ids:
            raise ValueError(f"duplicate indicator instance_id: {inst.instance_id!r}")
        seen_ids.add(inst.instance_id)
        norm_instances.append(inst)

    times = [
        b.get("datetime") or b.get("trade_date") or b.get("time") or idx
        for idx, b in enumerate(bars)
    ]
    overlays: list[dict[str, Any]] = []
    panes: list[dict[str, Any]] = []
    markers: list[dict[str, Any]] = []

    # 2. 逐实例合并默认参数、派发对应算法并按主/副图画布分流
    for inst in norm_instances:
        tmpl = BUILTIN_TEMPLATES[inst.template_id]
        params = {**tmpl["default_params"], **inst.params}
        tid = inst.template_id

        if tid == "BOLL":
            src_vals = _extract_source(bars, str(params.get("source", "close")))
            up, mid, lo = _calc_boll(
                src_vals,
                length=int(params["length"]),
                mult=float(params["mult"]),
                ddof=int(params.get("ddof", 0)),
            )
            series = {"upper": up, "mid": mid, "lower": lo}
        elif tid == "MA":
            src_vals = _extract_source(bars, str(params.get("source", "close")))
            if params.get("lengths"):
                lens = _resolve_multi_lengths(params)
                params["lengths"] = lens
                series = {f"ma_{ln}": _calc_sma(src_vals, ln) for ln in lens}
            else:
                series = {"ma": _calc_sma(src_vals, int(params["length"]))}
        elif tid == "EMA":
            src_vals = _extract_source(bars, str(params.get("source", "close")))
            if params.get("lengths"):
                lens = _resolve_multi_lengths(params)
                params["lengths"] = lens
                series = {f"ema_{ln}": _calc_ema(src_vals, ln) for ln in lens}
            else:
                series = {"ema": _calc_ema(src_vals, int(params["length"]))}
        elif tid == "MACD":
            src_vals = _extract_source(bars, str(params.get("source", "close")))
            dif, dea, hist = _calc_macd(
                src_vals,
                fast=int(params["fast"]),
                slow=int(params["slow"]),
                signal=int(params["signal"]),
            )
            series = {"dif": dif, "dea": dea, "hist": hist}
        elif tid == "ATR":
            series = {"atr": _calc_atr(bars, int(params["length"]), str(params.get("method", "rma")))}
        elif tid == "ATR_PCT":
            # 标准化波动率 ATR% = ATR / close * 100%，显式拦截 close <= 0 防除零
            atr_vals = _calc_atr(bars, int(params["length"]), str(params.get("method", "rma")))
            closes = _extract_source(bars, "close")
            atr_pct = [
                round(a / c * 100.0, 4) if (a is not None and c is not None and c > 0) else None
                for a, c in zip(atr_vals, closes, strict=True)
            ]
            series = {"atr_pct": atr_pct}
        elif tid == "HV":
            closes = _extract_source(bars, "close")
            series = {
                "hv": _calc_hv(
                    closes,
                    length=int(params["length"]),
                    annualization=int(params.get("annualization", 252)),
                )
            }
        elif tid == "BBW":
            # 布林带宽 BBW% = (upper - lower) / mid * 100%，用于识别波动率挤压（Squeeze）
            src_vals = _extract_source(bars, str(params.get("source", "close")))
            up, mid, lo = _calc_boll(
                src_vals,
                length=int(params["length"]),
                mult=float(params["mult"]),
                ddof=int(params.get("ddof", 0)),
            )
            bbw = [
                round((u - d) / m * 100.0, 4)
                if (u is not None and d is not None and m is not None and m > 0)
                else None
                for u, m, d in zip(up, mid, lo, strict=True)
            ]
            series = {"bbw": bbw}
        elif tid == "AMP":
            series = {"amp": _calc_amp(bars)}
        elif tid == "TR":
            # 名义换手率与自由换手率直接透传重采样阶段已对齐的字段
            series = {"tr": [_to_float(b.get("turnover_rate")) for b in bars]}
        elif tid == "TRF":
            series = {"trf": [_to_float(b.get("turnover_rate_f")) for b in bars]}
        elif tid == "L2_FLOW":
            d_net, c_short, c_long, l2_markers = _calc_l2_flow(
                bars,
                times,
                short=int(params["short"]),
                long=int(params["long"]),
                runup_pct=float(params["runup_pct"]),
                vol_mult=float(params["vol_mult"]),
                day_sell_pct=float(params["day_sell_pct"]),
                cum_sell_pct=float(params["cum_sell_pct"]),
                acc_amp10_max=float(params["acc_amp10_max"]),
                acc_act5_min=float(params["acc_act5_min"]),
                acc_act10_min=float(params["acc_act10_min"]),
                acc_cooldown=int(params["acc_cooldown"]),
                acc_min_amount_yuan=float(params["acc_min_amount_yuan"]),
                instance_id=inst.instance_id,
                emit_markers=inst.visible,
            )
            series = {"daily_net": d_net, "cum_short": c_short, "cum_long": c_long}
            markers.extend(l2_markers)
        else:
            raise ValueError(f"unhandled template_id: {tid}")

        entry = {
            "instance_id": inst.instance_id,
            "template_id": inst.template_id,
            "label": _format_label(inst, params),
            "params": params,
            "style": dict(inst.style),
            "visible": inst.visible,
            "pane": inst.resolved_pane,
            "series": series,
            "latest": _latest_non_null(series),
        }
        if inst.resolved_pane == "main":
            overlays.append(entry)
        else:
            panes.append(entry)

    return {
        "count": len(bars),
        "times": times,
        "overlays": overlays,
        "panes": panes,
        "markers": markers,
    }


def list_builtin_templates() -> list[dict[str, Any]]:
    """返回按模板 ID 排序的全部内置指标元数据列表，供 Web 前端指标配置器动态渲染参数表单。"""
    return [
        {
            "template_id": tid,
            "name": info["name"],
            "default_pane": info["default_pane"],
            "default_params": dict(info["default_params"]),
            "series_keys": list(info["series_keys"]),
        }
        for tid, info in sorted(BUILTIN_TEMPLATES.items())
    ]
