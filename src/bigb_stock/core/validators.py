"""交易计划确定性风控校验与规则兜底生成器。

所属层级：
    Core 基础设施层（复盘层 ``review`` 产出与盯盘层 ``monitor`` 消费之间的安全闸门）。

核心架构职责：
    1. **LLM 输出硬性数值护栏（``validate_trade_plan``）**：大语言模型在生成次日
       ``TradePlan`` 时可能发生数值幻觉（例如止损价高于买区、突破价低于现价、
       止损空间过大或开盘涨跌幅区间倒挂）。本模块在计划落盘前执行四重纯数学校验，
       拒绝非法计划进入盘中盯盘引擎；
    2. **确定性规则兜底（``build_fallback_trade_plan``）**：当 LLM 不可用、超时或
       校验失败时，依据客观行情锚点（收盘价、ATR14、EMA20、20 日高点、5 日低点）
       与股性模板参数生成严格满足拓扑与风控约束的降级计划，确保盘中不漏盯。
"""

from __future__ import annotations

from dataclasses import dataclass

from bigb_stock.core.contracts import TradePlan


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """交易计划校验结果对象。

    Attributes:
        valid: 是否全部通过硬性风控校验。
        errors: 未通过项的错误明细列表；通过时为空列表。
    """

    valid: bool
    errors: list[str]


def validate_trade_plan(
    plan: TradePlan,
    anchors: dict[str, float],
    archetype_cfg: dict | None = None,
) -> ValidationResult:
    """对次日交易计划执行确定性数值风控校验，拦截 LLM 幻觉输出。

    校验维度依次包括：
        0. 关键价位正数性校验；
        1. 严格价格拓扑顺序：``stop_loss_price < buy_zone_low <= buy_zone_high < breakout_price``；
        2. 相对参考收盘价（``anchors["close"]``）的合理偏离边界；
        3. 止损幅度上限（结合 2 倍 ATR 波动率与股性硬上限动态计算，防宽止损失控）；
        4. 集合竞价开盘涨幅区间合法性（[-10%, 10%] 且下限严格小于上限）及量比非负。

    Args:
        plan: 待校验的 ``TradePlan`` 实例。
        anchors: 客观行情锚点字典，至少包含 ``close``，可选 ``atr14``。
        archetype_cfg: 对应股性分类配置（如 ``default_stop_cap_pct``），缺省使用默认阈值。

    Returns:
        ``ValidationResult``，包含是否合法及所有命中的违规说明。
    """
    errors: list[str] = []
    ref_close = float(anchors.get("close", 0.0))
    atr14 = float(anchors.get("atr14", 0.0))
    # 缺少 ATR14 时采用 A 股常规个股日波幅 3.5% 作为保守默认值
    atr_pct = (atr14 / ref_close * 100.0) if (ref_close > 0 and atr14 > 0) else 3.5

    # 0. 基础正值检查：所有价格线必须严格为正
    if plan.stop_loss_price <= 0:
        errors.append("stop_loss_price must be > 0")
    if plan.buy_zone_low <= 0 or plan.buy_zone_high <= 0:
        errors.append("buy_zone_low and buy_zone_high must be > 0")
    if plan.breakout_price <= 0:
        errors.append("breakout_price must be > 0")

    # 1. 严格价格拓扑约束：止损位 < 买区下沿 <= 买区上沿 < 突破位，防止触发状态机逻辑矛盾
    if not (
        plan.stop_loss_price
        < plan.buy_zone_low
        <= plan.buy_zone_high
        < plan.breakout_price
    ):
        errors.append(
            "price topology invalid: require stop_loss_price < buy_zone_low <= buy_zone_high < breakout_price"
        )

    # 2. 相对信号日收盘价的偏离度护栏，拦截明显脱离当前价位的模型幻觉数字
    if ref_close > 0:
        if plan.buy_zone_high > ref_close * 1.15:
            errors.append(
                f"buy_zone_high ({plan.buy_zone_high:.2f}) > 1.15 * ref_close ({ref_close:.2f})"
            )
        if plan.buy_zone_low < ref_close * 0.75:
            errors.append(
                f"buy_zone_low ({plan.buy_zone_low:.2f}) < 0.75 * ref_close ({ref_close:.2f})"
            )
        if plan.breakout_price > ref_close * 1.25:
            errors.append(
                f"breakout_price ({plan.breakout_price:.2f}) > 1.25 * ref_close ({ref_close:.2f})"
            )

    # 3. 止损距离上限护栏：取股性配置硬上限（至少 10%）与 max(2*ATR%, 10%) 的较小值，并留 0.05% 浮点容差
    hard_cap_pct = float((archetype_cfg or {}).get("default_stop_cap_pct", 12.0))
    effective_cap = max(hard_cap_pct, 10.0)
    max_stop_pct = min(effective_cap, max(2.0 * atr_pct, 10.0))
    if plan.buy_zone_low > 0 and plan.stop_loss_price > 0:
        stop_dist_pct = (plan.buy_zone_low - plan.stop_loss_price) / plan.buy_zone_low * 100.0
        if stop_dist_pct > max_stop_pct + 0.05:
            errors.append(
                f"stop distance {stop_dist_pct:.2f}% exceeds guard limit {max_stop_pct:.2f}%"
            )

    # 4. 集合竞价开盘涨幅区间与盘中量比下限校验
    if plan.open_min_pct >= plan.open_max_pct:
        errors.append(f"open_min_pct ({plan.open_min_pct}) >= open_max_pct ({plan.open_max_pct})")
    if plan.open_min_pct < -10.0 or plan.open_max_pct > 10.0:
        errors.append("open range pct must stay within [-10, 10]")

    if plan.min_intraday_vol_ratio < 0:
        errors.append("min_intraday_vol_ratio must be >= 0")

    return ValidationResult(valid=len(errors) == 0, errors=errors)


def build_fallback_trade_plan(
    symbol: str,
    name: str,
    signal_date: str,
    plan_date: str,
    anchors: dict[str, float],
    archetype_name: str = "mid_small_elastic",
    archetype_cfg: dict | None = None,
    tv_url: str = "",
    chart_path: str = "",
    reason: str = "",
    market: str = "CN_A",
) -> TradePlan:
    """基于客观价格锚点生成确定性兜底交易计划（当 LLM 不可用或计划校验未通过时降级调用）。

    计算逻辑保证产出结果天然满足 ``validate_trade_plan`` 的拓扑与风控约束，
    并将状态显式标记为 ``status="fallback"`` 与 ``is_fallback=True`` 以便人工复核。

    Args:
        symbol: 标准证券代码（``code.exchange``）。
        name: 股票简称。
        signal_date: 信号生成交易日（``YYYYMMDD``）。
        plan_date: 计划执行交易日（通常为 T+1，``YYYYMMDD``）。
        anchors: 客观行情锚点字典，必须含正数 ``close``，可选 ``atr14`` / ``ema20`` / ``high_20`` / ``low_5``。
        archetype_name: 股性分类名称（如 ``mid_small_elastic``）。
        archetype_cfg: 股性模板参数字典（回踩倍数、突破缓冲、止损上限、开盘区间等）。
        tv_url: TradingView 快捷链接。
        chart_path: 本地复盘 K 线图路径。
        reason: 触发兜底的原因简述（将拼入摘要提示）。
        market: 市场代码，默认 ``"CN_A"``。

    Raises:
        ValueError: 当 ``anchors["close"] <= 0`` 无法建立价格基准时抛出。
    """
    cfg = archetype_cfg or {}
    close = float(anchors.get("close", 0.0))
    if close <= 0:
        raise ValueError(f"cannot build fallback plan without positive close for {symbol}")

    # 缺失次级锚点时按收盘价比例推导合理默认值，保证算法永不除零或崩溃
    atr14 = float(anchors.get("atr14", close * 0.03))
    if atr14 <= 0:
        atr14 = close * 0.03
    ema20 = float(anchors.get("ema20", close * 0.97))
    high_20 = float(anchors.get("high_20", close * 1.03))
    low_5 = float(anchors.get("low_5", close * 0.95))

    # 1. 回踩需求买区：以 EMA20 为中心钳制在 [0.92*close, 0.985*close]，按 ATR 倍数展开上下沿
    zone_half = atr14 * float(cfg.get("pullback_zone_atr_mult", 0.6))
    anchor_mid = max(min(ema20, close * 0.985), close * 0.92)
    buy_low = round(max(anchor_mid - zone_half * 0.5, close * 0.90), 2)
    buy_high = round(min(max(anchor_mid + zone_half * 0.5, buy_low + 0.01), close * 1.02), 2)
    if buy_high < buy_low:
        buy_high = buy_low

    # 2. 放量突破价：取 20 日高点加缓冲、买区上沿上浮 2%、收盘价上浮 1.5% 三者最大值，确保严格高于买区
    breakout_buf = float(cfg.get("breakout_buffer_pct", 0.6)) / 100.0
    breakout = round(max(high_20 * (1.0 + breakout_buf), buy_high * 1.02, close * 1.015), 2)

    # 3. 止损失效位：在 5 日低点下方与 ATR 止损位间取较保守值，但不得跌破股性硬上限约束，且严格低于买区下沿
    atr_mult = float(cfg.get("atr_stop_multiplier", 1.8))
    hard_cap = float(cfg.get("default_stop_cap_pct", 10.0)) / 100.0
    raw_stop = min(low_5 * 0.99, buy_low - atr14 * atr_mult * 0.5)
    min_allowed_stop = buy_low * (1.0 - min(hard_cap, max(2.0 * (atr14 / close), 0.095)))
    stop_loss = round(max(raw_stop, min_allowed_stop, 0.01), 2)
    if stop_loss >= buy_low:
        stop_loss = round(max(buy_low * 0.94, 0.01), 2)

    # 4. 预期目标位与集合竞价开盘容忍区间
    target = round(breakout + 2.0 * atr14, 2)
    open_min = float(cfg.get("open_min_pct", -3.0))
    open_max = float(cfg.get("open_max_pct", 5.0))

    tag_reason = f"（{reason}）" if reason else ""
    return TradePlan(
        market=market,
        symbol=symbol,
        name=name,
        signal_date=signal_date,
        plan_date=plan_date,
        archetype=archetype_name,
        status="fallback",
        is_fallback=True,
        open_min_pct=open_min,
        open_max_pct=open_max,
        buy_zone_low=buy_low,
        buy_zone_high=buy_high,
        breakout_price=breakout,
        stop_loss_price=stop_loss,
        target_price=target,
        min_intraday_vol_ratio=1.2,
        require_above_vwap=True,
        tv_url=tv_url,
        chart_path=chart_path,
        summary=f"[规则兜底]{tag_reason} 回踩需求区 [{buy_low:.2f}, {buy_high:.2f}] 或放量突破 {breakout:.2f}，失效位 {stop_loss:.2f}",
        risk_warnings=["AI复盘降级为规则计算，请结合K线图复核空间与量能"],
        notes="fallback deterministic plan",
    )
