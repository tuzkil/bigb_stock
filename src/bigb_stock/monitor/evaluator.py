"""盘中 T+1 三段式实时纪律评估器模块（bigb_stock.monitor.evaluator）。

所属层级：盘中实时监控层（``bigb-monitor``，严格零重依赖）。
核心业务规则：
1. **9:25 集合竞价初审**：自动拦截一字/顶格高开（>=9.8%）、超上限追高（>open_max_pct）与低开破位
   （<open_min_pct 或 <=stop_loss_price），命中即置为 ``invalidated`` 避免盘中无效干扰；
2. **盘中结构失效硬闸门**：现价触及或跌破 ``stop_loss_price`` 立即作废计划并发 ``critical`` 告警，
   严防放量跌破需求区时继续触发买入提醒（防接飞刀）；
3. **分时承接与量能二次确认**：仅当满足分时均价 VWAP 承接（允许 0.3% 盘中毛刺容差）及盘中量比阈值时，
   才触发需求买区或突破位告警，并按 ``(symbol, kind)`` 维度冷却去重防止刷屏。
"""

from __future__ import annotations

import time
from datetime import datetime

from bigb_stock.core.contracts import (
    AlertMessage,
    ExternalAlertEvent,
    MarketEvent,
    QuoteTick,
    TradePlan,
)
from bigb_stock.markets import TZ_SHANGHAI, CNAStockMarket
from bigb_stock.monitor.state import SymbolIntradayState


class PlanEvaluator:
    """T+1 三段式实时纪律评估器：
    1) 9:25 集合竞价初审（剔除一字涨停、高开追高与大幅低开破位）；
    2) 9:30~14:55 触达需求区或突破位监控；
    3) 结合分时均价 VWAP 与盘中量比二次确认，防触碰即接飞刀，并带冷却去重。
    """

    def __init__(self, cooldown_sec: float = 300.0) -> None:
        """初始化纪律评估器。

        参数:
            cooldown_sec: 同一标的、同一告警类型的去重冷却秒数（默认 300 秒）。
        """
        self.cooldown_sec = cooldown_sec
        # 按 (symbol, kind) 记录上次告警的单调时间戳，避免重复刷屏
        self._last_fired: dict[tuple[str, str], float] = {}
        # 记录当日已完成集合竞价初审的标的集合，确保每票每日仅初审一次
        self._auction_checked: set[str] = set()
        self._market = CNAStockMarket()

    def reset_daily(self) -> None:
        """跨交易日切换时清空竞价检查记录与告警冷却窗口。"""
        self._last_fired.clear()
        self._auction_checked.clear()

    def _in_cooldown(self, symbol: str, kind: str, now_ts: float) -> bool:
        """判断指定标的与告警类型是否处于冷却期；若已过冷却期则立即刷新触发时间并返回 ``False``。"""
        prev = self._last_fired.get((symbol, kind), 0.0)
        if now_ts - prev < self.cooldown_sec:
            return True
        self._last_fired[(symbol, kind)] = now_ts
        return False

    def evaluate_auction(self, plan: TradePlan, tick: QuoteTick) -> AlertMessage | None:
        """执行 9:25 集合竞价初审，决定当日计划继续监控还是直接作废。

        参数:
            plan: 标的当日交易计划（若触及作废条件会就地将 ``plan.status`` 置为 ``"invalidated"``）。
            tick: 集合竞价窗口内采集的实时行情快照。

        返回:
            竞价作废或通过的通知消息；若该标的当日已审过、已作废或昨收/参考价无效则返回 ``None``。
        """
        if plan.symbol in self._auction_checked or plan.status == "invalidated":
            return None
        if tick.pre_close <= 0:
            return None

        # 集合竞价阶段若 open_price 尚未填值，回退使用最新撮合价 last_price 作为参考开盘价
        ref_price = tick.open_price if tick.open_price > 0 else tick.last_price
        if ref_price <= 0:
            return None

        open_pct = round((ref_price / tick.pre_close - 1.0) * 100.0, 2)
        self._auction_checked.add(plan.symbol)

        # 规则 1：一字或顶格高开（>=9.8%），买不到或盈亏比极差，直接作废今日计划
        if open_pct >= 9.8:
            plan.status = "invalidated"
            return AlertMessage(
                level="info",
                title=f"竞价作废：{plan.symbol} {plan.name} 一字/顶格高开 ({open_pct:+.2f}%)",
                body="集合竞价接近或封死涨停难以按计划成交，今日停止监控该标的。",
                symbol=plan.symbol,
                tv_url=plan.tv_url,
            )

        # 规则 2：高开幅度超过计划允许上限，防情绪化追高
        if open_pct > plan.open_max_pct:
            plan.status = "invalidated"
            return AlertMessage(
                level="info",
                title=f"竞价作废：{plan.symbol} {plan.name} 高开过猛 ({open_pct:+.2f}% > {plan.open_max_pct:+.1f}%)",
                body="开盘超出允许追高上限，计划自动失效，避免盲目追高。",
                symbol=plan.symbol,
                tv_url=plan.tv_url,
            )

        # 规则 3：大幅低开或开盘即跌破结构止损位，逻辑已破坏
        if open_pct < plan.open_min_pct or ref_price <= plan.stop_loss_price:
            plan.status = "invalidated"
            return AlertMessage(
                level="info",
                title=f"竞价作废：{plan.symbol} {plan.name} 低开破位 ({open_pct:+.2f}%)",
                body=f"开盘 {ref_price:.2f} 低于允许下限或已跌破结构止损位 {plan.stop_loss_price:.2f}，计划自动作废。",
                symbol=plan.symbol,
                tv_url=plan.tv_url,
            )

        # 竞价落入健康区间：保留监控状态并通知当日重点观察价位
        return AlertMessage(
            level="info",
            title=f"竞价通过：{plan.symbol} {plan.name} 开盘 {ref_price:.2f} ({open_pct:+.2f}%)",
            body=f"落入允许区间 [{plan.open_min_pct:+.1f}%, {plan.open_max_pct:+.1f}%]，盘中监控买区 [{plan.buy_zone_low:.2f}, {plan.buy_zone_high:.2f}] / 突破 {plan.breakout_price:.2f}。",
            symbol=plan.symbol,
            tv_url=plan.tv_url,
        )

    def evaluate_event(
        self,
        plan: TradePlan,
        event: MarketEvent,
        state: SymbolIntradayState | None,
        now_ts: float | None = None,
    ) -> AlertMessage | None:
        """对单条实时事件执行完整的交易纪律评估。

        参数:
            plan: 当前标的的交易计划；若触发止损会被就地标记为 ``"invalidated"``。
            event: 标准化事件（支持 ``ExternalAlertEvent`` 与 ``QuoteTick``）。
            state: ``IntradayStateEngine`` 维护的实时分时状态（用于取 VWAP 与盘中量比）。
            now_ts: 可选单调时钟时间戳（秒），供离线回放与单测注入确定性冷却时间；
                默认使用 ``time.monotonic()`` 避免 NTP 校时引起冷却错乱。

        返回:
            命中规则且未在冷却期内的 ``AlertMessage``，否则返回 ``None``。
        """
        if plan.status == "invalidated":
            return None
        ts_now = now_ts if now_ts is not None else time.monotonic()

        # 外部警报通道（如 TradingView 画线 Webhook）：按 trigger_name 独立冷却后直接联动推送
        if isinstance(event, ExternalAlertEvent):
            if self._in_cooldown(plan.symbol, f"ext:{event.trigger_name}", ts_now):
                return None
            return AlertMessage(
                level="trigger",
                title=f"外部警报联动：{plan.symbol} {plan.name} [{event.trigger_name}]",
                body=f"来源 {event.source} | 触发价 {event.price:.2f} | {event.message}",
                symbol=plan.symbol,
                tv_url=plan.tv_url,
            )

        if not isinstance(event, QuoteTick):
            return None

        # 解析事件时间戳，用于判断当前是否处于集合竞价窗口；异常格式回退至上海当前时间
        try:
            ev_dt = datetime.fromisoformat(event.timestamp)
        except ValueError:
            ev_dt = datetime.now(TZ_SHANGHAI)

        if self._market.is_auction_window(ev_dt):
            return self.evaluate_auction(plan, event)

        price = event.last_price
        if price <= 0:
            return None

        # 1. 止损失效告警（最高优先级：防止在放量跌破需求区时继续提示买入）
        if plan.stop_loss_price > 0 and price <= plan.stop_loss_price:
            plan.status = "invalidated"
            if self._in_cooldown(plan.symbol, "stop_loss", ts_now):
                return None
            return AlertMessage(
                level="critical",
                title=f"结构失效：{plan.symbol} {plan.name} 跌破止损位 {plan.stop_loss_price:.2f}",
                body=f"现价 {price:.2f} 触及或跌破失效位 {plan.stop_loss_price:.2f}，计划自动作废，切勿接飞刀。",
                symbol=plan.symbol,
                tv_url=plan.tv_url,
            )

        # 优先使用分时状态引擎维护的平滑 VWAP / 量比；缺失时退回单帧快照
        vwap = state.vwap if (state and state.vwap > 0) else price
        vol_ratio = state.intraday_vol_ratio if state else event.vol_ratio
        # 分时均价承接判断预留 0.3%（* 0.997）毛刺容差，避免贴均价线震荡漏报
        vwap_ok = (not plan.require_above_vwap) or (price >= vwap * 0.997)
        vol_ok = (plan.min_intraday_vol_ratio <= 0) or (vol_ratio >= plan.min_intraday_vol_ratio)

        # 2. 触及需求买区 + 分时承接与量能确认
        if plan.buy_zone_low > 0 and plan.buy_zone_low <= price <= plan.buy_zone_high:
            if vwap_ok and vol_ok and not self._in_cooldown(plan.symbol, "demand_buy", ts_now):
                return AlertMessage(
                    level="trigger",
                    title=f"需求区买点：{plan.symbol} {plan.name} @ {price:.2f}",
                    body=(
                        f"回踩需求区 [{plan.buy_zone_low:.2f}, {plan.buy_zone_high:.2f}] 且站稳分时均价({vwap:.2f})，"
                        f"盘中量比 {vol_ratio:.2f}x | 止损 {plan.stop_loss_price:.2f}"
                    ),
                    symbol=plan.symbol,
                    tv_url=plan.tv_url,
                )

        # 3. 放量突破确认位
        if plan.breakout_price > 0 and price >= plan.breakout_price:
            if vwap_ok and vol_ok and not self._in_cooldown(plan.symbol, "breakout_buy", ts_now):
                return AlertMessage(
                    level="trigger",
                    title=f"突破买点：{plan.symbol} {plan.name} 突破 {plan.breakout_price:.2f} (现价 {price:.2f})",
                    body=(
                        f"分时均价 {vwap:.2f} 之上放量突破（量比 {vol_ratio:.2f}x）| "
                        f"止损参考 {plan.stop_loss_price:.2f} | {plan.summary}"
                    ),
                    symbol=plan.symbol,
                    tv_url=plan.tv_url,
                )

        return None
