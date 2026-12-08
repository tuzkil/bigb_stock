"""极轻异步盘中盯盘主控循环模块（bigb_stock.monitor.runner）。

所属层级：盘中实时监控层，运行于 ``bigb-monitor`` 容器（内存预算上限 192MB）。
架构红线与核心能力：
- **零重依赖红线**：仅依赖标准库 ``asyncio``、``httpx`` 与轻量内核模块，绝不引入数据湖/ML 重包；
- **非交易时段自动休眠**：周末、``holidays.json`` 节假日及 09:15~15:05 以外时段自动降频休眠，零无谓拉流；
- **跨午夜自动切换与状态重置**：常驻进程跨日时自动清空盘中 VWAP/K 线状态、重置竞价与冷却记录，并切至当日 ``trade_plans/YYYYMMDD.json``；
- **双源容灾与死信心跳**：主行情源连续失败达阈值后自动切至备源并发送 ``critical`` 告警，活跃时段持续原子刷新 ``monitor_heartbeat.json`` 供外部看门狗探活；
- **TradingView Webhook 联动**：可选挂载纯标准库轻量 HTTP 服务，将画线警报注入同一条评估流水线。
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Iterable
from datetime import datetime, time
from pathlib import Path

from loguru import logger

from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.contracts import AlertMessage, MarketEvent, TradePlan
from bigb_stock.core.notifier import NotificationRouter
from bigb_stock.markets import TZ_SHANGHAI, CNAStockMarket
from bigb_stock.monitor.adapters import (
    EastmoneyPollAdapter,
    QMTBridgeAdapter,
    SinaPollAdapter,
    TdxPollAdapter,
    TencentPollAdapter,
    TradingViewWebhookHandler,
)
from bigb_stock.monitor.adapters.tv_webhook import start_tv_webhook_server
from bigb_stock.monitor.evaluator import PlanEvaluator
from bigb_stock.monitor.events import FeedAdapter
from bigb_stock.monitor.sinks import AlertSink, ExecutionSink
from bigb_stock.monitor.state import IntradayStateEngine
from bigb_stock.monitor.watch_loader import WatchLoader


def is_monitor_active_time(
    now_dt: datetime,
    market: CNAStockMarket | None = None,
    holidays: set[str] | None = None,
) -> bool:
    """判断当前是否处于 A 股交易日盘中活跃窗（09:15~15:05），周末/节假日/盘后返回 ``False`` 自动休眠。

    参数:
        now_dt: 当前时间戳（若带时区则自动换算至上海时间 ``Asia/Shanghai``）。
        market: 预留市场对象参数（保持多市场扩展签名一致）。
        holidays: 可选法定休市日期集合（8 位紧凑格式 ``YYYYMMDD``）。
    """
    local_dt = now_dt.astimezone(TZ_SHANGHAI) if now_dt.tzinfo else now_dt
    # 周六(5)/周日(6) 必然休市
    if local_dt.weekday() >= 5:
        return False
    ymd = local_dt.strftime("%Y%m%d")
    if holidays and ymd in holidays:
        return False
    t = local_dt.time()
    # 09:15 起覆盖集合竞价，15:05 留出收盘后 5 分钟尾部行情缓冲
    return time(9, 15) <= t <= time(15, 5)


def _load_holidays_file(workspace_dir: Path) -> set[str]:
    """从 ``workspace/holidays.json`` 容错加载休市日期集合（支持列表或 ``{"holidays": [...]}`` 结构）。

    说明：为遵守 ``monitor/`` 零重依赖红线，不查询 DuckDB ``trade_cal``，
    而是读取由批处理层同步落盘的轻量 JSON 节假日表；文件缺失或损坏时安全回退为空集合。
    """
    p = workspace_dir / "holidays.json"
    if not p.exists():
        return set()
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw = raw.get("holidays") or []
        if not isinstance(raw, list):
            return set()
        return {str(d).replace("-", "")[:8] for d in raw if d}
    except Exception:
        return set()


class MonitorRunner:
    """极轻异步盘中盯盘主控循环：非交易时段自动休眠 + 跨日计划自动切换 + 热重载 + 主备源故障切换 + TV Webhook。"""

    def __init__(
        self,
        cfg: AppConfig,
        watch_loader: WatchLoader,
        primary_adapter: FeedAdapter,
        fallback_adapter: FeedAdapter | None = None,
        sink: ExecutionSink | None = None,
        notifier: NotificationRouter | None = None,
        evaluator: PlanEvaluator | None = None,
        state_engine: IntradayStateEngine | None = None,
        enforce_trading_hours: bool = True,
        holidays: set[str] | None = None,
        clock: Callable[[], datetime] | None = None,
        idle_sleep_sec: float = 30.0,
        heartbeat_interval_sec: float = 60.0,
    ) -> None:
        """初始化盘中盯盘主控实例。

        参数:
            cfg: 应用全局配置（轮询间隔、冷却秒数、workspace 路径、TV Webhook 配置等）。
            watch_loader: 交易计划与人工自选热加载器。
            primary_adapter: 主实时行情源适配器。
            fallback_adapter: 可选备用实时行情源适配器，供主源断流时自动接管。
            sink: 可选触发执行出口，未传且提供 ``notifier`` 时默认构造 ``AlertSink``。
            notifier: 通知路由器实例。
            evaluator: 可选自定义纪律评估器。
            state_engine: 可选自定义盘中分时状态引擎。
            enforce_trading_hours: 是否强制限制仅在交易时段拉流（离线压测/调试可置 ``False``）。
            holidays: 外部显式注入的休市日期集合；为 ``None`` 时自动从 ``workspace/holidays.json`` 加载。
            clock: 可注入时钟函数（默认返回上海当前时间），便于单测确定性模拟跨午夜与休眠唤醒。
            idle_sleep_sec: 非交易时段休眠轮询间隔（秒）。
            heartbeat_interval_sec: 心跳文件节流刷新间隔（秒，默认 60 秒）。
        """
        self.cfg = cfg
        self.watch_loader = watch_loader
        self.primary = primary_adapter
        self.fallback = fallback_adapter
        self.notifier = notifier
        self.sink = sink or (AlertSink(notifier) if notifier else None)
        self.evaluator = evaluator or PlanEvaluator(cooldown_sec=cfg.alert_cooldown_sec)
        self.state_engine = state_engine or IntradayStateEngine()
        self.enforce_trading_hours = enforce_trading_hours
        # 标记是否由外部显式注入节假日表，避免跨日刷新时误覆盖测试夹具
        self._custom_holidays = holidays is not None
        self.holidays = holidays if holidays is not None else _load_holidays_file(cfg.workspace_dir)
        self._clock = clock or (lambda: datetime.now(TZ_SHANGHAI))
        self.idle_sleep_sec = idle_sleep_sec
        self.heartbeat_interval_sec = heartbeat_interval_sec
        self.heartbeat_path = cfg.workspace_dir / "monitor_heartbeat.json"
        self._last_heartbeat_at: datetime | None = None
        self._market = CNAStockMarket()
        self._plans: dict[str, TradePlan] = {}
        self._current_plan_date: str | None = None

    @classmethod
    def from_configs(
        cls,
        cfg: AppConfig,
        src_cfg: SourcesConfig,
        notifier: NotificationRouter,
        plan_date: str | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> MonitorRunner:
        """从 ``settings.toml`` 与 ``sources.toml`` 工厂构建生产级 ``MonitorRunner``。

        说明：自动启用 ``WatchLoader`` 的动态目录模式以支持跨午夜切换，并按 ``realtime_primary`` /
        ``realtime_fallback`` 装配主备实时行情适配器（主备相同时不重复挂载备源）。
        """
        plans_dir = cfg.workspace_dir / "trade_plans"
        initial_date = (plan_date or (clock() if clock else datetime.now(TZ_SHANGHAI)).strftime("%Y%m%d")).replace("-", "")[:8]
        loader = WatchLoader(
            plans_path=plans_dir / f"{initial_date}.json",
            manual_watch_path=cfg.workspace_dir / "manual_watch.json",
            plans_dir=plans_dir,
        )

        def _build_adapter(name: str) -> FeedAdapter:
            """按源名称实例化对应实时行情适配器（支持 tencent / sina / eastmoney / tdx / qmt）。"""
            key = str(name or "tencent").strip().lower()
            nuc_cfg = getattr(cfg, "nuc_bridge", None)
            if key == "qmt" and nuc_cfg is not None and getattr(nuc_cfg, "enabled", False):
                return QMTBridgeAdapter(nuc_cfg, poll_interval_sec=min(1.5, cfg.poll_interval_sec))
            if key == "sina":
                return SinaPollAdapter(poll_interval_sec=cfg.poll_interval_sec)
            if key == "eastmoney":
                return EastmoneyPollAdapter(poll_interval_sec=cfg.poll_interval_sec)
            if key == "tdx":
                return TdxPollAdapter(poll_interval_sec=cfg.poll_interval_sec)
            return TencentPollAdapter(poll_interval_sec=cfg.poll_interval_sec)

        primary = _build_adapter(src_cfg.realtime_primary)
        fallback = _build_adapter(src_cfg.realtime_fallback) if src_cfg.realtime_fallback != src_cfg.realtime_primary else None
        return cls(
            cfg=cfg,
            watch_loader=loader,
            primary_adapter=primary,
            fallback_adapter=fallback,
            notifier=notifier,
            clock=clock,
        )

    def reload_plans(self, plan_date: str, force: bool = False) -> dict[str, TradePlan]:
        """按交易日加载/热重载交易计划；若检测到跨日切换则同步重置当日全部内存态。

        跨午夜联动动作：
        1. 清空 ``IntradayStateEngine`` 的昨日 VWAP 与分钟 K 线缓存；
        2. 重置 ``PlanEvaluator`` 的竞价已审集合与冷却窗口；
        3. 若非自定义节假日注入，顺带刷新 ``holidays.json`` 以捕获新发布的休市日历；
        4. 强制从 ``WatchLoader`` 重新载入新交易日计划与人工自选。
        """
        td = plan_date.strip().replace("-", "")[:8]
        date_changed = self._current_plan_date is not None and td != self._current_plan_date
        if date_changed:
            logger.info(f"检测到跨日切换 ({self._current_plan_date} -> {td})，重置盘中状态并切换当日交易计划")
            self.state_engine.reset()
            self.evaluator.reset_daily()
            if not self._custom_holidays:
                self.holidays = _load_holidays_file(self.cfg.workspace_dir)
            force = True
        self._plans = self.watch_loader.load(plan_date=td, force=force)
        self._current_plan_date = td
        return self._plans

    def active_symbols(self) -> list[str]:
        """返回当前仍处于有效监控状态（未 ``invalidated``）的标的代码列表，供行情流动态订阅。"""
        return [sym for sym, p in self._plans.items() if p.status != "invalidated"]

    def write_heartbeat(
        self,
        now_dt: datetime | None = None,
        *,
        source: str = "",
        force: bool = False,
    ) -> bool:
        """在活跃交易时段原子刷新 ``workspace/monitor_heartbeat.json``（默认 60 秒节流，事件周期可强制刷新）。

        参数:
            now_dt: 心跳记录时间，默认取内部时钟当前时刻。
            source: 当前实际工作的行情源名称（便于外部健康检查识别是否处于备源容灾态）。
            force: 为 ``True`` 时跳过节流阈值立即落盘。

        返回:
            本次是否实际执行了文件写入（被节流跳过时返回 ``False``）。
        """
        # 延迟导入 watchdog，避免 runner 与 watchdog 之间产生模块初始化循环依赖
        from bigb_stock.monitor.watchdog import write_heartbeat_atomic

        ts = now_dt or self._clock()
        if (
            not force
            and self._last_heartbeat_at is not None
            and (ts - self._last_heartbeat_at).total_seconds() < self.heartbeat_interval_sec
        ):
            return False
        write_heartbeat_atomic(
            self.heartbeat_path,
            now_dt=ts,
            status="running",
            active_symbols=len(self.active_symbols()),
            source=source or self.primary.name,
            plan_date=self._current_plan_date or ts.strftime("%Y%m%d"),
        )
        self._last_heartbeat_at = ts
        return True

    def process_event(self, event: MarketEvent, now_ts: float | None = None) -> AlertMessage | None:
        """执行单条实时事件的核心处理管线：更新分时状态 -> 纪律规则评估 -> 触发执行出口。"""
        state, _closed_bar = self.state_engine.update(event)
        plan = self._plans.get(event.symbol)
        if plan is None:
            return None
        alert = self.evaluator.evaluate_event(plan, event, state, now_ts=now_ts)
        if alert is not None and self.sink is not None:
            self.sink.emit(alert, plan=plan, event=event)
        return alert

    def process_events_batch(self, events: Iterable[MarketEvent], plan_date: str) -> list[AlertMessage]:
        """进程内同步回放一批行情事件（便于单元测试与离线盘中回放，步进模拟 3 秒冷却时钟）。"""
        self.reload_plans(plan_date=plan_date, force=False)
        alerts: list[AlertMessage] = []
        for idx, ev in enumerate(events):
            res = self.process_event(ev, now_ts=float(idx) * 3.0)
            if res is not None:
                alerts.append(res)
        return alerts

    async def run_forever(
        self,
        max_failures_before_switch: int = 3,
        max_cycles: int | None = None,
    ) -> None:
        """启动盘中常驻异步盯盘循环，直到进程取消或达到 ``max_cycles`` 上限。

        参数:
            max_failures_before_switch: 主行情源连续异常达到该次数后自动切至备源并发告警。
            max_cycles: 可选最大外层循环次数（生产常驻传 ``None``，测试可设有限值避免死循环）。
        """
        current = self.primary
        failures = 0
        was_sleeping = False
        cycles = 0

        # 按配置按需挂载纯标准库 TradingView Webhook 服务，与主行情流共享 process_event 评估入口
        tv_server = None
        if self.cfg.tv_webhook_enabled and self.cfg.tv_webhook_token:
            wh = TradingViewWebhookHandler(self.cfg.tv_webhook_token)
            tv_server = await start_tv_webhook_server(
                "0.0.0.0",
                self.cfg.tv_webhook_port,
                wh,
                on_event=self.process_event,
            )
            logger.info(f"TV Webhook 已挂载监听端口 {self.cfg.tv_webhook_port}")

        try:
            while max_cycles is None or cycles < max_cycles:
                cycles += 1
                now_dt = self._clock()
                # 非交易时段低功耗休眠：避免盘后/周末/节假日无效轮询外部免费接口触发风控
                if self.enforce_trading_hours and not is_monitor_active_time(now_dt, self._market, self.holidays):
                    if not was_sleeping:
                        logger.info("非交易时段，bigb-monitor 进入低功耗休眠")
                        was_sleeping = True
                    await asyncio.sleep(self.idle_sleep_sec)
                    continue

                if was_sleeping:
                    logger.info("进入交易时段，bigb-monitor 恢复实时盯盘")
                    was_sleeping = False

                # 每轮活跃周期先对齐当日交易计划并刷新心跳，确保空监控池时看门狗仍知进程存活
                today = now_dt.strftime("%Y%m%d")
                self.reload_plans(today)
                self.write_heartbeat(now_dt, source=current.name, force=True)
                if not self.active_symbols():
                    # 无待监控标的时按较短间隔休眠（不大于心跳周期），既省流量又保证热添加自选快速生效
                    wait_sec = min(self.cfg.watch_reload_interval_sec, self.heartbeat_interval_sec)
                    await asyncio.sleep(wait_sec)
                    continue
                try:
                    async for ev in current.stream(self.active_symbols):
                        loop_now = self._clock()
                        # 若流消费期间走出交易时段（如跨过 15:05），立即跳出拉流循环切入休眠
                        if self.enforce_trading_hours and not is_monitor_active_time(
                            loop_now, self._market, self.holidays
                        ):
                            break
                        # 流内实时检测跨午夜与文件 mtime 变化，做到不中断连接即可切换计划与热重载
                        loop_today = loop_now.strftime("%Y%m%d")
                        if loop_today != today:
                            today = loop_today
                            self.reload_plans(today, force=True)
                        elif self.watch_loader.has_changed(today):
                            self.reload_plans(today)
                        self.write_heartbeat(loop_now, source=current.name, force=True)
                        self.process_event(ev)
                        # 一旦成功消费一帧有效行情即清零连续故障计数
                        failures = 0
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    failures += 1
                    logger.error(f"实时行情源 {current.name} 异常 ({failures}): {exc}")
                    # 双源容灾切换闸门：仅在当前仍使用主源且备源存在、连续失败达阈值时触发切换并推送严重告警
                    if failures >= max_failures_before_switch and self.fallback is not None and current is self.primary:
                        msg = AlertMessage(
                            level="critical",
                            title=f"行情断流告警：主源 {self.primary.name} 切换至备源 {self.fallback.name}",
                            body=f"连续失败 {failures} 次: {exc}",
                        )
                        if self.sink:
                            self.sink.emit(msg)
                        current = self.fallback
                        failures = 0
                    # 异常后短暂退避 2 秒，避免网络抖动时高频重试打爆 CPU/日志
                    await asyncio.sleep(2.0)
        finally:
            if tv_server is not None:
                tv_server.close()
                await tv_server.wait_closed()
