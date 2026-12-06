"""M8 自定义周期收线警报调度器。

所属层级：
    指标与盘中事件驱动层（``bigb_stock.indicators``）。

核心职责与业务规则：
    1. **交易时段精确收线对齐**：依据 A 股连续竞价时段（09:30-11:30、13:00-15:00，共 240 分钟）计算任意
       ``1m..240m``（如 ``8m``、``15m``）的当日收线时间表，与 ``resampler._bucket_end_hhmm`` 保持 100% 桶对齐，
       自动跳过午休并确保尾桶在 15:00 收口不跨日。
    2. **收盘触发与最新 K 线评估**：仅在真实收线时刻（或 ``force=True`` 演练模式）对开启警报的 DSL 指标执行求值，
       且仅提取 ``is_latest=True`` 的最新一根已收盘 K 线信号，避免把历史信号误报为实时触发。
    3. **防重复推送去重**：在调度器生命周期内按 ``(code, exchange, indicator_id, bar_close_time)`` 去重，
       同一标的一根收线仅触发一次推送与落库；跨日通过 ``reset_daily()`` 清理缓存。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import Any

from loguru import logger

from bigb_stock.core.contracts import AlertMessage
from bigb_stock.core.notifier import NotificationRouter
from bigb_stock.indicators.dsl import DSLError, evaluate_dsl
from bigb_stock.indicators.resampler import parse_timeframe
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.storage_pg.repo import BigBRepository

# 行情拉取函数签名别名：支持函数对象或带 load_bars 方法的服务对象
BarsFetcherFn = Callable[..., Any]


def list_bar_close_times(timeframe_min: int) -> list[str]:
    """按 A 股连续交易时段 (09:30-11:30, 13:00-15:00) 列出自定义分钟周期当日全部收盘时刻 ``HH:MM``。

    与 ``indicators/resampler.py`` 的 ``_bucket_end_hhmm`` 保持 100% 桶对齐：
    跳过 11:31-12:59 午休，尾桶于 15:00 收口不跨日（例如 ``8m`` 当日共 30 根收线时刻，首根 ``09:38``、末根 ``15:00``）。

    Args:
        timeframe_min: 自定义分钟步长，合法范围为 ``1..240``。

    Returns:
        按时间升序排列的 ``HH:MM`` 收线时刻列表。

    Raises:
        ValueError: 当 ``timeframe_min`` 不在 ``1..240`` 范围内时抛出。
    """
    step = int(timeframe_min)
    if step < 1 or step > 240:
        raise ValueError(f"timeframe_min must be in 1..240, got {timeframe_min}")

    times: list[str] = []
    bucket_idx = 0
    # 全天共 240 个连续交易分钟（上午 0..119，下午 120..239），逐桶计算收盘偏移量
    while bucket_idx * step < 240:
        # 尾桶若超出 240（如 7m 的最后一桶），强制截断至 240（即 15:00 收盘）
        end_offset = min((bucket_idx + 1) * step, 240)
        if end_offset <= 120:
            # 上午场：09:30 起顺延 end_offset 分钟（09:31 ~ 11:30）
            total_min = 9 * 60 + 30 + end_offset
        else:
            # 下午场：跳过 90 分钟午休，从 13:00 起顺延 (end_offset - 120) 分钟（13:01 ~ 15:00）
            total_min = 13 * 60 + (end_offset - 120)
        times.append(f"{total_min // 60:02d}:{total_min % 60:02d}")
        bucket_idx += 1
    return times


def is_bar_close_time(
    now_dt: datetime,
    timeframe_min: int,
    *,
    holidays: set[str] | frozenset[str] | None = None,
) -> str | None:
    """判断当前时刻是否为自定义分钟周期的真实收线时刻。

    自动将输入时间归一化至上海时区，排除周末、法定节假日、集合竞价（09:30）及午休时段。

    Args:
        now_dt: 待检查的时刻（无时区信息时默认按上海时区解释）。
        timeframe_min: 分钟周期步长（``1..240``）。
        holidays: 休市日期集合（``YYYYMMDD`` 格式）。

    Returns:
        若恰好处于某根 K 线的收盘分钟，返回 ``YYYY-MM-DD HH:MM`` 格式的收线键；否则返回 ``None``。
    """
    now_sh = now_dt.replace(tzinfo=TZ_SHANGHAI) if now_dt.tzinfo is None else now_dt.astimezone(TZ_SHANGHAI)
    # 周六/周日直接跳过
    if now_sh.weekday() >= 5:
        return None
    ymd = now_sh.strftime("%Y%m%d")
    if holidays and ymd in holidays:
        return None

    hhmm = now_sh.strftime("%H:%M")
    # 仅允许连续交易收盘分钟触发：上午 09:31-11:30、下午 13:01-15:00；
    # 09:30（开盘集合竞价）、13:00（下午开盘瞬间）及 11:31-12:59 午休绝不触发
    total_min = now_sh.hour * 60 + now_sh.minute
    in_am = (9 * 60 + 31) <= total_min <= (11 * 60 + 30)
    in_pm = (13 * 60 + 1) <= total_min <= (15 * 60)
    if not (in_am or in_pm):
        return None

    close_set = set(list_bar_close_times(timeframe_min))
    if hhmm in close_set:
        return f"{now_sh.strftime('%Y-%m-%d')} {hhmm}"
    return None


def _extract_bars_list(raw: Any) -> list[dict[str, Any]]:
    """兼容不同形态的 K 线返回值（字典包装 ``{"bars": [...]}`` 或直接列表），统一提取为字典列表。"""
    if raw is None:
        return []
    if isinstance(raw, Mapping) and "bars" in raw:
        return list(raw["bars"] or [])
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        return [dict(b) for b in raw]
    return []


class BarCloseAlertScheduler:
    """M8 盘中自定义周期收线警报调度器。

    仅在每个自定义周期（如 ``8m``、``15m``、``1D``）真实收线时刻对启用 ``alert_enabled=True`` 的
    DSL 指标评估自选股最新一根已完成 K 线，按 ``(code, exchange, indicator_id, bar_time)`` 去重防重复刷屏，
    将命中信号持久化到 ``alert_history`` 并通过 ``NotificationRouter`` 推送。
    """

    def __init__(
        self,
        repo: BigBRepository,
        bars_service: BarsFetcherFn | Any,
        *,
        notifier: NotificationRouter | None = None,
        holidays: set[str] | frozenset[str] | None = None,
        bar_limit: int = 120,
    ) -> None:
        """初始化收线警报调度器。

        Args:
            repo: PostgreSQL 业务仓储，用于读取自定义指标、自选股及持久化 ``alert_history``。
            bars_service: 行情拉取回调或实现 ``load_bars(code, exchange, tf, limit)`` 的服务实例。
            notifier: 可选多渠道通知路由器；为 ``None`` 时仅落库不发外部通知。
            holidays: 休市日集合（支持 ``YYYYMMDD`` 或 ``YYYY-MM-DD``，内部统一归一化为 8 位数字）。
            bar_limit: 每次评估拉取的历史 K 线根数，最低钳制为 20 根以满足常见均线/指标预热窗口。
        """
        self.repo = repo
        self.bars_service = bars_service
        self.notifier = notifier
        self.holidays: set[str] = {d.replace("-", "")[:8] for d in (holidays or set())}
        self.bar_limit = max(20, int(bar_limit))
        # 进程内去重集合：键为 (code, exchange, indicator_id, bar_close_key)
        self._fired_keys: set[tuple[str, str, int, str]] = set()

    def reset_daily(self) -> None:
        """跨交易日重置收线警报去重缓存，防止内存随运行天数无限增长。"""
        self._fired_keys.clear()

    def _fetch_bars(self, code: str, exchange: str, tf: str) -> list[dict[str, Any]]:
        """通过可调用函数或 ``load_bars`` 接口拉取指定标的与周期的 K 线序列。"""
        if callable(self.bars_service):
            raw = self.bars_service(code=code, exchange=exchange, tf=tf, limit=self.bar_limit)
        elif hasattr(self.bars_service, "load_bars"):
            raw = self.bars_service.load_bars(code=code, exchange=exchange, tf=tf, limit=self.bar_limit)
        else:
            raise TypeError("bars_service must be callable or implement load_bars(code, exchange, tf, limit)")
        return _extract_bars_list(raw)

    def evaluate_tick(
        self,
        now_dt: datetime | None = None,
        *,
        force: bool = False,
    ) -> list[dict[str, Any]]:
        """在当前调度时刻评估所有到点收线的自定义指标，返回本次新触发的警报列表。

        执行流程：
            1. 校验交易日历（周末/休市日默认短路，``force=True`` 时跳过时间门控）；
            2. 筛选开启警报且当前时刻恰好收线的指标；
            3. 遍历启用的自选股，跳过已触发的 ``dedup_key``，拉取对应周期 K 线并安全执行 DSL；
            4. 仅针对 ``is_latest=True``（最新一根已收线 K 线）的信号写入去重键、分发通知并落库审计。

        Args:
            now_dt: 调度检查时刻，默认取当前上海时间。
            force: 是否忽略非交易日/非收线时刻限制强行评估（常用于手动演练或单元测试）。

        Returns:
            本次新触发并已落库的警报摘要字典列表。
        """
        cur = now_dt or datetime.now(TZ_SHANGHAI)
        now_sh = cur.replace(tzinfo=TZ_SHANGHAI) if cur.tzinfo is None else cur.astimezone(TZ_SHANGHAI)
        ymd = now_sh.strftime("%Y%m%d")

        # 非强制模式下，周末与法定节假日直接返回，避免无意义拉库与拉行情
        if not force and (now_sh.weekday() >= 5 or ymd in self.holidays):
            return []

        indicators = [ind for ind in self.repo.list_indicators() if ind.alert_enabled and ind.alert_timeframe]
        if not indicators:
            return []

        # 筛选当前时刻恰好收线的指标，统一归集为 (指标对象, 规范周期名, 收线时间戳键)
        due_indicators: list[tuple[Any, str, str]] = []
        for ind in indicators:
            try:
                parsed = parse_timeframe(str(ind.alert_timeframe))
            except ValueError as exc:
                logger.warning(f"指标 {ind.name} 的 alert_timeframe 无效({ind.alert_timeframe!r}): {exc}")
                continue

            if parsed.is_intraday:
                bar_close_key = is_bar_close_time(now_sh, parsed.step, holidays=self.holidays)
                if bar_close_key is None:
                    if force:
                        bar_close_key = now_sh.strftime("%Y-%m-%d %H:%M")
                    else:
                        continue
            else:
                # 日/周/月周期固定在 15:00 收盘触发（或 force=True 强制演练）
                if not force and not (now_sh.hour == 15 and now_sh.minute == 0):
                    continue
                bar_close_key = f"{now_sh.strftime('%Y-%m-%d')} 15:00"

            due_indicators.append((ind, parsed.canonical, bar_close_key))

        if not due_indicators:
            return []

        watches = self.repo.list_watch_items(enabled_only=True)
        if not watches:
            return []

        triggered: list[dict[str, Any]] = []
        for ind, tf_canonical, bar_close_key in due_indicators:
            for item in watches:
                # 同一标的 + 同一指标 + 同一根收线时刻仅触发一次，防轮询重入刷屏
                dedup_key = (item.code, item.exchange, int(ind.id), bar_close_key)
                if dedup_key in self._fired_keys:
                    continue

                try:
                    bars = self._fetch_bars(item.code, item.exchange, tf_canonical)
                except Exception as exc:
                    logger.warning(f"收线警报拉取 {item.full_code} {tf_canonical} 失败: {exc}")
                    continue
                if not bars:
                    continue

                try:
                    dsl_res = evaluate_dsl(ind.formula, bars)
                except DSLError as exc:
                    logger.warning(f"指标 {ind.name} DSL 执行失败: {exc}")
                    continue

                # 关键防重报过滤：仅采纳落在最后一根刚收盘 K 线上的信号，忽略历史回溯信号
                latest_signals = [s for s in dsl_res.get("signals", []) if s.get("is_latest")]
                if not latest_signals:
                    continue

                # 确认命中后再记录去重键，避免因网络偶发失败导致当根收线永久丢失评估机会
                self._fired_keys.add(dedup_key)
                for sig in latest_signals:
                    direction = str(sig.get("direction") or "BUY").upper()
                    sig_label = str(sig.get("label") or direction)
                    price = float(sig.get("price") or bars[-1].get("close") or 0.0)
                    title = f"[{tf_canonical}收线] {item.full_code} {item.name or ''} {ind.name}:{sig_label}".strip()
                    body = (
                        f"标的: {item.full_code} {item.name or ''}\n"
                        f"周期/收线: {tf_canonical} @ {bar_close_key}\n"
                        f"指标/信号: {ind.name} ({direction} / {sig_label})\n"
                        f"收线价: {price:.2f}"
                    )
                    # 先分发外部通知；通知通道异常仅记告警日志，不阻断后续 alert_history 落库
                    channels_sent: list[str] = []
                    if self.notifier is not None:
                        try:
                            sent_map = self.notifier.dispatch(
                                AlertMessage(
                                    level="trigger",
                                    title=title,
                                    body=body,
                                    symbol=item.full_code,
                                )
                            )
                            if isinstance(sent_map, Mapping):
                                channels_sent = [str(k) for k, ok in sent_map.items() if ok]
                        except Exception as exc:
                            logger.warning(f"收线警报推送失败 {item.full_code}: {exc}")

                    rec = self.repo.record_alert(
                        {
                            "code": item.code,
                            "exchange": item.exchange,
                            "trade_date": ymd,
                            "alert_type": f"dsl_{direction.lower()}",
                            "trigger_price": price,
                            "title": title,
                            "body": body,
                            "channels": channels_sent,
                        }
                    )
                    triggered.append(
                        {
                            "alert_id": rec.id,
                            "code": item.code,
                            "exchange": item.exchange,
                            "full_code": item.full_code,
                            "indicator_id": ind.id,
                            "indicator_name": ind.name,
                            "timeframe": tf_canonical,
                            "bar_close_time": bar_close_key,
                            "direction": direction,
                            "label": sig_label,
                            "trigger_price": price,
                            "channels": channels_sent,
                        }
                    )
        return triggered
