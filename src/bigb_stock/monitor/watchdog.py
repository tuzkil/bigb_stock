"""死信心跳守护与盘后日更截止时间看门狗模块（bigb_stock.monitor.watchdog）。

所属层级：盘中实时监控与运维守护层（``bigb-monitor``，严格零重依赖）。
设计目标（死信开关 / Dead Man's Switch）：
- 解决“监控进程静默假死或批处理任务静默漏跑却无人察觉”的运维盲区；
- **盘中探活**：交易时段（09:15~15:05）检查 ``workspace/monitor_heartbeat.json`` 是否存在、可解析且距今不超过阈值（默认 300 秒），超时即触发 ``critical`` 告警；
- **盘后日更截止校验**：交易日 18:40 CST 后检查 ``workspace/batch_status.json`` 是否记录当日完成状态，未完成即触发 ``error`` 告警；
- **POSIX 原子落盘**：心跳与批处理状态均采用“同目录临时文件 + ``os.replace``”写入，杜绝并发读取到截断 JSON。
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import asdict, dataclass, field
from datetime import datetime, time
from pathlib import Path
from typing import Any

from bigb_stock.core.contracts import AlertMessage
from bigb_stock.core.notifier import NotificationRouter
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.monitor.runner import _load_holidays_file, is_monitor_active_time

HEARTBEAT_FILENAME = "monitor_heartbeat.json"
BATCH_STATUS_FILENAME = "batch_status.json"


def _to_shanghai(dt: datetime | None) -> datetime:
    """将任意时间对象统一规范为上海时区（``Asia/Shanghai``）；``None`` 时返回当前上海时间。"""
    if dt is None:
        return datetime.now(TZ_SHANGHAI)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=TZ_SHANGHAI)
    return dt.astimezone(TZ_SHANGHAI)


def is_open_trading_day(
    now_dt: datetime,
    holidays: set[str] | None = None,
) -> bool:
    """判断给定日期是否为 A 股交易日（排除周末与 ``holidays.json`` 节假日，零重度依赖）。"""
    local_dt = _to_shanghai(now_dt)
    if local_dt.weekday() >= 5:
        return False
    ymd = local_dt.strftime("%Y%m%d")
    return not (holidays and ymd in holidays)


def write_heartbeat_atomic(
    heartbeat_path: str | Path,
    *,
    now_dt: datetime | None = None,
    status: str = "running",
    active_symbols: int = 0,
    source: str = "",
    plan_date: str = "",
) -> dict[str, Any]:
    """原子写入 ``monitor_heartbeat.json``，避免看门狗并发读到半截文件。

    参数:
        heartbeat_path: 目标心跳文件路径。
        now_dt: 心跳时间戳（默认取当前上海时间）。
        status: 运行状态字符串（如 ``"running"``）。
        active_symbols: 当前活跃盯盘标的数。
        source: 当前活跃行情源名称。
        plan_date: 当前加载的交易计划日期（``YYYYMMDD``）。

    返回:
        实际落盘的心跳字典载荷。
    """
    local_dt = _to_shanghai(now_dt)
    path = Path(heartbeat_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "timestamp": local_dt.isoformat(timespec="seconds"),
        "epoch": round(local_dt.timestamp(), 3),
        "status": status,
        "source": source,
        "plan_date": plan_date or local_dt.strftime("%Y%m%d"),
        "active_symbols": int(active_symbols),
        "pid": os.getpid(),
    }
    raw = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    # 必须在同一目录下创建临时文件以保证同挂载点内 os.replace 原子生效
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(raw)
        os.replace(tmp_name, path)
    except Exception:
        # 写入异常时清理孤儿临时文件，防止堆积
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return payload


def write_batch_status_atomic(
    status_path: str | Path,
    *,
    trade_date: str,
    status: str = "completed",
    now_dt: datetime | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """原子写入 ``workspace/batch_status.json``，供 18:40 死信开关检查当日盘后链路是否完成。

    参数:
        status_path: 目标状态文件路径。
        trade_date: 本次批处理完成的交易日（支持 ``YYYYMMDD`` 或 ``YYYY-MM-DD``）。
        status: 完成态标识（看门狗认可 ``ok`` / ``completed`` / ``success``）。
        now_dt: 更新时间戳，默认当前上海时间。
        details: 可选附加统计明细（如入库行数、生成计划数等）。
    """
    local_dt = _to_shanghai(now_dt)
    td = trade_date.strip().replace("-", "")[:8]
    path = Path(status_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "last_completed_date": td,
        "status": status,
        "updated_at": local_dt.isoformat(timespec="seconds"),
        "details": details or {},
    }
    raw = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(raw)
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return payload


@dataclass(slots=True)
class HealthCheckResult:
    """系统看门狗综合健康检查结果快照。

    字段说明:
        ok: 综合健康状态（心跳检查与盘后截止检查均通过时为 ``True``）。
        checked_at: 检查执行时间（上海时区 ISO 秒级字符串）。
        heartbeat_ok: 盘中心跳检查是否通过。
        heartbeat_age_sec: 最近心跳距今秒数（非交易时段或心跳缺失/损坏时为 ``None``）。
        heartbeat_detail: 心跳检查可读诊断摘要。
        batch_ok: 盘后日更截止时间检查是否通过。
        batch_detail: 批处理检查可读诊断摘要。
        alerts: 本次检查产生的待派发告警列表。
    """

    ok: bool
    checked_at: str
    heartbeat_ok: bool
    heartbeat_age_sec: float | None
    heartbeat_detail: str
    batch_ok: bool
    batch_detail: str
    alerts: list[AlertMessage] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """序列化为可 JSON 化字典，供 CLI 输出或 Web 运维接口返回。"""
        return {
            "ok": self.ok,
            "checked_at": self.checked_at,
            "heartbeat_ok": self.heartbeat_ok,
            "heartbeat_age_sec": self.heartbeat_age_sec,
            "heartbeat_detail": self.heartbeat_detail,
            "batch_ok": self.batch_ok,
            "batch_detail": self.batch_detail,
            "alerts": [asdict(a) for a in self.alerts],
        }


def check_monitor_heartbeat(
    workspace_dir: str | Path,
    *,
    now_dt: datetime | None = None,
    max_stale_sec: float = 300.0,
    holidays: set[str] | None = None,
) -> tuple[bool, float | None, str, AlertMessage | None]:
    """检查盘中交易时段内 ``bigb-monitor`` 心跳是否在阈值内（默认 5 分钟）。

    返回四元组 ``(is_ok, age_sec, detail, alert)``：
    - 非交易时段直接免检通过（避免盘后休眠期间误报）；
    - 交易时段内依次核查心跳文件存在性、JSON/时间戳可解析性与心跳新鲜度。
    """
    ws = Path(workspace_dir)
    local_now = _to_shanghai(now_dt)
    resolved_holidays = holidays if holidays is not None else _load_holidays_file(ws)

    # 非交易时段 monitor 处于低功耗休眠，不要求刷新心跳
    if not is_monitor_active_time(local_now, holidays=resolved_holidays):
        return True, None, "outside_trading_hours", None

    hb_path = ws / HEARTBEAT_FILENAME
    if not hb_path.exists():
        alert = AlertMessage(
            level="critical",
            title="bigb-monitor 心跳缺失告警",
            body=(
                f"交易时段 ({local_now.strftime('%Y-%m-%d %H:%M:%S')}) 未找到心跳文件 "
                f"{hb_path}，请立即检查 bigb-monitor 容器状态。"
            ),
            metadata={"check": "heartbeat", "reason": "missing"},
        )
        return False, None, "missing_heartbeat", alert

    # 优先解析 ISO timestamp 字段，缺失时降级读取数值 epoch 字段以兼容历史格式
    try:
        raw = json.loads(hb_path.read_text(encoding="utf-8"))
        ts_raw = raw.get("timestamp")
        if ts_raw:
            hb_dt = _to_shanghai(datetime.fromisoformat(str(ts_raw)))
        elif raw.get("epoch") is not None:
            hb_dt = datetime.fromtimestamp(float(raw["epoch"]), tz=TZ_SHANGHAI)
        else:
            raise ValueError("heartbeat missing timestamp/epoch")
    except Exception as exc:
        alert = AlertMessage(
            level="critical",
            title="bigb-monitor 心跳文件异常告警",
            body=f"心跳文件 {hb_path} 无法解析: {exc}",
            metadata={"check": "heartbeat", "reason": "corrupt"},
        )
        return False, None, f"corrupt_heartbeat: {exc}", alert

    # 使用 max(0.0, ...) 规避容器间轻微时钟偏差导致的负年龄
    age_sec = max(0.0, (local_now - hb_dt).total_seconds())
    if age_sec > max_stale_sec:
        mins = age_sec / 60.0
        alert = AlertMessage(
            level="critical",
            title=f"bigb-monitor 心跳超时告警 ({mins:.1f} 分钟无响应)",
            body=(
                f"最后心跳时间: {hb_dt.strftime('%Y-%m-%d %H:%M:%S')} | "
                f"当前时间: {local_now.strftime('%Y-%m-%d %H:%M:%S')} | "
                f"已超时 {age_sec:.0f}s (阈值 {max_stale_sec:.0f}s)，请检查 bigb-monitor。"
            ),
            metadata={"check": "heartbeat", "age_sec": round(age_sec, 1)},
        )
        return False, round(age_sec, 1), f"stale ({age_sec:.0f}s > {max_stale_sec:.0f}s)", alert

    return True, round(age_sec, 1), f"healthy ({age_sec:.0f}s ago)", None


def check_batch_deadline(
    workspace_dir: str | Path,
    *,
    now_dt: datetime | None = None,
    deadline_hour: int = 18,
    deadline_minute: int = 40,
    holidays: set[str] | None = None,
) -> tuple[bool, str, AlertMessage | None]:
    """检查交易日 18:40 CST 后当日盘后批处理是否已完成落盘。

    返回三元组 ``(is_ok, detail, alert)``：
    - 非交易日或当前时间早于截止时刻直接放行；
    - 超过截止时刻后，要求 ``batch_status.json`` 存在且 ``last_completed_date == today``
      且状态处于 ``{"ok", "completed", "success"}``，否则触发 ``error`` 告警。
    """
    ws = Path(workspace_dir)
    local_now = _to_shanghai(now_dt)
    resolved_holidays = holidays if holidays is not None else _load_holidays_file(ws)

    if not is_open_trading_day(local_now, holidays=resolved_holidays):
        return True, "non_trading_day", None

    deadline_t = time(deadline_hour, deadline_minute)
    if local_now.time() < deadline_t:
        return True, "before_deadline", None

    today = local_now.strftime("%Y%m%d")
    status_path = ws / BATCH_STATUS_FILENAME
    if not status_path.exists():
        alert = AlertMessage(
            level="error",
            title=f"bigb-batch 日更超时告警 ({today} 超过 {deadline_hour:02d}:{deadline_minute:02d} 未完成)",
            body=f"未找到批处理完成标记 {status_path}，请检查 bigb-batch 日志与数据源状态。",
            metadata={"check": "batch_deadline", "trade_date": today, "reason": "missing"},
        )
        return False, "missing_batch_status", alert

    try:
        raw = json.loads(status_path.read_text(encoding="utf-8"))
        # 兼容历史字段别名 last_completed_date / completed_date / trade_date
        last_done = str(
            raw.get("last_completed_date") or raw.get("completed_date") or raw.get("trade_date") or ""
        ).replace("-", "")[:8]
        status_val = str(raw.get("status") or "").strip().lower()
    except Exception as exc:
        alert = AlertMessage(
            level="error",
            title=f"bigb-batch 状态文件异常 ({today})",
            body=f"状态文件 {status_path} 无法解析: {exc}",
            metadata={"check": "batch_deadline", "trade_date": today, "reason": "corrupt"},
        )
        return False, f"corrupt_batch_status: {exc}", alert

    if last_done == today and status_val in {"ok", "completed", "success"}:
        return True, f"completed ({today})", None

    alert = AlertMessage(
        level="error",
        title=f"bigb-batch 日更未完成告警 ({today} 超过 {deadline_hour:02d}:{deadline_minute:02d})",
        body=(
            f"当前时间 {local_now.strftime('%Y-%m-%d %H:%M:%S')}，"
            f"最新完成日={last_done or '无'}，状态={status_val or 'unknown'}，"
            f"尚未完成今日 ({today}) 盘后日更。"
        ),
        metadata={
            "check": "batch_deadline",
            "trade_date": today,
            "last_completed_date": last_done,
            "status": status_val,
        },
    )
    return False, f"incomplete (last_completed_date={last_done or 'none'}, status={status_val or 'unknown'})", alert


def check_system_health(
    workspace_dir: str | Path,
    *,
    notifier: NotificationRouter | None = None,
    check_heartbeat: bool = True,
    check_deadline: bool = True,
    now_dt: datetime | None = None,
    max_stale_sec: float = 300.0,
    deadline_hour: int = 18,
    deadline_minute: int = 40,
    holidays: set[str] | None = None,
) -> HealthCheckResult:
    """心跳死信开关总控：检查盘中 monitor 心跳与 18:40 盘后批处理截止时间，并按需推送告警。

    参数:
        workspace_dir: 工作目录（含 ``monitor_heartbeat.json``、``batch_status.json``、``holidays.json``）。
        notifier: 可选通知路由器；传入时将本次产生的全部告警逐条派发。
        check_heartbeat: 是否执行盘中心跳检查。
        check_deadline: 是否执行盘后日更截止时间检查。
        now_dt: 检查参考时间（默认当前上海时间，便于单测注入）。
        max_stale_sec: 心跳最大允许陈旧秒数（默认 300 秒）。
        deadline_hour / deadline_minute: 盘后日更截止时刻（默认 18:40 CST）。
        holidays: 可选休市日期集合。

    返回:
        汇总后的 ``HealthCheckResult`` 实例。
    """
    local_now = _to_shanghai(now_dt)
    alerts: list[AlertMessage] = []

    hb_ok = True
    hb_age: float | None = None
    hb_detail = "skipped"
    if check_heartbeat:
        hb_ok, hb_age, hb_detail, hb_alert = check_monitor_heartbeat(
            workspace_dir,
            now_dt=local_now,
            max_stale_sec=max_stale_sec,
            holidays=holidays,
        )
        if hb_alert is not None:
            alerts.append(hb_alert)

    batch_ok = True
    batch_detail = "skipped"
    if check_deadline:
        batch_ok, batch_detail, batch_alert = check_batch_deadline(
            workspace_dir,
            now_dt=local_now,
            deadline_hour=deadline_hour,
            deadline_minute=deadline_minute,
            holidays=holidays,
        )
        if batch_alert is not None:
            alerts.append(batch_alert)

    if notifier is not None:
        for alert in alerts:
            notifier.dispatch(alert)

    return HealthCheckResult(
        ok=hb_ok and batch_ok,
        checked_at=local_now.isoformat(timespec="seconds"),
        heartbeat_ok=hb_ok,
        heartbeat_age_sec=hb_age,
        heartbeat_detail=hb_detail,
        batch_ok=batch_ok,
        batch_detail=batch_detail,
        alerts=alerts,
    )
