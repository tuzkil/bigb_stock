"""PostgreSQL 业务单库（Tier 3）统一仓储契约、数据模型与双后端实现模块。

所属层级：三层物理数据隔离架构中的第三层（业务持久化层），与第一层行情湖
（``data/raw/`` + ``db/catalog.duckdb``）严禁混写。

本模块采用 **Protocol 协议 + 双后端实现** 架构，保证线上生产与离线测试行为严格等价：
- ``BigBRepository``：运行时可检查的统一仓储协议；
- ``PostgresRepository``：基于 ``psycopg``（psycopg3）的生产实现，依托
  ``migrations/0001_init.sql`` 与 ``0002_llm_audit_and_defaults.sql`` 的约束、视图与触发器；
- ``InMemoryRepository``：确定性离线内存 Mock 实现，完整镜像外键检查、CHECK 约束、审计日志、
  5 分钟 TTL 写操作二次确认状态机与默认图表预设播种。

覆盖业务域：
1. 股票维表（``stocks_dim``）；
2. 自选监控与变更审计（``watch_items`` / ``v_watch_items`` / ``watch_audit_log``，通过 ``app.actor`` 事务级 GUC 归因）；
3. 盘中预警历史（``alert_history``）；
4. Web/API 鉴权会话（``auth_sessions``）；
5. AI/微信写操作二次确认状态机（``pending_confirmations``，5 分钟 TTL、每用户上限 3 条、2 位短码防歧义）；
6. 多实例图表预设（``chart_presets``）与自定义 DSL 公式指标（``custom_indicators``）；
7. 复盘案例知识库（``case_knowledge_base``）；
8. LLM 工具调用审计与每日 Token 统计（``llm_tool_audit_log``）；
9. 同花顺云自选同步状态单行表（``ths_sync_state``，敏感 Cookie 密文默认不对外暴露）。
"""

from __future__ import annotations

import json
import re
import secrets
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.markets import TZ_SHANGHAI

# 与 PostgreSQL migrations/0001_init.sql 中 CHECK 约束镜像对齐的格式正则与合法枚举白名单
_DATE8_RE = re.compile(r"^[0-9]{8}$")
_VALID_SOURCES = frozenset({"manual", "ths", "ai", "wechat"})
_VALID_ACTORS = frozenset({"web", "wechat", "ths", "datagrip", "api", "cli"})
_VALID_LIST_STATUS = frozenset({"L", "D", "P"})
_VALID_DISPLAY_MODES = frozenset({"overlay", "pane"})
_VALID_PENDING_STATUS = frozenset({"pending", "confirmed", "cancelled", "expired"})

# 写操作二次确认（Spec 7.8）风控参数：单用户同时活跃提案上限 3 条，默认有效期 300 秒（5 分钟）
MAX_ACTIVE_PENDING_PER_USER = 3
DEFAULT_PENDING_TTL_SEC = 300

# 默认双布林图表多实例配置（与 0002_llm_audit_and_defaults.sql 种子记录保持完全一致）
DEFAULT_DUAL_BOLL_INSTANCES: list[dict[str, Any]] = [
    {
        "instance_id": "boll_20_1",
        "template_id": "BOLL",
        "params": {"length": 20, "mult": 1.0},
        "style": {"color": "#2962ff", "line_style": "--", "fill_alpha": 0.08},
        "visible": True,
        "pane": "main",
    },
    {
        "instance_id": "boll_20_2",
        "template_id": "BOLL",
        "params": {"length": 20, "mult": 2.0},
        "style": {"color": "#ff9800", "line_style": "-", "fill_alpha": 0.05},
        "visible": True,
        "pane": "main",
    },
    {
        "instance_id": "ma_5",
        "template_id": "MA",
        "params": {"length": 5},
        "style": {"color": "#ffd54f", "line_width": 1.1},
        "visible": True,
        "pane": "main",
    },
    {
        "instance_id": "ema_20",
        "template_id": "EMA",
        "params": {"length": 20},
        "style": {"color": "#ab47bc", "line_width": 1.3},
        "visible": True,
        "pane": "main",
    },
    {
        "instance_id": "atr_pct_14",
        "template_id": "ATR_PCT",
        "params": {"length": 14},
        "style": {"color": "#26a69a", "line_width": 1.2},
        "visible": True,
        "pane": "sub",
    },
]


class PendingConfirmationError(ValueError):
    """写操作二次确认状态机异常基类（如提案不存在、显式短码冲突等）。"""


class PendingAmbiguityError(PendingConfirmationError):
    """用户同时存在多条活跃待确认提案且回复未指明短码时抛出。

    属性 ``short_codes`` 按创建时间升序携带全部可选短码，便于 Bot 提示用户明确选择。
    """

    def __init__(self, message: str, *, short_codes: list[str]) -> None:
        """初始化歧义异常并保存活跃短码列表。"""
        super().__init__(message)
        self.short_codes = list(short_codes)


class PendingLimitError(PendingConfirmationError):
    """单用户活跃待确认提案数量达到上限（``MAX_ACTIVE_PENDING_PER_USER``）或短码耗尽时抛出。"""


class PendingExpiredError(PendingConfirmationError):
    """目标确认短码或用户待确认提案已超过 TTL（默认 5 分钟）并失效时抛出。"""


def _now_utc(now: datetime | None = None) -> datetime:
    """获取或归一化为带 UTC 时区的 ``datetime`` 对象（支持测试注入固定时间）。"""
    if now is None:
        return datetime.now(UTC)
    return now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC)


def _now_iso() -> str:
    """返回当前 UTC 时间的 ISO-8601 字符串。"""
    return datetime.now(UTC).isoformat()


def _today_shanghai_ymd() -> str:
    """返回上海时区（``Asia/Shanghai``）当日 8 位日期字符串 ``YYYYMMDD``，用于 A 股审计归账。"""
    return datetime.now(TZ_SHANGHAI).strftime("%Y%m%d")


def _to_opt_float(val: Any) -> float | None:
    """将 ``None`` / 空字符串转为 ``None``，其余数值（含 PostgreSQL ``Decimal``）安全转为 ``float``。"""
    if val is None or val == "":
        return None
    if isinstance(val, Decimal):
        return float(val)
    return float(val)


def _to_iso(val: Any) -> str:
    """将数据库时间戳或字符串值安全格式化为 ISO-8601 字符串（``None`` 转为 ``""``）。"""
    if val is None:
        return ""
    if isinstance(val, datetime):
        return val.isoformat()
    return str(val)


def _to_utc_dt(val: Any) -> datetime:
    """将 ``datetime`` 或 ISO-8601 字符串统一解析并转换为 UTC 时区感知的 ``datetime``。"""
    if isinstance(val, datetime):
        return val.replace(tzinfo=UTC) if val.tzinfo is None else val.astimezone(UTC)
    dt = datetime.fromisoformat(str(val))
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _normalize_stock_key(code: str, exchange: str) -> tuple[str, str]:
    """借助 ``SymbolNormalizer`` 统一归一化证券主键为 ``(6位代码, 大写交易所)`` 二元组。

    兼容 ``code`` 已带后缀（如 ``600519.SH``）且 ``exchange`` 留空的调用形式。
    """
    c = str(code).strip()
    ex = str(exchange).strip().upper()
    if "." in c and not ex:
        sym = SymbolNormalizer.normalize(c)
        return sym.code, sym.exchange
    sym = SymbolNormalizer.normalize(c, exchange=ex)
    return sym.code, sym.exchange


def _normalize_date8(raw: Any, field_name: str = "date") -> str:
    """清洗并校验 8 位 ``YYYYMMDD`` 日期字符串（兼容移除连字符 ``YYYY-MM-DD``）。"""
    cleaned = str(raw or "").strip().replace("-", "")
    if not _DATE8_RE.match(cleaned):
        raise ValueError(f"invalid {field_name} (expect YYYYMMDD): {raw!r}")
    return cleaned


def _pick_unique_short_code(used: set[str], explicit: str | None = None) -> str:
    """为用户的活跃待确认提案分配不冲突的短码（默认 2 位数字 ``10``~``99``）。

    策略：
    - 若传入 ``explicit``：校验长度（1~8 字符）且不得与当前活跃短码冲突；
    - 否则先使用密码学随机数 ``secrets.randbelow`` 尝试最多 200 次抽取 ``10``~``99`` 之间未使用短码，
      碰撞极端情况下退化为线性顺序扫描，全部占满时抛出 ``PendingLimitError``。
    """
    if explicit is not None:
        sc = str(explicit).strip()
        if not sc or len(sc) > 8:
            raise ValueError(f"invalid short_code: {explicit!r}")
        if sc in used:
            raise PendingConfirmationError(f"short_code {sc!r} already active for user")
        return sc
    # 优先密码学随机选取 10..99 两位短码，降低用户连续操作时误输相邻数字的风险
    for _ in range(200):
        cand = f"{secrets.randbelow(90) + 10:02d}"
        if cand not in used:
            return cand
    # 极低概率随机重试均碰撞时，顺序扫描兜底保证只要存在可用槽位必能分配成功
    for num in range(10, 100):
        cand = f"{num:02d}"
        if cand not in used:
            return cand
    raise PendingLimitError("unable to allocate unique 2-digit short_code")


def validate_watch_item_fields(
    *,
    source: str = "manual",
    buy_zone_low: float | None = None,
    buy_zone_high: float | None = None,
    breakout_price: float | None = None,
    stop_loss_price: float | None = None,
    open_min_pct: float = -4.0,
    open_max_pct: float = 6.0,
    min_intraday_vol_ratio: float = 1.0,
) -> None:
    """校验 ``watch_items`` 业务不变量（与 PostgreSQL CHECK 约束严格镜像对齐）。

    确保在 ``InMemoryRepository``、``PostgresRepository`` 与导出校验阶段执行统一校验口径：
    - ``source`` 必须属于 ``{'manual', 'ths', 'ai', 'wechat'}``；
    - 所有非空价格线（止损价、买入区下沿/上沿、突破价）必须严格大于 0；
    - 买入区间有序（``buy_zone_low <= buy_zone_high``）；
    - 开盘涨跌幅过滤窗口有序（``open_min_pct < open_max_pct``）；
    - 盘中最小量比门槛 ``min_intraday_vol_ratio >= 0``。

    Raises:
        ValueError: 任一字段违反上述约束时抛出详细错误说明。
    """
    if source not in _VALID_SOURCES:
        raise ValueError(f"invalid watch source: {source!r}")
    if stop_loss_price is not None and stop_loss_price <= 0:
        raise ValueError(f"stop_loss_price must be > 0, got {stop_loss_price}")
    if buy_zone_low is not None and buy_zone_low <= 0:
        raise ValueError(f"buy_zone_low must be > 0, got {buy_zone_low}")
    if buy_zone_high is not None and buy_zone_high <= 0:
        raise ValueError(f"buy_zone_high must be > 0, got {buy_zone_high}")
    if buy_zone_low is not None and buy_zone_high is not None and buy_zone_low > buy_zone_high:
        raise ValueError(
            f"buy_zone_low ({buy_zone_low}) must be <= buy_zone_high ({buy_zone_high})"
        )
    if breakout_price is not None and breakout_price <= 0:
        raise ValueError(f"breakout_price must be > 0, got {breakout_price}")
    if open_min_pct >= open_max_pct:
        raise ValueError(f"open_min_pct ({open_min_pct}) must be < open_max_pct ({open_max_pct})")
    if min_intraday_vol_ratio < 0:
        raise ValueError(f"min_intraday_vol_ratio must be >= 0, got {min_intraday_vol_ratio}")


@dataclass(frozen=True, slots=True)
class StockDimRecord:
    """股票基础维表记录（对应 PostgreSQL ``stocks_dim`` 表）。

    以联合键 ``(code, exchange)`` 为唯一标识，承载名称、传统行业、申万一级行业、
    省市地域、交易板块（``main``/``chinext``/``star``/``bse``）及上市状态（``L``/``D``/``P``）。
    """

    code: str
    exchange: str
    name: str
    industry: str = ""
    sw_industry_l1: str = ""
    area: str = ""
    province: str = ""
    city: str = ""
    board: str | None = None
    list_status: str = "L"
    list_date: str | None = None
    updated_at: str = ""
    full_code: str = ""

    def __post_init__(self) -> None:
        """构造后自动补齐 ``full_code``（``code.EXCHANGE``），并校验上市日期与上市状态枚举。"""
        if not self.full_code:
            object.__setattr__(
                self, "full_code", f"{self.code.strip()}.{self.exchange.strip().upper()}"
            )
        if self.list_date is not None and not _DATE8_RE.match(self.list_date):
            raise ValueError(f"invalid list_date (expect YYYYMMDD): {self.list_date!r}")
        if self.list_status not in _VALID_LIST_STATUS:
            raise ValueError(f"invalid list_status: {self.list_status!r}")

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典（供 API 响应或差异比对使用）。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class WatchItemRecord:
    """自选监控条目记录（对应 ``v_watch_items`` 视图，合并 ``watch_items`` 与 ``stocks_dim``）。

    包含分组、来源、启停状态、同花顺软删标记、买入区/突破/止损价位线、开盘涨跌幅与量比门槛、
    VWAP 过滤开关、用户/AI 备注，以及联表带出的名称、行业与省市维度信息。
    """

    id: int
    code: str
    exchange: str
    full_code: str
    group_name: str = "default"
    source: str = "manual"
    enabled: bool = True
    ths_removed: bool = False
    buy_zone_low: float | None = None
    buy_zone_high: float | None = None
    breakout_price: float | None = None
    stop_loss_price: float | None = None
    open_min_pct: float = -4.0
    open_max_pct: float = 6.0
    min_intraday_vol_ratio: float = 1.0
    require_above_vwap: bool = False
    user_note: str = ""
    ai_note: str = ""
    updated_at: str = ""
    name: str = ""
    industry: str = ""
    sw_industry_l1: str = ""
    area: str = ""
    province: str = ""
    city: str = ""
    board: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class WatchAuditRecord:
    """自选变更审计记录（对应 ``watch_audit_log`` 表）。

    记录每次 ``INSERT`` / ``UPDATE`` / ``DELETE`` 的操作来源 ``actor`` 与变更前后 JSON 快照。
    """

    id: int
    watch_id: int | None
    code: str
    exchange: str
    actor: str
    action: str
    before_json: dict[str, Any] | None
    after_json: dict[str, Any] | None
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class AlertHistoryRecord:
    """盘中预警触发历史记录（对应 ``alert_history`` 表）。

    记录触发标的、交易日（``YYYYMMDD``）、预警类型、触发价、推送标题正文与实际通知通道列表。
    """

    id: int
    code: str
    exchange: str
    full_code: str
    trade_date: str
    alert_type: str
    trigger_price: float | None
    title: str
    body: str
    channels: list[str]
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class PendingConfirmationRecord:
    """写操作二次确认提案记录（对应 ``pending_confirmations`` 表，Spec 7.8）。

    由随机主键 ``token`` 与面向用户交互的短码 ``short_code`` 组成，携带待执行动作 ``action_type``、
    参数载荷 ``payload``、变更预览 ``diff_summary`` 及 5 分钟 TTL 过期时间 ``expires_at``。
    """

    token: str
    short_code: str
    channel: str
    user_id: str
    action_type: str
    payload: dict[str, Any]
    diff_summary: str
    expires_at: str
    status: str = "pending"
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ChartPresetRecord:
    """图表多实例预设记录（对应 ``chart_presets`` 表）。

    保存 K 线默认周期 ``timeframe``、是否默认模板 ``is_default`` 与多实例指标配置列表 ``instances``。
    """

    id: int
    name: str
    is_default: bool = False
    timeframe: str = "1D"
    instances: list[dict[str, Any]] = ()  # type: ignore[assignment]
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典，并将 ``instances`` 显式转为新列表以兼容 JSON 序列化。"""
        d = asdict(self)
        d["instances"] = list(self.instances)
        return d


@dataclass(frozen=True, slots=True)
class CustomIndicatorRecord:
    """自定义安全公式指标记录（对应 ``custom_indicators`` 表）。

    保存指标名、主/副图渲染模式（``overlay``/``pane``）、白名单 DSL 公式正文、
    参数 schema 及是否开启公式预警配置。
    """

    id: int
    name: str
    display_mode: str
    formula: str
    params_schema: dict[str, Any]
    alert_enabled: bool = False
    alert_timeframe: str | None = None
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class CaseKnowledgeRecord:
    """复盘案例知识库记录（对应 ``case_knowledge_base`` 表）。

    沉淀特定股票在 ``[start_date, end_date]`` 区间内的结构化复盘内容 ``structured_content``、
    量化特征快照 ``feature_snapshot``、结果标签 ``outcome_tag``、自定义标签组与静态 K 线截图路径。
    """

    id: int
    code: str
    exchange: str
    full_code: str
    name: str
    industry: str
    area: str
    timeframe: str
    start_date: str
    end_date: str
    title: str
    outcome_tag: str
    tags: list[str]
    template_version: str
    structured_content: dict[str, Any]
    feature_snapshot: dict[str, Any]
    chart_image_path: str = ""
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ThsSyncStateRecord:
    """同花顺云自选同步状态单行记录（对应 ``ths_sync_state`` 表，固定 ``id=1``）。

    安全边界：``cookie_encrypted`` 显式设置 ``repr=False`` 防止异常堆栈或日志打印密文，
    且 ``public_dict()`` / ``to_dict()`` 仅对外暴露 ``configured`` / ``has_cookie`` 布尔状态。
    """

    id: int
    cookie_encrypted: str = field(default="", repr=False)
    status: str = "idle"
    last_sync_at: str = ""
    last_error: str = ""
    synced_count: int = 0
    updated_at: str = ""

    def public_dict(self) -> dict[str, Any]:
        """返回面向 API/前端的安全脱敏字典（绝不输出 ``cookie_encrypted`` 密文内容）。"""
        return {
            "id": self.id,
            "configured": bool(self.cookie_encrypted),
            "has_cookie": bool(self.cookie_encrypted),
            "status": self.status,
            "last_sync_at": self.last_sync_at,
            "last_error": self.last_error,
            "synced_count": self.synced_count,
            "updated_at": self.updated_at,
        }

    def to_dict(self) -> dict[str, Any]:
        """默认序列化入口同样走脱敏视图 ``public_dict()``，防止无意间泄漏加密 Cookie。"""
        return self.public_dict()


@dataclass(frozen=True, slots=True)
class LLMToolAuditRecord:
    """LLM 工具调用与 Token 消耗审计记录（对应 ``llm_tool_audit_log`` 表，Spec 7.7）。

    记录会话、通道、用户、归账交易日、工具名、入参快照、执行状态与耗时、模型供应商及 Token 明细。
    """

    id: int
    session_id: str
    channel: str
    user_id: str
    trade_date: str
    tool_name: str
    args_json: dict[str, Any]
    result_summary: str
    ok: bool
    error: str
    latency_ms: int
    provider: str
    model: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@runtime_checkable
class BigBRepository(Protocol):
    """统一业务仓储协议，由生产 ``PostgresRepository`` 与离线 ``InMemoryRepository`` 双后端共同实现。"""

    # --- 股票维表（stocks_dim） ---
    def upsert_stocks_dim(self, rows: Sequence[StockDimRecord | dict[str, Any]]) -> int:
        """批量写入或刷新股票基础维表，返回处理条数。"""
        ...

    def get_stock_dim(self, code: str, exchange: str) -> StockDimRecord | None:
        """按联合主键 ``(code, exchange)`` 查询单只股票维表记录。"""
        ...

    def search_stocks(
        self,
        q: str,
        *,
        limit: int = 20,
        list_status: str | None = "L",
    ) -> list[StockDimRecord]:
        """跨代码、简称、行业与省市执行多字段模糊搜索并按相关度排序。"""
        ...

    def count_stocks_dim(self, *, list_status: str | None = None) -> int:
        """统计维表股票数量（可按上市状态过滤）。"""
        ...

    # --- 自选监控与审计轨迹（watch_items / watch_audit_log） ---
    def list_watch_items(
        self,
        *,
        group_name: str | None = None,
        enabled_only: bool = False,
    ) -> list[WatchItemRecord]:
        """查询自选监控列表（联表带出维表字段）。"""
        ...

    def get_watch_item(self, code: str, exchange: str) -> WatchItemRecord | None:
        """按联合主键 ``(code, exchange)`` 查询单条自选监控记录。"""
        ...

    def get_watch_item_by_id(self, item_id: int) -> WatchItemRecord | None:
        """按自增主键 ``id`` 查询单条自选监控记录。"""
        ...

    def upsert_watch_item(
        self,
        item: dict[str, Any],
        *,
        actor: str = "web",
    ) -> WatchItemRecord:
        """幂等新增或增量更新自选监控条目，并记录操作者 ``actor`` 的审计快照。"""
        ...

    def patch_watch_item(
        self,
        code: str,
        exchange: str,
        patch: dict[str, Any],
        *,
        actor: str = "web",
    ) -> WatchItemRecord:
        """局部更新已存在的自选条目；不存在时抛出 ``KeyError``。"""
        ...

    def delete_watch_item(
        self,
        code: str,
        exchange: str,
        *,
        actor: str = "web",
    ) -> bool:
        """删除指定自选条目并记录 ``DELETE`` 审计日志。"""
        ...

    def list_watch_audit_log(
        self,
        *,
        code: str | None = None,
        exchange: str | None = None,
        limit: int = 50,
    ) -> list[WatchAuditRecord]:
        """按时间倒序查询自选变更审计日志。"""
        ...

    # --- 盘中预警历史（alert_history） ---
    def record_alert(self, alert: dict[str, Any]) -> AlertHistoryRecord:
        """写入一条盘中预警触发记录。"""
        ...

    def list_alert_history(
        self,
        *,
        code: str | None = None,
        exchange: str | None = None,
        trade_date: str | None = None,
        limit: int = 100,
    ) -> list[AlertHistoryRecord]:
        """倒序查询盘中预警触发历史。"""
        ...

    # --- 鉴权会话（auth_sessions） ---
    def create_auth_session(
        self,
        token_hash: str,
        *,
        device_label: str = "",
        expires_at: datetime,
    ) -> int:
        """创建或续期鉴权会话（仅保存哈希 ``token_hash``），返回会话 ID。"""
        ...

    def is_auth_session_valid(
        self,
        token_hash: str,
        *,
        now: datetime | None = None,
    ) -> bool:
        """校验 ``token_hash`` 会话是否存在且未过期。"""
        ...

    def revoke_auth_session(self, token_hash: str) -> bool:
        """吊销指定鉴权会话。"""
        ...

    # --- 写操作二次确认状态机（pending_confirmations，Spec 7.8） ---
    def create_pending(
        self,
        user_id: str,
        action_type: str,
        payload: dict[str, Any],
        diff_summary: str,
        *,
        channel: str = "wechat",
        ttl_sec: int = DEFAULT_PENDING_TTL_SEC,
        short_code: str | None = None,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """创建带 5 分钟 TTL 与唯一 2 位短码的待确认提案（单用户最多 3 条活跃）。"""
        ...

    def list_pending(
        self,
        user_id: str,
        *,
        include_inactive: bool = False,
        now: datetime | None = None,
    ) -> list[PendingConfirmationRecord]:
        """先清理过期项，再按创建时间升序列出用户的待确认提案。"""
        ...

    def confirm_pending(
        self,
        user_id: str,
        short_code: str | None = None,
        *,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """确认执行指定待确认提案（支持单条省略短码与多条防歧义校验）。"""
        ...

    def cancel_pending(
        self,
        user_id: str,
        short_code: str | None = None,
        *,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """取消指定待确认提案。"""
        ...

    # --- 图表多实例预设（chart_presets） ---
    def list_chart_presets(self) -> list[ChartPresetRecord]:
        """列出全部图表预设（默认预设优先）。"""
        ...

    def get_chart_preset(self, name_or_id: str | int) -> ChartPresetRecord | None:
        """按 ID 或名称查询单条图表预设。"""
        ...

    def get_default_chart_preset(self) -> ChartPresetRecord | None:
        """获取默认图表预设。"""
        ...

    def upsert_chart_preset(self, preset: dict[str, Any]) -> ChartPresetRecord:
        """按名称幂等新增或更新图表预设（并维护默认预设全局唯一）。"""
        ...

    def delete_chart_preset(self, name_or_id: str | int) -> bool:
        """按 ID 或名称删除图表预设。"""
        ...

    # --- 自定义公式指标（custom_indicators） ---
    def list_indicators(self) -> list[CustomIndicatorRecord]:
        """列出全部自定义公式指标。"""
        ...

    def upsert_indicator(self, indicator: dict[str, Any]) -> CustomIndicatorRecord:
        """按名称幂等新增或更新自定义公式指标。"""
        ...

    def delete_indicator(self, name_or_id: str | int) -> bool:
        """按 ID 或名称删除自定义公式指标。"""
        ...

    # --- 复盘案例知识库（case_knowledge_base） ---
    def create_case(self, case: dict[str, Any]) -> CaseKnowledgeRecord:
        """新增一条复盘案例知识记录。"""
        ...

    def get_case(self, case_id: int) -> CaseKnowledgeRecord | None:
        """按 ID 查询单条复盘案例。"""
        ...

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
        """按标的、标签、结果标签与行业筛选复盘案例。"""
        ...

    def patch_case(self, case_id: int, patch: dict[str, Any]) -> CaseKnowledgeRecord:
        """局部更新复盘案例记录。"""
        ...

    def delete_case(self, case_id: int) -> bool:
        """按 ID 删除复盘案例。"""
        ...

    # --- LLM 工具调用审计与 Token 统计（llm_tool_audit_log，Spec 7.7） ---
    def record_llm_tool_call(self, entry: dict[str, Any]) -> LLMToolAuditRecord:
        """记录一条 LLM 工具调用或对话审计日志。"""
        ...

    def list_llm_tool_calls(
        self,
        *,
        user_id: str | None = None,
        trade_date: str | None = None,
        tool_name: str | None = None,
        limit: int = 100,
    ) -> list[LLMToolAuditRecord]:
        """倒序查询 LLM 工具调用审计轨迹。"""
        ...

    def get_daily_token_usage(self, date_ymd: str) -> dict[str, int]:
        """统计指定 8 位日期的 LLM 调用次数及 Token 消耗汇总。"""
        ...

    # --- 同花顺云自选同步状态（ths_sync_state） ---
    def get_ths_sync_state(self) -> ThsSyncStateRecord | None:
        """获取同花顺云自选同步状态单行记录。"""
        ...

    def upsert_ths_sync_state(
        self,
        *,
        cookie_encrypted: str | None = None,
        status: str | None = None,
        last_sync_at: datetime | str | None = None,
        last_error: str | None = None,
        synced_count: int | None = None,
    ) -> ThsSyncStateRecord:
        """增量更新同花顺云自选同步状态（固定单行 ``id=1``）。"""
        ...


def _coerce_stock_dim(item: StockDimRecord | dict[str, Any]) -> StockDimRecord:
    """将 ``StockDimRecord`` 或原始字典归一化为标准 ``StockDimRecord``（自动规范代码与上市日期）。"""
    if isinstance(item, StockDimRecord):
        return item
    code, exch = _normalize_stock_key(str(item["code"]), str(item.get("exchange", "")))
    raw_ld = item.get("list_date")
    ld: str | None = None
    if raw_ld is not None and str(raw_ld).strip():
        cleaned = str(raw_ld).strip().replace("-", "")[:8]
        if _DATE8_RE.match(cleaned):
            ld = cleaned
    return StockDimRecord(
        code=code,
        exchange=exch,
        name=str(item.get("name") or ""),
        industry=str(item.get("industry") or ""),
        sw_industry_l1=str(item.get("sw_industry_l1") or ""),
        area=str(item.get("area") or ""),
        province=str(item.get("province") or ""),
        city=str(item.get("city") or ""),
        board=str(item["board"]) if item.get("board") else None,
        list_status=str(item.get("list_status") or "L"),
        list_date=ld,
        updated_at=str(item.get("updated_at") or _now_iso()),
    )


def _normalize_actor(actor: str) -> str:
    """归一化审计操作者标识；未知来源统一归类为 ``'datagrip'``，与触发器 ``fn_watch_items_audit`` 保持一致。"""
    a = (actor or "web").strip().lower()
    return a if a in _VALID_ACTORS else "datagrip"


class InMemoryRepository:
    """面向离线单测与本地沙箱的确定性内存仓储实现（实现 ``BigBRepository`` 协议）。

    设计目标：
    - 完整复刻 ``PostgresRepository`` 的全部业务约束与行为语义，包括：
      ``stocks_dim`` 外键存在性校验、``watch_items`` CHECK 约束镜像、``watch_audit_log`` 变更快照、
      ``pending_confirmations`` 5 分钟 TTL 惰性过期 + 3 条上限 + 2 位短码防歧义、以及默认双布林图表预设自动播种；
    - 零外部数据库依赖，支持注入 ``now`` 参数进行时间推进的确定性测试。
    """

    def __init__(self, *, seed_defaults: bool = True) -> None:
        """初始化各业务域的内存表容器与自增序列。

        Args:
            seed_defaults: 为 ``True`` 时自动写入与 ``0002_llm_audit_and_defaults.sql`` 等价的
                默认双布林图表预设 ``default_dual_boll``。
        """
        self._stocks: dict[tuple[str, str], StockDimRecord] = {}
        self._watch: dict[tuple[str, str], dict[str, Any]] = {}
        self._watch_seq = 0
        self._audit: list[WatchAuditRecord] = []
        self._audit_seq = 0
        self._alerts: list[AlertHistoryRecord] = []
        self._alert_seq = 0
        self._sessions: dict[str, dict[str, Any]] = {}
        self._session_seq = 0
        self._pending: dict[str, dict[str, Any]] = {}
        self._presets: dict[str, ChartPresetRecord] = {}
        self._preset_seq = 0
        self._indicators: dict[str, CustomIndicatorRecord] = {}
        self._indicator_seq = 0
        self._cases: dict[int, CaseKnowledgeRecord] = {}
        self._case_seq = 0
        self._llm_audit: list[LLMToolAuditRecord] = []
        self._llm_audit_seq = 0
        self._ths_state: ThsSyncStateRecord | None = None

        # 镜像 0002_llm_audit_and_defaults.sql 种子数据，保证内存与 PG 初始默认预设一致
        if seed_defaults:
            self.upsert_chart_preset(
                {
                    "name": "default_dual_boll",
                    "is_default": True,
                    "timeframe": "1D",
                    "instances": [dict(x) for x in DEFAULT_DUAL_BOLL_INSTANCES],
                }
            )

    # --- 股票维表（stocks_dim 内存镜像） ---
    def upsert_stocks_dim(self, rows: Sequence[StockDimRecord | dict[str, Any]]) -> int:
        """批量幂等写入或覆盖内存中的股票维表记录，返回写入条数。"""
        count = 0
        for row in rows:
            rec = _coerce_stock_dim(row)
            self._stocks[(rec.code, rec.exchange)] = rec
            count += 1
        return count

    def get_stock_dim(self, code: str, exchange: str) -> StockDimRecord | None:
        """按标准化的 ``(code, exchange)`` 查询单只股票维表记录。"""
        key = _normalize_stock_key(code, exchange)
        return self._stocks.get(key)

    def search_stocks(
        self,
        q: str,
        *,
        limit: int = 20,
        list_status: str | None = "L",
    ) -> list[StockDimRecord]:
        """跨代码、简称、行业与地域执行五级相关性打分检索（排序语义与 PostgreSQL 版严格一致）。"""
        needle = (q or "").strip().lower()
        scored: list[tuple[int, str, StockDimRecord]] = []
        for rec in self._stocks.values():
            if list_status is not None and rec.list_status != list_status:
                continue
            if not needle:
                scored.append((5, rec.full_code, rec))
                continue
            # 五级相关度权重：0 代码/全码精确 -> 1 名称精确 -> 2 代码/名称前缀 -> 3 包含 -> 4 行业/地域命中
            rank = 99
            if rec.code.lower() == needle or rec.full_code.lower() == needle:
                rank = 0
            elif rec.name.lower() == needle:
                rank = 1
            elif rec.code.lower().startswith(needle) or rec.name.lower().startswith(needle):
                rank = 2
            elif (
                needle in rec.code.lower()
                or needle in rec.full_code.lower()
                or needle in rec.name.lower()
            ):
                rank = 3
            elif any(
                needle in field.lower()
                for field in (rec.industry, rec.sw_industry_l1, rec.area, rec.province, rec.city)
            ):
                rank = 4
            if rank < 99:
                scored.append((rank, rec.full_code, rec))
        scored.sort(key=lambda t: (t[0], t[1]))
        return [t[2] for t in scored[: max(1, limit)]]

    def count_stocks_dim(self, *, list_status: str | None = None) -> int:
        """统计内存维表股票数量（可选按 ``list_status`` 过滤）。"""
        if list_status is None:
            return len(self._stocks)
        return sum(1 for r in self._stocks.values() if r.list_status == list_status)

    # --- 自选监控与审计轨迹（watch_items / watch_audit_log 内存镜像） ---
    def _to_watch_record(self, raw: dict[str, Any]) -> WatchItemRecord:
        """将内存自选字典与 ``self._stocks`` 关联，模拟 PostgreSQL ``v_watch_items`` 联表视图。"""
        dim = self._stocks.get((raw["code"], raw["exchange"]))
        return WatchItemRecord(
            id=int(raw["id"]),
            code=raw["code"],
            exchange=raw["exchange"],
            full_code=f"{raw['code']}.{raw['exchange']}",
            group_name=raw["group_name"],
            source=raw["source"],
            enabled=bool(raw["enabled"]),
            ths_removed=bool(raw["ths_removed"]),
            buy_zone_low=raw["buy_zone_low"],
            buy_zone_high=raw["buy_zone_high"],
            breakout_price=raw["breakout_price"],
            stop_loss_price=raw["stop_loss_price"],
            open_min_pct=float(raw["open_min_pct"]),
            open_max_pct=float(raw["open_max_pct"]),
            min_intraday_vol_ratio=float(raw["min_intraday_vol_ratio"]),
            require_above_vwap=bool(raw["require_above_vwap"]),
            user_note=raw["user_note"],
            ai_note=raw["ai_note"],
            updated_at=raw["updated_at"],
            name=dim.name if dim else "",
            industry=dim.industry if dim else "",
            sw_industry_l1=dim.sw_industry_l1 if dim else "",
            area=dim.area if dim else "",
            province=dim.province if dim else "",
            city=dim.city if dim else "",
            board=dim.board if dim else None,
        )

    def _append_audit(
        self,
        *,
        watch_id: int,
        code: str,
        exchange: str,
        actor: str,
        action: str,
        before: dict[str, Any] | None,
        after: dict[str, Any] | None,
    ) -> None:
        """在内存中追加自选变更审计记录，模拟数据库触发器 ``trg_watch_items_audit`` 的行为。"""
        self._audit_seq += 1
        self._audit.append(
            WatchAuditRecord(
                id=self._audit_seq,
                watch_id=watch_id,
                code=code,
                exchange=exchange,
                actor=_normalize_actor(actor),
                action=action,
                before_json=dict(before) if before is not None else None,
                after_json=dict(after) if after is not None else None,
                created_at=_now_iso(),
            )
        )

    def list_watch_items(
        self,
        *,
        group_name: str | None = None,
        enabled_only: bool = False,
    ) -> list[WatchItemRecord]:
        """按分组或启用状态筛选自选监控列表（按 ``group_name, code, exchange`` 确定性排序）。"""
        items: list[WatchItemRecord] = []
        for raw in self._watch.values():
            if group_name is not None and raw["group_name"] != group_name:
                continue
            if enabled_only and not raw["enabled"]:
                continue
            items.append(self._to_watch_record(raw))
        items.sort(key=lambda r: (r.group_name, r.code, r.exchange))
        return items

    def get_watch_item(self, code: str, exchange: str) -> WatchItemRecord | None:
        """按标准化的 ``(code, exchange)`` 查询单条自选监控记录。"""
        key = _normalize_stock_key(code, exchange)
        raw = self._watch.get(key)
        return self._to_watch_record(raw) if raw is not None else None

    def get_watch_item_by_id(self, item_id: int) -> WatchItemRecord | None:
        """按自增主键 ``id`` 查询单条自选监控记录。"""
        for raw in self._watch.values():
            if int(raw["id"]) == item_id:
                return self._to_watch_record(raw)
        return None

    def upsert_watch_item(self, item: dict[str, Any], *, actor: str = "web") -> WatchItemRecord:
        """幂等新增或增量更新自选标的，并强制模拟外键校验、CHECK 约束与审计日志追加。

        Raises:
            LookupError: 标的尚未同步到 ``stocks_dim`` 时抛出（模拟 ``fk_watch_items_stocks_dim`` 外键约束）。
            ValueError: 价位、开盘涨跌幅区间或量比违反 ``validate_watch_item_fields`` 约束时抛出。
        """
        raw_code = str(item.get("code") or item.get("symbol") or "").strip()
        raw_exch = str(item.get("exchange") or "").strip()
        code, exch = _normalize_stock_key(raw_code, raw_exch)
        # 模拟外键约束 fk_watch_items_stocks_dim：未录入维表的代码禁止写入自选
        if (code, exch) not in self._stocks:
            raise LookupError(f"stock ({code}, {exch}) not found in stocks_dim")

        existing = self._watch.get((code, exch))
        base = dict(existing) if existing is not None else {}

        source = str(item.get("source", base.get("source", "manual")))
        buy_low = (
            _to_opt_float(item["buy_zone_low"])
            if "buy_zone_low" in item
            else base.get("buy_zone_low")
        )
        buy_high = (
            _to_opt_float(item["buy_zone_high"])
            if "buy_zone_high" in item
            else base.get("buy_zone_high")
        )
        breakout = (
            _to_opt_float(item["breakout_price"])
            if "breakout_price" in item
            else base.get("breakout_price")
        )
        stop_loss = (
            _to_opt_float(item["stop_loss_price"])
            if "stop_loss_price" in item
            else base.get("stop_loss_price")
        )
        open_min = float(item.get("open_min_pct", base.get("open_min_pct", -4.0)))
        open_max = float(item.get("open_max_pct", base.get("open_max_pct", 6.0)))
        vol_ratio = float(
            item.get("min_intraday_vol_ratio", base.get("min_intraday_vol_ratio", 1.0))
        )

        # 镜像执行 PostgreSQL CHECK 约束检查
        validate_watch_item_fields(
            source=source,
            buy_zone_low=buy_low,
            buy_zone_high=buy_high,
            breakout_price=breakout,
            stop_loss_price=stop_loss,
            open_min_pct=open_min,
            open_max_pct=open_max,
            min_intraday_vol_ratio=vol_ratio,
        )

        if existing is None:
            self._watch_seq += 1
            wid = self._watch_seq
            action = "INSERT"
        else:
            wid = int(existing["id"])
            action = "UPDATE"

        new_row = {
            "id": wid,
            "code": code,
            "exchange": exch,
            "group_name": str(item.get("group_name", base.get("group_name", "default"))),
            "source": source,
            "enabled": bool(item.get("enabled", base.get("enabled", True))),
            "ths_removed": bool(item.get("ths_removed", base.get("ths_removed", False))),
            "buy_zone_low": buy_low,
            "buy_zone_high": buy_high,
            "breakout_price": breakout,
            "stop_loss_price": stop_loss,
            "open_min_pct": open_min,
            "open_max_pct": open_max,
            "min_intraday_vol_ratio": vol_ratio,
            "require_above_vwap": bool(
                item.get("require_above_vwap", base.get("require_above_vwap", False))
            ),
            "user_note": str(item.get("user_note", base.get("user_note", ""))),
            "ai_note": str(item.get("ai_note", base.get("ai_note", ""))),
            "updated_at": _now_iso(),
        }
        self._watch[(code, exch)] = new_row
        # 追加 INSERT / UPDATE 前后 JSON 快照，模拟触发器 trg_watch_items_audit
        self._append_audit(
            watch_id=wid,
            code=code,
            exchange=exch,
            actor=actor,
            action=action,
            before=existing,
            after=new_row,
        )
        return self._to_watch_record(new_row)

    def patch_watch_item(
        self,
        code: str,
        exchange: str,
        patch: dict[str, Any],
        *,
        actor: str = "web",
    ) -> WatchItemRecord:
        """局部更新已存在的自选监控标的；若目标不存在则抛 ``KeyError``。"""
        c, ex = _normalize_stock_key(code, exchange)
        if (c, ex) not in self._watch:
            raise KeyError(f"watch item ({c}, {ex}) not found")
        merged = dict(patch)
        merged["code"] = c
        merged["exchange"] = ex
        return self.upsert_watch_item(merged, actor=actor)

    def delete_watch_item(self, code: str, exchange: str, *, actor: str = "web") -> bool:
        """删除自选监控标的并记录 ``DELETE`` 审计快照；若原本不存在则返回 ``False``。"""
        c, ex = _normalize_stock_key(code, exchange)
        existing = self._watch.pop((c, ex), None)
        if existing is None:
            return False
        self._append_audit(
            watch_id=int(existing["id"]),
            code=c,
            exchange=ex,
            actor=actor,
            action="DELETE",
            before=existing,
            after=None,
        )
        return True

    def list_watch_audit_log(
        self,
        *,
        code: str | None = None,
        exchange: str | None = None,
        limit: int = 50,
    ) -> list[WatchAuditRecord]:
        """按时间倒序返回内存自选变更审计记录（可选按标的过滤）。"""
        key = _normalize_stock_key(code, exchange or "") if code else None
        out = [
            rec
            for rec in reversed(self._audit)
            if key is None or (rec.code, rec.exchange) == key
        ]
        return out[: max(1, limit)]

    # --- 盘中预警历史（alert_history 内存镜像） ---
    def record_alert(self, alert: dict[str, Any]) -> AlertHistoryRecord:
        """记录一条盘中预警触发事件（校验证券联合键与 8 位交易日格式）。"""
        code, exch = _normalize_stock_key(
            str(alert.get("code") or alert.get("symbol") or ""),
            str(alert.get("exchange") or ""),
        )
        td = _normalize_date8(alert["trade_date"], "alert trade_date")
        self._alert_seq += 1
        rec = AlertHistoryRecord(
            id=self._alert_seq,
            code=code,
            exchange=exch,
            full_code=f"{code}.{exch}",
            trade_date=td,
            alert_type=str(alert.get("alert_type") or "trigger"),
            trigger_price=_to_opt_float(alert.get("trigger_price")),
            title=str(alert.get("title") or ""),
            body=str(alert.get("body") or ""),
            channels=[str(c) for c in (alert.get("channels") or [])],
            created_at=_now_iso(),
        )
        self._alerts.append(rec)
        return rec

    def list_alert_history(
        self,
        *,
        code: str | None = None,
        exchange: str | None = None,
        trade_date: str | None = None,
        limit: int = 100,
    ) -> list[AlertHistoryRecord]:
        """按标的或交易日倒序检索盘中预警历史。"""
        key = _normalize_stock_key(code, exchange or "") if code else None
        td_clean = trade_date.strip().replace("-", "") if trade_date else None
        out = [
            rec
            for rec in reversed(self._alerts)
            if (key is None or (rec.code, rec.exchange) == key)
            and (td_clean is None or rec.trade_date == td_clean)
        ]
        return out[: max(1, limit)]

    # --- 鉴权会话（auth_sessions 内存镜像） ---
    def create_auth_session(
        self,
        token_hash: str,
        *,
        device_label: str = "",
        expires_at: datetime,
    ) -> int:
        """创建或覆盖内存鉴权会话记录，返回自增会话 ID。"""
        self._session_seq += 1
        self._sessions[token_hash] = {
            "id": self._session_seq,
            "device_label": device_label,
            "expires_at": _to_utc_dt(expires_at),
        }
        return self._session_seq

    def is_auth_session_valid(
        self,
        token_hash: str,
        *,
        now: datetime | None = None,
    ) -> bool:
        """判断指定 ``token_hash`` 会话是否存在且未超过 UTC 过期时间。"""
        entry = self._sessions.get(token_hash)
        if entry is None:
            return False
        return entry["expires_at"] > _now_utc(now)

    def revoke_auth_session(self, token_hash: str) -> bool:
        """吊销指定 ``token_hash`` 会话；存在并移除返回 ``True``。"""
        return self._sessions.pop(token_hash, None) is not None

    # --- 写操作二次确认状态机（pending_confirmations 内存镜像，Spec 7.8） ---
    def _expire_pending_in_memory(self, user_id: str, ref_now: datetime) -> None:
        """惰性扫描并将在参考时间 ``ref_now`` 之前已超时的 ``pending`` 记录标记为 ``expired``。"""
        for row in self._pending.values():
            if row["user_id"] == user_id and row["status"] == "pending":
                if row["expires_at_dt"] <= ref_now:
                    row["status"] = "expired"

    @staticmethod
    def _to_pending_record(row: dict[str, Any]) -> PendingConfirmationRecord:
        """将内部待确认行字典浅拷贝转换为不可变 ``PendingConfirmationRecord``。"""
        return PendingConfirmationRecord(
            token=row["token"],
            short_code=row["short_code"],
            channel=row["channel"],
            user_id=row["user_id"],
            action_type=row["action_type"],
            payload=dict(row["payload"]),
            diff_summary=row["diff_summary"],
            expires_at=row["expires_at_dt"].isoformat(),
            status=row["status"],
            created_at=row["created_at"],
        )

    def create_pending(
        self,
        user_id: str,
        action_type: str,
        payload: dict[str, Any],
        diff_summary: str,
        *,
        channel: str = "wechat",
        ttl_sec: int = DEFAULT_PENDING_TTL_SEC,
        short_code: str | None = None,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """创建一条待确认写操作提案（先清理 5 分钟 TTL 过期项，再校验 3 条上限并分配唯一 2 位短码）。"""
        uid = str(user_id).strip()
        if not uid:
            raise ValueError("user_id must not be empty")
        if ttl_sec <= 0:
            raise ValueError("ttl_sec must be > 0")
        ref_now = _now_utc(now)
        # 创建前先触发惰性 TTL 清理，确保已超时的旧提案不会继续占用并发额度或短码
        self._expire_pending_in_memory(uid, ref_now)
        active = [
            r for r in self._pending.values() if r["user_id"] == uid and r["status"] == "pending"
        ]
        if len(active) >= MAX_ACTIVE_PENDING_PER_USER:
            codes = sorted(r["short_code"] for r in active)
            raise PendingLimitError(
                f"maximum {MAX_ACTIVE_PENDING_PER_USER} active pending confirmations reached "
                f"(active codes: {', '.join(codes)})"
            )
        used_codes = {r["short_code"] for r in active}
        sc = _pick_unique_short_code(used_codes, explicit=short_code)
        token = secrets.token_urlsafe(24)
        row = {
            "token": token,
            "short_code": sc,
            "channel": str(channel or "wechat"),
            "user_id": uid,
            "action_type": str(action_type),
            "payload": dict(payload),
            "diff_summary": str(diff_summary or ""),
            "expires_at_dt": ref_now + timedelta(seconds=ttl_sec),
            "status": "pending",
            "created_at": ref_now.isoformat(),
        }
        self._pending[token] = row
        return self._to_pending_record(row)

    def list_pending(
        self,
        user_id: str,
        *,
        include_inactive: bool = False,
        now: datetime | None = None,
    ) -> list[PendingConfirmationRecord]:
        """先触发惰性过期清理，再按创建时间升序返回指定用户的待确认提案列表。"""
        uid = str(user_id).strip()
        ref_now = _now_utc(now)
        self._expire_pending_in_memory(uid, ref_now)
        rows = [
            r
            for r in self._pending.values()
            if r["user_id"] == uid and (include_inactive or r["status"] == "pending")
        ]
        rows.sort(key=lambda r: r["created_at"])
        return [self._to_pending_record(r) for r in rows]

    def _resolve_pending_row(
        self,
        user_id: str,
        short_code: str | None,
        *,
        ref_now: datetime,
        action_word: str,
    ) -> dict[str, Any]:
        """根据 ``short_code`` 解析目标活跃提案行，并处理过期与多提案歧义边界。

        - 若显式传入 ``short_code``：命中活跃项直接返回；否则检查是否存在同短码已过期项，
          分别抛出 ``PendingExpiredError`` 或 ``PendingConfirmationError``；
        - 若未传 ``short_code``：无活跃项时同样区分已过期与无记录；活跃项 > 1 条时抛
          ``PendingAmbiguityError`` 并附带按创建时间排序的短码清单。
        """
        uid = str(user_id).strip()
        self._expire_pending_in_memory(uid, ref_now)
        active = [
            r for r in self._pending.values() if r["user_id"] == uid and r["status"] == "pending"
        ]
        if short_code is not None and str(short_code).strip():
            sc = str(short_code).strip()
            for r in active:
                if r["short_code"] == sc:
                    return r
            # 区分“短码曾创建但已超过 5 分钟 TTL”与“短码不存在”
            expired_match = [
                r
                for r in self._pending.values()
                if r["user_id"] == uid and r["short_code"] == sc and r["status"] == "expired"
            ]
            if expired_match:
                raise PendingExpiredError(f"pending confirmation {sc} has expired (5m TTL)")
            raise PendingConfirmationError(f"pending confirmation {sc} not found")

        if not active:
            expired_any = [
                r
                for r in self._pending.values()
                if r["user_id"] == uid and r["status"] == "expired"
            ]
            if expired_any:
                raise PendingExpiredError("pending confirmation has expired (5m TTL)")
            raise PendingConfirmationError("no active pending confirmation")
        if len(active) > 1:
            codes = [r["short_code"] for r in sorted(active, key=lambda x: x["created_at"])]
            raise PendingAmbiguityError(
                f"multiple pending confirmations active ({', '.join(codes)}); "
                f"reply '{action_word} {codes[0]}' with explicit short code",
                short_codes=codes,
            )
        return active[0]

    def confirm_pending(
        self,
        user_id: str,
        short_code: str | None = None,
        *,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """确认指定用户的待确认提案（状态推进为 ``confirmed``）。"""
        row = self._resolve_pending_row(
            user_id, short_code, ref_now=_now_utc(now), action_word="确认"
        )
        row["status"] = "confirmed"
        return self._to_pending_record(row)

    def cancel_pending(
        self,
        user_id: str,
        short_code: str | None = None,
        *,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """取消指定用户的待确认提案（状态推进为 ``cancelled``）。"""
        row = self._resolve_pending_row(
            user_id, short_code, ref_now=_now_utc(now), action_word="取消"
        )
        row["status"] = "cancelled"
        return self._to_pending_record(row)

    # --- 图表多实例预设（chart_presets 内存镜像） ---
    def list_chart_presets(self) -> list[ChartPresetRecord]:
        """列出全部图表预设，默认预设置顶，其余按 ``id`` 升序排列。"""
        items = list(self._presets.values())
        items.sort(key=lambda p: (not p.is_default, p.id))
        return items

    def get_chart_preset(self, name_or_id: str | int) -> ChartPresetRecord | None:
        """按 ID（整型或纯数字字符串优先）或唯一名称查询图表预设。"""
        if isinstance(name_or_id, int) or (isinstance(name_or_id, str) and name_or_id.isdigit()):
            pid = int(name_or_id)
            for p in self._presets.values():
                if p.id == pid:
                    return p
        return self._presets.get(str(name_or_id).strip())

    def get_default_chart_preset(self) -> ChartPresetRecord | None:
        """返回标记为 ``is_default=True`` 的默认图表预设；若均未标记则回退返回首条预设。"""
        for p in self._presets.values():
            if p.is_default:
                return p
        presets = self.list_chart_presets()
        return presets[0] if presets else None

    def upsert_chart_preset(self, preset: dict[str, Any]) -> ChartPresetRecord:
        """按名称幂等新增或更新图表预设；当 ``is_default=True`` 时清除其他预设的默认标记。"""
        name = str(preset.get("name") or "").strip()
        if not name:
            raise ValueError("chart preset name must not be empty")
        is_default = bool(preset.get("is_default", False))
        timeframe = str(preset.get("timeframe") or "1D").strip()
        instances = [dict(x) for x in (preset.get("instances") or [])]

        # 维护全局唯一默认预设约束，行为与 PostgresRepository.upsert_chart_preset 对齐
        if is_default:
            for k, old in list(self._presets.items()):
                if old.is_default and k != name:
                    self._presets[k] = ChartPresetRecord(
                        id=old.id,
                        name=old.name,
                        is_default=False,
                        timeframe=old.timeframe,
                        instances=list(old.instances),
                        updated_at=old.updated_at,
                    )

        existing = self._presets.get(name)
        if existing is None:
            self._preset_seq += 1
            pid = self._preset_seq
        else:
            pid = existing.id

        rec = ChartPresetRecord(
            id=pid,
            name=name,
            is_default=is_default,
            timeframe=timeframe,
            instances=instances,
            updated_at=_now_iso(),
        )
        self._presets[name] = rec
        return rec

    def delete_chart_preset(self, name_or_id: str | int) -> bool:
        """按 ID 或名称删除图表预设；命中并删除返回 ``True``。"""
        target = self.get_chart_preset(name_or_id)
        if target is None:
            return False
        return self._presets.pop(target.name, None) is not None

    # --- 自定义公式指标（custom_indicators 内存镜像） ---
    def list_indicators(self) -> list[CustomIndicatorRecord]:
        """按自增 ``id`` 升序返回全部自定义公式指标。"""
        return sorted(self._indicators.values(), key=lambda x: x.id)

    def upsert_indicator(self, indicator: dict[str, Any]) -> CustomIndicatorRecord:
        """校验名称、展示模式（``overlay``/``pane``）与非空公式后，按名称幂等写入自定义指标。"""
        name = str(indicator.get("name") or "").strip()
        if not name:
            raise ValueError("indicator name must not be empty")
        display_mode = str(indicator.get("display_mode") or "overlay").strip().lower()
        if display_mode not in _VALID_DISPLAY_MODES:
            raise ValueError(f"invalid display_mode: {display_mode!r}")
        formula = str(indicator.get("formula") or "").strip()
        if not formula:
            raise ValueError("indicator formula must not be empty")
        existing = self._indicators.get(name)
        if existing is None:
            self._indicator_seq += 1
            iid = self._indicator_seq
        else:
            iid = existing.id
        rec = CustomIndicatorRecord(
            id=iid,
            name=name,
            display_mode=display_mode,
            formula=formula,
            params_schema=dict(indicator.get("params_schema") or {}),
            alert_enabled=bool(indicator.get("alert_enabled", False)),
            alert_timeframe=(
                str(indicator["alert_timeframe"]) if indicator.get("alert_timeframe") else None
            ),
            updated_at=_now_iso(),
        )
        self._indicators[name] = rec
        return rec

    def delete_indicator(self, name_or_id: str | int) -> bool:
        """按 ID（整型或纯数字字符串优先）或名称删除自定义公式指标。"""
        if isinstance(name_or_id, int) or (isinstance(name_or_id, str) and name_or_id.isdigit()):
            iid = int(name_or_id)
            for k, v in list(self._indicators.items()):
                if v.id == iid:
                    del self._indicators[k]
                    return True
        return self._indicators.pop(str(name_or_id).strip(), None) is not None

    # --- 复盘案例知识库（case_knowledge_base 内存镜像） ---
    def create_case(self, case: dict[str, Any]) -> CaseKnowledgeRecord:
        """创建并保存一条复盘案例；校验日期有序性与非空标题，并自动从内存维表补全名称/行业/地域。"""
        code, exch = _normalize_stock_key(
            str(case.get("code") or case.get("symbol") or ""),
            str(case.get("exchange") or ""),
        )
        start_d = _normalize_date8(case["start_date"], "start_date")
        end_d = _normalize_date8(case["end_date"], "end_date")
        if start_d > end_d:
            raise ValueError(f"start_date ({start_d}) must be <= end_date ({end_d})")
        title = str(case.get("title") or "").strip()
        if not title:
            raise ValueError("case title must not be empty")

        # 若入参未指定股票名称/行业/地域，则回填内存 stocks_dim 维表信息
        dim = self._stocks.get((code, exch))
        self._case_seq += 1
        rec = CaseKnowledgeRecord(
            id=self._case_seq,
            code=code,
            exchange=exch,
            full_code=f"{code}.{exch}",
            name=str(case.get("name") or (dim.name if dim else "")),
            industry=str(case.get("industry") or (dim.industry if dim else "")),
            area=str(case.get("area") or (dim.area if dim else "")),
            timeframe=str(case.get("timeframe") or "1D"),
            start_date=start_d,
            end_date=end_d,
            title=title,
            outcome_tag=str(case.get("outcome_tag") or "neutral"),
            tags=[str(t) for t in (case.get("tags") or [])],
            template_version=str(case.get("template_version") or "v1"),
            structured_content=dict(case.get("structured_content") or {}),
            feature_snapshot=dict(case.get("feature_snapshot") or {}),
            chart_image_path=str(case.get("chart_image_path") or ""),
            created_at=_now_iso(),
        )
        self._cases[rec.id] = rec
        return rec

    def get_case(self, case_id: int) -> CaseKnowledgeRecord | None:
        """按主键 ID 获取单条复盘案例；不存在返回 ``None``。"""
        return self._cases.get(int(case_id))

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
        """按标的、标签、结果标签与行业关键字筛选复盘案例（按 ``id`` 降序返回）。"""
        key = _normalize_stock_key(code, exchange or "") if code else None
        out: list[CaseKnowledgeRecord] = []
        for rec in sorted(self._cases.values(), key=lambda c: c.id, reverse=True):
            if key is not None and (rec.code, rec.exchange) != key:
                continue
            if tag is not None and tag not in rec.tags:
                continue
            if outcome_tag is not None and rec.outcome_tag != outcome_tag:
                continue
            if industry is not None and industry.lower() not in rec.industry.lower():
                continue
            out.append(rec)
            if len(out) >= max(1, limit):
                break
        return out

    def patch_case(self, case_id: int, patch: dict[str, Any]) -> CaseKnowledgeRecord:
        """局部更新指定复盘案例；保留未传入字段及原始 ``created_at``，校验起止日期有序与标题非空。"""
        old = self._cases.get(int(case_id))
        if old is None:
            raise KeyError(f"case {case_id} not found")
        start_d = (
            _normalize_date8(patch["start_date"], "start_date")
            if "start_date" in patch
            else old.start_date
        )
        end_d = (
            _normalize_date8(patch["end_date"], "end_date") if "end_date" in patch else old.end_date
        )
        if start_d > end_d:
            raise ValueError(f"start_date ({start_d}) must be <= end_date ({end_d})")
        title = str(patch.get("title", old.title)).strip()
        if not title:
            raise ValueError("case title must not be empty")
        rec = CaseKnowledgeRecord(
            id=old.id,
            code=old.code,
            exchange=old.exchange,
            full_code=old.full_code,
            name=str(patch.get("name", old.name)),
            industry=str(patch.get("industry", old.industry)),
            area=str(patch.get("area", old.area)),
            timeframe=str(patch.get("timeframe", old.timeframe)),
            start_date=start_d,
            end_date=end_d,
            title=title,
            outcome_tag=str(patch.get("outcome_tag", old.outcome_tag)),
            tags=[str(t) for t in patch["tags"]] if "tags" in patch else list(old.tags),
            template_version=str(patch.get("template_version", old.template_version)),
            structured_content=(
                dict(patch["structured_content"])
                if "structured_content" in patch
                else dict(old.structured_content)
            ),
            feature_snapshot=(
                dict(patch["feature_snapshot"])
                if "feature_snapshot" in patch
                else dict(old.feature_snapshot)
            ),
            chart_image_path=str(patch.get("chart_image_path", old.chart_image_path)),
            created_at=old.created_at,
        )
        self._cases[rec.id] = rec
        return rec

    def delete_case(self, case_id: int) -> bool:
        """按主键删除复盘案例；若命中删除返回 ``True``。"""
        return self._cases.pop(int(case_id), None) is not None

    # --- LLM 工具调用审计与 Token 统计（llm_tool_audit_log 内存镜像） ---
    def record_llm_tool_call(self, entry: dict[str, Any]) -> LLMToolAuditRecord:
        """记录一条 LLM 工具调用或对话审计日志（日期默认取上海时区当日，计数钳位为非负）。"""
        td = _normalize_date8(entry.get("trade_date") or _today_shanghai_ymd(), "trade_date")
        tool_name = str(entry.get("tool_name") or "").strip()
        if not tool_name:
            raise ValueError("tool_name must not be empty")
        p_tok = max(0, int(entry.get("prompt_tokens", 0)))
        c_tok = max(0, int(entry.get("completion_tokens", 0)))
        t_tok = max(0, int(entry.get("total_tokens", p_tok + c_tok)))
        self._llm_audit_seq += 1
        rec = LLMToolAuditRecord(
            id=self._llm_audit_seq,
            session_id=str(entry.get("session_id") or ""),
            channel=str(entry.get("channel") or "wechat"),
            user_id=str(entry.get("user_id") or ""),
            trade_date=td,
            tool_name=tool_name,
            args_json=dict(entry.get("args_json") or {}),
            result_summary=str(entry.get("result_summary") or ""),
            ok=bool(entry.get("ok", True)),
            error=str(entry.get("error") or ""),
            latency_ms=max(0, int(entry.get("latency_ms", 0))),
            provider=str(entry.get("provider") or ""),
            model=str(entry.get("model") or ""),
            prompt_tokens=p_tok,
            completion_tokens=c_tok,
            total_tokens=t_tok,
            created_at=_now_iso(),
        )
        self._llm_audit.append(rec)
        return rec

    def list_llm_tool_calls(
        self,
        *,
        user_id: str | None = None,
        trade_date: str | None = None,
        tool_name: str | None = None,
        limit: int = 100,
    ) -> list[LLMToolAuditRecord]:
        """按用户、日期与工具名倒序检索 LLM 调用审计日志。"""
        td_clean = _normalize_date8(trade_date, "trade_date") if trade_date else None
        out = [
            rec
            for rec in reversed(self._llm_audit)
            if (user_id is None or rec.user_id == user_id)
            and (td_clean is None or rec.trade_date == td_clean)
            and (tool_name is None or rec.tool_name == tool_name)
        ]
        return out[: max(1, limit)]

    def get_daily_token_usage(self, date_ymd: str) -> dict[str, int]:
        """汇总指定 8 位日期的 LLM 调用次数与输入/输出/总 Token 消耗。"""
        td = _normalize_date8(date_ymd, "date_ymd")
        matched = [r for r in self._llm_audit if r.trade_date == td]
        return {
            "calls": len(matched),
            "prompt_tokens": sum(r.prompt_tokens for r in matched),
            "completion_tokens": sum(r.completion_tokens for r in matched),
            "total_tokens": sum(r.total_tokens for r in matched),
        }

    # --- 同花顺云自选同步状态（ths_sync_state 单行内存镜像） ---
    def get_ths_sync_state(self) -> ThsSyncStateRecord | None:
        """获取当前同花顺同步状态单行记录；未初始化时返回 ``None``。"""
        return self._ths_state

    def upsert_ths_sync_state(
        self,
        *,
        cookie_encrypted: str | None = None,
        status: str | None = None,
        last_sync_at: datetime | str | None = None,
        last_error: str | None = None,
        synced_count: int | None = None,
    ) -> ThsSyncStateRecord:
        """以固定 ``id=1`` 增量更新同花顺同步状态（未传入字段沿用旧值，避免清空已加密 Cookie）。"""
        prev = self._ths_state
        rec = ThsSyncStateRecord(
            id=1,
            cookie_encrypted=(
                cookie_encrypted
                if cookie_encrypted is not None
                else (prev.cookie_encrypted if prev is not None else "")
            ),
            status=(
                status if status is not None else (prev.status if prev is not None else "idle")
            ),
            last_sync_at=(
                _to_iso(last_sync_at)
                if last_sync_at is not None
                else (prev.last_sync_at if prev is not None else "")
            ),
            last_error=(
                last_error
                if last_error is not None
                else (prev.last_error if prev is not None else "")
            ),
            synced_count=(
                int(synced_count)
                if synced_count is not None
                else (prev.synced_count if prev is not None else 0)
            ),
            updated_at=_now_iso(),
        )
        self._ths_state = rec
        return rec


class PostgresRepository:
    """基于 psycopg3 的生产环境 PostgreSQL 业务单库仓储实现（Tier 3）。

    设计要点：
    - 每次方法调用按需建立短连接并在单事务内完成写操作与 ``conn.commit()``，异常时由上下文管理器自动回滚；
    - 与 ``migrations/0001_init.sql`` 和 ``0002_llm_audit_and_defaults.sql`` 的表结构、联表视图
      （``v_watch_items``）、审计触发器（``trg_watch_items_audit``）与部分唯一索引协同工作；
    - 全部校验口径与 ``InMemoryRepository`` 保持严格等价，支持双后端无缝切换。
    """

    def __init__(self, dsn: str) -> None:
        """保存 PostgreSQL 连接串（DSN），连接在具体方法执行时延迟打开。"""
        self._dsn = dsn

    def _connect(self):
        """延迟导入 ``psycopg`` 并创建新的数据库连接，避免离线单测与轻量模块强依赖驱动。"""
        import psycopg

        return psycopg.connect(self._dsn)

    @staticmethod
    def _row_to_stock_dim(row: tuple[Any, ...]) -> StockDimRecord:
        """将 ``stocks_dim`` 查询行反序列化为 ``StockDimRecord``（自动清理 ``CHAR(6)`` 尾空格）。"""
        return StockDimRecord(
            code=str(row[0]).strip(),
            exchange=str(row[1]).strip(),
            full_code=str(row[2]).strip(),
            name=str(row[3] or ""),
            industry=str(row[4] or ""),
            sw_industry_l1=str(row[5] or ""),
            area=str(row[6] or ""),
            province=str(row[7] or ""),
            city=str(row[8] or ""),
            board=str(row[9]) if row[9] is not None else None,
            list_status=str(row[10] or "L"),
            list_date=str(row[11]).strip() if row[11] is not None else None,
            updated_at=_to_iso(row[12]),
        )

    @staticmethod
    def _row_to_watch(row: tuple[Any, ...]) -> WatchItemRecord:
        """将联表视图 ``v_watch_items`` 查询行反序列化为 ``WatchItemRecord``。"""
        return WatchItemRecord(
            id=int(row[0]),
            code=str(row[1]).strip(),
            exchange=str(row[2]).strip(),
            full_code=str(row[3]).strip(),
            name=str(row[4] or ""),
            industry=str(row[5] or ""),
            sw_industry_l1=str(row[6] or ""),
            area=str(row[7] or ""),
            province=str(row[8] or ""),
            city=str(row[9] or ""),
            board=str(row[10]) if row[10] is not None else None,
            group_name=str(row[11] or "default"),
            source=str(row[12] or "manual"),
            enabled=bool(row[13]),
            ths_removed=bool(row[14]),
            buy_zone_low=_to_opt_float(row[15]),
            buy_zone_high=_to_opt_float(row[16]),
            breakout_price=_to_opt_float(row[17]),
            stop_loss_price=_to_opt_float(row[18]),
            open_min_pct=float(row[19]),
            open_max_pct=float(row[20]),
            min_intraday_vol_ratio=float(row[21]),
            require_above_vwap=bool(row[22]),
            user_note=str(row[23] or ""),
            ai_note=str(row[24] or ""),
            updated_at=_to_iso(row[25]),
        )

    @staticmethod
    def _row_to_pending(row: tuple[Any, ...]) -> PendingConfirmationRecord:
        """将 ``pending_confirmations`` 查询行反序列化为 ``PendingConfirmationRecord``。"""
        return PendingConfirmationRecord(
            token=str(row[0]),
            short_code=str(row[1]),
            channel=str(row[2]),
            user_id=str(row[3]),
            action_type=str(row[4]),
            payload=dict(row[5]) if isinstance(row[5], dict) else {},
            diff_summary=str(row[6] or ""),
            expires_at=_to_iso(row[7]),
            status=str(row[8]),
            created_at=_to_iso(row[9]),
        )

    @staticmethod
    def _row_to_preset(row: tuple[Any, ...]) -> ChartPresetRecord:
        """将 ``chart_presets`` 查询行反序列化为 ``ChartPresetRecord``。"""
        return ChartPresetRecord(
            id=int(row[0]),
            name=str(row[1]),
            is_default=bool(row[2]),
            timeframe=str(row[3] or "1D"),
            instances=list(row[4]) if isinstance(row[4], list) else [],
            updated_at=_to_iso(row[5]),
        )

    @staticmethod
    def _row_to_indicator(row: tuple[Any, ...]) -> CustomIndicatorRecord:
        """将 ``custom_indicators`` 查询行反序列化为 ``CustomIndicatorRecord``。"""
        return CustomIndicatorRecord(
            id=int(row[0]),
            name=str(row[1]),
            display_mode=str(row[2]),
            formula=str(row[3]),
            params_schema=dict(row[4]) if isinstance(row[4], dict) else {},
            alert_enabled=bool(row[5]),
            alert_timeframe=str(row[6]) if row[6] is not None else None,
            updated_at=_to_iso(row[7]),
        )

    @staticmethod
    def _row_to_case(row: tuple[Any, ...]) -> CaseKnowledgeRecord:
        """将 ``case_knowledge_base`` 查询行反序列化为 ``CaseKnowledgeRecord``。"""
        c = str(row[1]).strip()
        ex = str(row[2]).strip()
        return CaseKnowledgeRecord(
            id=int(row[0]),
            code=c,
            exchange=ex,
            full_code=f"{c}.{ex}",
            name=str(row[3] or ""),
            industry=str(row[4] or ""),
            area=str(row[5] or ""),
            timeframe=str(row[6] or "1D"),
            start_date=str(row[7]).strip(),
            end_date=str(row[8]).strip(),
            title=str(row[9] or ""),
            outcome_tag=str(row[10] or "neutral"),
            tags=[str(t) for t in (row[11] or [])],
            template_version=str(row[12] or "v1"),
            structured_content=dict(row[13]) if isinstance(row[13], dict) else {},
            feature_snapshot=dict(row[14]) if isinstance(row[14], dict) else {},
            chart_image_path=str(row[15] or ""),
            created_at=_to_iso(row[16]),
        )

    @staticmethod
    def _row_to_llm_audit(row: tuple[Any, ...]) -> LLMToolAuditRecord:
        """将 ``llm_tool_audit_log`` 查询行反序列化为 ``LLMToolAuditRecord``。"""
        return LLMToolAuditRecord(
            id=int(row[0]),
            session_id=str(row[1] or ""),
            channel=str(row[2] or "wechat"),
            user_id=str(row[3] or ""),
            trade_date=str(row[4]).strip(),
            tool_name=str(row[5] or ""),
            args_json=dict(row[6]) if isinstance(row[6], dict) else {},
            result_summary=str(row[7] or ""),
            ok=bool(row[8]),
            error=str(row[9] or ""),
            latency_ms=int(row[10] or 0),
            provider=str(row[11] or ""),
            model=str(row[12] or ""),
            prompt_tokens=int(row[13] or 0),
            completion_tokens=int(row[14] or 0),
            total_tokens=int(row[15] or 0),
            created_at=_to_iso(row[16]),
        )

    # --- 股票维表（stocks_dim） ---
    def upsert_stocks_dim(self, rows: Sequence[StockDimRecord | dict[str, Any]]) -> int:
        """在单事务内通过 ``executemany`` 批量幂等写入或刷新 ``stocks_dim`` 维表。"""
        records = [_coerce_stock_dim(r) for r in rows]
        if not records:
            return 0
        sql = """
            INSERT INTO stocks_dim (
                code, exchange, name, industry, sw_industry_l1,
                area, province, city, board, list_status, list_date, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (code, exchange) DO UPDATE SET
                name = EXCLUDED.name,
                industry = EXCLUDED.industry,
                sw_industry_l1 = EXCLUDED.sw_industry_l1,
                area = EXCLUDED.area,
                province = EXCLUDED.province,
                city = EXCLUDED.city,
                board = EXCLUDED.board,
                list_status = EXCLUDED.list_status,
                list_date = EXCLUDED.list_date,
                updated_at = NOW()
        """
        params = [
            (
                r.code,
                r.exchange,
                r.name,
                r.industry,
                r.sw_industry_l1,
                r.area,
                r.province,
                r.city,
                r.board,
                r.list_status,
                r.list_date,
            )
            for r in records
        ]
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.executemany(sql, params)
            conn.commit()
        return len(records)

    def get_stock_dim(self, code: str, exchange: str) -> StockDimRecord | None:
        """按标准化的联合主键 ``(code, exchange)`` 查询单只股票维度信息。"""
        c, ex = _normalize_stock_key(code, exchange)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT code, exchange, full_code, name, industry, sw_industry_l1,
                       area, province, city, board, list_status, list_date, updated_at
                FROM stocks_dim
                WHERE code = %s AND exchange = %s
                """,
                (c, ex),
            )
            row = cur.fetchone()
        return self._row_to_stock_dim(row) if row is not None else None

    def search_stocks(
        self,
        q: str,
        *,
        limit: int = 20,
        list_status: str | None = "L",
    ) -> list[StockDimRecord]:
        """跨代码、简称、行业与省市的多字段模糊检索，并按五级匹配相关度排序。

        排序权重（数值越小越靠前，与 ``InMemoryRepository.search_stocks`` 语义一致）：
        ``0`` 代码/全码精确匹配 -> ``1`` 名称精确匹配 -> ``2`` 代码/名称前缀匹配 ->
        ``3`` 名称包含匹配 -> ``4`` 其余字段（行业/申万/地域）包含匹配。
        """
        needle = (q or "").strip()
        like = f"%{needle}%"
        prefix = f"{needle}%"
        where_parts = []
        params: list[Any] = []
        if list_status is not None:
            where_parts.append("list_status = %s")
            params.append(list_status)
        if needle:
            # 覆盖代码、全码、名称、传统行业、申万一级行业及省市地域共 8 个检索列
            where_parts.append(
                "(code ILIKE %s OR full_code ILIKE %s OR name ILIKE %s OR industry ILIKE %s "
                "OR sw_industry_l1 ILIKE %s OR area ILIKE %s OR province ILIKE %s OR city ILIKE %s)"
            )
            params.extend([like] * 8)
        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        order_sql = (
            "ORDER BY CASE "
            "WHEN code = %s OR full_code = %s THEN 0 "
            "WHEN name = %s THEN 1 "
            "WHEN code ILIKE %s OR name ILIKE %s THEN 2 "
            "WHEN name ILIKE %s THEN 3 "
            "ELSE 4 END, code, exchange"
            if needle
            else "ORDER BY code, exchange"
        )
        if needle:
            params.extend([needle, needle.upper(), needle, prefix, prefix, like])
        params.append(max(1, limit))

        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT code, exchange, full_code, name, industry, sw_industry_l1,
                       area, province, city, board, list_status, list_date, updated_at
                FROM stocks_dim
                {where_sql}
                {order_sql}
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
        return [self._row_to_stock_dim(r) for r in rows]

    def count_stocks_dim(self, *, list_status: str | None = None) -> int:
        """统计 ``stocks_dim`` 维表股票总数（可按 ``list_status`` 筛选在市/退市状态）。"""
        with self._connect() as conn, conn.cursor() as cur:
            if list_status is None:
                cur.execute("SELECT COUNT(*) FROM stocks_dim")
            else:
                cur.execute(
                    "SELECT COUNT(*) FROM stocks_dim WHERE list_status = %s", (list_status,)
                )
            row = cur.fetchone()
        return int(row[0]) if row else 0

    # 复用视图 v_watch_items 的统一列清单，自动联表带出 stocks_dim 中的名称/行业/地域/板块
    _WATCH_VIEW_SELECT = """
        SELECT id, code, exchange, full_code, name, industry, sw_industry_l1,
               area, province, city, board, group_name, source, enabled, ths_removed,
               buy_zone_low, buy_zone_high, breakout_price, stop_loss_price,
               open_min_pct, open_max_pct, min_intraday_vol_ratio, require_above_vwap,
               user_note, ai_note, updated_at
        FROM v_watch_items
    """

    def list_watch_items(
        self,
        *,
        group_name: str | None = None,
        enabled_only: bool = False,
    ) -> list[WatchItemRecord]:
        """从 ``v_watch_items`` 视图查询自选监控列表（按分组、代码、交易所确定性排序）。"""
        clauses: list[str] = []
        params: list[Any] = []
        if group_name is not None:
            clauses.append("group_name = %s")
            params.append(group_name)
        if enabled_only:
            clauses.append("enabled = TRUE")
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"{self._WATCH_VIEW_SELECT} {where_sql} ORDER BY group_name, code, exchange",
                params,
            )
            rows = cur.fetchall()
        return [self._row_to_watch(r) for r in rows]

    def get_watch_item(self, code: str, exchange: str) -> WatchItemRecord | None:
        """按标准化的 ``(code, exchange)`` 从 ``v_watch_items`` 视图获取单条自选记录。"""
        c, ex = _normalize_stock_key(code, exchange)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(f"{self._WATCH_VIEW_SELECT} WHERE code = %s AND exchange = %s", (c, ex))
            row = cur.fetchone()
        return self._row_to_watch(row) if row is not None else None

    def get_watch_item_by_id(self, item_id: int) -> WatchItemRecord | None:
        """按自增主键 ``id`` 从 ``v_watch_items`` 视图获取单条自选记录。"""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(f"{self._WATCH_VIEW_SELECT} WHERE id = %s", (item_id,))
            row = cur.fetchone()
        return self._row_to_watch(row) if row is not None else None

    def upsert_watch_item(self, item: dict[str, Any], *, actor: str = "web") -> WatchItemRecord:
        """幂等新增或更新一条自选监控标的，并通过事务级 ``app.actor`` 触发数据库审计日志。

        关键机制：
        1. 若记录已存在，未在 ``item`` 中传入的字段沿用旧值（支持部分字段更新）；
        2. 写库前先执行 ``validate_watch_item_fields``（与 PostgreSQL CHECK 约束镜像对齐）提前暴露错误；
        3. 在写事务内先调用 ``set_config('app.actor', norm_actor, true)`` 设置事务局部 GUC 变量
           （``is_local=true`` 保证事务结束后自动失效，避免连接复用串号），由触发器
           ``trg_watch_items_audit`` 自动捕获 ``INSERT``/``UPDATE`` 前后快照写入 ``watch_audit_log``。
        """
        raw_code = str(item.get("code") or item.get("symbol") or "").strip()
        raw_exch = str(item.get("exchange") or "").strip()
        code, exch = _normalize_stock_key(raw_code, raw_exch)

        # 读取已有自选行以便对未显式传入的字段保留旧值（实现增量合并语义）
        existing = self.get_watch_item(code, exch)
        source = str(item.get("source", existing.source if existing else "manual"))
        buy_low = (
            _to_opt_float(item["buy_zone_low"])
            if "buy_zone_low" in item
            else (existing.buy_zone_low if existing else None)
        )
        buy_high = (
            _to_opt_float(item["buy_zone_high"])
            if "buy_zone_high" in item
            else (existing.buy_zone_high if existing else None)
        )
        breakout = (
            _to_opt_float(item["breakout_price"])
            if "breakout_price" in item
            else (existing.breakout_price if existing else None)
        )
        stop_loss = (
            _to_opt_float(item["stop_loss_price"])
            if "stop_loss_price" in item
            else (existing.stop_loss_price if existing else None)
        )
        open_min = float(item.get("open_min_pct", existing.open_min_pct if existing else -4.0))
        open_max = float(item.get("open_max_pct", existing.open_max_pct if existing else 6.0))
        vol_ratio = float(
            item.get(
                "min_intraday_vol_ratio",
                existing.min_intraday_vol_ratio if existing else 1.0,
            )
        )
        # 在发往数据库前镜像校验 CHECK 约束，确保与 InMemoryRepository 抛出一致的 ValueError
        validate_watch_item_fields(
            source=source,
            buy_zone_low=buy_low,
            buy_zone_high=buy_high,
            breakout_price=breakout,
            stop_loss_price=stop_loss,
            open_min_pct=open_min,
            open_max_pct=open_max,
            min_intraday_vol_ratio=vol_ratio,
        )

        group_name = str(item.get("group_name", existing.group_name if existing else "default"))
        enabled = bool(item.get("enabled", existing.enabled if existing else True))
        ths_removed = bool(item.get("ths_removed", existing.ths_removed if existing else False))
        require_vwap = bool(
            item.get("require_above_vwap", existing.require_above_vwap if existing else False)
        )
        user_note = str(item.get("user_note", existing.user_note if existing else ""))
        ai_note = str(item.get("ai_note", existing.ai_note if existing else ""))
        norm_actor = _normalize_actor(actor)

        with self._connect() as conn:
            with conn.cursor() as cur:
                # 注入事务级会话上下文 app.actor（第三个参数 true 表示 SET LOCAL 仅作用于当前事务），
                # 供触发器 fn_watch_items_audit() 识别操作来源；未设置时触发器默认归类为 'datagrip'
                cur.execute("SELECT set_config('app.actor', %s, true)", (norm_actor,))
                cur.execute(
                    """
                    INSERT INTO watch_items (
                        code, exchange, group_name, source, enabled, ths_removed,
                        buy_zone_low, buy_zone_high, breakout_price, stop_loss_price,
                        open_min_pct, open_max_pct, min_intraday_vol_ratio,
                        require_above_vwap, user_note, ai_note, updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (code, exchange) DO UPDATE SET
                        group_name = EXCLUDED.group_name,
                        source = EXCLUDED.source,
                        enabled = EXCLUDED.enabled,
                        ths_removed = EXCLUDED.ths_removed,
                        buy_zone_low = EXCLUDED.buy_zone_low,
                        buy_zone_high = EXCLUDED.buy_zone_high,
                        breakout_price = EXCLUDED.breakout_price,
                        stop_loss_price = EXCLUDED.stop_loss_price,
                        open_min_pct = EXCLUDED.open_min_pct,
                        open_max_pct = EXCLUDED.open_max_pct,
                        min_intraday_vol_ratio = EXCLUDED.min_intraday_vol_ratio,
                        require_above_vwap = EXCLUDED.require_above_vwap,
                        user_note = EXCLUDED.user_note,
                        ai_note = EXCLUDED.ai_note,
                        updated_at = NOW()
                    """,
                    (
                        code,
                        exch,
                        group_name,
                        source,
                        enabled,
                        ths_removed,
                        buy_low,
                        buy_high,
                        breakout,
                        stop_loss,
                        open_min,
                        open_max,
                        vol_ratio,
                        require_vwap,
                        user_note,
                        ai_note,
                    ),
                )
            conn.commit()
        # 事务提交后从联表视图回读，返回含 stocks_dim 维表属性的完整记录
        res = self.get_watch_item(code, exch)
        assert res is not None
        return res

    def patch_watch_item(
        self,
        code: str,
        exchange: str,
        patch: dict[str, Any],
        *,
        actor: str = "web",
    ) -> WatchItemRecord:
        """局部更新已存在的自选标的；若目标不存在则抛出 ``KeyError`` 防止误创建新行。"""
        c, ex = _normalize_stock_key(code, exchange)
        if self.get_watch_item(c, ex) is None:
            raise KeyError(f"watch item ({c}, {ex}) not found")
        merged = dict(patch)
        merged["code"] = c
        merged["exchange"] = ex
        return self.upsert_watch_item(merged, actor=actor)

    def delete_watch_item(self, code: str, exchange: str, *, actor: str = "web") -> bool:
        """删除指定自选标的，并在同一事务中设置 ``app.actor`` 确保 ``DELETE`` 审计归属准确。"""
        c, ex = _normalize_stock_key(code, exchange)
        norm_actor = _normalize_actor(actor)
        with self._connect() as conn:
            with conn.cursor() as cur:
                # 同样通过事务级 GUC 透传操作者，令触发器 trg_watch_items_audit 准确记录 DELETE 来源
                cur.execute("SELECT set_config('app.actor', %s, true)", (norm_actor,))
                cur.execute("DELETE FROM watch_items WHERE code = %s AND exchange = %s", (c, ex))
                deleted = cur.rowcount > 0
            conn.commit()
        return deleted

    def list_watch_audit_log(
        self,
        *,
        code: str | None = None,
        exchange: str | None = None,
        limit: int = 50,
    ) -> list[WatchAuditRecord]:
        """按 ``id DESC`` 倒序查询 ``watch_audit_log`` 自选变更审计轨迹（可按标的过滤）。"""
        params: list[Any] = []
        where_sql = ""
        if code is not None:
            c, ex = _normalize_stock_key(code, exchange or "")
            where_sql = "WHERE code = %s AND exchange = %s"
            params.extend([c, ex])
        params.append(max(1, limit))
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT id, watch_id, code, exchange, actor, action, before_json, after_json, created_at
                FROM watch_audit_log
                {where_sql}
                ORDER BY id DESC
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
        return [
            WatchAuditRecord(
                id=int(r[0]),
                watch_id=int(r[1]) if r[1] is not None else None,
                code=str(r[2]).strip(),
                exchange=str(r[3]).strip(),
                actor=str(r[4]),
                action=str(r[5]),
                before_json=r[6] if isinstance(r[6], dict) else None,
                after_json=r[7] if isinstance(r[7], dict) else None,
                created_at=_to_iso(r[8]),
            )
            for r in rows
        ]

    # --- 盘中预警历史（alert_history） ---
    def record_alert(self, alert: dict[str, Any]) -> AlertHistoryRecord:
        """持久化一条盘中价格/量能触发预警事件（推送通道列表以 JSONB 存储）。"""
        code, exch = _normalize_stock_key(
            str(alert.get("code") or alert.get("symbol") or ""),
            str(alert.get("exchange") or ""),
        )
        td = _normalize_date8(alert["trade_date"], "alert trade_date")
        channels = [str(c) for c in (alert.get("channels") or [])]
        trigger_price = _to_opt_float(alert.get("trigger_price"))
        title = str(alert.get("title") or "")
        body = str(alert.get("body") or "")
        alert_type = str(alert.get("alert_type") or "trigger")
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO alert_history (
                        code, exchange, trade_date, alert_type, trigger_price, title, body, channels
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                    RETURNING id, created_at
                    """,
                    (
                        code,
                        exch,
                        td,
                        alert_type,
                        trigger_price,
                        title,
                        body,
                        json.dumps(channels),
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return AlertHistoryRecord(
            id=int(row[0]),
            code=code,
            exchange=exch,
            full_code=f"{code}.{exch}",
            trade_date=td,
            alert_type=alert_type,
            trigger_price=trigger_price,
            title=title,
            body=body,
            channels=channels,
            created_at=_to_iso(row[1]),
        )

    def list_alert_history(
        self,
        *,
        code: str | None = None,
        exchange: str | None = None,
        trade_date: str | None = None,
        limit: int = 100,
    ) -> list[AlertHistoryRecord]:
        """按标的或交易日倒序查询盘中预警触发历史。"""
        clauses: list[str] = []
        params: list[Any] = []
        if code is not None:
            c, ex = _normalize_stock_key(code, exchange or "")
            clauses.append("code = %s AND exchange = %s")
            params.extend([c, ex])
        if trade_date is not None:
            clauses.append("trade_date = %s")
            params.append(trade_date.strip().replace("-", ""))
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, limit))
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT id, code, exchange, trade_date, alert_type, trigger_price,
                       title, body, channels, created_at
                FROM alert_history
                {where_sql}
                ORDER BY id DESC
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
        return [
            AlertHistoryRecord(
                id=int(r[0]),
                code=str(r[1]).strip(),
                exchange=str(r[2]).strip(),
                full_code=f"{str(r[1]).strip()}.{str(r[2]).strip()}",
                trade_date=str(r[3]).strip(),
                alert_type=str(r[4]),
                trigger_price=_to_opt_float(r[5]),
                title=str(r[6] or ""),
                body=str(r[7] or ""),
                channels=list(r[8]) if isinstance(r[8], list) else [],
                created_at=_to_iso(r[9]),
            )
            for r in rows
        ]

    # --- 鉴权会话（auth_sessions，仅落盘摘要 token_hash） ---
    def create_auth_session(
        self,
        token_hash: str,
        *,
        device_label: str = "",
        expires_at: datetime,
    ) -> int:
        """创建或续期一条 Web/API 鉴权会话记录（按 ``token_hash`` 唯一键幂等 upsert），返回会话主键 ID。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO auth_sessions (token_hash, device_label, expires_at)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (token_hash) DO UPDATE SET
                        device_label = EXCLUDED.device_label,
                        expires_at = EXCLUDED.expires_at
                    RETURNING id
                    """,
                    (token_hash, device_label, _to_utc_dt(expires_at)),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return int(row[0])

    def is_auth_session_valid(
        self,
        token_hash: str,
        *,
        now: datetime | None = None,
    ) -> bool:
        """检查指定 ``token_hash`` 对应的会话是否存在且尚未过期（``expires_at > now``）。"""
        ref = _now_utc(now)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM auth_sessions WHERE token_hash = %s AND expires_at > %s",
                (token_hash, ref),
            )
            return cur.fetchone() is not None

    def revoke_auth_session(self, token_hash: str) -> bool:
        """主动吊销指定 ``token_hash`` 会话；若命中并删除则返回 ``True``。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM auth_sessions WHERE token_hash = %s", (token_hash,))
                deleted = cur.rowcount > 0
            conn.commit()
        return deleted

    # --- 写操作二次确认状态机（pending_confirmations，Spec 7.8） ---
    def create_pending(
        self,
        user_id: str,
        action_type: str,
        payload: dict[str, Any],
        diff_summary: str,
        *,
        channel: str = "wechat",
        ttl_sec: int = DEFAULT_PENDING_TTL_SEC,
        short_code: str | None = None,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """创建一条待用户短码确认的写操作提案（默认 5 分钟 TTL，单用户活跃上限 3 条）。

        在同一数据库事务内依次完成：
        1. 惰性清理该用户已超时的 ``pending`` 记录为 ``expired``，以释放部分唯一索引
           ``uq_pending_user_short_code (WHERE status = 'pending')`` 占用的短码与并发槽位；
        2. 校验当前活跃提案数不超过 ``MAX_ACTIVE_PENDING_PER_USER``（超出抛 ``PendingLimitError``）；
        3. 分配不与活跃提案冲突的 2 位短码（或校验显式指定短码），并生成 24 字节随机 ``token`` 主键落库。

        Args:
            user_id: 发起请求的用户标识（非空）。
            action_type: 提案动作类型（如 ``watch_upsert`` / ``watch_delete``）。
            payload: 待执行写操作的参数载荷（以 JSONB 存储）。
            diff_summary: 面向用户展示的变更摘要文本。
            channel: 来源通道（默认 ``wechat``）。
            ttl_sec: 过期秒数（默认 300 秒，即 5 分钟）。
            short_code: 可选显式指定短码（用于测试或自定义流程）。
            now: 可选参考当前时间（用于确定性测试）。

        Returns:
            新创建的 ``PendingConfirmationRecord``。
        """
        uid = str(user_id).strip()
        if not uid:
            raise ValueError("user_id must not be empty")
        if ttl_sec <= 0:
            raise ValueError("ttl_sec must be > 0")
        ref_now = _now_utc(now)
        expires_at = ref_now + timedelta(seconds=ttl_sec)
        # 24 字节密码学安全随机 token 作为表主键，防止外部枚举猜测
        token = secrets.token_urlsafe(24)

        with self._connect() as conn:
            with conn.cursor() as cur:
                # 先在同事务内清理超时未确认提案，释放并发上限及部分唯一索引上的短码占用
                cur.execute(
                    """
                    UPDATE pending_confirmations
                    SET status = 'expired'
                    WHERE user_id = %s AND status = 'pending' AND expires_at <= %s
                    """,
                    (uid, ref_now),
                )
                # 读取仍处于活跃态的短码集合，用于上限检查与短码防冲突分配
                cur.execute(
                    "SELECT short_code FROM pending_confirmations WHERE user_id = %s AND status = 'pending'",
                    (uid,),
                )
                used = {str(r[0]) for r in cur.fetchall()}
                if len(used) >= MAX_ACTIVE_PENDING_PER_USER:
                    raise PendingLimitError(
                        f"maximum {MAX_ACTIVE_PENDING_PER_USER} active pending confirmations reached"
                    )
                sc = _pick_unique_short_code(used, explicit=short_code)
                cur.execute(
                    """
                    INSERT INTO pending_confirmations (
                        token, short_code, channel, user_id, action_type,
                        payload, diff_summary, expires_at, status, created_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s, %s, 'pending', %s)
                    RETURNING token, short_code, channel, user_id, action_type,
                              payload, diff_summary, expires_at, status, created_at
                    """,
                    (
                        token,
                        sc,
                        str(channel or "wechat"),
                        uid,
                        str(action_type),
                        json.dumps(payload, ensure_ascii=False),
                        str(diff_summary or ""),
                        expires_at,
                        ref_now,
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return self._row_to_pending(row)

    def list_pending(
        self,
        user_id: str,
        *,
        include_inactive: bool = False,
        now: datetime | None = None,
    ) -> list[PendingConfirmationRecord]:
        """列出指定用户的待确认提案（按 ``created_at ASC`` 排序）。

        查询前先触发一次惰性 TTL 过期清理并提交，保证外部观察到的状态与过期时间严格一致。
        """
        uid = str(user_id).strip()
        ref_now = _now_utc(now)
        with self._connect() as conn:
            with conn.cursor() as cur:
                # 惰性将已超 5 分钟 TTL 的 pending 置为 expired，避免前端/Bot 看到已失效提案
                cur.execute(
                    """
                    UPDATE pending_confirmations
                    SET status = 'expired'
                    WHERE user_id = %s AND status = 'pending' AND expires_at <= %s
                    """,
                    (uid, ref_now),
                )
                status_sql = "" if include_inactive else "AND status = 'pending'"
                cur.execute(
                    f"""
                    SELECT token, short_code, channel, user_id, action_type,
                           payload, diff_summary, expires_at, status, created_at
                    FROM pending_confirmations
                    WHERE user_id = %s {status_sql}
                    ORDER BY created_at ASC
                    """,
                    (uid,),
                )
                rows = cur.fetchall()
            conn.commit()
        return [self._row_to_pending(r) for r in rows]

    def _transition_pending_pg(
        self,
        user_id: str,
        short_code: str | None,
        *,
        target_status: str,
        action_word: str,
        now: datetime | None,
    ) -> PendingConfirmationRecord:
        """在单事务内将用户待确认提案流转至 ``confirmed`` 或 ``cancelled``。

        状态机防歧义与超时清理细节：
        - 进入后首先批量把已过期的 ``pending`` 标记为 ``expired``；
        - 若在后续校验中发现无匹配、已过期或多条并发歧义，抛业务异常前会先显式 ``conn.commit()``，
          确保刚刚完成的过期状态清理不会随异常回滚；
        - 显式指定 ``short_code`` 但未命中活跃记录时，会二次查询是否存在同短码的 ``expired`` 记录，
          以区分抛出 ``PendingExpiredError``（提示已超 5 分钟 TTL）或 ``PendingConfirmationError``（不存在）；
        - 未指定短码且活跃提案超过 1 条时抛 ``PendingAmbiguityError``，要求用户回复“确认/取消 + 短码”。
        """
        uid = str(user_id).strip()
        ref_now = _now_utc(now)
        with self._connect() as conn:
            with conn.cursor() as cur:
                # 步骤 1：惰性过期清理（超过 expires_at 的 pending 自动转为 expired）
                cur.execute(
                    """
                    UPDATE pending_confirmations
                    SET status = 'expired'
                    WHERE user_id = %s AND status = 'pending' AND expires_at <= %s
                    """,
                    (uid, ref_now),
                )
                # 步骤 2：按创建时间升序读取该用户剩余活跃待确认列表
                cur.execute(
                    """
                    SELECT token, short_code
                    FROM pending_confirmations
                    WHERE user_id = %s AND status = 'pending'
                    ORDER BY created_at ASC
                    """,
                    (uid,),
                )
                active = [(str(r[0]), str(r[1])) for r in cur.fetchall()]
                chosen_token: str | None = None
                if short_code is not None and str(short_code).strip():
                    sc = str(short_code).strip()
                    for tok, code in active:
                        if code == sc:
                            chosen_token = tok
                            break
                    if chosen_token is None:
                        # 未在活跃集找到该短码时，区分“曾存在但已超时过期”与“根本不存在”两种错误语义
                        cur.execute(
                            """
                            SELECT 1 FROM pending_confirmations
                            WHERE user_id = %s AND short_code = %s AND status = 'expired'
                            LIMIT 1
                            """,
                            (uid, sc),
                        )
                        has_exp = cur.fetchone() is not None
                        # 显式提交前置过期 UPDATE，防止抛异常退出 with 块导致过期状态被回滚
                        conn.commit()
                        if has_exp:
                            raise PendingExpiredError(
                                f"pending confirmation {sc} has expired (5m TTL)"
                            )
                        raise PendingConfirmationError(f"pending confirmation {sc} not found")
                else:
                    # 未传短码时仅在恰好存在 1 条活跃提案时允许直接确认/取消，避免误操作
                    if not active:
                        conn.commit()
                        raise PendingConfirmationError("no active pending confirmation")
                    if len(active) > 1:
                        codes = [c for _, c in active]
                        conn.commit()
                        raise PendingAmbiguityError(
                            f"multiple pending confirmations active ({', '.join(codes)}); "
                            f"reply '{action_word} {codes[0]}'",
                            short_codes=codes,
                        )
                    chosen_token = active[0][0]

                # 步骤 3：按唯一主键 token 原子推进状态并返回完整记录
                cur.execute(
                    """
                    UPDATE pending_confirmations
                    SET status = %s
                    WHERE token = %s
                    RETURNING token, short_code, channel, user_id, action_type,
                              payload, diff_summary, expires_at, status, created_at
                    """,
                    (target_status, chosen_token),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return self._row_to_pending(row)

    def confirm_pending(
        self,
        user_id: str,
        short_code: str | None = None,
        *,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """确认执行指定用户的待确认提案（状态迁移至 ``confirmed``）。"""
        return self._transition_pending_pg(
            user_id, short_code, target_status="confirmed", action_word="确认", now=now
        )

    def cancel_pending(
        self,
        user_id: str,
        short_code: str | None = None,
        *,
        now: datetime | None = None,
    ) -> PendingConfirmationRecord:
        """取消指定用户的待确认提案（状态迁移至 ``cancelled``）。"""
        return self._transition_pending_pg(
            user_id, short_code, target_status="cancelled", action_word="取消", now=now
        )

    # --- 图表多实例预设（chart_presets） ---
    def list_chart_presets(self) -> list[ChartPresetRecord]:
        """列出全部图表预设，默认预设排在首位，其余按 ``id ASC`` 排序。"""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, name, is_default, timeframe, instances, updated_at
                FROM chart_presets
                ORDER BY is_default DESC, id ASC
                """
            )
            rows = cur.fetchall()
        return [self._row_to_preset(r) for r in rows]

    def get_chart_preset(self, name_or_id: str | int) -> ChartPresetRecord | None:
        """按主键 ID（整型或纯数字字符串优先尝试）或唯一名称查询图表预设。"""
        with self._connect() as conn, conn.cursor() as cur:
            if isinstance(name_or_id, int) or (
                isinstance(name_or_id, str) and name_or_id.isdigit()
            ):
                cur.execute(
                    """
                    SELECT id, name, is_default, timeframe, instances, updated_at
                    FROM chart_presets WHERE id = %s
                    """,
                    (int(name_or_id),),
                )
                row = cur.fetchone()
                if row is not None:
                    return self._row_to_preset(row)
            cur.execute(
                """
                SELECT id, name, is_default, timeframe, instances, updated_at
                FROM chart_presets WHERE name = %s
                """,
                (str(name_or_id).strip(),),
            )
            row = cur.fetchone()
        return self._row_to_preset(row) if row is not None else None

    def get_default_chart_preset(self) -> ChartPresetRecord | None:
        """获取默认图表预设；若暂无显式标记 ``is_default=TRUE`` 的记录则回退返回首条预设。"""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, name, is_default, timeframe, instances, updated_at
                FROM chart_presets
                ORDER BY is_default DESC, id ASC
                LIMIT 1
                """
            )
            row = cur.fetchone()
        return self._row_to_preset(row) if row is not None else None

    def upsert_chart_preset(self, preset: dict[str, Any]) -> ChartPresetRecord:
        """按唯一名称新增或更新图表多实例预设。

        当 ``is_default=True`` 时，会在同一事务内先将其他所有预设的 ``is_default`` 置为 ``FALSE``，
        确保全局至多仅有一个默认图表模板。
        """
        name = str(preset.get("name") or "").strip()
        if not name:
            raise ValueError("chart preset name must not be empty")
        is_default = bool(preset.get("is_default", False))
        timeframe = str(preset.get("timeframe") or "1D").strip()
        instances = [dict(x) for x in (preset.get("instances") or [])]

        with self._connect() as conn:
            with conn.cursor() as cur:
                # 在同一事务内清除其余预设的默认标记，保持全局默认预设唯一性
                if is_default:
                    cur.execute("UPDATE chart_presets SET is_default = FALSE WHERE name <> %s", (name,))
                cur.execute(
                    """
                    INSERT INTO chart_presets (name, is_default, timeframe, instances, updated_at)
                    VALUES (%s, %s, %s, %s::jsonb, NOW())
                    ON CONFLICT (name) DO UPDATE SET
                        is_default = EXCLUDED.is_default,
                        timeframe = EXCLUDED.timeframe,
                        instances = EXCLUDED.instances,
                        updated_at = NOW()
                    RETURNING id, name, is_default, timeframe, instances, updated_at
                    """,
                    (name, is_default, timeframe, json.dumps(instances, ensure_ascii=False)),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return self._row_to_preset(row)

    def delete_chart_preset(self, name_or_id: str | int) -> bool:
        """按 ID（数字型优先）或名称删除图表预设；删除成功返回 ``True``。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                if isinstance(name_or_id, int) or (
                    isinstance(name_or_id, str) and name_or_id.isdigit()
                ):
                    cur.execute("DELETE FROM chart_presets WHERE id = %s", (int(name_or_id),))
                    if cur.rowcount > 0:
                        conn.commit()
                        return True
                cur.execute("DELETE FROM chart_presets WHERE name = %s", (str(name_or_id).strip(),))
                deleted = cur.rowcount > 0
            conn.commit()
        return deleted

    # --- 自定义公式指标（custom_indicators） ---
    def list_indicators(self) -> list[CustomIndicatorRecord]:
        """按 ``id ASC`` 列出全部已保存的自定义公式指标。"""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, name, display_mode, formula, params_schema,
                       alert_enabled, alert_timeframe, updated_at
                FROM custom_indicators
                ORDER BY id ASC
                """
            )
            rows = cur.fetchall()
        return [self._row_to_indicator(r) for r in rows]

    def upsert_indicator(self, indicator: dict[str, Any]) -> CustomIndicatorRecord:
        """按唯一名称幂等新增或更新自定义 DSL 公式指标定义。

        写入前校验名称与公式非空以及 ``display_mode`` 属于 ``{'overlay', 'pane'}``，
        参数模式 ``params_schema`` 以 JSONB 存储。
        """
        name = str(indicator.get("name") or "").strip()
        if not name:
            raise ValueError("indicator name must not be empty")
        display_mode = str(indicator.get("display_mode") or "overlay").strip().lower()
        if display_mode not in _VALID_DISPLAY_MODES:
            raise ValueError(f"invalid display_mode: {display_mode!r}")
        formula = str(indicator.get("formula") or "").strip()
        if not formula:
            raise ValueError("indicator formula must not be empty")
        params_schema = dict(indicator.get("params_schema") or {})
        alert_enabled = bool(indicator.get("alert_enabled", False))
        alert_tf = str(indicator["alert_timeframe"]) if indicator.get("alert_timeframe") else None

        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO custom_indicators (
                        name, display_mode, formula, params_schema,
                        alert_enabled, alert_timeframe, updated_at
                    )
                    VALUES (%s, %s, %s, %s::jsonb, %s, %s, NOW())
                    ON CONFLICT (name) DO UPDATE SET
                        display_mode = EXCLUDED.display_mode,
                        formula = EXCLUDED.formula,
                        params_schema = EXCLUDED.params_schema,
                        alert_enabled = EXCLUDED.alert_enabled,
                        alert_timeframe = EXCLUDED.alert_timeframe,
                        updated_at = NOW()
                    RETURNING id, name, display_mode, formula, params_schema,
                              alert_enabled, alert_timeframe, updated_at
                    """,
                    (
                        name,
                        display_mode,
                        formula,
                        json.dumps(params_schema, ensure_ascii=False),
                        alert_enabled,
                        alert_tf,
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return self._row_to_indicator(row)

    def delete_indicator(self, name_or_id: str | int) -> bool:
        """按 ID（数字型优先）或名称删除自定义公式指标；删除成功返回 ``True``。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                if isinstance(name_or_id, int) or (
                    isinstance(name_or_id, str) and name_or_id.isdigit()
                ):
                    cur.execute("DELETE FROM custom_indicators WHERE id = %s", (int(name_or_id),))
                    if cur.rowcount > 0:
                        conn.commit()
                        return True
                cur.execute(
                    "DELETE FROM custom_indicators WHERE name = %s", (str(name_or_id).strip(),)
                )
                deleted = cur.rowcount > 0
            conn.commit()
        return deleted

    # --- 复盘案例知识库（case_knowledge_base） ---
    def create_case(self, case: dict[str, Any]) -> CaseKnowledgeRecord:
        """创建一条复盘案例知识记录并持久化至 PostgreSQL。

        强制校验证券联合键、8 位起止日期（``start_date <= end_date``）与非空标题；
        若调用方未显式传入股票名称、行业或地域，则自动查询 ``stocks_dim`` 进行补全。

        Args:
            case: 案例字典，至少包含 ``code``/``symbol``、``start_date``、``end_date`` 与 ``title``。

        Returns:
            入库后的 ``CaseKnowledgeRecord`` 完整记录。
        """
        code, exch = _normalize_stock_key(
            str(case.get("code") or case.get("symbol") or ""),
            str(case.get("exchange") or ""),
        )
        start_d = _normalize_date8(case["start_date"], "start_date")
        end_d = _normalize_date8(case["end_date"], "end_date")
        if start_d > end_d:
            raise ValueError(f"start_date ({start_d}) must be <= end_date ({end_d})")
        title = str(case.get("title") or "").strip()
        if not title:
            raise ValueError("case title must not be empty")
        # 优先回填 stocks_dim 中的权威名称/行业/地域，避免案例入库时冗余信息缺失
        dim = self.get_stock_dim(code, exch)
        with self._connect() as conn:
            with conn.cursor() as cur:
                # tags 直接写入 PostgreSQL 原生 TEXT[] 数组；结构化复盘正文与特征快照以 JSONB 落盘
                cur.execute(
                    """
                    INSERT INTO case_knowledge_base (
                        code, exchange, name, industry, area, timeframe,
                        start_date, end_date, title, outcome_tag, tags,
                        template_version, structured_content, feature_snapshot, chart_image_path
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s)
                    RETURNING id, code, exchange, name, industry, area, timeframe,
                              start_date, end_date, title, outcome_tag, tags,
                              template_version, structured_content, feature_snapshot,
                              chart_image_path, created_at
                    """,
                    (
                        code,
                        exch,
                        str(case.get("name") or (dim.name if dim else "")),
                        str(case.get("industry") or (dim.industry if dim else "")),
                        str(case.get("area") or (dim.area if dim else "")),
                        str(case.get("timeframe") or "1D"),
                        start_d,
                        end_d,
                        title,
                        str(case.get("outcome_tag") or "neutral"),
                        [str(t) for t in (case.get("tags") or [])],
                        str(case.get("template_version") or "v1"),
                        json.dumps(dict(case.get("structured_content") or {}), ensure_ascii=False),
                        json.dumps(dict(case.get("feature_snapshot") or {}), ensure_ascii=False),
                        str(case.get("chart_image_path") or ""),
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return self._row_to_case(row)

    def get_case(self, case_id: int) -> CaseKnowledgeRecord | None:
        """按主键 ``case_id`` 查询单条复盘案例；不存在时返回 ``None``。"""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, code, exchange, name, industry, area, timeframe,
                       start_date, end_date, title, outcome_tag, tags,
                       template_version, structured_content, feature_snapshot,
                       chart_image_path, created_at
                FROM case_knowledge_base WHERE id = %s
                """,
                (int(case_id),),
            )
            row = cur.fetchone()
        return self._row_to_case(row) if row is not None else None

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
        """按多维条件筛选复盘案例列表（按 ``id DESC`` 最新优先排序）。

        Args:
            code: 可选股票代码（可传 ``000001.SZ`` 或配合 ``exchange`` 使用）。
            exchange: 可选交易所代码。
            tag: 可选标签精确匹配（利用 PostgreSQL ``%s = ANY(tags)`` 数组匹配）。
            outcome_tag: 可选结果标签精确匹配（如 ``win`` / ``loss`` / ``neutral``）。
            industry: 可选行业关键字（大小写不敏感模糊匹配 ``ILIKE``）。
            limit: 返回条数上限，最小钳位为 1。

        Returns:
            满足全部给定条件的复盘案例列表。
        """
        clauses: list[str] = []
        params: list[Any] = []
        if code is not None:
            c, ex = _normalize_stock_key(code, exchange or "")
            clauses.append("code = %s AND exchange = %s")
            params.extend([c, ex])
        if tag is not None:
            clauses.append("%s = ANY(tags)")
            params.append(tag)
        if outcome_tag is not None:
            clauses.append("outcome_tag = %s")
            params.append(outcome_tag)
        if industry is not None:
            clauses.append("industry ILIKE %s")
            params.append(f"%{industry}%")
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, limit))
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT id, code, exchange, name, industry, area, timeframe,
                       start_date, end_date, title, outcome_tag, tags,
                       template_version, structured_content, feature_snapshot,
                       chart_image_path, created_at
                FROM case_knowledge_base
                {where_sql}
                ORDER BY id DESC
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
        return [self._row_to_case(r) for r in rows]

    def patch_case(self, case_id: int, patch: dict[str, Any]) -> CaseKnowledgeRecord:
        """局部更新指定复盘案例的元信息、结构化内容或特征快照。

        采用“先读旧值再合并补丁字段”策略，保留未传入字段及原有证券主键与 ``created_at``；
        若更新了日期范围或标题，同样执行 ``start_date <= end_date`` 与非空校验。

        Args:
            case_id: 案例主键 ID。
            patch: 需要更新的字段补丁字典。

        Returns:
            更新后的完整 ``CaseKnowledgeRecord``。

        Raises:
            KeyError: 当 ``case_id`` 不存在时抛出。
            ValueError: 当起止日期倒挂或标题为空时抛出。
        """
        old = self.get_case(case_id)
        if old is None:
            raise KeyError(f"case {case_id} not found")
        start_d = (
            _normalize_date8(patch["start_date"], "start_date")
            if "start_date" in patch
            else old.start_date
        )
        end_d = (
            _normalize_date8(patch["end_date"], "end_date") if "end_date" in patch else old.end_date
        )
        if start_d > end_d:
            raise ValueError(f"start_date ({start_d}) must be <= end_date ({end_d})")
        title = str(patch.get("title", old.title)).strip()
        if not title:
            raise ValueError("case title must not be empty")
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE case_knowledge_base
                    SET name = %s, industry = %s, area = %s, timeframe = %s,
                        start_date = %s, end_date = %s, title = %s, outcome_tag = %s,
                        tags = %s, template_version = %s,
                        structured_content = %s::jsonb, feature_snapshot = %s::jsonb,
                        chart_image_path = %s
                    WHERE id = %s
                    RETURNING id, code, exchange, name, industry, area, timeframe,
                              start_date, end_date, title, outcome_tag, tags,
                              template_version, structured_content, feature_snapshot,
                              chart_image_path, created_at
                    """,
                    (
                        str(patch.get("name", old.name)),
                        str(patch.get("industry", old.industry)),
                        str(patch.get("area", old.area)),
                        str(patch.get("timeframe", old.timeframe)),
                        start_d,
                        end_d,
                        title,
                        str(patch.get("outcome_tag", old.outcome_tag)),
                        [str(t) for t in patch["tags"]] if "tags" in patch else list(old.tags),
                        str(patch.get("template_version", old.template_version)),
                        json.dumps(
                            dict(patch["structured_content"])
                            if "structured_content" in patch
                            else dict(old.structured_content),
                            ensure_ascii=False,
                        ),
                        json.dumps(
                            dict(patch["feature_snapshot"])
                            if "feature_snapshot" in patch
                            else dict(old.feature_snapshot),
                            ensure_ascii=False,
                        ),
                        str(patch.get("chart_image_path", old.chart_image_path)),
                        int(case_id),
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return self._row_to_case(row)

    def delete_case(self, case_id: int) -> bool:
        """按主键删除复盘案例；若实际删除到记录则返回 ``True``，否则返回 ``False``。"""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM case_knowledge_base WHERE id = %s", (int(case_id),))
                deleted = cur.rowcount > 0
            conn.commit()
        return deleted

    # --- LLM 工具调用审计与 Token 统计（llm_tool_audit_log，Spec 7.7） ---
    def record_llm_tool_call(self, entry: dict[str, Any]) -> LLMToolAuditRecord:
        """持久化一条 LLM 工具调用或模型对话审计日志。

        日期未传入时默认按上海时区自然日（``YYYYMMDD``）归账；延迟与 Token 计数钳位为非负，
        以满足 ``0002_llm_audit_and_defaults.sql`` 中的非负 CHECK 约束。

        Args:
            entry: 审计事件字典，必须包含非空 ``tool_name``。

        Returns:
            入库后的 ``LLMToolAuditRecord``。
        """
        td = _normalize_date8(entry.get("trade_date") or _today_shanghai_ymd(), "trade_date")
        tool_name = str(entry.get("tool_name") or "").strip()
        if not tool_name:
            raise ValueError("tool_name must not be empty")
        # 对各 Token 字段做非负钳位；若未单独传入 total_tokens，则默认取 prompt + completion 之和
        p_tok = max(0, int(entry.get("prompt_tokens", 0)))
        c_tok = max(0, int(entry.get("completion_tokens", 0)))
        t_tok = max(0, int(entry.get("total_tokens", p_tok + c_tok)))
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO llm_tool_audit_log (
                        session_id, channel, user_id, trade_date, tool_name,
                        args_json, result_summary, ok, error, latency_ms,
                        provider, model, prompt_tokens, completion_tokens, total_tokens
                    )
                    VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id, session_id, channel, user_id, trade_date, tool_name,
                              args_json, result_summary, ok, error, latency_ms,
                              provider, model, prompt_tokens, completion_tokens,
                              total_tokens, created_at
                    """,
                    (
                        str(entry.get("session_id") or ""),
                        str(entry.get("channel") or "wechat"),
                        str(entry.get("user_id") or ""),
                        td,
                        tool_name,
                        json.dumps(dict(entry.get("args_json") or {}), ensure_ascii=False),
                        str(entry.get("result_summary") or ""),
                        bool(entry.get("ok", True)),
                        str(entry.get("error") or ""),
                        max(0, int(entry.get("latency_ms", 0))),
                        str(entry.get("provider") or ""),
                        str(entry.get("model") or ""),
                        p_tok,
                        c_tok,
                        t_tok,
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return self._row_to_llm_audit(row)

    def list_llm_tool_calls(
        self,
        *,
        user_id: str | None = None,
        trade_date: str | None = None,
        tool_name: str | None = None,
        limit: int = 100,
    ) -> list[LLMToolAuditRecord]:
        """按用户、交易日或工具名倒序查询 LLM 工具调用审计记录。"""
        clauses: list[str] = []
        params: list[Any] = []
        if user_id is not None:
            clauses.append("user_id = %s")
            params.append(user_id)
        if trade_date is not None:
            clauses.append("trade_date = %s")
            params.append(_normalize_date8(trade_date, "trade_date"))
        if tool_name is not None:
            clauses.append("tool_name = %s")
            params.append(tool_name)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, limit))
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT id, session_id, channel, user_id, trade_date, tool_name,
                       args_json, result_summary, ok, error, latency_ms,
                       provider, model, prompt_tokens, completion_tokens,
                       total_tokens, created_at
                FROM llm_tool_audit_log
                {where_sql}
                ORDER BY id DESC
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
        return [self._row_to_llm_audit(r) for r in rows]

    def get_daily_token_usage(self, date_ymd: str) -> dict[str, int]:
        """按 8 位日期聚合当日全部 LLM 调用次数及 Token 消耗（供每日配额熔断与成本观测使用）。"""
        td = _normalize_date8(date_ymd, "date_ymd")
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*),
                       COALESCE(SUM(prompt_tokens), 0),
                       COALESCE(SUM(completion_tokens), 0),
                       COALESCE(SUM(total_tokens), 0)
                FROM llm_tool_audit_log
                WHERE trade_date = %s
                """,
                (td,),
            )
            row = cur.fetchone()
        if row is None:
            return {"calls": 0, "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
        return {
            "calls": int(row[0]),
            "prompt_tokens": int(row[1]),
            "completion_tokens": int(row[2]),
            "total_tokens": int(row[3]),
        }

    # --- 同花顺云自选同步状态（ths_sync_state，单行状态表 id=1） ---
    def get_ths_sync_state(self) -> ThsSyncStateRecord | None:
        """读取同花顺云自选同步状态单行记录；尚未配置过时返回 ``None``。"""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, cookie_encrypted, status, last_sync_at, last_error, synced_count, updated_at
                FROM ths_sync_state
                ORDER BY id ASC
                LIMIT 1
                """
            )
            row = cur.fetchone()
        if row is None:
            return None
        return ThsSyncStateRecord(
            id=int(row[0]),
            cookie_encrypted=str(row[1] or ""),
            status=str(row[2] or "idle"),
            last_sync_at=_to_iso(row[3]),
            last_error=str(row[4] or ""),
            synced_count=int(row[5] or 0),
            updated_at=_to_iso(row[6]),
        )

    def upsert_ths_sync_state(
        self,
        *,
        cookie_encrypted: str | None = None,
        status: str | None = None,
        last_sync_at: datetime | str | None = None,
        last_error: str | None = None,
        synced_count: int | None = None,
    ) -> ThsSyncStateRecord:
        """幂等更新同花顺云自选同步状态（固定主键 ``id = 1`` 的单行模型）。

        所有参数均为可选增量更新语义：仅传入非 ``None`` 的字段会被覆盖，未传入字段沿用旧值，
        从而避免状态上报（如写入同步错误或计数）意外覆盖已保存的加密 Cookie 密文。

        Args:
            cookie_encrypted: Fernet/AES 加密后的同花顺 Cookie 密文（传空字符串可显式清空）。
            status: 同步状态（如 ``idle`` / ``ok`` / ``error`` / ``expired``）。
            last_sync_at: 最近一次同步完成时间（自动归一化为 UTC ``TIMESTAMPTZ``）。
            last_error: 最近一次失败原因摘要。
            synced_count: 最近一次同步覆盖的自选条数。

        Returns:
            更新落库后的 ``ThsSyncStateRecord``。
        """
        # 先加载旧状态做字段级合并，确保局部状态更新不会丢失已有加密凭据或历史统计
        prev = self.get_ths_sync_state()
        enc = (
            cookie_encrypted
            if cookie_encrypted is not None
            else (prev.cookie_encrypted if prev is not None else "")
        )
        st = status if status is not None else (prev.status if prev is not None else "idle")
        sync_dt = (
            _to_utc_dt(last_sync_at)
            if last_sync_at is not None
            else (_to_utc_dt(prev.last_sync_at) if (prev is not None and prev.last_sync_at) else None)
        )
        err = (
            last_error if last_error is not None else (prev.last_error if prev is not None else "")
        )
        cnt = (
            int(synced_count)
            if synced_count is not None
            else (prev.synced_count if prev is not None else 0)
        )
        with self._connect() as conn:
            with conn.cursor() as cur:
                # 固定写入 id=1 并结合 ON CONFLICT (id) DO UPDATE 维持全局单行状态语义
                cur.execute(
                    """
                    INSERT INTO ths_sync_state (
                        id, cookie_encrypted, status, last_sync_at, last_error, synced_count, updated_at
                    )
                    VALUES (1, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (id) DO UPDATE SET
                        cookie_encrypted = EXCLUDED.cookie_encrypted,
                        status = EXCLUDED.status,
                        last_sync_at = EXCLUDED.last_sync_at,
                        last_error = EXCLUDED.last_error,
                        synced_count = EXCLUDED.synced_count,
                        updated_at = NOW()
                    RETURNING id, cookie_encrypted, status, last_sync_at, last_error, synced_count, updated_at
                    """,
                    (enc, st, sync_dt, err, cnt),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return ThsSyncStateRecord(
            id=int(row[0]),
            cookie_encrypted=str(row[1] or ""),
            status=str(row[2] or "idle"),
            last_sync_at=_to_iso(row[3]),
            last_error=str(row[4] or ""),
            synced_count=int(row[5] or 0),
            updated_at=_to_iso(row[6]),
        )


def preview_watchlist_import(
    repo: BigBRepository,
    incoming: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """以只读方式预演批量自选导入的差异分类（新增 / 更新 / 无变化 / 非法）。

    该函数绝不向仓储执行任何写入操作，常用于 Web 端导入向导、同花顺同步预检或
    AI 写操作生成 ``diff_summary`` 二次确认提案前的无副作用试算。

    Args:
        repo: 业务仓储实例（只读调用 ``get_stock_dim`` 与 ``get_watch_item``）。
        incoming: 待导入的自选条目字典序列。

    Returns:
        差异报告字典，包含 ``added``、``updated``、``unchanged``、``invalid`` 四个明细列表
        及各分类计数的 ``summary`` 字典。
    """
    added: list[dict[str, Any]] = []
    updated: list[dict[str, Any]] = []
    unchanged: list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []

    # 仅对用户可编辑的监控策略与备注字段进行变更比对（跳过系统时间戳、只读维表字段等）
    compare_fields = (
        "group_name",
        "enabled",
        "buy_zone_low",
        "buy_zone_high",
        "breakout_price",
        "stop_loss_price",
        "open_min_pct",
        "open_max_pct",
        "min_intraday_vol_ratio",
        "require_above_vwap",
        "user_note",
    )

    for raw in incoming:
        # 阶段一：逐条执行代码标准化、stocks_dim 外键存在性检查及 watch_items 字段约束校验；
        # 失败条目收拢至 invalid 而不中断整批预演
        try:
            raw_code = str(raw.get("code") or raw.get("symbol") or "").strip()
            raw_exch = str(raw.get("exchange") or "").strip()
            code, exch = _normalize_stock_key(raw_code, raw_exch)
            dim = repo.get_stock_dim(code, exch)
            if dim is None:
                raise LookupError(f"stock {code}.{exch} not in stocks_dim")
            validate_watch_item_fields(
                source=str(raw.get("source", "manual")),
                buy_zone_low=_to_opt_float(raw.get("buy_zone_low")),
                buy_zone_high=_to_opt_float(raw.get("buy_zone_high")),
                breakout_price=_to_opt_float(raw.get("breakout_price")),
                stop_loss_price=_to_opt_float(raw.get("stop_loss_price")),
                open_min_pct=float(raw.get("open_min_pct", -4.0)),
                open_max_pct=float(raw.get("open_max_pct", 6.0)),
                min_intraday_vol_ratio=float(raw.get("min_intraday_vol_ratio", 1.0)),
            )
        except Exception as exc:
            invalid.append({"input": dict(raw), "error": str(exc)})
            continue

        # 阶段二：与现有自选表比对，未命中视为新增（added）
        existing = repo.get_watch_item(code, exch)
        if existing is None:
            added.append(
                {
                    "code": code,
                    "exchange": exch,
                    "full_code": f"{code}.{exch}",
                    "name": dim.name,
                    "payload": dict(raw),
                }
            )
            continue

        # 阶段三：仅对比输入载荷中显式携带的字段（保留局部增量更新语义），并将浮点型统一规整避免字符串/Decimal 误报差异
        changes: dict[str, dict[str, Any]] = {}
        ex_dict = existing.to_dict()
        for f in compare_fields:
            if f not in raw:
                continue
            new_val = (
                _to_opt_float(raw[f])
                if f
                in {
                    "buy_zone_low",
                    "buy_zone_high",
                    "breakout_price",
                    "stop_loss_price",
                    "open_min_pct",
                    "open_max_pct",
                    "min_intraday_vol_ratio",
                }
                else raw[f]
            )
            if ex_dict.get(f) != new_val:
                changes[f] = {"old": ex_dict.get(f), "new": new_val}

        if changes:
            updated.append(
                {
                    "code": code,
                    "exchange": exch,
                    "full_code": f"{code}.{exch}",
                    "name": dim.name,
                    "changes": changes,
                }
            )
        else:
            unchanged.append(
                {"code": code, "exchange": exch, "full_code": f"{code}.{exch}", "name": dim.name}
            )

    return {
        "added": added,
        "updated": updated,
        "unchanged": unchanged,
        "invalid": invalid,
        "summary": {
            "added": len(added),
            "updated": len(updated),
            "unchanged": len(unchanged),
            "invalid": len(invalid),
        },
    }
