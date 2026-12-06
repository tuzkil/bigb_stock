"""系统全链路核心数据契约（Contracts）定义模块。

所属层级：
    Core 基础设施层（跨模块、跨容器通信的唯一数据结构真源）。

核心数据流契约：
    - 基础值对象：``SymbolRef``（证券引用）、``PriceZone``（价格区间）；
    - Contract 2 ``SignalSnapshot``：信号层产出的严格因果（<= T）日频候选特征快照；
    - Contract 3 ``SignalOutcome``：评估层 ``eval_lab`` 严格基于 > T 未来行情回填的收益标签；
    - ``DailyPick``：打分层 ``ranker`` 产出的每日精选标的（0~5 只，弱市可空仓）；
    - Contract 4 ``TradePlan``：复盘层 ``review`` 产出的次日执行计划，交由 ``monitor`` 消费；
    - ``ManualWatchItem``：盘中热加载的手工自选盯盘条目（``workspace/manual_watch.json``）；
    - 盘中事件联合类型 ``MarketEvent``（``QuoteTick`` / ``TradeTick`` / ``BarEvent`` / ``ExternalAlertEvent``）
      及统一推送载体 ``AlertMessage``。
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

# 契约结构版本号，写入持久化 JSON/数据库字段以支撑后续平滑演进
SCHEMA_VERSION = "1.0"


class _ContractMixin:
    """数据契约通用序列化/反序列化混入类（支持字典与 JSON 互转及向前兼容字段过滤）。"""

    def to_dict(self) -> dict[str, Any]:
        """递归转换为标准 Python 字典（供 JSON 序列化或入库使用）。"""
        return asdict(self)  # type: ignore[arg-type]

    def to_json(self, indent: int | None = 2) -> str:
        """序列化为保留中文原字符的 JSON 字符串。"""
        return json.dumps(self.to_dict(), ensure_ascii=False, indent=indent)

    @classmethod
    def from_dict(cls, data: dict[str, Any]):
        """从字典构造契约实例，自动忽略当前类未定义的额外字段以保证向后/向前兼容。"""
        valid_keys = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        filtered = {k: v for k, v in data.items() if k in valid_keys}
        return cls(**filtered)

    @classmethod
    def from_json(cls, raw: str):
        """从 JSON 字符串反序列化为契约实例。"""
        return cls.from_dict(json.loads(raw))


@dataclass(frozen=True, slots=True)
class SymbolRef(_ContractMixin):
    """轻量证券引用值对象，支持 ``symbol`` 与 ``(code, exchange)`` 双向自动补齐。

    Attributes:
        market: 市场标识，默认 ``"CN_A"``。
        symbol: 展示及兼容全码（如 ``000001.SZ``）。
        name: 证券简称。
        exchange: 交易所代码（如 ``SH`` / ``SZ`` / ``BJ``）。
        code: 6 位数字证券代码。
        asset_type: 资产类别（``stock`` / ``index`` / ``etf`` / ``sector``）。
    """

    market: str = "CN_A"
    symbol: str = ""
    name: str = ""
    exchange: str = ""
    code: str = ""
    asset_type: str = "stock"

    def __post_init__(self) -> None:
        """构造后自动同步补全 ``symbol`` 与 ``(code, exchange)``，并校验非空约束。"""
        sym = self.symbol.strip()
        code = self.code.strip()
        exch = self.exchange.strip().upper()
        # 仅传入 code + exchange 时拼接为标准 symbol；仅传入 symbol 时反向拆分出 code 与 exchange
        if not sym and code and exch:
            sym = f"{code}.{exch}"
            object.__setattr__(self, "symbol", sym)
        elif sym and "." in sym:
            c, e = sym.split(".", 1)
            if not code:
                object.__setattr__(self, "code", c.strip())
            if not exch:
                object.__setattr__(self, "exchange", e.strip().upper())
        if not self.symbol:
            raise ValueError("symbol (or code + exchange) must not be empty")

    @property
    def full_code(self) -> str:
        """返回与 ``NormalizedSymbol.full_code`` 对齐的完整证券代码。"""
        return self.symbol


@dataclass(frozen=True, slots=True)
class PriceZone(_ContractMixin):
    """价格区间值对象（用于表达支撑需求区或阻力供给区）。

    Attributes:
        low: 区间下沿价格（必须 > 0 且 <= high）。
        high: 区间上沿价格（必须 > 0）。
        label: 区间语义标签（如 ``demand`` / ``supply``）。
    """

    low: float
    high: float
    label: str = ""

    def __post_init__(self) -> None:
        """校验价格区间上下沿的正值性与有序性。"""
        if self.low <= 0 or self.high <= 0:
            raise ValueError("price zone bounds must be positive")
        if self.low > self.high:
            raise ValueError(f"price zone low ({self.low}) > high ({self.high})")


@dataclass(slots=True)
class SignalSnapshot(_ContractMixin):
    """Contract 2：信号层产出的严格因果（<= T）日频候选特征快照。

    所有字段均由 ``PointInTimeReader`` 截止信号日 T 的可见历史计算，绝不允许混入 > T 数据，
    同时作为 ``ranker`` 排序输入与历史归因数据集的特征表。
    """

    symbol: str  # 标准化证券代码（code.exchange）
    signal_date: str  # 信号生成交易日（YYYYMMDD）
    market: str = "CN_A"  # 所属市场
    name: str = ""  # 证券简称
    entry_source: str = "vol_price"  # 入选子策略来源：vol_price / ema20_vol / hybrid
    close: float = 0.0  # T 日收盘价（用于展示与参考锚点）
    vol_ratio: float = 0.0  # T 日量比（相对近期均量）
    price_chg_2d: float = 0.0  # 近 2 日涨跌幅（%）
    ret_20d: float = 0.0  # 近 20 日区间收益率（%）
    ret_60d: float = 0.0  # 近 60 日区间收益率（%）
    ret_120d: float = 0.0  # 近 120 日区间收益率（%）
    rps_20: float = 0.0  # 20 日全市场相对强度分位（0~100）
    rps_60: float = 0.0  # 60 日全市场相对强度分位（0~100）
    turnover_rate: float = 0.0  # 换手率（%）
    circ_mv: float = 0.0  # 流通市值（万元或统一口径）
    atr14_pct: float = 0.0  # 14 日真实波幅占收盘价百分比（%）
    ma20_dist_pct: float = 0.0  # 收盘价相对 20 日均线乖离率（%）
    body_ratio: float = 0.0  # K 线实体占当日振幅比例
    close_pos: float = 0.0  # 收盘价在当日高低区间的相对位置（0~1）
    upper_shadow_ratio: float = 0.0  # 上影线占当日振幅比例
    lower_shadow_ratio: float = 0.0  # 下影线占当日振幅比例
    dist_to_demand_pct: float = 0.0  # 距下方最近需求区距离（%）
    dist_to_supply_pct: float = 0.0  # 距上方最近供给区距离（%）
    breakout_20d: bool = False  # 是否突破近 20 日新高
    range_pos_250d: float = 0.0  # 在过去 250 日价格区间中的相对位置（0~1）
    sector_code: str = ""  # 所属申万行业代码
    sector_ret_5d: float = 0.0  # 所属行业近 5 日涨跌幅（%）
    sector_rps: float = 0.0  # 所属行业相对强度分位
    market_breadth20: float = 0.5  # 全市场站上 20 日线个股占比（市场宽度，0~1）
    limit_up_streak: int = 0  # 连续涨停天数（用于过滤过度一致高位连板）
    signal_count_10: int = 1  # 近 10 日内触发信号次数
    up_streak: int = 0  # 连续收阳/上涨天数
    strategy_version: str = "v2.0"  # 产出该快照的策略版本号
    schema_version: str = SCHEMA_VERSION  # 契约版本号


@dataclass(slots=True)
class SignalOutcome(_ContractMixin):
    """Contract 3：评估层 ``eval_lab`` 严格基于 > T 未来行情回填的信号表现标签。

    架构红线：仅允许 ``eval_lab`` 读写该契约，严禁 ``signal`` / ``ranker`` 线上推理读取。
    """

    symbol: str  # 标准化证券代码
    signal_date: str  # 对应信号日 T（YYYYMMDD）
    market: str = "CN_A"  # 所属市场
    t1_buyable: bool = True  # T+1 是否实际可买入（剔除一字涨停/停牌等）
    t1_status: str = "buyable"  # T+1 可成交诊断状态码
    t1_open_adj: float = 0.0  # T+1 开盘复权入场基准价
    ret_1d: float | None = None  # T+1 买入持有 1 个交易日收益率（%）
    ret_3d: float | None = None  # 持有 3 个交易日收益率（%）
    ret_5d: float | None = None  # 持有 5 个交易日收益率（%）
    ret_15d: float | None = None  # 持有 15 个交易日收益率（%）
    ret_20d: float | None = None  # 持有 20 个交易日收益率（%）
    max_gain_5d: float | None = None  # 5 日内最大浮盈（%）
    max_drawdown_5d: float | None = None  # 5 日内最大回撤（%）
    max_gain_20d: float | None = None  # 20 日内最大浮盈（%）
    max_drawdown_20d: float | None = None  # 20 日内最大回撤（%）
    excess_ret_5d: float | None = None  # 相对基准指数 5 日超额收益（%）
    excess_ret_20d: float | None = None  # 相对基准指数 20 日超额收益（%）
    is_top20_5d: bool | None = None  # 5 日收益是否位列当日候选前 20%
    is_top20_20d: bool | None = None  # 20 日收益是否位列当日候选前 20%
    label_status: str = "pending"  # 回填状态：complete（完整）/ pending（待补全）/ unbuyable（不可买）
    schema_version: str = SCHEMA_VERSION  # 契约版本号


@dataclass(slots=True)
class DailyPick(_ContractMixin):
    """打分层 ``ranker`` 产出的每日精选标的条目（通常 0~5 只，弱市允许 0 只）。"""

    symbol: str  # 标准化证券代码
    signal_date: str  # 信号日（YYYYMMDD）
    rank: int  # 当日综合排序名次（从 1 开始）
    score: float  # 打分模型输出分值
    ranker_name: str  # 产出该精选的打分器名称（规则/ML）
    market: str = "CN_A"  # 所属市场
    name: str = ""  # 证券简称
    entry_source: str = "vol_price"  # 候选入口策略来源
    close: float = 0.0  # T 日收盘价
    reasons: list[str] = field(default_factory=list)  # 可解释性入选理由列表
    schema_version: str = SCHEMA_VERSION  # 契约版本号


@dataclass(slots=True)
class TradePlan(_ContractMixin):
    """Contract 4：复盘层 ``review`` 产出的次日执行计划，由盯盘层 ``monitor`` 消费执行。

    须经 ``core.validators.validate_trade_plan`` 硬性风控检验通过后方可生效；
    若 AI 复盘不可用则由 ``build_fallback_trade_plan`` 产出 ``status="fallback"`` 兜底计划。
    """

    symbol: str  # 标准化证券代码
    signal_date: str  # 信号日 T（YYYYMMDD）
    plan_date: str  # 计划生效执行日，通常为 T+1（YYYYMMDD）
    market: str = "CN_A"  # 所属市场
    name: str = ""  # 证券简称
    archetype: str = "mid_small_elastic"  # 股性分类（大盘趋势/中小弹性/区间震荡/高波题材）
    status: Literal["active", "fallback", "invalidated"] = "active"  # 计划状态：生效/规则兜底/已作废
    is_fallback: bool = False  # 是否由确定性规则兜底生成
    open_min_pct: float = -3.0  # 集合竞价可接受开盘跌幅下限（%）
    open_max_pct: float = 5.0  # 集合竞价可接受开盘涨幅上限（%）
    buy_zone_low: float = 0.0  # 回踩低吸买区下沿（元）
    buy_zone_high: float = 0.0  # 回踩低吸买区上沿（元）
    breakout_price: float = 0.0  # 放量突破触发价（元）
    stop_loss_price: float = 0.0  # 结构失效/止损触发价（元）
    target_price: float = 0.0  # 预期第一目标参考价（元）
    min_intraday_vol_ratio: float = 1.2  # 突破确认所需最小盘中量比
    require_above_vwap: bool = True  # 是否要求价格站稳分时均价（VWAP）上方
    tv_url: str = ""  # TradingView 一键看图链接
    chart_path: str = ""  # 盘后生成的复盘 K 线图本地路径
    summary: str = ""  # 一句话核心交易计划摘要
    risk_warnings: list[str] = field(default_factory=list)  # 风险提示条目列表
    notes: str = ""  # 补充说明与结构观察笔记
    schema_version: str = SCHEMA_VERSION  # 契约版本号

    @staticmethod
    def json_schema() -> dict[str, Any]:
        """返回供 Gemini ``response_schema`` 使用的标准 JSON Schema 定义。

        用于约束大语言模型严格输出结构化数值与枚举，减少解析失败与格式漂移。
        """
        return {
            "type": "object",
            "required": [
                "archetype",
                "open_min_pct",
                "open_max_pct",
                "buy_zone_low",
                "buy_zone_high",
                "breakout_price",
                "stop_loss_price",
                "target_price",
                "min_intraday_vol_ratio",
                "require_above_vwap",
                "summary",
                "risk_warnings",
                "notes",
            ],
            "properties": {
                "archetype": {
                    "type": "string",
                    "enum": [
                        "large_cap_trend",
                        "mid_small_elastic",
                        "range_oscillator",
                        "high_beta_theme",
                    ],
                },
                "open_min_pct": {"type": "number"},
                "open_max_pct": {"type": "number"},
                "buy_zone_low": {"type": "number"},
                "buy_zone_high": {"type": "number"},
                "breakout_price": {"type": "number"},
                "stop_loss_price": {"type": "number"},
                "target_price": {"type": "number"},
                "min_intraday_vol_ratio": {"type": "number"},
                "require_above_vwap": {"type": "boolean"},
                "summary": {"type": "string"},
                "risk_warnings": {"type": "array", "items": {"type": "string"}},
                "notes": {"type": "string"},
            },
        }


@dataclass(slots=True)
class ManualWatchItem(_ContractMixin):
    """盘中支持热加载的手工自选盯盘条目（对应 ``workspace/manual_watch.json``）。

    用于在盘中无需重启容器即可临时新增、修改或暂停关注个股的买区/突破/止损价位。
    """

    symbol: str  # 标准化证券代码
    market: str = "CN_A"  # 所属市场
    name: str = ""  # 证券简称
    enabled: bool = True  # 是否启用监控（False 转为 TradePlan 时映射为 invalidated）
    buy_zone_low: float = 0.0  # 回踩买区下沿
    buy_zone_high: float = 0.0  # 回踩买区上沿
    breakout_price: float = 0.0  # 突破监控价
    stop_loss_price: float = 0.0  # 止损警示价
    open_min_pct: float = -4.0  # 开盘跌幅容忍下限（%）
    open_max_pct: float = 6.0  # 开盘涨幅容忍上限（%）
    min_intraday_vol_ratio: float = 1.0  # 最小盘中量比要求
    require_above_vwap: bool = False  # 是否要求站上分时均价
    note: str = ""  # 手工备注（将带 ``[手动监控]`` 前缀写入计划摘要）

    def to_trade_plan(self, signal_date: str, plan_date: str) -> TradePlan:
        """将手工自选条目适配为标准 ``TradePlan``，供盘中盯盘状态机统一调度。"""
        return TradePlan(
            market=self.market,
            symbol=self.symbol,
            name=self.name,
            signal_date=signal_date,
            plan_date=plan_date,
            status="active" if self.enabled else "invalidated",
            open_min_pct=self.open_min_pct,
            open_max_pct=self.open_max_pct,
            buy_zone_low=self.buy_zone_low,
            buy_zone_high=self.buy_zone_high,
            breakout_price=self.breakout_price,
            stop_loss_price=self.stop_loss_price,
            min_intraday_vol_ratio=self.min_intraday_vol_ratio,
            require_above_vwap=self.require_above_vwap,
            summary=f"[手动监控] {self.note}".strip(),
        )


@dataclass(frozen=True, slots=True)
class QuoteTick(_ContractMixin):
    """盘中实时行情快照事件（L1 轮询或桥接推送的统一标准结构）。"""

    symbol: str  # 标准化证券代码
    timestamp: str  # 行情时间戳（ISO 8601 字符串）
    last_price: float  # 最新成交价（元）
    open_price: float  # 当日开盘价（元）
    high_price: float  # 当日最高价（元）
    low_price: float  # 当日最低价（元）
    pre_close: float  # 前收盘价（元）
    volume: float  # 累计成交量（股）
    amount: float  # 累计成交额（元）
    market: str = "CN_A"  # 所属市场
    bid1: float = 0.0  # 买一价（元）
    ask1: float = 0.0  # 卖一价（元）
    vol_ratio: float = 0.0  # 实时量比
    source: str = "unknown"  # 行情数据源标识（如 eastmoney / tdx / nuc_bridge）
    event_type: str = "quote_tick"  # 固定事件类型判别标签


@dataclass(frozen=True, slots=True)
class TradeTick(_ContractMixin):
    """盘中逐笔成交事件（用于 L2 / 分笔资金流扩展）。"""

    symbol: str  # 标准化证券代码
    timestamp: str  # 成交时间戳（ISO 8601）
    price: float  # 逐笔成交价（元）
    volume: float  # 逐笔成交量（股）
    side: str = "unknown"  # 主动买卖方向：B（主买）/ S（主卖）/ N（中性）
    market: str = "CN_A"  # 所属市场
    source: str = "unknown"  # 数据源标识
    event_type: str = "trade_tick"  # 固定事件类型判别标签


@dataclass(frozen=True, slots=True)
class BarEvent(_ContractMixin):
    """盘中聚合分钟 K 线事件（由实时状态引擎按 1m / 5m 周期合成）。"""

    symbol: str  # 标准化证券代码
    timestamp: str  # K 线结束/归属时间戳（ISO 8601）
    freq: str  # K 线周期（如 ``1m`` / ``5m``）
    open_price: float  # 周期开盘价
    high_price: float  # 周期最高价
    low_price: float  # 周期最低价
    close_price: float  # 周期收盘价
    volume: float  # 周期成交量（股）
    amount: float  # 周期成交额（元）
    market: str = "CN_A"  # 所属市场
    source: str = "state_engine"  # 合成来源标识
    event_type: str = "bar"  # 固定事件类型判别标签


@dataclass(frozen=True, slots=True)
class ExternalAlertEvent(_ContractMixin):
    """外部 Webhook 接入告警事件（例如 TradingView 自定义脚本条件触发）。"""

    symbol: str  # 标准化证券代码
    timestamp: str  # 告警接收时间戳（ISO 8601）
    trigger_name: str  # 触发规则名称
    price: float = 0.0  # 触发时报价（元）
    message: str = ""  # 外部携带的文本详情
    market: str = "CN_A"  # 所属市场
    source: str = "tradingview"  # 外部来源标识
    event_type: str = "external_alert"  # 固定事件类型判别标签


# 盘中盯盘事件总线支持的全部行情/外部事件联合类型
MarketEvent = QuoteTick | TradeTick | BarEvent | ExternalAlertEvent


@dataclass(frozen=True, slots=True)
class AlertMessage(_ContractMixin):
    """统一告警与复盘推送消息载体，由 ``NotificationRouter`` 按 ``level`` 分级路由。"""

    level: Literal["info", "review", "trigger", "critical", "error"]  # 严重度级别，决定路由通道
    title: str  # 通知标题
    body: str  # 通知正文（多行文本）
    symbol: str = ""  # 关联证券代码（可选）
    image_paths: list[str] = field(default_factory=list)  # 待随消息附带的本地图片路径列表
    tv_url: str = ""  # 点击跳转的 TradingView 链接（可选）
    metadata: dict[str, Any] = field(default_factory=dict)  # 扩展审计/业务上下文元数据
