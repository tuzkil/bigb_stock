"""bigb_stock 核心基础层统一导出入口。

所属层级：
    Core 基础设施层，为采集（ingest）、信号（signal）、打分（ranker）、复盘（review）、
    评估（eval_lab）、Web API（api）及盘中盯盘（monitor）提供公共契约与工具。

架构约束：
    本模块刻意**不导出** ``PointInTimeReader`` 与 ``OutcomeReader``：
    1. 避免盘中轻量容器 ``bigb-monitor``（内存预算 192m）导入 ``bigb_stock.core`` 时
       间接引入 DuckDB / Polars 等重依赖；
    2. 配合架构守卫测试，防止非 ``eval_lab`` 模块意外导入 ``OutcomeReader`` 导致未来信息泄漏。
"""

from bigb_stock.core.calendar import TradingCalendar, export_holidays_json
from bigb_stock.core.config import (
    DEFAULT_BIGB_HOME,
    REDACTED,
    AppConfig,
    BarkConfig,
    FeishuConfig,
    GeminiConfig,
    NucBridgeConfig,
    OpenAIConfig,
    SecretRedactor,
    SourcesConfig,
    WebConfig,
    create_redaction_filter,
    install_loguru_redaction,
    load_app_config,
    load_archetypes_config,
    load_secrets_env,
    load_sources_config,
    redact_secrets,
    register_secret,
    register_secrets_from_config,
    resolve_bigb_home,
)
from bigb_stock.core.contracts import (
    SCHEMA_VERSION,
    AlertMessage,
    BarEvent,
    DailyPick,
    ExternalAlertEvent,
    ManualWatchItem,
    MarketEvent,
    PriceZone,
    QuoteTick,
    SignalOutcome,
    SignalSnapshot,
    SymbolRef,
    TradePlan,
    TradeTick,
)
from bigb_stock.core.notifier import (
    BarkChannel,
    ConsoleChannel,
    FeishuChannel,
    NotificationRouter,
    NotifierChannel,
)
from bigb_stock.core.symbols import (
    AssetType,
    BoardType,
    Exchange,
    NormalizedSymbol,
    SymbolNormalizer,
    ThemeSymbol,
    normalize_symbol,
)
from bigb_stock.core.validators import (
    ValidationResult,
    build_fallback_trade_plan,
    validate_trade_plan,
)

__all__ = [
    "AlertMessage",
    "AppConfig",
    "AssetType",
    "BarEvent",
    "BarkChannel",
    "BarkConfig",
    "BoardType",
    "ConsoleChannel",
    "DEFAULT_BIGB_HOME",
    "DailyPick",
    "Exchange",
    "ExternalAlertEvent",
    "FeishuChannel",
    "FeishuConfig",
    "GeminiConfig",
    "ManualWatchItem",
    "MarketEvent",
    "NormalizedSymbol",
    "NotificationRouter",
    "NotifierChannel",
    "NucBridgeConfig",
    "OpenAIConfig",
    "PriceZone",
    "QuoteTick",
    "REDACTED",
    "SCHEMA_VERSION",
    "SecretRedactor",
    "SignalOutcome",
    "SignalSnapshot",
    "SourcesConfig",
    "SymbolNormalizer",
    "SymbolRef",
    "ThemeSymbol",
    "TradePlan",
    "TradeTick",
    "TradingCalendar",
    "ValidationResult",
    "WebConfig",
    "build_fallback_trade_plan",
    "create_redaction_filter",
    "export_holidays_json",
    "install_loguru_redaction",
    "load_app_config",
    "load_archetypes_config",
    "load_secrets_env",
    "load_sources_config",
    "normalize_symbol",
    "redact_secrets",
    "register_secret",
    "register_secrets_from_config",
    "resolve_bigb_home",
    "validate_trade_plan",
]
