"""量化技术指标、多周期重采样、安全公式 DSL 与专业出图子包统一导出入口。

所属层级：
    指标与图表计算层（``bigb_stock.indicators``），面向 Web API、盘中盯盘与复盘报告提供纯计算与渲染能力。

核心子模块划分：
    - ``resampler``：全周期重采样引擎（1D/ND/1W/1M 与 1m..240m），负责动态前复权、A 股交易时段对齐与双换手率计算。
    - ``builtin``：多实例声明式内置指标引擎（双布林带、MA/EMA、ATR/ATR%、HV、BBW、AMP/TR/TRF）。
    - ``chart_renderer``：无头多线程安全 TradingView 暗色专业 K 线 PNG 渲染器。
    - ``dsl``：零动态代码执行的受限指标公式 DSL（自定义词法/递归下降语法解析/因果求值/LLM 转译校验）。
    - ``tdx_intraday``：多主站测速通达信分钟线供给端，带自适应 TTL 缓存与 BaoStock 历史降级备源。
    - ``alert_scheduler``：自定义分钟/日线收线警报调度器，负责精确收线时刻判定、去重与通知落库。
"""

from __future__ import annotations

from bigb_stock.indicators.alert_scheduler import (
    BarCloseAlertScheduler,
    is_bar_close_time,
    list_bar_close_times,
)
from bigb_stock.indicators.builtin import (
    BUILTIN_TEMPLATES,
    DEFAULT_DUAL_BOLL_INSTANCES,
    IndicatorInstance,
    compute_indicators,
    list_builtin_templates,
)
from bigb_stock.indicators.chart_renderer import render_pro_chart_png
from bigb_stock.indicators.dsl import (
    BUILTIN_SERIES,
    MAX_FORMULA_CHARS,
    MAX_NESTING_DEPTH,
    MAX_STATEMENTS,
    WHITELISTED_FUNCTIONS,
    DSLError,
    DSLProgram,
    DSLSecurityError,
    DSLSyntaxError,
    evaluate_dsl,
    parse_dsl,
    tokenize_dsl,
    translate_formula_to_dsl,
)
from bigb_stock.indicators.resampler import (
    ParsedTimeframe,
    fetch_tdx_1m_bars,
    parse_timeframe,
    resample_daily_bars,
    resample_intraday_bars,
)
from bigb_stock.indicators.tdx_intraday import TdxIntradayProvider

__all__ = [
    "BUILTIN_SERIES",
    "BUILTIN_TEMPLATES",
    "DEFAULT_DUAL_BOLL_INSTANCES",
    "MAX_FORMULA_CHARS",
    "MAX_NESTING_DEPTH",
    "MAX_STATEMENTS",
    "WHITELISTED_FUNCTIONS",
    "BarCloseAlertScheduler",
    "DSLError",
    "DSLProgram",
    "DSLSecurityError",
    "DSLSyntaxError",
    "IndicatorInstance",
    "ParsedTimeframe",
    "TdxIntradayProvider",
    "compute_indicators",
    "evaluate_dsl",
    "fetch_tdx_1m_bars",
    "is_bar_close_time",
    "list_bar_close_times",
    "list_builtin_templates",
    "parse_dsl",
    "parse_timeframe",
    "render_pro_chart_png",
    "resample_daily_bars",
    "resample_intraday_bars",
    "tokenize_dsl",
    "translate_formula_to_dsl",
]
