"""盘后复盘与多模态 AI 研判子包（review）。

本子包位于 bigb_stock 的复盘与策略研判层，核心职责是串联「算 → 评 → 验」
盘后全自动复盘流水线以及多模态大模型基础设施，对外统一导出：

1. **双槽大模型与审计**：`DualSlotLLMRouter`、`GeminiSlotClient`、`OpenAISlotClient`、
   `DailyTokenBudget` 以及兼容旧协议的 `GeminiReviewClient`；
2. **客观裸 K 特征与锚点标尺**：`compute_pa_features`（零未来函数因果特征）、
   `compute_objective_anchors`（结构支撑/阻力与涨跌停标尺）、`render_kline_chart`（无头出图）；
3. **热插拔方法论与只读外部情报**：`SkillRegistry`（两阶段渐进加载 SKILL.md）、
   `WindMCPIntelClient` / `MCPIntelClient`（仅显式触发、带 `[W#]` 溯源、严禁写湖）；
4. **复盘编排与档案联动**：`ReviewPipeline`、`build_review_prompt`、`StockProfileStore`、
   `classify_archetype` 与 TradingView 自选联动工具。
"""

from bigb_stock.review.chart import render_kline_chart
from bigb_stock.review.gemini_client import GeminiReviewClient, LLMClient, plan_from_llm_payload
from bigb_stock.review.levels import compute_objective_anchors
from bigb_stock.review.llm_client import (
    DEFAULT_DAILY_TOKEN_BUDGET,
    DEFAULT_LLM_TIMEOUT_SEC,
    BaseLLMSlotClient,
    DailyTokenBudget,
    DualSlotLLMRouter,
    GeminiSlotClient,
    LLMResponse,
    LLMSlotConfig,
    LLMToolCall,
    LLMUsage,
    ModelInfo,
    OpenAISlotClient,
    build_slot_client,
)
from bigb_stock.review.mcp_intel import (
    MCPIntelClient,
    WindIntelItem,
    WindMCPIntelClient,
    should_trigger_wind,
)
from bigb_stock.review.pa_features import PAFeaturesReport, compute_pa_features
from bigb_stock.review.pipeline import ReviewPipeline
from bigb_stock.review.profiles import StockProfileStore, classify_archetype
from bigb_stock.review.skills import (
    DEFAULT_A_SHARE_PA_SOP_BODY,
    DEFAULT_A_SHARE_PA_SOP_NAME,
    SkillDocument,
    SkillIndexEntry,
    SkillRegistry,
)
from bigb_stock.review.sop import build_review_prompt
from bigb_stock.review.tradingview import build_tradingview_url, export_tv_watchlist

__all__ = [
    "BaseLLMSlotClient",
    "DEFAULT_A_SHARE_PA_SOP_BODY",
    "DEFAULT_A_SHARE_PA_SOP_NAME",
    "DEFAULT_DAILY_TOKEN_BUDGET",
    "DEFAULT_LLM_TIMEOUT_SEC",
    "DailyTokenBudget",
    "DualSlotLLMRouter",
    "GeminiReviewClient",
    "GeminiSlotClient",
    "LLMClient",
    "LLMResponse",
    "LLMSlotConfig",
    "LLMToolCall",
    "LLMUsage",
    "MCPIntelClient",
    "ModelInfo",
    "OpenAISlotClient",
    "PAFeaturesReport",
    "ReviewPipeline",
    "SkillDocument",
    "SkillIndexEntry",
    "SkillRegistry",
    "StockProfileStore",
    "WindIntelItem",
    "WindMCPIntelClient",
    "build_review_prompt",
    "build_slot_client",
    "build_tradingview_url",
    "classify_archetype",
    "compute_objective_anchors",
    "compute_pa_features",
    "export_tv_watchlist",
    "plan_from_llm_payload",
    "render_kline_chart",
    "should_trigger_wind",
]
