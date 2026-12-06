"""bigb_stock 微信 ClawBot 助手与 AI 交互子系统公共导出入口。

架构定位与安全红线：
- 汇总 `agent.py`（主控对话循环 + 零 LLM 短码二次确认快路径 + 两段式输出）、
  `ilink.py`（微信 iLink 扫码登录、Fernet 凭证加密落盘、长轮询与图文降级发送）
  以及 `tools.py`（受控工具注册表：严格隔离只读查询与提案生成，杜绝 LLM 直接写库）。
"""

from __future__ import annotations

from bigb_stock.bot.agent import (
    AI_SECTION_HEADER,
    MAX_TOOL_ROUNDS,
    RAW_SECTION_HEADER,
    AgentReply,
    WeChatBotAgent,
    format_two_section_reply,
)
from bigb_stock.bot.ilink import (
    DEFAULT_CREDENTIALS_FILENAME,
    DEFAULT_ILINK_BASE_URL,
    ILinkClient,
    ILinkCredential,
    ILinkCredentialStore,
    InboundMessage,
    QRCodeSession,
    QRCodeStatus,
    SendResult,
    UpdatesResult,
    UploadTicket,
    WeChatBotChannel,
    resolve_encryption_key,
    run_ilink_poc,
)
from bigb_stock.bot.tools import (
    PROPOSAL_TOOL_NAMES,
    READ_TOOL_NAMES,
    BotToolContext,
    BotToolRegistry,
    TurnArtifactCollector,
)

__all__ = [
    "AI_SECTION_HEADER",
    "AgentReply",
    "BotToolContext",
    "BotToolRegistry",
    "DEFAULT_CREDENTIALS_FILENAME",
    "DEFAULT_ILINK_BASE_URL",
    "ILinkClient",
    "ILinkCredential",
    "ILinkCredentialStore",
    "InboundMessage",
    "MAX_TOOL_ROUNDS",
    "PROPOSAL_TOOL_NAMES",
    "QRCodeSession",
    "QRCodeStatus",
    "RAW_SECTION_HEADER",
    "READ_TOOL_NAMES",
    "SendResult",
    "TurnArtifactCollector",
    "UpdatesResult",
    "UploadTicket",
    "WeChatBotAgent",
    "WeChatBotChannel",
    "format_two_section_reply",
    "resolve_encryption_key",
    "run_ilink_poc",
]
