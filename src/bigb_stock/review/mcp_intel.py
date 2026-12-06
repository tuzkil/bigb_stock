"""外部只读情报通道（第二层物理数据隔离：Wind AliceMarket MCP）客户端模块。

本模块严格落实 bigb_stock 三层物理数据隔离中的第二层安全边界：
1. **显式意图门控**：通过 `should_trigger_wind` 拦截默认查询，仅在用户显式口令
   （如“用wind查...”）或明确的财报/公告/监管排雷意图时才放行调用；
2. **严格只读、永不污染行情湖**：客户端不提供任何写方法，并对远端 MCP 工具名执行
   只读白名单/禁写前缀守卫，所有拉取结果仅作为瞬时内存结构化证据注入复盘上下文，
   **严禁写入 `data/raw/` 或 `catalog.duckdb`**；
3. **标准 MCP Streamable HTTP / SSE 协议与兼容直连**：
   - 原生支持 Wind AliceMarket（`https://mcp.wind.com.cn/vserver_*/mcp/`）的
     `initialize` 会话握手、`Mcp-Session-Id` 透传、`notifications/initialized`、
     `tools/list` 动态发现与 `text/event-stream` SSE / JSON 双格式解析；
   - 自动根据上游 `inputSchema` 适配 WindCode（如 `000001.SZ`）、日期区间与返回条数，
     同时保留对自定义轻量 JSON-RPC 代理及离线测试桩的 100% 向后兼容；
4. **原始 JSON 直取与 `[W#]` 确定性溯源**：由 Python 直接拉取并解包 `structuredContent`
   / `content[].text` 原始字段，自动分配 `[W1]`、`[W2]` 编号与标准化 `ann_date`，
   所有错误信息经 `redact_secrets` 脱敏，绝不泄露 Token 明文。
"""

from __future__ import annotations

import json
import os
import re
import tomllib
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from loguru import logger

from bigb_stock.core.config import redact_secrets, register_secret
from bigb_stock.core.symbols import SymbolNormalizer

# Wind AliceMarket 官方统一 MCP 入口及高频分域入口参考常量
DEFAULT_WIND_MCP_URL = "https://mcp.wind.com.cn/vserver_wind_tools/mcp/"
MCP_PROTOCOL_VERSION = "2025-03-26"

# 匹配显式点名使用 Wind 工具的用户指令（如“用wind”、“wind排雷”、“wind 公告”）
_WIND_EXPLICIT_RE = re.compile(
    r"(?:用\s*wind|\bwind\b\s*(?:查|看|扫雷|排雷|核查|风险|公告|财报)?|wind扫雷|wind排雷)",
    re.IGNORECASE,
)
# 明确的公告/财报/监管避雷意图白名单关键词，普通 K 线或指标询问不会触发外部请求
_RISK_INTENT_KEYWORDS: tuple[str, ...] = (
    "财报排雷",
    "财务排雷",
    "公告避雷",
    "公告排雷",
    "减持风险",
    "质押风险",
    "问询函",
    "监管函",
    "立案调查",
    "诉讼风险",
    "业绩暴雷",
    "商誉减值风险",
)

# 禁止调用任何疑似写操作/执行类工具名的前缀黑名单，守住第二层严格只读边界
_FORBIDDEN_TOOL_PREFIXES: tuple[str, ...] = (
    "create_",
    "write_",
    "delete_",
    "remove_",
    "update_",
    "put_",
    "post_",
    "insert_",
    "drop_",
    "exec_",
    "execute_",
    "run_sql",
    "set_",
    "modify_",
    "submit_",
)

# Wind AliceMarket 统一网关暴露的二级元工具名（先搜业务工具、再代调业务工具）
_META_GATEWAY_TOOLS: frozenset[str] = frozenset({"market_search_tools", "market_call_tool"})

# 按主题构造发给 market_search_tools 的自然语言检索问句
_ALICE_TOPIC_QUESTIONS: dict[str, str] = {
    "risk_check": "A股上市公司最新公告、减持、立案调查、ST风险警示、业绩预告和近期公司动态",
    "announcements": "A股上市公司官方公告文本、分红、减持、年报季报与重大事项披露",
    "events": "A股公司近期事件、公告、新闻、研究观点与投资者交流最新动态",
    "risk_metrics": "A股上市公司风险事件、监管问询、立案调查、ST警示与近期公告",
    "news": "A股上市公司最新财经新闻与市场舆情动态",
    "financials": "A股上市公司最新业绩预告、财报摘要与关键财务公告",
}

# 按查询主题（topic）对上游 tools/list 发现工具做优先级打分的关键词组
_TOPIC_TOOL_PATTERNS: dict[str, tuple[tuple[int, tuple[str, ...]], ...]] = {
    "risk_check": (
        (100, ("get_company_announcements", "company_announcement", "announcement", "filing", "disclosure", "notice", "公告")),
        (85, ("stock_get_company_updates", "company_updates", "get_stock_events", "stock_event", "risk_metric", "get_risk", "violation", "litigation", "pledge", "风险", "事件", "最新动态")),
        (55, ("get_financial_news", "financial_news", "news", "新闻", "资讯")),
    ),
    "announcements": (
        (100, ("get_company_announcements", "company_announcement", "announcement", "filing", "disclosure", "notice", "公告")),
        (60, ("stock_get_company_updates", "get_stock_events", "event", "事件")),
    ),
    "events": (
        (100, ("stock_get_company_updates", "company_updates", "get_stock_events", "stock_event", "event", "事件", "最新动态")),
        (75, ("get_company_announcements", "announcement", "公告")),
    ),
    "risk_metrics": (
        (100, ("get_risk_metrics", "risk_metric", "risk", "风险")),
        (80, ("stock_get_company_updates", "get_stock_events", "event")),
        (70, ("get_company_announcements", "announcement", "公告")),
    ),
    "news": (
        (100, ("get_financial_news", "financial_news", "news", "新闻", "资讯")),
        (75, ("stock_get_company_updates", "company_updates")),
        (60, ("get_company_announcements", "announcement", "公告")),
    ),
    "financials": (
        (100, ("financial", "income", "balance", "cashflow", "earning", "report", "财报", "业绩")),
        (70, ("get_company_announcements", "announcement", "公告")),
    ),
}

_DATE_FIELD_ALIASES: tuple[str, ...] = (
    "ann_date",
    "date",
    "publish_date",
    "pub_date",
    "notice_date",
    "declare_date",
    "declaredate",
    "event_date",
    "report_date",
    "trade_date",
    "publish_time",
    "time",
    "datetime",
)
_CATEGORY_FIELD_ALIASES: tuple[str, ...] = (
    "category",
    "type",
    "ann_type",
    "notice_type",
    "event_type",
    "sub_type",
    "doc_type",
    "column_name",
)
_TITLE_FIELD_ALIASES: tuple[str, ...] = (
    "title",
    "headline",
    "notice_title",
    "ann_title",
    "abstract",
    "summary",
    "event_desc",
    "name",
    "description",
    "content",
)
_LIST_CONTAINER_KEYS: tuple[str, ...] = (
    "recentEvent",
    "recentAnnouncements",
    "announcements",
    "events",
    "news",
    "researchReports",
    "research",
    "opinions",
    "investorQA",
    "qa",
    "interactions",
    "documents",
    "docs",
    "items",
    "records",
    "data",
    "results",
    "rows",
    "list",
)
_RESPONSE_META_KEYS: frozenset[str] = frozenset(
    {
        "content",
        "isError",
        "meta",
        "_meta",
        "queryDate",
        "matchedCount",
        "total",
        "count",
        "status",
        "code",
        "message",
        "msg",
        "error",
        "requestId",
        "windCode",
        "stockCode",
        "stockName",
        "columnNames",
        "columns",
    }
)
_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)


def should_trigger_wind(text: str) -> bool:
    """判断用户输入是否命中 Wind MCP 显式触发或避雷核查意图。

    安全门控策略：仅当文本显式提及 Wind（如“用wind”）或命中财报/公告/监管排雷
    白名单关键词时返回 `True`，避免日常看盘对话隐式消耗外部额度或混入噪声情报。
    """
    s = (text or "").strip()
    if not s:
        return False
    if _WIND_EXPLICIT_RE.search(s):
        return True
    low = s.lower()
    return any(kw in low for kw in _RISK_INTENT_KEYWORDS)


def _norm_ann_date(raw: Any) -> str:
    """将上游多种公告日期格式（如 `2026-03-15`、`2026/03/15`、`2026-03-15T09:00:00`）规整为 8 位 `YYYYMMDD`。"""
    s = str(raw or "").strip()
    if not s:
        return ""
    m = re.search(r"(\d{4})[-/.]?(\d{2})[-/.]?(\d{2})", s)
    if m:
        return f"{m.group(1)}{m.group(2)}{m.group(3)}"
    digits = "".join(ch for ch in s if ch.isdigit())
    return digits[:8] if len(digits) >= 8 else ""


def _assert_readonly_tool(tool_name: str) -> None:
    """守卫远端 MCP 工具名，拦截任何疑似写操作或执行类工具。"""
    low = tool_name.strip().lower()
    if not low:
        raise ValueError("Wind MCP tool name must not be empty")
    if low.startswith(_FORBIDDEN_TOOL_PREFIXES):
        raise ValueError(f"Refusing non-read-only MCP tool: {tool_name}")


def _is_wind_server_entry(srv: dict[str, Any]) -> bool:
    """判断 `mcp_servers.toml` 中的某条 `[[servers]]` 记录是否属于 Wind MCP 服务。"""
    name = str(srv.get("name", "")).lower()
    url = str(srv.get("url", "")).lower()
    return "wind" in name or "wind.com.cn" in url or "windalice.com" in url


def _is_streamable_url(url: str) -> bool:
    """启发式判断目标 URL 是否为万得官方等标准 MCP Streamable HTTP 端点。"""
    low = url.lower()
    return any(host in low for host in ("mcp.wind.com.cn", "windalice.com", "aifinmarket.wind.com.cn"))


def _looks_like_session_error(exc: Exception) -> bool:
    """判断远端报错是否由缺少 MCP `initialize` 握手、缺少 `Accept` 头或会话过期引起。"""
    msg = str(exc).lower()
    hints = (
        "session",
        "initialize",
        "not initialized",
        "mcp-session-id",
        "406",
        "not acceptable",
        "text/event-stream",
        "method not allowed",
    )
    return any(h in msg for h in hints)


def _format_ymd(ymd: str, *, hyphen: bool) -> str:
    """在 `YYYYMMDD` 与 `YYYY-MM-DD` 日期字符串之间按需转换。"""
    digits = _norm_ann_date(ymd)
    if len(digits) != 8:
        return ymd
    return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}" if hyphen else digits


@dataclass(frozen=True, slots=True)
class WindMCPServerConfig:
    """单条 Wind MCP 远程只读服务端点配置（零密钥，Token 仅通过环境变量名引用）。"""

    name: str
    url: str
    transport: str = "auto"
    token_env: str = "BIGB_WIND_MCP_TOKEN"
    timeout_sec: float = 20.0
    tools: tuple[str, ...] = ()
    headers: dict[str, str] = field(default_factory=dict)
    enabled: bool = True

    def use_streamable_handshake(self) -> bool:
        """确定该端点是否默认采用标准 MCP Streamable HTTP（`initialize` + `tools/list`）协议。"""
        t = (self.transport or "auto").strip().lower()
        if t in {"streamable_http", "streamable-http", "sse", "http", "mcp"}:
            return True
        if t in {"jsonrpc", "legacy", "direct"}:
            return False
        return _is_streamable_url(self.url)


@dataclass(frozen=True, slots=True)
class WindIntelItem:
    """严格只读、带 `[W#]` 确定性溯源编号的结构化 Wind MCP 情报条目。

    Attributes:
        id: 顺序短标识（如 `"W1"`、`"W2"`）。
        citation: 标准引用角标（如 `"[W1]"`），供复盘提示词与报告溯源使用。
        ann_date: 标准化后的公告/发布日期（`YYYYMMDD`，缺失时为空字符串）。
        category: 风险或情报分类标签（如 `announcement`、`risk_check`）。
        title: 情报标题或摘要。
        raw_fields: 原始记录中除核心头字段外保留的附加结构化字段，防转述丢信息。
        source: 固定来源标识 `"wind_mcp"`。
    """

    id: str
    citation: str
    ann_date: str
    category: str
    title: str
    raw_fields: dict[str, Any]
    source: str = "wind_mcp"

    def to_dict(self) -> dict[str, Any]:
        """转换为可 JSON 序列化的普通字典。"""
        return asdict(self)

    def format_line(self) -> str:
        """格式化为带 `[W#]` 编号、公告日与核心摘要的引用行，可直接注入复盘提示词。"""
        date_part = self.ann_date or "未知日期"
        base = f"{self.citation} ({date_part}) [{self.category}] {self.title}"
        rf = self.raw_fields if isinstance(self.raw_fields, dict) else {}
        raw_abs = str(rf.get("abstract") or rf.get("summary") or rf.get("snippet") or "").strip()
        if raw_abs and raw_abs != self.title:
            snippet = raw_abs[:260] + ("..." if len(raw_abs) > 260 else "")
            return f"{base} — {snippet}"
        raw_md = str(rf.get("content") or "").strip()
        if raw_md:
            flat = " ".join(ln.strip("# -*•") for ln in raw_md.splitlines() if ln.strip())
            if flat and flat != self.title:
                snippet = flat[:380] + ("..." if len(flat) > 380 else "")
                return f"{base} — {snippet}"
        return base


class WindMCPIntelClient:
    """严格只读的 Wind AliceMarket MCP 情报客户端（遵循 `IntelPlugin` 插件协议）。

    架构不变量：
    - 由 Python 直接拉取上游原始结构化 JSON/SSE 载荷，不经过外部二次 LLM 改写；
    - 严格只读（Read-Only）：不提供任何落盘或写库方法，**永不写入 `data/raw/`**；
    - 每条情报强制赋予确定性 `[W1]`、`[W2]`... 溯源引用角标与公告日 `ann_date`；
    - 真实 Token 始终留在 `secrets.env` / 进程环境变量中并纳入全局脱敏器。
    """

    plugin_id: str = "wind_mcp"
    version: str = "2.0.0"

    def __init__(
        self,
        *,
        endpoint_url: str = "",
        token: str | None = None,
        timeout_sec: float = 20.0,
        config_path: str | Path | None = None,
        transport: str = "auto",
        preferred_tools: Sequence[str] | None = None,
        transport_fn: Callable[[str, dict[str, Any]], Any] | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        """初始化 Wind MCP 客户端并按需从 `mcp_servers.toml` 与环境变量加载端点和鉴权密钥。

        Args:
            endpoint_url: 显式指定的 MCP 服务端点 URL（优先于 `config_path`）。
            token: 鉴权 Bearer Token；为空或 `None` 时遵循单点密钥规则从 `BIGB_WIND_MCP_TOKEN` 读取。
            timeout_sec: 单次 RPC 请求超时时间（秒），默认 20 秒。
            config_path: 可选 `mcp_servers.toml` 配置文件路径，当未显式传入 `endpoint_url` 时回退读取。
            transport: 传输模式（`"auto"` / `"streamable_http"` / `"sse"` / `"jsonrpc"`）。
            preferred_tools: 可选显式优先调用的只读工具名列表。
            transport_fn: 可选自定义调用钩子 `(tool_name, arguments) -> raw_result`，用于离线测试注入。
            http_client: 可选外部复用的 `httpx.Client` 实例；未传入时单次调用按需创建并释放。
        """
        self.timeout_sec = float(timeout_sec)
        self.transport = (transport or "auto").strip().lower()
        self._transport_fn = transport_fn
        self._http_client = http_client
        self.config_path = Path(config_path) if config_path is not None else None
        self._rpc_seq = 0
        self._sessions: dict[str, dict[str, Any]] = {}
        self._tools_cache: dict[str, list[dict[str, Any]]] = {}
        self._alice_tools_cache: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.servers: list[WindMCPServerConfig] = []

        # 单点密钥约定：优先使用显式非空 token，否则从环境变量读取并注册至全局脱敏器
        raw_tok = (token or "").strip() if token is not None else ""
        if not raw_tok:
            raw_tok = os.getenv("BIGB_WIND_MCP_TOKEN", "").strip()
        self._token = raw_tok
        if self._token:
            register_secret(self._token)

        self.endpoint_url = endpoint_url.strip()
        pinned = tuple(str(t).strip() for t in (preferred_tools or ()) if str(t).strip())
        if self.endpoint_url:
            self.servers = [
                WindMCPServerConfig(
                    name="wind_mcp",
                    url=self.endpoint_url,
                    transport=self.transport,
                    timeout_sec=self.timeout_sec,
                    tools=pinned,
                    enabled=True,
                )
            ]
        elif self.config_path is not None:
            self._load_from_toml(self.config_path)

        self.enabled = bool(self.servers or self.endpoint_url or self._transport_fn is not None)

    @classmethod
    def from_app_config(
        cls,
        cfg: Any,
        *,
        http_client: httpx.Client | None = None,
    ) -> WindMCPIntelClient:
        """从全局 `AppConfig` 统一构造 Wind MCP 客户端，自动绑定 `mcp_servers.toml` 与单点密钥。"""
        mcp_path = getattr(cfg, "mcp_config_path", None)
        if mcp_path is None:
            home = getattr(cfg, "bigb_home", None)
            mcp_path = (Path(home) / "config" / "mcp_servers.toml") if home else Path("config/mcp_servers.toml")
        token = str(getattr(cfg, "wind_mcp_token", "") or "").strip() or None
        return cls(
            token=token,
            config_path=Path(mcp_path),
            http_client=http_client,
        )

    def _load_from_toml(self, path: Path) -> None:
        """从 `mcp_servers.toml` 中加载全部已启用的 Wind MCP 服务条目（支持多域并存）。"""
        if not path.exists():
            return
        try:
            with path.open("rb") as f:
                raw = tomllib.load(f)
            loaded: list[WindMCPServerConfig] = []
            for srv in raw.get("servers", []):
                if not isinstance(srv, dict):
                    continue
                if not _is_wind_server_entry(srv) or not bool(srv.get("enabled", False)):
                    continue
                url = str(srv.get("url", "")).strip()
                if not url:
                    continue
                tok_env = str(srv.get("token_env", "BIGB_WIND_MCP_TOKEN")).strip() or "BIGB_WIND_MCP_TOKEN"
                if not self._token:
                    env_tok = os.getenv(tok_env, "").strip()
                    if env_tok:
                        self._token = env_tok
                        register_secret(env_tok)
                raw_tools = srv.get("tools") or ()
                if isinstance(raw_tools, str):
                    tools_tuple = tuple(t.strip() for t in raw_tools.split(",") if t.strip())
                elif isinstance(raw_tools, list):
                    tools_tuple = tuple(str(t).strip() for t in raw_tools if str(t).strip())
                else:
                    tools_tuple = ()
                static_headers = (
                    {str(k): str(v) for k, v in srv.get("headers", {}).items()}
                    if isinstance(srv.get("headers"), dict)
                    else {}
                )
                loaded.append(
                    WindMCPServerConfig(
                        name=str(srv.get("name", "wind_alice")).strip() or "wind_alice",
                        url=url,
                        transport=str(srv.get("transport", "streamable_http")).strip() or "streamable_http",
                        token_env=tok_env,
                        timeout_sec=float(srv.get("timeout_sec", self.timeout_sec)),
                        tools=tools_tuple,
                        headers=static_headers,
                        enabled=True,
                    )
                )
            if loaded:
                self.servers = loaded
                self.endpoint_url = loaded[0].url
                self.timeout_sec = loaded[0].timeout_sec
                self.transport = loaded[0].transport
                self.enabled = True
        except Exception as exc:
            logger.warning(f"failed to load Wind MCP config from {path}: {redact_secrets(str(exc))}")

    def _next_rpc_id(self, prefix: str = "bigb-wind") -> str:
        """生成递增的 JSON-RPC 请求标识。"""
        self._rpc_seq += 1
        return f"{prefix}-{self._rpc_seq}"

    def _get_client(self, timeout_sec: float) -> tuple[httpx.Client, bool]:
        """复用外部注入的 `httpx.Client`，或按需创建用完即关的临时客户端。"""
        if self._http_client is not None:
            return self._http_client, False
        return httpx.Client(timeout=timeout_sec), True

    def _build_headers(
        self,
        srv: WindMCPServerConfig,
        *,
        session_id: str | None = None,
        streamable: bool = True,
    ) -> dict[str, str]:
        """构造 MCP HTTP 请求头（Bearer Token 仅从内存注入，绝不落盘）。"""
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if streamable:
            headers["Accept"] = "application/json, text/event-stream"
        for k, v in srv.headers.items():
            if k.lower() != "authorization":
                headers[k] = v
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        if session_id:
            headers["Mcp-Session-Id"] = session_id
        return headers

    @staticmethod
    def _parse_rpc_response(resp: httpx.Response, *, expected_id: str | None = None) -> dict[str, Any]:
        """兼容解析普通 `application/json` 响应与 `text/event-stream` SSE 流式响应。"""
        if not resp.content or not resp.content.strip():
            return {}
        content_type = resp.headers.get("content-type", "").lower()
        body_text = resp.text.strip()
        is_sse = "text/event-stream" in content_type or body_text.startswith(("event:", "data:"))
        if not is_sse:
            data = resp.json()
            return data if isinstance(data, dict) else {"result": data}

        # 解析 SSE 帧：每个空行分隔一个事件，合并同事件中的多行 `data:`
        events: list[dict[str, Any]] = []
        data_lines: list[str] = []

        def _flush_event() -> None:
            if not data_lines:
                return
            joined = "\n".join(data_lines).strip()
            data_lines.clear()
            if not joined or joined == "[DONE]":
                return
            try:
                parsed = json.loads(joined)
                if isinstance(parsed, dict):
                    events.append(parsed)
            except json.JSONDecodeError:
                return

        for raw_line in body_text.splitlines():
            line = raw_line.rstrip("\r")
            if not line.strip():
                _flush_event()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
        _flush_event()

        if not events:
            raise RuntimeError(f"Wind MCP SSE response contained no JSON-RPC payload: {body_text[:240]}")
        if expected_id is not None:
            for ev in reversed(events):
                if str(ev.get("id", "")) == str(expected_id):
                    return ev
        for ev in reversed(events):
            if "result" in ev or "error" in ev:
                return ev
        return events[-1]

    def _post_rpc(
        self,
        client: httpx.Client,
        srv: WindMCPServerConfig,
        payload: dict[str, Any],
        *,
        session_id: str | None = None,
        streamable: bool = True,
        allow_empty: bool = False,
    ) -> tuple[dict[str, Any], httpx.Response]:
        """向指定 MCP 服务端点发送一次 JSON-RPC POST 并返回解包后的响应字典。"""
        headers = self._build_headers(srv, session_id=session_id, streamable=streamable)
        resp = client.post(
            srv.url,
            headers=headers,
            json=payload,
            timeout=srv.timeout_sec,
        )
        if allow_empty and resp.status_code in {200, 202, 204}:
            return ({}, resp)
        resp.raise_for_status()
        expected_id = str(payload["id"]) if "id" in payload else None
        data = self._parse_rpc_response(resp, expected_id=expected_id)
        if isinstance(data, dict) and data.get("error"):
            raise RuntimeError(f"Wind MCP RPC error: {data['error']}")
        return data, resp

    def _ensure_mcp_session(
        self,
        client: httpx.Client,
        srv: WindMCPServerConfig,
        *,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        """执行标准 MCP `initialize` + `notifications/initialized` 握手并缓存 `Mcp-Session-Id`。"""
        if not force_refresh and srv.url in self._sessions:
            return self._sessions[srv.url]

        init_payload = {
            "jsonrpc": "2.0",
            "id": self._next_rpc_id("bigb-init"),
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "bigb_stock", "version": self.version},
            },
        }
        data, resp = self._post_rpc(client, srv, init_payload, streamable=True)
        session_id = (resp.headers.get("mcp-session-id") or "").strip() or None
        result = data.get("result") if isinstance(data.get("result"), dict) else {}

        # 发送标准 MCP notifications/initialized；部分无状态网关无需此步，静默忽略非关键错误
        notif_payload = {
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {},
        }
        try:
            self._post_rpc(client, srv, notif_payload, session_id=session_id, streamable=True, allow_empty=True)
        except Exception as exc:
            logger.debug(f"Wind MCP notifications/initialized ignored for {srv.name}: {redact_secrets(str(exc))}")

        sess = {
            "session_id": session_id,
            "protocol_version": str(result.get("protocolVersion") or MCP_PROTOCOL_VERSION),
            "server_info": result.get("serverInfo") if isinstance(result.get("serverInfo"), dict) else {},
        }
        self._sessions[srv.url] = sess
        return sess

    def _list_tools_for_server(
        self,
        client: httpx.Client,
        srv: WindMCPServerConfig,
        *,
        refresh: bool = False,
    ) -> list[dict[str, Any]]:
        """拉取并缓存指定 MCP 服务端点的全部可用工具及 `inputSchema`。"""
        if not refresh and srv.url in self._tools_cache:
            return self._tools_cache[srv.url]

        sess = self._ensure_mcp_session(client, srv, force_refresh=refresh)
        tools: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(5):
            params: dict[str, Any] = {"cursor": cursor} if cursor else {}
            payload = {
                "jsonrpc": "2.0",
                "id": self._next_rpc_id("bigb-list"),
                "method": "tools/list",
                "params": params,
            }
            try:
                data, _ = self._post_rpc(client, srv, payload, session_id=sess.get("session_id"), streamable=True)
            except Exception as exc:
                if _looks_like_session_error(exc) and not refresh:
                    sess = self._ensure_mcp_session(client, srv, force_refresh=True)
                    data, _ = self._post_rpc(client, srv, payload, session_id=sess.get("session_id"), streamable=True)
                else:
                    raise
            res = data.get("result") if isinstance(data.get("result"), dict) else {}
            batch = res.get("tools")
            if isinstance(batch, list):
                tools.extend(t for t in batch if isinstance(t, dict) and t.get("name"))
            next_cursor = res.get("nextCursor")
            if not next_cursor or not isinstance(next_cursor, str):
                break
            cursor = next_cursor

        self._tools_cache[srv.url] = tools
        return tools

    def _call_server_tool(
        self,
        client: httpx.Client,
        srv: WindMCPServerConfig,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        use_streamable: bool | None = None,
    ) -> Any:
        """在指定服务端点上调用单个只读 MCP 工具，支持会话过期自动重连与协议自动升级。"""
        _assert_readonly_tool(tool_name)
        streamable = srv.use_streamable_handshake() if use_streamable is None else use_streamable
        payload = {
            "jsonrpc": "2.0",
            "id": self._next_rpc_id("bigb-call"),
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        }

        if not streamable:
            try:
                data, _ = self._post_rpc(client, srv, payload, streamable=False)
                return data.get("result", data) if isinstance(data, dict) else data
            except Exception as exc:
                # 若未知端点实际要求标准 Streamable HTTP 握手，在 auto 模式下自动无感升级一次
                if srv.transport.lower() == "auto" and _looks_like_session_error(exc):
                    streamable = True
                else:
                    raise

        sess = self._ensure_mcp_session(client, srv)
        try:
            data, _ = self._post_rpc(client, srv, payload, session_id=sess.get("session_id"), streamable=True)
        except Exception as exc:
            if _looks_like_session_error(exc):
                sess = self._ensure_mcp_session(client, srv, force_refresh=True)
                data, _ = self._post_rpc(client, srv, payload, session_id=sess.get("session_id"), streamable=True)
            else:
                raise
        return data.get("result", data) if isinstance(data, dict) else data

    def _invoke_tool(self, tool_name: str, arguments: dict[str, Any]) -> Any:
        """兼容旧调用入口：通过自定义传输钩子或首个已配置 Wind MCP 端点调用只读工具。"""
        _assert_readonly_tool(tool_name)
        if self._transport_fn is not None:
            return self._transport_fn(tool_name, arguments)
        if not self.servers:
            raise RuntimeError("Wind MCP endpoint not configured")
        srv = self.servers[0]
        client, close_after = self._get_client(srv.timeout_sec)
        try:
            return self._call_server_tool(client, srv, tool_name, arguments)
        finally:
            if close_after:
                client.close()

    @staticmethod
    def _is_alice_meta_gateway(discovered_tools: list[dict[str, Any]]) -> bool:
        """判断当前 Wind MCP 端点是否为两步路由元网关（暴露 `market_search_tools` + `market_call_tool`）。"""
        names = {str(t.get("name", "")).strip() for t in discovered_tools}
        return _META_GATEWAY_TOOLS.issubset(names)

    def _discover_alice_market_tools(
        self,
        client: httpx.Client,
        srv: WindMCPServerConfig,
        *,
        topic: str,
        refresh: bool = False,
    ) -> list[dict[str, Any]]:
        """通过 `market_search_tools` 动态发现并缓存当前主题对应的真实 Wind 业务只读工具及参数 Schema。"""
        norm_topic = (topic or "risk_check").strip().lower()
        cache_key = (srv.url, norm_topic)
        if not refresh and cache_key in self._alice_tools_cache:
            return self._alice_tools_cache[cache_key]

        question = _ALICE_TOPIC_QUESTIONS.get(norm_topic, _ALICE_TOPIC_QUESTIONS["risk_check"])
        raw_res = self._call_server_tool(
            client,
            srv,
            "market_search_tools",
            {"question": question, "topK": 8},
            use_streamable=True,
        )
        rows = self._extract_raw_records(raw_res)
        catalog: list[dict[str, Any]] = []
        seen_names: set[str] = set()
        for row in rows:
            tname = str(row.get("toolName") or row.get("name") or "").strip()
            if not tname or tname in seen_names or tname in _META_GATEWAY_TOOLS:
                continue
            if tname.lower().startswith(_FORBIDDEN_TOOL_PREFIXES):
                continue
            seen_names.add(tname)
            params_schema = row.get("params") or row.get("inputSchema") or {}
            if isinstance(params_schema, str):
                parsed = self._unpack_json_text(params_schema)
                params_schema = parsed if isinstance(parsed, dict) else {}
            catalog.append(
                {
                    "name": tname,
                    "description": str(row.get("description") or "").strip(),
                    "inputSchema": params_schema if isinstance(params_schema, dict) else {},
                    "_server_id": str(row.get("serverId") or "").strip(),
                }
            )
        if catalog:
            self._alice_tools_cache[cache_key] = catalog
        return catalog

    def _call_alice_market_tool(
        self,
        client: httpx.Client,
        srv: WindMCPServerConfig,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> Any:
        """通过 `market_call_tool` 代调真实 Wind 只读业务工具（对内层工具名同样执行禁写守卫）。"""
        _assert_readonly_tool(tool_name)
        return self._call_server_tool(
            client,
            srv,
            "market_call_tool",
            {"toolName": tool_name, "arguments": arguments},
            use_streamable=True,
        )

    @staticmethod
    def _select_tools_for_topic(
        discovered_tools: list[dict[str, Any]],
        *,
        topic: str,
        pinned_tools: Sequence[str] = (),
        explicit_tool: str | None = None,
        max_tools: int = 2,
        extra_kwargs: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """按主题或显式配置从 `tools/list` 目录中筛选最合适的只读工具（默认最多 2 个省积分）。"""
        by_name = {str(t.get("name", "")): t for t in discovered_tools if t.get("name")}
        if explicit_tool:
            _assert_readonly_tool(explicit_tool)
            return [by_name.get(explicit_tool, {"name": explicit_tool, "inputSchema": {}})]

        if pinned_tools:
            picked: list[dict[str, Any]] = []
            for tname in pinned_tools:
                _assert_readonly_tool(tname)
                if not by_name or tname in by_name:
                    picked.append(by_name.get(tname, {"name": tname, "inputSchema": {}}))
            if picked:
                return picked[:max_tools]

        provided = extra_kwargs or {}
        patterns = _TOPIC_TOOL_PATTERNS.get(topic.lower(), _TOPIC_TOOL_PATTERNS["risk_check"])
        scored: list[tuple[int, int, dict[str, Any]]] = []
        for idx, tool in enumerate(discovered_tools):
            tname = str(tool.get("name", "")).strip()
            if not tname or tname in _META_GATEWAY_TOOLS or tname.lower().startswith(_FORBIDDEN_TOOL_PREFIXES):
                continue
            # 需要完整企业全称/统一社会信用代码（companyKey）的工商风控工具在仅有股票代码时跳过，避免误调用报错
            schema = tool.get("inputSchema") if isinstance(tool.get("inputSchema"), dict) else {}
            req_fields = {str(r) for r in (schema.get("required") or [])}
            if "companyKey" in req_fields and "companyKey" not in provided:
                continue
            haystack = f"{tname} {tool.get('description', '')}".lower()
            best = 0
            for score, keywords in patterns:
                for kw in keywords:
                    if kw in tname.lower():
                        best = max(best, score + 10)
                    elif kw in haystack:
                        best = max(best, score)
            if best > 0:
                scored.append((best, -idx, tool))

        if not scored:
            return []
        scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
        # 优先取不同分数档的代表工具（如公告 + 公司动态/风险事件各 1 个），避免同类重复扣积分
        selected: list[dict[str, Any]] = []
        seen_tiers: set[int] = set()
        for score, _neg_idx, tool in scored:
            tier = score // 20
            if tier in seen_tiers and len(scored) > len(selected) + 1:
                continue
            selected.append(tool)
            seen_tiers.add(tier)
            if len(selected) >= max_tools:
                break
        return selected

    @staticmethod
    def _build_tool_arguments(
        tool_schema: dict[str, Any],
        *,
        code: str,
        exchange: str,
        full_code: str,
        topic: str,
        start_ymd: str,
        end_ymd: str,
        lookback_days: int,
        extra_kwargs: dict[str, Any],
        stock_name: str = "",
    ) -> dict[str, Any]:
        """根据远端 MCP 工具的 `inputSchema` 动态装配参数名、数组包装与日期格式。"""
        schema = tool_schema.get("inputSchema")
        props = schema.get("properties") if isinstance(schema, dict) else None
        required = set(schema.get("required") or []) if isinstance(schema, dict) else set()

        if not isinstance(props, dict) or not props:
            base: dict[str, Any] = {
                "wind_code": full_code,
                "symbol": full_code,
                "code": code,
                "exchange": exchange,
                "start_date": _format_ymd(start_ymd, hyphen=True),
                "end_date": _format_ymd(end_ymd, hyphen=True),
                "limit": 10,
            }
            base.update(extra_kwargs)
            return base

        has_exchange = any(k.lower() == "exchange" for k in props)
        args: dict[str, Any] = {}

        for pname, pspec_raw in props.items():
            pspec = pspec_raw if isinstance(pspec_raw, dict) else {}
            if pname in extra_kwargs:
                args[pname] = extra_kwargs[pname]
                continue

            low = pname.lower()
            desc = f"{pspec.get('description', '')} {pspec.get('format', '')}".lower()
            ptype = str(pspec.get("type", "")).lower()
            is_array = ptype == "array" or "array" in str(pspec.get("anyOf", "")).lower()
            use_hyphen = "yyyymmdd" not in desc or "yyyy-mm-dd" in desc

            # 1. 证券代码类参数（Wind 原生使用 000001.SZ / 600519.SH）
            if low in {
                "wind_code",
                "windcode",
                "wind_codes",
                "windcodes",
                "ts_code",
                "ts_codes",
                "sec_code",
                "sec_codes",
                "security_code",
                "security_codes",
                "stock_code",
                "stock_codes",
                "symbol",
                "symbols",
                "ticker",
                "tickers",
                "codes",
            }:
                want_bare = "6位" in desc and ".sz" not in desc and ".sh" not in desc and "wind" not in low
                val = code if want_bare else full_code
                args[pname] = [val] if is_array else val
            elif low == "code":
                val = code if has_exchange else full_code
                args[pname] = [val] if is_array else val
            elif low == "exchange":
                args[pname] = exchange
            # 2. 日期与回溯窗口类参数
            elif low in {"start_date", "begin_date", "from_date", "startdate", "begindate", "start_time"}:
                args[pname] = _format_ymd(start_ymd, hyphen=use_hyphen)
            elif low in {"end_date", "to_date", "enddate", "end_time"}:
                args[pname] = _format_ymd(end_ymd, hyphen=use_hyphen)
            elif low in {"trade_date", "date", "as_of_date", "report_date"} and (pname in required or "end_date" not in props):
                args[pname] = _format_ymd(end_ymd, hyphen=use_hyphen)
            elif low in {"lookback_days", "days"}:
                args[pname] = int(lookback_days)
            # 3. 返回条数上限，避免单次拉取过大耗费额度与上下文
            elif low in {"limit", "page_size", "pagesize", "top_k", "max_results", "size", "count"}:
                schema_max = pspec.get("maximum")
                cap = int(schema_max) if isinstance(schema_max, (int, float)) and schema_max >= 1 else 10
                args[pname] = min(10, cap)
            elif low == "topic":
                args[pname] = topic
            # 4. 仅在字段必填时构造贴合 Wind 检索习惯的高召回自然语言问句（避免强叠加 ST/立案 关键词误杀普通股公告）
            elif pname in required and low in {"query", "keyword", "keywords", "q", "search_query", "text"}:
                target_lbl = f"{stock_name} {full_code}".strip() if stock_name else full_code
                start_ym = f"{start_ymd[:4]}年{int(start_ymd[4:6])}月" if len(start_ymd) == 8 else _format_ymd(start_ymd, hyphen=True)
                norm_topic = (topic or "risk_check").strip().lower()
                if norm_topic == "news":
                    args[pname] = f"查询{target_lbl} {start_ym}以来的重要财经新闻与市场舆情"
                elif norm_topic == "financials":
                    args[pname] = f"查询{target_lbl} {start_ym}以来的业绩预告、业绩快报与财报公告"
                elif norm_topic == "events":
                    args[pname] = f"查询{target_lbl} {start_ym}以来的重大事项与最新公告"
                else:
                    args[pname] = f"查询{target_lbl} {start_ym}以来的最新公告"

        # 透传调用方显式指定且存在于 schema 中的附加字段
        for k, v in extra_kwargs.items():
            if k in props and k not in args:
                args[k] = v
        return args

    @classmethod
    def _unpack_json_text(cls, text: str) -> Any:
        """尝试从文本块或 Markdown JSON 代码块中解析结构化对象。"""
        s = text.strip()
        if not s:
            return None
        try:
            return json.loads(s)
        except json.JSONDecodeError:
            pass
        m = _JSON_FENCE_RE.search(s)
        if m:
            try:
                return json.loads(m.group(1).strip())
            except json.JSONDecodeError:
                pass
        return None

    @classmethod
    def _extract_raw_records(cls, raw_result: Any, *, depth: int = 0) -> list[dict[str, Any]]:
        """兼容传统 JSON-RPC 与标准 MCP `content[]`/`structuredContent` 载荷，统一抽取字典记录列表。"""
        if raw_result is None or depth > 5:
            return []
        if isinstance(raw_result, list):
            records: list[dict[str, Any]] = []
            for item in raw_result:
                if isinstance(item, dict):
                    records.append(item)
                elif isinstance(item, str) and item.strip():
                    records.append({"title": item.strip()})
            return records
        if isinstance(raw_result, str):
            parsed = cls._unpack_json_text(raw_result)
            if parsed is not None:
                return cls._extract_raw_records(parsed, depth=depth + 1)
            lines = [ln.strip(" -•*\t") for ln in raw_result.splitlines() if ln.strip()]
            return [{"title": ln} for ln in lines[:20]] if lines else []
        if not isinstance(raw_result, dict):
            return []

        # 标准 MCP tools/call 错误标志必须显式抛出，严禁当正常记录吞掉
        if raw_result.get("isError") is True:
            err_parts: list[str] = []
            for block in raw_result.get("content") or []:
                if isinstance(block, dict) and block.get("text"):
                    err_parts.append(str(block["text"]))
            raise RuntimeError("; ".join(err_parts) or "Wind MCP tool returned isError=true")

        # 1. 优先解包标准 MCP structuredContent
        if "structuredContent" in raw_result and raw_result["structuredContent"] is not None:
            recs = cls._extract_raw_records(raw_result["structuredContent"], depth=depth + 1)
            if recs:
                return recs

        # 2. 解包标准 MCP content=[{"type": "text", "text": "..."}]
        if isinstance(raw_result.get("content"), list):
            extracted: list[dict[str, Any]] = []
            for block in raw_result["content"]:
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "text" and isinstance(block.get("text"), str):
                    extracted.extend(cls._extract_raw_records(block["text"], depth=depth + 1))
                elif "data" in block and isinstance(block["data"], (dict, list)):
                    extracted.extend(cls._extract_raw_records(block["data"], depth=depth + 1))
            if extracted:
                return extracted

        # 3. 兼容列式表格结构 {"columns"|"columnNames": [...], "rows": [[...], ...]}
        cols = raw_result.get("columns") or raw_result.get("columnNames")
        rows = raw_result.get("rows")
        if isinstance(cols, list) and isinstance(rows, list) and cols and all(isinstance(r, list) for r in rows):
            return [dict(zip([str(c) for c in cols], row, strict=False)) for row in rows]

        # 4. 探测常见列表或嵌套容器字段（兼容 recentEvent / announcements / news / research / qa 及动态 camelCase 列表）
        aggregated: list[dict[str, Any]] = []
        matched_container = False
        seen_keys: set[str] = set()
        ordered_keys = [k for k in _LIST_CONTAINER_KEYS if k in raw_result] + [
            k for k in raw_result if k not in _LIST_CONTAINER_KEYS and k not in _RESPONSE_META_KEYS
        ]
        generic_containers = {"items", "records", "data", "results", "rows", "list", "documents", "docs"}
        for key in ordered_keys:
            if key in seen_keys:
                continue
            seen_keys.add(key)
            val = raw_result.get(key)
            if isinstance(val, list):
                is_known = key in _LIST_CONTAINER_KEYS
                if not is_known and not (val and all(isinstance(x, dict) for x in val)):
                    continue
                matched_container = True
                recs = cls._extract_raw_records(val, depth=depth + 1)
                for r in recs:
                    if key not in generic_containers:
                        r.setdefault("category", key)
                aggregated.extend(recs)
            elif isinstance(val, dict) and key in _LIST_CONTAINER_KEYS:
                nested = cls._extract_raw_records(val, depth=depth + 1)
                if nested:
                    matched_container = True
                    aggregated.extend(nested)
        if matched_container:
            return aggregated

        # 5. 兜底将顶层非空字典视为单条记录（仅当包含真实内容字段时保留，彻底过滤空结果/元信息空壳防出现 Wind项#1）
        meaningful_keys = {*_TITLE_FIELD_ALIASES, *_DATE_FIELD_ALIASES, "url", "link", "pdf_url", "toolName"}
        if set(raw_result.keys()) <= _RESPONSE_META_KEYS or not any(
            raw_result.get(k) for k in meaningful_keys
        ):
            return []
        return [raw_result]

    def status_dict(self) -> dict[str, Any]:
        """返回脱敏后的 Wind MCP 运行状态（绝不输出任何 Token 明文或前后缀）。"""
        hint: str | None = None
        if not self.enabled and self._token:
            cfg_hint = str(self.config_path) if self.config_path else "$BIGB_HOME/config/mcp_servers.toml"
            hint = f"已检测到 BIGB_WIND_MCP_TOKEN，但 {cfg_hint} 中尚未启用任何 Wind 服务（enabled = true）。"
        elif self.enabled and not self._token and self._transport_fn is None:
            hint = "已启用 Wind MCP 端点，但未检测到 BIGB_WIND_MCP_TOKEN（请填入 $BIGB_HOME/config/secrets.env）。"
        return {
            "enabled": self.enabled,
            "read_only": True,
            "token_configured": bool(self._token),
            "config_path": str(self.config_path) if self.config_path else None,
            "servers": [
                {
                    "name": s.name,
                    "url": s.url,
                    "transport": s.transport,
                    "token_env": s.token_env,
                    "timeout_sec": s.timeout_sec,
                    "pinned_tools": list(s.tools),
                }
                for s in self.servers
            ],
            "hint": hint,
        }

    def ping(self, *, topic: str = "risk_check") -> dict[str, Any]:
        """探测已配置 Wind MCP 端点的连通性、会话握手与远端工具清单（只读元数据，零行情湖写入）。"""
        status = self.status_dict()
        if not self.servers:
            return {
                "ok": False,
                **status,
                "results": [],
                "error": status["hint"] or "Wind MCP client not configured/enabled",
            }

        results: list[dict[str, Any]] = []
        any_ok = False
        for srv in self.servers:
            client, close_after = self._get_client(srv.timeout_sec)
            try:
                sess = self._ensure_mcp_session(client, srv, force_refresh=True)
                tools = self._list_tools_for_server(client, srv, refresh=True)
                is_meta = self._is_alice_meta_gateway(tools)
                catalog = (
                    self._discover_alice_market_tools(client, srv, topic=topic, refresh=True)
                    if is_meta
                    else tools
                )
                matched = self._select_tools_for_topic(catalog, topic=topic, pinned_tools=srv.tools)
                tool_summaries = [
                    {
                        "name": str(t.get("name", "")),
                        "description": str(t.get("description", ""))[:160],
                        "required": list((t.get("inputSchema") or {}).get("required") or []),
                        "properties": list(((t.get("inputSchema") or {}).get("properties") or {}).keys()),
                    }
                    for t in (catalog if is_meta and catalog else tools)
                ]
                results.append(
                    {
                        "name": srv.name,
                        "url": srv.url,
                        "ok": True,
                        "gateway_mode": "alice_meta" if is_meta else "direct",
                        "protocol_version": sess.get("protocol_version"),
                        "server_info": sess.get("server_info"),
                        "session_established": bool(sess.get("session_id")),
                        "tools_count": len(catalog) if is_meta else len(tools),
                        "matched_risk_tools": [str(t.get("name", "")) for t in matched],
                        "tools": tool_summaries,
                        "error": None,
                    }
                )
                any_ok = True
            except Exception as exc:
                safe_err = redact_secrets(str(exc))
                results.append(
                    {
                        "name": srv.name,
                        "url": srv.url,
                        "ok": False,
                        "protocol_version": None,
                        "server_info": {},
                        "session_established": False,
                        "tools_count": 0,
                        "matched_risk_tools": [],
                        "tools": [],
                        "error": safe_err,
                    }
                )
            finally:
                if close_after:
                    client.close()

        return {
            "ok": any_ok,
            **status,
            "results": results,
            "error": None if any_ok else "; ".join(r["error"] or "ping failed" for r in results),
        }

    def call_tool(
        self,
        tool_name: str,
        arguments: dict[str, Any] | None = None,
        *,
        server_name: str | None = None,
    ) -> dict[str, Any]:
        """以严格只读模式直接调用指定名称的 Wind MCP 工具，返回原始与归一化记录。"""
        _assert_readonly_tool(tool_name)
        args = dict(arguments or {})
        if self._transport_fn is not None:
            raw_res = self._transport_fn(tool_name, args)
            return {
                "ok": True,
                "read_only": True,
                "tool": tool_name,
                "records": self._extract_raw_records(raw_res),
                "raw": raw_res,
                "error": None,
            }
        if not self.servers:
            return {
                "ok": False,
                "read_only": True,
                "tool": tool_name,
                "records": [],
                "raw": None,
                "error": self.status_dict().get("hint") or "Wind MCP client not configured/enabled",
            }
        srv = next((s for s in self.servers if s.name == server_name), self.servers[0])
        client, close_after = self._get_client(srv.timeout_sec)
        try:
            use_alice_proxy = False
            if tool_name not in _META_GATEWAY_TOOLS and srv.use_streamable_handshake():
                discovered = self._list_tools_for_server(client, srv)
                use_alice_proxy = self._is_alice_meta_gateway(discovered)
            raw_res = (
                self._call_alice_market_tool(client, srv, tool_name, args)
                if use_alice_proxy
                else self._call_server_tool(client, srv, tool_name, args)
            )
            records = self._extract_raw_records(raw_res)
            return {
                "ok": True,
                "read_only": True,
                "server": srv.name,
                "tool": tool_name,
                "records": records,
                "raw": raw_res,
                "error": None,
            }
        except Exception as exc:
            safe_err = redact_secrets(str(exc))
            return {
                "ok": False,
                "read_only": True,
                "server": srv.name,
                "tool": tool_name,
                "records": [],
                "raw": None,
                "error": safe_err,
            }
        finally:
            if close_after:
                client.close()

    def query(
        self,
        symbol: str,
        *,
        topic: str = "risk_check",
        trade_date: str | None = None,
        lookback_days: int = 90,
        tool_name: str | None = None,
        stock_name: str = "",
        **kwargs: Any,
    ) -> dict[str, Any]:
        """以严格只读方式查询 Wind MCP，返回带 `[W#]` 溯源编号的结构化情报字典。

        不抛出网络异常到调用方；未配置或远端报错时统一返回 `ok=False, read_only=True`
        及空列表，保证复盘主流程可平滑降级。

        Args:
            symbol: 证券代码（支持裸码 `000001` 或标准码 `000001.SZ`，内部自动归一化）。
            topic: 查询主题，默认 `"risk_check"`（风险/公告排雷）。
            trade_date: 可选参考交易日（`YYYYMMDD` 或 `YYYY-MM-DD`），用于点时回溯。
            lookback_days: 向前检索公告/事件的天数窗口，默认 90 天。
            tool_name: 可选显式指定远端只读工具名（如 `get_company_announcements`）。
            stock_name: 可选证券中文简称（用于增强自然语言公告/新闻检索准确度）。
            **kwargs: 透传给远端工具的额外只读筛选参数。

        Returns:
            包含 `ok`、`source`、`read_only=True`、标准化代码、`items`、`cited_summary_lines`、
            `tools_used` 与 `error` 的统一返回载荷。
        """
        sym = (
            SymbolNormalizer.normalize(symbol, asset_type="stock")
            if "." not in str(symbol)
            else SymbolNormalizer.normalize(symbol)
        )
        end_ymd = _norm_ann_date(trade_date) if trade_date else datetime.now(UTC).strftime("%Y%m%d")
        try:
            end_dt = datetime.strptime(end_ymd, "%Y%m%d")
        except ValueError:
            end_dt = datetime.now(UTC)
            end_ymd = end_dt.strftime("%Y%m%d")
        start_ymd = (end_dt - timedelta(days=max(1, int(lookback_days)))).strftime("%Y%m%d")

        legacy_args: dict[str, Any] = {
            "code": sym.code,
            "exchange": sym.exchange,
            "symbol": sym.full_code,
            "topic": topic,
            "lookback_days": int(lookback_days),
        }
        if trade_date:
            legacy_args["trade_date"] = end_ymd
        legacy_args.update(kwargs)

        # 未配置端点且无测试注入桩时直接返回只读未启用响应，不发起任何网络请求
        if not self.enabled and self._transport_fn is None:
            return {
                "ok": False,
                "source": "wind_mcp",
                "read_only": True,
                "code": sym.code,
                "exchange": sym.exchange,
                "full_code": sym.full_code,
                "topic": topic,
                "items": [],
                "cited_summary_lines": [],
                "tools_used": [],
                "error": self.status_dict().get("hint") or "Wind MCP client not configured/enabled",
            }

        raw_records: list[dict[str, Any]] = []
        tools_used: list[str] = []
        errors: list[str] = []

        if self._transport_fn is not None:
            target_tool = tool_name or "wind_stock_intel"
            try:
                raw_res = self._invoke_tool(target_tool, legacy_args)
                raw_records.extend(self._extract_raw_records(raw_res))
                tools_used.append(target_tool)
            except Exception as exc:
                errors.append(redact_secrets(str(exc)))
        else:
            for srv in self.servers:
                client, close_after = self._get_client(srv.timeout_sec)
                try:
                    if not srv.use_streamable_handshake():
                        target_tool = tool_name or (srv.tools[0] if srv.tools else "wind_stock_intel")
                        raw_res = self._call_server_tool(client, srv, target_tool, legacy_args, use_streamable=False)
                        raw_records.extend(self._extract_raw_records(raw_res))
                        tools_used.append(target_tool)
                    else:
                        discovered = self._list_tools_for_server(client, srv)
                        is_meta = self._is_alice_meta_gateway(discovered)
                        catalog = (
                            self._discover_alice_market_tools(client, srv, topic=topic)
                            if is_meta
                            else discovered
                        )
                        selected = self._select_tools_for_topic(
                            catalog,
                            topic=topic,
                            pinned_tools=srv.tools,
                            explicit_tool=tool_name,
                            max_tools=1 if len(self.servers) > 1 else 2,
                            extra_kwargs=kwargs,
                        )
                        if not selected:
                            errors.append(
                                f"{srv.name}: 未在远端工具目录 ({len(catalog)} 个工具) 中匹配到主题 {topic!r} 的只读工具"
                            )
                            continue
                        for tool_spec in selected:
                            tname = str(tool_spec["name"])
                            built_args = self._build_tool_arguments(
                                tool_spec,
                                code=sym.code,
                                exchange=sym.exchange,
                                full_code=sym.full_code,
                                topic=topic,
                                start_ymd=start_ymd,
                                end_ymd=end_ymd,
                                lookback_days=int(lookback_days),
                                extra_kwargs=kwargs,
                                stock_name=stock_name,
                            )
                            try:
                                raw_res = (
                                    self._call_alice_market_tool(client, srv, tname, built_args)
                                    if is_meta and tname not in _META_GATEWAY_TOOLS
                                    else self._call_server_tool(client, srv, tname, built_args, use_streamable=True)
                                )
                                recs = self._extract_raw_records(raw_res)
                                for r in recs:
                                    r.setdefault("_wind_tool", tname)
                                raw_records.extend(recs)
                                tools_used.append(tname)
                            except Exception as tool_exc:
                                safe_tool_err = redact_secrets(str(tool_exc))
                                logger.warning(
                                    f"Wind MCP tool {tname} failed for {sym.full_code} on {srv.name}: {safe_tool_err}"
                                )
                                errors.append(f"{tname}: {safe_tool_err}")
                except Exception as exc:
                    safe_err = redact_secrets(str(exc))
                    logger.warning(f"Wind MCP query failed for {sym.full_code} on {srv.name}: {safe_err}")
                    errors.append(safe_err)
                finally:
                    if close_after:
                        client.close()

        if errors and not tools_used:
            return {
                "ok": False,
                "source": "wind_mcp",
                "read_only": True,
                "code": sym.code,
                "exchange": sym.exchange,
                "full_code": sym.full_code,
                "topic": topic,
                "items": [],
                "cited_summary_lines": [],
                "tools_used": [],
                "error": "; ".join(errors),
            }

        # 逐条分配确定性 [W1], [W2]... 编号并规整公告日，保留原始数值字段与深度综述 Markdown 正文
        items: list[WindIntelItem] = []
        meta_keys = {
            "id",
            "citation",
            "source",
            *_DATE_FIELD_ALIASES,
            *_CATEGORY_FIELD_ALIASES,
            *(k for k in _TITLE_FIELD_ALIASES if k not in {"abstract", "content"}),
        }
        for idx, rec in enumerate(raw_records, start=1):
            wid = f"W{idx}"
            raw_date = next((rec.get(k) for k in _DATE_FIELD_ALIASES if rec.get(k)), "")
            ann_date = _norm_ann_date(raw_date)
            raw_cat = next((rec.get(k) for k in _CATEGORY_FIELD_ALIASES if rec.get(k)), "")
            category = str(raw_cat or rec.get("_wind_tool") or topic or "intel").strip()
            raw_title = next((rec.get(k) for k in _TITLE_FIELD_ALIASES if rec.get(k)), "")
            title = re.sub(r"^#+\s*", "", str(raw_title or f"Wind项#{idx}").strip())
            if len(title) > 220:
                title = title[:217] + "..."
            if isinstance(rec.get("raw_fields"), dict):
                raw_fields = dict(rec["raw_fields"])
            else:
                raw_fields = {k: v for k, v in rec.items() if k not in meta_keys and not k.startswith("_")}
            # 过滤公告 RAG 检索返回的下划线关键词索引噪声串（保留 recentEvent 等结构化 Markdown 综述全文）
            raw_content = raw_fields.get("content")
            if isinstance(raw_content, str):
                first_ln = raw_content.splitlines()[0] if raw_content else ""
                if first_ln.count("_") >= 8:
                    raw_fields.pop("content", None)
                elif len(raw_content) > 6000:
                    raw_fields["content"] = raw_content[:6000] + "\n..."
            if rec.get("_wind_tool"):
                raw_fields.setdefault("wind_tool", rec["_wind_tool"])
            items.append(
                WindIntelItem(
                    id=wid,
                    citation=f"[{wid}]",
                    ann_date=ann_date,
                    category=category,
                    title=title,
                    raw_fields=raw_fields,
                    source="wind_mcp",
                )
            )

        return {
            "ok": True,
            "source": "wind_mcp",
            "read_only": True,
            "code": sym.code,
            "exchange": sym.exchange,
            "full_code": sym.full_code,
            "topic": topic,
            "items": [it.to_dict() for it in items],
            "cited_summary_lines": [it.format_line() for it in items],
            "tools_used": tools_used,
            "error": "; ".join(errors) if errors else None,
        }


class MCPIntelClient:
    """向后兼容的盘后可选 MCP 避雷情报聚合客户端。

    封装 `WindMCPIntelClient` 与其他配置在 `mcp_servers.toml` 中的只读扩展服务，
    供 `ReviewPipeline` 在盘后复盘流中统一拉取带 `[W#]` 编号的外部避雷摘要。
    """

    def __init__(
        self,
        config_path: str | Path = "config/mcp_servers.toml",
        *,
        token: str | None = None,
        wind_client: WindMCPIntelClient | None = None,
    ) -> None:
        """读取 `mcp_servers.toml` 中已启用的服务清单，并初始化内嵌 Wind 只读客户端。"""
        p = Path(config_path)
        self.servers: list[dict[str, Any]] = []
        if p.exists():
            with p.open("rb") as f:
                raw = tomllib.load(f)
            self.servers = [s for s in raw.get("servers", []) if s.get("enabled", False)]
        self.wind_client = wind_client or WindMCPIntelClient(config_path=p, token=token)

    @property
    def has_active_servers(self) -> bool:
        """是否存在至少一个已启用的外部 MCP 情报源或已就绪的 Wind 客户端。"""
        return bool(self.servers) or self.wind_client.enabled

    def fetch_risk_alerts(self, symbol: str, trade_date: str) -> list[str]:
        """拉取指定标的在信号日前后的外部只读避雷摘要行列表（带 `[W#]` 溯源）。

        未启用任何服务时立即返回空列表，零网络开销；第三方扩展服务异常时仅记告警不阻断主流程。
        """
        if not self.has_active_servers:
            return []
        alerts: list[str] = []
        if self.wind_client.enabled:
            res = self.wind_client.query(symbol, topic="risk_check", trade_date=trade_date)
            if res.get("ok"):
                alerts.extend(res.get("cited_summary_lines", []))
        # 为未来接入的非 Wind 只读 MCP 服务保留扩展钩子，跳过已由 wind_client 处理的条目
        for srv in self.servers:
            if _is_wind_server_entry(srv):
                continue
            try:
                logger.debug(f"MCP intel hook ready for {srv.get('name')} ({symbol} @ {trade_date})")
            except Exception as exc:
                logger.warning(f"MCP 情报拉取跳过 ({srv.get('name')}): {redact_secrets(str(exc))}")
        return alerts
