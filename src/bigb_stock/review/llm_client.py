"""双槽动态大模型路由器、跨厂商客户端适配器与每日 Token 预算审计模块。

本模块是 bigb_stock 对话助手与盘后多模态复盘的核心 AI 基础设施层，提供以下关键能力：
1. **双槽分离与动态热切换（`DualSlotLLMRouter`）**：将纯文本/工具调用槽（`chat_llm`）与
   视觉审图/复盘槽（`vision_llm`）物理分离，支持不同厂商/模型独立配置与通过 `list_models`
   动态发现可用模型；同时实现 `generate_plan_json` 兼容旧版 `LLMClient` 协议；
2. **双厂商兼容适配**：统一 `BaseLLMSlotClient` 契约，分别封装原生 `google-genai`
   （`GeminiSlotClient`）与 OpenAI 兼容协议（`OpenAISlotClient`，支持官方 SDK 或直连
   `httpx` REST JSON，适配 OpenAI / DeepSeek / OneAPI 等端点）；
3. **思考强度跨厂商映射**：通过 `LLMSlotConfig.thinking_level` / `thinking_budget` 统一表达
   推理深度——在 Gemini 侧映射为 `thinking_config`，在 OpenAI 兼容侧映射为 `reasoning_effort`；
4. **客户端级独立可选代理隔离**：通过 `http_options["client_args"]={"proxy": ...}` 或
   `httpx.Client(proxy=...)` 按客户端实例隔离代理，绝不修改进程全局 `os.environ`，
   保证多线程并发下 A 股国内行情源与微信推送通道始终直连且线程安全；
5. **Token 消耗审计与每日预算告警（`DailyTokenBudget`）**：线程安全累计上海时区当日 Token
   用量，可选对齐 PostgreSQL 持久化审计账本，触及预警线或上限时通过 `on_warning` 回调与
   `NotificationRouter` 触发每日去重告警。
"""

from __future__ import annotations

import base64
import json
import ssl
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable

import httpx
from loguru import logger

from bigb_stock.core.config import redact_secrets
from bigb_stock.core.contracts import AlertMessage
from bigb_stock.markets import TZ_SHANGHAI

if TYPE_CHECKING:
    from bigb_stock.core.config import AppConfig
    from bigb_stock.core.notifier import NotificationRouter
    from bigb_stock.storage_pg.repo import BigBRepository

# 默认单次 LLM HTTP/SDK 超时上限（秒）与默认每日 Token 消耗预算阈值
DEFAULT_LLM_TIMEOUT_SEC = 60.0
DEFAULT_DAILY_TOKEN_BUDGET = 500_000
VALID_THINKING_LEVELS: frozenset[str] = frozenset({"minimal", "low", "medium", "high", "xhigh"})


@dataclass(frozen=True, slots=True)
class LLMSlotConfig:
    """单个模型槽位（`chat_llm` 或 `vision_llm`）的不可变运行配置。

    Attributes:
        provider: 上游协议类型，`"gemini"`（原生 google-genai）或 `"openai"`（OpenAI 兼容）。
        model: 目标模型 ID（如 `gemini-2.5-flash`、`gpt-4o`、`deepseek-reasoner`）。
        api_key: 接口密钥，`repr=False` 防止意外通过对象 repr 泄露至日志或异常堆栈。
        base_url: 可选自定义 API 反代/自建网关根地址；留空走官方默认域名。
        proxy_url: 可选独立代理地址；仅在本次 LLM 调用窗口内瞬时注入，NAS 直连时留空。
        timeout_sec: 单次调用超时秒数。
        temperature: 采样温度，默认 `0.2` 以抑制量化复盘与工具调用发散。
        thinking_level: 可选思考强度等级（如 `"low"`/`"medium"`/`"high"`），
            分别映射至 Gemini `thinking_config.thinking_level` 与 OpenAI `reasoning_effort`。
        thinking_budget: 可选 Gemini 思考 Token 预算上限（整数，如 `0` 表示关闭思考）。
        enabled: 槽位启用开关。
    """

    provider: Literal["gemini", "openai"] = "gemini"
    model: str = "gemini-2.5-flash"
    api_key: str = field(default="", repr=False)
    base_url: str = ""
    proxy_url: str = ""
    timeout_sec: float = DEFAULT_LLM_TIMEOUT_SEC
    temperature: float = 0.2
    thinking_level: str | None = None
    thinking_budget: int | None = None
    enabled: bool = True


@dataclass(frozen=True, slots=True)
class LLMToolCall:
    """统一规范化后的大模型工具调用（Function Calling）请求对象。"""

    id: str
    name: str
    arguments: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class LLMUsage:
    """单次 LLM 调用的输入/输出/总计 Token 审计计量。"""

    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典，供持久化审计与响应透传。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class LLMResponse:
    """跨厂商统一封装的大模型响应载体。

    Attributes:
        text: 去除首尾空白后的模型文本回复（结构化 JSON 模式下即 JSON 文本）。
        tool_calls: 模型发起的结构化工具调用列表。
        usage: 本次调用的 Token 消耗统计。
        provider: 实际执行的厂商标识（`"gemini"` / `"openai"`）。
        model: 实际执行的模型 ID。
        budget_warning: 当本次记账触及或超出每日 Token 预算时附加的告警文案，否则为 `None`。
        raw: 上游原始 SDK/JSON 响应对象（`repr=False` 避免污染日志）。
    """

    text: str
    tool_calls: list[LLMToolCall] = field(default_factory=list)
    usage: LLMUsage = field(default_factory=LLMUsage)
    provider: str = ""
    model: str = ""
    budget_warning: str | None = None
    raw: Any = field(default=None, repr=False)

    def to_dict(self) -> dict[str, Any]:
        """序列化为可传输/落盘字典（自动剥离不可序列化的 `raw` 原始句柄）。"""
        return {
            "text": self.text,
            "tool_calls": [tc.to_dict() for tc in self.tool_calls],
            "usage": self.usage.to_dict(),
            "provider": self.provider,
            "model": self.model,
            "budget_warning": self.budget_warning,
        }


@dataclass(frozen=True, slots=True)
class ModelInfo:
    """动态模型发现接口返回的单条可用模型能力描述。"""

    id: str
    provider: str
    display_name: str = ""
    supports_vision: bool = True
    supports_thinking: bool = False

    def to_dict(self) -> dict[str, Any]:
        """序列化为字典，供前端设置面板下拉选型与热切换使用。"""
        return asdict(self)


class DailyTokenBudget:
    """每日 LLM Token 消耗记账器与预算超限告警器（线程安全，按上海时区自然日切分）。

    支持内存计数与 PostgreSQL 持久账本取大合并（跨重启或多进程一致），并在首次达到
    预警比例（默认 80%）或硬上限时触发日志、自定义审计回调 `on_warning` 及消息推送，
    同一自然日仅外发一次通知以防告警风暴。
    """

    def __init__(
        self,
        *,
        daily_limit: int = DEFAULT_DAILY_TOKEN_BUDGET,
        warn_ratio: float = 0.8,
        repo: BigBRepository | None = None,
        notifier: NotificationRouter | None = None,
        on_warning: Callable[[str], None] | None = None,
    ) -> None:
        """初始化每日 Token 预算上限、预警比例与外部审计/通知钩子。"""
        self.daily_limit = max(1, int(daily_limit))
        self.warn_ratio = float(warn_ratio)
        self._repo = repo
        self._notifier = notifier
        self._on_warning = on_warning
        self._lock = threading.Lock()
        self._by_date: dict[str, int] = {}
        self._warned_dates: set[str] = set()

    @staticmethod
    def _today() -> str:
        """返回上海时区（Asia/Shanghai）当前自然日 `YYYYMMDD`，与 A 股交易日历口径对齐。"""
        return datetime.now(TZ_SHANGHAI).strftime("%Y%m%d")

    def current_usage(self, date_ymd: str | None = None) -> int:
        """查询指定日期（默认今日）已累计消耗的 Token 总数。

        若挂载了 PostgreSQL 仓库，则在内存计数与数据库汇总之间取较大值；数据库短暂不可用时
        自动回退至内存计数，不中断主流程。
        """
        td = date_ymd or self._today()
        with self._lock:
            local = self._by_date.get(td, 0)
        if self._repo is not None:
            try:
                repo_tot = int(self._repo.get_daily_token_usage(td).get("total_tokens", 0))
                return max(local, repo_tot)
            except Exception:
                return local
        return local

    def record(self, usage: LLMUsage, *, date_ymd: str | None = None) -> str | None:
        """累加本次调用的 Token 消耗并检查是否触发预警或超限告警。

        Args:
            usage: 单次调用返回的 `LLMUsage` 统计对象。
            date_ymd: 可选指定归属自然日（`YYYYMMDD`），默认为上海时区今日。

        Returns:
            若累计用量达到预警比例或超出预算上限，返回告警文本；否则返回 `None`。
        """
        td = date_ymd or self._today()
        added = max(0, usage.total_tokens or (usage.prompt_tokens + usage.completion_tokens))
        warning_msg: str | None = None
        should_notify = False
        # 锁内仅完成内存计数、仓库高水位对齐与当日去重标记，外部回调和网络推送移出锁外执行
        with self._lock:
            new_total = self._by_date.get(td, 0) + added
            self._by_date[td] = new_total
            if self._repo is not None:
                try:
                    repo_tot = int(self._repo.get_daily_token_usage(td).get("total_tokens", 0))
                    new_total = max(new_total, repo_tot)
                    self._by_date[td] = new_total
                except Exception:
                    pass

            if new_total >= self.daily_limit:
                warning_msg = (
                    f"LLM daily token budget exceeded on {td}: {new_total}/{self.daily_limit}"
                )
            elif new_total >= int(self.daily_limit * self.warn_ratio):
                warning_msg = (
                    f"LLM daily token budget nearing limit on {td}: {new_total}/{self.daily_limit}"
                )

            # 同一自然日仅触发一次外部审计回调与通知推送，避免连续对话刷屏告警
            if warning_msg is not None and td not in self._warned_dates:
                self._warned_dates.add(td)
                should_notify = True

        if warning_msg is not None:
            logger.warning(warning_msg)
            if should_notify:
                if self._on_warning is not None:
                    self._on_warning(warning_msg)
                if self._notifier is not None:
                    self._notifier.dispatch(
                        AlertMessage(
                            level="error",
                            title="bigb_stock LLM 每日 Token 预算告警",
                            body=warning_msg,
                        )
                    )
        return warning_msg


@runtime_checkable
class BaseLLMSlotClient(Protocol):
    """单槽大模型客户端抽象协议，屏蔽 Gemini 与 OpenAI 兼容端点差异。"""

    config: LLMSlotConfig

    def generate(
        self,
        messages: Sequence[dict[str, Any]],
        *,
        tools: Sequence[dict[str, Any]] | None = None,
        image_bytes: bytes | None = None,
        image_mime: str = "image/png",
        response_schema: dict[str, Any] | None = None,
        system_prompt: str | None = None,
    ) -> LLMResponse:
        """执行一次文本、工具调用或多模态图像生成请求。"""
        ...

    def list_models(self) -> list[ModelInfo]:
        """动态拉取当前槽位服务端点可用的模型清单与能力标签。"""
        ...


def _is_usable_key(key: str) -> bool:
    """校验 API 密钥非空且不是配置模板中的占位符（如 `YOUR_*`、`CHANGE_ME`）。"""
    s = (key or "").strip()
    return bool(s) and "YOUR_" not in s.upper() and "CHANGE_ME" not in s.upper()


def _is_transient_tls_or_net_error(exc: BaseException) -> bool:
    """识别代理/网关偶发 TLS 断流（如 OpenSSL 3.x `UNEXPECTED_EOF_WHILE_READING`）以便自动重建连接重试。"""
    if isinstance(
        exc,
        (
            ssl.SSLEOFError,
            ConnectionResetError,
            BrokenPipeError,
            httpx.ConnectError,
            httpx.ReadError,
            httpx.WriteError,
            httpx.RemoteProtocolError,
        ),
    ):
        return True
    msg = str(exc).upper()
    return any(
        tok in msg
        for tok in (
            "UNEXPECTED_EOF_WHILE_READING",
            "EOF OCCURRED IN VIOLATION OF PROTOCOL",
            "REMOTEPROTOCOLERROR",
            "SERVER DISCONNECTED",
            "CONNECTION RESET BY PEER",
        )
    )


def _safe_parse_json_args(raw: Any) -> dict[str, Any]:
    """容错解析大模型工具调用参数，兼容字典、JSON 字符串与畸形 JSON 兜底。"""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return {}
        try:
            loaded = json.loads(s)
            return loaded if isinstance(loaded, dict) else {"value": loaded}
        except json.JSONDecodeError:
            # 畸形 JSON 不抛出异常中断主链，保留原文供上层校验与纠错
            return {"raw": raw}
    return {}


class GeminiSlotClient:
    """原生 `google-genai` 槽位客户端（支持思考强度/预算映射、多模态识图、线程安全客户端级代理与动态模型发现）。"""

    def __init__(
        self,
        config: LLMSlotConfig,
        *,
        sdk_client: Any | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        """初始化 Gemini 槽位客户端，支持注入模拟 `sdk_client` 或 `http_client` 便于单测。"""
        self.config = config
        self._sdk_client = sdk_client
        self._http_client = http_client

    def _build_http_options(self) -> dict[str, Any]:
        """构造 `google-genai` 客户端级 `http_options`（超时、反代地址及线程安全独立代理）。"""
        # google-genai 的 http_options.timeout 单位为毫秒；proxy 直接透传给内部 httpx 客户端，零修改 os.environ
        http_opts: dict[str, Any] = {"timeout": int(self.config.timeout_sec * 1000)}
        if self.config.base_url:
            http_opts["base_url"] = self.config.base_url
        proxy_url = (self.config.proxy_url or "").strip()
        if proxy_url:
            http_opts["client_args"] = {"proxy": proxy_url}
        return http_opts

    def _get_sdk_client(self) -> Any:
        """按需构造原生 `genai.Client`，通过 `http_options.client_args` 注入客户端级代理，零修改 `os.environ`。"""
        if self._sdk_client is not None:
            return self._sdk_client
        if not self.config.enabled or not _is_usable_key(self.config.api_key):
            raise RuntimeError("Gemini slot disabled or API key not configured")
        from google import genai  # type: ignore[import-not-found]

        return genai.Client(api_key=self.config.api_key, http_options=self._build_http_options())

    def _build_thinking_config(self) -> dict[str, Any] | None:
        """将槽位配置中的 `thinking_level` / `thinking_budget` 映射为 Gemini `thinking_config`。"""
        cfg: dict[str, Any] = {}
        if self.config.thinking_level:
            cfg["thinking_level"] = self.config.thinking_level
        if self.config.thinking_budget is not None:
            cfg["thinking_budget"] = int(self.config.thinking_budget)
        return cfg or None

    def generate(
        self,
        messages: Sequence[dict[str, Any]],
        *,
        tools: Sequence[dict[str, Any]] | None = None,
        image_bytes: bytes | None = None,
        image_mime: str = "image/png",
        response_schema: dict[str, Any] | None = None,
        system_prompt: str | None = None,
    ) -> LLMResponse:
        """调用 Gemini `models.generate_content`，统一解析文本、工具调用与 Token 审计计数。

        支持可选 K 线截图二进制内联（优先 `types.Part.from_bytes`，SDK 不可用时自动退化为
        base64 `inline_data` 字典）、`response_schema` 结构化 JSON 与 `thinking_config`。
        """
        client = self._get_sdk_client()
        contents: list[Any] = []
        for msg in messages:
            role = str(msg.get("role", "user"))
            content = msg.get("content", "")
            if isinstance(content, str) and content:
                # 非 user 历史消息保留角色前缀，维持多轮上下文清晰归属
                contents.append(f"[{role}] {content}" if role != "user" else content)
            elif isinstance(content, list):
                contents.extend(content)

        if image_bytes is not None:
            try:
                from google.genai import types  # type: ignore[import-not-found]

                contents.append(types.Part.from_bytes(data=image_bytes, mime_type=image_mime))
            except Exception:
                # 无 google.genai.types 环境（如纯桩测试）时退化为标准 inline_data 结构
                contents.append(
                    {
                        "inline_data": {
                            "mime_type": image_mime,
                            "data": base64.b64encode(image_bytes).decode("ascii"),
                        }
                    }
                )

        # 组装生成配置：按需挂载系统指令、JSON Schema 护栏、思考配置与工具声明
        gen_cfg: dict[str, Any] = {"temperature": self.config.temperature}
        if system_prompt:
            gen_cfg["system_instruction"] = system_prompt
        if response_schema is not None:
            gen_cfg["response_mime_type"] = "application/json"
            gen_cfg["response_schema"] = response_schema
        thinking_cfg = self._build_thinking_config()
        if thinking_cfg is not None:
            gen_cfg["thinking_config"] = thinking_cfg
        if tools:
            gen_cfg["tools"] = [{"function_declarations": list(tools)}]

        resp: Any = None
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                active_client = client if attempt == 0 else self._get_sdk_client()
                resp = active_client.models.generate_content(
                    model=self.config.model,
                    contents=contents,
                    config=gen_cfg,
                )
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                if attempt < 2 and _is_transient_tls_or_net_error(exc):
                    backoff = 0.6 * (attempt + 1)
                    logger.warning(
                        f"Gemini TLS/网络瞬断（第 {attempt + 1}/3 次）: {redact_secrets(str(exc))}，{backoff:.1f}s 后重建连接重试"
                    )
                    time.sleep(backoff)
                    continue
                raise
        if last_exc is not None:
            raise last_exc

        # 统一抽取文本输出、结构化 function_calls 与 usage_metadata Token 审计指标
        text = str(getattr(resp, "text", "") or "").strip()
        parsed_calls: list[LLMToolCall] = []
        raw_calls = getattr(resp, "function_calls", None) or []
        for idx, fc in enumerate(raw_calls):
            name = str(getattr(fc, "name", "") or (fc.get("name", "") if isinstance(fc, dict) else ""))
            args = getattr(fc, "args", None) if not isinstance(fc, dict) else fc.get("args")
            cid = str(getattr(fc, "id", "") or f"gem_call_{idx + 1}")
            if name:
                parsed_calls.append(LLMToolCall(id=cid, name=name, arguments=_safe_parse_json_args(args)))

        um = getattr(resp, "usage_metadata", None)
        p_tok = int(getattr(um, "prompt_token_count", 0) or 0) if um is not None else 0
        c_tok = int(getattr(um, "candidates_token_count", 0) or 0) if um is not None else 0
        t_tok = int(getattr(um, "total_token_count", 0) or (p_tok + c_tok)) if um is not None else (p_tok + c_tok)

        return LLMResponse(
            text=text,
            tool_calls=parsed_calls,
            usage=LLMUsage(prompt_tokens=p_tok, completion_tokens=c_tok, total_tokens=t_tok),
            provider="gemini",
            model=self.config.model,
            raw=resp,
        )

    def list_models(self) -> list[ModelInfo]:
        """动态发现 Gemini 端点可用模型列表（支持直接 REST 查询或 SDK 遍历）。

        自动剥离官方 `models/` 前缀，并根据模型版本号启发式标注是否支持思考模式
        （`supports_thinking`），供控制台或 API 动态热切换选型。
        """
        # 若仅注入了 httpx 客户端而未注入 SDK，则直接请求 v1beta REST /models 端点
        if self._http_client is not None and self._sdk_client is None:
            base = (self.config.base_url or "https://generativelanguage.googleapis.com/v1beta").rstrip("/")
            resp = self._http_client.get(
                f"{base}/models",
                params={"key": self.config.api_key},
                timeout=self.config.timeout_sec,
            )
            resp.raise_for_status()
            items = resp.json().get("models", [])
            return [
                ModelInfo(
                    id=str(m.get("name", "")).removeprefix("models/"),
                    provider="gemini",
                    display_name=str(m.get("displayName") or m.get("name") or ""),
                    supports_vision=True,
                    supports_thinking="2.5" in str(m.get("name", "")) or "thinking" in str(m.get("name", "")).lower(),
                )
                for m in items
                if m.get("name")
            ]

        client = self._get_sdk_client()
        out: list[ModelInfo] = []
        for m in client.models.list():
            name = str(getattr(m, "name", "") or (m.get("name", "") if isinstance(m, dict) else ""))
            mid = name.removeprefix("models/")
            if not mid:
                continue
            disp = str(
                getattr(m, "display_name", "")
                or (m.get("displayName", "") if isinstance(m, dict) else "")
                or mid
            )
            out.append(
                ModelInfo(
                    id=mid,
                    provider="gemini",
                    display_name=disp,
                    supports_vision=True,
                    supports_thinking=("2.5" in mid or "3" in mid or "4" in mid or "thinking" in mid.lower()),
                )
            )
        return out


class OpenAISlotClient:
    """OpenAI 兼容协议槽位客户端（支持 `openai` SDK 或无额外依赖的直连 `httpx` JSON API）。

    兼容 OpenAI 官方接口以及任意 OpenAI 协议兼容反代/推理服务（如 DeepSeek、Qwen、vLLM、
    OneAPI），自动将 `thinking_level` 映射为 `reasoning_effort`。
    """

    def __init__(
        self,
        config: LLMSlotConfig,
        *,
        sdk_client: Any | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        """初始化 OpenAI 兼容槽位客户端，支持外部注入 `sdk_client` 或 `http_client`。"""
        self.config = config
        self._sdk_client = sdk_client
        self._http_client = http_client

    def _base_url(self) -> str:
        """规范化 API 根地址并去除尾斜杠，缺省回退至 OpenAI 官方 `/v1` 端点。"""
        return (self.config.base_url or "https://api.openai.com/v1").rstrip("/")

    def _format_messages(
        self,
        messages: Sequence[dict[str, Any]],
        *,
        image_bytes: bytes | None,
        image_mime: str,
        system_prompt: str | None,
    ) -> list[dict[str, Any]]:
        """组装 OpenAI Chat Completions 消息数组，并按需将图像以 Data URL 附加至末条用户消息。"""
        formatted: list[dict[str, Any]] = []
        if system_prompt:
            formatted.append({"role": "system", "content": system_prompt})
        for msg in messages:
            formatted.append(dict(msg))
        if image_bytes is not None:
            b64 = base64.b64encode(image_bytes).decode("ascii")
            img_part = {"type": "image_url", "image_url": {"url": f"data:{image_mime};base64,{b64}"}}
            # 若末条已是纯文本 user 消息，则原地升级为多模态 content 数组，避免连续两条 user 消息
            if formatted and formatted[-1].get("role") == "user" and isinstance(formatted[-1].get("content"), str):
                formatted[-1]["content"] = [
                    {"type": "text", "text": formatted[-1]["content"]},
                    img_part,
                ]
            else:
                formatted.append({"role": "user", "content": [img_part]})
        return formatted

    @staticmethod
    def _format_tools(tools: Sequence[dict[str, Any]] | None) -> list[dict[str, Any]] | None:
        """将精简函数声明或原生 OpenAI tool 定义统一归一化为 `type="function"` 工具列表。"""
        if not tools:
            return None
        out: list[dict[str, Any]] = []
        for t in tools:
            if t.get("type") == "function" and "function" in t:
                out.append(dict(t))
            else:
                out.append(
                    {
                        "type": "function",
                        "function": {
                            "name": t["name"],
                            "description": t.get("description", ""),
                            "parameters": t.get("parameters", {"type": "object", "properties": {}}),
                        },
                    }
                )
        return out

    def generate(
        self,
        messages: Sequence[dict[str, Any]],
        *,
        tools: Sequence[dict[str, Any]] | None = None,
        image_bytes: bytes | None = None,
        image_mime: str = "image/png",
        response_schema: dict[str, Any] | None = None,
        system_prompt: str | None = None,
    ) -> LLMResponse:
        """调用 OpenAI 兼容 `/chat/completions` 接口，支持工具调用、多模态、思考强度与 JSON Schema。"""
        # 仅在真实发起网络请求（未注入测试客户端）时校验启用标志与密钥有效性
        if self._sdk_client is None and self._http_client is None:
            if not self.config.enabled or not _is_usable_key(self.config.api_key):
                raise RuntimeError("OpenAI slot disabled or API key not configured")

        fmt_msgs = self._format_messages(
            messages, image_bytes=image_bytes, image_mime=image_mime, system_prompt=system_prompt
        )
        fmt_tools = self._format_tools(tools)

        payload: dict[str, Any] = {
            "model": self.config.model,
            "messages": fmt_msgs,
            "temperature": self.config.temperature,
        }
        if fmt_tools:
            payload["tools"] = fmt_tools
        # OpenAI 推理系列模型通过 reasoning_effort 控制思考强度（对应统一的 thinking_level 配置）
        if self.config.thinking_level:
            payload["reasoning_effort"] = self.config.thinking_level
        if response_schema is not None:
            payload["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": "structured_output", "schema": response_schema},
            }

        if self._sdk_client is not None:
            resp = self._sdk_client.chat.completions.create(
                timeout=self.config.timeout_sec,
                **payload,
            )
            return self._parse_sdk_response(resp)

        # 无外部注入连接池时创建带独立 proxy 的短生命周期 httpx.Client（零修改 os.environ），遇代理 TLS EOF 自动重试
        proxy = (self.config.proxy_url or "").strip() or None
        headers = {"Content-Type": "application/json"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        data: Any = None
        for attempt in range(3):
            client = self._http_client or httpx.Client(timeout=self.config.timeout_sec, proxy=proxy)
            close_after = self._http_client is None
            try:
                r = client.post(
                    f"{self._base_url()}/chat/completions",
                    headers=headers,
                    json=payload,
                    timeout=self.config.timeout_sec,
                )
                r.raise_for_status()
                data = r.json()
                break
            except Exception as exc:
                if attempt < 2 and _is_transient_tls_or_net_error(exc):
                    backoff = 0.6 * (attempt + 1)
                    logger.warning(
                        f"OpenAI TLS/网络瞬断（第 {attempt + 1}/3 次）: {redact_secrets(str(exc))}，{backoff:.1f}s 后重试"
                    )
                    time.sleep(backoff)
                    continue
                raise
            finally:
                if close_after:
                    client.close()

        return self._parse_json_response(data)

    def _parse_sdk_response(self, resp: Any) -> LLMResponse:
        """将 `openai` SDK 返回的 ChatCompletion 对象转换为统一的 `LLMResponse`。"""
        choice = resp.choices[0] if getattr(resp, "choices", None) else None
        msg = getattr(choice, "message", None)
        text = str(getattr(msg, "content", "") or "").strip()
        calls: list[LLMToolCall] = []
        for idx, tc in enumerate(getattr(msg, "tool_calls", None) or []):
            fn = getattr(tc, "function", None)
            name = str(getattr(fn, "name", "") or "")
            args = _safe_parse_json_args(getattr(fn, "arguments", "{}"))
            cid = str(getattr(tc, "id", "") or f"oai_call_{idx + 1}")
            if name:
                calls.append(LLMToolCall(id=cid, name=name, arguments=args))
        usage = getattr(resp, "usage", None)
        p_tok = int(getattr(usage, "prompt_tokens", 0) or 0) if usage is not None else 0
        c_tok = int(getattr(usage, "completion_tokens", 0) or 0) if usage is not None else 0
        t_tok = int(getattr(usage, "total_tokens", 0) or (p_tok + c_tok)) if usage is not None else (p_tok + c_tok)
        return LLMResponse(
            text=text,
            tool_calls=calls,
            usage=LLMUsage(prompt_tokens=p_tok, completion_tokens=c_tok, total_tokens=t_tok),
            provider="openai",
            model=self.config.model,
            raw=resp,
        )

    def _parse_json_response(self, data: dict[str, Any]) -> LLMResponse:
        """将直连 REST `/chat/completions` 返回的原始 JSON 字典解析为统一的 `LLMResponse`。"""
        choices = data.get("choices") or []
        msg = choices[0].get("message", {}) if choices else {}
        text = str(msg.get("content") or "").strip()
        calls: list[LLMToolCall] = []
        for idx, tc in enumerate(msg.get("tool_calls") or []):
            fn = tc.get("function") or {}
            name = str(fn.get("name") or "")
            args = _safe_parse_json_args(fn.get("arguments", "{}"))
            cid = str(tc.get("id") or f"oai_call_{idx + 1}")
            if name:
                calls.append(LLMToolCall(id=cid, name=name, arguments=args))
        u = data.get("usage") or {}
        p_tok = int(u.get("prompt_tokens") or 0)
        c_tok = int(u.get("completion_tokens") or 0)
        t_tok = int(u.get("total_tokens") or (p_tok + c_tok))
        return LLMResponse(
            text=text,
            tool_calls=calls,
            usage=LLMUsage(prompt_tokens=p_tok, completion_tokens=c_tok, total_tokens=t_tok),
            provider="openai",
            model=self.config.model,
            raw=data,
        )

    def list_models(self) -> list[ModelInfo]:
        """动态拉取 OpenAI 兼容 `/models` 接口清单，并启发式标注推理模型（o1/o3/o4/r1/reason）。"""
        if self._sdk_client is not None:
            raw_list = self._sdk_client.models.list()
            items = getattr(raw_list, "data", raw_list)
            return [
                ModelInfo(
                    id=str(getattr(m, "id", "") or (m.get("id", "") if isinstance(m, dict) else "")),
                    provider="openai",
                    display_name=str(getattr(m, "id", "") or (m.get("id", "") if isinstance(m, dict) else "")),
                    supports_vision=True,
                    supports_thinking=any(
                        k in str(getattr(m, "id", "") or "").lower() for k in ("o1", "o3", "o4", "r1", "reason")
                    ),
                )
                for m in items
                if getattr(m, "id", None) or (isinstance(m, dict) and m.get("id"))
            ]

        proxy = (self.config.proxy_url or "").strip() or None
        client = self._http_client or httpx.Client(timeout=self.config.timeout_sec, proxy=proxy)
        close_after = self._http_client is None
        try:
            headers: dict[str, str] = {}
            if self.config.api_key:
                headers["Authorization"] = f"Bearer {self.config.api_key}"
            r = client.get(
                f"{self._base_url()}/models",
                headers=headers,
                timeout=self.config.timeout_sec,
            )
            r.raise_for_status()
            data = r.json().get("data", [])
        finally:
            if close_after:
                client.close()

        return [
            ModelInfo(
                id=str(m["id"]),
                provider="openai",
                display_name=str(m["id"]),
                supports_vision=True,
                supports_thinking=any(k in str(m["id"]).lower() for k in ("o1", "o3", "o4", "r1", "reason")),
            )
            for m in data
            if m.get("id")
        ]


def build_slot_client(
    slot_cfg: LLMSlotConfig,
    *,
    sdk_client: Any | None = None,
    http_client: httpx.Client | None = None,
) -> BaseLLMSlotClient:
    """工厂函数：按槽位配置中的 `provider` 分发构造 `OpenAISlotClient` 或 `GeminiSlotClient`。"""
    if slot_cfg.provider == "openai":
        return OpenAISlotClient(slot_cfg, sdk_client=sdk_client, http_client=http_client)
    return GeminiSlotClient(slot_cfg, sdk_client=sdk_client, http_client=http_client)


class DualSlotLLMRouter:
    """双槽大模型路由器：分离 `chat_llm`（对话/工具调用）与 `vision_llm`（盘后多模态审图）。

    所有经由 `chat()` 与 `vision()` 的调用均自动汇入统一的 `DailyTokenBudget` 进行
    Token 审计与预算预警；外部可在运行期替换槽位实例或通过 `from_app_config` 动态重建以实现热切换。
    """

    def __init__(
        self,
        *,
        chat_llm: BaseLLMSlotClient,
        vision_llm: BaseLLMSlotClient | None = None,
        budget: DailyTokenBudget | None = None,
    ) -> None:
        """初始化双槽路由器；若未单独指定 `vision_llm`，则默认复用 `chat_llm` 槽位。"""
        self.chat_llm = chat_llm
        self.vision_llm = vision_llm or chat_llm
        self.budget = budget or DailyTokenBudget()

    @classmethod
    def from_app_config(
        cls,
        cfg: AppConfig,
        *,
        chat_slot: LLMSlotConfig | None = None,
        vision_slot: LLMSlotConfig | None = None,
        daily_token_budget: int = DEFAULT_DAILY_TOKEN_BUDGET,
        repo: BigBRepository | None = None,
        notifier: NotificationRouter | None = None,
    ) -> DualSlotLLMRouter:
        """从全局 `AppConfig` 自动解析双槽路由配置并装配每日 Token 预算审计器。

        默认回退规则：
        - 若仅启用 OpenAI 而未启用 Gemini，则 `chat_llm` 默认选用 OpenAI，否则优先 Gemini；
        - `vision_llm` 在启用 Gemini 时优先使用 Gemini 多模态，否则复用已解析的 `chat_llm`；
        - 允许通过 `chat_slot`/`vision_slot` 显式覆写，支持热切换不同模型与思考强度。
        """
        default_gemini = LLMSlotConfig(
            provider="gemini",
            model=cfg.gemini.model,
            api_key=cfg.gemini.api_key,
            base_url=cfg.gemini.base_url,
            proxy_url=cfg.gemini.proxy_url,
            timeout_sec=min(cfg.gemini.timeout_sec, DEFAULT_LLM_TIMEOUT_SEC),
            thinking_level=cfg.gemini.thinking_level,
            thinking_budget=cfg.gemini.thinking_budget,
            enabled=cfg.gemini.enabled,
        )
        default_openai = LLMSlotConfig(
            provider="openai",
            model=cfg.openai.model,
            api_key=cfg.openai.api_key,
            base_url=cfg.openai.base_url,
            timeout_sec=min(cfg.openai.timeout_sec, DEFAULT_LLM_TIMEOUT_SEC),
            enabled=cfg.openai.enabled,
        )
        resolved_chat = chat_slot or (default_openai if (cfg.openai.enabled and not cfg.gemini.enabled) else default_gemini)
        resolved_vision = vision_slot or (default_gemini if cfg.gemini.enabled else resolved_chat)
        return cls(
            chat_llm=build_slot_client(resolved_chat),
            vision_llm=build_slot_client(resolved_vision),
            budget=DailyTokenBudget(
                daily_limit=daily_token_budget,
                repo=repo,
                notifier=notifier,
            ),
        )

    def _with_budget(self, resp: LLMResponse) -> LLMResponse:
        """将单次调用的 Token 消耗记入每日预算账本，若触发阈值则在不可变响应上附带告警说明。"""
        warn = self.budget.record(resp.usage)
        if warn is None:
            return resp
        return LLMResponse(
            text=resp.text,
            tool_calls=resp.tool_calls,
            usage=resp.usage,
            provider=resp.provider,
            model=resp.model,
            budget_warning=warn,
            raw=resp.raw,
        )

    def chat(
        self,
        messages: Sequence[dict[str, Any]],
        *,
        tools: Sequence[dict[str, Any]] | None = None,
        system_prompt: str | None = None,
        response_schema: dict[str, Any] | None = None,
    ) -> LLMResponse:
        """路由至 `chat_llm` 槽位执行纯文本对话或工具调用，并自动完成每日 Token 审计记账。"""
        resp = self.chat_llm.generate(
            messages,
            tools=tools,
            system_prompt=system_prompt,
            response_schema=response_schema,
        )
        return self._with_budget(resp)

    def update_slot_config(
        self,
        slot: Literal["chat", "vision", "all"] = "all",
        *,
        model: str | None = None,
        thinking_level: str | None = None,
    ) -> dict[str, Any]:
        """运行期热切换指定槽位的默认模型 ID 与思考强度（不修改磁盘密钥，立即生效）。"""
        from dataclasses import replace

        def _patch(client: BaseLLMSlotClient) -> BaseLLMSlotClient:
            cfg = client.config
            new_model = model.strip() if (model is not None and model.strip()) else cfg.model
            new_tl = cfg.thinking_level
            if thinking_level is not None:
                tl_clean = thinking_level.strip().lower()
                if tl_clean and tl_clean not in VALID_THINKING_LEVELS:
                    raise ValueError(f"unsupported thinking_level: {thinking_level!r}")
                new_tl = tl_clean or None
            if new_model == cfg.model and new_tl == cfg.thinking_level:
                return client
            return build_slot_client(replace(cfg, model=new_model, thinking_level=new_tl))

        if slot in {"chat", "all"}:
            self.chat_llm = _patch(self.chat_llm)
        if slot in {"vision", "all"}:
            self.vision_llm = _patch(self.vision_llm)
        return {
            "chat": {
                "provider": self.chat_llm.config.provider,
                "model": self.chat_llm.config.model,
                "thinking_level": self.chat_llm.config.thinking_level,
            },
            "vision": {
                "provider": self.vision_llm.config.provider,
                "model": self.vision_llm.config.model,
                "thinking_level": self.vision_llm.config.thinking_level,
            },
        }

    def vision(
        self,
        messages: Sequence[dict[str, Any]],
        *,
        image_bytes: bytes | None = None,
        image_path: str | Path | None = None,
        image_mime: str = "image/png",
        tools: Sequence[dict[str, Any]] | None = None,
        system_prompt: str | None = None,
        response_schema: dict[str, Any] | None = None,
        model: str | None = None,
        thinking_level: str | None = None,
    ) -> LLMResponse:
        """路由至 `vision_llm` 槽位执行多模态审图/复盘分析，并自动完成每日 Token 审计记账。

        支持直接传入 `image_bytes` 或本地 `image_path`（仅文件存在时读取），以及按单次请求
        临时覆写 `model` / `thinking_level`（零全局状态污染，线程安全）。
        """
        raw_bytes = image_bytes
        if raw_bytes is None and image_path is not None:
            p = Path(image_path)
            if p.exists():
                raw_bytes = p.read_bytes()
        target_client = self.vision_llm
        eff_model = model.strip() if (model is not None and model.strip()) else None
        eff_tl = thinking_level.strip().lower() if thinking_level is not None else None
        if eff_tl and eff_tl not in VALID_THINKING_LEVELS:
            raise ValueError(f"unsupported thinking_level: {thinking_level!r}")
        if eff_model is not None or eff_tl is not None:
            from dataclasses import replace

            base_cfg = self.vision_llm.config
            new_cfg = replace(
                base_cfg,
                model=eff_model or base_cfg.model,
                thinking_level=(eff_tl or None) if thinking_level is not None else base_cfg.thinking_level,
            )
            target_client = build_slot_client(new_cfg)
        resp = target_client.generate(
            messages,
            tools=tools,
            image_bytes=raw_bytes,
            image_mime=image_mime,
            system_prompt=system_prompt,
            response_schema=response_schema,
        )
        return self._with_budget(resp)

    def generate_plan_json(
        self,
        prompt: str,
        image_path: Path | None,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        """向后兼容旧版 `LLMClient` 协议：经 `vision` 槽位生成受 Schema 约束的交易计划 JSON 字典。"""
        resp = self.vision(
            [{"role": "user", "content": prompt}],
            image_path=image_path,
            response_schema=schema,
        )
        return json.loads(resp.text)

    def list_models(self, slot: Literal["chat", "vision", "all"] = "all") -> dict[str, list[dict[str, Any]]]:
        """按槽位动态拉取服务端可用模型清单；双槽复用同一客户端时自动复用结果避免重复网络请求。"""
        result: dict[str, list[dict[str, Any]]] = {}
        if slot in {"chat", "all"}:
            result["chat"] = [m.to_dict() for m in self.chat_llm.list_models()]
        if slot in {"vision", "all"}:
            # 当 vision_llm 与 chat_llm 指向同一客户端实例时直接浅拷贝结果，节省一次上游 API 请求
            if slot == "all" and self.vision_llm is self.chat_llm:
                result["vision"] = list(result["chat"])
            else:
                result["vision"] = [m.to_dict() for m in self.vision_llm.list_models()]
        return result
