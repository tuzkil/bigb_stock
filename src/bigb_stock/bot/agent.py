"""微信 / 多端 AI 量化助手主控引擎（WeChatBotAgent）。

架构定位与三大安全红线：
1. **零 LLM 直写 + 短码二次确认快路径（Fast-Path Confirmation State Machine）**：
   - LLM 工具集仅开放只读查询与 `propose_*` 提案工具，没有任何直接修改 PostgreSQL 业务表的能力。
   - 当用户回复 `待确认`、`确认 <2位短码>` 或 `取消 <2位短码>` 时，`try_handle_confirmation` 在进入 LLM 前通过正则直接拦截，
     **0 次 LLM 调用**完成 `pending_confirmations` 状态机校验与业务库提交，并在变更自选股后原子同步导出 `manual_watch.json`。
2. **受控多轮工具调用（硬上限 `MAX_TOOL_ROUNDS = 5`）**：
   - 防止模型陷入死循环消耗额度；达到 5 轮上限后强制将 `tools=None` 进行最后一次纯文本收口汇总。
3. **事实与解读两段式硬隔离（`format_two_section_reply`）**：
   - 第①段完全由 Python 工具返回的客观原值（OHLC、换手率、指标数值、裸 K 特征、待确认提案卡片等）拼装，0% AI 参与。
   - 第②段承载 LLM 的策略/形态解读，从结构上阻断模型编造或篡改关键价位数值。
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.api.bars_service import IntradayBarProvider
from bigb_stock.bot.ilink import ILinkClient, InboundMessage, SendResult
from bigb_stock.bot.tools import BotToolContext, BotToolRegistry
from bigb_stock.cases import CaseService
from bigb_stock.core.config import AppConfig
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.indicators import TdxIntradayProvider, render_pro_chart_png
from bigb_stock.review import DualSlotLLMRouter, SkillRegistry, WindMCPIntelClient
from bigb_stock.storage_pg import (
    BigBRepository,
    PendingAmbiguityError,
    PendingConfirmationError,
    PendingExpiredError,
    export_manual_watch_json,
)

# 单轮用户消息允许的最大 LLM 工具调用轮次硬上限（防止失控循环与 Token 预算爆表）
MAX_TOOL_ROUNDS = 5

# 两段式回复固定分隔标题（测试与移动端展示契约依赖，不可改动）
RAW_SECTION_HEADER = "【① 客观数据原值（0% AI 参与）】"
AI_SECTION_HEADER = "【② AI 综合解读】"

# 零 LLM 快路径指令正则：支持中英文命令与可选 `#`/`＃` 前缀的 2 位确认短码
_CONFIRM_RE = re.compile(r"^(?:确认|confirm)(?:\s*[#＃]?\s*(\d{2}))?$", re.IGNORECASE)
_CANCEL_RE = re.compile(r"^(?:取消|作废|cancel)(?:\s*[#＃]?\s*(\d{2}))?$", re.IGNORECASE)
_LIST_PENDING_RE = re.compile(r"^(?:待确认|pending)$", re.IGNORECASE)


def format_two_section_reply(raw_blocks: list[str], ai_text: str) -> str:
    """硬约束两段式回复格式：先 Python 原值事实，后 AI 综合解读，彻底隔离幻觉。

    参数:
        raw_blocks: 本轮工具执行收集到的纯 Python 客观数据文本块列表。
        ai_text: LLM 生成的综合解读正文。
    """
    raw_body = "\n\n".join(b.strip() for b in raw_blocks if b and b.strip())
    if not raw_body:
        raw_body = "（本次未调用行情/数据库工具，无额外原值事实）"
    ai_body = (ai_text or "").strip() or "（无附加解读）"
    return f"{RAW_SECTION_HEADER}\n{raw_body}\n\n{AI_SECTION_HEADER}\n{ai_body}"


@dataclass(slots=True)
class AgentReply:
    """单轮助手处理结果封装，包含最终回复文本、可选渲染图、调用统计与确认执行回执。

    主要字段:
        text: 最终发送给用户的文本（快路径直接为执行回执；AI 路径为两段式文本）。
        image_bytes: 本轮工具渲染的高清暗色 K 线 PNG 字节流（如有）。
        llm_calls: 本轮实际发起的 LLM 调用次数（快路径恒为 0）。
        tool_rounds: 本轮执行的工具调用轮次（不超过 `MAX_TOOL_ROUNDS`）。
        fast_path: 是否命中零 LLM 二次确认快路径。
        confirmed_action: 快路径确认执行的动作类型（如 `add_watch` / `save_case`）。
        committed_result: 写库提交后的结果对象。
        export_info: 变更自选股后原子导出 `manual_watch.json` 的摘要信息。
        pending_cards: 本轮新生成的待确认提案卡片列表。
        tool_trace: 本轮工具调用链路审计追踪（供调试与单测核查）。
        budget_warning: LLM 路由器返回的 Token 预算预警提示（如有）。
    """

    text: str
    image_bytes: bytes | None = None
    image_label: str = ""
    llm_calls: int = 0
    tool_rounds: int = 0
    fast_path: bool = False
    confirmed_action: str | None = None
    committed_result: dict[str, Any] | None = None
    export_info: dict[str, Any] | None = None
    pending_cards: list[dict[str, Any]] = field(default_factory=list)
    tool_trace: list[dict[str, Any]] = field(default_factory=list)
    budget_warning: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """序列化为适合日志或 JSON 响应的字典（剥离二进制图片体，仅保留 `has_image` 标志）。"""
        d = asdict(self)
        d["has_image"] = self.image_bytes is not None
        d.pop("image_bytes", None)
        return d


class WeChatBotAgent:
    """微信/多端 AI 量化助手主控：零 LLM 直写 + 短码二次确认快路径 + 5 轮工具上限 + 两段式输出。"""

    def __init__(
        self,
        *,
        cfg: AppConfig,
        repo: BigBRepository,
        reader: PointInTimeReader,
        llm_router: DualSlotLLMRouter,
        skill_registry: SkillRegistry | None = None,
        wind_client: WindMCPIntelClient | None = None,
        case_service: CaseService | None = None,
        intraday_provider: IntradayBarProvider | None = None,
        tool_registry: BotToolRegistry | None = None,
        manual_watch_path: str | Path | None = None,
        max_tool_rounds: int = MAX_TOOL_ROUNDS,
    ) -> None:
        """初始化助手主控，支持注入所有核心协作组件以便单测离线替换。"""
        self.cfg = cfg
        self.repo = repo
        self.reader = reader
        self.llm_router = llm_router
        self.skill_registry = skill_registry or SkillRegistry(skills_dir=cfg.skills_dir, home=cfg.bigb_home)
        self.wind_client = wind_client or WindMCPIntelClient.from_app_config(cfg)
        self.case_service = case_service or CaseService(
            repo,
            reader=reader,
            chart_renderer=render_pro_chart_png,
            workspace_dir=cfg.workspace_dir,
        )
        self.intraday_provider: IntradayBarProvider = intraday_provider or TdxIntradayProvider()
        self.tool_registry = tool_registry or BotToolRegistry()
        self.manual_watch_path = (
            Path(manual_watch_path) if manual_watch_path is not None else (cfg.workspace_dir / "manual_watch.json")
        )
        # 工具调用轮次硬上限钳制在 [1, MAX_TOOL_ROUNDS=5]（Spec 7.7）
        self.max_tool_rounds = max(1, min(int(max_tool_rounds), MAX_TOOL_ROUNDS))

    # ------------------------------------------------------------------
    # 二次确认快路径状态机（严格零 LLM 调用，由 Python 确定性提交）
    # ------------------------------------------------------------------

    def _commit_confirmed_action(
        self,
        action_type: str,
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        """按已确认的提案类型将载荷提交至业务库，并在自选股变动后同步导出盘中监控文件。

        说明:
            - `add_watch` / `upsert_watch` / `update_watch` / `remove_watch` 均以 `actor="wechat"` 记入审计日志，
              随后立刻原子导出 `manual_watch.json` 供 `bigb-monitor` 热加载。
            - `save_case` 委托 `CaseService` 完成特征冻结、截图渲染与入库，不涉及自选股导出。
        """
        if action_type in {"add_watch", "upsert_watch"}:
            saved = self.repo.upsert_watch_item(payload, actor="wechat")
            export_info = export_manual_watch_json(self.repo, self.manual_watch_path)
            return saved.to_dict(), export_info
        if action_type == "update_watch":
            saved = self.repo.patch_watch_item(
                str(payload["code"]),
                str(payload["exchange"]),
                dict(payload["patch"]),
                actor="wechat",
            )
            export_info = export_manual_watch_json(self.repo, self.manual_watch_path)
            return saved.to_dict(), export_info
        if action_type == "remove_watch":
            deleted = self.repo.delete_watch_item(
                str(payload["code"]),
                str(payload["exchange"]),
                actor="wechat",
            )
            export_info = export_manual_watch_json(self.repo, self.manual_watch_path)
            return {"deleted": deleted, "code": payload["code"], "exchange": payload["exchange"]}, export_info
        if action_type == "save_case":
            saved_case = self.case_service.save_case(payload)
            return saved_case.to_dict(), None
        raise ValueError(f"Unsupported pending confirmation action_type: {action_type!r}")

    def try_handle_confirmation(
        self,
        text: str,
        *,
        user_id: str,
        now: datetime | None = None,
    ) -> AgentReply | None:
        """零 LLM 调用快速处理「确认 <短码>」「取消 <短码>」「待确认」指令。

        工作流:
            - 若消息不匹配三类确认指令，返回 `None`，交由后续 LLM 对话流程处理。
            - 若匹配 `确认`：先经仓储层校验归属、唯一性（多条待确认时要求附带 2 位短码）与 5 分钟 TTL，
              确认消费成功后才执行 `_commit_confirmed_action` 落库。
            - 若匹配 `取消`：原子作废对应待确认记录，绝不触碰任何业务表。
        """
        stripped = (text or "").strip()
        if not stripped:
            return None

        # 1) 查看当前所有尚未过期的待确认提案列表
        if _LIST_PENDING_RE.match(stripped):
            active = self.repo.list_pending(user_id, now=now)
            if not active:
                return AgentReply(text="当前没有待确认操作。", llm_calls=0, fast_path=True)
            lines = [f"当前待确认操作（共 {len(active)} 条）："]
            for p in active:
                lines.append(f"- [#{p.short_code}] {p.diff_summary} (过期: {p.expires_at})")
            lines.append("请回复「确认 <2位短码>」执行或「取消 <2位短码>」作废。")
            return AgentReply(text="\n".join(lines), llm_calls=0, fast_path=True)

        # 2) 确认执行提案：先原子核销 pending 记录，再提交业务写操作
        m_confirm = _CONFIRM_RE.match(stripped)
        if m_confirm:
            short_code = m_confirm.group(1)
            try:
                rec = self.repo.confirm_pending(user_id, short_code=short_code, now=now)
            except PendingAmbiguityError as exc:
                # 存在多条未过期提案且用户未指定 2 位短码时，列出候选清单防止误执行
                active = self.repo.list_pending(user_id, now=now)
                lines = ["当前有多条待确认操作，请附带 2 位短码（如「确认 " + (exc.short_codes[0] if exc.short_codes else "37") + "」）："]
                for p in active:
                    lines.append(f"- [#{p.short_code}] {p.diff_summary}")
                return AgentReply(text="\n".join(lines), llm_calls=0, fast_path=True)
            except PendingExpiredError:
                return AgentReply(
                    text="该待确认操作已超过 5 分钟有效期自动作废，未做任何修改，请重新发起。",
                    llm_calls=0,
                    fast_path=True,
                )
            except PendingConfirmationError as exc:
                return AgentReply(text=f"无法确认：{exc}", llm_calls=0, fast_path=True)

            try:
                committed, export_info = self._commit_confirmed_action(rec.action_type, rec.payload)
            except Exception as exc:
                return AgentReply(
                    text=f"确认执行失败（#{rec.short_code}）：{exc}",
                    llm_calls=0,
                    fast_path=True,
                    confirmed_action=rec.action_type,
                )

            extra_msg = (
                f"\n已校验并原子同步至 manual_watch.json（当前启用 {export_info['count']} 只）。"
                if export_info is not None
                else ""
            )
            return AgentReply(
                text=f"已确认执行 [#{rec.short_code}]：{rec.diff_summary}{extra_msg}",
                llm_calls=0,
                fast_path=True,
                confirmed_action=rec.action_type,
                committed_result=committed,
                export_info=export_info,
            )

        # 3) 取消并作废指定待确认提案
        m_cancel = _CANCEL_RE.match(stripped)
        if m_cancel:
            short_code = m_cancel.group(1)
            try:
                rec = self.repo.cancel_pending(user_id, short_code=short_code, now=now)
            except PendingAmbiguityError as exc:
                active = self.repo.list_pending(user_id, now=now)
                lines = ["当前有多条待确认操作，请指定短码取消（如「取消 " + (exc.short_codes[0] if exc.short_codes else "37") + "」）："]
                for p in active:
                    lines.append(f"- [#{p.short_code}] {p.diff_summary}")
                return AgentReply(text="\n".join(lines), llm_calls=0, fast_path=True)
            except PendingConfirmationError as exc:
                return AgentReply(text=f"无法取消：{exc}", llm_calls=0, fast_path=True)
            return AgentReply(
                text=f"已取消作废 [#{rec.short_code}]：{rec.diff_summary}",
                llm_calls=0,
                fast_path=True,
            )

        return None

    # ------------------------------------------------------------------
    # LLM 工具调用主循环（最多 5 轮 + 两段式防幻觉格式化器）
    # ------------------------------------------------------------------

    def _build_system_prompt(self, user_text: str) -> str:
        """组装系统提示词：注入核心合规红线、Skill 轻索引（省 Token）及意图命中提示。"""
        # 仅挂载 Skill 轻索引（名称/描述/触发词），正文仅在调用 run_skill_review 时按需加载
        skill_idx = self.skill_registry.list_index(mode="chat")
        idx_lines = [
            f"- {s.name}: {s.description} (triggers={s.triggers})"
            for s in skill_idx
        ]
        matched = self.skill_registry.match_skill(user_text, mode="chat")
        match_hint = (
            f"\n检测到用户点名或触发了分析流派 Skill: {matched.name}，建议调用 run_skill_review(skill_name={matched.name!r}) 加载完整方法论。"
            if matched is not None
            else ""
        )
        return (
            "你是 bigb_stock 个人量化交易助手。遵守以下硬规则：\n"
            "1. 严禁编造或心算任何行情价格、换手率、振幅或指标数值，一切原值均由工具计算并在①段自动展示。\n"
            "2. 你没有任何直接写库工具。涉及增删改自选股或保存案例，必须调用 propose_* 工具生成 2 位短码待确认卡片，绝不可宣称已生效。\n"
            "3. 仅在用户明确提到「用wind」或公告/财报扫雷时才调用 wind_risk_check，并保留 [W1] 溯源编号。\n"
            "4. 回复聚焦②段综合解读：趋势结构、供需位、风险点与下一步操作条件，简洁清晰适配手机阅读。\n"
            f"可用 Skill 轻索引（按需加载正文）:\n{chr(10).join(idx_lines)}{match_hint}"
        )

    def handle_message(
        self,
        user_text: str,
        *,
        user_id: str = "owner",
        channel: str = "wechat",
        now: datetime | None = None,
    ) -> AgentReply:
        """处理单条用户文本：先走零 LLM 确认快路径，未命中则进入受控多轮工具调用并输出两段式文本。"""
        # 1. 快路径处理二次确认/取消（0 LLM 调用，确定性写库）
        fast = self.try_handle_confirmation(user_text, user_id=user_id, now=now)
        if fast is not None:
            return fast

        # 2. 构造本轮独立工具上下文（内含 TurnArtifactCollector，隔离原值与图片）
        ctx = BotToolContext(
            cfg=self.cfg,
            repo=self.repo,
            reader=self.reader,
            skill_registry=self.skill_registry,
            wind_client=self.wind_client,
            intraday_provider=self.intraday_provider,
            case_service=self.case_service,
            user_id=user_id,
            channel=channel,
            user_text=user_text,
            now=now,
        )
        system_prompt = self._build_system_prompt(user_text)
        messages: list[dict[str, Any]] = [{"role": "user", "content": user_text}]
        schemas = self.tool_registry.tool_schemas()

        llm_calls = 0
        tool_rounds = 0
        final_ai_text = ""
        budget_warning: str | None = None

        # 3. 受控多轮工具调用循环（严格 <= self.max_tool_rounds <= 5）
        for _ in range(self.max_tool_rounds):
            try:
                resp = self.llm_router.chat(messages, tools=schemas, system_prompt=system_prompt)
            except Exception as exc:
                if ctx.artifacts.raw_fact_blocks or ctx.artifacts.image_bytes:
                    final_ai_text = f"AI 解读遇到临时网络波动（{exc}），上方已保留 0% AI 客观原值事实与图表，稍后可重试。"
                    break
                raise
            llm_calls += 1
            if resp.budget_warning:
                budget_warning = resp.budget_warning

            if not resp.tool_calls:
                # 模型未请求新工具，直接收敛结束循环
                final_ai_text = resp.text
                break

            tool_rounds += 1
            tool_results_summary: list[dict[str, Any]] = []
            for tc in resp.tool_calls:
                # 每次工具调用都会被 BotToolRegistry 自动记录到 llm_tool_audit_log
                res = self.tool_registry.execute(
                    ctx,
                    tc.name,
                    tc.arguments,
                    provider=resp.provider,
                    model=resp.model,
                    prompt_tokens=resp.usage.prompt_tokens,
                    completion_tokens=resp.usage.completion_tokens,
                    total_tokens=resp.usage.total_tokens,
                )
                tool_results_summary.append({"tool": tc.name, "arguments": tc.arguments, "result": res})

            # 将工具调用回执以结构化 JSON 喂回对话上下文，供下一轮综合分析
            messages.append(
                {
                    "role": "assistant",
                    "content": resp.text or f"Calling tools: {[tc.name for tc in resp.tool_calls]}",
                }
            )
            messages.append(
                {
                    "role": "user",
                    "content": "TOOL_RESULTS:\n" + json.dumps(tool_results_summary, ensure_ascii=False),
                }
            )

            if tool_rounds >= self.max_tool_rounds:
                # 达到最大 5 轮工具上限：传 tools=None 强制禁止再调工具，仅做最终文本收口
                try:
                    final_resp = self.llm_router.chat(messages, tools=None, system_prompt=system_prompt)
                    llm_calls += 1
                    if final_resp.budget_warning:
                        budget_warning = final_resp.budget_warning
                    final_ai_text = final_resp.text or resp.text
                except Exception as exc:
                    final_ai_text = f"AI 收口解读遇到临时网络波动（{exc}），上方已保留全部 0% AI 客观原值事实与图表。"
                break

        # 若模型仅生成了待确认提案卡片而未输出补充解说，自动补上清晰的操作提示
        if not final_ai_text and ctx.artifacts.pending_cards:
            final_ai_text = "提案已生成，请核对上方原值卡片并回复 2 位短码确认生效。"

        # 4. 拼装「① Python 原值事实 + ② AI 综合解读」两段式最终输出
        formatted = format_two_section_reply(ctx.artifacts.raw_fact_blocks, final_ai_text)
        return AgentReply(
            text=formatted,
            image_bytes=ctx.artifacts.image_bytes,
            image_label=ctx.artifacts.image_label,
            llm_calls=llm_calls,
            tool_rounds=tool_rounds,
            fast_path=False,
            pending_cards=ctx.artifacts.pending_cards,
            tool_trace=ctx.artifacts.tool_trace,
            budget_warning=budget_warning,
        )

    def process_inbound(
        self,
        msg: InboundMessage,
        ilink_client: ILinkClient,
        *,
        now: datetime | None = None,
    ) -> tuple[AgentReply, SendResult]:
        """处理单条微信入站消息：发送输入态 → 推理/出图 → 图先文后发送（上传失败自动纯文本降级）。"""
        ilink_client.send_typing(msg.from_user_id, context_token=msg.context_token)
        reply = self.handle_message(
            msg.text,
            user_id=msg.from_user_id or "owner",
            channel="wechat",
            now=now,
        )
        send_res = ilink_client.send_message(
            msg.from_user_id,
            text=reply.text,
            image_bytes=reply.image_bytes,
            context_token=msg.context_token,
        )
        return reply, send_res

    def run_forever(
        self,
        ilink_client: ILinkClient,
        *,
        poll_timeout_sec: float = 35.0,
        error_backoff_sec: float = 3.0,
        max_cycles: int | None = None,
        stop_event: Any | None = None,
    ) -> None:
        """长轮询接收微信 iLink 消息并持续响应。

        说明:
            - 单条消息处理异常时捕获并向用户回发错误提示，不中断整条轮询进程。
            - 网络或网关临时异常时等待 `error_backoff_sec` 后自动退避重连；`max_cycles` 便于测试有限轮退出；
              `stop_event` 支持作为守护线程嵌入 `bigb-api` 生命周期优雅启停。
        """
        cycles = 0
        while (max_cycles is None or cycles < max_cycles) and not (stop_event is not None and stop_event.is_set()):
            cycles += 1
            try:
                upd = ilink_client.get_updates(timeout_sec=poll_timeout_sec)
                if stop_event is not None and stop_event.is_set():
                    break
                for msg in upd.messages:
                    if not msg.text or not msg.from_user_id:
                        continue
                    try:
                        self.process_inbound(msg, ilink_client)
                    except Exception as exc:
                        logger.exception(f"处理微信消息失败 (user={msg.from_user_id}): {exc}")
                        ilink_client.send_message(
                            msg.from_user_id,
                            text=f"处理请求时发生异常：{exc}",
                            context_token=msg.context_token,
                        )
            except KeyboardInterrupt:
                logger.info("收到中断信号，停止微信 Bot 轮询。")
                break
            except Exception as exc:
                logger.warning(f"iLink get_updates 轮询异常: {exc}，{error_backoff_sec:.1f}s 后重试")
                if stop_event is not None:
                    stop_event.wait(error_backoff_sec)
                else:
                    time.sleep(error_backoff_sec)
