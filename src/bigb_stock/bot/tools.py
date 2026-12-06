"""AI 量化助手受控工具注册表与安全执行层（BotToolRegistry）。

架构定位与核心安全红线：
1. **严格只读 / 提案两层分离（严禁 LLM 直接写库）**：
   - `READ_TOOL_NAMES`（10 个）：仅允许只读访问行情湖（`PointInTimeReader`）、业务库只读视图、热插拔 Skill 正文、
     经典案例相似度检索及受门控的外部只读 Wind MCP 情报，绝不修改任何业务表或 `data/raw/`。
   - `PROPOSAL_TOOL_NAMES`（4 个）：涉及自选股增删改与案例入库时，仅在 Python 侧做完整前置价位/格式校验，
     随后写入 `pending_confirmations` 生成 5 分钟有效期的 2 位短码确认卡片并返回 `mutated: False`。
     真正的业务写库由 `WeChatBotAgent.try_handle_confirmation` 在用户回复短码后零 LLM 确定性提交。
2. **客观原值隔离采集（`TurnArtifactCollector`）**：
   - 工具执行产出的行情 OHLC、换手率、指标原值、裸 K 特征、相似案例对比表及待确认卡片直接追加到
     `ctx.artifacts.raw_fact_blocks`，由系统拼入回复的①段（0% AI 参与），避免 LLM 转述时发生数值幻觉。
3. **全量调用审计（`llm_tool_audit_log`）**：
   - 无论工具成功、报错还是命中未注册工具被拒，`execute()` 均记录耗时、入参、结果摘要与 Token 用量到审计表。
4. **Wind MCP 显式门控**：
   - `_tool_wind_risk_check` 仅在 `ctx.force_wind=True` 或用户原话触发 `should_trigger_wind()` 时放行，节省配额且严禁写行情湖。
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from bigb_stock.api.bars_service import IntradayBarProvider, load_resampled_bars, query_dataset_rows
from bigb_stock.cases import (
    DEFAULT_TEMPLATE_VERSION,
    build_case_comparison,
    extract_feature_snapshot,
    validate_date_ymd,
    validate_structured_content,
)
from bigb_stock.core.config import AppConfig
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.indicators import (
    DEFAULT_DUAL_BOLL_INSTANCES,
    IndicatorInstance,
    compute_indicators,
    render_pro_chart_png,
)
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.review import (
    SkillRegistry,
    WindMCPIntelClient,
    compute_pa_features,
    should_trigger_wind,
)
from bigb_stock.storage_pg import (
    BigBRepository,
    WatchItemRecord,
    validate_watch_item_fields,
    validate_watch_item_for_export,
)

# 提案型工具白名单：仅创建 pending_confirmations 待确认记录，严禁直接变更业务主表
PROPOSAL_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "propose_add_watch",
        "propose_update_watch",
        "propose_remove_watch",
        "propose_save_case",
    }
)

# 只读型工具白名单：只允许查询行情湖/业务表/Skill/案例/受控外部只读情报
READ_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "search_stock",
        "get_bars_and_chart",
        "get_market_sentiment",
        "get_daily_picks",
        "list_watchlist",
        "list_alert_history",
        "list_skills",
        "run_skill_review",
        "compare_with_cases",
        "wind_risk_check",
    }
)


@dataclass(slots=True)
class TurnArtifactCollector:
    """收集单轮对话中由 Python 确定的客观事实与渲染图，严禁由 LLM 篡改原值。

    字段说明:
        raw_fact_blocks: 依次追加的客观事实文本块，最终无损渲染至回复第①段。
        image_bytes: 最近一次渲染的高清暗色 K 线 PNG 字节流（微信通道将先图后文发送）。
        image_label: 附图标签（通常为 `{full_code}_{timeframe}`）。
        pending_cards: 本轮生成的待确认提案字典列表，供调用方或测试核对。
        tool_trace: 本轮每次工具调用的名称、参数、状态与耗时（ms）。
        wind_citations: Wind MCP 返回的带 `[W1]` 溯源编号摘要行。
    """

    raw_fact_blocks: list[str] = field(default_factory=list)
    image_bytes: bytes | None = None
    image_label: str = ""
    pending_cards: list[dict[str, Any]] = field(default_factory=list)
    tool_trace: list[dict[str, Any]] = field(default_factory=list)
    wind_citations: list[str] = field(default_factory=list)


@dataclass(slots=True)
class BotToolContext:
    """单轮 AI 工具调用的运行时依赖与请求上下文容器。"""

    cfg: AppConfig
    repo: BigBRepository
    reader: PointInTimeReader
    skill_registry: SkillRegistry
    wind_client: WindMCPIntelClient
    intraday_provider: IntradayBarProvider | None = None
    case_service: Any | None = None
    user_id: str = "owner"
    channel: str = "wechat"
    user_text: str = ""
    force_wind: bool = False
    now: datetime | None = None
    artifacts: TurnArtifactCollector = field(default_factory=TurnArtifactCollector)


def _today_ymd(now: datetime | None = None) -> str:
    """返回上海时区当前日期字符串（YYYYMMDD），供工具审计日志与外部查询使用。"""
    dt = now or datetime.now(TZ_SHANGHAI)
    return dt.strftime("%Y%m%d")


def _resolve_symbol_pair(symbol: str, repo: BigBRepository) -> tuple[str, str, str]:
    """将用户或模型输入的股票代码/中文名解析为标准 `(code, exchange, display_name)` 三元组。

    解析策略:
        1. 优先尝试 `SymbolNormalizer.normalize` 直接解析规范代码并查 `stocks_dim` 补全名称；
        2. 若非规范代码（如中文简称“平安银行”），回退模糊搜索上市股票，仍无命中再放宽至全状态维表。
    """
    raw = str(symbol or "").strip()
    if not raw:
        raise ValueError("symbol must not be empty")
    try:
        sym = SymbolNormalizer.normalize(raw)
        dim = repo.get_stock_dim(sym.code, sym.exchange)
        return sym.code, sym.exchange, (dim.name if dim else sym.full_code)
    except ValueError:
        matches = repo.search_stocks(raw, limit=5, list_status="L")
        if not matches:
            matches = repo.search_stocks(raw, limit=5, list_status=None)
        if not matches:
            raise LookupError(f"未找到匹配的股票标的: {symbol!r}") from None
        top = matches[0]
        return top.code, top.exchange, top.name or top.full_code


def _resolve_preset_instances(
    repo: BigBRepository,
    preset: str | None,
) -> tuple[str, list[IndicatorInstance]]:
    """解析图表多实例指标预设：按名称精确查询 → 回退数据库默认预设 → 回退内置双布林带默认配置。"""
    rec = None
    if preset and preset.strip().lower() not in {"default", "auto"}:
        rec = repo.get_chart_preset(preset.strip())
    if rec is None:
        rec = repo.get_default_chart_preset()
    if rec is not None and rec.instances:
        return rec.name, [IndicatorInstance.from_dict(x) for x in rec.instances]
    return "default_dual_boll", list(DEFAULT_DUAL_BOLL_INSTANCES)


def _format_bar_facts(
    *,
    full_code: str,
    name: str,
    timeframe: str,
    preset_name: str,
    latest_bar: dict[str, Any],
    indicator_res: dict[str, Any],
    pa_latest: dict[str, Any],
    watch_item: WatchItemRecord | None,
) -> str:
    """将最新一根 K 线原值、多实例指标读数、裸 K 价格行为特征与自选价位格式化为可读客观事实块。"""
    dt_label = latest_bar.get("datetime") or latest_bar.get("trade_date") or ""
    tr = latest_bar.get("turnover_rate")
    trf = latest_bar.get("turnover_rate_f")
    amp = latest_bar.get("amplitude_pct")
    tr_str = f"{tr:.4f}%" if tr is not None else "N/A"
    trf_str = f"{trf:.4f}%" if trf is not None else "N/A"
    amp_str = f"{amp:.2f}%" if amp is not None else "N/A"

    lines = [
        f"标的: {full_code} {name} | 周期: {timeframe} | 预设: {preset_name} | 最新时间: {dt_label}",
        (
            f"OHLC: 开={latest_bar.get('open')} 高={latest_bar.get('high')} "
            f"低={latest_bar.get('low')} 收={latest_bar.get('close')} "
            f"涨跌={latest_bar.get('pct_chg')}% | 振幅(AMP)={amp_str} | 名义换手(TR)={tr_str} | 自由换手(TRF)={trf_str}"
        ),
    ]
    ind_parts: list[str] = []
    for entry in [*indicator_res.get("overlays", []), *indicator_res.get("panes", [])]:
        lbl = entry.get("label") or entry.get("instance_id")
        lat = entry.get("latest")
        if isinstance(lat, dict):
            kv = "/".join(f"{k}={v}" for k, v in lat.items() if v is not None)
            if kv:
                ind_parts.append(f"{lbl}({kv})")
        elif lat is not None:
            ind_parts.append(f"{lbl}={lat}")
    if ind_parts:
        lines.append("指标原值: " + " ; ".join(ind_parts[:8]))

    if pa_latest:
        flags: list[str] = []
        if pa_latest.get("is_barbwire"):
            flags.append("铁丝网(Barbwire)")
        if pa_latest.get("is_climax_bar"):
            flags.append("高潮K(Climax)")
        pb = pa_latest.get("pullback_state")
        if pb and pb != "NONE":
            flags.append(f"回调计数={pb}")
        gap_side = pa_latest.get("ema20_gap_side")
        if gap_side:
            streak = abs(int(pa_latest.get("ema20_gap_streak") or 1))
            flags.append(f"EMA20缺口K({gap_side}×{streak})")
        elif pa_latest.get("ema20_gap_bar"):
            flags.append("EMA20缺口K")
        lines.append(
            f"裸K特征: 实体比={pa_latest.get('body_ratio')} 上影比={pa_latest.get('upper_shadow_ratio')} "
            f"下影比={pa_latest.get('lower_shadow_ratio')} | 状态={','.join(flags) if flags else '常规'}"
        )

    if watch_item is not None:
        lines.append(
            f"自选价位({watch_item.group_name}): 买区=[{watch_item.buy_zone_low}, {watch_item.buy_zone_high}] "
            f"突破={watch_item.breakout_price} 止损={watch_item.stop_loss_price} 备注={watch_item.user_note or '无'}"
        )
    return "\n".join(lines)


class BotToolRegistry:
    """统一 AI 工具注册表：严控只读/提案分层（零直写工具），并强制记录 llm_tool_audit_log。"""

    def __init__(self) -> None:
        """注册全部 10 个只读查询工具与 4 个提案型工具（绝不注册任何直接写库处理器）。"""
        self._handlers: dict[str, Any] = {
            "search_stock": self._tool_search_stock,
            "get_bars_and_chart": self._tool_get_bars_and_chart,
            "get_market_sentiment": self._tool_get_market_sentiment,
            "get_daily_picks": self._tool_get_daily_picks,
            "list_watchlist": self._tool_list_watchlist,
            "list_alert_history": self._tool_list_alert_history,
            "list_skills": self._tool_list_skills,
            "run_skill_review": self._tool_run_skill_review,
            "compare_with_cases": self._tool_compare_with_cases,
            "wind_risk_check": self._tool_wind_risk_check,
            "propose_add_watch": self._tool_propose_add_watch,
            "propose_update_watch": self._tool_propose_update_watch,
            "propose_remove_watch": self._tool_propose_remove_watch,
            "propose_save_case": self._tool_propose_save_case,
        }

    def list_tool_names(self) -> list[str]:
        """返回已注册的所有工具名称列表（用于测试校验零直写边界）。"""
        return list(self._handlers.keys())

    @staticmethod
    def tool_schemas() -> list[dict[str, Any]]:
        """返回供 Gemini/OpenAI Function Calling 使用的标准工具声明（绝不包含任何直接写库工具）。"""
        return [
            {
                "name": "search_stock",
                "description": "按代码、中文名、行业或地区搜索 A 股标的（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "搜索关键词，如 000001 / 平安 / 银行 / 深圳"},
                        "limit": {"type": "integer", "description": "返回条数上限（默认 10）"},
                    },
                    "required": ["query"],
                },
            },
            {
                "name": "get_bars_and_chart",
                "description": "查询指定标的任意周期（1D/3D/1W/1M/5m/8m/15m/30m/60m）前复权行情、多实例指标、裸K特征并渲染高清暗色 K 线图（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string", "description": "股票代码或中文名，如 000001.SZ / 000001 / 平安银行"},
                        "tf": {"type": "string", "description": "周期，如 1D, 3D, 1W, 8m, 15m, 60m"},
                        "preset": {"type": "string", "description": "指标预设名，默认 default（双布林带）"},
                        "adj": {"type": "string", "description": "复权口径 qfq/hfq/raw，默认 qfq"},
                        "limit": {"type": "integer", "description": "K 线根数，默认 120"},
                    },
                    "required": ["symbol"],
                },
            },
            {
                "name": "get_market_sentiment",
                "description": "查询市场短线情绪、涨跌停家数、炸板率与题材强度快照（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {"trade_date": {"type": "string", "description": "可选交易日 YYYYMMDD"}},
                },
            },
            {
                "name": "get_daily_picks",
                "description": "查询最近或指定交易日的盘后精选信号与交易计划（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {"trade_date": {"type": "string", "description": "可选交易日 YYYYMMDD"}},
                },
            },
            {
                "name": "list_watchlist",
                "description": "查询当前自选股池及其买区/突破/止损设置（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "group_name": {"type": "string"},
                        "enabled_only": {"type": "boolean"},
                    },
                },
            },
            {
                "name": "list_alert_history",
                "description": "查询盘中历史触发警报记录（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string"},
                        "trade_date": {"type": "string"},
                        "limit": {"type": "integer"},
                    },
                },
            },
            {
                "name": "list_skills",
                "description": "列出所有已启用的热插拔复盘分析流派 Skill 轻索引（只读，不加载正文）。",
                "parameters": {
                    "type": "object",
                    "properties": {"mode": {"type": "string", "description": "chat 或 review"}},
                },
            },
            {
                "name": "run_skill_review",
                "description": "按指定 Skill 方法论（如威科夫/缠论/裸K SOP）拉取个股客观特征与图表并按需加载该 Skill 正文（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string"},
                        "skill_name": {"type": "string", "description": "Skill 名称或触发词"},
                        "tf": {"type": "string"},
                        "preset": {"type": "string"},
                    },
                    "required": ["symbol"],
                },
            },
            {
                "name": "compare_with_cases",
                "description": "按当前标的客观量价特征检索个人经典案例知识库中最相似的历史正反面案例，并输出确定性数值对比表（只读）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string"},
                        "tf": {"type": "string"},
                        "top_k": {"type": "integer"},
                    },
                    "required": ["symbol"],
                },
            },
            {
                "name": "wind_risk_check",
                "description": "通过 Wind MCP 只读外挂查询个股最新公告、财报或风险扫雷事件（仅限用户明确要求用wind或扫雷时调用，严禁写行情湖）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string"},
                        "topic": {"type": "string"},
                        "lookback_days": {"type": "integer"},
                    },
                    "required": ["symbol"],
                },
            },
            {
                "name": "propose_add_watch",
                "description": "提交新增自选股提案（仅生成 2 位短码待确认卡片，绝不直接改库，须用户回复确认短码后生效）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string"},
                        "group_name": {"type": "string"},
                        "buy_zone_low": {"type": "number"},
                        "buy_zone_high": {"type": "number"},
                        "breakout_price": {"type": "number"},
                        "stop_loss_price": {"type": "number"},
                        "user_note": {"type": "string"},
                    },
                    "required": ["symbol"],
                },
            },
            {
                "name": "propose_update_watch",
                "description": "提交修改自选股价位/备注/启停提案（仅生成 2 位短码待确认卡片，绝不直接改库）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string"},
                        "group_name": {"type": "string"},
                        "enabled": {"type": "boolean"},
                        "buy_zone_low": {"type": "number"},
                        "buy_zone_high": {"type": "number"},
                        "breakout_price": {"type": "number"},
                        "stop_loss_price": {"type": "number"},
                        "user_note": {"type": "string"},
                    },
                    "required": ["symbol"],
                },
            },
            {
                "name": "propose_remove_watch",
                "description": "提交移除自选股提案（仅生成 2 位短码待确认卡片，绝不直接改库）。",
                "parameters": {
                    "type": "object",
                    "properties": {"symbol": {"type": "string"}},
                    "required": ["symbol"],
                },
            },
            {
                "name": "propose_save_case",
                "description": "提交保存经典复盘案例到知识库提案（仅生成 2 位短码待确认卡片，绝不直接改库）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "symbol": {"type": "string"},
                        "title": {"type": "string"},
                        "start_date": {"type": "string", "description": "YYYYMMDD"},
                        "end_date": {"type": "string", "description": "YYYYMMDD"},
                        "outcome_tag": {"type": "string"},
                        "timeframe": {"type": "string"},
                        "tags": {"type": "array", "items": {"type": "string"}},
                        "structured_content": {"type": "object"},
                        "template_version": {"type": "string"},
                    },
                    "required": ["symbol", "title", "start_date", "end_date", "structured_content"],
                },
            },
        ]

    def execute(
        self,
        ctx: BotToolContext,
        tool_name: str,
        arguments: dict[str, Any] | None = None,
        *,
        provider: str = "",
        model: str = "",
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        total_tokens: int = 0,
    ) -> dict[str, Any]:
        """执行单个受控工具并强制落盘 llm_tool_audit_log（无论成功或失败）。"""
        args = dict(arguments or {})
        handler = self._handlers.get(tool_name)
        t0 = time.monotonic()
        status_str = "ok"
        err_msg = ""
        result: dict[str, Any]

        if handler is None:
            # 拦截 LLM 幻觉编造的未注册工具名，拒绝执行并记入 rejected 审计
            status_str = "rejected"
            err_msg = f"Tool {tool_name!r} is not registered or not allowed"
            result = {"ok": False, "error": err_msg}
        else:
            try:
                result = handler(ctx, args)
                if not result.get("ok", True):
                    status_str = "error"
                    err_msg = str(result.get("error") or result.get("reason") or "")
            except Exception as exc:
                status_str = "error"
                err_msg = str(exc)
                result = {"ok": False, "error": err_msg}

        latency_ms = int((time.monotonic() - t0) * 1000)
        trade_date = _today_ymd(ctx.now)
        is_ok = status_str == "ok"
        try:
            summary_str = (
                json.dumps(result, ensure_ascii=False, default=str)[:300]
                if is_ok
                else (err_msg[:300] or status_str)
            )
        except Exception:
            summary_str = status_str
        # 强制落盘审计表；审计写失败时吞掉异常防止阻塞主对话流程
        try:
            ctx.repo.record_llm_tool_call(
                {
                    "trade_date": trade_date,
                    "channel": ctx.channel,
                    "user_id": ctx.user_id,
                    "provider": provider,
                    "model": model,
                    "tool_name": tool_name,
                    "args_json": args,
                    "result_summary": summary_str,
                    "ok": is_ok,
                    "error": err_msg,
                    "latency_ms": latency_ms,
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": total_tokens,
                }
            )
        except Exception:
            pass

        ctx.artifacts.tool_trace.append(
            {
                "tool": tool_name,
                "arguments": args,
                "status": status_str,
                "latency_ms": latency_ms,
            }
        )
        return result

    # ------------------------------------------------------------------
    # 只读查询工具集（严禁产生任何数据库/行情湖写副作用）
    # ------------------------------------------------------------------

    def _tool_search_stock(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """按代码、中文简称、行业或地区只读检索上市 A 股标的，并将命中摘要记入①段原值区。"""
        q = str(args.get("query") or "").strip()
        limit = max(1, min(int(args.get("limit") or 10), 50))
        items = ctx.repo.search_stocks(q, limit=limit, list_status="L")
        rows = [x.to_dict() for x in items]
        if rows:
            summary = "、".join(f"{r['full_code']} {r['name']}({r['industry']}/{r['area']})" for r in rows[:5])
            ctx.artifacts.raw_fact_blocks.append(f"搜索「{q}」命中 {len(rows)} 只: {summary}")
        else:
            ctx.artifacts.raw_fact_blocks.append(f"搜索「{q}」无命中标的。")
        return {"ok": True, "query": q, "count": len(rows), "items": rows}

    def _tool_get_bars_and_chart(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """只读拉取目标周期 K 线、计算多实例指标与裸 K 特征、渲染暗色 PNG 图并采集①段客观事实。"""
        code, exch, name = _resolve_symbol_pair(str(args.get("symbol") or ""), ctx.repo)
        tf = str(args.get("tf") or "1D").strip()
        adj = str(args.get("adj") or "qfq").strip()
        limit = max(20, min(int(args.get("limit") or 120), 500))
        preset = args.get("preset")

        bar_payload = load_resampled_bars(
            ctx.reader,
            code=code,
            exchange=exch,
            tf=tf,
            adj=adj,
            limit=limit,
            intraday_provider=ctx.intraday_provider,
        )
        bars = bar_payload["bars"]
        if not bars:
            return {"ok": False, "error": f"{code}.{exch} 在周期 {tf} 无可用 K 线数据"}

        preset_name, instances = _resolve_preset_instances(ctx.repo, str(preset) if preset else None)
        ind_res = compute_indicators(bars, instances=instances)
        pa_report = compute_pa_features(bars)
        pa_dict = pa_report.to_dict()
        watch = ctx.repo.get_watch_item(code, exch)

        png_bytes = render_pro_chart_png(
            bars,
            code=code,
            exchange=exch,
            name=name,
            timeframe=bar_payload["timeframe"],
            indicator_result=ind_res,
            watch_item=watch.to_dict() if watch is not None else None,
            pa_features=pa_dict,
        )
        ctx.artifacts.image_bytes = png_bytes
        ctx.artifacts.image_label = f"{code}.{exch}_{bar_payload['timeframe']}"

        latest_bar = bars[-1]
        fact_txt = _format_bar_facts(
            full_code=f"{code}.{exch}",
            name=name,
            timeframe=bar_payload["timeframe"],
            preset_name=preset_name,
            latest_bar=latest_bar,
            indicator_res=ind_res,
            pa_latest=pa_dict.get("latest") or {},
            watch_item=watch,
        )
        ctx.artifacts.raw_fact_blocks.append(fact_txt)

        ind_latest = {
            e["instance_id"]: {"label": e.get("label"), "latest": e.get("latest")}
            for e in [*ind_res.get("overlays", []), *ind_res.get("panes", [])]
        }
        return {
            "ok": True,
            "code": code,
            "exchange": exch,
            "full_code": f"{code}.{exch}",
            "name": name,
            "timeframe": bar_payload["timeframe"],
            "preset": preset_name,
            "bar_count": len(bars),
            "latest_bar": latest_bar,
            "indicators_latest": ind_latest,
            "pa_latest": pa_dict.get("latest") or {},
            "measured_move_magnets": pa_dict.get("measured_move_magnets") or [],
            "watch_item": watch.to_dict() if watch is not None else None,
            "chart_rendered": True,
            "chart_bytes_len": len(png_bytes),
        }

    def _tool_get_market_sentiment(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """只读汇总行情湖中的短线情绪、涨跌停天梯、炸板及题材强度数据集快照。"""
        td = str(args.get("trade_date") or "").strip() or None
        raw_dir = ctx.reader.raw_dir
        out: dict[str, Any] = {"ok": True, "trade_date": td}
        for ds_name in ("market_sentiment", "shortline_daily_market", "limit_ladder", "limit_broken", "theme_sector"):
            try:
                q = query_dataset_rows(raw_dir, ds_name, trade_date=td, limit=20)
                if q["count"] > 0:
                    out[ds_name] = {"trade_date": q["trade_date"], "count": q["count"], "rows": q["rows"][:10]}
                    if out["trade_date"] is None:
                        out["trade_date"] = q["trade_date"]
            except FileNotFoundError:
                continue

        sent = (out.get("market_sentiment") or out.get("shortline_daily_market") or {}).get("rows") or []
        if sent:
            r0 = sent[0]
            ctx.artifacts.raw_fact_blocks.append(
                f"市场情绪({out.get('trade_date')}): 涨停={r0.get('limit_up_count')} 跌停={r0.get('limit_down_count')} "
                f"炸板={r0.get('broken_count')} 炸板率={r0.get('broken_rate_pct')}% 最高连板={r0.get('max_streak')}"
            )
        else:
            ctx.artifacts.raw_fact_blocks.append("市场情绪快照暂未落盘。")
        return out

    def _tool_get_daily_picks(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """只读加载 `$BIGB_HOME/workspace/daily_picks/` 中指定日或最新交易日的盘后精选计划 JSON。"""
        td = str(args.get("trade_date") or "").replace("-", "")[:8]
        picks_dir = ctx.cfg.workspace_dir / "daily_picks"
        target_file: Path | None = None
        if td and (picks_dir / f"{td}.json").exists():
            target_file = picks_dir / f"{td}.json"
        elif picks_dir.exists():
            files = sorted(picks_dir.glob("*.json"))
            if files:
                target_file = files[-1]
        if target_file is None:
            ctx.artifacts.raw_fact_blocks.append("暂无盘后精选文件。")
            return {"ok": True, "trade_date": td or None, "picks": []}
        data = json.loads(target_file.read_text(encoding="utf-8"))
        picks = data.get("picks") or []
        ctx.artifacts.raw_fact_blocks.append(
            f"盘后精选({target_file.stem}): 共 {len(picks)} 只"
            + (
                " — " + ", ".join(str(p.get("full_code") or p.get("symbol") or "") for p in picks[:5])
                if picks
                else ""
            )
        )
        return {"ok": True, "trade_date": target_file.stem, "count": len(picks), "picks": picks}

    def _tool_list_watchlist(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """只读查询 PostgreSQL 业务库自选股池及其买区/突破/止损价位设置。"""
        group_name = args.get("group_name")
        enabled_only = bool(args.get("enabled_only", False))
        items = ctx.repo.list_watch_items(
            group_name=str(group_name) if group_name else None,
            enabled_only=enabled_only,
        )
        rows = [x.to_dict() for x in items]
        if rows:
            lines = [
                f"- {r['full_code']} {r['name']} [{r['group_name']}] 买区=[{r['buy_zone_low']},{r['buy_zone_high']}] "
                f"突破={r['breakout_price']} 止损={r['stop_loss_price']} 启用={r['enabled']}"
                for r in rows[:15]
            ]
            ctx.artifacts.raw_fact_blocks.append(f"自选股清单(共{len(rows)}只):\n" + "\n".join(lines))
        else:
            ctx.artifacts.raw_fact_blocks.append("当前自选股池为空。")
        return {"ok": True, "count": len(rows), "items": rows}

    def _tool_list_alert_history(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """只读查询盘中盯盘引擎历史触发的告警记录。"""
        code = exch = None
        if args.get("symbol"):
            code, exch, _ = _resolve_symbol_pair(str(args["symbol"]), ctx.repo)
        td = str(args.get("trade_date") or "").replace("-", "")[:8] or None
        limit = max(1, min(int(args.get("limit") or 20), 100))
        items = ctx.repo.list_alert_history(code=code, exchange=exch, trade_date=td, limit=limit)
        rows = [x.to_dict() for x in items]
        ctx.artifacts.raw_fact_blocks.append(f"历史告警记录: 共 {len(rows)} 条")
        return {"ok": True, "count": len(rows), "items": rows}

    def _tool_list_skills(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """只读返回已启用的热插拔复盘流派 Skill 轻索引（不加载长正文以节省上下文窗口）。"""
        mode = str(args.get("mode") or "chat").strip().lower()
        entries = ctx.skill_registry.list_index(mode=mode)
        rows = [e.to_dict() for e in entries]
        ctx.artifacts.raw_fact_blocks.append(
            "可用分析流派 Skills: " + ", ".join(f"{r['name']}({r['description'][:24]})" for r in rows)
        )
        return {"ok": True, "count": len(rows), "skills": rows}

    def _tool_run_skill_review(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """按需加载指定/命中的 Skill 完整方法论正文，并联动拉取标的 K 线、指标原值与暗色截图。"""
        skill_name = str(args.get("skill_name") or "").strip()
        skill_doc = None
        # 解析优先级：显式 skill_name 精确匹配 -> 触发词匹配 -> 用户原话匹配 -> 默认复盘流派
        if skill_name:
            try:
                skill_doc = ctx.skill_registry.load_skill(skill_name)
            except KeyError:
                skill_doc = ctx.skill_registry.match_skill(skill_name)
        if skill_doc is None and ctx.user_text:
            skill_doc = ctx.skill_registry.match_skill(ctx.user_text)
        if skill_doc is None:
            skill_doc = ctx.skill_registry.get_default_review_skill()

        chart_res = self._tool_get_bars_and_chart(
            ctx,
            {
                "symbol": args.get("symbol"),
                "tf": args.get("tf") or "1D",
                "preset": args.get("preset") or "default",
                "limit": args.get("limit") or 120,
            },
        )
        if not chart_res.get("ok"):
            return chart_res

        ctx.artifacts.raw_fact_blocks.append(f"已加载复盘流派 Skill: {skill_doc.name} ({skill_doc.description})")
        return {
            **chart_res,
            "skill": {
                "name": skill_doc.name,
                "description": skill_doc.description,
                "body": skill_doc.body,
            },
        }

    def _tool_compare_with_cases(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """抽取当前标的客观量价特征快照，与案例知识库执行 Top-K 相似度检索并输出确定性数值对比表。"""
        code, exch, name = _resolve_symbol_pair(str(args.get("symbol") or ""), ctx.repo)
        tf = str(args.get("tf") or "1D").strip()
        top_k = max(1, min(int(args.get("top_k") or 3), 10))

        bar_payload = load_resampled_bars(
            ctx.reader,
            code=code,
            exchange=exch,
            tf=tf,
            adj="qfq",
            limit=120,
            intraday_provider=ctx.intraday_provider,
        )
        bars = bar_payload["bars"]
        if not bars:
            return {"ok": False, "error": f"{code}.{exch} 无可用行情"}

        if ctx.case_service is None:
            return {"ok": False, "error": "CaseService 未初始化"}

        snapshot = extract_feature_snapshot(bars)
        matches = ctx.case_service.match_similar_cases(snapshot, top_k=top_k)
        comparisons: list[dict[str, Any]] = []
        for m in matches:
            case_rec = m["case"] if isinstance(m, dict) and "case" in m else m
            comp = build_case_comparison(snapshot, case_rec)
            comparisons.append(
                {
                    "similarity": m.get("similarity") if isinstance(m, dict) else comp.get("similarity"),
                    "comparison": comp,
                }
            )
            # 对比表直接注入①段原值事实区，防止模型篡改胜负案例的客观差值
            md_tbl = comp.get("raw_markdown_table")
            if md_tbl:
                ctx.artifacts.raw_fact_blocks.append(str(md_tbl))
            else:
                cs = comp.get("case_summary") or {}
                ctx.artifacts.raw_fact_blocks.append(
                    f"相似案例对比({code}.{exch} {name} vs 案例#{cs.get('id')} {cs.get('title')}): "
                    + json.dumps(comp.get("raw_diff_table") or [], ensure_ascii=False)
                )

        if not comparisons:
            ctx.artifacts.raw_fact_blocks.append(f"案例知识库中暂无与 {code}.{exch} {name} 匹配的历史案例。")

        return {
            "ok": True,
            "full_code": f"{code}.{exch}",
            "name": name,
            "current_snapshot": snapshot,
            "matches_count": len(comparisons),
            "comparisons": comparisons,
        }

    def _tool_wind_risk_check(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """受显式意图门控的 Wind MCP 只读扫雷工具（第二层外部只读情报，严禁污染 `data/raw/`）。"""
        # 严格门控：仅在明确触发 Wind 意图（如 `用wind` 或公告/财报扫雷）时才放行，绝不写 data/raw/
        if not ctx.force_wind and not should_trigger_wind(ctx.user_text):
            return {
                "ok": False,
                "skipped": True,
                "reason": "Wind MCP 仅在明确指令（如「用wind」或公告/财报扫雷）时触发，普通查询不消耗额度。",
            }
        code, exch, name = _resolve_symbol_pair(str(args.get("symbol") or ""), ctx.repo)
        topic = str(args.get("topic") or "risk_check").strip()
        lookback_days = max(7, min(int(args.get("lookback_days") or 90), 365))
        res = ctx.wind_client.query(
            f"{code}.{exch}",
            topic=topic,
            trade_date=_today_ymd(ctx.now),
            lookback_days=lookback_days,
        )
        cited_lines = list(res.get("cited_summary_lines") or [])
        if cited_lines:
            ctx.artifacts.wind_citations.extend(cited_lines)
            ctx.artifacts.raw_fact_blocks.append(
                f"Wind MCP 只读扫雷 ({code}.{exch} {name}):\n" + "\n".join(cited_lines)
            )
        else:
            ctx.artifacts.raw_fact_blocks.append(
                f"Wind MCP 只读扫雷 ({code}.{exch} {name}): 无新增风险公告"
                + (f" ({res.get('error')})" if res.get("error") else "")
            )
        return res

    # ------------------------------------------------------------------
    # 提案型写意图工具集（绝不直接修改任何业务表，仅写入 pending_confirmations）
    # ------------------------------------------------------------------

    def _tool_propose_add_watch(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """生成新增自选股待确认提案：前置校验维表存在性与导出价位规则，写入 `pending_confirmations` 返回 2 位短码。"""
        code, exch, name = _resolve_symbol_pair(str(args.get("symbol") or ""), ctx.repo)
        if ctx.repo.get_stock_dim(code, exch) is None:
            raise LookupError(f"股票 {code}.{exch} 不在 stocks_dim 中，无法加入自选")

        group_name = str(args.get("group_name") or "default").strip()
        buy_low = float(args["buy_zone_low"]) if args.get("buy_zone_low") is not None else None
        buy_high = float(args["buy_zone_high"]) if args.get("buy_zone_high") is not None else None
        breakout = float(args["breakout_price"]) if args.get("breakout_price") is not None else None
        stop_loss = float(args["stop_loss_price"]) if args.get("stop_loss_price") is not None else None
        note = str(args.get("user_note") or "").strip()

        # 在生成提案前即校验字段合法性与 manual_watch.json 导出规则（如止损低于买区下沿），避免确认阶段才失败
        validate_watch_item_fields(
            source="wechat",
            buy_zone_low=buy_low,
            buy_zone_high=buy_high,
            breakout_price=breakout,
            stop_loss_price=stop_loss,
        )
        candidate = WatchItemRecord(
            id=0,
            code=code,
            exchange=exch,
            full_code=f"{code}.{exch}",
            group_name=group_name,
            source="wechat",
            enabled=True,
            buy_zone_low=buy_low,
            buy_zone_high=buy_high,
            breakout_price=breakout,
            stop_loss_price=stop_loss,
            user_note=note,
        )
        exp_errors = validate_watch_item_for_export(candidate)
        if exp_errors:
            raise ValueError("; ".join(exp_errors))

        payload = {
            "code": code,
            "exchange": exch,
            "group_name": group_name,
            "source": "wechat",
            "enabled": True,
            "buy_zone_low": buy_low,
            "buy_zone_high": buy_high,
            "breakout_price": breakout,
            "stop_loss_price": stop_loss,
            "user_note": note,
        }
        diff = (
            f"新增自选 {code}.{exch} {name} (分组={group_name}, 买区=[{buy_low}, {buy_high}], "
            f"突破={breakout}, 止损={stop_loss}, 备注={note or '无'})"
        )
        pending = ctx.repo.create_pending(
            ctx.user_id,
            "add_watch",
            payload,
            diff,
            channel=ctx.channel,
            now=ctx.now,
        )
        card = (
            f"[待确认提案 #{pending.short_code}] {diff}\n"
            f"请回复「确认 {pending.short_code}」立即生效，或回复「取消 {pending.short_code}」作废（5分钟内有效）。"
        )
        ctx.artifacts.raw_fact_blocks.append(card)
        ctx.artifacts.pending_cards.append(pending.to_dict())
        return {
            "ok": True,
            "proposal_only": True,
            "mutated": False,
            "short_code": pending.short_code,
            "token": pending.token,
            "diff_summary": diff,
            "expires_at": pending.expires_at,
            "instruction": f"确认 {pending.short_code}",
        }

    def _tool_propose_update_watch(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """生成修改自选股待确认提案：合并旧记录与补丁做完整价位校验后写入 `pending_confirmations`（绝不直接改库）。"""
        code, exch, name = _resolve_symbol_pair(str(args.get("symbol") or ""), ctx.repo)
        existing = ctx.repo.get_watch_item(code, exch)
        if existing is None:
            raise LookupError(f"{code}.{exch} {name} 尚未在自选池中，请先新增自选")

        # 严格白名单限制 LLM 可提案修改的自选字段，防止越权修改来源或审计元数据
        allowed_fields = (
            "group_name",
            "enabled",
            "buy_zone_low",
            "buy_zone_high",
            "breakout_price",
            "stop_loss_price",
            "user_note",
        )
        patch: dict[str, Any] = {}
        diff_parts: list[str] = []
        old_dict = existing.to_dict()
        for f in allowed_fields:
            if f in args and args[f] is not None:
                new_val = float(args[f]) if f in {"buy_zone_low", "buy_zone_high", "breakout_price", "stop_loss_price"} else args[f]
                patch[f] = new_val
                diff_parts.append(f"{f}: {old_dict.get(f)} -> {new_val}")
        if not patch:
            raise ValueError("未提供任何需要修改的字段")

        # 构造模拟合并后的候选记录，提前验证跨字段价格约束与监控导出约束
        merged = dict(old_dict)
        merged.update(patch)
        candidate = WatchItemRecord(**merged)
        validate_watch_item_fields(
            source=candidate.source,
            buy_zone_low=candidate.buy_zone_low,
            buy_zone_high=candidate.buy_zone_high,
            breakout_price=candidate.breakout_price,
            stop_loss_price=candidate.stop_loss_price,
            open_min_pct=candidate.open_min_pct,
            open_max_pct=candidate.open_max_pct,
            min_intraday_vol_ratio=candidate.min_intraday_vol_ratio,
        )
        if candidate.enabled:
            exp_errors = validate_watch_item_for_export(candidate)
            if exp_errors:
                raise ValueError("; ".join(exp_errors))

        diff = f"修改自选 {code}.{exch} {name}: " + " ; ".join(diff_parts)
        pending = ctx.repo.create_pending(
            ctx.user_id,
            "update_watch",
            {"code": code, "exchange": exch, "patch": patch},
            diff,
            channel=ctx.channel,
            now=ctx.now,
        )
        card = (
            f"[待确认提案 #{pending.short_code}] {diff}\n"
            f"请回复「确认 {pending.short_code}」立即生效，或回复「取消 {pending.short_code}」作废（5分钟内有效）。"
        )
        ctx.artifacts.raw_fact_blocks.append(card)
        ctx.artifacts.pending_cards.append(pending.to_dict())
        return {
            "ok": True,
            "proposal_only": True,
            "mutated": False,
            "short_code": pending.short_code,
            "token": pending.token,
            "diff_summary": diff,
            "expires_at": pending.expires_at,
            "instruction": f"确认 {pending.short_code}",
        }

    def _tool_propose_remove_watch(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """生成移除自选股待确认提案：确认目标已在池中后写入 `pending_confirmations`（绝不直接删除）。"""
        code, exch, name = _resolve_symbol_pair(str(args.get("symbol") or ""), ctx.repo)
        existing = ctx.repo.get_watch_item(code, exch)
        if existing is None:
            raise LookupError(f"{code}.{exch} {name} 不在当前自选池中")
        diff = f"移除自选 {code}.{exch} {name} (原分组={existing.group_name}, 原止损={existing.stop_loss_price})"
        pending = ctx.repo.create_pending(
            ctx.user_id,
            "remove_watch",
            {"code": code, "exchange": exch},
            diff,
            channel=ctx.channel,
            now=ctx.now,
        )
        card = (
            f"[待确认提案 #{pending.short_code}] {diff}\n"
            f"请回复「确认 {pending.short_code}」立即生效，或回复「取消 {pending.short_code}」作废（5分钟内有效）。"
        )
        ctx.artifacts.raw_fact_blocks.append(card)
        ctx.artifacts.pending_cards.append(pending.to_dict())
        return {
            "ok": True,
            "proposal_only": True,
            "mutated": False,
            "short_code": pending.short_code,
            "token": pending.token,
            "diff_summary": diff,
            "expires_at": pending.expires_at,
            "instruction": f"确认 {pending.short_code}",
        }

    def _tool_propose_save_case(self, ctx: BotToolContext, args: dict[str, Any]) -> dict[str, Any]:
        """生成保存经典复盘案例待确认提案：先校验日期区间与结构化模板，再入待确认队列等待用户短码批准。"""
        code, exch, name = _resolve_symbol_pair(str(args.get("symbol") or ""), ctx.repo)
        title = str(args.get("title") or "").strip()
        if not title:
            raise ValueError("title must not be empty")
        start_d = validate_date_ymd(str(args.get("start_date") or ""), "start_date")
        end_d = validate_date_ymd(str(args.get("end_date") or ""), "end_date")
        if start_d > end_d:
            raise ValueError(f"start_date ({start_d}) must be <= end_date ({end_d})")
        tpl_ver = str(args.get("template_version") or DEFAULT_TEMPLATE_VERSION).strip()
        content = validate_structured_content(args.get("structured_content") or {}, template_version=tpl_ver)
        outcome_tag = str(args.get("outcome_tag") or "win").strip().lower()
        tf = str(args.get("timeframe") or "1D").strip()
        tags = [str(t).strip() for t in (args.get("tags") or []) if str(t).strip()]

        payload = {
            "code": code,
            "exchange": exch,
            "name": name,
            "title": title,
            "start_date": start_d,
            "end_date": end_d,
            "timeframe": tf,
            "outcome_tag": outcome_tag,
            "tags": tags,
            "template_version": tpl_ver,
            "structured_content": content,
        }
        diff = f"存入案例知识库: {code}.{exch} {name} [{start_d}..{end_d}] ({tf}/{outcome_tag}) 《{title}》"
        pending = ctx.repo.create_pending(
            ctx.user_id,
            "save_case",
            payload,
            diff,
            channel=ctx.channel,
            now=ctx.now,
        )
        card = (
            f"[待确认提案 #{pending.short_code}] {diff}\n"
            f"请回复「确认 {pending.short_code}」立即入库并冻结特征/截图，或回复「取消 {pending.short_code}」作废（5分钟内有效）。"
        )
        ctx.artifacts.raw_fact_blocks.append(card)
        ctx.artifacts.pending_cards.append(pending.to_dict())
        return {
            "ok": True,
            "proposal_only": True,
            "mutated": False,
            "short_code": pending.short_code,
            "token": pending.token,
            "diff_summary": diff,
            "expires_at": pending.expires_at,
            "instruction": f"确认 {pending.short_code}",
        }
