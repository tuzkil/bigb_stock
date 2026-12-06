"""盘后全自动「算 → 评 → 验」复盘流水线编排模块。

本模块负责将客观量化计算与 AI 视觉/文本复盘解耦串联，核心架构保障包括：
1. **客观事实段与 AI 评论段物理隔离**：先由 Python 确定性计算客观锚点、归类股性原型、
   渲染无头 K 线图、加载历史只追加档案与外部只读避雷情报，再将不可篡改标尺交由 LLM 研判；
2. **防幻觉数值护栏与有限纠错**：所有 LLM 产出的候选交易计划必须通过 `validate_trade_plan`
   硬校验（价位次序、ATR 止损上限、涨跌停合理性等）；首轮未通过时仅携带具体错误列表重试 1 次；
3. **确定性规则回退兜底**：当 LLM 未启用、护栏重试仍失败或接口异常时，自动降级为
   `build_fallback_trade_plan` 生成保守规则计划（`is_fallback=True`），绝不因 AI 波动阻塞
   次日盘中盯盘，也绝不允许非法/幻觉价位写入 `trade_plans/{plan_date}.json`。
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.core.config import AppConfig, load_archetypes_config
from bigb_stock.core.contracts import SCHEMA_VERSION, AlertMessage, DailyPick, TradePlan
from bigb_stock.core.notifier import NotificationRouter
from bigb_stock.core.validators import build_fallback_trade_plan, validate_trade_plan
from bigb_stock.review.chart import render_kline_chart
from bigb_stock.review.gemini_client import GeminiReviewClient, LLMClient, plan_from_llm_payload
from bigb_stock.review.levels import compute_objective_anchors
from bigb_stock.review.mcp_intel import MCPIntelClient
from bigb_stock.review.profiles import StockProfileStore, classify_archetype
from bigb_stock.review.sop import build_review_prompt
from bigb_stock.review.tradingview import build_tradingview_url, export_tv_watchlist


class ReviewPipeline:
    """盘后「算 → 评 → 验」全自动复盘流编排器。

    执行链路：Python 算锚点 + 无头出图 → 读个股历史档案与只读 MCP 避雷情报 →
    LLM 输出结构化计划 → 数值护栏校验（不通过则携带错误原因重试 1 次）→
    仍失败或异常时降级规则兜底 → 追加个股档案 → 批量落盘并推送通知。
    """

    def __init__(
        self,
        cfg: AppConfig,
        llm_client: LLMClient | None = None,
        notifier: NotificationRouter | None = None,
        mcp_client: MCPIntelClient | None = None,
        archetypes: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        """初始化复盘流水线所需的配置、多模态客户端、通知路由、只读情报源与股性模板。

        Args:
            cfg: 全局应用配置对象（提供工作区目录、Gemini 配置与 TradingView 导出开关）。
            llm_client: 可选外部注入的 `LLMClient`（如 `DualSlotLLMRouter` 或测试桩）；
                省略且启用 Gemini 时默认实例化 `GeminiReviewClient`。
            notifier: 可选消息通知路由器，用于推送复盘结论与降级异常告警。
            mcp_client: 可选只读外部情报客户端，未传入时按 `$BIGB_HOME/config/mcp_servers.toml` 加载。
            archetypes: 可选股性原型参数表，未传入时自动从配置目录加载 `stock_archetypes.toml`。
        """
        self.cfg = cfg
        self.llm_client = llm_client or (GeminiReviewClient(cfg.gemini) if cfg.gemini.enabled else None)
        self.notifier = notifier
        mcp_cfg_path = getattr(cfg, "mcp_config_path", cfg.bigb_home / "config" / "mcp_servers.toml")
        self.mcp_client = mcp_client or MCPIntelClient(mcp_cfg_path, token=cfg.wind_mcp_token)
        self.archetypes = archetypes if archetypes is not None else load_archetypes_config(home=cfg.bigb_home)
        self.profiles = StockProfileStore(cfg.workspace_dir)

    def review_single_pick(
        self,
        pick: DailyPick,
        bars: list[dict[str, Any]],
        plan_date: str,
        circ_mv_wan: float = 500_000.0,
        atr14_pct: float = 3.5,
        limit_up_streak: int = 0,
        render_chart: bool = True,
        *,
        is_st: bool | None = None,
        list_date: str | None = None,
        trading_dates: Sequence[str] | None = None,
    ) -> TradePlan:
        """对单只盘后候选标的执行完整复盘，返回通过数值护栏或规则兜底的次日交易计划。

        Args:
            pick: 选股层产出的候选标的摘要。
            bars: 标的近期日线行情列表（含复权与原始价）。
            plan_date: 次日交易计划生效日期（`YYYYMMDD`），同时作为次日涨跌停与新股窗口判定日期。
            circ_mv_wan: 标的流通市值（万元），用于股性原型分类。
            atr14_pct: 标的 14 日 ATR 占收盘价百分比，用于股性原型分类。
            limit_up_streak: 近期连续涨停天数，用于识别高弹性连板股。
            render_chart: 是否无头渲染 PNG K 线图，默认开启。
            is_st: 可选 ST 风险警示标记（缺省时自动从末根 bar 或标的简称推断）。
            list_date: 可选新股上市日期（缺省时自动从末根 bar 提取）。
            trading_dates: 可选全市场升序开市交易日历（用于精确判定次日是否处于新股无涨跌幅窗口）。

        Returns:
            必定合法且可直接交由盘中盯盘器消费的 `TradePlan` 实例。
        """
        # 阶段一（算）：纯 Python 确定性计算客观锚点与股性原型，显式以 plan_date 作为次日涨跌停/新股窗口判定日
        latest_bar = max(bars, key=lambda r: str(r.get("trade_date", ""))) if bars else {}
        resolved_is_st = (
            bool(is_st)
            if is_st is not None
            else bool(latest_bar.get("is_st", False) or ("ST" in (pick.name or "").upper()))
        )
        resolved_list_date = list_date or (str(latest_bar.get("list_date") or "") or None)
        anchors = compute_objective_anchors(
            bars,
            symbol=pick.symbol,
            is_st=resolved_is_st,
            next_trade_date=plan_date,
            name=pick.name or None,
            list_date=resolved_list_date,
            trading_dates=trading_dates,
        )
        archetype_name = classify_archetype(
            circ_mv_wan=circ_mv_wan,
            atr14_pct=atr14_pct,
            range_pos_250d=float(anchors.get("range_pos_250d", 0.5)),
            limit_up_streak=limit_up_streak,
        )
        arch_cfg = self.archetypes.get(archetype_name, {})
        tv_url = build_tradingview_url(pick.symbol)

        # 按信号日分目录渲染 K 线图，供视觉模型审图与盘后通知附图
        chart_file: Path | None = None
        if render_chart:
            chart_out = self.cfg.workspace_dir / "charts" / pick.signal_date / f"{pick.symbol}.png"
            chart_file = render_kline_chart(bars, pick.symbol, pick.name, anchors, chart_out)
        chart_str = str(chart_file) if chart_file else ""

        # 汇总只读上下文（历史只追加个股档案 + 外部避雷情报）并组装 SOP 提示词
        profile_md = self.profiles.load(pick.symbol)
        mcp_alerts = self.mcp_client.fetch_risk_alerts(pick.symbol, pick.signal_date)
        prompt = build_review_prompt(
            pick=pick,
            anchors=anchors,
            archetype_name=archetype_name,
            archetype_cfg=arch_cfg,
            profile_markdown=profile_md,
            mcp_alerts=mcp_alerts,
        )

        # 阶段二（评）+ 阶段三（验）：调用 LLM 生成计划并强制过数值护栏，失败最多纠错重试 1 次
        plan: TradePlan | None = None
        fallback_reason = "LLM 未启用"
        if self.llm_client is not None:
            schema = TradePlan.json_schema()
            try:
                raw_payload = self.llm_client.generate_plan_json(prompt, chart_file, schema)
                candidate = plan_from_llm_payload(
                    raw_payload,
                    symbol=pick.symbol,
                    name=pick.name,
                    signal_date=pick.signal_date,
                    plan_date=plan_date,
                    tv_url=tv_url,
                    chart_path=chart_str,
                    market=pick.market,
                )
                vres = validate_trade_plan(candidate, anchors, arch_cfg)
                if vres.valid:
                    plan = candidate
                else:
                    # 护栏未通过时把全部违规明细拼入提示词，给 LLM 仅一次自纠机会，避免无限循环耗尽 Token
                    retry_prompt = (
                        f"{prompt}\n\n## 上次输出未通过数值护栏，请修正以下全部问题并重新输出 JSON：\n"
                        + "\n".join(f"- {err}" for err in vres.errors)
                    )
                    raw_retry = self.llm_client.generate_plan_json(retry_prompt, chart_file, schema)
                    candidate_retry = plan_from_llm_payload(
                        raw_retry,
                        symbol=pick.symbol,
                        name=pick.name,
                        signal_date=pick.signal_date,
                        plan_date=plan_date,
                        tv_url=tv_url,
                        chart_path=chart_str,
                        market=pick.market,
                    )
                    vres_retry = validate_trade_plan(candidate_retry, anchors, arch_cfg)
                    if vres_retry.valid:
                        plan = candidate_retry
                    else:
                        fallback_reason = "护栏重试仍未通过: " + "; ".join(vres_retry.errors)
            except Exception as exc:
                # 接口超时、配额耗尽或 JSON 解析失败时记录告警并平滑降级至规则兜底，不中断整批任务
                fallback_reason = f"LLM 调用异常: {exc}"
                logger.warning(f"[{pick.symbol}] {fallback_reason}")
                if self.notifier:
                    self.notifier.dispatch(
                        AlertMessage(
                            level="error",
                            title=f"Gemini 复盘异常降级 ({pick.symbol})",
                            body=fallback_reason,
                            symbol=pick.symbol,
                        )
                    )

        # 确定性回退兜底：确保任何异常或护栏失败路径都能基于 Python 客观锚点产出安全可执行的计划
        if plan is None:
            plan = build_fallback_trade_plan(
                symbol=pick.symbol,
                name=pick.name,
                signal_date=pick.signal_date,
                plan_date=plan_date,
                anchors=anchors,
                archetype_name=archetype_name,
                archetype_cfg=arch_cfg,
                tv_url=tv_url,
                chart_path=chart_str,
                reason=fallback_reason,
                market=pick.market,
            )

        # 将当日客观锚点与最终生效计划只追加写入个股跟踪档案，形成跨日复盘记忆
        self.profiles.append_review_entry(
            symbol=plan.symbol,
            name=plan.name,
            signal_date=plan.signal_date,
            archetype=plan.archetype,
            anchors=anchors,
            summary=plan.summary,
            plan_status=plan.status,
            buy_zone=(plan.buy_zone_low, plan.buy_zone_high),
            breakout_price=plan.breakout_price,
            stop_loss_price=plan.stop_loss_price,
        )
        return plan

    def save_and_notify(
        self,
        signal_date: str,
        plan_date: str,
        plans: list[TradePlan],
    ) -> Path:
        """持久化次日交易计划 JSON、导出 TradingView 自选清单并分发盘后复盘通知。

        Args:
            signal_date: 信号日期（支持 `YYYYMMDD` 或 `YYYY-MM-DD`，内部统一去连字符）。
            plan_date: 次日交易计划日期（同上，用于命名 `trade_plans/{plan_date}.json`）。
            plans: 当日最终确认的交易计划列表；为空列表时仍会落盘并推送“空仓观望”通知。

        Returns:
            写入的交易计划 JSON 文件路径。
        """
        td = signal_date.replace("-", "")
        pd_clean = plan_date.replace("-", "")
        out_dir = self.cfg.workspace_dir / "trade_plans"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{pd_clean}.json"
        # 统一写入带 schema_version 的版本化契约载荷，供次日轻量盘中盯盘容器直接消费
        payload = {
            "schema_version": SCHEMA_VERSION,
            "signal_date": td,
            "plan_date": pd_clean,
            "plans": [p.to_dict() for p in plans],
        }
        out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

        # 按需同步导出 TradingView 一键导入清单，方便盘前人工核对图表
        if self.cfg.tv_watchlist_enabled:
            export_tv_watchlist(
                [p.symbol for p in plans],
                self.cfg.workspace_dir / "watchlists" / f"tv_{pd_clean}.txt",
            )

        # 分发通知：区分 0 只空仓观望与逐只推送（消息体明确标注 [规则兜底] 标记以区分 AI/规则来源）
        if self.notifier:
            if not plans:
                self.notifier.dispatch(
                    AlertMessage(
                        level="review",
                        title=f"bigb_stock {td} 盘后复盘：今日空仓观望 (0 只)",
                        body="大盘环境未达要求或无满足结构标的，次日无自动盯盘计划。",
                    )
                )
            else:
                for p in plans:
                    body = "\n".join(
                        [
                            f"股性档位：{p.archetype} | 状态：{p.status}" + (" [规则兜底]" if p.is_fallback else ""),
                            f"竞价允许：{p.open_min_pct:+.1f}% ~ {p.open_max_pct:+.1f}%",
                            f"需求买区：{p.buy_zone_low:.2f} ~ {p.buy_zone_high:.2f} | 突破位：{p.breakout_price:.2f}",
                            f"止损失效：{p.stop_loss_price:.2f}",
                            f"复盘结论：{p.summary}",
                        ]
                    )
                    self.notifier.dispatch(
                        AlertMessage(
                            level="review",
                            title=f"盘后复盘 {p.symbol} {p.name} → 次日({pd_clean})盯盘计划",
                            body=body,
                            symbol=p.symbol,
                            image_paths=[p.chart_path] if p.chart_path else [],
                            tv_url=p.tv_url,
                        )
                    )
        return out_path
