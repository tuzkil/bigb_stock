"""盘后 AI 复盘标准作业程序（SOP）提示词组装模块。

本模块负责将 Python 确定的客观事实与外部上下文结构化拼装为轻量复盘 Prompt，严格执行：
1. **证据分层（O / A / R）**：将 Python 客观锚点、严格因果裸 K 特征（`pa_features`）
   与外部带 `[W#]` 溯源编号的只读避雷情报置前呈现，禁止模型凭眼估篡改基础数值；
2. **热插拔方法论按需注入**：可选挂载 `SkillDocument` 或自定义方法论正文，指导分析视角；
3. **防幻觉数值护栏前置**：在提示词中明确要求价位单调次序与 ATR 止损上限，并与后端
   `validate_trade_plan` 护栏形成双保险。
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from bigb_stock.core.contracts import DailyPick

if TYPE_CHECKING:
    from bigb_stock.review.pa_features import PAFeaturesReport
    from bigb_stock.review.skills import SkillDocument


def build_review_prompt(
    pick: DailyPick,
    anchors: dict[str, float],
    archetype_name: str,
    archetype_cfg: dict[str, Any],
    profile_markdown: str = "",
    mcp_alerts: list[str] | None = None,
    *,
    pa_features: PAFeaturesReport | dict[str, Any] | None = None,
    skill: SkillDocument | str | None = None,
) -> str:
    """构建精简的 A 股裸 K 与供需区复盘提示词，支持可选因果 PA 特征与热插拔 Skill SOP。

    Args:
        pick: 盘后选股产出的候选标的摘要（代码、名称、信号日、入选入口与理由）。
        anchors: `compute_objective_anchors` 计算的客观价格标尺字典。
        archetype_name: 标的所属股性档位名称（如 `mid_small_elastic`）。
        archetype_cfg: 该股性档位对应的参数模板配置（含默认止损上限与 ATR 倍数）。
        profile_markdown: 个股历史跟踪档案全文，超长时自动截取末尾最近记录。
        mcp_alerts: 只读外部情报（如 Wind MCP）返回的带 `[W#]` 溯源告警行列表。
        pa_features: 可选的因果价格行为特征报告或其字典形式。
        skill: 可选的激活流派技能文档（`SkillDocument`）或纯文本方法论正文。

    Returns:
        可直接提交给多模态/文本 LLM 的完整 Markdown 复盘提示词字符串。
    """
    # 整理外部只读避雷情报，空列表时给出明确占位说明以避免模型臆测利空
    mcp_block = "\n".join(f"- {a}" for a in (mcp_alerts or [])) or "- 无新增外部避雷告警"
    # 仅截取个股档案尾部最近 1800 字符，兼顾连续演进记忆与单次调用 Token 预算
    profile_tail = profile_markdown[-1800:] if profile_markdown else "首次入选，暂无历史跟踪档案。"

    # 按需注入因果裸 K 特征摘要：仅保留末日状态、测量移动磁体与最近 3 组确认波段点，避免全序列冗余
    pa_section = ""
    if pa_features is not None:
        pa_payload = pa_features.to_dict() if hasattr(pa_features, "to_dict") else dict(pa_features)
        compact_pa = {
            "latest": pa_payload.get("latest", {}),
            "measured_move_magnets": pa_payload.get("measured_move_magnets", []),
            "recent_swing_highs": (pa_payload.get("swing_highs") or [])[-3:],
            "recent_swing_lows": (pa_payload.get("swing_lows") or [])[-3:],
        }
        pa_section = (
            "\n## Python 可观察价格行为特征（pa_features，严格因果原值）\n"
            "```json\n"
            f"{json.dumps(compact_pa, ensure_ascii=False, indent=2)}\n"
            "```\n"
        )

    # 第二阶段按需注入已激活的 Skill 方法论正文（支持纯字符串或 SkillDocument 实例）
    skill_section = ""
    if skill is not None:
        if isinstance(skill, str):
            skill_body = skill.strip()
            skill_title = "附加分析方法论（Skill）"
        else:
            skill_body = skill.body.strip()
            skill_title = f"激活分析流派 Skill：{skill.name}（{skill.description}）"
        if skill_body:
            skill_section = f"\n## {skill_title}\n{skill_body}\n"

    return f"""你是专注 A 股裸 K、供需区与量价启动的量化复盘助手。
请严格遵循以下轻量复盘 SOP（融合 Al Brooks 价格行为证据分层 O/A/R 原则），结合附图与下方 Python 精确计算的客观锚点，为标的生成次日交易计划 JSON。

## 标的与信号摘要
- 代码/名称：{pick.symbol} {pick.name}
- 信号日期：{pick.signal_date} | 入口：{pick.entry_source} | 排序理由：{", ".join(pick.reasons)}
- 股性档位：{archetype_name}（默认止损上限={archetype_cfg.get("default_stop_cap_pct", 10.0)}%，ATR倍数={archetype_cfg.get("atr_stop_multiplier", 2.0)}）

## Python 客观标尺（严禁凭眼估篡改基础数值）
```json
{json.dumps(anchors, ensure_ascii=False, indent=2)}
```
{pa_section}{skill_section}
## 外部避雷情报（MCP，引用必须保留 [W#] 编号与公告日）
{mcp_block}

## 个股跟踪档案摘录
{profile_tail}

## 必查 SOP 清单
1. **背景与区间位置（O）**：判断当前处于区间低位蓄势、突破测试还是高位大幅偏离 EMA20（若已偏离过大需提示追高风险）。
2. **信号K线质量（O）**：观察实体占比与上影线比例，判断是否存在冲高回落、铁丝网震荡、高潮透支或强阳收盘接受突破。
3. **空间与供需位（A/R）**：
   - `buy_zone_low` ~ `buy_zone_high`：设定次日回踩需求区/EMA20 支撑的合理承接区间；
   - `breakout_price`：设定前高/供给区突破确认价；
   - `stop_loss_price`：设定结构失效位，必须满足 `0 < stop_loss_price < buy_zone_low <= buy_zone_high < breakout_price`；
   - 止损距离不得大于 `max(2 * ATR14, 10%)` 占买点比例；
   - `open_min_pct` 与 `open_max_pct`：合理设定次日集合竞价允许高开/低开区间（如 -3.0 到 +5.0）。
4. **严格输出符合 JSON Schema 的结构化 JSON**，所有数值保留 2 位小数。
"""
