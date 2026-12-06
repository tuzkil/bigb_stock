"""个股股性原型分档与长期跟踪档案管理模块。

本模块负责盘后复盘中的两项个体化上下文维护：
1. **股性分档（Archetype Classification）**：依据连板强度、波动率、流通市值与年内区间位置，
   将任意 A 股映射至 4 类标准化参数模板（对应 `config/stock_archetypes.toml`），严禁针对单只
   股票做过拟合调参；
2. **个股只追加档案（StockProfileStore）**：在 `$BIGB_HOME/workspace/stock_profiles/{symbol}.md`
   中按信号日持久化客观锚点与复盘要点，严禁事后篡改历史记录，为跨交易日连续跟踪提供审计记忆。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any


def classify_archetype(
    circ_mv_wan: float,
    atr14_pct: float,
    range_pos_250d: float,
    limit_up_streak: int = 0,
) -> str:
    """按股性分档为 4 类参数模板之一，禁止针对单票过拟合微调规则。

    判定优先级从高到低依次为：
    1. `high_beta_theme`：高弹性题材/连板股（连板数 >= 2 或 14 日 ATR 占比 >= 5.5%）；
    2. `large_cap_trend`：大盘趋势权重股（流通市值 >= 300 亿元，即 3,000,000 万元）；
    3. `range_oscillator`：低位窄幅震荡股（250 日区间分位 <= 0.55 且 ATR14% < 4.0%）；
    4. `mid_small_elastic`：其余中小盘弹性标的（默认兜底档位）。

    Args:
        circ_mv_wan: 流通市值（单位：万元）。
        atr14_pct: 14 日平均真实波幅占收盘价百分比（如 `3.5` 表示 3.5%）。
        range_pos_250d: 当前价格在近 250 个交易日高低区间内的归一化位置（`0.0 ~ 1.0`）。
        limit_up_streak: 近期连续涨停板天数，默认 `0`。

    Returns:
        对应 `stock_archetypes.toml` 中的股性模板键名。
    """
    # 高波动与连板情绪优先级最高，防止将剧烈波动的妖股误归入常规趋势模板
    if limit_up_streak >= 2 or atr14_pct >= 5.5:
        return "high_beta_theme"
    if circ_mv_wan >= 3_000_000:  # >= 300 亿元
        return "large_cap_trend"
    if range_pos_250d <= 0.55 and atr14_pct < 4.0:
        return "range_oscillator"
    return "mid_small_elastic"


class StockProfileStore:
    """独立个股跟踪档案管理（`workspace/stock_profiles/{symbol}.md`）。

    采用纯 Markdown 只追加（append-only）结构沉淀历史复盘日志，客观锚点与 AI 复盘要点
    分行记录，便于人工查阅及作为后续复盘提示词的历史上下文。
    """

    def __init__(self, workspace_dir: str | Path) -> None:
        """初始化个股档案目录，不存在时自动创建。

        Args:
            workspace_dir: 运行期工作区根目录（通常为 `$BIGB_HOME/workspace`）。
        """
        self.profiles_dir = Path(workspace_dir) / "stock_profiles"
        self.profiles_dir.mkdir(parents=True, exist_ok=True)

    def path_for(self, symbol: str) -> Path:
        """计算指定标的对应的 Markdown 档案路径，并清洗路径分隔符防目录穿越。"""
        safe = symbol.replace("/", "_")
        return self.profiles_dir / f"{safe}.md"

    def load(self, symbol: str) -> str:
        """读取指定标的的历史跟踪档案全文；首次入选尚无档案时返回空字符串。"""
        p = self.path_for(symbol)
        if not p.exists():
            return ""
        return p.read_text(encoding="utf-8")

    def append_review_entry(
        self,
        symbol: str,
        name: str,
        signal_date: str,
        archetype: str,
        anchors: dict[str, Any],
        summary: str,
        plan_status: str,
        buy_zone: tuple[float, float],
        breakout_price: float,
        stop_loss_price: float,
    ) -> Path:
        """按信号日向个股档案追加一条客观锚点与次日计划记录。

        首次建档时自动写入固定表头；后续严格以追加模式写入，保留历史判断轨迹。

        Args:
            symbol: 统一证券标识。
            name: 标的简称。
            signal_date: 信号日期（`YYYYMMDD`）。
            archetype: 当日归类得到的股性档位名称。
            anchors: Python 计算的客观结构锚点字典。
            summary: 复盘结论摘要。
            plan_status: 交易计划状态（如 `active`）。
            buy_zone: 需求买区二元组 `(buy_zone_low, buy_zone_high)`。
            breakout_price: 突破确认价位。
            stop_loss_price: 结构止损失效价位。

        Returns:
            更新后的个股 Markdown 档案路径。
        """
        p = self.path_for(symbol)
        if not p.exists():
            # 首次入选建档时写入档案元信息头，明确历史锚点不可事后篡改的审计原则
            header = [
                f"# {symbol} {name} — 个股跟踪档案",
                "",
                f"- **当前股性档位**：`{archetype}`",
                "- **演进记录**（按信号日追加，保留历史结构判断，禁止事后篡改历史锚点）：",
                "",
            ]
            p.write_text("\n".join(header), encoding="utf-8")

        # 严格分离客观锚点事实行与次日执行计划/AI 复盘结论，采用追加模式写入文件尾部
        entry = [
            f"## {signal_date}（状态：`{plan_status}` | 档位：`{archetype}`）",
            "",
            f"- **客观锚点**：收盘 `{anchors.get('close')}` | EMA20 `{anchors.get('ema20')}` | ATR14 `{anchors.get('atr14')}` | 需求参考 `{anchors.get('nearest_demand')}` | 供给参考 `{anchors.get('nearest_supply')}`",
            f"- **次日计划**：需求买区 `[{buy_zone[0]:.2f}, {buy_zone[1]:.2f}]` | 突破位 `{breakout_price:.2f}` | 止损位 `{stop_loss_price:.2f}`",
            f"- **复盘要点**：{summary}",
            "",
        ]
        with p.open("a", encoding="utf-8") as f:
            f.write("\n".join(entry))
        return p
