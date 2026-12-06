"""热插拔交易分析方法论（SKILL.md）注册表与两阶段渐进加载模块。

本模块负责管理 `${BIGB_HOME}/skills/<name>/SKILL.md` 及内置默认 A 股价格行为复盘 SOP，
核心架构设计包括：
1. **YAML Frontmatter 解析**：从 Markdown 顶部 `--- ... ---` 提取技能名称、简介、适用模式
   （`review`/`chat`）、触发词与默认标记，实现元数据与正文解耦；
2. **两阶段渐进加载（Progressive Loading）**：
   - Stage 1（`list_index`）：仅暴露轻量级 `SkillIndexEntry` 元数据索引，绝不内嵌长篇正文，
     避免系统提示词随流派增多而发生上下文膨胀；
   - Stage 2（`load_skill` / `match_skill`）：仅在显式点名或触发词命中时，按需读取单份技能的
     完整 Markdown 正文并注入 LLM 上下文；
3. **无重启热加载**：每次扫描均实时读取磁盘目录，新增、修改或移除外部 `SKILL.md` 文件后
   无需重启 API 或批处理容器即可立即生效。
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import yaml

from bigb_stock.core.config import resolve_bigb_home

DEFAULT_A_SHARE_PA_SOP_NAME = "a_share_pa_sop"
DEFAULT_A_SHARE_PA_SOP_DESCRIPTION = "A股做多裸K、供需区与量价周期实战复盘SOP（T+1/涨跌停/自由换手/情绪感知）"
DEFAULT_A_SHARE_PA_SOP_BODY = """# A股做多裸K与供需区实战复盘 SOP

## 1. 证据铁律（O / A / R 分层）
- **客观原值（O）**：价格、EMA20、ATR14、振幅 `amplitude_pct`、名义/自由换手 `turnover_rate`/`turnover_rate_f`、`pa_features`（实体比、铁丝网、高潮K、H1/H2、测量目标）一律直接引用 Python 计算原值，**严禁心算或编造数字**。
- **结构解读（A）**：仅基于图表与客观特征判断趋势背景、区间位置与供需失衡，明确指出矛盾证据（如长上影、铁丝网、高潮透支）。
- **执行规则（R）**：所有价位必须满足 `0 < stop_loss < buy_zone_low <= buy_zone_high < breakout_price`，止损不超过 `max(2*ATR14, 10%)`。

## 2. A股市场特性必查项
1. **T+1 与次日竞价**：当日买入无法日内止损，须结合 `open_min_pct ~ open_max_pct` 严防大幅高开追涨或核按钮低开。
2. **涨跌停与连板情绪**：主板 10% / 创科 20% / 北交 30%，留意高位连板后的炸板分歧与市场整体情绪周期，弱市降仓或空仓。
3. **双换手率与筹码结构**：优先观察自由流通换手 `turnover_rate_f` 与日振幅 `amplitude_pct`，区分真实主力承接与大股东死筹掩盖的低名义换手。

## 3. 核心结构检查（裸K + 供需区）
1. **背景与 EMA20 关系**：是否连续站稳 EMA20（Gap Bar 动量）或远离均线面临回归。
2. **信号K与形态**：实体占比与收盘位置；识别 **铁丝网（Barbwire）** 避开无序震荡，识别 **高潮K（Climax）** 防范衰竭回调，优先跟踪 **H1/H2 两次回踩** 承接点。
3. **磁体与空间**：对照前高供给区与 1x 测量移动目标（Measured Move），评估盈亏比是否 >= 2:1。

## 4. 输出规范
- 严格区分 **客观数据事实** 与 **AI 综合解读**；
- 若存在外部公告/财报引用，必须附带 `[W1]` 溯源编号与公告日；
- 明确给出：核心结论、关键供需/止损位、主要风险点与失效条件。
"""

# 架构预算断言：内置默认 SOP 保持精简（<2500 字符），避免挤占复盘对话上下文窗口
assert len(DEFAULT_A_SHARE_PA_SOP_BODY) < 2500

# 匹配 Markdown 头部标准 YAML Frontmatter（`---` 包裹区）与后续正文
_FRONTMATTER_RE = re.compile(r"\A---\s*\r?\n(.*?)\r?\n---\s*(?:\r?\n(.*))?\Z", re.DOTALL)
# 匹配用户显式指定流派的口令（如“用威科夫”“按趋势”“切换到缠论”“use wyckoff”）
_EXPLICIT_USE_RE = re.compile(r"(?:用|按|使用|切换(?:到|为)?|use\s+)\s*([^\s，。！？,!?]{1,24})", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class SkillIndexEntry:
    """第一阶段轻量技能索引条目（严格不包含长篇 Markdown 正文）。

    Attributes:
        name: 技能唯一标识名（优先取 Frontmatter `name`，缺省回退目录名）。
        description: 一句话能力与流派说明，用于向用户或调度器展示目录。
        modes: 适用运行模式列表（如 `["review", "chat"]`）。
        triggers: 触发关键词列表，供自然语言意图匹配。
        default_for_review: 是否设为盘后复盘默认激活流派。
        source: 来源标识（`"external"` 外部热插拔文件 / `"builtin"` 内置兜底）。
    """

    name: str
    description: str
    modes: list[str]
    triggers: list[str]
    default_for_review: bool = False
    source: str = "external"

    def to_dict(self) -> dict[str, Any]:
        """序列化为普通字典，便于 API 或提示词目录展示。"""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class SkillDocument:
    """第二阶段完整技能文档（仅在显式请求或匹配命中时按需加载正文）。

    Attributes:
        name: 技能唯一标识名。
        description: 技能简介。
        modes: 适用运行模式列表。
        triggers: 自然语言触发词列表。
        body: 去除 Frontmatter 后的完整 Markdown 方法论正文。
        default_for_review: 是否作为盘后默认复盘技能。
        source: 来源标识（`"external"` 或 `"builtin"`）。
        path: 外部 `SKILL.md` 磁盘路径；内置技能为空字符串。
    """

    name: str
    description: str
    modes: list[str]
    triggers: list[str]
    body: str
    default_for_review: bool = False
    source: str = "external"
    path: str = ""

    def to_index(self) -> SkillIndexEntry:
        """剥离长篇 `body` 正文，降维转换为第一阶段轻量索引条目。"""
        return SkillIndexEntry(
            name=self.name,
            description=self.description,
            modes=list(self.modes),
            triggers=list(self.triggers),
            default_for_review=self.default_for_review,
            source=self.source,
        )

    def to_dict(self) -> dict[str, Any]:
        """序列化为包含完整正文的字典。"""
        return asdict(self)


def _parse_skill_file(path: Path) -> tuple[SkillIndexEntry, str]:
    """解析单个 `SKILL.md` 文件，分离 YAML Frontmatter 元数据与 Markdown 正文。

    使用 `yaml.safe_load` 防止任意对象反序列化风险；若缺少 `name` 或 `modes` 字段，
    分别回退至父目录名与默认全模式 `["review", "chat"]`。

    Args:
        path: `SKILL.md` 文件路径。

    Returns:
        二元组 `(SkillIndexEntry, markdown_body)`。
    """
    raw = path.read_text(encoding="utf-8")
    meta: dict[str, Any] = {}
    body = raw.strip()
    m = _FRONTMATTER_RE.match(raw)
    if m:
        parsed = yaml.safe_load(m.group(1))
        if isinstance(parsed, dict):
            meta = parsed
        body = (m.group(2) or "").strip()

    # 元数据缺失时安全兜底：名称取目录名，模式默认同时支持复盘与对话
    name = str(meta.get("name") or path.parent.name).strip()
    desc = str(meta.get("description") or "").strip()
    raw_modes = meta.get("modes")
    if isinstance(raw_modes, list) and raw_modes:
        modes = [str(x).strip().lower() for x in raw_modes if str(x).strip()]
    else:
        modes = ["review", "chat"]

    # 兼容 triggers 配置为 YAML 列表或单个字符串两种写法
    raw_triggers = meta.get("triggers")
    if isinstance(raw_triggers, list):
        triggers = [str(x).strip() for x in raw_triggers if str(x).strip()]
    elif isinstance(raw_triggers, str) and raw_triggers.strip():
        triggers = [raw_triggers.strip()]
    else:
        triggers = []

    default_for_review = bool(meta.get("default_for_review", False))
    entry = SkillIndexEntry(
        name=name,
        description=desc,
        modes=modes,
        triggers=triggers,
        default_for_review=default_for_review,
        source="external",
    )
    return entry, body


def _builtin_default_skill() -> SkillDocument:
    """构造内置默认 A 股裸 K 与供需区实战复盘 SOP 技能文档。"""
    return SkillDocument(
        name=DEFAULT_A_SHARE_PA_SOP_NAME,
        description=DEFAULT_A_SHARE_PA_SOP_DESCRIPTION,
        modes=["review", "chat"],
        triggers=["裸k", "价格行为", "供需区", "pa", "sop"],
        body=DEFAULT_A_SHARE_PA_SOP_BODY.strip(),
        default_for_review=True,
        source="builtin",
        path="",
    )


class SkillRegistry:
    """热插拔 `SKILL.md` 注册表（支持无重启动态发现与两阶段渐进加载）。

    每次调用都会实时扫描 `${BIGB_HOME}/skills/<name>/SKILL.md`，因此新增、编辑或移除
    用户自定义流派文档后可即时生效，无需重启后端容器。
    """

    def __init__(
        self,
        skills_dir: str | Path | None = None,
        *,
        home: str | Path | None = None,
        include_builtin: bool = True,
    ) -> None:
        """初始化技能注册表定位路径与内置兜底开关。

        Args:
            skills_dir: 显式指定的技能目录；为 `None` 时自动定位 `${BIGB_HOME}/skills`。
            home: 可选的 `BIGB_HOME` 覆写路径。
            include_builtin: 是否在扫描结果中预置内置默认 A 股 PA SOP 技能。
        """
        self.skills_dir = (
            Path(skills_dir).expanduser()
            if skills_dir is not None
            else resolve_bigb_home(home) / "skills"
        )
        self.include_builtin = include_builtin

    def _scan_entries(self) -> dict[str, tuple[SkillIndexEntry, Path | None]]:
        """实时扫描内置与外部技能目录，返回 `name -> (索引元数据, 文件路径)` 映射。

        同名外部技能会覆盖内置默认技能；单个损坏的外部 `SKILL.md` 会被静默跳过，
        避免拖垮其余正常技能的发现与加载。
        """
        discovered: dict[str, tuple[SkillIndexEntry, Path | None]] = {}
        if self.include_builtin:
            builtin = _builtin_default_skill()
            discovered[builtin.name] = (builtin.to_index(), None)

        if self.skills_dir.exists() and self.skills_dir.is_dir():
            for skill_md in sorted(self.skills_dir.glob("*/SKILL.md")):
                try:
                    entry, _ = _parse_skill_file(skill_md)
                    discovered[entry.name] = (entry, skill_md)
                except Exception:
                    continue
        return discovered

    def list_index(self, *, mode: str | None = None) -> list[SkillIndexEntry]:
        """第一阶段：仅返回轻量级技能元数据索引（绝不向调用方暴露完整正文）。

        Args:
            mode: 可选模式过滤器（如 `"review"` 或 `"chat"`），忽略大小写。

        Returns:
            排序后的 `SkillIndexEntry` 列表（默认复盘技能优先，其次外部热插拔技能，最后按名称排序）。
        """
        mode_clean = mode.strip().lower() if mode else None
        entries = [entry for entry, _ in self._scan_entries().values()]
        if mode_clean is not None:
            entries = [e for e in entries if mode_clean in e.modes]
        # 排序优先级：default_for_review=True > 外部自定义技能 > 内置技能 > 名称字典序
        entries.sort(key=lambda e: (not e.default_for_review, e.source != "external", e.name))
        return entries

    def load_skill(self, name: str) -> SkillDocument:
        """第二阶段：按需实时读取单个技能的完整 Markdown 正文与最新元数据。

        支持大小写不敏感回退匹配；每次加载外部文件都会重新从磁盘读取，保证热更新即时生效。

        Args:
            name: 目标技能名称。

        Returns:
            包含完整 `body` 的 `SkillDocument` 对象。

        Raises:
            KeyError: 当找不到对应名称的技能时抛出。
        """
        key = name.strip()
        discovered = self._scan_entries()
        if key not in discovered:
            # 精确键未命中时回退至大小写不敏感匹配，提升对话口令容错度
            lowered = {k.lower(): k for k in discovered}
            if key.lower() in lowered:
                key = lowered[key.lower()]
            else:
                raise KeyError(f"skill not found: {name!r}")

        entry, path = discovered[key]
        if path is None:
            return _builtin_default_skill()
        # 再次实时读取磁盘文件，确保调用方拿到最新编辑后的正文
        fresh_entry, body = _parse_skill_file(path)
        return SkillDocument(
            name=fresh_entry.name,
            description=fresh_entry.description,
            modes=list(fresh_entry.modes),
            triggers=list(fresh_entry.triggers),
            body=body,
            default_for_review=fresh_entry.default_for_review,
            source="external",
            path=str(path),
        )

    def get_default_review_skill(self) -> SkillDocument:
        """获取盘后复盘默认激活的技能文档。

        优先级：外部配置了 `default_for_review: true` 且支持 `review` 模式的技能 >
        同名 `a_share_pa_sop` 技能 > 内置默认 A 股 PA SOP。
        """
        discovered = self._scan_entries()
        for entry, _ in discovered.values():
            if entry.source == "external" and entry.default_for_review and "review" in entry.modes:
                return self.load_skill(entry.name)
        if DEFAULT_A_SHARE_PA_SOP_NAME in discovered:
            return self.load_skill(DEFAULT_A_SHARE_PA_SOP_NAME)
        return _builtin_default_skill()

    def match_skill(self, text: str, *, mode: str | None = None) -> SkillDocument | None:
        """根据用户输入文本（如“用威科夫看 000001”）匹配最佳技能并按需加载其正文。

        采用四档确定性打分，优先响应显式切换口令，再退化为正文子串命中：
        - `1000 + len(name)`：显式“用/按/切换到 <技能名>”；
        - `900 + len(trigger)`：显式“用/按/切换到 <触发词>”；
        - `500 + len(name)`：文本中直接包含技能名；
        - `400 + len(trigger)`：文本中直接包含触发词；
        同档位下以更长、更具体的匹配词优先。

        Args:
            text: 用户自然语言消息文本。
            mode: 可选模式限定（如 `"chat"` 或 `"review"`）。

        Returns:
            命中最佳技能的完整 `SkillDocument`；未命中任何技能时返回 `None`。
        """
        query = (text or "").strip()
        if not query:
            return None
        query_low = query.lower()
        entries = self.list_index(mode=mode)
        if not entries:
            return None

        # 提取所有显式切换短语（如“用威科夫” -> “威科夫”）
        explicit_phrases = [m.group(1).strip().lower() for m in _EXPLICIT_USE_RE.finditer(query)]

        best_score = -1
        best_name: str | None = None

        for entry in entries:
            score = -1
            name_low = entry.name.lower()
            # 1. 显式“用<skill/trigger>”指令享有最高权重，允许用户在对话中强制切换分析流派
            for phrase in explicit_phrases:
                if phrase == name_low or name_low in phrase:
                    score = max(score, 1000 + len(name_low))
                for trig in entry.triggers:
                    t_low = trig.lower()
                    if phrase == t_low or t_low in phrase:
                        score = max(score, 900 + len(t_low))

            # 2. 次优匹配：全句任意位置直接命中技能名或触发词子串
            if name_low in query_low:
                score = max(score, 500 + len(name_low))
            for trig in entry.triggers:
                t_low = trig.lower()
                if t_low and t_low in query_low:
                    score = max(score, 400 + len(t_low))

            if score > best_score:
                best_score = score
                best_name = entry.name

        if best_name is None or best_score < 0:
            return None
        return self.load_skill(best_name)
