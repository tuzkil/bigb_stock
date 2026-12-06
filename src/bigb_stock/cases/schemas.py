"""个人复盘案例知识库结构化模板（``v1``）与入库校验模块。

所属层级：``cases`` 领域模型与校验层。
架构意图：
- 通过版本化 JSON Schema（``CASE_CONTENT_SCHEMAS``）约束 ``structured_content`` JSONB 字段的必填与可选栏位；
- 当未来交易体系演进需要调整复盘模板栏位时，只需新增 ``v2`` Schema 定义并升级 ``template_version``，
  无需对 PostgreSQL 生产库执行 DDL 表结构变更，且保持对历史 ``v1`` 案例的完全向后兼容。
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

# 当前默认启用的复盘案例模板版本
DEFAULT_TEMPLATE_VERSION = "v1"
_DATE_YMD_RE = re.compile(r"^\d{8}$")

# 案例交易结果标签白名单：盈利 / 亏损 / 保本 / 踏空 / 观察样本 / 其他
VALID_OUTCOME_TAGS: frozenset[str] = frozenset(
    {"win", "loss", "breakeven", "miss", "watchlist", "other"}
)

# 可扩展的固定格式案例模板 JSON Schema（后续用户敲定细化栏位时只需升级版本号，零改 PG 表结构）
CASE_CONTENT_SCHEMAS: dict[str, dict[str, Any]] = {
    "v1": {
        "type": "object",
        "required": ["setup_summary", "entry_logic", "risk_control"],
        "properties": {
            "market_context": {"type": "string", "description": "大盘环境与情绪周期"},
            "setup_summary": {"type": "string", "description": "形态结构与量价关键特征"},
            "entry_logic": {"type": "string", "description": "入场触发条件与信号 K 线"},
            "risk_control": {"type": "string", "description": "止损位、失效条件与仓位纪律"},
            "lesson": {"type": "string", "description": "复盘总结与可复用规律"},
            "extra": {"type": "object", "description": "未来自定义扩展栏位"},
        },
        "additionalProperties": True,
    }
}


def validate_date_ymd(value: str, field_name: str) -> str:
    """清洗并校验日期字段，兼容 ``YYYY-MM-DD`` 输入，统一返回 8 位 ``YYYYMMDD`` 字符串。

    若格式不满足 8 位数字则抛出 ``ValueError``。
    """
    cleaned = str(value or "").strip().replace("-", "")
    if not _DATE_YMD_RE.match(cleaned):
        raise ValueError(f"{field_name} must be 8-digit YYYYMMDD, got {value!r}")
    return cleaned


def validate_structured_content(
    content: Mapping[str, Any],
    *,
    template_version: str = DEFAULT_TEMPLATE_VERSION,
) -> dict[str, Any]:
    """按 ``template_version`` 校验并规范化案例结构化内容（拒绝缺核心栏位或非字符串脏数据）。

    校验规则（以 ``v1`` 为例）：
    1. ``required`` 栏位（``setup_summary``、``entry_logic``、``risk_control``）必须为非空字符串；
    2. 声明在 ``properties`` 中的可选字符串栏位缺失时自动补 ``""``，对象栏位缺失时补 ``{}``，类型不符直接报错；
    3. 遵循 ``additionalProperties=True``，无损透传用户或前端附加的自定义扩展键值对。
    """
    ver = str(template_version or DEFAULT_TEMPLATE_VERSION).strip()
    schema = CASE_CONTENT_SCHEMAS.get(ver)
    if schema is None:
        raise ValueError(
            f"unsupported case template_version {ver!r}; supported={sorted(CASE_CONTENT_SCHEMAS)}"
        )
    if not isinstance(content, Mapping):
        raise ValueError("structured_content must be a JSON object")

    props: dict[str, dict[str, Any]] = schema["properties"]
    required: list[str] = schema["required"]
    out: dict[str, Any] = {}

    # 1. 强校验必填核心复盘栏位，防止写入空洞无意义的案例记录
    for key in required:
        val = content.get(key)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"structured_content[{key!r}] is required and must be a non-empty string")
        out[key] = val.strip()

    # 2. 规范化已声明的可选栏位类型并填充默认值
    for key, spec in props.items():
        if key in out:
            continue
        raw_val = content.get(key)
        if spec["type"] == "string":
            if raw_val is None:
                out[key] = ""
            elif not isinstance(raw_val, str):
                raise ValueError(f"structured_content[{key!r}] must be a string")
            else:
                out[key] = raw_val.strip()
        elif spec["type"] == "object":
            if raw_val is None:
                out[key] = {}
            elif not isinstance(raw_val, Mapping):
                raise ValueError(f"structured_content[{key!r}] must be an object")
            else:
                out[key] = dict(raw_val)

    # 3. 透传额外扩展字段（与 JSON Schema additionalProperties=True 一致）
    for key, val in content.items():
        if key not in out:
            out[str(key)] = val

    return out


def get_case_template_schema(template_version: str = DEFAULT_TEMPLATE_VERSION) -> dict[str, Any]:
    """返回指定版本案例模板 JSON Schema 的浅拷贝（供 Web 表单渲染与 API 元数据查询）。"""
    ver = str(template_version or DEFAULT_TEMPLATE_VERSION).strip()
    if ver not in CASE_CONTENT_SCHEMAS:
        raise KeyError(f"unknown template_version: {ver!r}")
    return dict(CASE_CONTENT_SCHEMAS[ver])
