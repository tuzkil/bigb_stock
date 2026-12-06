"""个人经典复盘案例知识库（cases）包入口。

对外统一导出：
- ``schemas``: 版本化案例结构化模板规范（默认 ``v1``）及日期/内容校验器；
- ``service``: 案例 CRUD 服务（``CaseService``）、确定性客观特征与图表快照冻结、
  跨股归一化特征相似度匹配及原值对比表构造器。
"""

from __future__ import annotations

# 案例模板 v1 Schema 与字段校验工具
from bigb_stock.cases.schemas import (
    CASE_CONTENT_SCHEMAS,
    DEFAULT_TEMPLATE_VERSION,
    VALID_OUTCOME_TAGS,
    get_case_template_schema,
    validate_date_ymd,
    validate_structured_content,
)

# 案例知识库核心服务、冻结快照提取与确定性对比引擎
from bigb_stock.cases.service import (
    CaseService,
    build_case_comparison,
    compute_feature_similarity,
    extract_feature_snapshot,
)

__all__ = [
    "CASE_CONTENT_SCHEMAS",
    "DEFAULT_TEMPLATE_VERSION",
    "VALID_OUTCOME_TAGS",
    "CaseService",
    "build_case_comparison",
    "compute_feature_similarity",
    "extract_feature_snapshot",
    "get_case_template_schema",
    "validate_date_ymd",
    "validate_structured_content",
]
