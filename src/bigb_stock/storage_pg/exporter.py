"""手动自选盯盘配置校验与 ``workspace/manual_watch.json`` 原子导出模块。

所属层级：第三层（PostgreSQL 业务库）向盘中轻量盯盘容器（``bigb-monitor``）输出快照的桥接层。
核心设计约束：
1. 双层前置校验：在覆盖磁盘文件前对全部已启用标的执行代码标准化、数据库字段约束及交易价格拓扑顺序检查，
   任一标的异常即整体中止（Fail-Fast），避免错误配置污染线上盯盘快照；
2. 原子写盘保护：在目标目录内创建临时文件写完后通过 ``os.replace`` 原子替换，防止盘中轮询读到半写入 JSON。
"""

from __future__ import annotations

import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from bigb_stock.core.contracts import SCHEMA_VERSION
from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.storage_pg.repo import (
    BigBRepository,
    WatchItemRecord,
    validate_watch_item_fields,
)


def validate_watch_item_for_export(item: WatchItemRecord) -> list[str]:
    """在导出 ``workspace/manual_watch.json`` 前校验单条已启用的自选监控记录。

    不直接抛出异常，而是收集该标的全部校验错误消息列表返回，便于上层一次汇总全部问题。

    Args:
        item: 待导出的自选监控记录（通常来自 ``list_watch_items(enabled_only=True)``）。

    Returns:
        错误描述字符串列表；若列表为空则表示该标的通过全部导出闸门校验。
    """
    errors: list[str] = []
    # 第一层校验：确认 (code, exchange) 联合键符合 A 股统一证券标识规范
    try:
        SymbolNormalizer.normalize(item.code, exchange=item.exchange)
    except ValueError as exc:
        errors.append(f"invalid symbol {item.full_code}: {exc}")

    # 第二层校验：复用与 PostgreSQL CHECK 约束镜像对齐的基础字段合法性检查
    try:
        validate_watch_item_fields(
            source=item.source,
            buy_zone_low=item.buy_zone_low,
            buy_zone_high=item.buy_zone_high,
            breakout_price=item.breakout_price,
            stop_loss_price=item.stop_loss_price,
            open_min_pct=item.open_min_pct,
            open_max_pct=item.open_max_pct,
            min_intraday_vol_ratio=item.min_intraday_vol_ratio,
        )
    except ValueError as exc:
        errors.append(f"{item.full_code}: {exc}")

    # 第三层校验：检查交易关键价位的业务拓扑顺序（止损价 < 买入区下沿 <= 买入区上沿 < 突破价），
    # 防止盘中盯盘引擎出现止损线高于买入区或突破价的倒挂触发逻辑
    if (
        item.stop_loss_price is not None
        and item.buy_zone_low is not None
        and item.stop_loss_price >= item.buy_zone_low
    ):
        errors.append(
            f"{item.full_code}: stop_loss_price ({item.stop_loss_price}) must be < buy_zone_low ({item.buy_zone_low})"
        )
    if (
        item.stop_loss_price is not None
        and item.breakout_price is not None
        and item.stop_loss_price >= item.breakout_price
    ):
        errors.append(
            f"{item.full_code}: stop_loss_price ({item.stop_loss_price}) must be < breakout_price ({item.breakout_price})"
        )
    if (
        item.buy_zone_high is not None
        and item.breakout_price is not None
        and item.buy_zone_high >= item.breakout_price
    ):
        errors.append(
            f"{item.full_code}: buy_zone_high ({item.buy_zone_high}) must be < breakout_price ({item.breakout_price})"
        )
    return errors


def export_manual_watch_json(
    repo: BigBRepository,
    output_path: str | Path,
) -> dict[str, Any]:
    """校验全部已启用自选标的并原子写入 ``workspace/manual_watch.json``。

    Args:
        repo: 业务仓储实例（兼容 PostgreSQL 与内存双后端）。
        output_path: 目标 JSON 文件路径（父目录不存在时自动创建）。

    Returns:
        导出摘要字典，包含目标路径 ``path``、导出条数 ``count`` 与 UTC 时间戳 ``exported_at``。

    Raises:
        ValueError: 任一已启用标的未通过导出校验时抛出，且不会改动现有目标文件。
    """
    enabled_items = repo.list_watch_items(enabled_only=True)
    # 先全量收集所有启用标的的校验错误；任一不合规即中止导出，保护磁盘上的旧版有效配置
    all_errors: list[str] = []
    for item in enabled_items:
        all_errors.extend(validate_watch_item_for_export(item))
    if all_errors:
        raise ValueError("manual_watch export aborted due to validation errors: " + "; ".join(all_errors))

    # 组装面向盘中盯盘容器的扁平化 JSON 契约（未设定的可选价位统一归一化为 0.0 表示未启用该触发线）
    exported_at = datetime.now(UTC).isoformat()
    serialized: list[dict[str, Any]] = []
    for item in enabled_items:
        serialized.append(
            {
                "symbol": item.full_code,
                "code": item.code,
                "exchange": item.exchange,
                "market": "CN_A",
                "name": item.name,
                "group_name": item.group_name,
                "enabled": True,
                "buy_zone_low": float(item.buy_zone_low or 0.0),
                "buy_zone_high": float(item.buy_zone_high or 0.0),
                "breakout_price": float(item.breakout_price or 0.0),
                "stop_loss_price": float(item.stop_loss_price or 0.0),
                "open_min_pct": float(item.open_min_pct),
                "open_max_pct": float(item.open_max_pct),
                "min_intraday_vol_ratio": float(item.min_intraday_vol_ratio),
                "require_above_vwap": bool(item.require_above_vwap),
                "note": item.user_note,
            }
        )

    payload = {
        "schema_version": SCHEMA_VERSION,
        "exported_at": exported_at,
        "count": len(serialized),
        "items": serialized,
    }

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    # 临时文件必须创建在与目标文件相同的目录下，以确保 os.replace 在同一文件系统内具备原子性；
    # 若写盘或替换过程发生异常，及时清理残留临时文件避免垃圾文件堆积
    fd, tmp_name = tempfile.mkstemp(prefix=".manual_watch.", suffix=".tmp", dir=str(out.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
        os.replace(tmp_name, out)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise

    return {
        "path": str(out),
        "count": len(serialized),
        "exported_at": exported_at,
    }
