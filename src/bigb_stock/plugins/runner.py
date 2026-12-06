"""数据集插件统一沙箱入库执行器模块（bigb_stock.plugins.runner）。

所属层级：扩展插件调度与入库层（运行于 ``bigb-batch``）。
核心护栏（全部在插件外部强制收口，不信任单个插件实现自觉遵守）：
1. **核心表写保护硬闸门**：落盘前强制执行 ``validate_dataset_spec``，命中 ``RESERVED_CORE_TABLES``
   一律直接上抛 ``PermissionError``（无视 ``optional`` 与 ``fail_silently``）；
2. **日期一致性防污校验**：按日分区表若外部接口返回了非目标日的最新快照，立即拒写并报错，
   彻底杜绝回补或非交易日运行时将当日数据写脏到历史分区；
3. **统一身份对齐与零 ``ts_code`` 落盘**：个股强制规整为 ``(code, exchange, asset_type)`` 并剥离
   ``ts_code`` 等遗留字段；题材板块强制隔离为 ``(source, theme_id, namespaced_id)`` 永不混入申万 ``.SI``；
4. **主键去重与原子写入**：按 ``primary_keys`` 去重后确定性排序，原子写入 Parquet 并更新 ``MetaCatalog``；
5. **非权限异常降级隔离**：第三方数据源超时/改版在 ``optional`` 模式下仅记告警并返回失败结果，
   绝不拖垮盘后主干日更。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.ingest.storage import MetaCatalog, partition_path, write_parquet_atomic
from bigb_stock.plugins.contracts import DatasetPlugin, DatasetSpec, validate_dataset_spec
from bigb_stock.plugins.registry import PluginRegistry


@dataclass(frozen=True, slots=True)
class PluginRunResult:
    """单次插件数据集执行与落盘结果快照。

    字段说明:
        plugin_id: 执行的插件标识。
        dataset: 执行的数据集表名。
        trade_date: 本次目标交易日（快照型表可为 ``None``）。
        ok: 本次执行是否成功（空结果集视为合法成功）。
        row_count: 对齐去重后实际落盘行数。
        output_path: 落盘 Parquet 文件绝对/相对路径（空数据集或失败时为 ``None``）。
        warnings: 非致命数据清洗告警（如跳过非法代码、主键去重条数、空数据集提示）。
        error: 失败时的异常消息（成功时为 ``None``）。
    """

    plugin_id: str
    dataset: str
    trade_date: str | None
    ok: bool
    row_count: int = 0
    output_path: str | None = None
    warnings: list[str] = field(default_factory=list)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """转换为纯 JSON 兼容字典，便于 CLI 汇总展示与日志归档。"""
        return {
            "plugin_id": self.plugin_id,
            "dataset": self.dataset,
            "trade_date": self.trade_date,
            "ok": self.ok,
            "row_count": self.row_count,
            "output_path": self.output_path,
            "warnings": list(self.warnings),
            "error": self.error,
        }


def _norm_yyyymmdd(val: Any) -> str:
    """将 ``date`` / ``datetime`` 或 ``YYYY-MM-DD`` / ``YYYYMMDD`` 统一规整为 8 位数字日期串。"""
    if isinstance(val, datetime):
        return val.strftime("%Y%m%d")
    if isinstance(val, date):
        return val.strftime("%Y%m%d")
    s = str(val or "").strip().replace("-", "")
    if len(s) >= 8 and s[:8].isdigit():
        return s[:8]
    raise ValueError(f"invalid date value: {val!r}")


def _extract_stock_symbol(row: dict[str, Any], *, plugin_id: str):
    """按多级候选字段提取并标准化个股联合标识 ``(code, exchange)``。

    提取优先级：
    1. 已拆分的 ``(code, exchange)``；
    2. 东财/通达信风格 ``market_num + code``；
    3. 常见单字段别名 ``ts_code`` / ``stock_code`` / ``symbol`` / ``code``。
    """
    if row.get("code") and row.get("exchange"):
        return SymbolNormalizer.normalize(
            str(row["code"]),
            exchange=str(row["exchange"]),
            asset_type="stock",
            source=plugin_id,
        )
    mkt_num = row.get("market_num")
    raw_code = str(row.get("code") or "").strip()
    if raw_code and mkt_num is not None and str(mkt_num).isdigit():
        return SymbolNormalizer.normalize(f"{int(mkt_num)}.{raw_code}", asset_type="stock", source=plugin_id)

    for key in ("ts_code", "stock_code", "symbol", "code"):
        val = row.get(key)
        if val is not None and str(val).strip():
            return SymbolNormalizer.normalize(str(val).strip(), asset_type="stock", source=plugin_id)
    raise ValueError(f"missing stock symbol in row: {row!r}")


def _align_rows(
    plugin_id: str,
    spec: DatasetSpec,
    raw_rows: list[dict[str, Any]],
    *,
    expected_td: str | None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """对插件原始行集执行三段式清洗：日期防污校验 -> 作用域身份对齐 -> 主键排序去重。

    返回:
        二元组 ``(aligned_rows, warnings)``。
    """
    warnings: list[str] = []
    aligned: list[dict[str, Any]] = []
    dropped_invalid = 0

    for raw in raw_rows:
        rec = dict(raw)

        # 1. 日期一致性防污校验：拒绝把其他交易日数据误写进历史分区
        raw_row_date = rec.get("actual_date") or rec.get("trade_date") or rec.get("date")
        if spec.partition_by == "date":
            if raw_row_date not in (None, ""):
                norm_rd = _norm_yyyymmdd(raw_row_date)
                if expected_td is not None and norm_rd != expected_td:
                    raise ValueError(
                        f"date consistency check failed for {plugin_id}.{spec.name}: "
                        f"expected trade_date={expected_td}, got {norm_rd}"
                    )
                rec["trade_date"] = norm_rd
            elif expected_td is not None:
                rec["trade_date"] = expected_td
            else:
                raise ValueError(f"missing trade_date for date-partitioned dataset {spec.name!r}")
        elif raw_row_date not in (None, ""):
            rec["trade_date"] = _norm_yyyymmdd(raw_row_date)

        # 清理日期别名字段，确保 Parquet 仅保留规范列名 trade_date
        rec.pop("actual_date", None)
        rec.pop("date", None)

        # 2. 按 scope 强制身份对齐（stock 对齐联合主键，sector 隔离第三方题材命名空间）
        if spec.scope == "stock":
            try:
                sym = _extract_stock_symbol(rec, plugin_id=plugin_id)
            except ValueError:
                dropped_invalid += 1
                continue
            rec["code"] = sym.code
            rec["exchange"] = sym.exchange
            rec["asset_type"] = sym.asset_type
            # 严禁 Parquet 行情湖存储 ts_code 或非标代码列
            for legacy_k in ("ts_code", "stock_code", "symbol", "market_num"):
                rec.pop(legacy_k, None)
        elif spec.scope == "sector":
            src_val = str(rec.get("source") or plugin_id).strip()
            tid_val = str(rec.get("theme_id") or rec.get("sector_id") or rec.get("code") or "").strip()
            tname = str(rec.get("theme_name") or rec.get("name") or "").strip()
            if not tid_val:
                dropped_invalid += 1
                continue
            theme = SymbolNormalizer.normalize_theme(src_val, tid_val, name=tname)
            rec["source"] = theme.source
            rec["theme_id"] = theme.theme_id
            rec["namespaced_id"] = theme.namespaced_id
            if tname and not rec.get("theme_name"):
                rec["theme_name"] = theme.name
            # 若携带龙头个股字段则同步对齐 (leader_code, leader_exchange)，非法龙头代码置空不弃行
            raw_leader = str(rec.get("leader_code") or "").strip()
            if raw_leader:
                try:
                    raw_l_exch = rec.get("leader_exchange")
                    if raw_l_exch:
                        lsym = SymbolNormalizer.normalize(raw_leader, exchange=str(raw_l_exch), asset_type="stock")
                    else:
                        lsym = SymbolNormalizer.normalize(raw_leader, asset_type="stock")
                    rec["leader_code"] = lsym.code
                    rec["leader_exchange"] = lsym.exchange
                except ValueError:
                    rec["leader_code"] = None
                    rec["leader_exchange"] = None
            for forbidden_k in ("ts_code", "sector_id"):
                rec.pop(forbidden_k, None)
        else:
            rec.pop("ts_code", None)

        rec.setdefault("source", plugin_id)
        # 兜底断言：确保任何路径都不可能泄漏 ts_code 到行情湖
        if "ts_code" in rec:
            raise AssertionError(f"ts_code leaked in plugin output {plugin_id}.{spec.name}")
        aligned.append(rec)

    if dropped_invalid > 0:
        warnings.append(f"{spec.name}: skipped {dropped_invalid} rows with invalid symbol/theme_id")

    # 3. 主键去重（保留最后一条）并按主键字典序确定性排序，保证重跑产出完全幂等
    if spec.primary_keys and aligned:
        dedup: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in aligned:
            pk = tuple(row.get(k) for k in spec.primary_keys)
            dedup[pk] = row
        dup_cnt = len(aligned) - len(dedup)
        if dup_cnt > 0:
            warnings.append(f"{spec.name}: deduplicated {dup_cnt} duplicate rows on {spec.primary_keys}")
        aligned = [dedup[k] for k in sorted(dedup.keys(), key=lambda tup: tuple("" if x is None else str(x) for x in tup))]

    return aligned, warnings


class PluginRunner:
    """DatasetPlugin 统一入库执行器（核心表写保护 + 符号对齐 + 日期校验 + 原子落盘 + catalog 登记）。"""

    def __init__(
        self,
        raw_dir: str | Path,
        catalog_db_path: str | Path | None = None,
        *,
        registry: PluginRegistry | None = None,
    ) -> None:
        """初始化插件执行器。

        参数:
            raw_dir: 第一层行情湖 Parquet 根目录（通常为 ``${BIGB_HOME}/data/raw``）。
            catalog_db_path: 可选 DuckDB 元数据目录库路径（落盘成功后更新最后同步交易日水位）。
            registry: 可选插件注册表，支持按字符串 ``plugin_id`` 解析或批量调度全部已启用插件。
        """
        self.raw_dir = Path(raw_dir)
        self.catalog_db_path = Path(catalog_db_path) if catalog_db_path else None
        self.registry = registry

    def _resolve_plugin(self, plugin: DatasetPlugin | str) -> DatasetPlugin:
        """将插件对象或字符串 ``plugin_id`` 统一解析为 ``DatasetPlugin`` 实例。"""
        if isinstance(plugin, str):
            if self.registry is None:
                raise RuntimeError(f"cannot resolve plugin_id {plugin!r} without a PluginRegistry")
            return self.registry.get(plugin)
        return plugin

    def run_dataset(
        self,
        plugin: DatasetPlugin | str,
        dataset: str,
        *,
        trade_date: str | None = None,
        fail_silently: bool | None = None,
        **kwargs: Any,
    ) -> PluginRunResult:
        """拉取、校验、对齐并原子落盘单个插件数据集。

        参数:
            plugin: 插件实例或已注册的 ``plugin_id``。
            dataset: 目标数据集名称（必须在该插件声明的 ``datasets`` 中）。
            trade_date: 目标交易日；按日分区表未传时默认取今日。
            fail_silently: 失败时是否静默降级为失败结果；默认继承 ``spec.optional``。
            **kwargs: 透传给插件 ``fetch()`` 的附加参数。

        异常:
            KeyError: 插件未声明指定数据集。
            PermissionError: 数据集名命中 ``RESERVED_CORE_TABLES``（永不被静默吞掉）。
        """
        inst = self._resolve_plugin(plugin)
        pid = str(inst.plugin_id)
        spec = next((d for d in inst.datasets if d.name == dataset), None)
        if spec is None:
            raise KeyError(f"plugin {pid!r} does not declare dataset {dataset!r}")

        # 核心表写保护红线：无论 optional / fail_silently 与否，均硬抛出 PermissionError！
        validate_dataset_spec(spec, plugin_id=pid)

        td = (
            _norm_yyyymmdd(trade_date)
            if trade_date is not None
            else (date.today().strftime("%Y%m%d") if spec.partition_by == "date" else None)
        )
        silent = spec.optional if fail_silently is None else bool(fail_silently)

        try:
            raw_rows = list(inst.fetch(dataset, trade_date=td, **kwargs))
            aligned_rows, warnings = _align_rows(pid, spec, raw_rows, expected_td=td)
            # 空数据集不创建空 Parquet 文件，避免下游 DuckDB 读盘遇到零 Schema 文件报错
            if not aligned_rows:
                warnings.append(f"{spec.name}: empty dataset returned")
                return PluginRunResult(
                    plugin_id=pid,
                    dataset=spec.name,
                    trade_date=td,
                    ok=True,
                    row_count=0,
                    output_path=None,
                    warnings=warnings,
                )

            if spec.partition_by == "date":
                assert td is not None
                out_path = partition_path(self.raw_dir, spec.name, td)
            else:
                out_path = self.raw_dir / spec.name / "data.parquet"

            write_parquet_atomic(out_path, aligned_rows)
            if self.catalog_db_path is not None and td is not None:
                with MetaCatalog(self.catalog_db_path) as meta:
                    meta.update_last_date(spec.name, td, source=f"plugin:{pid}")

            return PluginRunResult(
                plugin_id=pid,
                dataset=spec.name,
                trade_date=td,
                ok=True,
                row_count=len(aligned_rows),
                output_path=str(out_path),
                warnings=warnings,
            )
        except PermissionError:
            # 权限违例永不降级，确保架构守卫绝对生效
            raise
        except Exception as exc:
            logger.warning(f"插件 {pid}.{spec.name} 执行失败: {exc}")
            if not silent:
                raise
            return PluginRunResult(
                plugin_id=pid,
                dataset=spec.name,
                trade_date=td,
                ok=False,
                row_count=0,
                output_path=None,
                error=str(exc),
            )

    def run_plugin(
        self,
        plugin: DatasetPlugin | str,
        *,
        datasets: Sequence[str] | None = None,
        trade_date: str | None = None,
        fail_silently: bool | None = None,
        **kwargs: Any,
    ) -> list[PluginRunResult]:
        """顺序执行单个插件下的指定数据集（未指定时优先遵循注册表配置白名单）。"""
        inst = self._resolve_plugin(plugin)
        if datasets is not None:
            target_names = list(datasets)
        elif self.registry is not None and inst.plugin_id in {r.plugin_id for r in self.registry.list_plugins()}:
            # 从注册表读取经过 sources.toml 白名单过滤后的数据集列表
            rec = self.registry.get_record(inst.plugin_id)
            target_names = [d.name for d in rec.datasets]
        else:
            target_names = [d.name for d in inst.datasets]

        return [
            self.run_dataset(
                inst,
                ds_name,
                trade_date=trade_date,
                fail_silently=fail_silently,
                **kwargs,
            )
            for ds_name in target_names
        ]

    def run_all_enabled(
        self,
        *,
        trade_date: str | None = None,
        schedule: str | None = "post_market",
        **kwargs: Any,
    ) -> list[PluginRunResult]:
        """批量调度注册表中所有已启用插件在目标调度窗口（默认 ``post_market``）下的数据集。"""
        if self.registry is None:
            raise RuntimeError("run_all_enabled requires a PluginRegistry")
        results: list[PluginRunResult] = []
        for rec in self.registry.list_plugins(enabled_only=True):
            ds_names = [
                d.name for d in rec.datasets if schedule is None or d.schedule == schedule
            ]
            if ds_names:
                results.extend(
                    self.run_plugin(rec.plugin, datasets=ds_names, trade_date=trade_date, **kwargs)
                )
        return results
