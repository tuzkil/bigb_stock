"""数据集插件多来源自动发现与路由注册表模块（bigb_stock.plugins.registry）。

所属层级：扩展插件基础设施层。
核心职责：
- **三路热插拔发现**：依次发现内置包 ``bigb_stock.plugins.builtin``、外部运行目录
  ``${BIGB_HOME}/plugins/*/plugin.py``（无需修改主干仓库即可挂载私有脚本）以及 Python 打包
  ``entry_points(group="bigb_stock.plugins")``；
- **故障沙箱隔离**：任意单个插件模块导入失败或实例化异常仅记录警告，绝不阻断其余插件加载；
- **配置驱动裁剪**：根据 ``sources.toml`` 中的 ``[plugins.<plugin_id>]`` 配置控制启停开关
  （``enabled``）及启用的数据集白名单（``datasets``），并支持外部目录按同 ``plugin_id`` 覆盖内置插件。
"""

from __future__ import annotations

import importlib
import importlib.metadata
import importlib.util
import pkgutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from loguru import logger

from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.plugins.contracts import DatasetPlugin, DatasetSpec

PluginOrigin = Literal["builtin", "external", "entrypoint", "manual"]
ENTRY_POINT_GROUP = "bigb_stock.plugins"


@dataclass(frozen=True, slots=True)
class PluginRecord:
    """已发现插件的注册元数据快照。

    字段说明:
        plugin_id: 插件全局唯一标识。
        version: 插件语义版本号。
        origin: 发现来源（``builtin`` / ``external`` / ``entrypoint`` / ``manual``）。
        enabled: 结合配置解析后的最终启用状态。
        datasets: 经 ``sources.toml`` 白名单过滤后的有效数据集契约元组。
        plugin: 满足 ``DatasetPlugin`` 协议的插件实例引用。
        config: 合并后的插件运行时配置字典。
    """

    plugin_id: str
    version: str
    origin: PluginOrigin
    enabled: bool
    datasets: tuple[DatasetSpec, ...]
    plugin: DatasetPlugin
    config: dict[str, Any] = field(default_factory=dict)

    def to_dict(self, *, include_health: bool = False) -> dict[str, Any]:
        """序列化插件注册信息；``include_health=True`` 时容错采集插件健康检查结果。"""
        out: dict[str, Any] = {
            "plugin_id": self.plugin_id,
            "version": self.version,
            "origin": self.origin,
            "enabled": self.enabled,
            "datasets": [d.to_dict() for d in self.datasets],
        }
        if include_health:
            try:
                out["health"] = dict(self.plugin.health_check())
            except Exception as exc:
                out["health"] = {"ok": False, "error": str(exc)}
        return out


def _instantiate_from_module(mod: Any, plugin_cfg_lookup: dict[str, dict[str, Any]]) -> DatasetPlugin | None:
    """从插件模块中按三级约定解析 ``DatasetPlugin`` 实例。

    探测优先级：
    1. 工厂函数 ``create_plugin(cfg)``（推荐方式，可注入 ``sources.toml`` 对应插件配置）；
    2. 模块级单例对象 ``PLUGIN`` 或 ``plugin``；
    3. 插件类引用 ``PLUGIN_CLASS``（先尝试解包 ``**cfg`` 构造，签名不匹配时退回无参构造）。
    若模块未暴露任何符合 ``DatasetPlugin`` 协议的对象（如非数据集工具子包），安静返回 ``None``。
    """
    factory = getattr(mod, "create_plugin", None)
    if callable(factory):
        pid_hint = str(getattr(mod, "PLUGIN_ID", "") or "")
        cfg = dict(plugin_cfg_lookup.get(pid_hint, {}))
        inst = factory(cfg)
        if isinstance(inst, DatasetPlugin):
            return inst
        return None

    direct = getattr(mod, "PLUGIN", None) or getattr(mod, "plugin", None)
    if direct is not None and isinstance(direct, DatasetPlugin):
        return direct

    cls_obj = getattr(mod, "PLUGIN_CLASS", None)
    if isinstance(cls_obj, type):
        pid_hint = str(getattr(cls_obj, "plugin_id", "") or "")
        cfg = dict(plugin_cfg_lookup.get(pid_hint, {}))
        try:
            inst = cls_obj(**cfg) if cfg else cls_obj()
        except TypeError:
            inst = cls_obj()
        if isinstance(inst, DatasetPlugin):
            return inst
    return None


class PluginRegistry:
    """DatasetPlugin 自动发现与路由注册表（支持内置插件、外部热插拔目录与 ``entry_points``）。"""

    def __init__(self, *, plugins_config: dict[str, dict[str, Any]] | None = None) -> None:
        """初始化注册表并拷贝规范化各插件配置映射（来自 ``sources.toml`` 的 ``[plugins.*]`` 段）。"""
        self._plugins_config: dict[str, dict[str, Any]] = {
            str(k): dict(v) for k, v in (plugins_config or {}).items() if isinstance(v, dict)
        }
        self._records: dict[str, PluginRecord] = {}

    def _resolve_enabled(self, plugin_id: str, explicit: bool | None) -> bool:
        """解析插件最终启用状态：显式参数 > 配置文件 ``enabled`` 字段 > 默认 ``True``。"""
        if explicit is not None:
            return bool(explicit)
        cfg = self._plugins_config.get(plugin_id)
        if cfg is None:
            return True
        return bool(cfg.get("enabled", True))

    def _filter_datasets(self, plugin_id: str, datasets: tuple[DatasetSpec, ...]) -> tuple[DatasetSpec, ...]:
        """若配置指定了 ``datasets`` 白名单，仅保留名单内数据集契约；未配置时全量保留。"""
        cfg = self._plugins_config.get(plugin_id) or {}
        allowed = cfg.get("datasets")
        if not allowed:
            return tuple(datasets)
        allowed_set = {str(x) for x in allowed}
        return tuple(d for d in datasets if d.name in allowed_set)

    def register(
        self,
        plugin: DatasetPlugin,
        *,
        origin: PluginOrigin = "manual",
        enabled: bool | None = None,
        config: dict[str, Any] | None = None,
    ) -> PluginRecord:
        """校验协议并登记插件实例；若同一 ``plugin_id`` 重复注册则以新注册记录覆盖旧记录。

        异常:
            TypeError: 传入对象未满足 ``DatasetPlugin`` 运行时协议。
            ValueError: ``plugin_id`` 为空字符串。
        """
        if not isinstance(plugin, DatasetPlugin):
            raise TypeError(f"object does not satisfy DatasetPlugin protocol: {plugin!r}")
        pid = str(plugin.plugin_id).strip()
        if not pid:
            raise ValueError("plugin_id must not be empty")
        merged_cfg = dict(self._plugins_config.get(pid, {}))
        if config:
            merged_cfg.update(config)
        rec = PluginRecord(
            plugin_id=pid,
            version=str(plugin.version),
            origin=origin,
            enabled=self._resolve_enabled(pid, enabled),
            datasets=self._filter_datasets(pid, tuple(plugin.datasets)),
            plugin=plugin,
            config=merged_cfg,
        )
        self._records[pid] = rec
        return rec

    def discover_builtin(self) -> list[PluginRecord]:
        """扫描 ``bigb_stock.plugins.builtin`` 下的全部子包/子模块并注册合规内置数据集插件。"""
        discovered: list[PluginRecord] = []
        try:
            import bigb_stock.plugins.builtin as builtin_pkg
        except ImportError:
            return discovered

        for mod_info in sorted(pkgutil.iter_modules(builtin_pkg.__path__), key=lambda m: m.name):
            mod_name = f"{builtin_pkg.__name__}.{mod_info.name}"
            try:
                mod = importlib.import_module(mod_name)
                inst = _instantiate_from_module(mod, self._plugins_config)
                if inst is not None:
                    discovered.append(self.register(inst, origin="builtin"))
            except Exception as exc:
                logger.warning(f"内置插件加载失败 {mod_name}: {exc}")
        return discovered

    def discover_external_dir(self, external_dir: str | Path) -> list[PluginRecord]:
        """扫描外部热插拔插件目录（约定结构 ``<external_dir>/<name>/plugin.py``）并动态加载。

        安全与隔离约定：
        - 自动跳过以 ``_`` 或 ``.`` 开头的隐藏/禁用目录；
        - 为每个外部脚本分配独立虚拟模块名 ``bigb_stock_ext_plugin_<folder>`` 避免污染主包命名空间；
        - 单脚本语法或运行时异常仅记警告日志，不中断其他插件加载。
        """
        root = Path(external_dir).expanduser()
        if not root.exists() or not root.is_dir():
            return []

        discovered: list[PluginRecord] = []
        for plugin_py in sorted(root.glob("*/plugin.py")):
            folder_name = plugin_py.parent.name
            if folder_name.startswith(("_", ".")):
                continue
            mod_name = f"bigb_stock_ext_plugin_{folder_name}"
            try:
                spec = importlib.util.spec_from_file_location(mod_name, plugin_py)
                if spec is None or spec.loader is None:
                    continue
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                inst = _instantiate_from_module(mod, self._plugins_config)
                if inst is not None:
                    discovered.append(self.register(inst, origin="external"))
            except Exception as exc:
                logger.warning(f"外部插件加载失败 {plugin_py}: {exc}")
        return discovered

    def discover_entrypoints(self, group: str = ENTRY_POINT_GROUP) -> list[PluginRecord]:
        """通过 ``importlib.metadata.entry_points`` 发现已安装第三方 Python 分发包提供的插件。"""
        discovered: list[PluginRecord] = []
        try:
            eps = importlib.metadata.entry_points(group=group)
        except Exception as exc:
            logger.debug(f"entry_points({group}) 查询跳过: {exc}")
            return discovered

        for ep in eps:
            try:
                loaded = ep.load()
                if isinstance(loaded, DatasetPlugin):
                    inst: DatasetPlugin | None = loaded
                elif callable(loaded):
                    cfg = dict(self._plugins_config.get(ep.name, {}))
                    cand = loaded(cfg) if cfg else loaded()
                    inst = cand if isinstance(cand, DatasetPlugin) else None
                else:
                    inst = _instantiate_from_module(loaded, self._plugins_config)
                if inst is not None:
                    discovered.append(self.register(inst, origin="entrypoint"))
            except Exception as exc:
                logger.warning(f"entry_point 插件加载失败 {ep.name}: {exc}")
        return discovered

    def discover(
        self,
        *,
        external_dir: str | Path | None = None,
        include_builtin: bool = True,
        include_entrypoints: bool = True,
    ) -> list[PluginRecord]:
        """按“内置 -> 外部热插拔目录 -> entry_points”顺序执行发现（后加载者可按同 ``plugin_id`` 覆盖前者）。"""
        found: list[PluginRecord] = []
        if include_builtin:
            found.extend(self.discover_builtin())
        if external_dir is not None:
            found.extend(self.discover_external_dir(external_dir))
        if include_entrypoints:
            found.extend(self.discover_entrypoints())
        return found

    def get(self, plugin_id: str) -> DatasetPlugin:
        """按 ``plugin_id`` 获取插件实例，未注册时抛出 ``KeyError``。"""
        return self.get_record(plugin_id).plugin

    def get_record(self, plugin_id: str) -> PluginRecord:
        """按 ``plugin_id`` 获取完整 ``PluginRecord`` 元数据，未注册时抛出 ``KeyError``。"""
        if plugin_id not in self._records:
            raise KeyError(f"dataset plugin not registered: {plugin_id!r}")
        return self._records[plugin_id]

    def list_plugins(self, *, enabled_only: bool = False) -> list[PluginRecord]:
        """按 ``plugin_id`` 字典序列出所有（或仅已启用）插件记录。"""
        items = [self._records[k] for k in sorted(self._records.keys())]
        return [r for r in items if r.enabled] if enabled_only else items

    def list_datasets(self, *, enabled_only: bool = True) -> list[tuple[str, DatasetSpec]]:
        """展开列出所有（默认仅已启用）插件声明的数据集 ``(plugin_id, DatasetSpec)`` 清单。"""
        out: list[tuple[str, DatasetSpec]] = []
        for rec in self.list_plugins(enabled_only=enabled_only):
            for spec in rec.datasets:
                out.append((rec.plugin_id, spec))
        return out

    def resolve_dataset(
        self,
        dataset_name: str,
        *,
        enabled_only: bool = True,
    ) -> tuple[DatasetPlugin, DatasetSpec]:
        """按数据集名反查对应的提供者插件实例与契约；找不到时抛出 ``KeyError``。"""
        for rec in self.list_plugins(enabled_only=enabled_only):
            for spec in rec.datasets:
                if spec.name == dataset_name:
                    return rec.plugin, spec
        raise KeyError(f"no {'enabled ' if enabled_only else ''}plugin provides dataset: {dataset_name!r}")

    def status_summary(self, *, check_health: bool = False) -> list[dict[str, Any]]:
        """生成面向运维看板与 CLI 的全量插件状态摘要列表。"""
        return [rec.to_dict(include_health=check_health) for rec in self.list_plugins(enabled_only=False)]


def discover_plugins(
    cfg: AppConfig | None = None,
    src_cfg: SourcesConfig | None = None,
    *,
    external_dir: str | Path | None = None,
    include_builtin: bool = True,
    include_entrypoints: bool = True,
) -> PluginRegistry:
    """便捷工厂函数：构建并执行完整插件发现（内置 + ``${BIGB_HOME}/plugins`` + ``entry_points``）。"""
    ext = external_dir if external_dir is not None else (cfg.plugins_dir if cfg is not None else None)
    plugins_cfg = src_cfg.plugins if src_cfg is not None else {}
    reg = PluginRegistry(plugins_config=plugins_cfg)
    reg.discover(
        external_dir=ext,
        include_builtin=include_builtin,
        include_entrypoints=include_entrypoints,
    )
    return reg
