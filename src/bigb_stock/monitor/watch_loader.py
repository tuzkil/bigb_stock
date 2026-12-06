"""交易计划与人工自选热重载加载器模块（bigb_stock.monitor.watch_loader）。

所属层级：盘中实时监控层（``bigb-monitor``，严格零重依赖）。
核心职责：
- 合并加载盘后批处理产出的 ``workspace/trade_plans/YYYYMMDD.json`` 与 PostgreSQL 导出的
  ``workspace/manual_watch.json``（人工盯盘与同花顺自选统一汇聚文件）；
- 基于文件 ``mtime`` 变化实现零重启热重载，用户在 Web/微信修改自选价位后秒级生效；
- 解决常驻容器“跨午夜不切换计划文件”的经典运维缺陷：自动按当日 ``YYYYMMDD`` 动态定位新交易日计划。
"""

from __future__ import annotations

import json
from pathlib import Path

from loguru import logger

from bigb_stock.core.contracts import ManualWatchItem, TradePlan
from bigb_stock.markets import CNAStockMarket


class WatchLoader:
    """合并加载 AI 生成的 trade_plans/YYYYMMDD.json 与人工随时增减的 manual_watch.json。

    支持：
    - 基于文件 mtime 的 30 秒级热重载，不重启 bigb-monitor 秒级生效；
    - 跨午夜自动解析并切换至当日 trade_plans/YYYYMMDD.json（防止常驻进程停留在启动日旧计划）。
    """

    def __init__(
        self,
        plans_path: str | Path | None = None,
        manual_watch_path: str | Path = "workspace/manual_watch.json",
        *,
        plans_dir: str | Path | None = None,
    ) -> None:
        """初始化热加载器并确定交易日计划文件的路径解析模式。

        参数:
            plans_path: 可选，指定单个交易计划文件路径（如 ``trade_plans/20260401.json``）或计划目录。
            manual_watch_path: 人工自选导出文件 ``manual_watch.json`` 的路径。
            plans_dir: 可选，显式指定计划目录；提供时始终启用动态按日解析模式。

        异常:
            ValueError: ``plans_path`` 与 ``plans_dir`` 同时为空时抛出。
        """
        # 路径模式分流：
        # 1) 显式传入 plans_dir -> 强制动态按日目录模式（跨午夜必切 {plans_dir}/{YYYYMMDD}.json）
        # 2) 仅传入 plans_path 且本身是目录 -> 等同动态目录模式
        # 3) 仅传入单个文件 -> 若文件名形如 YYYYMMDD.json，仍记住其父目录以便跨日自动切换
        if plans_dir is not None:
            self.plans_dir: Path | None = Path(plans_dir)
            self.plans_path: Path = Path(plans_path) if plans_path is not None else self.plans_dir
            self._dynamic_dir_mode = True
            self._explicit_plans_path: Path | None = Path(plans_path) if plans_path is not None else None
        elif plans_path is not None:
            p = Path(plans_path)
            if p.exists() and p.is_dir():
                self.plans_dir = p
                self.plans_path = p
                self._dynamic_dir_mode = True
                self._explicit_plans_path = None
            else:
                self.plans_dir = p.parent if self._is_dated_plan_file(p) else None
                self.plans_path = p
                self._dynamic_dir_mode = False
                self._explicit_plans_path = p
        else:
            raise ValueError("either plans_path or plans_dir must be provided")

        self.manual_watch_path = Path(manual_watch_path)
        self._active_plan_date: str | None = None
        self._mtimes: dict[Path, float] = {}
        self._cached_plans: dict[str, TradePlan] = {}
        self._market = CNAStockMarket()

    @staticmethod
    def _is_dated_plan_file(p: Path) -> bool:
        """判断路径文件名是否符合 ``YYYYMMDD.json`` 日期命名规范。"""
        return p.suffix == ".json" and len(p.stem) == 8 and p.stem.isdigit()

    @staticmethod
    def _clean_date(plan_date: str) -> str:
        """将任意 ``YYYY-MM-DD`` / ``YYYYMMDD`` 日期串规整为 8 位紧凑日期。"""
        return plan_date.strip().replace("-", "")[:8]

    def resolve_plans_path(self, plan_date: str) -> Path:
        """根据目标交易日解析实际应读取的交易计划文件路径。

        规则说明：
        - 动态目录模式下直接指向 ``plans_dir / "{YYYYMMDD}.json"``；
        - 单文件兼容模式下，若对应日期文件已生成或已发生跨日切换，则自动切换至新日期文件；
        - 其余非按日命名的固定文件（如单元测试 fixture）保持原路径不变。
        """
        td = self._clean_date(plan_date)
        if self._dynamic_dir_mode and self.plans_dir is not None:
            return self.plans_dir / f"{td}.json"
        if self.plans_dir is not None and self._explicit_plans_path is not None:
            candidate = self.plans_dir / f"{td}.json"
            if candidate.exists() or (self._active_plan_date is not None and td != self._active_plan_date):
                return candidate
        return self.plans_path

    def _file_mtime(self, p: Path) -> float:
        """安全获取文件修改时间戳，文件不存在或非普通文件时返回 ``-1.0``。"""
        return p.stat().st_mtime if p.exists() and p.is_file() else -1.0

    def has_changed(self, plan_date: str | None = None) -> bool:
        """检测计划文件路径是否跨日变化，或计划/人工自选文件 ``mtime`` 是否更新。"""
        target_plans = self.resolve_plans_path(plan_date) if plan_date else self.plans_path
        if target_plans != self.plans_path:
            return True
        for p in (target_plans, self.manual_watch_path):
            # 未缓存过的路径默认哨兵值 -2.0，确保即使文件不存在(-1.0)也会在首次触发同步
            if self._file_mtime(p) != self._mtimes.get(p, -2.0):
                return True
        return False

    def load(self, plan_date: str, force: bool = False) -> dict[str, TradePlan]:
        """加载并合并当日交易计划与人工自选列表，返回 ``{symbol: TradePlan}`` 浅拷贝。

        参数:
            plan_date: 目标交易日（支持 ``YYYYMMDD`` 或 ``YYYY-MM-DD``）。
            force: 为 ``True`` 时忽略 ``mtime`` 缓存强制重新读盘（常用于跨日重置）。

        返回:
            有效盯盘标的字典（已跳过 ``invalidated`` 计划与未启用的手工条目）。
        """
        td = self._clean_date(plan_date)
        target_plans = self.resolve_plans_path(td)
        date_changed = self._active_plan_date is not None and td != self._active_plan_date
        path_changed = target_plans != self.plans_path

        if path_changed:
            logger.info(f"盯盘计划切换至交易日文件: {self.plans_path} -> {target_plans}")
            self.plans_path = target_plans

        # 若未要求强制重载、未跨日、路径未变且底层文件 mtime 一致，直接命中内存缓存降低磁盘 I/O
        if not force and not date_changed and not path_changed and not self.has_changed(td):
            return dict(self._cached_plans)

        merged: dict[str, TradePlan] = {}
        # 第一层：加载 AI/批处理生成的当日交易计划（容错解析，单文件损坏不阻塞人工盯盘）
        if self.plans_path.exists() and self.plans_path.is_file():
            try:
                raw = json.loads(self.plans_path.read_text(encoding="utf-8"))
                for item in raw.get("plans", []):
                    p = TradePlan.from_dict(item)
                    p.symbol = self._market.normalize_symbol(p.symbol)
                    if p.status != "invalidated":
                        merged[p.symbol] = p
            except Exception as exc:
                logger.error(f"加载 trade_plans 失败 ({self.plans_path}): {exc}")

        # 第二层：叠加人工/同花顺导出的 manual_watch.json（优先级高于自动计划）
        if self.manual_watch_path.exists() and self.manual_watch_path.is_file():
            try:
                raw_m = json.loads(self.manual_watch_path.read_text(encoding="utf-8"))
                for item in raw_m.get("items", []):
                    m = ManualWatchItem.from_dict(item)
                    if not m.enabled:
                        continue
                    m.symbol = self._market.normalize_symbol(m.symbol)
                    # 手工条目可补充新票，或覆盖同票价位设置
                    merged[m.symbol] = m.to_trade_plan(signal_date=td, plan_date=td)
            except Exception as exc:
                logger.error(f"加载 manual_watch 失败 ({self.manual_watch_path}): {exc}")

        # 更新活跃交易日、文件 mtime 快照与内存缓存
        self._active_plan_date = td
        self._mtimes = {
            self.plans_path: self._file_mtime(self.plans_path),
            self.manual_watch_path: self._file_mtime(self.manual_watch_path),
        }
        self._cached_plans = merged
        return dict(merged)
