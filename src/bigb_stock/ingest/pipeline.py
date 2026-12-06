"""Pro / Free 双线行情入湖编排管线、复权对齐闸门与每小时滴灌补数引擎。

所属层级：Tier 1 权威行情湖主控编排层（``ingest``）。
核心业务流程与架构红线：
1. **Pro / Free 双线差异化采集策略**：
   - ``pro`` 档（``DEFAULT_SYNC_TABLES``）：全表通过 Tushare Pro 同步，并在拉取官方
     ``stk_limit`` 后以本地交易所规则执行交叉校验（一致率 < 99% 告警）；
   - ``free`` 档（``FREE_SYNC_TABLES``）：
     * ``index_daily`` 自动屏蔽 Tushare 改走 ``tdx -> baostock`` 主备双源回退链；
     * ``stk_limit`` 零接口消耗，完全基于当日 ``daily_kline`` + 历史 ST 状态本地精确计算；
     * 资金流严格物理隔离：禁用 ``moneyflow``，独立落盘至 ``moneyflow_em``（东财免费源）；
     * 默认日增量回溯收缩至 1 天防止触发频控；
2. **``adj_factor`` 复权对齐闸门与每小时滴灌补数**：
   - 任何盘后选股/打分/复盘启动前必须通过 ``check_adj_factor_alignment`` 闸门，确保
     ``adj_factor`` 与 ``daily_kline`` 完全齐平且无中间缺口；
   - Free 档遇断更时，由定时任务每小时调用 ``drip_sync_adj_factor(max_days=1)`` 滴灌追平，
     全部补齐后置位 ``ready_for_evening=True`` 放行晚间作业；
3. **基础维表合并保护**：
   - ``trade_cal`` 与本地历史合并去重，杜绝单次拉取窗口截断多年日历；
   - ``stock_basic`` 按 ``(code, exchange)`` 合并并保留历史 ``delist_date``，防止 Free 档仅拉
     在市股票 ``L`` 时丢失退市股（避免幸存者偏差）。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from loguru import logger

from bigb_stock.core.calendar import TradingCalendar
from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.contracts import AlertMessage
from bigb_stock.core.notifier import NotificationRouter
from bigb_stock.ingest.base import ProviderRegistry
from bigb_stock.ingest.local_calc import build_local_stk_limit_rows, cross_validate_stk_limit
from bigb_stock.ingest.normalizer import DataNormalizer
from bigb_stock.ingest.providers import (
    BaoStockBatchProvider,
    ChoiceBatchProvider,
    EastmoneyBatchProvider,
    L2LocalArchiveProvider,
    MCPBatchProvider,
    TdxBatchProvider,
    TushareBatchProvider,
)
from bigb_stock.ingest.storage import (
    MetaCatalog,
    list_partition_dates,
    partition_path,
    write_parquet_atomic,
)

# Pro 档默认日频同步表（严格按依赖顺序：先同步 daily_kline，再供 stk_limit 交叉校验）
DEFAULT_SYNC_TABLES: tuple[str, ...] = (
    "index_daily",
    "daily_kline",
    "adj_factor",
    "daily_basic",
    "stk_limit",
    "moneyflow",
)

# Free 档默认日频同步表（使用物理隔离的 moneyflow_em，且 stk_limit 由本地公式基于 daily_kline 生成）
FREE_SYNC_TABLES: tuple[str, ...] = (
    "index_daily",
    "daily_kline",
    "adj_factor",
    "daily_basic",
    "stk_limit",
    "moneyflow_em",
)


@dataclass(frozen=True, slots=True)
class AlignmentStatus:
    """日线与复权因子对齐闸门状态。

    字段说明：
    - ``trade_date``：检查基准交易日（若未指定则取 ``daily_kline`` 最新日期）；
    - ``aligned``：是否完全对齐且无缺失日期（仅 ``True`` 允许放行下游选股与复盘）；
    - ``kline_last_date`` / ``adj_last_date``：两张表不晚于目标日的最新分区日期；
    - ``missing_adj_dates``：在 ``daily_kline`` 存在但 ``adj_factor`` 缺失的所有交易日；
    - ``reason``：可读状态原因（对齐时为 ``"aligned"``）。
    """

    trade_date: str | None
    aligned: bool
    kline_last_date: str | None
    adj_last_date: str | None
    missing_adj_dates: list[str]
    reason: str
    coverage_rate: float | None = None

    def to_dict(self) -> dict[str, Any]:
        """序列化为可 JSON 化的状态字典。"""
        return {
            "trade_date": self.trade_date,
            "aligned": self.aligned,
            "kline_last_date": self.kline_last_date,
            "adj_last_date": self.adj_last_date,
            "missing_adj_dates": list(self.missing_adj_dates),
            "reason": self.reason,
            "coverage_rate": self.coverage_rate,
        }


def compress_date_ranges(missing_dates: list[str], trading_days: list[str]) -> list[str]:
    """按交易日历连续性将缺失交易日列表压缩成区间字符串（如 ``['20220104..20231229']``）。

    利用 ``trading_days`` 的索引邻接关系识别跨周末/节假日的连续交易日缺口，大幅压缩告警与规划输出。
    """
    if not missing_dates:
        return []
    pos_map = {d: i for i, d in enumerate(trading_days)}
    ordered = sorted((d for d in missing_dates if d in pos_map), key=lambda x: pos_map[x])
    if not ordered:
        return sorted(missing_dates)

    ranges: list[str] = []
    start = prev = ordered[0]
    for cur in ordered[1:]:
        if pos_map[cur] == pos_map[prev] + 1:
            prev = cur
        else:
            ranges.append(start if start == prev else f"{start}..{prev}")
            start = prev = cur
    ranges.append(start if start == prev else f"{start}..{prev}")
    return ranges


def build_default_registry(cfg: AppConfig, src_cfg: SourcesConfig) -> ProviderRegistry:
    """根据应用配置与数据源配置组装默认批处理 Provider 注册表。

    依次注册 Tushare（按配置档位）、BaoStock、通达信、东方财富、本地 L2 归档、
    Choice（商业预留）及 MCP（默认禁用以防误触发）。
    """
    reg = ProviderRegistry()
    reg.register(
        TushareBatchProvider(
            token=cfg.tushare_token,
            interval_sec=cfg.tushare_interval_sec,
            tier=src_cfg.tushare_tier,
        )
    )
    reg.register(BaoStockBatchProvider())
    reg.register(TdxBatchProvider())
    reg.register(EastmoneyBatchProvider())
    l2_dir = src_cfg.batch_routing.get("l2_archive_dir", str(cfg.data_dir / "l2_archives"))
    reg.register(L2LocalArchiveProvider(l2_dir))
    reg.register(
        ChoiceBatchProvider(
            username=src_cfg.choice_username,
            password=src_cfg.choice_password,
            auto_logout=src_cfg.choice_auto_logout,
        )
    )
    reg.register(MCPBatchProvider(enabled=False))
    return reg


def _daily_basic_schema() -> dict[str, Any]:
    """返回 ``daily_basic`` 显式 Polars Schema，防止股本或量比列全为空时被误推断为 ``Null`` 类型。"""
    import polars as pl

    return {
        "code": pl.Utf8,
        "exchange": pl.Utf8,
        "asset_type": pl.Utf8,
        "trade_date": pl.Utf8,
        "turnover_rate": pl.Float64,
        "turnover_rate_f": pl.Float64,
        "volume_ratio": pl.Float64,
        "total_share": pl.Float64,
        "float_share": pl.Float64,
        "free_share": pl.Float64,
        "total_mv": pl.Float64,
        "circ_mv": pl.Float64,
        "source": pl.Utf8,
    }


def _stock_basic_schema() -> dict[str, Any]:
    """返回 ``stock_basic`` 显式 Polars Schema，确保在市股无 ``delist_date`` 时仍固定为 ``Utf8`` 列。"""
    import polars as pl

    return {
        "code": pl.Utf8,
        "exchange": pl.Utf8,
        "asset_type": pl.Utf8,
        "board": pl.Utf8,
        "name": pl.Utf8,
        "area": pl.Utf8,
        "industry": pl.Utf8,
        "market": pl.Utf8,
        "list_status": pl.Utf8,
        "list_date": pl.Utf8,
        "delist_date": pl.Utf8,
        "is_hs": pl.Utf8,
    }


class IngestPipeline:
    """Pro / Free 双线入库流水线：按 sources.toml 路由拉取 → Normalizer 统一网关 → Zstd 原子落盘 → 对齐闸门与滴灌。"""

    def __init__(
        self,
        cfg: AppConfig,
        src_cfg: SourcesConfig,
        registry: ProviderRegistry | None = None,
        notifier: NotificationRouter | None = None,
    ) -> None:
        """初始化入湖编排管线。

        参数：
        - ``cfg``：全局路径与核心参数配置；
        - ``src_cfg``：数据源档位（``pro``/``free``）及按表路由配置；
        - ``registry``：可选自定义 Provider 注册表（未传则自动组装默认注册表）；
        - ``notifier``：可选告警路由器（用于同步出现分区缺口时发出通知）。
        """
        self.cfg = cfg
        self.src_cfg = src_cfg
        self.registry = registry or build_default_registry(cfg, src_cfg)
        self.normalizer = DataNormalizer(market="CN_A")
        self.notifier = notifier

    @property
    def is_free_tier(self) -> bool:
        """当前是否处于 Free 免费档运行模式。"""
        return self.src_cfg.tushare_tier == "free"

    def default_tables(self) -> tuple[str, ...]:
        """根据当前档位返回默认同步的日频表集合（Pro 走 ``moneyflow``，Free 走 ``moneyflow_em``）。"""
        return FREE_SYNC_TABLES if self.is_free_tier else DEFAULT_SYNC_TABLES

    def _partition_exists(self, table: str, td: str) -> bool:
        """判断指定表在 ``td`` 交易日的 Parquet 分区文件是否已存在。"""
        return partition_path(self.cfg.raw_dir, table, td).exists()

    def _load_stock_name_map(self) -> dict[tuple[str, str], str]:
        """从本地 ``stock_basic`` 维表加载 ``(code, exchange) -> name`` 映射（用于识别 S 股与兜底 ST 判断）。"""
        import polars as pl

        p = self.cfg.raw_dir / "stock_basic" / "data.parquet"
        if not p.exists():
            return {}
        df = pl.read_parquet(p, columns=["code", "exchange", "name"])
        return {
            (str(r["code"]), str(r["exchange"])): str(r["name"])
            for r in df.to_dicts()
            if r.get("code") and r.get("exchange") and r.get("name")
        }

    def _load_stock_list_date_map(self) -> dict[tuple[str, str], str]:
        """从本地 ``stock_basic`` 表加载 ``(code, exchange) -> list_date`` 映射（用于新股无涨跌幅窗口识别）。"""
        import polars as pl

        p = self.cfg.raw_dir / "stock_basic" / "data.parquet"
        if not p.exists():
            return {}
        df = pl.read_parquet(p)
        if "list_date" not in df.columns:
            return {}
        return {
            (str(r["code"]), str(r["exchange"])): str(r["list_date"]).replace("-", "")[:8]
            for r in df.select(["code", "exchange", "list_date"]).to_dicts()
            if r.get("code") and r.get("exchange") and r.get("list_date")
        }

    def _load_trading_dates(self) -> tuple[str, ...]:
        """从本地 ``trade_cal`` 读取全部升序开市交易日序列（用于跨节假日精确判定新股上市第 N 个交易日）。"""
        try:
            cal = TradingCalendar.from_parquet(self.cfg.raw_dir)
            return tuple(cal.trading_days_between("19900101", "20991231"))
        except Exception:
            return ()

    def _load_day_st_flags(self, td: str, name_map: dict[tuple[str, str], str]) -> dict[tuple[str, str], bool]:
        """加载指定交易日的 ST 风险警示标记：优先使用逐日 ``hist_st_flags``，缺失标的回退至简称判断。"""
        import polars as pl

        # 先以当前简称作为基线兜底，再用当日历史精确 hist_st_flags 覆盖，最大限度避免历史前视偏差
        st_map: dict[tuple[str, str], bool] = {
            k: ("ST" in v.upper()) for k, v in name_map.items()
        }
        p = partition_path(self.cfg.raw_dir, "hist_st_flags", td)
        if p.exists():
            df = pl.read_parquet(p, columns=["code", "exchange", "is_st"])
            for r in df.to_dicts():
                if r.get("code") and r.get("exchange"):
                    st_map[(str(r["code"]), str(r["exchange"]))] = bool(r.get("is_st", False))
        return st_map

    def _load_day_kline_rows(self, td: str) -> list[dict[str, Any]]:
        """读取指定交易日已落盘的 ``daily_kline`` 字典行（供本地 ``stk_limit`` 计算或交叉校验）。"""
        import polars as pl

        p = partition_path(self.cfg.raw_dir, "daily_kline", td)
        if not p.exists():
            return []
        return pl.read_parquet(p).to_dicts()

    def plan_gaps(
        self,
        start_date: str,
        end_date: str | None = None,
        tables: tuple[str, ...] | None = None,
        calendar: TradingCalendar | None = None,
    ) -> dict[str, dict[str, Any]]:
        """只读盘点指定区间内各表的已有分区与待补缺口区间（零网络调用）。"""
        end = (end_date or date.today().strftime("%Y%m%d")).replace("-", "")[:8]
        start = start_date.replace("-", "")[:8]
        cal = calendar or TradingCalendar.from_parquet(self.cfg.raw_dir)
        trading_days = cal.trading_days_between(start, end)
        target_set = set(trading_days)
        active_tables = tables if tables is not None else self.default_tables()

        plan: dict[str, dict[str, Any]] = {}
        for tbl in active_tables:
            raw_set = set(list_partition_dates(self.cfg.raw_dir, tbl)) & target_set
            missing = [d for d in trading_days if d not in raw_set]
            plan[tbl] = {
                "total_trading_days": len(trading_days),
                "raw_days": len(raw_set),
                "covered_days": len(raw_set),
                "missing_count": len(missing),
                "missing_ranges": compress_date_ranges(missing, trading_days),
            }
        return plan

    # ------------------------------------------------------------------
    # 复权对齐闸门与每小时滴灌补数 (M1 核心红线)
    # ------------------------------------------------------------------

    def check_adj_factor_alignment(
        self,
        trade_date: str | None = None,
        *,
        min_coverage: float = 0.99,
    ) -> AlignmentStatus:
        """检查 ``adj_factor`` 是否已与 ``daily_kline`` 完全齐平（不齐平则严禁放行晚间选股与复盘）。

        判定逻辑：
        1. ``daily_kline`` 必须有可用分区，且若指定了 ``trade_date`` 则其最新日期必须等于目标日；
        2. 截至目标日，``daily_kline`` 存在的每一个交易日在 ``adj_factor`` 中都必须存在对应分区，
           且 ``adj_last_date >= kline_last_date``；
        3. 校验基准交易日 ``(code, exchange)`` 键级有效正复权因子覆盖率 >= ``min_coverage``（默认 99%），
           并核查两表主源一致性，拦住“有分区但个股缺因子”或混源风险。
        """
        target = trade_date.replace("-", "")[:8] if trade_date else None
        kline_dates = list_partition_dates(self.cfg.raw_dir, "daily_kline")
        adj_dates = list_partition_dates(self.cfg.raw_dir, "adj_factor")

        if target is not None:
            kline_up_to = [d for d in kline_dates if d <= target]
            adj_up_to = [d for d in adj_dates if d <= target]
        else:
            kline_up_to = kline_dates
            adj_up_to = adj_dates

        kline_last = kline_up_to[-1] if kline_up_to else None
        adj_last = adj_up_to[-1] if adj_up_to else None
        adj_set = set(adj_up_to)
        missing = [d for d in kline_up_to if d not in adj_set]

        if not kline_up_to:
            return AlignmentStatus(
                trade_date=target,
                aligned=False,
                kline_last_date=None,
                adj_last_date=adj_last,
                missing_adj_dates=[],
                reason="daily_kline 无可用分区",
            )
        if target is not None and kline_last != target:
            return AlignmentStatus(
                trade_date=target,
                aligned=False,
                kline_last_date=kline_last,
                adj_last_date=adj_last,
                missing_adj_dates=missing,
                reason=f"daily_kline 缺少目标交易日 {target} (最新={kline_last})",
            )
        if missing or adj_last is None or (kline_last is not None and adj_last < kline_last):
            return AlignmentStatus(
                trade_date=target or kline_last,
                aligned=False,
                kline_last_date=kline_last,
                adj_last_date=adj_last,
                missing_adj_dates=missing,
                reason=(
                    f"adj_factor 滞后或存在缺口: kline_last={kline_last}, adj_last={adj_last}, "
                    f"missing={len(missing)} 天 ({missing[:5]})"
                ),
            )

        # 键级覆盖率与主源一致性校验：防止目标日分区存在但内部缺少部分个股复权因子或混源
        check_date = target or kline_last
        coverage_rate: float | None = None
        if check_date is not None:
            import polars as pl

            kp = partition_path(self.cfg.raw_dir, "daily_kline", check_date)
            ap = partition_path(self.cfg.raw_dir, "adj_factor", check_date)
            if kp.exists() and ap.exists():
                kdf = pl.read_parquet(kp)
                adf = pl.read_parquet(ap)
                k_keys = {
                    (str(r["code"]), str(r["exchange"]))
                    for r in kdf.select(["code", "exchange"]).to_dicts()
                    if r.get("code") and r.get("exchange")
                }
                if "adj_factor" in adf.columns:
                    adf_valid = adf.filter(pl.col("adj_factor").is_not_null() & (pl.col("adj_factor") > 0))
                else:
                    adf_valid = adf
                a_keys = {
                    (str(r["code"]), str(r["exchange"]))
                    for r in adf_valid.select(["code", "exchange"]).to_dicts()
                    if r.get("code") and r.get("exchange")
                }
                if k_keys:
                    matched = len(k_keys & a_keys)
                    coverage_rate = round(matched / len(k_keys), 6)
                    if coverage_rate < min_coverage:
                        return AlignmentStatus(
                            trade_date=check_date,
                            aligned=False,
                            kline_last_date=kline_last,
                            adj_last_date=adj_last,
                            missing_adj_dates=[check_date],
                            reason=(
                                f"adj_factor 行覆盖率不足: {check_date} 有效覆盖 {matched}/{len(k_keys)} "
                                f"({coverage_rate:.2%} < {min_coverage:.0%})"
                            ),
                            coverage_rate=coverage_rate,
                        )
                # 若两表均标注了已知行情主源且完全无交集，拦截混源复权风险
                known_providers = {"tushare", "eastmoney", "baostock", "tdx", "choice"}
                if "source" in kdf.columns and "source" in adf_valid.columns:
                    k_src = {str(x).strip().lower() for x in kdf["source"].drop_nulls().unique().to_list()} & known_providers
                    a_src = {str(x).strip().lower() for x in adf_valid["source"].drop_nulls().unique().to_list()} & known_providers
                    if k_src and a_src and k_src.isdisjoint(a_src):
                        return AlignmentStatus(
                            trade_date=check_date,
                            aligned=False,
                            kline_last_date=kline_last,
                            adj_last_date=adj_last,
                            missing_adj_dates=[check_date],
                            reason=f"daily_kline 与 adj_factor 主源不一致: kline={sorted(k_src)}, adj={sorted(a_src)}",
                            coverage_rate=coverage_rate,
                        )

        return AlignmentStatus(
            trade_date=check_date,
            aligned=True,
            kline_last_date=kline_last,
            adj_last_date=adj_last,
            missing_adj_dates=[],
            reason="aligned",
            coverage_rate=coverage_rate,
        )

    def is_adj_factor_aligned(self, trade_date: str | None = None) -> bool:
        """``check_adj_factor_alignment`` 的布尔快捷封装，供定时调度闸门直接判断。"""
        return self.check_adj_factor_alignment(trade_date=trade_date).aligned

    def drip_sync_adj_factor(
        self,
        max_days: int = 1,
        end_date: str | None = None,
    ) -> dict[str, Any]:
        """每小时巡检滴灌补数：无缺口 0s 退出；有缺口时每次最多补 ``max_days``(默认 1) 天 ``adj_factor``，追平后置 ``ready_for_evening=True``。

        设计目的：
        - 适配 Tushare Free 档严格频控（每小时极少额度），用“滴灌”替代一次性暴力补齐；
        - 返回状态机：``"aligned"``（原本已齐平，0 网络调用） / ``"waiting_kline"``（日线未就绪） /
          ``"dripping"``（已补一批仍有缺口） / ``"caught_up"``（本轮恰好追平，触发晚间作业）。
        """
        before = self.check_adj_factor_alignment(trade_date=end_date)
        if before.aligned:
            # 无缺口时零网络开销直接返回，且 ready_for_evening=False 避免重复触发晚间流程
            return {
                "status": "aligned",
                "synced_dates": [],
                "remaining_missing": 0,
                "aligned": True,
                "ready_for_evening": False,
                "alignment": before.to_dict(),
            }

        missing = list(before.missing_adj_dates)
        if not missing:
            return {
                "status": "waiting_kline",
                "synced_dates": [],
                "remaining_missing": 0,
                "aligned": False,
                "ready_for_evening": False,
                "alignment": before.to_dict(),
            }

        # 每次按日期从早到晚最多补 max_days 天，平滑消耗免费档配额
        batch = missing[: max(1, int(max_days))]
        prov = self.registry.resolve_for_table("adj_factor", self.src_cfg.batch_routing)
        synced: list[str] = []
        with MetaCatalog(self.cfg.db_path) as meta:
            for td in batch:
                raw_rows = prov.fetch("adj_factor", trade_date=td)
                norm_rows = self.normalizer.normalize_adj_factor(raw_rows, source=prov.name)
                if norm_rows:
                    write_parquet_atomic(partition_path(self.cfg.raw_dir, "adj_factor", td), norm_rows)
                    meta.update_last_date("adj_factor", td, source=prov.name)
                    synced.append(td)
                    logger.info(f"[drip-sync] adj_factor 补齐 {td} ({len(norm_rows)} 行)")

        after = self.check_adj_factor_alignment(trade_date=end_date)
        status = "caught_up" if after.aligned else "dripping"
        return {
            "status": status,
            "synced_dates": synced,
            "remaining_missing": len(after.missing_adj_dates),
            "aligned": after.aligned,
            "ready_for_evening": bool(after.aligned and synced),
            "alignment": after.to_dict(),
        }

    # ------------------------------------------------------------------
    # 基础维表合并落盘（防 trade_cal 截断 & 防 stock_basic 丢退市股）
    # ------------------------------------------------------------------

    def _merge_and_write_trade_cal(self, fresh_rows: list[dict[str, Any]]) -> int:
        """与本地历史 trade_cal 合并去重后原子写入，彻底杜绝历史交易日历被截断。"""
        import polars as pl

        cal_path = self.cfg.raw_dir / "trade_cal" / "exchange=SSE" / "data.parquet"
        existing_rows: list[dict[str, Any]] = []
        if cal_path.exists():
            existing_rows = self.normalizer.normalize_trade_cal(pl.read_parquet(cal_path).to_dicts())
        norm_fresh = self.normalizer.normalize_trade_cal(fresh_rows)

        merged_map: dict[tuple[str, str], dict[str, Any]] = {}
        for rec in existing_rows:
            merged_map[(rec["exchange"], rec["cal_date"])] = rec
        for rec in norm_fresh:
            merged_map[(rec["exchange"], rec["cal_date"])] = rec

        merged = [merged_map[k] for k in sorted(merged_map.keys())]
        if merged:
            write_parquet_atomic(cal_path, merged)
        return len(merged)

    def _merge_and_write_stock_basic(self, fresh_rows: list[dict[str, Any]]) -> int:
        """与本地已有 ``stock_basic`` 按 ``(code, exchange)`` 合并，保证 free 档仅拉 ``L`` 时绝不丢失历史退市股 ``D``。"""
        import polars as pl

        basic_path = self.cfg.raw_dir / "stock_basic" / "data.parquet"
        existing_rows: list[dict[str, Any]] = []
        if basic_path.exists():
            existing_rows = self.normalizer.normalize_stock_basic(pl.read_parquet(basic_path).to_dicts())
        norm_fresh = self.normalizer.normalize_stock_basic(fresh_rows)

        merged_map: dict[tuple[str, str], dict[str, Any]] = {}
        for rec in existing_rows:
            merged_map[(rec["code"], rec["exchange"])] = rec
        for rec in norm_fresh:
            key = (rec["code"], rec["exchange"])
            prev = merged_map.get(key)
            # 若已有退市日期且新记录仍非在市状态但缺少 delist_date，则保留既有退市日避免信息倒退
            if prev is not None and rec.get("delist_date") is None and prev.get("delist_date") is not None:
                if rec.get("list_status") != "L":
                    rec = {**rec, "delist_date": prev["delist_date"]}
            merged_map[key] = rec

        merged = [merged_map[k] for k in sorted(merged_map.keys())]
        if merged:
            write_parquet_atomic(basic_path, merged, schema=_stock_basic_schema())
        return len(merged)

    def _merge_and_write_namechange(self, fresh_rows: list[dict[str, Any]]) -> int:
        """将增量拉取的更名记录与本地历史 ``namechange`` 按 ``(code, exchange, start_date, name)`` 合并落盘。"""
        import polars as pl

        nc_path = self.cfg.raw_dir / "namechange" / "data.parquet"
        existing_rows: list[dict[str, Any]] = []
        if nc_path.exists():
            existing_rows = self.normalizer.normalize_namechange(pl.read_parquet(nc_path).to_dicts())
        norm_fresh = self.normalizer.normalize_namechange(fresh_rows)

        merged_map: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        for rec in existing_rows + norm_fresh:
            key = (rec["code"], rec["exchange"], rec.get("start_date") or "", rec.get("name") or "")
            merged_map[key] = rec
        merged = [merged_map[k] for k in sorted(merged_map.keys())]
        if merged:
            write_parquet_atomic(nc_path, merged)
        return len(merged)

    def sync_base_tables(self, start_date: str = "20100101") -> None:
        """同步并合并所有基础维度表（``trade_cal``、``stock_basic``、``namechange`` 及 Pro 档申万/公司维表）。

        同步完成后顺带导出轻量化 ``workspace/holidays.json``，供无 DuckDB/Polars 依赖的
        ``bigb-monitor`` 轻量化盯盘容器判断交易日与休市日。
        """
        cal_prov = self.registry.resolve_for_table("trade_cal", self.src_cfg.batch_routing)
        cal_rows = cal_prov.fetch(
            "trade_cal",
            exchange="SSE",
            start_date=start_date.replace("-", "")[:8],
            end_date=(date.today() + timedelta(days=120)).strftime("%Y%m%d"),
        )
        if cal_rows:
            self._merge_and_write_trade_cal(cal_rows)
            try:
                cal = TradingCalendar.from_parquet(self.cfg.raw_dir)
                # 导出纯 JSON 节假日表供 bigb-monitor 轻量容器使用，避免其引入 Parquet 重依赖
                cal.export_holidays_json(
                    self.cfg.workspace_dir / "holidays.json",
                    start_date=f"{date.today().year - 1}0101",
                    end_date=f"{date.today().year + 1}1231",
                )
            except Exception as exc:
                logger.warning(f"导出 holidays.json 跳过: {exc}")

        basic_prov = self.registry.resolve_for_table("stock_basic", self.src_cfg.batch_routing)
        basic_rows = basic_prov.fetch("stock_basic")
        if basic_rows:
            self._merge_and_write_stock_basic(basic_rows)

        # namechange (Pro & Free 均尝试增量更新并合并本地历史)
        try:
            ts_prov = self.registry.get("tushare")
            nc_start = (date.today() - timedelta(days=30)).strftime("%Y%m%d")
            nc_rows = ts_prov.fetch("namechange", start_date=nc_start)
            if nc_rows:
                self._merge_and_write_namechange(nc_rows)
        except Exception as exc:
            logger.warning(f"namechange 增量同步跳过（不影响主流程）: {exc}")

        # Pro 档拉取申万行业字典 sw_classify、成分 sw_members 与可选公司维表 stock_company
        if not self.is_free_tier:
            try:
                sw_prov = self.registry.get("tushare")
                cls_rows = sw_prov.fetch("sw_classify", level="L1", src="SW2021")
                norm_cls = self.normalizer.normalize_sw_classify(cls_rows)
                if norm_cls:
                    write_parquet_atomic(self.cfg.raw_dir / "sw_classify" / "data.parquet", norm_cls)
            except Exception as exc:
                logger.warning(f"sw_classify 同步跳过（不影响主流程）: {exc}")

            try:
                sw_prov = self.registry.get("tushare")
                if hasattr(sw_prov, "fetch_sw_members"):
                    sw_rows = sw_prov.fetch_sw_members(level="L1")  # type: ignore[attr-defined]
                    norm_sw = self.normalizer.normalize_sw_members(sw_rows)
                    if norm_sw:
                        write_parquet_atomic(self.cfg.raw_dir / "sw_members" / "data.parquet", norm_sw)
            except Exception as exc:
                logger.warning(f"申万行业成分同步跳过（不影响主流程）: {exc}")

            try:
                ts_prov = self.registry.get("tushare")
                comp_rows = ts_prov.fetch("stock_company")
                norm_comp = self.normalizer.normalize_stock_company(comp_rows)
                if norm_comp:
                    write_parquet_atomic(self.cfg.raw_dir / "stock_company" / "data.parquet", norm_comp)
            except Exception as exc:
                logger.warning(f"stock_company 可选同步跳过（不影响主流程）: {exc}")

    # ------------------------------------------------------------------
    # 日频表分片入库（含 Free 档多源路由与物理隔离）
    # ------------------------------------------------------------------

    def _sync_index_daily_batch(
        self,
        missing_days: list[str],
        meta: MetaCatalog,
    ) -> int:
        """按 ``[min, max]`` 区间拉取宽基指数并按日拆分区落盘；Free 档自动走 TDX 主源 + BaoStock 备源。"""
        if not missing_days:
            return 0
        target_set = set(missing_days)

        if self.is_free_tier:
            provider_chain = [self.src_cfg.batch_routing.get("index_daily", "tdx"), "tdx", "baostock"]
            # Free 档绝不走 tushare index_daily（防额度消耗），若用户显式配成 tushare 则降级为 tdx -> baostock
            ordered_names: list[str] = []
            for pname in provider_chain:
                if pname == "tushare":
                    continue
                if pname not in ordered_names and pname in self.registry.list_providers():
                    ordered_names.append(pname)
        else:
            ordered_names = [self.registry.resolve_for_table("index_daily", self.src_cfg.batch_routing).name]

        raw_rows: list[dict[str, Any]] = []
        used_source = ordered_names[0] if ordered_names else "tushare"
        last_err: Exception | None = None
        for pname in ordered_names:
            try:
                prov = self.registry.get(pname)
                raw_rows = prov.fetch(
                    "index_daily",
                    start_date=missing_days[0],
                    end_date=missing_days[-1],
                )
                used_source = prov.name
                if raw_rows:
                    break
                logger.warning(f"[index_daily] 源 {pname} 返回空，尝试回退备源")
            except Exception as exc:
                last_err = exc
                logger.warning(f"[index_daily] 源 {pname} 失败: {exc}，尝试回退备源")

        if not raw_rows and last_err is not None:
            raise last_err

        norm_rows = self.normalizer.normalize_index_daily(raw_rows, source=used_source)
        # 将区间拉回的指数多日数据按 trade_date 分组，只落盘本次缺失的目标日分区
        by_date: dict[str, list[dict[str, Any]]] = {}
        for row in norm_rows:
            td = row["trade_date"]
            if td in target_set:
                by_date.setdefault(td, []).append(row)

        written = 0
        for td in sorted(by_date.keys()):
            out_p = partition_path(self.cfg.raw_dir, "index_daily", td)
            write_parquet_atomic(out_p, by_date[td])
            meta.update_last_date("index_daily", td, source=used_source)
            written += 1
        return written

    def _sync_local_stk_limit(self, missing_days: list[str], meta: MetaCatalog) -> int:
        """Free 档完全基于本地 ``daily_kline`` + ST 状态 + 上市日期 + 精确交易所规则计算 ``stk_limit``。"""
        name_map = self._load_stock_name_map()
        list_date_map = self._load_stock_list_date_map()
        trading_dates = self._load_trading_dates()
        written = 0
        for td in missing_days:
            kline_rows = self._load_day_kline_rows(td)
            if not kline_rows:
                logger.warning(f"[stk_limit] Free 档跳过 {td}：当日 daily_kline 尚未落盘")
                continue
            st_flags = self._load_day_st_flags(td, name_map)
            rows = build_local_stk_limit_rows(
                kline_rows,
                st_flags=st_flags,
                name_map=name_map,
                list_date_map=list_date_map,
                trading_dates=trading_dates,
                source="local_calc",
            )
            if rows:
                write_parquet_atomic(partition_path(self.cfg.raw_dir, "stk_limit", td), rows)
                meta.update_last_date("stk_limit", td, source="local_calc")
                written += 1
        return written

    def _sync_date_partitioned_table(
        self,
        table: str,
        trading_days: list[str],
        meta: MetaCatalog,
    ) -> int:
        """增量同步单张按日分区的行情表（自动跳过已有分区，支持双线策略、质量门禁与原子落盘）。

        返回本次实际新写入的交易日分区数量。
        """
        # 严格物理隔离：Free 档绝不允许写入 Pro moneyflow 表
        if self.is_free_tier and table == "moneyflow":
            logger.info("[moneyflow] Free 档自动隔离跳过，请使用独立表 moneyflow_em")
            return 0

        missing_days = [td for td in trading_days if not self._partition_exists(table, td)]
        if not missing_days:
            return 0

        logger.info(f"[{table}] 待同步 {len(missing_days)} 个交易日 ({missing_days[0]}..{missing_days[-1]})")
        if table == "index_daily":
            written = self._sync_index_daily_batch(missing_days, meta)
            logger.info(f"[{table}] 完成写入 {written} 个交易日")
            return written

        if table == "stk_limit" and self.is_free_tier:
            written = self._sync_local_stk_limit(missing_days, meta)
            logger.info(f"[{table}] Free 档本地计算完成写入 {written} 个交易日")
            return written

        if table == "moneyflow_em":
            prov = self.registry.get(self.src_cfg.batch_routing.get("moneyflow_em", "eastmoney"))
        else:
            prov = self.registry.resolve_for_table(table, self.src_cfg.batch_routing)

        name_map = self._load_stock_name_map() if table == "stk_limit" else {}
        list_date_map = self._load_stock_list_date_map() if table == "stk_limit" else {}
        trading_dates = self._load_trading_dates() if table == "stk_limit" else ()
        written = 0
        total = len(missing_days)
        for idx, td in enumerate(missing_days, start=1):
            out_p = partition_path(self.cfg.raw_dir, table, td)
            raw_rows = prov.fetch(table, trade_date=td)
            schema: dict[str, Any] | None = None
            if table == "daily_kline":
                norm_rows = self.normalizer.normalize_daily_kline(raw_rows, source=prov.name)
            elif table == "adj_factor":
                norm_rows = self.normalizer.normalize_adj_factor(raw_rows, source=prov.name)
            elif table == "daily_basic":
                norm_rows = self.normalizer.normalize_daily_basic(raw_rows, source=prov.name)
                schema = _daily_basic_schema()
            elif table == "stk_limit":
                norm_rows = self.normalizer.normalize_stk_limit(raw_rows, source=prov.name)
                # Pro 档用本地规则交叉校验官方 stk_limit（自动剔除新股不设涨跌幅窗口）
                kline_rows = self._load_day_kline_rows(td)
                if kline_rows and norm_rows:
                    st_flags = self._load_day_st_flags(td, name_map)
                    cv = cross_validate_stk_limit(
                        norm_rows,
                        kline_rows,
                        st_flags=st_flags,
                        name_map=name_map,
                        list_date_map=list_date_map,
                        trading_dates=trading_dates,
                    )
                    if cv["match_rate"] < 0.99:
                        logger.warning(
                            f"[stk_limit] {td} 本地交叉校验一致率 {cv['match_rate']:.2%} "
                            f"({cv['exact_matches']}/{cv['compared']})"
                        )
            elif table == "moneyflow":
                norm_rows = self.normalizer.normalize_moneyflow(raw_rows, source=prov.name)
            elif table == "moneyflow_em":
                norm_rows = self.normalizer.normalize_moneyflow_em(raw_rows, source=prov.name)
            else:
                norm_rows = raw_rows

            # 对核心量价/复权/估值表执行入湖前质量校验（记录告警但保留正常写入以便人工排查）
            if table in {"daily_kline", "adj_factor", "daily_basic"}:
                qr = self.normalizer.check_quality(table, norm_rows)
                if qr.warnings:
                    logger.warning(f"质检告警 {td} {qr.warnings}")

            if norm_rows:
                write_parquet_atomic(out_p, norm_rows, schema=schema)
                meta.update_last_date(table, td, source=prov.name)
                written += 1
            if idx % 50 == 0 or idx == total:
                logger.info(f"[{table}] 进度 {idx}/{total} ({td})，已写入 {written} 日")
        logger.info(f"[{table}] 完成写入 {written} 个交易日")
        return written

    def sync_hist_st_for_universe(self, start_date: str, end_date: str, symbols: list[str]) -> int:
        """为指定股票池补齐历史每日 ``is_st`` 与交易状态，彻底消除静态名称 ST 未来函数。"""
        prov = self.registry.resolve_for_table("hist_st_flags", self.src_cfg.batch_routing)
        raw_rows = prov.fetch(
            "hist_st_flags",
            start_date=start_date,
            end_date=end_date,
            symbols=symbols,
        )
        norm_rows = self.normalizer.normalize_hist_st_flags(raw_rows, source=prov.name)
        by_date: dict[str, list[dict[str, Any]]] = {}
        for rec in norm_rows:
            by_date.setdefault(rec["trade_date"], []).append(rec)
        with MetaCatalog(self.cfg.db_path) as meta:
            for td in sorted(by_date.keys()):
                write_parquet_atomic(partition_path(self.cfg.raw_dir, "hist_st_flags", td), by_date[td])
                meta.update_last_date("hist_st_flags", td, source=prov.name)
        return len(by_date)

    def sync_range(
        self,
        start_date: str,
        end_date: str | None = None,
        tables: tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        """按交易日历区间批量增量同步各目标表，并在结束后巡检分区缺口与复权对齐闸门。

        异常处理策略：
        - 可选表（``stk_limit`` / ``sw_index`` / ``moneyflow`` / ``moneyflow_em``）拉取异常时
          记录至 ``table_errors`` 并跳过，不中断核心行情表；
        - 核心必选表（``daily_kline`` / ``adj_factor`` / ``daily_basic`` / ``index_daily``）
          异常直接上抛，确保故障显性暴露。
        """
        end = (end_date or date.today().strftime("%Y%m%d")).replace("-", "")[:8]
        start = start_date.replace("-", "")[:8]
        has_cal = (
            (self.cfg.raw_dir / "trade_cal" / "exchange=SSE" / "data.parquet").exists()
            or (self.cfg.raw_dir / "trade_cal" / "data.parquet").exists()
        )
        # 首次冷启动本地无交易日历时，自动先同步基础维表建立日历基线
        if not has_cal:
            self.sync_base_tables()

        cal = TradingCalendar.from_parquet(self.cfg.raw_dir)
        trading_days = cal.trading_days_between(start, end)
        active_tables = tables if tables is not None else self.default_tables()

        results: dict[str, int] = {}
        gaps: dict[str, list[str]] = {}
        table_errors: dict[str, str] = {}
        optional_tables = {"stk_limit", "sw_index", "moneyflow", "moneyflow_em"}

        with MetaCatalog(self.cfg.db_path) as meta:
            for tbl in active_tables:
                # 仅处理在 routing 中已配置的表，或 Free 档内置支持本地/默认免费源的特例表
                if tbl not in self.src_cfg.batch_routing and not (
                    self.is_free_tier and tbl in {"stk_limit", "moneyflow_em", "index_daily"}
                ):
                    continue
                try:
                    results[tbl] = self._sync_date_partitioned_table(tbl, trading_days, meta)
                except Exception as exc:
                    if tbl in optional_tables:
                        logger.warning(f"可选表 {tbl} 同步跳过: {exc}")
                        table_errors[tbl] = str(exc)
                        results[tbl] = 0
                    else:
                        raise
                missing = [d for d in trading_days if not self._partition_exists(tbl, d)]
                if missing:
                    gaps[tbl] = compress_date_ranges(missing, trading_days)

        if gaps and self.notifier:
            self.notifier.dispatch(
                AlertMessage(
                    level="error",
                    title="bigb_stock 数据分区缺口告警",
                    body="\n".join(f"{t}: 缺 {ranges}" for t, ranges in gaps.items()),
                )
            )
        # 区间同步收尾时核验最新交易日 adj_factor 对齐闸门状态，供上层决策是否放行下游任务
        alignment = self.check_adj_factor_alignment(trade_date=trading_days[-1] if trading_days else None)
        return {
            "tier": self.src_cfg.tushare_tier,
            "written_days": results,
            "gaps": gaps,
            "table_errors": table_errors,
            "trading_days": len(trading_days),
            "alignment": alignment.to_dict(),
        }

    def sync_daily(self, lookback_days: int = 7) -> dict[str, Any]:
        """每日收盘后增量同步入口：先更新基础维表，再按档位回溯补齐近期日频分区。"""
        end = datetime.now().strftime("%Y%m%d")
        # Free 档默认仅增量同步最近 1~2 天以防限流，断更时交由每小时 drip_sync_adj_factor 追平
        effective_lookback = 1 if self.is_free_tier and lookback_days == 7 else lookback_days
        start = (date.today() - timedelta(days=effective_lookback)).strftime("%Y%m%d")
        self.sync_base_tables()
        return self.sync_range(start_date=start, end_date=end)
