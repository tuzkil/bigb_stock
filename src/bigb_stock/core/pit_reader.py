"""时点因果行情读取器（PointInTimeReader）与评估前瞻读取器（OutcomeReader）。

所属层级：
    Core 基础设施层（本地 Parquet 行情湖第一层数据的统一 DuckDB 只读查询引擎）。

核心架构红线与防未来函数机制：
    1. **物理分区剪枝 + SQL 过滤双保险**：``PointInTimeReader`` 强制每个查询传入 ``as_of_date``（即 T 日），
       在文件列表阶段先剔除所有 ``date > T`` 的分区文件（从磁盘 I/O 层物理封锁未来数据），
       在 DuckDB SQL 中再叠加 ``trade_date <= as_of_date`` 行级断言，确保零未来信息泄漏；
    2. **动态因果复权（无静态历史漂移）**：行情湖只落盘不复权 ``daily_kline`` 与同源 ``adj_factor``，
       严禁持久化静态前复权表或做全历史向后填充：
       - ``raw``：不复权原价；
       - ``hfq``：后复权 ``price * adj_factor``（随时间单调稳定，不随未来除权变化）；
       - ``dynamic_qfq``：截止 ``as_of_date`` 动态前复权，以每只标的在 ``<= T`` 窗口内的最新可见因子
         ``base_adj`` 为锚点，按 ``price * (adj_factor / base_adj)`` 实时重算，既贴近 T 日真实价格刻度
         （适合图表展示与 K 线形态锚点），又严格不含 ``> T`` 除权信息；
    3. **统一联合主键与低内存预算**：全链路基于 ``(code, exchange)`` 关联并按需派生 ``full_code``，
       通过关闭插入保序（``preserve_insertion_order = false``）、可选内存/线程上限及列裁剪（``columns``），
       将飞牛 NAS 批处理容器单次策略峰值控制在 1.2GB 以内；
    4. **前瞻隔离边界**：``OutcomeReader`` 仅用于回填 ``> T`` 收益标签，受架构守卫测试强制约束，
       仅允许 ``eval_lab`` 包导入，严禁 ``signal`` / ``ranker`` / ``monitor`` 引用。
"""

from __future__ import annotations

import os
import threading
from collections import OrderedDict
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

# 资金流读取档位：pro（Tushare 付费表）/ free（东财免费表）/ auto（优先 pro，无数据时回退 free）
MoneyflowTier = Literal["pro", "free", "auto"]

_VALID_EXCHANGES: frozenset[str] = frozenset({"SH", "SZ", "BJ", "CSI", "SI"})


def _to_date_str(value: str | date | datetime) -> str:
    """将日期对象或 ``YYYY-MM-DD`` / ``YYYYMMDD`` 字符串统一规范为 8 位 ``YYYYMMDD``。"""
    if isinstance(value, datetime):
        return value.strftime("%Y%m%d")
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    cleaned = str(value).strip().replace("-", "")
    if len(cleaned) != 8 or not cleaned.isdigit():
        raise ValueError(f"invalid date: {value!r}")
    return cleaned


def _duckdb_date_str_expr(col: str) -> str:
    """将 Arrow DATE、'YYYY-MM-DD' 或 'YYYYMMDD' 统一转为 8 位 'YYYYMMDD' 字符串表达式。"""
    return (
        f"strftime("
        f"COALESCE(TRY_CAST({col} AS DATE), TRY_CAST(strptime(CAST({col} AS VARCHAR), '%Y%m%d') AS DATE)),"
        f" '%Y%m%d')"
    )


def _normalize_symbol_pairs(symbols: Sequence[Any]) -> list[tuple[str, str]]:
    """将调用方传入的多种标的格式去重并规范化为 ``(code, exchange)`` 联合主键列表。

    支持 ``('000001', 'SZ')``、TDX 整型市场元组 ``(0, '000001')``、``'000001.SZ'``、
    ``NormalizedSymbol`` 对象以及其他受 ``SymbolNormalizer`` 支持的多源格式。
    """
    seen: set[tuple[str, str]] = set()
    pairs: list[tuple[str, str]] = []
    for item in symbols:
        if isinstance(item, tuple) and len(item) == 2:
            # 区分 TDX (int, code) 市场元组与直接传入的 (code, exchange) 联合主键元组
            if isinstance(item[0], int) and not isinstance(item[0], bool):
                from bigb_stock.core.symbols import SymbolNormalizer

                sym = SymbolNormalizer.normalize(item)
                pair = (sym.code, sym.exchange)
            else:
                pair = (str(item[0]).strip(), str(item[1]).strip().upper())
        elif hasattr(item, "code") and hasattr(item, "exchange"):
            pair = (str(item.code).strip(), str(item.exchange).strip().upper())
        else:
            raw = str(item).strip()
            if "." in raw:
                c, ex = raw.split(".", 1)
                c_s, ex_s = c.strip(), ex.strip().upper()
                # 已符合标准 6 位数字 + 合法交易所格式时走快速路径，避免重复正则解析
                if len(c_s) == 6 and c_s.isdigit() and ex_s in _VALID_EXCHANGES:
                    pair = (c_s, ex_s)
                else:
                    from bigb_stock.core.symbols import SymbolNormalizer

                    sym = SymbolNormalizer.normalize(raw)
                    pair = (sym.code, sym.exchange)
            else:
                from bigb_stock.core.symbols import SymbolNormalizer

                sym = SymbolNormalizer.normalize(raw)
                pair = (sym.code, sym.exchange)
        if pair[0] and pair[1] and pair not in seen:
            seen.add(pair)
            pairs.append(pair)
    return pairs


def _resolve_duckdb_limits(
    memory_limit: str | None = None,
    threads: int | None = None,
) -> tuple[str | None, int | None]:
    """解析 DuckDB 资源上限（显式参数优先，否则读取 ``BIGB_DUCKDB_MEMORY_LIMIT`` / ``BIGB_DUCKDB_THREADS``）。"""
    mem = memory_limit if memory_limit is not None else os.getenv("BIGB_DUCKDB_MEMORY_LIMIT", "").strip() or None
    if threads is not None:
        thr: int | None = int(threads)
    else:
        raw_t = os.getenv("BIGB_DUCKDB_THREADS", "").strip()
        thr = int(raw_t) if raw_t.isdigit() and int(raw_t) > 0 else None
    return mem, thr


def _open_duckdb(*, memory_limit: str | None = None, threads: int | None = None):
    """创建短期内存 DuckDB 连接并应用低内存并发配置（延迟导入保持模块加载轻量）。"""
    import duckdb

    con = duckdb.connect()
    # 所有对外查询均带显式 ORDER BY；关闭插入顺序保持可大幅压低 DuckDB 扫描与 Join 峰值内存
    con.execute("SET preserve_insertion_order = false")
    mem, thr = _resolve_duckdb_limits(memory_limit, threads)
    if mem:
        safe_mem = mem.replace("'", "")
        con.execute(f"SET memory_limit = '{safe_mem}'")
    if thr is not None and thr > 0:
        con.execute(f"SET threads = {int(thr)}")
    return con


def _select_projection_sql(
    available_exprs: dict[str, str],
    default_order: Sequence[str],
    columns: Sequence[str] | None,
) -> str:
    """根据调用方指定的 ``columns`` 白名单拼装 SELECT 投影子句（去重保序并校验列名合法性）。"""
    if columns is None:
        chosen = list(default_order)
    else:
        chosen = []
        seen: set[str] = set()
        for c in columns:
            if c not in available_exprs:
                raise ValueError(f"unsupported column projection {c!r}; available={sorted(available_exprs)}")
            if c not in seen:
                seen.add(c)
                chosen.append(c)
        if not chosen:
            raise ValueError("columns projection must not be empty")
    return ",\n                           ".join(available_exprs[c] for c in chosen)


def list_partition_files(
    raw_dir: Path,
    table: str,
    *,
    start_date: str | None = None,
    up_to: str | None = None,
) -> list[Path]:
    """按交易日分区范围列出 ``raw_dir/<table>`` 下的 Parquet 文件（支持日分区与单文件快照表）。

    物理分区剪枝的核心入口：仅返回目录名满足 ``start_date <= date <= up_to`` 的分区文件，
    从文件列表阶段彻底阻断对未来交易日分区的磁盘扫描。
    """
    tdir = raw_dir / table
    if not tdir.exists():
        return []

    by_date: dict[str, Path] = {}
    for p in sorted(tdir.glob("date=*/data.parquet")):
        part_date = p.parent.name[5:]
        if start_date is not None and part_date < start_date:
            continue
        if up_to is not None and part_date > up_to:
            continue
        by_date[part_date] = p

    if by_date:
        return [by_date[d] for d in sorted(by_date.keys())]

    # 非日分区维表/快照表（如 stock_basic、sw_members、namechange）回退到根级 data.parquet
    flat = tdir / "data.parquet"
    if flat.exists():
        return [flat]
    return []


# 按样本分区文件路径缓存 Parquet 列集合，避免每次查 1,192 个分区时对全量文件重复 DESCRIBE 扫描
_SCHEMA_CACHE_LOCK = threading.Lock()
_SCHEMA_CACHE: OrderedDict[tuple[str, ...], frozenset[str]] = OrderedDict()
_SCHEMA_CACHE_MAX = 256


def _parquet_columns(con: Any, parquet_sql: str) -> set[str]:
    """通过 ``DESCRIBE`` 快速探测 Parquet 文件集合的实际列名，用于兼容新旧 Schema 演化。"""
    rows = con.execute(f"DESCRIBE SELECT * FROM {parquet_sql}").fetchall()
    return {str(r[0]) for r in rows}


def _parquet_columns_for_files(con: Any, files: Sequence[str]) -> set[str]:
    """仅抽样首/中/尾至多 3 个分区文件探测列名并缓存，将千日分区的元数据 I/O 压降 99%+。"""
    if not files:
        return set()
    if len(files) <= 3:
        sample = tuple(files)
    else:
        sample = tuple(dict.fromkeys((files[0], files[len(files) // 2], files[-1])))
    with _SCHEMA_CACHE_LOCK:
        cached = _SCHEMA_CACHE.get(sample)
        if cached is not None:
            _SCHEMA_CACHE.move_to_end(sample)
            return set(cached)
    sample_sql = f"read_parquet({list(sample)!r}, hive_partitioning=false, union_by_name=true)"
    cols = frozenset(_parquet_columns(con, sample_sql))
    with _SCHEMA_CACHE_LOCK:
        _SCHEMA_CACHE[sample] = cols
        _SCHEMA_CACHE.move_to_end(sample)
        while len(_SCHEMA_CACHE) > _SCHEMA_CACHE_MAX:
            _SCHEMA_CACHE.popitem(last=False)
    return set(cols)


def _query_pl(con: Any, sql: str, params: list[Any] | None = None):
    """兼容 DuckDB 1.x/2.x：使用 Relation API 零拷贝转换为 Polars DataFrame。"""
    rel = con.sql(sql, params=params) if params is not None else con.sql(sql)
    return rel.pl()


def _register_symbol_filter(con: Any, pairs: list[tuple[str, str]], view_name: str = "_sym_filter") -> None:
    """将待筛选的 ``(code, exchange)`` 联合主键列表注册为 DuckDB 临时内存表。

    相比拼接超长 SQL ``IN (...)`` 条件，使用零拷贝 Polars 视图执行哈希 INNER JOIN
    既无 SQL 参数个数上限，又能让 DuckDB 向量化引擎高效过滤全市场标的。
    """
    import polars as pl

    sym_df = pl.DataFrame(
        {
            "code": [p[0] for p in pairs],
            "exchange": [p[1] for p in pairs],
        },
        schema={"code": pl.Utf8, "exchange": pl.Utf8},
    )
    con.register(view_name, sym_df)


def _build_symbol_filter(
    con: Any,
    sym_pairs: list[tuple[str, str]],
    alias: str,
    *,
    view_registered: bool = False,
) -> tuple[str, str, list[Any], bool]:
    """为指定表别名生成最优标的过滤子句（小集合直接 WHERE 下推，大集合走哈希 JOIN 视图）。

    当标的数 ``<= 16``（如单股 K 线/周月线查询）时生成参数化 ``WHERE`` 谓词，使 DuckDB 能将
    ``(code, exchange)`` 直接下推到 Parquet 行组裁剪阶段，并同步剪除 ``adj_factor`` 中 99.98% 无关行。
    """
    if not sym_pairs:
        return "", "", [], view_registered
    if len(sym_pairs) <= 16:
        conds: list[str] = []
        params: list[Any] = []
        for code, exch in sym_pairs:
            conds.append(f"({alias}.code = ? AND {alias}.exchange = ?)")
            params.extend((code, exch))
        return "", "(" + " OR ".join(conds) + ")", params, view_registered
    if not view_registered:
        _register_symbol_filter(con, sym_pairs, "_sym_filter")
        view_registered = True
    join_alias = f"_sf_{alias}"
    join_sql = f"INNER JOIN _sym_filter {join_alias} ON {alias}.code = {join_alias}.code AND {alias}.exchange = {join_alias}.exchange"
    return join_sql, "", [], view_registered


def _amount_yuan_expr(cols: set[str], alias: str = "k") -> str:
    """生成统一以“元”为单位的成交额 SQL 表达式（自动兼容 Tushare 历史 ``amount`` 千元口径）。"""
    if "amount_yuan" in cols:
        return f"CAST({alias}.amount_yuan AS DOUBLE) AS amount_yuan"
    if "amount" in cols:
        return f"CAST({alias}.amount AS DOUBLE) * 1000.0 AS amount_yuan"
    return "0.0 AS amount_yuan"


def _amplitude_pct_expr(cols: set[str], alias: str = "k") -> str:
    """生成日振幅百分比 SQL 表达式（缺列时按 ``(high - low) / pre_close * 100`` 实时计算，无昨收则回退开盘价）。"""
    if "amplitude_pct" in cols:
        return f"CAST({alias}.amplitude_pct AS DOUBLE) AS amplitude_pct"
    return (
        f"COALESCE("
        f"ROUND(({alias}.high - {alias}.low) / "
        f"NULLIF(CASE WHEN {alias}.pre_close > 0 THEN {alias}.pre_close ELSE {alias}.open END, 0) * 100.0, 4),"
        f" 0.0) AS amplitude_pct"
    )


_BAR_DEFAULT_COLS: tuple[str, ...] = (
    "code",
    "exchange",
    "asset_type",
    "full_code",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "vol",
    "amount_yuan",
    "amplitude_pct",
    "adj_factor",
    "adj_open",
    "adj_high",
    "adj_low",
    "adj_close",
)

_DAILY_BASIC_DEFAULT_COLS: tuple[str, ...] = (
    "code",
    "exchange",
    "asset_type",
    "full_code",
    "trade_date",
    "turnover_rate",
    "turnover_rate_f",
    "volume_ratio",
    "total_share",
    "float_share",
    "free_share",
    "total_mv",
    "circ_mv",
    "source",
)

_MONEYFLOW_DEFAULT_COLS: tuple[str, ...] = (
    "code",
    "exchange",
    "asset_type",
    "full_code",
    "trade_date",
    "main_net_wan",
    "mf_turnover_wan",
    "source",
)


class PointInTimeReader:
    """防未来函数唯一入口：所有行情查询强制传入 as_of_date，物理封锁 > T 数据。

    全链路原生基于 (code, exchange, asset_type) + YYYYMMDD 查询本地行情湖，
    按需派生兼容字段 full_code = code || '.' || exchange，存储层零 ts_code。
    支持列裁剪 (columns)、DuckDB 内存/线程限制与双源资金流透明兼容。
    """

    def __init__(
        self,
        raw_dir: str | Path,
        *,
        memory_limit: str | None = None,
        threads: int | None = None,
    ) -> None:
        """初始化时点因果行情读取器。

        Args:
            raw_dir: 本地 Parquet 行情湖根目录（通常为 ``$BIGB_HOME/data/raw``）。
            memory_limit: 可选 DuckDB 内存上限（如 ``"1GB"``），缺省读取环境变量。
            threads: 可选 DuckDB 执行线程数上限，缺省读取环境变量。
        """
        self.raw_dir = Path(raw_dir)
        self._memory_limit = memory_limit
        self._threads = threads

    def _connect(self):
        """打开带有当前资源限额配置的临时 DuckDB 连接。"""
        return _open_duckdb(memory_limit=self._memory_limit, threads=self._threads)

    def _partition_files(
        self,
        table: str,
        *,
        start_date: str | None = None,
        up_to: str | None = None,
    ) -> list[str]:
        """返回指定表在 ``[start_date, up_to]`` 区间内的分区文件路径字符串列表。"""
        return [
            str(p)
            for p in list_partition_files(
                self.raw_dir,
                table,
                start_date=start_date,
                up_to=up_to,
            )
        ]

    def load_bars_up_to(
        self,
        as_of_date: str | date,
        start_date: str | date | None = None,
        symbols: Sequence[Any] | None = None,
        adj: str = "hfq",
        columns: Sequence[str] | None = None,
    ):
        """读取截止 ``as_of_date`` 的不复权日线，并按指定模式动态拼接截止 T 日可见的复权因子。

        复权模式说明：
            - ``"raw"``：不复权原价，``adj_factor`` 固定输出 1.0；
            - ``"hfq"``：后复权（``price * adj_factor``），任意历史时刻的收益率与技术形态不随未来除权漂移；
            - ``"dynamic_qfq"``：截止 ``as_of_date`` 的因果动态前复权，以单只标的截至 T 日最新可见因子
              ``base_adj`` 为分母，计算 ``price * (adj_factor / base_adj)``，绝不引入 ``> T`` 的未来除权信息。

        默认返回列：
            ``code, exchange, asset_type, full_code, trade_date, open, high, low, close, pre_close,``
            ``vol, amount_yuan, amplitude_pct, adj_factor, adj_open, adj_high, adj_low, adj_close``
        传入 ``columns`` 时仅物化所选列，显著降低内存峰值。
        """
        if adj not in {"raw", "hfq", "dynamic_qfq"}:
            raise ValueError(f"unsupported adj mode: {adj}")

        as_of_str = _to_date_str(as_of_date)
        start_str = _to_date_str(start_date) if start_date is not None else None

        # 1. 物理分区剪枝：仅枚举 <= as_of_date 的日线分区，从源头杜绝扫描未来数据
        kline_files = self._partition_files("daily_kline", start_date=start_str, up_to=as_of_str)
        if not kline_files:
            raise FileNotFoundError(f"daily_kline partitions not found <= {as_of_str}")

        # 若调用方做了列裁剪且完全未请求任何复权列，则跳过读取 adj_factor 以节省 I/O 与内存
        adj_cols_needed = columns is None or any(
            c in {"adj_factor", "adj_open", "adj_high", "adj_low", "adj_close"} for c in columns
        )
        # 关键因果边界：hfq 仅需 [start_date, T] 的因子；但 dynamic_qfq 必须回溯 <= T 全历史因子，
        # 以防某只股票在 start_date 后长期停牌导致窗口内缺失基准因子 base_adj
        adj_start = start_str if adj == "hfq" else None
        adj_files = (
            self._partition_files("adj_factor", start_date=adj_start, up_to=as_of_str)
            if (adj != "raw" and adj_cols_needed)
            else []
        )

        sym_pairs = _normalize_symbol_pairs(symbols) if symbols else []

        con = self._connect()
        try:
            # union_by_name=true 兼容历史上不同分区间的新增列演化；hive_partitioning=false 避免分区名与列冲突
            k_sql = f"read_parquet({kline_files!r}, hive_partitioning=false, union_by_name=true)"
            k_cols = _parquet_columns_for_files(con, kline_files)
            kd_expr = _duckdb_date_str_expr("k.trade_date")
            amt_expr = _amount_yuan_expr(k_cols, alias="k")
            amp_expr = _amplitude_pct_expr(k_cols, alias="k")
            atype_expr = "k.asset_type AS asset_type" if "asset_type" in k_cols else "'stock' AS asset_type"

            sym_join_sql, sym_where_sql, sym_params, sf_registered = _build_symbol_filter(con, sym_pairs, "k")

            # 行级二次因果约束：即便单文件内混有多日记录，也严格截断 <= as_of_date
            where_clauses = [f"{kd_expr} <= ?"]
            params: list[Any] = [as_of_str]
            if start_str is not None:
                where_clauses.append(f"{kd_expr} >= ?")
                params.append(start_str)
            if sym_where_sql:
                where_clauses.append(sym_where_sql)
                params.extend(sym_params)
            where_sql = " AND ".join(where_clauses)

            base_exprs: dict[str, str] = {
                "code": "k.code AS code",
                "exchange": "k.exchange AS exchange",
                "asset_type": atype_expr,
                "full_code": "(k.code || '.' || k.exchange) AS full_code",
                "trade_date": f"{kd_expr} AS trade_date",
                "open": "k.open AS open",
                "high": "k.high AS high",
                "low": "k.low AS low",
                "close": "k.close AS close",
                "pre_close": "k.pre_close AS pre_close",
                "vol": "k.vol AS vol",
                "amount_yuan": amt_expr,
                "amplitude_pct": amp_expr,
            }

            # 分支 A：不复权模式（或本地尚无复权因子分区时的安全降级）
            if adj == "raw" or not adj_files:
                exprs = {
                    **base_exprs,
                    "adj_factor": "1.0 AS adj_factor",
                    "adj_open": "k.open AS adj_open",
                    "adj_high": "k.high AS adj_high",
                    "adj_low": "k.low AS adj_low",
                    "adj_close": "k.close AS adj_close",
                }
                select_sql = _select_projection_sql(exprs, _BAR_DEFAULT_COLS, columns)
                sql = f"""
                    SELECT {select_sql}
                    FROM {k_sql} k
                    {sym_join_sql}
                    WHERE {where_sql}
                    ORDER BY k.code, k.exchange, {kd_expr}
                """
                return _query_pl(con, sql, params)

            a_sql = f"read_parquet({adj_files!r}, hive_partitioning=false, union_by_name=true)"
            ad_expr = _duckdb_date_str_expr("af.trade_date")
            a_join_sql, a_where_sym, a_sym_params, _ = _build_symbol_filter(
                con,
                sym_pairs,
                "af",
                view_registered=sf_registered,
            )
            a_where_clauses = [f"{ad_expr} <= ?", "af.adj_factor IS NOT NULL", "af.adj_factor > 0"]
            a_params: list[Any] = [as_of_str]
            if a_where_sym:
                a_where_clauses.append(a_where_sym)
                a_params.extend(a_sym_params)
            a_where_sql = " AND ".join(a_where_clauses)

            # 分支 B：后复权（HFQ），严禁对缺失或非正复权因子静默回退为 1.0（否则会造成 -90% 级别断崖），
            # 通过 INNER JOIN 仅保留有效正复权因子记录，彻底杜绝无因子标的污染指标与回测。
            if adj == "hfq":
                exprs = {
                    **base_exprs,
                    "adj_factor": "a.adj_factor AS adj_factor",
                    "adj_open": "k.open * a.adj_factor AS adj_open",
                    "adj_high": "k.high * a.adj_factor AS adj_high",
                    "adj_low": "k.low * a.adj_factor AS adj_low",
                    "adj_close": "k.close * a.adj_factor AS adj_close",
                }
                select_sql = _select_projection_sql(exprs, _BAR_DEFAULT_COLS, columns)
                sql = f"""
                    WITH a AS (
                        SELECT af.code, af.exchange, {ad_expr} AS td, af.adj_factor
                        FROM {a_sql} af
                        {a_join_sql}
                        WHERE {a_where_sql}
                    )
                    SELECT {select_sql}
                    FROM {k_sql} k
                    {sym_join_sql}
                    INNER JOIN a
                      ON k.code = a.code AND k.exchange = a.exchange AND {kd_expr} = a.td
                    WHERE {where_sql}
                    ORDER BY k.code, k.exchange, {kd_expr}
                """
                return _query_pl(con, sql, [*a_params, *params])

            # 分支 C：因果动态前复权（dynamic_qfq）
            # 在 CTE `base` 中按每只标的 (code, exchange) 取 td <= as_of_date 最新一天的正因子作为 base_adj，
            # 再以 (adj_factor / base_adj) 缩放历史 OHLC，确保 T 日价格等于真实不复权现价、零未来泄漏，
            # 且严格剔除缺失或非正复权因子行，避免 COALESCE(..., 1.0) 造成除权断崖。
            exprs = {
                **base_exprs,
                "adj_factor": "a.adj_factor AS adj_factor",
                "adj_open": "k.open * (a.adj_factor / base.base_adj) AS adj_open",
                "adj_high": "k.high * (a.adj_factor / base.base_adj) AS adj_high",
                "adj_low": "k.low * (a.adj_factor / base.base_adj) AS adj_low",
                "adj_close": "k.close * (a.adj_factor / base.base_adj) AS adj_close",
            }
            select_sql = _select_projection_sql(exprs, _BAR_DEFAULT_COLS, columns)
            sql = f"""
                WITH a AS (
                    SELECT af.code, af.exchange, {ad_expr} AS td, af.adj_factor
                    FROM {a_sql} af
                    {a_join_sql}
                    WHERE {a_where_sql}
                ),
                base AS (
                    SELECT code, exchange, adj_factor AS base_adj
                    FROM a
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY code, exchange ORDER BY td DESC) = 1
                )
                SELECT {select_sql}
                FROM {k_sql} k
                {sym_join_sql}
                INNER JOIN a
                  ON k.code = a.code AND k.exchange = a.exchange AND {kd_expr} = a.td
                INNER JOIN base
                  ON k.code = base.code AND k.exchange = base.exchange
                WHERE {where_sql}
                ORDER BY k.code, k.exchange, {kd_expr}
            """
            return _query_pl(con, sql, [*a_params, *params])
        finally:
            con.close()

    def load_daily_basic_up_to(
        self,
        as_of_date: str | date,
        start_date: str | date | None = None,
        symbols: Sequence[Any] | None = None,
        columns: Sequence[str] | None = None,
    ):
        """读取截止 as_of_date 的每日基本面与股本指标（支持 columns 投影裁剪）。

        默认返回列：
            code, exchange, asset_type, full_code, trade_date,
            turnover_rate, turnover_rate_f, volume_ratio,
            total_share, float_share, free_share, total_mv, circ_mv, source
        """
        as_of_str = _to_date_str(as_of_date)
        start_str = _to_date_str(start_date) if start_date is not None else None
        files = self._partition_files("daily_basic", start_date=start_str, up_to=as_of_str)
        if not files:
            raise FileNotFoundError(f"daily_basic partitions not found <= {as_of_str}")

        sym_pairs = _normalize_symbol_pairs(symbols) if symbols else []
        con = self._connect()
        try:
            src_sql = f"read_parquet({files!r}, hive_partitioning=false, union_by_name=true)"
            cols = _parquet_columns_for_files(con, files)
            td_expr = _duckdb_date_str_expr("t.trade_date")

            sym_join_sql, sym_where_sql, sym_params, _ = _build_symbol_filter(con, sym_pairs, "t")

            where = [f"{td_expr} <= ?"]
            params: list[Any] = [as_of_str]
            if start_str is not None:
                where.append(f"{td_expr} >= ?")
                params.append(start_str)
            if sym_where_sql:
                where.append(sym_where_sql)
                params.extend(sym_params)

            exprs: dict[str, str] = {
                "code": "t.code AS code",
                "exchange": "t.exchange AS exchange",
                "asset_type": "t.asset_type AS asset_type" if "asset_type" in cols else "'stock' AS asset_type",
                "full_code": "(t.code || '.' || t.exchange) AS full_code",
                "trade_date": f"{td_expr} AS trade_date",
                "turnover_rate": "t.turnover_rate AS turnover_rate",
                "turnover_rate_f": "t.turnover_rate_f AS turnover_rate_f",
                "volume_ratio": "t.volume_ratio AS volume_ratio",
                "total_share": (
                    "CAST(t.total_share AS DOUBLE) AS total_share"
                    if "total_share" in cols
                    else "CAST(NULL AS DOUBLE) AS total_share"
                ),
                "float_share": (
                    "CAST(t.float_share AS DOUBLE) AS float_share"
                    if "float_share" in cols
                    else "CAST(NULL AS DOUBLE) AS float_share"
                ),
                "free_share": (
                    "CAST(t.free_share AS DOUBLE) AS free_share"
                    if "free_share" in cols
                    else "CAST(NULL AS DOUBLE) AS free_share"
                ),
                "total_mv": "t.total_mv AS total_mv",
                "circ_mv": "t.circ_mv AS circ_mv",
                "source": "t.source AS source" if "source" in cols else "'tushare' AS source",
            }
            select_sql = _select_projection_sql(exprs, _DAILY_BASIC_DEFAULT_COLS, columns)
            sql = f"""
                SELECT {select_sql}
                FROM {src_sql} t
                {sym_join_sql}
                WHERE {' AND '.join(where)}
                ORDER BY t.code, t.exchange, {td_expr}
            """
            return _query_pl(con, sql, params)
        finally:
            con.close()

    def load_moneyflow_up_to(
        self,
        as_of_date: str | date,
        start_date: str | date | None = None,
        symbols: Sequence[Any] | None = None,
        *,
        tier: MoneyflowTier = "pro",
        columns: Sequence[str] | None = None,
    ):
        """透明读取双源资金流表（pro -> moneyflow；free -> moneyflow_em；auto -> 优先 moneyflow 回退 moneyflow_em）。

        始终在 DuckDB 内完成标准化与列裁剪，默认返回统一字段：
            code, exchange, asset_type, full_code, trade_date,
            main_net_wan, mf_turnover_wan, source
        （单位：万元；pro 模式下 main_net_wan 与 mf_turnover_wan 与历史公式逐 bit 一致）。
        """
        tier_norm = str(tier).strip().lower()
        if tier_norm not in {"pro", "free", "auto"}:
            raise ValueError(f"unsupported moneyflow tier: {tier!r}; expected 'pro', 'free', or 'auto'")

        as_of_str = _to_date_str(as_of_date)
        start_str = _to_date_str(start_date) if start_date is not None else None

        # 根据档位选择物理隔离的资金流表：pro 走 Tushare moneyflow，free 走东财 moneyflow_em，auto 支持自动回退
        table = "moneyflow_em" if tier_norm == "free" else "moneyflow"
        files = self._partition_files(table, start_date=start_str, up_to=as_of_str)
        if not files and tier_norm == "auto":
            table = "moneyflow_em"
            files = self._partition_files(table, start_date=start_str, up_to=as_of_str)
        if not files:
            return None

        sym_pairs = _normalize_symbol_pairs(symbols) if symbols else []
        con = self._connect()
        try:
            src_sql = f"read_parquet({files!r}, hive_partitioning=false, union_by_name=true)"
            cols = _parquet_columns(con, src_sql)
            td_expr = _duckdb_date_str_expr("t.trade_date")

            sym_join_sql = ""
            if sym_pairs:
                _register_symbol_filter(con, sym_pairs, "_sym_filter")
                sym_join_sql = "INNER JOIN _sym_filter sf ON t.code = sf.code AND t.exchange = sf.exchange"

            where = [f"{td_expr} <= ?"]
            params: list[Any] = [as_of_str]
            if start_str is not None:
                where.append(f"{td_expr} >= ?")
                params.append(start_str)

            # 双源口径对齐：Tushare 按大单+特大单净流入及四档买卖双边均值合成；东财表直接透传标准化字段
            if table == "moneyflow":
                main_net_expr = (
                    "(CAST(t.buy_lg_amount AS DOUBLE) + CAST(t.buy_elg_amount AS DOUBLE) "
                    "- CAST(t.sell_lg_amount AS DOUBLE) - CAST(t.sell_elg_amount AS DOUBLE)) AS main_net_wan"
                )
                mf_turn_expr = (
                    "((CAST(t.buy_sm_amount AS DOUBLE) + CAST(t.buy_md_amount AS DOUBLE) "
                    "+ CAST(t.buy_lg_amount AS DOUBLE) + CAST(t.buy_elg_amount AS DOUBLE) "
                    "+ CAST(t.sell_sm_amount AS DOUBLE) + CAST(t.sell_md_amount AS DOUBLE) "
                    "+ CAST(t.sell_lg_amount AS DOUBLE) + CAST(t.sell_elg_amount AS DOUBLE)) / 2.0) "
                    "AS mf_turnover_wan"
                )
                default_source = "'tushare' AS source"
            else:
                main_net_expr = (
                    "CAST(t.main_net_wan AS DOUBLE) AS main_net_wan"
                    if "main_net_wan" in cols
                    else "CAST(NULL AS DOUBLE) AS main_net_wan"
                )
                mf_turn_expr = (
                    "CAST(t.mf_turnover_wan AS DOUBLE) AS mf_turnover_wan"
                    if "mf_turnover_wan" in cols
                    else "CAST(NULL AS DOUBLE) AS mf_turnover_wan"
                )
                default_source = "'eastmoney' AS source"

            exprs: dict[str, str] = {
                "code": "t.code AS code",
                "exchange": "t.exchange AS exchange",
                "asset_type": "t.asset_type AS asset_type" if "asset_type" in cols else "'stock' AS asset_type",
                "full_code": "(t.code || '.' || t.exchange) AS full_code",
                "trade_date": f"{td_expr} AS trade_date",
                "main_net_wan": main_net_expr,
                "mf_turnover_wan": mf_turn_expr,
                "source": "t.source AS source" if "source" in cols else default_source,
            }
            # 保留原始底层扩展列（如分档买卖金额），允许调用方通过 columns 显式按需投影
            for raw_col in cols:
                if raw_col not in exprs:
                    exprs[raw_col] = f"t.{raw_col} AS {raw_col}"

            select_sql = _select_projection_sql(exprs, _MONEYFLOW_DEFAULT_COLS, columns)
            sql = f"""
                SELECT {select_sql}
                FROM {src_sql} t
                {sym_join_sql}
                WHERE {' AND '.join(where)}
                ORDER BY t.code, t.exchange, {td_expr}
            """
            return _query_pl(con, sql, params)
        finally:
            con.close()

    def load_stock_basic(self, columns: Sequence[str] | None = None):
        """读取股票基础维表，派生 full_code = code || '.' || exchange。

        默认返回列：
            code, exchange, asset_type, board, full_code,
            name, area, industry, market, list_status, list_date, delist_date, is_hs
        """
        files = list_partition_files(self.raw_dir, "stock_basic")
        if not files:
            raise FileNotFoundError(f"stock_basic parquet not found under {self.raw_dir}")
        con = self._connect()
        try:
            src_sql = f"read_parquet({[str(f) for f in files]!r}, hive_partitioning=false, union_by_name=true)"
            cols = _parquet_columns(con, src_sql)
            if columns is None:
                full_code_expr = "" if "full_code" in cols else ", (code || '.' || exchange) AS full_code"
                return _query_pl(con, f"SELECT *{full_code_expr} FROM {src_sql} ORDER BY code, exchange")

            exprs = {c: f"{c} AS {c}" for c in cols}
            if "full_code" not in exprs and "code" in cols and "exchange" in cols:
                exprs["full_code"] = "(code || '.' || exchange) AS full_code"
            select_sql = _select_projection_sql(exprs, list(columns), columns)
            return _query_pl(con, f"SELECT {select_sql} FROM {src_sql} ORDER BY code, exchange")
        finally:
            con.close()

    def load_optional_table_up_to(
        self,
        table: str,
        as_of_date: str | date,
        start_date: str | date | None = None,
        symbols: Sequence[Any] | None = None,
        columns: Sequence[str] | None = None,
    ):
        """读取任意可选日频表（index_daily / moneyflow / moneyflow_em / hist_st_flags / stk_limit / 插件表）。

        若表含 (code, exchange)，自动派生 full_code；trade_date 统一规范为 'YYYYMMDD'；支持 columns 裁剪。
        """
        as_of_str = _to_date_str(as_of_date)
        start_str = _to_date_str(start_date) if start_date is not None else None
        files = self._partition_files(table, start_date=start_str, up_to=as_of_str)
        if not files:
            return None

        sym_pairs = _normalize_symbol_pairs(symbols) if symbols else []
        con = self._connect()
        try:
            src_sql = f"read_parquet({files!r}, hive_partitioning=false, union_by_name=true)"
            cols = _parquet_columns_for_files(con, files)
            td_expr = _duckdb_date_str_expr("t.trade_date")

            has_code_exch = "code" in cols and "exchange" in cols
            sym_join_sql = ""
            sym_where_sql = ""
            sym_params: list[Any] = []
            if sym_pairs and has_code_exch:
                sym_join_sql, sym_where_sql, sym_params, _ = _build_symbol_filter(con, sym_pairs, "t")

            where = [f"{td_expr} <= ?"]
            params: list[Any] = [as_of_str]
            if start_str is not None:
                where.append(f"{td_expr} >= ?")
                params.append(start_str)
            if sym_where_sql:
                where.append(sym_where_sql)
                params.extend(sym_params)

            order_sql = f"ORDER BY t.code, t.exchange, {td_expr}" if has_code_exch else f"ORDER BY {td_expr}"
            if columns is None:
                full_code_expr = (
                    ", (t.code || '.' || t.exchange) AS full_code"
                    if (has_code_exch and "full_code" not in cols)
                    else ""
                )
                sql = f"""
                    SELECT t.* REPLACE ({td_expr} AS trade_date){full_code_expr}
                    FROM {src_sql} t
                    {sym_join_sql}
                    WHERE {' AND '.join(where)}
                    {order_sql}
                """
                return _query_pl(con, sql, params)

            exprs = {c: (f"{td_expr} AS trade_date" if c == "trade_date" else f"t.{c} AS {c}") for c in cols}
            if has_code_exch and "full_code" not in exprs:
                exprs["full_code"] = "(t.code || '.' || t.exchange) AS full_code"
            select_sql = _select_projection_sql(exprs, list(columns), columns)
            sql = f"""
                SELECT {select_sql}
                FROM {src_sql} t
                {sym_join_sql}
                WHERE {' AND '.join(where)}
                {order_sql}
            """
            return _query_pl(con, sql, params)
        finally:
            con.close()

    def load_sw_members_up_to(self, as_of_date: str | date):
        """读取申万行业成分表并按 in_date <= as_of_date 过滤（防止未来新纳入记录提前生效）。

        返回列：
            sector_code, sector_exchange, index_code,
            code, exchange, asset_type, full_code, in_date, out_date, is_new
        """
        as_of_str = _to_date_str(as_of_date)
        files = list_partition_files(self.raw_dir, "sw_members")
        if not files:
            return None
        con = self._connect()
        try:
            src_sql = f"read_parquet({[str(f) for f in files]!r}, hive_partitioning=false, union_by_name=true)"
            cols = _parquet_columns(con, src_sql)
            has_code_exch = "code" in cols and "exchange" in cols
            full_code_expr = ", (code || '.' || exchange) AS full_code" if (has_code_exch and "full_code" not in cols) else ""
            if "in_date" in cols:
                in_expr = _duckdb_date_str_expr("in_date")
                return _query_pl(
                    con,
                    f"SELECT *{full_code_expr} FROM {src_sql} WHERE (in_date IS NULL OR {in_expr} <= ?)",
                    [as_of_str],
                )
            return _query_pl(con, f"SELECT *{full_code_expr} FROM {src_sql}")
        finally:
            con.close()

    def load_namechange_up_to(self, as_of_date: str | date):
        """读取截止 as_of_date 的股票历史曾用名表（仅保留 start_date <= as_of_date）。

        返回列：
            code, exchange, asset_type, full_code, name, start_date, end_date, ann_date, change_reason
        """
        as_of_str = _to_date_str(as_of_date)
        files = list_partition_files(self.raw_dir, "namechange")
        if not files:
            return None
        con = self._connect()
        try:
            src_sql = f"read_parquet({[str(f) for f in files]!r}, hive_partitioning=false, union_by_name=true)"
            cols = _parquet_columns(con, src_sql)
            has_code_exch = "code" in cols and "exchange" in cols
            full_code_expr = ", (code || '.' || exchange) AS full_code" if (has_code_exch and "full_code" not in cols) else ""
            if "start_date" in cols:
                sd_expr = _duckdb_date_str_expr("start_date")
                return _query_pl(
                    con,
                    f"SELECT *{full_code_expr} FROM {src_sql} "
                    f"WHERE start_date IS NOT NULL AND {sd_expr} <= ? "
                    f"ORDER BY code, exchange, {sd_expr}",
                    [as_of_str],
                )
            return _query_pl(con, f"SELECT *{full_code_expr} FROM {src_sql}")
        finally:
            con.close()


class OutcomeReader:
    """【严格仅限 eval_lab 导入】读取 ``> T`` 的未来行情、复权因子与涨跌停价以回填信号收益。

    架构红线：
        ``tests/test_architecture_guards.py`` 强制校验：除 ``eval_lab`` 包及本文件外，
        项目中任何其他模块导入 ``OutcomeReader`` 均会导致测试失败，从而物理杜绝策略偷看未来。
    """

    def __init__(
        self,
        raw_dir: str | Path,
        *,
        memory_limit: str | None = None,
        threads: int | None = None,
    ) -> None:
        """初始化评估前瞻读取器。

        Args:
            raw_dir: 行情湖根目录。
            memory_limit: 可选 DuckDB 内存上限。
            threads: 可选 DuckDB 线程数上限。
        """
        self.raw_dir = Path(raw_dir)
        self._memory_limit = memory_limit
        self._threads = threads

    def _connect(self):
        """打开带有当前资源限额配置的临时 DuckDB 连接。"""
        return _open_duckdb(memory_limit=self._memory_limit, threads=self._threads)

    def load_optional_forward_table(
        self,
        table: str,
        start_date: str | date,
        end_date: str | date,
        symbols: Sequence[Any] | None = None,
        columns: Sequence[str] | None = None,
    ):
        """读取闭区间 ``[start_date, end_date]`` 内的前瞻可选表（如 ``stk_limit``、``hist_st_flags``、基准 ``index_daily``）。

        主要用于 ``eval_lab`` 回填 T+1 官方涨停价可买性判定、历史 ST 状态及相对大盘超额收益。
        当目标表不存在或窗口内无分区时返回 ``None``。
        """
        start_str = _to_date_str(start_date)
        end_str = _to_date_str(end_date)
        files = [
            str(p)
            for p in list_partition_files(
                self.raw_dir,
                table,
                start_date=start_str,
                up_to=end_str,
            )
        ]
        if not files:
            return None

        sym_pairs = _normalize_symbol_pairs(symbols) if symbols else []
        con = self._connect()
        try:
            src_sql = f"read_parquet({files!r}, hive_partitioning=false, union_by_name=true)"
            cols = _parquet_columns(con, src_sql)
            td_expr = _duckdb_date_str_expr("t.trade_date")
            has_code_exch = "code" in cols and "exchange" in cols

            sym_join_sql = ""
            if sym_pairs and has_code_exch:
                _register_symbol_filter(con, sym_pairs, "_sym_filter")
                sym_join_sql = "INNER JOIN _sym_filter sf ON t.code = sf.code AND t.exchange = sf.exchange"

            order_sql = f"ORDER BY {td_expr}, t.code, t.exchange" if has_code_exch else f"ORDER BY {td_expr}"
            if columns is None:
                full_code_expr = (
                    ", (t.code || '.' || t.exchange) AS full_code"
                    if (has_code_exch and "full_code" not in cols)
                    else ""
                )
                sql = f"""
                    SELECT t.* REPLACE ({td_expr} AS trade_date){full_code_expr}
                    FROM {src_sql} t
                    {sym_join_sql}
                    WHERE {td_expr} >= ? AND {td_expr} <= ?
                    {order_sql}
                """
                return _query_pl(con, sql, [start_str, end_str])

            exprs = {c: (f"{td_expr} AS trade_date" if c == "trade_date" else f"t.{c} AS {c}") for c in cols}
            if has_code_exch and "full_code" not in exprs:
                exprs["full_code"] = "(t.code || '.' || t.exchange) AS full_code"
            select_sql = _select_projection_sql(exprs, list(columns), columns)
            sql = f"""
                SELECT {select_sql}
                FROM {src_sql} t
                {sym_join_sql}
                WHERE {td_expr} >= ? AND {td_expr} <= ?
                {order_sql}
            """
            return _query_pl(con, sql, [start_str, end_str])
        finally:
            con.close()

    def load_forward_bars(
        self,
        start_date: str | date,
        end_date: str | date,
        symbols: Sequence[Any] | None = None,
        columns: Sequence[str] | None = None,
    ):
        """读取闭区间 ``[start_date, end_date]`` 内的前瞻日线并拼接后复权（HFQ）价格。

        同时保留原始不复权 OHLC（供 ``is_t1_buyable`` 校验真实涨跌停价）与后复权 ``adj_*``
        （供 ``eval_lab`` 精确计算跨分红除权窗口的 1/3/5/15/20 日连续收益与最大回撤）。
        """
        start_str = _to_date_str(start_date)
        end_str = _to_date_str(end_date)
        k_files = [
            str(p)
            for p in list_partition_files(
                self.raw_dir,
                "daily_kline",
                start_date=start_str,
                up_to=end_str,
            )
        ]
        a_files = [
            str(p)
            for p in list_partition_files(
                self.raw_dir,
                "adj_factor",
                start_date=start_str,
                up_to=end_str,
            )
        ]
        if not k_files:
            raise FileNotFoundError("daily_kline partitions not found for OutcomeReader")

        sym_pairs = _normalize_symbol_pairs(symbols) if symbols else []
        con = self._connect()
        try:
            k_sql = f"read_parquet({k_files!r}, hive_partitioning=false, union_by_name=true)"
            k_cols = _parquet_columns(con, k_sql)
            kd_expr = _duckdb_date_str_expr("k.trade_date")
            amt_expr = _amount_yuan_expr(k_cols, alias="k")
            amp_expr = _amplitude_pct_expr(k_cols, alias="k")
            atype_expr = "k.asset_type AS asset_type" if "asset_type" in k_cols else "'stock' AS asset_type"

            sym_join_sql = ""
            if sym_pairs:
                _register_symbol_filter(con, sym_pairs, "_sym_filter")
                sym_join_sql = "INNER JOIN _sym_filter sf ON k.code = sf.code AND k.exchange = sf.exchange"

            where_sql = f"{kd_expr} >= ? AND {kd_expr} <= ?"
            params: list[Any] = [start_str, end_str]

            base_exprs: dict[str, str] = {
                "code": "k.code AS code",
                "exchange": "k.exchange AS exchange",
                "asset_type": atype_expr,
                "full_code": "(k.code || '.' || k.exchange) AS full_code",
                "trade_date": f"{kd_expr} AS trade_date",
                "open": "k.open AS open",
                "high": "k.high AS high",
                "low": "k.low AS low",
                "close": "k.close AS close",
                "pre_close": "k.pre_close AS pre_close",
                "vol": "k.vol AS vol",
                "amount_yuan": amt_expr,
                "amplitude_pct": amp_expr,
            }

            if not a_files:
                exprs = {
                    **base_exprs,
                    "adj_factor": "1.0 AS adj_factor",
                    "adj_open": "k.open AS adj_open",
                    "adj_high": "k.high AS adj_high",
                    "adj_low": "k.low AS adj_low",
                    "adj_close": "k.close AS adj_close",
                }
                select_sql = _select_projection_sql(exprs, _BAR_DEFAULT_COLS, columns)
                sql = f"""
                    SELECT {select_sql}
                    FROM {k_sql} k
                    {sym_join_sql}
                    WHERE {where_sql}
                    ORDER BY k.code, k.exchange, {kd_expr}
                """
                return _query_pl(con, sql, params)

            a_sql = f"read_parquet({a_files!r}, hive_partitioning=false, union_by_name=true)"
            ad_expr = _duckdb_date_str_expr("trade_date")
            # 严格剔除缺失或非正复权因子行，避免评估回填收益出现 -90% 级别假断崖
            exprs = {
                **base_exprs,
                "adj_factor": "a.adj_factor AS adj_factor",
                "adj_open": "k.open * a.adj_factor AS adj_open",
                "adj_high": "k.high * a.adj_factor AS adj_high",
                "adj_low": "k.low * a.adj_factor AS adj_low",
                "adj_close": "k.close * a.adj_factor AS adj_close",
            }
            select_sql = _select_projection_sql(exprs, _BAR_DEFAULT_COLS, columns)
            sql = f"""
                WITH a AS (
                    SELECT code, exchange, {ad_expr} AS td, adj_factor
                    FROM {a_sql}
                    WHERE adj_factor IS NOT NULL AND adj_factor > 0
                )
                SELECT {select_sql}
                FROM {k_sql} k
                {sym_join_sql}
                INNER JOIN a
                  ON k.code = a.code AND k.exchange = a.exchange AND {kd_expr} = a.td
                WHERE {where_sql}
                ORDER BY k.code, k.exchange, {kd_expr}
            """
            return _query_pl(con, sql, params)
        finally:
            con.close()
