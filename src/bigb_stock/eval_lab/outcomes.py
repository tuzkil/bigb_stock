"""信号事后收益追踪与多周期表现回填模块。

所属层级：``eval_lab`` 离线事后评测层。
架构隔离红线：
- 本模块通过 ``OutcomeReader`` 访问信号日之后的未来行情、指数、官方涨跌停与历史 ST 数据；
- 架构守卫（``test_only_eval_lab_imports_outcome_reader``）强制限定 **仅 ``eval_lab`` 允许使用 ``OutcomeReader``**，
  严禁在 ``signal/``、``ranker/`` 或在线业务层引用，以彻底隔离前视偏差。

核心业务规则：
1. 严格以信号次一交易日（T+1）开盘价作为真实建仓基准价，检验 A 股涨跌停与一字板/停牌可买性；
2. 持仓期间收益与最大浮盈/回撤采用复权价（``adj_*``）计算，消除除权除息跳空导致的虚假收益失真；
3. 支持按月或按日横截面打标 Top 20% 大涨组，并叠加正收益底线保护；
4. 拼接快照表与收益表时显式将未来收益列重命名为 ``fwd_ret_*``，防止与快照中的历史动量列（如 ``ret_20d``）重名冲突。
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.core.contracts import SignalOutcome
from bigb_stock.core.pit_reader import OutcomeReader
from bigb_stock.ingest.storage import write_parquet_atomic
from bigb_stock.markets import CNAStockMarket


def _row_full_code(row: dict[str, Any]) -> str:
    """从记录字典中提取标准化完整证券代码（``CODE.EXCHANGE``），缺失时按联合键拼接。"""
    fc = str(row.get("full_code") or "").strip()
    if fc:
        return fc
    code = str(row.get("code") or "").strip()
    exch = str(row.get("exchange") or "").strip().upper()
    return f"{code}.{exch}" if (code and exch) else ""


def compute_signal_outcome_from_forward_bars(
    symbol: str,
    signal_date: str,
    forward_bars: list[dict[str, Any]],
    index_forward_bars: list[dict[str, Any]] | None = None,
    is_st_on_t1: bool = False,
    official_limit_up_t1: float | None = None,
    market_spec: CNAStockMarket | None = None,
    *,
    list_date: str | None = None,
    trading_dates: Sequence[str] | None = None,
) -> SignalOutcome:
    """以严格的 T+1 开盘价为成交基准回填 1/3/5/15/20 日收益、窗口极值与指数超额收益。

    参数：
    - ``symbol``: 完整证券代码（如 ``000001.SZ``）；
    - ``signal_date``: 信号产生日（``YYYYMMDD`` 或 ``YYYY-MM-DD``）；
    - ``forward_bars``: 包含信号日之后行情的 K 线字典列表（内部会严格过滤 ``trade_date > signal_date``）；
    - ``index_forward_bars``: 可选基准指数未来行情列表，用于计算 5d/20d 超额收益；
    - ``is_st_on_t1``: 该标的在 T+1 交易日是否处于历史 ST 状态（影响涨跌停幅度判定）；
    - ``official_limit_up_t1``: 可选 T+1 官方涨停价（来自 ``stk_limit``），优先于估算值判定一字板不可买；
    - ``market_spec``: A 股交易规则实例，默认使用 ``CNAStockMarket()``。

    返回：标准化 ``SignalOutcome`` 记录（状态可为 ``pending`` / ``unbuyable`` / ``complete``）。
    """
    mkt = market_spec or CNAStockMarket()
    sd_clean = signal_date.replace("-", "")
    # 严格剔除信号日当日及更早 K 线，确保 future[0] 精确对应 T+1 交易日
    future = sorted(
        [b for b in forward_bars if str(b["trade_date"]).replace("-", "") > sd_clean],
        key=lambda b: str(b["trade_date"]),
    )
    if not future:
        # 尚未有次日行情（如刚收盘的新信号），标记为待回填状态
        return SignalOutcome(
            symbol=symbol,
            signal_date=sd_clean,
            t1_buyable=False,
            t1_status="no_next_session",
            label_status="pending",
        )

    # T+1 可买性检验必须使用未复权原始价格与交易所官方涨跌停价对照
    t1 = future[0]
    raw_o = float(t1.get("open") or 0.0)
    raw_h = float(t1.get("high") or 0.0)
    raw_l = float(t1.get("low") or 0.0)
    raw_c = float(t1.get("close") or 0.0)
    raw_pc = float(t1.get("pre_close") or 0.0)

    t1_trade_date = str(t1.get("trade_date") or "").replace("-", "")[:8] or None
    t1_name = str(t1.get("name") or "") or None
    t1_list_date = list_date or (str(t1.get("list_date") or "") or None)
    buyable, reason = mkt.is_t1_buyable(
        open_price=raw_o,
        high_price=raw_h,
        low_price=raw_l,
        close_price=raw_c,
        pre_close=raw_pc,
        symbol=symbol,
        is_st=is_st_on_t1,
        official_limit_up=official_limit_up_t1,
        trade_date=t1_trade_date,
        name=t1_name,
        list_date=t1_list_date,
        trading_dates=trading_dates,
    )
    # 建仓基准价优先采用复权开盘价（adj_open），保证后续多周期收益计算在统一复权尺度下无跳空漂移
    t1_open_adj = float(t1.get("adj_open") or raw_o)
    if not buyable or t1_open_adj <= 0:
        return SignalOutcome(
            symbol=symbol,
            signal_date=sd_clean,
            t1_buyable=False,
            t1_status=reason,
            t1_open_adj=t1_open_adj,
            label_status="unbuyable",
        )

    def _ret_at(horizon: int) -> float | None:
        """计算持仓满 ``horizon`` 个交易日（相对 T+1 开盘价）的收盘收益率（%）。"""
        if len(future) < horizon:
            return None
        c_k = float(future[horizon - 1].get("adj_close") or future[horizon - 1]["close"])
        return round((c_k / t1_open_adj - 1.0) * 100.0, 2)

    def _window_extrema(horizon: int) -> tuple[float | None, float | None]:
        """计算 T+1 至 T+horizon 窗口内相对买入价的最大浮盈（MFE）与最大回撤（MAE）（%）。"""
        if len(future) < horizon:
            return None, None
        sub = future[:horizon]
        max_h = max(float(b.get("adj_high") or b["high"]) for b in sub)
        min_l = min(float(b.get("adj_low") or b["low"]) for b in sub)
        return (
            round((max_h / t1_open_adj - 1.0) * 100.0, 2),
            round((min_l / t1_open_adj - 1.0) * 100.0, 2),
        )

    r1 = _ret_at(1)
    r3 = _ret_at(3)
    r5 = _ret_at(5)
    r15 = _ret_at(15)
    r20 = _ret_at(20)
    mg5, md5 = _window_extrema(5)
    mg20, md20 = _window_extrema(20)

    # 相对基准指数（默认沪深 300）的 5d / 20d 超额收益：按精确交易日对齐，防止个股停牌导致日期错位
    excess_5d = None
    excess_20d = None
    if index_forward_bars:
        idx_future = sorted(
            [b for b in index_forward_bars if str(b["trade_date"]).replace("-", "") > sd_clean],
            key=lambda b: str(b["trade_date"]),
        )
        idx_by_date = {str(b["trade_date"]).replace("-", ""): b for b in idx_future}
        t1_date = str(t1["trade_date"]).replace("-", "")
        t1_idx = idx_by_date.get(t1_date) or (idx_future[0] if idx_future else None)
        if t1_idx is not None and float(t1_idx.get("open") or 0.0) > 0:
            idx_o = float(t1_idx["open"])
            if r5 is not None and len(future) >= 5:
                d5 = str(future[4]["trade_date"]).replace("-", "")
                bar5 = idx_by_date.get(d5) or (idx_future[4] if len(idx_future) >= 5 else None)
                if bar5 is not None:
                    idx_r5 = (float(bar5["close"]) / idx_o - 1.0) * 100.0
                    excess_5d = round(r5 - idx_r5, 2)
            if r20 is not None and len(future) >= 20:
                d20 = str(future[19]["trade_date"]).replace("-", "")
                bar20 = idx_by_date.get(d20) or (idx_future[19] if len(idx_future) >= 20 else None)
                if bar20 is not None:
                    idx_r20 = (float(bar20["close"]) / idx_o - 1.0) * 100.0
                    excess_20d = round(r20 - idx_r20, 2)

    # 仅当最长主评测周期（20 交易日）收益回填完结时标记为 complete，否则保持 pending 以便后续增量重算
    label_status = "complete" if r20 is not None else "pending"
    return SignalOutcome(
        symbol=symbol,
        signal_date=sd_clean,
        t1_buyable=True,
        t1_status="buyable",
        t1_open_adj=round(t1_open_adj, 4),
        ret_1d=r1,
        ret_3d=r3,
        ret_5d=r5,
        ret_15d=r15,
        ret_20d=r20,
        max_gain_5d=mg5,
        max_drawdown_5d=md5,
        max_gain_20d=mg20,
        max_drawdown_20d=md20,
        excess_ret_5d=excess_5d,
        excess_ret_20d=excess_20d,
        label_status=label_status,
    )


def tag_top20_labels(
    outcomes: list[SignalOutcome],
    period_mode: str = "month",
    min_positive_return: float = 0.0,
) -> list[SignalOutcome]:
    """分阶段（按月或按日）横截面排名前 20% 标记为大涨组，同时叠加正收益保护。

    说明：
    - 在同一时间桶（自然月 ``YYYYMM`` 或交易日 ``YYYYMMDD``）内独立计算 80% 分位阈值，
      避免牛市与熊市混合排名导致跨周期分布偏移；
    - 额外要求 ``val > min_positive_return``，防止系统性单边下跌月份把“亏得最少的负收益票”误标为大涨正样本。
    """
    def _bucket(sd: str) -> str:
        """将信号日期归入按月（YYYYMM）或按日（YYYYMMDD）横截面分组键。"""
        s = sd.replace("-", "")
        return s[:6] if period_mode == "month" else s

    for ret_attr, tag_attr in (("ret_5d", "is_top20_5d"), ("ret_20d", "is_top20_20d")):
        groups: dict[str, list[SignalOutcome]] = {}
        for o in outcomes:
            # 仅统计 T+1 可买且对应周期收益已回填完成的记录
            if o.t1_buyable and getattr(o, ret_attr) is not None:
                groups.setdefault(_bucket(o.signal_date), []).append(o)
        for bucket_items in groups.values():
            vals = sorted(float(getattr(x, ret_attr)) for x in bucket_items)
            # 当桶内样本数 >= 5 时取严格 80% 分位边界，小样本桶时确保至少定位到最高值
            cutoff_idx = max(0, int(len(vals) * 0.8) - (1 if len(vals) >= 5 else 0))
            threshold = vals[cutoff_idx]
            for x in bucket_items:
                val = float(getattr(x, ret_attr))
                setattr(x, tag_attr, (val >= threshold) and (val > min_positive_return))
    return outcomes


def backfill_outcomes_in_memory(
    snap_rows: list[dict[str, Any]],
    forward_bars_by_sym: dict[str, list[dict[str, Any]]],
    index_forward_bars: list[dict[str, Any]] | None = None,
    limit_map: dict[tuple[str, str], float] | None = None,
    st_map: dict[tuple[str, str], bool] | None = None,
) -> list[SignalOutcome]:
    """纯内存批量回填逻辑：串联 T+1 官方涨跌停、历史 ST 与大盘超额收益，并统一打标 Top 20%。

    将纯计算逻辑与 Parquet/DuckDB IO 解耦，便于单测直接构造合成行情验证边界条件。
    """
    lim_lookup = limit_map or {}
    st_lookup = st_map or {}
    outcomes: list[SignalOutcome] = []
    for s in snap_rows:
        sym = str(s["symbol"])
        sd = str(s["signal_date"]).replace("-", "")
        sym_bars = forward_bars_by_sym.get(sym, [])
        # 定位该标的严格晚于信号日的首根 K 线（即 T+1 日），用于精确匹配当日 ST 与涨停价
        t1_bar = next(
            (b for b in sorted(sym_bars, key=lambda x: str(x["trade_date"])) if str(b["trade_date"]).replace("-", "") > sd),
            None,
        )
        t1_date = str(t1_bar["trade_date"]).replace("-", "") if t1_bar else ""
        is_st_t1 = st_lookup.get((sym, t1_date), False) if t1_date else False
        off_lim_t1 = lim_lookup.get((sym, t1_date)) if t1_date else None

        outcomes.append(
            compute_signal_outcome_from_forward_bars(
                symbol=sym,
                signal_date=sd,
                forward_bars=sym_bars,
                index_forward_bars=index_forward_bars,
                is_st_on_t1=is_st_t1,
                official_limit_up_t1=off_lim_t1,
            )
        )
    return tag_top20_labels(outcomes)


class OutcomeBackfiller:
    """利用 OutcomeReader 批量回填信号快照的未来表现，输出 artifacts/signal_outcomes.parquet。

    仅在离线事后评估任务中实例化，严禁将其实例或所依赖的 ``OutcomeReader`` 透传至在线选股引擎。
    """

    def __init__(self, outcome_reader: OutcomeReader, artifacts_dir: str | Path = "artifacts") -> None:
        """初始化回填器，注入仅限 ``eval_lab`` 使用的 ``OutcomeReader`` 及产物目录路径。"""
        self.reader = outcome_reader
        self.artifacts_dir = Path(artifacts_dir)

    def backfill_from_snapshots(
        self,
        start_date: str,
        end_date: str,
        benchmark_index: str = "000300.SH",
    ) -> Path:
        """扫描 ``artifacts/signals_snapshot`` 全量历史分区并回填至 ``signal_outcomes.parquet``。

        参数：
        - ``start_date`` / ``end_date``: 需加载的未来行情日期范围（应覆盖最晚信号日之后至少 20 个交易日）；
        - ``benchmark_index``: 超额收益对比基准指数代码（默认沪深 300 ``000300.SH``）。

        返回：原子写入完成后的 ``signal_outcomes.parquet`` 文件路径。
        """
        import polars as pl

        snap_files = sorted((self.artifacts_dir / "signals_snapshot").glob("date=*/data.parquet"))
        if not snap_files:
            raise FileNotFoundError("no signals_snapshot files found under artifacts/signals_snapshot")

        snaps = pl.read_parquet([str(p) for p in snap_files])
        snap_rows = snaps.to_dicts()
        symbols = sorted({r["symbol"] for r in snap_rows})
        # 仅加载快照中涉及标的的未来行情，控制内存峰值
        fwd_df = self.reader.load_forward_bars(start_date=start_date, end_date=end_date, symbols=symbols)

        by_sym: dict[str, list[dict[str, Any]]] = {}
        for row in fwd_df.to_dicts():
            fc = _row_full_code(row)
            if fc:
                by_sym.setdefault(fc, []).append(row)

        # 接入基准指数、官方涨跌停与历史 ST 辅助表（表缺失时优雅降级，不阻断回填）
        index_bars: list[dict[str, Any]] = []
        idx_pl = self.reader.load_optional_forward_table(
            "index_daily",
            start_date=start_date,
            end_date=end_date,
            symbols=[benchmark_index],
        )
        if idx_pl is not None and not idx_pl.is_empty():
            for row in idx_pl.to_dicts():
                if _row_full_code(row) == benchmark_index:
                    index_bars.append({**row, "trade_date": str(row.get("trade_date")).replace("-", "")[:8]})

        limit_map: dict[tuple[str, str], float] = {}
        lim_pl = self.reader.load_optional_forward_table("stk_limit", start_date=start_date, end_date=end_date)
        if lim_pl is not None and not lim_pl.is_empty():
            for row in lim_pl.to_dicts():
                td_s = str(row.get("trade_date")).replace("-", "")[:8]
                fc = _row_full_code(row)
                up_val = float(row.get("up_limit") or 0.0)
                if fc and up_val > 0:
                    limit_map[(fc, td_s)] = up_val

        st_map: dict[tuple[str, str], bool] = {}
        st_pl = self.reader.load_optional_forward_table("hist_st_flags", start_date=start_date, end_date=end_date)
        if st_pl is not None and not st_pl.is_empty():
            for row in st_pl.to_dicts():
                td_s = str(row.get("trade_date")).replace("-", "")[:8]
                fc = _row_full_code(row)
                if fc:
                    st_map[(fc, td_s)] = bool(row.get("is_st", False))

        outcomes = backfill_outcomes_in_memory(
            snap_rows=snap_rows,
            forward_bars_by_sym=by_sym,
            index_forward_bars=index_bars or None,
            limit_map=limit_map,
            st_map=st_map,
        )
        out_path = self.artifacts_dir / "signal_outcomes.parquet"
        write_parquet_atomic(out_path, [o.to_dict() for o in outcomes])
        logger.info(f"回填完成: {len(outcomes)} 条记录 → {out_path}")
        return out_path


def join_snapshots_and_outcomes(snaps_df, outcomes_df):
    """安全拼接信号快照与未来表现表，将未来收益列显式重命名为 fwd_ret_*，防止与历史特征 ret_20d 同名冲突。

    防错意图：
    - 信号快照（``signals_snapshot``）包含信号当日的历史动量特征（如 ``ret_5d``/``ret_20d``）；
    - 事后结果表（``signal_outcomes``）同样使用 ``ret_5d``/``ret_20d`` 记录信号之后的前向收益；
    - 通过强制改名为 ``fwd_ret_*`` 并剔除连接键之外的重复元信息列，杜绝下游归因或训练误将未来收益当历史特征使用。
    """
    rename_map = {
        old: new
        for old, new in (
            ("ret_1d", "fwd_ret_1d"),
            ("ret_3d", "fwd_ret_3d"),
            ("ret_5d", "fwd_ret_5d"),
            ("ret_15d", "fwd_ret_15d"),
            ("ret_20d", "fwd_ret_20d"),
        )
        if old in outcomes_df.columns
    }
    clean_out = outcomes_df.drop(["schema_version"], strict=False).rename(rename_map)
    keys = {"market", "symbol", "signal_date"}
    # 剔除除主键外与快照重名的列，避免 Polars join 产生 *_right 脏列
    overlap = (set(snaps_df.columns) & set(clean_out.columns)) - keys
    if overlap:
        clean_out = clean_out.drop(sorted(overlap))
    return snaps_df.join(clean_out, on=["market", "symbol", "signal_date"], how="inner")
