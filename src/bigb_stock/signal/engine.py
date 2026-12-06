"""严格因果海选与信号特征快照生成引擎（Signal Engine）。

所属层级：signal 编排调度层。
核心数据流：
1. 通过 `PointInTimeReader` 严格按 `<= T` 窗口读取后复权行情、日基本面、历史 ST 标记
   以及申万行业指数/历史成分表；
2. 对每日可交易合格池执行基础流动性/市值/次新/ST/连板硬门槛过滤；
3. 计算单股因果特征、板块 5 日强度与全池横截面 RPS，筛选出触发量价或 EMA20 信号的标的；
4. 将每日 `SignalSnapshot` 列表原子写入 `artifacts/signals_snapshot/date=YYYYMMDD/data.parquet`。

批量回跑优化（`scan_range`）：一次加载区间历史表后，为每只股票维护单调递增指针 `ptrs[sym]`
按日期步进切片，既避免每日重复读盘 I/O，又保证任意回测日绝对不可见未来 K 线。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.core.contracts import SignalSnapshot
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic
from bigb_stock.markets import CNAStockMarket
from bigb_stock.signal.features import (
    assign_cross_sectional_rps,
    compute_sector_strength_for_date,
    compute_single_stock_features,
)


def _row_full_code(row: dict[str, Any]) -> str:
    """从记录字典中提取规范的证券完整代码（优先 `full_code`，兼容联合键 `code`+`exchange`）。"""
    fc = str(row.get("full_code") or "").strip()
    if fc:
        return fc
    code = str(row.get("code") or "").strip()
    exch = str(row.get("exchange") or "").strip().upper()
    if code and exch:
        return f"{code}.{exch}"
    return ""


class SignalEngine:
    """严格 <= T 的海选与特征快照生成引擎。

    架构红线：
    - 仅允许通过 PointInTimeReader(as_of_date=T) 访问行情；
    - 严禁 import eval_lab / review / monitor；
    - 统一解决历史 ST 未来函数（优先 hist_st_flags）与成交额单位问题（5000 万元 = 50,000,000 元）。
    """

    def __init__(
        self,
        reader: PointInTimeReader,
        artifacts_dir: str | Path = "artifacts",
        min_circ_mv_wan: float = 200_000.0,  # 20 亿元（单位：万元）
        min_avg_amount_yuan: float = 50_000_000.0,  # 5000 万元（单位：元）
        min_list_days: int = 60,
        max_limit_up_streak: int = 3,
        main_board_only: bool = True,
        strategy_version: str = "v2.0",
    ) -> None:
        """初始化海选引擎及其流动性、市值、次新与连板过滤参数。

        Args:
            reader: 严格因果数据湖读取器（PointInTimeReader）。
            artifacts_dir: 信号快照产物输出根目录（默认 "artifacts"）。
            min_circ_mv_wan: 最低流通市值门槛（万元，默认 20 亿元）。
            min_avg_amount_yuan: 最低近 20 日日均成交额门槛（元，默认 5000 万元）。
            min_list_days: 最低上市自然日天数（过滤次新股，默认 60 天）。
            max_limit_up_streak: 允许的最大连续涨停板数（过滤高位妖股接盘，默认 3 板）。
            main_board_only: 是否仅扫描沪深主板标的（默认 True）。
            strategy_version: 写入快照元信息的策略版本标签。
        """
        self.reader = reader
        self.artifacts_dir = Path(artifacts_dir)
        self.min_circ_mv_wan = min_circ_mv_wan
        self.min_avg_amount_yuan = min_avg_amount_yuan
        self.min_list_days = min_list_days
        self.max_limit_up_streak = max_limit_up_streak
        self.main_board_only = main_board_only
        self.strategy_version = strategy_version
        self._market = CNAStockMarket()

    def _prepare_universe_inputs(
        self,
        as_of_date: str,
        start_date: str,
    ) -> tuple[
        dict[str, dict[str, Any]],
        dict[str, list[dict[str, Any]]],
        dict[str, str],
        dict[str, list[bool]],
        dict[str, list[dict[str, Any]]],
        list[dict[str, Any]],
    ]:
        """批量加载并拼接区间 `[start_date, as_of_date]` 内的多源底层数据。

        内部完成：合法股票池初筛、日基本面与历史 ST 标记对齐、成交额元单位归一化、
        每日全市场涨跌家数统计（用于市场宽度）以及申万指数/历史成分整理。

        Args:
            as_of_date: 严格截止日期（YYYYMMDD），不允许读取该日之后的任何记录。
            start_date: 回溯起始日期（YYYYMMDD）。

        Returns:
            六元组 `(basic_map, by_sym, symbol_to_industry, daily_adv_decl, sw_index_by_code, sw_members_rows)`。
        """
        bars_pl = self.reader.load_bars_up_to(as_of_date=as_of_date, start_date=start_date, adj="hfq")
        basic_pl = self.reader.load_stock_basic()
        dbasic_pl = self.reader.load_daily_basic_up_to(as_of_date=as_of_date, start_date=start_date)
        hist_st_pl = self.reader.load_optional_table_up_to("hist_st_flags", as_of_date=as_of_date, start_date=start_date)
        sw_index_pl = self.reader.load_optional_table_up_to("sw_index", as_of_date=as_of_date, start_date=start_date)
        sw_members_pl = self.reader.load_sw_members_up_to(as_of_date=as_of_date)

        # 按板块规则筛选合法股票池并建立静态基础信息与行业映射
        basic_map: dict[str, dict[str, Any]] = {}
        symbol_to_industry: dict[str, str] = {}
        for row in basic_pl.to_dicts():
            sym = _row_full_code(row)
            if not sym or not self._market.is_eligible_universe(sym, main_board_only=self.main_board_only):
                continue
            basic_map[sym] = row
            symbol_to_industry[sym] = str(row.get("industry") or "")

        if bars_pl.is_empty():
            return basic_map, {}, symbol_to_industry, {}, {}, []

        db_map: dict[tuple[str, str], dict[str, Any]] = {}
        for row in dbasic_pl.to_dicts():
            td_s = str(row.get("trade_date")).replace("-", "")[:8]
            sym = _row_full_code(row)
            if sym:
                db_map[(sym, td_s)] = row

        st_map: dict[tuple[str, str], bool] = {}
        if hist_st_pl is not None and not hist_st_pl.is_empty():
            for row in hist_st_pl.to_dicts():
                td_s = str(row.get("trade_date")).replace("-", "")[:8]
                sym = _row_full_code(row)
                if sym:
                    st_map[(sym, td_s)] = bool(row.get("is_st", False))

        # 逐条拼接每日 K 线与日基本面/历史 ST，并顺手累计每日市场涨跌状态（用于计算 20 日市场宽度）
        by_sym: dict[str, list[dict[str, Any]]] = {}
        daily_adv_decl: dict[str, list[bool]] = {}
        for row in bars_pl.to_dicts():
            sym = _row_full_code(row)
            if sym not in basic_map:
                continue
            td_s = str(row["trade_date"]).replace("-", "")[:8]
            db_row = db_map.get((sym, td_s), {})
            # 优先使用历史逐日 ST 标记（hist_st_flags）消除未来退市/摘帽信息泄漏；缺失时退回当前名称检查
            if (sym, td_s) in st_map:
                is_st = st_map[(sym, td_s)]
            else:
                is_st = "ST" in str(basic_map[sym].get("name", "")).upper()

            # 统一成交额单位为“元”：优先使用归一化列 amount_yuan，否则将 Tushare 千元列乘以 1000
            amt_yuan = float(
                row.get("amount_yuan")
                if row.get("amount_yuan") is not None
                else float(row.get("amount") or 0.0) * 1000.0
            )
            merged = {
                **row,
                "trade_date": td_s,
                "name": basic_map[sym].get("name", ""),
                "industry": symbol_to_industry[sym],
                "turnover_rate": db_row.get("turnover_rate", 0.0),
                "circ_mv": db_row.get("circ_mv", 0.0),
                "amount_yuan": amt_yuan,
                "is_st": is_st,
            }
            by_sym.setdefault(sym, []).append(merged)
            pc = float(row.get("pre_close") or 0.0)
            c = float(row.get("close") or 0.0)
            if pc > 0 and c > 0:
                daily_adv_decl.setdefault(td_s, []).append(c > pc)

        for sym_bars in by_sym.values():
            sym_bars.sort(key=lambda r: r["trade_date"])

        sw_index_by_code: dict[str, list[dict[str, Any]]] = {}
        if sw_index_pl is not None and not sw_index_pl.is_empty():
            for r in sw_index_pl.to_dicts():
                code = _row_full_code(r) or str(r.get("index_code") or "")
                if code:
                    r["trade_date"] = str(r.get("trade_date") or "").replace("-", "")[:8]
                    sw_index_by_code.setdefault(code, []).append(r)
            for rows in sw_index_by_code.values():
                rows.sort(key=lambda x: x["trade_date"])

        sw_members_rows = sw_members_pl.to_dicts() if sw_members_pl is not None and not sw_members_pl.is_empty() else []
        return basic_map, by_sym, symbol_to_industry, daily_adv_decl, sw_index_by_code, sw_members_rows

    def _build_snapshots_for_date(
        self,
        td_clean: str,
        basic_map: dict[str, dict[str, Any]],
        sliced_by_sym: dict[str, list[dict[str, Any]]],
        symbol_to_industry: dict[str, str],
        market_breadth20: float,
        sw_index_by_code: dict[str, list[dict[str, Any]]],
        sw_members_rows: list[dict[str, Any]],
        write_snapshot: bool = True,
    ) -> list[SignalSnapshot]:
        """针对单个交易日 `td_clean` 的已截断历史切片构建并可选落盘信号快照。

        关键顺序保证：
        1. 先在全合格股票池上过滤停牌/次新/ST/低市值/低流动性/超限连板并计算特征；
        2. 对全合格池统一计算横截面 RPS20/RPS60，确保分位排名覆盖整个可交易宇宙；
        3. 最后仅保留触发入场信号（`entry_source != "none"`）的标的生成 SignalSnapshot。

        Args:
            td_clean: 清洗后的 8 位交易日（YYYYMMDD）。
            basic_map: 合法标的静态信息字典。
            sliced_by_sym: 严格截断至 `<= td_clean` 的个股 K 线历史切片。
            symbol_to_industry: 标的到基础行业的映射。
            market_breadth20: 当日全市场近 20 日上涨宽度均值。
            sw_index_by_code: 严格截断至 `<= td_clean` 的申万行业指数数据。
            sw_members_rows: 申万动态成分记录列表。
            write_snapshot: 是否将非空快照原子写入 Parquet 分区文件。

        Returns:
            按量比降序、证券代码升序排列的 SignalSnapshot 列表。
        """
        td_dt = datetime.strptime(td_clean, "%Y%m%d").date()
        sector_map = compute_sector_strength_for_date(
            target_date=td_clean,
            stock_bars_by_symbol=sliced_by_sym,
            symbol_to_industry=symbol_to_industry,
            sw_index_by_code=sw_index_by_code or None,
            sw_members_rows=sw_members_rows or None,
        )

        universe_features: list[dict[str, Any]] = []
        for sym, sym_bars in sliced_by_sym.items():
            # 仅处理当日有真实交易记录的标的（自动排除停牌股）
            if not sym_bars or sym_bars[-1]["trade_date"] != td_clean:
                continue
            # 次新股与最小 K 线长度双保险校验：历史 bar 数不足时进一步检查上市自然日天数
            if len(sym_bars) < max(22, self.min_list_days):
                list_dt_raw = str(basic_map[sym].get("list_date") or "").replace("-", "")[:8]
                if not list_dt_raw or len(sym_bars) < 22:
                    continue
                if (td_dt - datetime.strptime(list_dt_raw, "%Y%m%d").date()).days < self.min_list_days:
                    continue

            latest = sym_bars[-1]
            # 剔除 ST 风险警示股与流通市值低于门槛的小微盘股
            if latest["is_st"]:
                continue
            if float(latest.get("circ_mv") or 0.0) < self.min_circ_mv_wan:
                continue

            # 流动性过滤：近 20 日平均成交额低于门槛（默认 5000 万元）直接剔除
            recent_20_amts = [float(b["amount_yuan"]) for b in sym_bars[-20:]]
            avg_amt = sum(recent_20_amts) / len(recent_20_amts) if recent_20_amts else 0.0
            if avg_amt < self.min_avg_amount_yuan:
                continue

            sec_code, sec_ret_5d, sec_rps = sector_map.get(sym, (symbol_to_industry.get(sym, ""), 0.0, 50.0))
            feat = compute_single_stock_features(
                sym_bars,
                symbol=sym,
                market_breadth20=market_breadth20,
                sector_code=sec_code,
                sector_ret_5d=sec_ret_5d,
                sector_rps=sec_rps,
            )
            if feat is None:
                continue
            # 剔除高位连续涨停超过上限的标的，防范情绪博弈接盘风险
            if feat["limit_up_streak"] > self.max_limit_up_streak:
                continue
            universe_features.append(feat)

        # 在完整合格池上赋予横截面 RPS20 / RPS60，随后过滤出触发信号的候选快照
        assign_cross_sectional_rps(universe_features)

        snapshots: list[SignalSnapshot] = []
        for feat in universe_features:
            if feat["entry_source"] == "none":
                continue
            snapshots.append(SignalSnapshot.from_dict({**feat, "strategy_version": self.strategy_version}))

        snapshots.sort(key=lambda s: (-s.vol_ratio, s.symbol))
        if write_snapshot and snapshots:
            out_p = partition_path(self.artifacts_dir, "signals_snapshot", td_clean)
            write_parquet_atomic(out_p, [s.to_dict() for s in snapshots])
            logger.info(f"[{td_clean}] 写入信号快照 {len(snapshots)} 条 → {out_p}")
        return snapshots

    def scan_date(self, trade_date: str, write_snapshot: bool = True) -> list[SignalSnapshot]:
        """执行单日海选扫描，生成指定交易日的严格因果信号快照。

        Args:
            trade_date: 目标交易日（支持 YYYYMMDD 或 YYYY-MM-DD）。
            write_snapshot: 是否将结果写入 `artifacts/signals_snapshot` 分区。

        Returns:
            当日触发信号的 SignalSnapshot 列表。
        """
        td_clean = trade_date.replace("-", "")
        td_dt = datetime.strptime(td_clean, "%Y%m%d").date()
        # 向前多回溯 420 自然日，确保覆盖 250 根交易日 K 线（年线与 250 日区间）及节假日
        start_clean = (td_dt - timedelta(days=420)).strftime("%Y%m%d")

        basic_map, by_sym, sym_to_ind, daily_adv_decl, sw_idx, sw_mem = self._prepare_universe_inputs(
            as_of_date=td_clean,
            start_date=start_clean,
        )
        if not by_sym:
            return []

        # 计算近 20 个交易日的平均全市场上涨家数占比（市场宽度）
        recent_days = sorted(d for d in daily_adv_decl if d <= td_clean)[-20:]
        day_breadths = [
            sum(1 for up in daily_adv_decl[d] if up) / len(daily_adv_decl[d])
            for d in recent_days
            if daily_adv_decl[d]
        ]
        breadth20 = sum(day_breadths) / len(day_breadths) if day_breadths else 0.5
        return self._build_snapshots_for_date(
            td_clean=td_clean,
            basic_map=basic_map,
            sliced_by_sym=by_sym,
            symbol_to_industry=sym_to_ind,
            market_breadth20=breadth20,
            sw_index_by_code=sw_idx,
            sw_members_rows=sw_mem,
            write_snapshot=write_snapshot,
        )

    def scan_range(
        self,
        trading_days: list[str],
        write_snapshot: bool = True,
        skip_existing: bool = True,
    ) -> dict[str, int]:
        """高速严格因果批量回跑：一次读取区间底层表，按单调指针向前推进，杜绝未来泄露。

        Args:
            trading_days: 待回跑的交易日列表（支持 YYYYMMDD 或 YYYY-MM-DD，内部自动排序）。
            write_snapshot: 是否逐日落盘 Parquet 信号快照。
            skip_existing: 当目标日期的快照 Parquet 已存在时是否跳过重算（断点续跑）。

        Returns:
            统计摘要字典 `{"days": 处理天数, "snapshots": 累计生成快照条数}`。
        """
        clean_days = sorted(d.replace("-", "") for d in trading_days)
        if not clean_days:
            return {"days": 0, "snapshots": 0}

        # 断点续跑过滤：跳过已落盘的交易日，避免历史重跑重复耗时
        pending = [
            td
            for td in clean_days
            if not (skip_existing and write_snapshot and partition_path(self.artifacts_dir, "signals_snapshot", td).exists())
        ]
        if not pending:
            return {"days": 0, "snapshots": 0}

        first_dt = datetime.strptime(pending[0], "%Y%m%d").date()
        start_clean = (first_dt - timedelta(days=420)).strftime("%Y%m%d")
        end_clean = pending[-1]

        basic_map, by_sym, sym_to_ind, daily_adv_decl, sw_idx, sw_mem = self._prepare_universe_inputs(
            as_of_date=end_clean,
            start_date=start_clean,
        )
        if not by_sym:
            return {"days": len(pending), "snapshots": 0}

        # 每个标的维护单调推进指针，确保在任意日期 td 只看到 <= td 的历史切片，并限制尾窗为 320 根控内存
        ptrs: dict[str, int] = {sym: 0 for sym in by_sym}
        all_adv_days = sorted(daily_adv_decl.keys())
        total_snaps = 0

        for idx, td in enumerate(pending, start=1):
            sliced_by_sym: dict[str, list[dict[str, Any]]] = {}
            for sym, bars in by_sym.items():
                p = ptrs[sym]
                n_bars = len(bars)
                while p < n_bars and bars[p]["trade_date"] <= td:
                    p += 1
                ptrs[sym] = p
                if p > 0:
                    sliced_by_sym[sym] = bars[max(0, p - 320) : p]

            recent_days = [d for d in all_adv_days if d <= td][-20:]
            day_breadths = [
                sum(1 for up in daily_adv_decl[d] if up) / len(daily_adv_decl[d])
                for d in recent_days
                if daily_adv_decl[d]
            ]
            breadth20 = sum(day_breadths) / len(day_breadths) if day_breadths else 0.5

            # 申万行业指数同步截断至 <= td，防止板块 5 日强度引入未来数据
            sw_idx_up_to = {
                code: [r for r in rows if r["trade_date"] <= td]
                for code, rows in sw_idx.items()
            }
            snaps = self._build_snapshots_for_date(
                td_clean=td,
                basic_map=basic_map,
                sliced_by_sym=sliced_by_sym,
                symbol_to_industry=sym_to_ind,
                market_breadth20=breadth20,
                sw_index_by_code=sw_idx_up_to,
                sw_members_rows=sw_mem,
                write_snapshot=write_snapshot,
            )
            total_snaps += len(snaps)
            if idx % 50 == 0 or idx == len(pending):
                logger.info(f"批量信号进度 {idx}/{len(pending)} ({td}), 累计快照={total_snaps}")

        return {"days": len(pending), "snapshots": total_snaps}
