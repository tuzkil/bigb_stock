"""只读行情湖 K 线重采样、通用数据集查询与湖区健康聚合服务。

架构定位：
- 位于 `api/` 与 `bot/tools.py` 共享的只读数据访问层，直接对接第一层只读行情湖（Parquet 分区，经 `PointInTimeReader` 因果读取）。
- 绝不对 `data/raw/` 执行任何写入，严格符合 `bigb-api` 容器 `:ro` 只读挂载红线。

核心能力与无漂移复权保证：
1. **日/多日/周/月 K 线**：通过 `PointInTimeReader.load_bars_up_to(..., adj="hfq")` 拉取截止 `as_of_date` 的日频裸价与 `adj_factor`，
   关联 `daily_basic` 换手率字段后，由 `resample_daily_bars` 动态计算目标周期（1D/3D/1W/1M 等）和目标复权口径（qfq/hfq/raw），
   保证同一窗口不引入未来除权因子，杜绝静态全历史 `bfill` 漂移。
2. **分钟 K 线（1m -> Nm）**：从可注入的 `IntradayBarProvider`（默认通达信 1m 源）拉取原始 1 分钟线，再按分钟线起止日期范围
   从本地行情湖提取对应交易日的 `adj_factor` 与 `daily_basic` 元数据，以窗口内最新复权因子作为前复权锚点交给 `resample_intraday_bars` 校准。
3. **通用插件数据集查询 & 湖区状态汇总**：提供白名单正则防路径穿越的 `query_dataset_rows` 与 `collect_lake_status`。
"""

from __future__ import annotations

import json
import re
import threading
from collections import OrderedDict
from collections.abc import Callable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.indicators.resampler import (
    fetch_tdx_1m_bars,
    parse_timeframe,
    resample_daily_bars,
    resample_intraday_bars,
)
from bigb_stock.ingest.intraday_store import load_stored_1m_bars, summarize_intraday_store
from bigb_stock.ingest.storage import latest_partition_date, list_partition_dates

# 分钟线数据源回调协议：(code, exchange, count) -> 原始 1 分钟 K 线字典列表
IntradayBarProvider = Callable[[str, str, int], list[dict[str, Any]]]

# 单股合并日线 LRU 缓存（64 只股全历史约 <10MB 内存）：让 1D / 3D / 1W / 1M / 复权切换 10ms 级秒开
_DAILY_CACHE_LOCK = threading.Lock()
_DAILY_MERGED_CACHE: OrderedDict[tuple[str, str, str, str], tuple[str, list[dict[str, Any]]]] = OrderedDict()
_DAILY_CACHE_MAX = 64

# 原生分钟周期集合（非入库冷门股优先按对应原生周期单次拉取，速度快且历史跨度长）
_NATIVE_INTRADAY_STEPS: dict[int, str] = {
    5: "5m",
    15: "15m",
    30: "30m",
    60: "60m",
}

# 数据集名称安全白名单正则：仅允许字母开头及字母/数字/下划线，阻断 ../ 等路径穿越
_SAFE_DATASET_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")

# 系统健康检查固定巡检的核心行情湖数据表清单
_CORE_LAKE_TABLES: tuple[str, ...] = (
    "daily_kline",
    "adj_factor",
    "daily_basic",
    "stk_limit",
    "index_daily",
    "moneyflow",
    "moneyflow_em",
    "hist_st_flags",
)


def clear_daily_bars_cache() -> None:
    """清空单股合并日线进程内 LRU 缓存（供测试或手工刷盘后调用）。"""
    with _DAILY_CACHE_LOCK:
        _DAILY_MERGED_CACHE.clear()


def _latest_kline_date(raw_dir: Path) -> str:
    """获取行情湖 `daily_kline` 最新分区日期（YYYYMMDD，仅 1 次 stat 倒序探测）。"""
    latest = latest_partition_date(raw_dir, "daily_kline")
    return latest if latest else date.today().strftime("%Y%m%d")


def _bar_minute_key(bar: dict[str, Any]) -> str:
    """提取分钟 K 线的时间去重键（``YYYYMMDDHHMM``），兼容字符串与 pytdx 拆分字段。"""
    raw = str(bar.get("datetime") or bar.get("timestamp") or "").strip()
    digits = "".join(ch for ch in raw if ch.isdigit())
    if len(digits) >= 12:
        return digits[:12]
    if bar.get("year") and bar.get("month") and bar.get("day"):
        return (
            f"{int(bar['year']):04d}{int(bar['month']):02d}{int(bar['day']):02d}"
            f"{int(bar.get('hour') or 0):02d}{int(bar.get('minute') or 0):02d}"
        )
    return raw


def _merge_minute_bars(
    stored_bars: list[dict[str, Any]],
    live_bars: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """将本地沉淀的 1m 历史与实时拉取的最新分钟线按时间戳去重合并（同分钟实时值优先）。"""
    if not stored_bars:
        return live_bars
    if not live_bars:
        return stored_bars
    by_key: dict[str, dict[str, Any]] = {}
    for b in stored_bars:
        k = _bar_minute_key(b)
        if k:
            by_key[k] = b
    for b in live_bars:
        k = _bar_minute_key(b)
        if k:
            by_key[k] = b
    return [by_key[k] for k in sorted(by_key.keys())]


def _load_daily_merged_cached(
    reader: PointInTimeReader,
    *,
    code: str,
    exchange: str,
    start_td: str | None,
    end_td: str,
) -> list[dict[str, Any]]:
    """按单股 LRU 缓存加载 ``[start_td, end_td]`` 合并日线（``start_td=None`` 表示拉取截止 ``end_td`` 的全量可用历史）。"""
    cache_key = (str(reader.raw_dir.resolve()), code, exchange, end_td)
    eff_start = start_td or ""
    with _DAILY_CACHE_LOCK:
        entry = _DAILY_MERGED_CACHE.get(cache_key)
        if entry is not None and entry[0] <= eff_start:
            _DAILY_MERGED_CACHE.move_to_end(cache_key)
            rows = entry[1]
            return list(rows) if not eff_start else [r for r in rows if str(r.get("trade_date", "")) >= eff_start]

    bars_pl = reader.load_bars_up_to(
        as_of_date=end_td,
        start_date=start_td,
        symbols=[(code, exchange)],
        adj="hfq",
        columns=[
            "code",
            "exchange",
            "trade_date",
            "open",
            "high",
            "low",
            "close",
            "pre_close",
            "vol",
            "amount_yuan",
            "adj_factor",
        ],
    )
    if bars_pl.is_empty():
        return []

    # 用日线实际最早交易日裁剪附属表分区扫描范围，避免全量模式下白扫 2018-2021 等无日线对应年份的 L2 分区
    actual_min_td = bars_pl["trade_date"].min()
    join_start_td = str(actual_min_td) if actual_min_td else start_td

    try:
        db_pl = reader.load_daily_basic_up_to(
            as_of_date=end_td,
            start_date=join_start_td,
            symbols=[(code, exchange)],
            columns=[
                "code",
                "exchange",
                "trade_date",
                "turnover_rate",
                "turnover_rate_f",
                "float_share",
                "free_share",
            ],
        )
    except FileNotFoundError:
        db_pl = None

    if db_pl is not None and not db_pl.is_empty():
        merged = bars_pl.join(db_pl, on=["code", "exchange", "trade_date"], how="left").sort("trade_date")
    else:
        merged = bars_pl.sort("trade_date")

    # 按需左连接日频 L2 微结构表（仅在行情湖已落盘 l2_daily_micro 时生效，缺失自动忽略）
    try:
        l2_pl = reader.load_optional_table_up_to(
            "l2_daily_micro",
            as_of_date=end_td,
            start_date=join_start_td,
            symbols=[(code, exchange)],
            columns=[
                "code",
                "exchange",
                "trade_date",
                "l2_total_amount_yuan",
                "l2_total_large_net_yuan",
                "l2_large_net_ratio",
                "l2_passive_large_net_ratio",
                "l2_total_large_net_ratio",
                "l2_large_vs_large_ratio",
                "l2_active_buy_ratio",
            ],
        )
    except Exception:
        l2_pl = None

    if l2_pl is not None and not l2_pl.is_empty():
        merged = merged.join(l2_pl, on=["code", "exchange", "trade_date"], how="left").sort("trade_date")

    rows = merged.to_dicts()
    with _DAILY_CACHE_LOCK:
        _DAILY_MERGED_CACHE[cache_key] = (eff_start, rows)
        _DAILY_MERGED_CACHE.move_to_end(cache_key)
        while len(_DAILY_MERGED_CACHE) > _DAILY_CACHE_MAX:
            _DAILY_MERGED_CACHE.popitem(last=False)
    return list(rows)


def _load_l2_bar_1m_bars(
    reader: PointInTimeReader,
    code: str,
    exchange: str,
    *,
    up_to_date: str | None = None,
    max_days: int = 25,
) -> list[dict[str, Any]]:
    """从本地 ``data/raw/l2_bar_1m/`` 按交易日裁剪窗口读取单股 1 分钟线（严格限定读取天数控制内存）。"""
    dates = list_partition_dates(reader.raw_dir, "l2_bar_1m")
    if not dates:
        return []
    if up_to_date:
        cap = up_to_date.replace("-", "")[:8]
        dates = [d for d in dates if d <= cap]
    if not dates:
        return []
    window_dates = dates[-max(1, min(int(max_days), 40)) :]
    try:
        df = reader.load_optional_table_up_to(
            "l2_bar_1m",
            as_of_date=window_dates[-1],
            start_date=window_dates[0],
            symbols=[(code, exchange)],
            columns=["trade_date", "minute", "open", "high", "low", "close", "vol", "amount_yuan"],
        )
    except Exception as exc:
        logger.debug(f"读取本地 l2_bar_1m 失败 ({code}.{exchange}): {exc}")
        return []
    if df is None or df.is_empty():
        return []
    out: list[dict[str, Any]] = []
    for row in df.sort(["trade_date", "minute"]).iter_rows(named=True):
        td = str(row.get("trade_date") or "").replace("-", "")[:8]
        mm = str(row.get("minute") or "").strip()[:5]
        if len(td) != 8 or len(mm) != 5:
            continue
        cl = float(row.get("close") or 0.0)
        if cl <= 0:
            continue
        # l2_bar_1m 中 vol 单位为股，换算为手以对齐 resampler.resample_intraday_bars(vol_unit="hand")
        vol_hands = float(row.get("vol") or 0.0) / 100.0
        out.append(
            {
                "datetime": f"{td[:4]}-{td[4:6]}-{td[6:8]} {mm}",
                "open": float(row.get("open") or cl),
                "high": float(row.get("high") or cl),
                "low": float(row.get("low") or cl),
                "close": cl,
                "vol": vol_hands,
                "amount": float(row.get("amount_yuan") or 0.0),
                "source": "l2_bar_1m",
            }
        )
    return out


def _extract_minute_date_bounds(minute_bars: list[dict[str, Any]]) -> tuple[str | None, str | None]:
    """扫描 1 分钟 K 线列表并提取覆盖的最小与最大自然日（YYYYMMDD），用于精准界定复权因子查询区间。"""
    dates: list[str] = []
    for b in minute_bars:
        raw = str(b.get("datetime") or b.get("timestamp") or b.get("trade_date") or "").strip()
        digits = "".join(ch for ch in raw if ch.isdigit())
        if len(digits) >= 8:
            dates.append(digits[:8])
        elif b.get("year") and b.get("month") and b.get("day"):
            # 兼容通达信结构体拆分为 year/month/day 整数字段的格式
            dates.append(f"{int(b['year']):04d}{int(b['month']):02d}{int(b['day']):02d}")
    if not dates:
        return None, None
    return min(dates), max(dates)


def load_resampled_bars(
    reader: PointInTimeReader,
    *,
    code: str,
    exchange: str,
    tf: str = "1D",
    adj: str = "qfq",
    limit: int | None = 0,
    as_of_date: str | None = None,
    intraday_provider: IntradayBarProvider | None = None,
) -> dict[str, Any]:
    """只读加载并重采样全颗粒度行情（日/多日/周/月直读 Parquet；分钟走可注入 1m 源 + 本地 adj_factor 前复权校准）。

    参数:
        reader: 因果时点读取器，限定仅访问 `<= as_of_date` 的行情分区。
        code: 6 位证券代码或带后缀代码。
        exchange: 交易所代码（SH/SZ/BJ/CSI/SI）。
        tf: 目标周期字符串（如 1D/3D/1W/1M/5m/8m/15m/30m/60m）。
        adj: 复权口径（`qfq` 动态前复权 / `hfq` 后复权 / `raw` 不复权）。
        limit: 返回 K 线根数上限；传入 `0` 或 `None` 表示有多少拉多少（全量可用历史，不截断）。
        as_of_date: 因果截止日期（YYYYMMDD 或 YYYY-MM-DD）；缺省取行情湖最新分区日。
        intraday_provider: 可选 1 分钟线提供器，缺省使用通达信 `fetch_tdx_1m_bars`（测试时可注入离线数据）。

    返回:
        包含规范化证券标识、`timeframe`、`adj`、`count` 与 `bars` 列表的响应字典。
    """
    sym = SymbolNormalizer.normalize(code, exchange=exchange)
    parsed = parse_timeframe(tf)
    unlimited = limit is None or int(limit) <= 0
    limit_clamped: int | None = None if unlimited else max(1, min(int(limit), 50000))
    end_td = (as_of_date or _latest_kline_date(reader.raw_dir)).replace("-", "")[:8]
    end_dt = datetime.strptime(end_td, "%Y%m%d").date()

    if not parsed.is_intraday:
        # ------------------------------------------------------------------
        # 日线及以上周期路径：limit<=0 直接加载全量可用历史分区，否则按目标根数估算自然日回看缓冲
        # ------------------------------------------------------------------
        if limit_clamped is None:
            start_td: str | None = None
        else:
            if parsed.kind == "day":
                lookback_days = max(45, int(limit_clamped * parsed.step * 1.7) + 45)
            elif parsed.kind == "week":
                lookback_days = max(120, limit_clamped * 8 + 60)
            else:
                lookback_days = max(400, limit_clamped * 34 + 60)
            start_td = (end_dt - timedelta(days=lookback_days)).strftime("%Y%m%d")

        # 通过单股 LRU 缓存读取截止 end_td 的日频基线与 adj_factor/daily_basic（1D/1W/1M/复权切换 10ms 秒开）
        try:
            merged_rows = _load_daily_merged_cached(
                reader,
                code=sym.code,
                exchange=sym.exchange,
                start_td=start_td,
                end_td=end_td,
            )
        except FileNotFoundError:
            return {
                "code": sym.code,
                "exchange": sym.exchange,
                "full_code": sym.full_code,
                "timeframe": parsed.canonical,
                "adj": adj.lower(),
                "count": 0,
                "bars": [],
            }

        if not merged_rows:
            return {
                "code": sym.code,
                "exchange": sym.exchange,
                "full_code": sym.full_code,
                "timeframe": parsed.canonical,
                "adj": adj.lower(),
                "count": 0,
                "bars": [],
            }

        # 由 resampler 按窗口末端 adj_factor 动态前复权/重采样；limit<=0 返回全量不截断
        resampled = resample_daily_bars(
            merged_rows,
            tf=parsed.canonical,
            adj=adj,  # type: ignore[arg-type]
        )
        sliced = resampled if limit_clamped is None else resampled[-limit_clamped:]
        l2_days = sum(1 for b in sliced if b.get("l2_total_large_net_ratio") is not None)
        return {
            "code": sym.code,
            "exchange": sym.exchange,
            "full_code": sym.full_code,
            "timeframe": parsed.canonical,
            "adj": sliced[-1]["adj"] if sliced else adj.lower(),
            "count": len(sliced),
            "start_date": sliced[0]["trade_date"] if sliced else None,
            "end_date": sliced[-1]["trade_date"] if sliced else None,
            "l2_days": l2_days,
            "bars": sliced,
        }

    # ------------------------------------------------------------------
    # 分钟周期路径：
    #   1) 优先直读自选股本地沉淀仓 data/raw/intraday_1m/（只读秒开 + 深历史），盘中自动拼接实时增量；
    #   2) 冷门/新加自选股走实时通道：5m/15m/30m/60m 直拉原生分钟周期，自定义分钟（如 8m）拉 1m 重采样。
    # ------------------------------------------------------------------
    need_1m = 2400 if limit_clamped is None else min(max(limit_clamped * parsed.step + 240, 480), 4800)
    stored_1m = load_stored_1m_bars(
        reader.raw_dir,
        sym.code,
        sym.exchange,
        up_to_date=end_td if as_of_date else None,
        max_bars=None if limit_clamped is None else max(limit_clamped * parsed.step + 480, 4800),
    )

    raw_minute_bars: list[dict[str, Any]] = []
    data_source = "live"

    if stored_1m:
        # 本地已有自选股 1m 沉淀数据：仅当未固定历史回溯日时尝试拼接最新实时分钟线，实盘网络抖动优雅降级为本地历史
        raw_minute_bars = stored_1m
        data_source = "local_1m"
        if as_of_date is None and intraday_provider is not None:
            try:
                tail_count = 720  # 约最近 3 个交易日 1m 增量覆盖今日与近两天补齐
                if hasattr(intraday_provider, "fetch_bars"):
                    live_tail = list(intraday_provider.fetch_bars(sym.code, sym.exchange, freq="1m", count=tail_count))
                else:
                    live_tail = list(intraday_provider(sym.code, sym.exchange, tail_count))
                if live_tail:
                    raw_minute_bars = _merge_minute_bars(stored_1m, live_tail)
                    data_source = "local_1m+live"
            except Exception as exc:
                logger.debug(f"实时分钟增量拼接失败，降级返回本地沉淀 1m ({sym.full_code}): {exc}")
    else:
        l2_days_needed = (15 if parsed.step == 1 else 40) if limit_clamped is None else max(5, min(need_1m // 240 + 2, 30))
        if as_of_date is not None:
            # 历史回溯模式优先读本地 8 年全市场 l2_bar_1m 底仓（毫秒级离线复盘任意股票）
            l2_hist = _load_l2_bar_1m_bars(
                reader,
                sym.code,
                sym.exchange,
                up_to_date=end_td,
                max_days=l2_days_needed,
            )
            if l2_hist:
                raw_minute_bars = l2_hist
                data_source = "l2_bar_1m"

        if not raw_minute_bars:
            live_err: Exception | None = None
            try:
                if intraday_provider is not None:
                    # 对 5m/15m/30m/60m（及 5 的倍数周期）直接请求原生分钟频率，大幅提速并延长历史窗口
                    if hasattr(intraday_provider, "fetch_bars"):
                        if parsed.step in _NATIVE_INTRADAY_STEPS:
                            native_freq = _NATIVE_INTRADAY_STEPS[parsed.step]
                            native_cnt = 1023 if limit_clamped is None else min(max(limit_clamped + 40, 120), 1600)
                            raw_minute_bars = list(
                                intraday_provider.fetch_bars(sym.code, sym.exchange, freq=native_freq, count=native_cnt)
                            )
                        elif parsed.step > 5 and parsed.step % 5 == 0:
                            need_5m = 1023 if limit_clamped is None else min(max(limit_clamped * (parsed.step // 5) + 48, 240), 2400)
                            raw_minute_bars = list(
                                intraday_provider.fetch_bars(sym.code, sym.exchange, freq="5m", count=need_5m)
                            )
                        else:
                            raw_minute_bars = list(
                                intraday_provider.fetch_bars(sym.code, sym.exchange, freq="1m", count=need_1m)
                            )
                    else:
                        raw_minute_bars = list(intraday_provider(sym.code, sym.exchange, need_1m))
                else:
                    raw_minute_bars = fetch_tdx_1m_bars(sym.code, sym.exchange, count=need_1m)
            except Exception as exc:
                live_err = exc

            if not raw_minute_bars:
                # 在线分钟源全部不可用时，优雅降级读取本地 l2_bar_1m（避免前端空白报错）
                l2_fb = _load_l2_bar_1m_bars(
                    reader,
                    sym.code,
                    sym.exchange,
                    up_to_date=end_td if as_of_date else None,
                    max_days=l2_days_needed,
                )
                if l2_fb:
                    raw_minute_bars = l2_fb
                    data_source = "l2_bar_1m"
                elif live_err is not None:
                    raise live_err

    if not raw_minute_bars:
        return {
            "code": sym.code,
            "exchange": sym.exchange,
            "full_code": sym.full_code,
            "timeframe": parsed.canonical,
            "adj": adj.lower(),
            "count": 0,
            "bars": [],
            "data_source": data_source,
        }

    # 根据分钟线实际跨越的交易日边界，向前多留 10 天余量加载日频复权因子与昨收/流通股元数据
    min_d, max_d = _extract_minute_date_bounds(raw_minute_bars)
    meta_end = max(end_td, max_d) if max_d else end_td
    meta_start = (
        (datetime.strptime(min_d, "%Y%m%d").date() - timedelta(days=10)).strftime("%Y%m%d")
        if min_d
        else (end_dt - timedelta(days=30)).strftime("%Y%m%d")
    )

    # 记录区间内最新有效复权因子作为前复权锚点（anchor_af），使历史跨除权日的分钟线按当期价格无漂移缩放
    daily_meta: dict[str, dict[str, Any]] = {}
    anchor_af: float | None = None
    try:
        k_pl = reader.load_bars_up_to(
            as_of_date=meta_end,
            start_date=meta_start,
            symbols=[(sym.code, sym.exchange)],
            adj="hfq",
            columns=["code", "exchange", "trade_date", "close", "pre_close", "vol", "adj_factor"],
        )
        for row in k_pl.to_dicts():
            td = str(row["trade_date"])
            daily_meta[td] = {
                "trade_date": td,
                "close": row.get("close"),
                "pre_close": row.get("pre_close"),
                "vol": row.get("vol"),
                "adj_factor": row.get("adj_factor"),
            }
            af = row.get("adj_factor")
            if af is not None and float(af) > 0:
                anchor_af = float(af)
    except FileNotFoundError:
        pass

    # 补充同区间的流通股与换手率字段，用于重采样分钟线估算分钟级名义/自由换手率
    try:
        db_pl = reader.load_daily_basic_up_to(
            as_of_date=meta_end,
            start_date=meta_start,
            symbols=[(sym.code, sym.exchange)],
            columns=[
                "code",
                "exchange",
                "trade_date",
                "turnover_rate",
                "turnover_rate_f",
                "float_share",
                "free_share",
            ],
        )
        for row in db_pl.to_dicts():
            td = str(row["trade_date"])
            slot = daily_meta.setdefault(td, {"trade_date": td})
            slot["turnover_rate"] = row.get("turnover_rate")
            slot["turnover_rate_f"] = row.get("turnover_rate_f")
            slot["float_share"] = row.get("float_share")
            slot["free_share"] = row.get("free_share")
    except FileNotFoundError:
        pass

    resampled = resample_intraday_bars(
        raw_minute_bars,
        tf=parsed.canonical,
        daily_meta=daily_meta,
        adj=adj,  # type: ignore[arg-type]
        anchor_adj_factor=anchor_af,
    )
    sliced = resampled if limit_clamped is None else resampled[-limit_clamped:]
    return {
        "code": sym.code,
        "exchange": sym.exchange,
        "full_code": sym.full_code,
        "timeframe": parsed.canonical,
        "adj": sliced[-1]["adj"] if sliced else adj.lower(),
        "count": len(sliced),
        "bars": sliced,
        "data_source": data_source,
    }


def query_dataset_rows(
    raw_dir: Path,
    dataset_name: str,
    *,
    trade_date: str | None = None,
    limit: int = 500,
) -> dict[str, Any]:
    """只读查询任意 DatasetPlugin 产出的表（支持按日分区与全量快照）。

    安全与行为说明:
        - `dataset_name` 必须匹配 `_SAFE_DATASET_RE` 白名单正则，拒绝任意路径穿越字符。
        - 若存在单文件 `data.parquet`，按全量快照模式读取并可选按 `trade_date` 过滤。
        - 否则按日分区目录读取，未传 `trade_date` 时默认返回最新可用分区日的数据。
    """
    import polars as pl

    name = str(dataset_name or "").strip()
    if not _SAFE_DATASET_RE.match(name):
        raise ValueError(f"invalid dataset name: {dataset_name!r}")

    tbl_dir = raw_dir / name
    if not tbl_dir.exists():
        raise FileNotFoundError(f"dataset not found: {name}")

    limit_clamped = max(1, min(int(limit), 5000))
    snap_file = tbl_dir / "data.parquet"
    if snap_file.exists():
        # 全量快照表模式（例如无日期分区的维表或截面快照）
        df = pl.read_parquet(snap_file)
        if trade_date and "trade_date" in df.columns:
            td = trade_date.replace("-", "")[:8]
            df = df.filter(pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8) == td)
        rows = df.head(limit_clamped).to_dicts()
        return {
            "dataset": name,
            "partition_by": "snapshot",
            "trade_date": trade_date.replace("-", "")[:8] if trade_date else None,
            "count": len(rows),
            "rows": rows,
        }

    # 按日分区表模式：通过 PointInTimeReader 精确加载单日分区
    avail_dates = list_partition_dates(raw_dir, name)
    if not avail_dates:
        return {
            "dataset": name,
            "partition_by": "date",
            "trade_date": trade_date.replace("-", "")[:8] if trade_date else None,
            "count": 0,
            "rows": [],
        }

    eff_date = trade_date.replace("-", "")[:8] if trade_date else avail_dates[-1]
    reader = PointInTimeReader(raw_dir)
    df_opt = reader.load_optional_table_up_to(name, as_of_date=eff_date, start_date=eff_date)
    rows = df_opt.head(limit_clamped).to_dicts() if (df_opt is not None and not df_opt.is_empty()) else []
    return {
        "dataset": name,
        "partition_by": "date",
        "trade_date": eff_date,
        "available_latest_date": avail_dates[-1],
        "count": len(rows),
        "rows": rows,
    }


def collect_lake_status(raw_dir: Path, workspace_dir: Path) -> dict[str, Any]:
    """只读汇总行情湖各核心表最新日期、盘后批处理状态与盘中监控心跳。

    说明:
        状态 JSON 文件损坏时返回 `{"status": "corrupt"}` 而不抛异常，避免系统状态页整体不可用。
    """
    tables: dict[str, dict[str, Any]] = {}
    for tbl in _CORE_LAKE_TABLES:
        dates = list_partition_dates(raw_dir, tbl)
        tables[tbl] = {
            "latest_date": dates[-1] if dates else None,
            "partition_count": len(dates),
        }

    batch_status = None
    bs_path = workspace_dir / "batch_status.json"
    if bs_path.exists():
        try:
            batch_status = json.loads(bs_path.read_text(encoding="utf-8"))
        except Exception:
            batch_status = {"status": "corrupt"}

    heartbeat = None
    hb_path = workspace_dir / "monitor_heartbeat.json"
    if hb_path.exists():
        try:
            heartbeat = json.loads(hb_path.read_text(encoding="utf-8"))
        except Exception:
            heartbeat = {"status": "corrupt"}

    return {
        "tables": tables,
        "intraday_1m": summarize_intraday_store(raw_dir),
        "batch_status": batch_status,
        "monitor_heartbeat": heartbeat,
    }
