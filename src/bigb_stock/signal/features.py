"""严格因果单股时序特征工程、横截面 RPS 与板块强弱计算模块。

所属层级：signal 特征构造核心层。
核心职责与因果防泄漏约定：
1. 时序技术指标（EMA、ATR14、量价放量入口、EMA20 放量突破入口、历史触发次数等）
   均严格基于复权价格序列（`adj_*`）在截至 T 日的闭区间内递推，避免除权缺口污染；
2. 连续涨停板统计（`count_limit_up_streak`）严格基于未复权原始价格与交易所板块/ST
   涨跌停板规则计算，避免复权缩放破坏精确涨停价判定；
3. 横截面相对强度（RPS20/RPS60）与板块强弱（优先申万动态历史成分 `in_date <= T < out_date`，
   缺失时回退行业等权 5 日涨幅）均限定在 T 日当日截面内部完成。
"""

from __future__ import annotations

from collections.abc import Sequence
from statistics import median
from typing import Any

from bigb_stock.markets import CNAStockMarket
from bigb_stock.signal.bar_patterns import compute_causal_bar_patterns


def compute_ema_series(closes: list[float], period: int = 20) -> list[float]:
    """计算标准指数移动平均线（EMA）序列（adjust=False 递推口径）。

    Args:
        closes: 按时间升序排列的价格序列。
        period: EMA 周期（默认 20），平滑系数 alpha = 2 / (period + 1)。

    Returns:
        与 closes 等长的 EMA 浮点数列表；输入为空时返回空列表。
    """
    if not closes:
        return []
    alpha = 2.0 / (period + 1)
    ema = [float(closes[0])]
    for price in closes[1:]:
        ema.append(alpha * float(price) + (1.0 - alpha) * ema[-1])
    return ema


def compute_atr14(
    highs: list[float],
    lows: list[float],
    closes: list[float],
    period: int = 14,
) -> float:
    """计算真实波动幅度均值 ATR（默认 14 日简单均值口径）。

    Args:
        highs: 按时间升序排列的复权最高价序列。
        lows: 按时间升序排列的复权最低价序列。
        closes: 按时间升序排列的复权收盘价序列。
        period: 统计窗口期（默认 14 个交易日）。

    Returns:
        保留 4 位小数的最新 ATR 绝对值；序列不足 2 根 K 线时返回 0.0。
    """
    n = len(closes)
    if n < 2:
        return 0.0
    trs: list[float] = []
    for i in range(1, n):
        # 真实波幅 TR 取当日振幅、上跳空幅度、下跳空幅度三者最大值
        tr = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        )
        trs.append(tr)
    window = trs[-period:] if len(trs) >= period else trs
    return round(sum(window) / len(window), 4) if window else 0.0


def count_limit_up_streak(
    raw_closes: list[float],
    raw_pre_closes: list[float],
    vols: list[float],
    symbol: str,
    st_flags: list[bool] | None = None,
    market: CNAStockMarket | None = None,
    *,
    trade_dates: Sequence[str] | None = None,
    name: str | None = None,
    list_date: str | None = None,
    trading_dates: Sequence[str] | None = None,
) -> int:
    """按未复权收盘价精确推算当前连续收盘涨停板数。

    Args:
        raw_closes: 未复权收盘价序列（末尾为当日 T）。
        raw_pre_closes: 未复权前收盘价序列。
        vols: 成交量序列（用于识别停牌/无成交日并及时中断连续计数）。
        symbol: 证券完整代码（用于依据所属板块与日期判断涨停幅度）。
        st_flags: 与 K 线对齐的历史 ST 状态标记序列（防历史 ST 未来函数）。
        market: 可选市场规则实例；默认新建 CNAStockMarket。
        trade_dates: 与 K 线对齐的交易日期序列（用于精准识别 2026-07-06 主板 ST 新旧制度及新股窗口）。
        name: 可选证券简称（用于识别未股改 S 股 5% 涨跌幅）。
        list_date: 可选上市日期（新股不设涨跌幅窗口期间不计为涨停板）。
        trading_dates: 可选全市场升序开市交易日历序列（供新股窗口跨节假日精确计数）。

    Returns:
        截至当日收盘的连续涨停天数（0 表示当日未封涨停或当日处于新股无涨跌幅窗口）。
    """
    mkt = market or CNAStockMarket()
    streak = 0
    n = len(raw_closes)
    # 从最新交易日向前倒序扫描，一旦遇到未涨停、停牌无成交或新股无涨跌幅窗口即终止计数
    for idx in range(n - 1, -1, -1):
        c = raw_closes[idx]
        pc = raw_pre_closes[idx]
        v = vols[idx]
        if c <= 0 or pc <= 0 or v <= 0:
            break
        is_st = st_flags[idx] if st_flags and idx < len(st_flags) else False
        td = str(trade_dates[idx]) if trade_dates and idx < len(trade_dates) else None
        lim = mkt.calc_limit_prices(
            pc,
            symbol=symbol,
            is_st=is_st,
            trade_date=td,
            name=name,
            list_date=list_date,
            trading_dates=trading_dates,
        )
        # 新股不设涨跌幅限制期间不存在涨停板概念，直接中断连板计数
        if lim.no_limit or lim.limit_up is None:
            break
        # 留出 0.009 元容差以兼容交易所分位四舍五入后的浮点精度边界
        if c >= lim.limit_up - 0.009:
            streak += 1
        else:
            break
    return streak


def compute_single_stock_features(
    bars: list[dict[str, Any]],
    symbol: str,
    market_breadth20: float = 0.5,
    sector_code: str = "",
    sector_ret_5d: float = 0.0,
    sector_rps: float = 50.0,
    vol_ratio_threshold: float = 2.5,
    price_chg_buffer: float = 5.0,
    ema_vol_mult: float = 2.0,
    ema_band_pct: float = 5.0,
) -> dict[str, Any] | None:
    """针对单只股票截至 T 日的时序 bars 计算全量严格因果特征。

    同时评估两大入场触发器：
    - `vol_price`：2 日均量相对 20 日均量放大，且 2 日涨幅显著高于近 20 日单日收益中位数；
    - `ema20_vol`：前一日贴近 EMA20（绝对偏离 <= ema_band_pct），当日收盘站上 EMA20
      且放量达到前 5 日与前 10 日均量（均严格不含当日）的 `ema_vol_mult` 倍以上；
    两者同时满足标记为 `hybrid` 共振信号，均不满足则标记为 `none`。

    Args:
        bars: 单只股票严格 <= T 日的 K 线字典列表（至少 22 根）。
        symbol: 证券完整代码（如 "000001.SZ"）。
        market_breadth20: 当日全市场近 20 日平均上涨家数占比。
        sector_code: 标的所属板块代码或行业名称。
        sector_ret_5d: 所属板块近 5 日涨幅（%）。
        sector_rps: 所属板块横截面强弱分位（0~100）。
        vol_ratio_threshold: 量价异动触发的 2 日/20 日量比阈值。
        price_chg_buffer: 量价异动触发的 2 日超额涨幅缓冲（%）。
        ema_vol_mult: EMA20 突破入口要求的当日放量倍数。
        ema_band_pct: EMA20 突破入口允许的前一日收盘相对 EMA20 最大偏离度（%）。

    Returns:
        可直接构建 SignalSnapshot 的特征字典；数据不足或最新复权收盘无效时返回 None。
    """
    if len(bars) < 22:
        return None

    # 强制按交易日升序排列，并将复权价（算指标）与原始价（算展示价与涨停）分离提取
    ordered = sorted(bars, key=lambda r: str(r["trade_date"]))
    adj_opens = [float(r.get("adj_open") or r["open"]) for r in ordered]
    adj_highs = [float(r.get("adj_high") or r["high"]) for r in ordered]
    adj_lows = [float(r.get("adj_low") or r["low"]) for r in ordered]
    adj_closes = [float(r.get("adj_close") or r["close"]) for r in ordered]
    raw_closes = [float(r["close"]) for r in ordered]
    raw_pre_closes = [float(r.get("pre_close") or 0.0) for r in ordered]
    vols = [float(r.get("vol") or 0.0) for r in ordered]
    st_flags = [bool(r.get("is_st", False)) for r in ordered]

    n = len(adj_closes)
    c_now = adj_closes[-1]
    if c_now <= 0:
        return None

    # 1. 量价指标（2日均量 / 20日均量，2日涨幅 vs 20日单日收益中位数 + buffer）
    vol2 = sum(vols[-2:]) / 2.0
    vol20 = sum(vols[-20:]) / 20.0
    vol_ratio = round(vol2 / vol20, 4) if vol20 > 0 else 0.0

    price_chg_2d = round((c_now / adj_closes[-3] - 1.0) * 100.0, 2) if adj_closes[-3] > 0 else 0.0
    daily_rets = [
        (adj_closes[i] / adj_closes[i - 1] - 1.0) * 100.0
        for i in range(max(1, n - 20), n)
        if adj_closes[i - 1] > 0
    ]
    med_ret_20 = round(float(median(daily_rets)), 2) if daily_rets else 0.0
    vol_price_trigger = (vol_ratio >= vol_ratio_threshold) and (
        price_chg_2d > med_ret_20 + price_chg_buffer
    )

    # 2. 独立 EMA20 放量入口（严格不含当天均量）
    ema20_seq = compute_ema_series(adj_closes, period=20)
    ema20_now = ema20_seq[-1]
    ema20_prev = ema20_seq[-2]
    prev_close_dist_pct = ((adj_closes[-2] / ema20_prev) - 1.0) * 100.0 if ema20_prev > 0 else 999.0
    prev_5_vol = sum(vols[-6:-1]) / 5.0 if len(vols) >= 6 else 0.0
    prev_10_vol = sum(vols[-11:-1]) / 10.0 if len(vols) >= 11 else 0.0
    ema20_vol_trigger = (
        abs(prev_close_dist_pct) <= ema_band_pct
        and c_now > ema20_now
        and prev_5_vol > 0
        and prev_10_vol > 0
        and vols[-1] >= ema_vol_mult * prev_5_vol
        and vols[-1] >= ema_vol_mult * prev_10_vol
    )

    # 3. 动量与均线偏离
    ret_20d = round((c_now / adj_closes[-21] - 1.0) * 100.0, 2) if n >= 21 and adj_closes[-21] > 0 else 0.0
    ret_60d = round((c_now / adj_closes[-61] - 1.0) * 100.0, 2) if n >= 61 and adj_closes[-61] > 0 else ret_20d
    ret_120d = round((c_now / adj_closes[-121] - 1.0) * 100.0, 2) if n >= 121 and adj_closes[-121] > 0 else ret_60d
    ma20 = sum(adj_closes[-20:]) / 20.0
    ma20_dist_pct = round((c_now / ma20 - 1.0) * 100.0, 2) if ma20 > 0 else 0.0

    # 4. 波动率与连涨 / 近期信号活跃度
    atr14 = compute_atr14(adj_highs, adj_lows, adj_closes, period=14)
    atr14_pct = round(atr14 / c_now * 100.0, 2) if c_now > 0 else 0.0

    up_streak = 0
    for i in range(n - 1, 0, -1):
        if adj_closes[i] > adj_closes[i - 1]:
            up_streak += 1
        else:
            break

    # 过去 10 日内量价触发次数（严格基于当时历史窗口）
    signal_count_10 = 0
    for offset in range(min(10, n - 21)):
        end_idx = n - offset
        v2 = sum(vols[end_idx - 2 : end_idx]) / 2.0
        v20 = sum(vols[end_idx - 20 : end_idx]) / 20.0
        vr = v2 / v20 if v20 > 0 else 0.0
        pc2 = (adj_closes[end_idx - 1] / adj_closes[end_idx - 3] - 1.0) * 100.0 if adj_closes[end_idx - 3] > 0 else 0.0
        drets = [
            (adj_closes[j] / adj_closes[j - 1] - 1.0) * 100.0
            for j in range(max(1, end_idx - 20), end_idx)
            if adj_closes[j - 1] > 0
        ]
        mret = float(median(drets)) if drets else 0.0
        if vr >= vol_ratio_threshold and pc2 > mret + price_chg_buffer:
            signal_count_10 += 1

    # 5. 裸K与供需区客观代理特征（使用复权价防除权断层）及连续涨停数（使用原始价 + 逐日日期防制度错位）
    pat = compute_causal_bar_patterns(adj_opens, adj_highs, adj_lows, adj_closes)
    bar_dates = [str(r["trade_date"]) for r in ordered]
    stock_name = str(ordered[-1].get("name") or "") or None
    stock_list_date = str(ordered[-1].get("list_date") or "") or None
    limit_streak = count_limit_up_streak(
        raw_closes,
        raw_pre_closes,
        vols,
        symbol=symbol,
        st_flags=st_flags,
        trade_dates=bar_dates,
        name=stock_name,
        list_date=stock_list_date,
    )

    # 6. 归类当日信号触发来源：双触发标记为 hybrid，单触发区分来源，未触发标记为 none
    if vol_price_trigger and ema20_vol_trigger:
        entry_source = "hybrid"
    elif vol_price_trigger:
        entry_source = "vol_price"
    elif ema20_vol_trigger:
        entry_source = "ema20_vol"
    else:
        entry_source = "none"

    latest = ordered[-1]
    return {
        "market": "CN_A",
        "symbol": symbol,
        "signal_date": str(latest["trade_date"]),
        "name": str(latest.get("name", "")),
        "entry_source": entry_source,
        "close": round(raw_closes[-1], 4),
        "vol_ratio": vol_ratio,
        "price_chg_2d": price_chg_2d,
        "ret_20d": ret_20d,
        "ret_60d": ret_60d,
        "ret_120d": ret_120d,
        "turnover_rate": float(latest.get("turnover_rate") or 0.0),
        "circ_mv": float(latest.get("circ_mv") or 0.0),
        "atr14_pct": atr14_pct,
        "ma20_dist_pct": ma20_dist_pct,
        "body_ratio": pat.body_ratio,
        "close_pos": pat.close_pos,
        "upper_shadow_ratio": pat.upper_shadow_ratio,
        "lower_shadow_ratio": pat.lower_shadow_ratio,
        "dist_to_demand_pct": pat.dist_to_demand_pct,
        "dist_to_supply_pct": pat.dist_to_supply_pct,
        "breakout_20d": pat.breakout_20d,
        "range_pos_250d": pat.range_pos_250d,
        "sector_code": sector_code,
        "sector_ret_5d": round(sector_ret_5d, 2),
        "sector_rps": round(sector_rps, 2),
        "market_breadth20": round(market_breadth20, 4),
        "limit_up_streak": limit_streak,
        "signal_count_10": signal_count_10,
        "up_streak": up_streak,
    }


def assign_cross_sectional_rps(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """在同一交易日截面内按 20/60 日涨幅赋予 0~100 分位的 RPS 排名（无未来函数）。

    说明：该方法会原地（in-place）向每条特征字典写入 `rps_20` 与 `rps_60` 字段，
    并应在全合格股票池上调用（而非仅对触发信号的子集调用），以保证分位基准客观一致。

    Args:
        rows: 同一交易日合格股票池的特征字典列表。

    Returns:
        原地补充了 rps_20、rps_60 字段后的 rows 引用。
    """
    n = len(rows)
    if n == 0:
        return rows
    for field_ret, field_rps in (("ret_20d", "rps_20"), ("ret_60d", "rps_60")):
        sorted_vals = sorted(float(r.get(field_ret, 0.0)) for r in rows)
        for r in rows:
            val = float(r.get(field_ret, 0.0))
            if n == 1:
                r[field_rps] = 50.0
            else:
                # 取首次匹配位置（最小秩次）映射到 0~100，避免同值时受遍历顺序影响
                lo = next(i for i, v in enumerate(sorted_vals) if v >= val)
                r[field_rps] = round(lo / (n - 1) * 100.0, 2)
    return rows


def _cross_sectional_percentile(values_by_key: dict[str, float]) -> dict[str, float]:
    """将键值对映射转换为 0~100 横截面百分位排名（单元素返回中性值 50.0）。"""
    n = len(values_by_key)
    if n == 0:
        return {}
    if n == 1:
        only_key = next(iter(values_by_key))
        return {only_key: 50.0}
    sorted_vals = sorted(values_by_key.values())
    out: dict[str, float] = {}
    for k, val in values_by_key.items():
        lo = next(i for i, v in enumerate(sorted_vals) if v >= val)
        out[k] = round(lo / (n - 1) * 100.0, 2)
    return out


def compute_sector_strength_for_date(
    target_date: str,
    stock_bars_by_symbol: dict[str, list[dict[str, Any]]],
    symbol_to_industry: dict[str, str],
    sw_index_by_code: dict[str, list[dict[str, Any]]] | None = None,
    sw_members_rows: list[dict[str, Any]] | None = None,
) -> dict[str, tuple[str, float, float]]:
    """计算截止 target_date 的严格因果板块强弱：返回 symbol -> (sector_code, sector_ret_5d, sector_rps)。

    优先使用申万行业指数（sw_index）+ 历史动态成分（in_date <= T < out_date）；
    若缺失申万表，自动回退为当日有效个股按 industry 分组的等权 5 日涨幅与横截面 RPS。

    Args:
        target_date: 目标交易日（YYYYMMDD 或 YYYY-MM-DD）。
        stock_bars_by_symbol: 各标的截至 T 日的历史 K 线映射（用于兜底行业等权收益计算）。
        symbol_to_industry: 标的到基础行业名称的静态映射。
        sw_index_by_code: 可选申万行业指数日线字典（按行业指数代码分组且日期升序）。
        sw_members_rows: 可选申万成分进出历史表（含 in_date / out_date）。

    Returns:
        字典 `symbol -> (sector_code, sector_ret_5d, sector_rps)`。
    """
    td = target_date.replace("-", "")[:8]

    # 1. 计算申万行业指数 5 日涨幅与横截面 RPS（严格 <= target_date）
    sw_ret_5d: dict[str, float] = {}
    sw_name_to_code: dict[str, str] = {}
    if sw_index_by_code:
        for idx_code, rows in sw_index_by_code.items():
            # rows 假定已按 trade_date 升序
            eligible = [r for r in rows if str(r.get("trade_date", "")).replace("-", "")[:8] <= td]
            if len(eligible) < 2:
                continue
            c_now = float(eligible[-1].get("close") or 0.0)
            c_prev = float(eligible[-6].get("close") or 0.0) if len(eligible) >= 6 else float(eligible[0].get("close") or 0.0)
            if c_now > 0 and c_prev > 0:
                sw_ret_5d[idx_code] = round((c_now / c_prev - 1.0) * 100.0, 2)
                idx_name = str(eligible[-1].get("name") or "").strip()
                if idx_name:
                    sw_name_to_code[idx_name] = idx_code
    sw_rps = _cross_sectional_percentile(sw_ret_5d)

    # 2. 按时间有效的申万成分映射：in_date <= td 且（未剔除或 td < out_date）
    sym_to_sw: dict[str, str] = {}
    if sw_members_rows:
        for m in sw_members_rows:
            sym = str(m.get("full_code") or m.get("con_code") or "").strip()
            if not sym and m.get("code") and m.get("exchange"):
                sym = f"{m['code']}.{m['exchange']}"
            idx_code = str(m.get("index_code") or m.get("sw_code") or "").strip()
            if not sym or not idx_code:
                continue
            in_d = str(m.get("in_date") or "").replace("-", "")[:8]
            out_d = str(m.get("out_date") or "").replace("-", "")[:8]
            if in_d and in_d > td:
                continue
            if out_d and out_d <= td:
                continue
            sym_to_sw[sym] = idx_code

    # 3. 兜底池：按个股 industry 计算当日等权 5 日涨幅与横截面 RPS
    ind_rets_map: dict[str, list[float]] = {}
    for sym, bars in stock_bars_by_symbol.items():
        ind = symbol_to_industry.get(sym, "").strip()
        if not ind:
            continue
        eligible = [b for b in bars if str(b.get("trade_date", "")).replace("-", "")[:8] <= td]
        if len(eligible) < 2:
            continue
        c_now = float(eligible[-1].get("adj_close") or eligible[-1].get("close") or 0.0)
        c_prev = float(
            (eligible[-6].get("adj_close") or eligible[-6].get("close") or 0.0)
            if len(eligible) >= 6
            else (eligible[0].get("adj_close") or eligible[0].get("close") or 0.0)
        )
        if c_now > 0 and c_prev > 0:
            ind_rets_map.setdefault(ind, []).append((c_now / c_prev - 1.0) * 100.0)

    ind_avg_ret = {
        ind: round(sum(vals) / len(vals), 2)
        for ind, vals in ind_rets_map.items()
        if vals
    }
    ind_rps = _cross_sectional_percentile(ind_avg_ret)

    # 4. 逐标的按“申万历史成分 -> 申万名称匹配 -> 行业等权兜底 -> 中性默认值”优先级汇总输出
    out: dict[str, tuple[str, float, float]] = {}
    for sym in stock_bars_by_symbol:
        ind = symbol_to_industry.get(sym, "").strip()
        sw_code = sym_to_sw.get(sym) or (sw_name_to_code.get(ind, "") if ind else "")
        if sw_code and sw_code in sw_ret_5d:
            out[sym] = (sw_code, sw_ret_5d[sw_code], sw_rps[sw_code])
        elif ind and ind in ind_avg_ret:
            out[sym] = (ind, ind_avg_ret[ind], ind_rps[ind])
        else:
            out[sym] = (ind, 0.0, 50.0)
    return out
