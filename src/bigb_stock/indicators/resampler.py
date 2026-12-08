"""全周期 A 股行情重采样引擎（日频多周期 + 盘中自定义分钟周期）。

所属层级：
    指标与行情预处理层（``bigb_stock.indicators``），位于原始行情湖/实时分钟接口之上、技术指标与图表渲染之下。

核心业务规则与架构约束：
    1. **先复权、后重采样**：无论是日线系（``1D/2D/3D/ND/1W/1M``）还是分钟系（``1m..240m``），都在聚合 OHLC
       前逐日按 ``adj_factor`` 完成动态前复权（``qfq``）、后复权（``hfq``）或不复权（``raw``）缩放，
       防止跨除权除息日形成虚假跳空或扭曲区间高低点。
    2. **严格因果与盘中零跳空**：历史缺失复权因子时向前沿用最近已知值；实盘当日 ``T`` 尚无日终分区时，
       自动沿用 ``T-1`` 复权因子、流通股本与昨收价，保证盘中实时重采样无未来信息泄漏且价格连续。
    3. **A 股连续交易时段精准分桶**：盘中分钟线映射至当日 240 个连续交易分钟（09:30-11:30 为 ``0..119``，
       跳过 90 分钟午休，13:00-15:00 为 ``120..239``），兼容“收盘打标（end）”与“开盘打标（start）”数据源；
       按交易日独立分桶，尾桶于 15:00 收口绝不跨日（如 ``7m`` 尾桶含余数分钟收于 15:00，``8m`` 整除为 30 桶）。
    4. **全周期振幅与双换手率统一口径**：
       - 振幅 ``amplitude_pct = (high - low) / pre_close * 100%``；
       - 遵循 ``bigb_stock`` 单位契约（成交量 ``vol`` 为“手”=100 股，流通股本 ``float_share``/``free_share``
         为“万股”=10000 股，因此 ``vol_hands / share_wan`` 数值上直接等于换手率百分比 ``%``）。
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.markets import TZ_SHANGHAI

# 周期大类、复权模式、分钟时间戳打标约定与原始成交量单位类型别名
TimeframeKind = Literal["minute", "day", "week", "month"]
AdjMode = Literal["qfq", "dynamic_qfq", "hfq", "raw", "none"]
TimestampConvention = Literal["auto", "end", "start"]
VolUnit = Literal["hand", "share"]

# 严格区分小写 m/min（分钟）与 d/D（日线），避免与大写 M（月线）冲突
_TF_MINUTE_RE = re.compile(r"^(\d+)(m|min)$")
_TF_DAY_RE = re.compile(r"^(\d+)[dD]$")


@dataclass(frozen=True, slots=True)
class ParsedTimeframe:
    """规范化周期解析结果（严格区分小写 ``m``=分钟 与 大写 ``M``=月线）。

    Attributes:
        canonical: 规范化后的标准周期字符串（如 ``"1D"``、``"3D"``、``"1W"``、``"1M"``、``"8m"``）。
        kind: 周期大类（``"minute"`` / ``"day"`` / ``"week"`` / ``"month"``）。
        step: 步长数值（分钟周期为 ``1..240``，日线周期为 ``>= 1``，周/月周期固定为 ``1``）。
    """

    canonical: str
    kind: TimeframeKind
    step: int

    @property
    def is_intraday(self) -> bool:
        """当前周期是否属于盘中分钟级别。"""
        return self.kind == "minute"


def parse_timeframe(tf: str) -> ParsedTimeframe:
    """解析全颗粒度周期字符串：``1D/2D/3D/ND``、``1W``、``1M`` 以及 ``1m..240m``（含 ``7m/8m/12m`` 等自定义分钟）。

    注意：大小写敏感——小写 ``m``/``min`` 表示分钟线，大写 ``M``/``1M`` 表示月线。

    Args:
        tf: 原始周期字符串。

    Returns:
        结构化的 ``ParsedTimeframe`` 实例。

    Raises:
        ValueError: 当周期为空、格式不合法或分钟步长越出 ``1..240`` 时抛出。
    """
    raw = str(tf or "").strip()
    if not raw:
        raise ValueError("timeframe must not be empty")

    if raw in {"D", "d"}:
        return ParsedTimeframe(canonical="1D", kind="day", step=1)
    if raw in {"W", "w", "1W", "1w"}:
        return ParsedTimeframe(canonical="1W", kind="week", step=1)
    if raw in {"M", "1M", "1MO", "1mo", "1month"}:
        return ParsedTimeframe(canonical="1M", kind="month", step=1)

    m_day = _TF_DAY_RE.match(raw)
    if m_day:
        n = int(m_day.group(1))
        if n < 1:
            raise ValueError(f"daily step must be >= 1, got {tf!r}")
        return ParsedTimeframe(canonical=f"{n}D", kind="day", step=n)

    m_min = _TF_MINUTE_RE.match(raw)
    if m_min:
        n = int(m_min.group(1))
        if n < 1 or n > 240:
            raise ValueError(f"minute timeframe must be in 1..240m, got {tf!r}")
        return ParsedTimeframe(canonical=f"{n}m", kind="minute", step=n)

    raise ValueError(
        f"unsupported timeframe {tf!r}; expected 1D/ND, 1W, 1M, or 1m..240m (note: lowercase 'm'=minute, uppercase 'M'=month)"
    )


def _norm_adj(adj: str) -> Literal["qfq", "hfq", "raw"]:
    """规范化复权模式别名：``dynamic_qfq`` 归一为 ``qfq``，``none`` 归一为 ``raw``。"""
    val = str(adj or "qfq").strip().lower()
    if val in {"qfq", "dynamic_qfq"}:
        return "qfq"
    if val == "hfq":
        return "hfq"
    if val in {"raw", "none"}:
        return "raw"
    raise ValueError(f"unsupported adj mode {adj!r}; expected 'qfq', 'hfq', or 'raw'")


def _to_float(val: Any) -> float | None:
    """安全转为非 ``NaN`` 浮点数，缺失或无法解析时返回 ``None``。"""
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return None if f != f else f
    except (TypeError, ValueError):
        return None


def _norm_ymd(val: Any) -> str:
    """将日期对象或带分隔符的日期字符串统一规整为 8 位 ``YYYYMMDD`` 格式。"""
    if isinstance(val, datetime):
        return val.strftime("%Y%m%d")
    if isinstance(val, date):
        return val.strftime("%Y%m%d")
    cleaned = str(val or "").strip().replace("-", "").replace("/", "")
    digits = "".join(ch for ch in cleaned if ch.isdigit())
    if len(digits) < 8:
        raise ValueError(f"invalid trade_date: {val!r}")
    return digits[:8]


def _parse_intraday_dt(bar: Mapping[str, Any]) -> tuple[str, int, int]:
    """解析 1m K 线时间戳为 ``(YYYYMMDD, hour, minute)``（上海时间）。

    兼容 ``datetime`` 对象、Unix 秒级时间戳、多种 ISO/无分隔符时间字符串、
    pytdx 拆分字段 ``(year, month, day, hour, minute)`` 以及 ``(trade_date, minute_str)`` 组合。
    """
    raw_dt = bar.get("datetime") or bar.get("timestamp") or bar.get("time")
    if isinstance(raw_dt, datetime):
        dt = raw_dt.astimezone(TZ_SHANGHAI) if raw_dt.tzinfo else raw_dt
        return dt.strftime("%Y%m%d"), dt.hour, dt.minute
    if isinstance(raw_dt, (int, float)):
        dt = datetime.fromtimestamp(float(raw_dt), tz=TZ_SHANGHAI)
        return dt.strftime("%Y%m%d"), dt.hour, dt.minute

    s = str(raw_dt or "").strip()
    if s:
        s_clean = s.replace("T", " ").replace("/", "-")
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y%m%d %H:%M:%S", "%Y%m%d %H:%M", "%Y%m%d%H%M%S", "%Y%m%d%H%M"):
            try:
                dt = datetime.strptime(s_clean[: len(fmt) + 2].strip(), fmt)
                return dt.strftime("%Y%m%d"), dt.hour, dt.minute
            except ValueError:
                continue
        # ISO with timezone offset
        try:
            dt = datetime.fromisoformat(s)
            if dt.tzinfo is not None:
                dt = dt.astimezone(TZ_SHANGHAI)
            return dt.strftime("%Y%m%d"), dt.hour, dt.minute
        except ValueError:
            pass

    # Fallback: separate trade_date + hour/minute fields (pytdx dict style)
    if bar.get("year") and bar.get("month") and bar.get("day"):
        ymd = f"{int(bar['year']):04d}{int(bar['month']):02d}{int(bar['day']):02d}"
        hh = int(bar.get("hour") or 0)
        mm = int(bar.get("minute") or 0)
        return ymd, hh, mm

    if bar.get("trade_date") and bar.get("minute_str"):
        ymd = _norm_ymd(bar["trade_date"])
        parts = str(bar["minute_str"]).strip().split(":")
        return ymd, int(parts[0]), int(parts[1])

    raise ValueError(f"cannot parse intraday timestamp from bar: {dict(bar)!r}")


def _scale_factor(adj_mode: Literal["qfq", "hfq", "raw"], adj_factor: float, anchor: float) -> float:
    """计算单个交易日的复权缩放系数：不复权恒为 ``1.0``，后复权为 ``adj_factor``，动态前复权为 ``adj_factor / anchor``。"""
    if adj_mode == "raw":
        return 1.0
    if adj_mode == "hfq":
        return adj_factor
    return adj_factor / anchor if anchor > 0 else 1.0


def _vol_to_hands(vol: float, vol_unit: VolUnit) -> float:
    """将成交量统一换算为“手”（1 手 = 100 股）；输入为 ``share`` 时除以 100。"""
    return vol / 100.0 if vol_unit == "share" else vol


def _resolve_daily_turnover(
    vol_hands: float,
    float_share_wan: float | None,
    free_share_wan: float | None,
    raw_tr: float | None,
    raw_trf: float | None,
) -> tuple[float | None, float | None]:
    """按 ``bigb_stock`` 标准口径计算日频名义/自由换手率。

    单位推导：``vol_hands * 100 股 / (share_wan * 10000 股) * 100% = vol_hands / share_wan``。
    当股本字段缺失或非正时，平滑回退至行情源自带的 ``raw_tr`` / ``raw_trf``。
    """
    tr = (vol_hands / float_share_wan) if (float_share_wan is not None and float_share_wan > 0) else raw_tr
    trf = (vol_hands / free_share_wan) if (free_share_wan is not None and free_share_wan > 0) else raw_trf
    return tr, trf


def resample_daily_bars(
    daily_bars: Sequence[Mapping[str, Any]],
    tf: str = "1D",
    *,
    adj: AdjMode = "qfq",
    anchor_adj_factor: float | None = None,
    vol_unit: VolUnit = "hand",
) -> list[dict[str, Any]]:
    """将日线行情按动态前复权（或后复权/不复权）重采样至 ``1D / ND / 1W / 1M``，并统一输出振幅与双换手率。

    处理流水线：
        1. 按 ``trade_date`` 升序去重，并确定复权锚定因子 ``anchor``；
        2. 先逐日完成复权校准（缺失单日 ``adj_factor`` 时因果向前沿用最近有效值，防止价格异常跳水）；
        3. 再按目标周期分桶（``1D/ND`` 按连续交易日步长切分、``1W`` 按 ISO 年周分组、``1M`` 按 ``YYYYMM`` 分组）；
        4. 聚合桶内 OHLCV、精确振幅 ``amplitude_pct``（基准为前一输出周期收盘价）与双换手率（日换手率累加）。

    Args:
        daily_bars: 原始日线字典序列（至少含 ``trade_date`` 与 ``open/high/low/close``）。
        tf: 目标周期，支持 ``1D`` / ``ND``（如 ``3D``） / ``1W`` / ``1M``。
        adj: 复权模式（默认 ``"qfq"`` 动态前复权）。
        anchor_adj_factor: 显式指定的动态前复权锚定因子；未传时默认取样本最后一日有效 ``adj_factor``。
        vol_unit: 输入成交量单位（``"hand"``=手，``"share"``=股）。

    Returns:
        按时间升序排列的重采样 K 线字典列表。
    """
    parsed = parse_timeframe(tf)
    if parsed.is_intraday:
        raise ValueError(f"resample_daily_bars expects daily/week/month timeframe, got {tf!r}")
    adj_mode = _norm_adj(adj)

    if not daily_bars:
        return []

    # 规范化并按 trade_date 升序去重（同日取最后一条）
    dedup: dict[str, Mapping[str, Any]] = {}
    for row in daily_bars:
        td = _norm_ymd(row["trade_date"])
        dedup[td] = row
    ordered_dates = sorted(dedup.keys())
    ordered_rows = [(td, dedup[td]) for td in ordered_dates]

    # 解析锚定复权因子（默认取区间最后一个有效正向 adj_factor）
    anchor = anchor_adj_factor
    first_valid_af: float | None = None
    last_known_af: float | None = None
    for _, row in ordered_rows:
        af = _to_float(row.get("adj_factor"))
        if af is not None and af > 0:
            if first_valid_af is None:
                first_valid_af = af
            last_known_af = af
    if anchor is None or anchor <= 0:
        anchor = last_known_af if last_known_af is not None else 1.0

    # 1. 先逐日完成前复权校准（缺失某日 adj_factor 时向前沿用最近有效值，防价格暴跌）
    calibrated: list[dict[str, Any]] = []
    prev_adj_close: float | None = None
    running_af: float | None = None
    for td, row in ordered_rows:
        af = _to_float(row.get("adj_factor"))
        if af is not None and af > 0:
            running_af = af
        eff_af = (
            running_af
            if running_af is not None
            else (first_valid_af if first_valid_af is not None else anchor)
        )
        q = _scale_factor(adj_mode, eff_af, anchor)

        op_raw = _to_float(row.get("open"))
        hi_raw = _to_float(row.get("high"))
        lo_raw = _to_float(row.get("low"))
        cl_raw = _to_float(row.get("close"))
        if op_raw is None or hi_raw is None or lo_raw is None or cl_raw is None:
            continue

        op = op_raw * q
        hi = hi_raw * q
        lo = lo_raw * q
        cl = cl_raw * q

        pc_raw = _to_float(row.get("pre_close"))
        if pc_raw is not None and pc_raw > 0:
            pc = pc_raw * q
        elif prev_adj_close is not None and prev_adj_close > 0:
            pc = prev_adj_close
        else:
            pc = op

        vol_val = _to_float(row.get("vol") if row.get("vol") is not None else row.get("volume")) or 0.0
        vol_h = _vol_to_hands(vol_val, vol_unit)
        amt_yuan = _to_float(row.get("amount_yuan"))
        if amt_yuan is None:
            amt_raw = _to_float(row.get("amount"))
            amt_yuan = amt_raw if amt_raw is not None else 0.0

        tr, trf = _resolve_daily_turnover(
            vol_hands=vol_h,
            float_share_wan=_to_float(row.get("float_share")),
            free_share_wan=_to_float(row.get("free_share")),
            raw_tr=_to_float(row.get("turnover_rate")),
            raw_trf=_to_float(row.get("turnover_rate_f")),
        )

        calibrated.append(
            {
                "trade_date": td,
                "open": op,
                "high": hi,
                "low": lo,
                "close": cl,
                "pre_close": pc,
                "vol": vol_h,
                "amount_yuan": amt_yuan,
                "tr": tr,
                "trf": trf,
                "l2_amt": _to_float(row.get("l2_total_amount_yuan")),
                "l2_net": _to_float(row.get("l2_total_large_net_yuan")),
                "l2_net_ratio": _to_float(row.get("l2_total_large_net_ratio")),
                "l2_active_ratio": _to_float(row.get("l2_large_net_ratio")),
                "l2_passive_ratio": _to_float(row.get("l2_passive_large_net_ratio")),
                "l2_vs_ratio": _to_float(row.get("l2_large_vs_large_ratio")),
                "l2_active_buy_ratio": _to_float(row.get("l2_active_buy_ratio")),
            }
        )
        prev_adj_close = cl

    if not calibrated:
        return []

    # 2. 按目标周期分桶（1D/ND 按交易日序，1W 按 ISO 周，1M 按自然月）
    buckets: list[list[dict[str, Any]]] = []
    if parsed.kind == "day":
        step = parsed.step
        for i in range(0, len(calibrated), step):
            buckets.append(calibrated[i : i + step])
    elif parsed.kind == "week":
        cur_key: tuple[int, int] | None = None
        for b in calibrated:
            d = date(int(b["trade_date"][:4]), int(b["trade_date"][4:6]), int(b["trade_date"][6:8]))
            iso = d.isocalendar()
            k = (iso[0], iso[1])
            if k != cur_key:
                buckets.append([b])
                cur_key = k
            else:
                buckets[-1].append(b)
    else:  # month
        cur_ym: str | None = None
        for b in calibrated:
            ym = b["trade_date"][:6]
            if ym != cur_ym:
                buckets.append([b])
                cur_ym = ym
            else:
                buckets[-1].append(b)

    # 3. 聚合各桶 OHLCV + 精确振幅 + 双换手率
    out: list[dict[str, Any]] = []
    prev_out_close: float | None = None
    for bucket in buckets:
        first = bucket[0]
        last = bucket[-1]
        td = last["trade_date"]
        op = first["open"]
        hi = max(b["high"] for b in bucket)
        lo = min(b["low"] for b in bucket)
        cl = last["close"]
        pc = prev_out_close if (prev_out_close is not None and prev_out_close > 0) else first["pre_close"]
        vol_sum = sum(b["vol"] for b in bucket)
        amt_sum = sum(b["amount_yuan"] for b in bucket)

        trs = [b["tr"] for b in bucket if b["tr"] is not None]
        trfs = [b["trf"] for b in bucket if b["trf"] is not None]
        tr_out = round(sum(trs), 4) if trs else None
        trf_out = round(sum(trfs), 4) if trfs else None

        pct_chg = round((cl / pc - 1.0) * 100.0, 4) if pc > 0 else 0.0
        amp_pct = round((hi - lo) / pc * 100.0, 4) if pc > 0 else 0.0

        rec_out: dict[str, Any] = {
            "trade_date": td,
            "start_date": first["trade_date"],
            "time": f"{td[:4]}-{td[4:6]}-{td[6:8]}",
            "open": round(op, 4),
            "high": round(hi, 4),
            "low": round(lo, 4),
            "close": round(cl, 4),
            "pre_close": round(pc, 4),
            "vol": round(vol_sum, 4),
            "amount_yuan": round(amt_sum, 2),
            "pct_chg": pct_chg,
            "amplitude_pct": amp_pct,
            "turnover_rate": tr_out,
            "turnover_rate_f": trf_out,
            "bar_count": len(bucket),
            "timeframe": parsed.canonical,
            "adj": adj_mode,
        }
        l2_days = [b for b in bucket if b.get("l2_net_ratio") is not None or b.get("l2_amt") is not None]
        if l2_days:
            if len(bucket) == 1:
                b0 = bucket[0]
                if b0.get("l2_amt") is not None:
                    rec_out["l2_total_amount_yuan"] = round(float(b0["l2_amt"]), 2)
                if b0.get("l2_net") is not None:
                    rec_out["l2_total_large_net_yuan"] = round(float(b0["l2_net"]), 2)
                if b0.get("l2_net_ratio") is not None:
                    rec_out["l2_total_large_net_ratio"] = round(float(b0["l2_net_ratio"]), 6)
                if b0.get("l2_active_ratio") is not None:
                    rec_out["l2_large_net_ratio"] = round(float(b0["l2_active_ratio"]), 6)
                if b0.get("l2_passive_ratio") is not None:
                    rec_out["l2_passive_large_net_ratio"] = round(float(b0["l2_passive_ratio"]), 6)
                if b0.get("l2_vs_ratio") is not None:
                    rec_out["l2_large_vs_large_ratio"] = round(float(b0["l2_vs_ratio"]), 6)
                if b0.get("l2_active_buy_ratio") is not None:
                    rec_out["l2_active_buy_ratio"] = round(float(b0["l2_active_buy_ratio"]), 6)
            else:
                l2_amt_sum = sum(float(b["l2_amt"]) for b in l2_days if b.get("l2_amt") is not None)
                l2_net_sum = sum(float(b["l2_net"]) for b in l2_days if b.get("l2_net") is not None)
                if l2_amt_sum > 0:
                    rec_out["l2_total_amount_yuan"] = round(l2_amt_sum, 2)
                    rec_out["l2_total_large_net_yuan"] = round(l2_net_sum, 2)
                    rec_out["l2_total_large_net_ratio"] = round(l2_net_sum / l2_amt_sum, 6)
                act_vals = [float(b["l2_active_buy_ratio"]) for b in l2_days if b.get("l2_active_buy_ratio") is not None]
                if act_vals:
                    rec_out["l2_active_buy_ratio"] = round(sum(act_vals) / len(act_vals), 6)
        out.append(rec_out)
        prev_out_close = cl

    return out


def _detect_day_convention(hhmm_list: Sequence[tuple[int, int]], convention: TimestampConvention) -> Literal["end", "start"]:
    """自动探测单日 1m 分钟线的时间戳打标约定（收盘打标 ``end`` vs 开盘打标 ``start``）。

    判定逻辑：
        - 含 ``11:30`` 或 ``15:00`` 且不含 ``09:30`` -> 典型收盘打标（如通达信/BaoStock/Tushare）；
        - 含 ``09:30`` 且不含 ``11:30``/``15:00`` -> 典型开盘打标（如部分海外/聚宽风格）；
        - 无法区分时默认按 A 股最常见的收盘打标 ``"end"`` 处理。
    """
    if convention in {"end", "start"}:
        return convention
    s = set(hhmm_list)
    has_end_markers = (11, 30) in s or (15, 0) in s
    has_open_marker = (9, 30) in s
    if has_end_markers and not has_open_marker:
        return "end"
    if has_open_marker and not has_end_markers:
        return "start"
    return "end"


def _trading_minute_index(hh: int, mm: int, convention: Literal["end", "start"]) -> int | None:
    """将 A 股盘中时间映射到当日连续交易分钟序号 ``0..239``。

    映射范围：
        - 上午场 09:30-11:30 映射为 ``0..119``；
        - 午休 11:30-13:00 及盘前/盘后非连续交易分钟返回 ``None`` 丢弃；
        - 下午场 13:00-15:00 映射为 ``120..239``。
    """
    total = hh * 60 + mm
    if convention == "end":
        # 收盘打标：第 0 分钟收于 09:31（若源数据将集合竞价合并进 09:30，也归入第 0 分钟），上午末根收于 11:30
        if total == 9 * 60 + 30:
            return 0
        if 9 * 60 + 31 <= total <= 11 * 60 + 30:
            return total - (9 * 60 + 31)
        # 下午首根收于 13:01（13:00 若出现则并入下午第 0 分钟即 120），全天末根收于 15:00 -> 239
        if total == 13 * 60:
            return 120
        if 13 * 60 + 1 <= total <= 15 * 60:
            return 120 + (total - (13 * 60 + 1))
        return None

    # 开盘打标（convention == "start"）：上午 09:30..11:29 -> 0..119；下午 13:00..14:59 -> 120..239
    if 9 * 60 + 30 <= total <= 11 * 60 + 29:
        return total - (9 * 60 + 30)
    if 13 * 60 <= total <= 14 * 60 + 59:
        return 120 + (total - 13 * 60)
    if total == 15 * 60:
        # 收盘集合竞价 15:00 归并到最后一分钟桶 239，避免额外产生跨出 15:00 的孤立尾桶
        return 239
    return None


def _bucket_end_hhmm(bucket_idx: int, step: int) -> tuple[int, int]:
    """根据交易分钟桶序号与步长 ``step`` 计算该桶的收盘时间戳 ``(hour, minute)``。

    与 ``alert_scheduler.list_bar_close_times`` 完全同构：自动跳过 11:30-13:00 午休，
    当 ``(bucket_idx + 1) * step > 240``（例如 ``7m`` 的第 35 桶）时强制截断于 15:00 收口不跨日。
    """
    end_offset = min((bucket_idx + 1) * step, 240)
    if end_offset <= 120:
        total = 9 * 60 + 30 + end_offset
    else:
        total = 13 * 60 + (end_offset - 120)
    return total // 60, total % 60


def _normalize_daily_meta(
    daily_meta: Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]] | None,
) -> dict[str, Mapping[str, Any]]:
    """将日频元数据统一索引为 ``{YYYYMMDD: row}`` 字典，兼容按日期映射与按行列表两种入参形态。"""
    if daily_meta is None:
        return {}
    if isinstance(daily_meta, Mapping):
        return {_norm_ymd(k): v for k, v in daily_meta.items()}
    out: dict[str, Mapping[str, Any]] = {}
    for row in daily_meta:
        if "trade_date" in row:
            out[_norm_ymd(row["trade_date"])] = row
    return out


def _resolve_meta_shares_wan(
    meta: Mapping[str, Any],
    *,
    fallback_day_vol_hands: float = 0.0,
) -> tuple[float | None, float | None]:
    """从单日元数据解析有效流通股本/自由流通股本（单位：万股）。

    若未直接提供 ``float_share`` / ``free_share`` 字段，则利用恒等式
    ``share_wan = day_vol_hands / day_turnover_rate_pct`` 由日总成交手数与日换手率反推，
    使自定义分钟线（如 7m/8m）的各桶换手率求和严格还原当日日换手率。
    """
    float_share_wan = _to_float(meta.get("float_share"))
    free_share_wan = _to_float(meta.get("free_share"))
    day_vol_meta = _to_float(meta.get("vol") if meta.get("vol") is not None else meta.get("day_vol"))
    day_vol_hands = day_vol_meta if (day_vol_meta is not None and day_vol_meta > 0) else fallback_day_vol_hands

    if float_share_wan is None or float_share_wan <= 0:
        day_tr = _to_float(meta.get("turnover_rate"))
        if day_tr is not None and day_tr > 0 and day_vol_hands > 0:
            float_share_wan = day_vol_hands / day_tr
        else:
            float_share_wan = None

    if free_share_wan is None or free_share_wan <= 0:
        day_trf = _to_float(meta.get("turnover_rate_f"))
        if day_trf is not None and day_trf > 0 and day_vol_hands > 0:
            free_share_wan = day_vol_hands / day_trf
        else:
            free_share_wan = None

    return float_share_wan, free_share_wan


def resample_intraday_bars(
    minute_bars: Sequence[Mapping[str, Any]],
    tf: str = "5m",
    *,
    daily_meta: Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]] | None = None,
    adj: AdjMode = "qfq",
    anchor_adj_factor: float | None = None,
    timestamp_convention: TimestampConvention = "auto",
    vol_unit: VolUnit = "hand",
) -> list[dict[str, Any]]:
    """将 1 分钟不复权 K 线按 A 股交易时段重采样为任意自定义 Nm (1..240m，如 2m/3m/5m/8m/12m/15m/30m/60m)。

    核心保障：
    1. 重采样前按日频 adj_factor 完成动态前复权（实盘当日 T 尚无日终分区时自动沿用 T-1 已知复权因子，零跳空）；
    2. 严格对齐 09:30-11:30 + 13:00-15:00（240 交易分钟），自动跳过 90 分钟午休，尾桶截断于 15:00 绝不跨日；
    3. 全周期计算振幅 amplitude_pct（每日首根取当日昨收 pre_close，其余取前一根同周期收盘价）；
    4. 全周期计算名义换手率 turnover_rate 与自由换手率 turnover_rate_f（优先 float_share/free_share，缺失时由 day_vol / day_tr 反推，实盘当日自动沿用最近交易日股本）。
    """
    parsed = parse_timeframe(tf)
    if not parsed.is_intraday:
        raise ValueError(f"resample_intraday_bars expects minute timeframe (1m..240m), got {tf!r}")
    adj_mode = _norm_adj(adj)

    if not minute_bars:
        return []

    meta_by_date = _normalize_daily_meta(daily_meta)
    sorted_meta_dates = sorted(meta_by_date.keys())

    # 1. 按交易日分组原始 1m K 线
    by_day: dict[str, list[tuple[int, int, Mapping[str, Any]]]] = {}
    for bar in minute_bars:
        ymd, hh, mm = _parse_intraday_dt(bar)
        by_day.setdefault(ymd, []).append((hh, mm, bar))

    sorted_days = sorted(by_day.keys())

    # 预先整理所有日期的已知正向 adj_factor，便于盘中实时日 T 精确向前沿用
    known_af_by_date: list[tuple[str, float]] = []
    for d in sorted_meta_dates:
        af = _to_float((meta_by_date.get(d) or {}).get("adj_factor"))
        if af is not None and af > 0:
            known_af_by_date.append((d, af))

    def _lookup_adj_factor(ymd: str, day_bars: list[tuple[int, int, Mapping[str, Any]]]) -> float:
        """按因果优先级查找指定交易日 ``ymd`` 的有效复权因子。

        查找顺序：当日 ``daily_meta`` -> 当日 1m 记录自带 ``adj_factor`` -> ``<= ymd`` 的最近历史有效因子
        （实盘当日 ``T`` 尚无日终分区时自动命中 ``T-1``） -> 已知最早因子 -> 全局锚定因子 ``anchor``。
        """
        exact = _to_float((meta_by_date.get(ymd) or {}).get("adj_factor"))
        if exact is not None and exact > 0:
            return exact
        for _, _, b in day_bars:
            baf = _to_float(b.get("adj_factor"))
            if baf is not None and baf > 0:
                return baf
        # 向前沿用 <= ymd 的最近有效复权因子（实盘当日 T > max(meta) 时自然命中 T-1 = anchor）
        latest_le: float | None = None
        for d, af in known_af_by_date:
            if d <= ymd:
                latest_le = af
            else:
                break
        if latest_le is not None:
            return latest_le
        if known_af_by_date:
            return known_af_by_date[0][1]
        return anchor

    # 2. 解析锚定复权因子（优先使用 daily_meta 最新有效日期，其次取 1m 样本内最后一天）
    anchor = anchor_adj_factor
    if anchor is None or anchor <= 0:
        if known_af_by_date:
            anchor = known_af_by_date[-1][1]
        else:
            anchor = 1.0
            found = False
            for d in reversed(sorted_days):
                for _, _, b in reversed(by_day[d]):
                    af = _to_float(b.get("adj_factor"))
                    if af is not None and af > 0:
                        anchor = af
                        found = True
                        break
                if found:
                    break

    # 3. 逐交易日独立做前复权 + 240 交易分钟分桶（保证绝不跨日聚合）
    step = parsed.step
    out: list[dict[str, Any]] = []
    prev_bar_close: float | None = None

    for ymd in sorted_days:
        raw_day_bars = sorted(by_day[ymd], key=lambda item: (item[0], item[1]))
        conv = _detect_day_convention([(h, m) for h, m, _ in raw_day_bars], timestamp_convention)
        dmeta = meta_by_date.get(ymd) or {}

        # 确定当日复权缩放系数（实盘当日无分区时自动向前沿用 T-1 复权因子 -> q = 1.0）
        eff_af = _lookup_adj_factor(ymd, raw_day_bars)
        q = _scale_factor(adj_mode, eff_af, anchor)

        # 映射有效交易分钟并校准价格
        buckets: dict[int, list[dict[str, Any]]] = {}
        day_sum_vol_hands = 0.0
        for hh, mm, b in raw_day_bars:
            m_idx = _trading_minute_index(hh, mm, conv)
            if m_idx is None:
                continue
            op_r = _to_float(b.get("open"))
            hi_r = _to_float(b.get("high"))
            lo_r = _to_float(b.get("low"))
            cl_r = _to_float(b.get("close"))
            if op_r is None or hi_r is None or lo_r is None or cl_r is None:
                continue
            vol_raw = _to_float(b.get("vol") if b.get("vol") is not None else b.get("volume")) or 0.0
            vol_h = _vol_to_hands(vol_raw, vol_unit)
            amt_yuan = _to_float(b.get("amount_yuan"))
            if amt_yuan is None:
                amt_yuan = _to_float(b.get("amount")) or 0.0
            day_sum_vol_hands += vol_h

            b_idx = m_idx // step
            buckets.setdefault(b_idx, []).append(
                {
                    "m_idx": m_idx,
                    "open": op_r * q,
                    "high": hi_r * q,
                    "low": lo_r * q,
                    "close": cl_r * q,
                    "vol": vol_h,
                    "amount_yuan": amt_yuan,
                }
            )

        if not buckets:
            continue

        # 计算当日有效流通股本 / 自由流通股本（万股）；盘中实时日尚未收盘落盘时自动沿用最近交易日股本
        float_share_wan, free_share_wan = _resolve_meta_shares_wan(
            dmeta,
            fallback_day_vol_hands=day_sum_vol_hands,
        )
        if float_share_wan is None or free_share_wan is None:
            for prior_d in reversed(sorted_meta_dates):
                if prior_d >= ymd:
                    continue
                p_float, p_free = _resolve_meta_shares_wan(meta_by_date[prior_d])
                if float_share_wan is None and p_float is not None:
                    float_share_wan = p_float
                if free_share_wan is None and p_free is not None:
                    free_share_wan = p_free
                if float_share_wan is not None and free_share_wan is not None:
                    break

        day_pre_close_raw = _to_float(dmeta.get("pre_close"))
        day_pre_close_adj = (day_pre_close_raw * q) if (day_pre_close_raw is not None and day_pre_close_raw > 0) else None
        if day_pre_close_adj is None and prev_bar_close is None:
            # 单日实盘拉取且无前日 1m 样本时，回退取最近交易日校准收盘价作为昨收
            for prior_d in reversed(sorted_meta_dates):
                if prior_d >= ymd:
                    continue
                pm = meta_by_date[prior_d]
                p_close = _to_float(pm.get("close"))
                if p_close is not None and p_close > 0:
                    p_af = _to_float(pm.get("adj_factor"))
                    p_q = _scale_factor(adj_mode, p_af if (p_af and p_af > 0) else eff_af, anchor)
                    day_pre_close_adj = p_close * p_q
                    break

        y_int, m_int, d_int = int(ymd[:4]), int(ymd[4:6]), int(ymd[6:8])
        for is_first_of_day, b_idx in enumerate(sorted(buckets.keys())):
            items = buckets[b_idx]
            op = items[0]["open"]
            hi = max(x["high"] for x in items)
            lo = min(x["low"] for x in items)
            cl = items[-1]["close"]
            vol_sum = sum(x["vol"] for x in items)
            amt_sum = sum(x["amount_yuan"] for x in items)

            # 当日首根分钟线的 prev_close 优先取当日校准后昨收 pre_close，其余取前一根同周期 K 线收盘价
            if is_first_of_day == 0 and day_pre_close_adj is not None and day_pre_close_adj > 0:
                pc = day_pre_close_adj
            elif prev_bar_close is not None and prev_bar_close > 0:
                pc = prev_bar_close
            else:
                pc = op

            pct_chg = round((cl / pc - 1.0) * 100.0, 4) if pc > 0 else 0.0
            amp_pct = round((hi - lo) / pc * 100.0, 4) if pc > 0 else 0.0
            tr_val = round(vol_sum / float_share_wan, 6) if (float_share_wan is not None and float_share_wan > 0) else None
            trf_val = round(vol_sum / free_share_wan, 6) if (free_share_wan is not None and free_share_wan > 0) else None

            end_h, end_m = _bucket_end_hhmm(b_idx, step)
            bar_dt = datetime(y_int, m_int, d_int, end_h, end_m, tzinfo=TZ_SHANGHAI)

            out.append(
                {
                    "trade_date": ymd,
                    "datetime": bar_dt.strftime("%Y-%m-%d %H:%M"),
                    "time": int(bar_dt.timestamp()),
                    "open": round(op, 4),
                    "high": round(hi, 4),
                    "low": round(lo, 4),
                    "close": round(cl, 4),
                    "pre_close": round(pc, 4),
                    "vol": round(vol_sum, 4),
                    "amount_yuan": round(amt_sum, 2),
                    "pct_chg": pct_chg,
                    "amplitude_pct": amp_pct,
                    "turnover_rate": tr_val,
                    "turnover_rate_f": trf_val,
                    "bar_count": len(items),
                    "timeframe": parsed.canonical,
                    "adj": adj_mode,
                }
            )
            prev_bar_close = cl

    return out


def fetch_tdx_1m_bars(
    code: str,
    exchange: str,
    *,
    count: int = 2400,
    timeout_sec: float = 5.0,
) -> list[dict[str, Any]]:
    """按需从通达信免费主站池拉取个股 1 分钟不复权 K 线（``category=8``，单页最多 800 根）。

    采用无缓存直连模式（适合离线脚本或一次性拉取）；高频 Web/盘中请求请优先使用
    ``TdxIntradayProvider`` 以享受测速缓存与 BaoStock 降级保护。
    """
    from bigb_stock.ingest.providers.tdx_provider import TdxBatchProvider

    sym = SymbolNormalizer.normalize(code, exchange=exchange)
    tdx_mkt, tdx_code = SymbolNormalizer.to_tdx(sym)
    prov = TdxBatchProvider(timeout_sec=timeout_sec)
    api = prov._connect_api()
    try:
        bars: list[dict[str, Any]] = []
        # 通达信协议从最新向历史倒序分页，每页前插到 bars 头部保证最终严格按时间升序
        start = 0
        page = 800
        while len(bars) < count:
            chunk = min(page, count - len(bars))
            raw = api.get_security_bars(8, tdx_mkt, tdx_code, start, chunk)
            if not raw:
                break
            bars = list(raw) + bars
            if len(raw) < chunk:
                break
            start += len(raw)
        return bars
    finally:
        try:
            api.disconnect()
        except Exception:
            pass
