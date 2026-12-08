"""通达信多主站分钟线供给端（含盘中/盘后自适应缓存与 BaoStock 深度历史备源）。

所属层级：
    指标层分钟行情供给适配模块（``bigb_stock.indicators``），直接实现 ``api/bars_service.py`` 所需的
    ``IntradayBarProvider`` 调用协议。

核心架构约束：
    1. **严格返回不复权原价**：本模块仅负责拉取并归一化原始分钟线，绝不在拉取阶段做静态前复权；
       所有动态因果前复权均由下游 ``resampler.resample_intraday_bars`` 结合日频 ``adj_factor`` 统一完成。
    2. **自适应 TTL 线程安全 LRU 缓存**：交易时段（09:15-15:05）采用短 TTL（默认 10s）保证盘中刷新，
       盘后/休市切换长 TTL（默认 8h）大幅减少对免费行情主站的重复请求；受 ``max_cache_entries`` 上限保护，
       契合 NAS 有限内存预算。
    3. **主备降级**：优先测速连接最快通达信主站分页拉取；遇到主站不可用或 5m-60m 深度历史超出 TDX 窗口时，
       按需降级至 BaoStock 备源。
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from datetime import time as dt_time
from typing import Any

from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.ingest.providers.tdx_provider import DEFAULT_TDX_HOSTS, probe_fastest_hosts
from bigb_stock.markets import TZ_SHANGHAI

# 通达信 pytdx K 线周期编码映射：8=1m, 0=5m, 1=15m, 2=30m, 3=60m
_TDX_CATEGORY_MAP: dict[str, int] = {
    "1m": 8,
    "5m": 0,
    "15m": 1,
    "30m": 2,
    "60m": 3,
}

# BaoStock 支持的分钟周期编码映射（BaoStock 原生不提供 1m，仅覆盖 5m-60m）
_BAOSTOCK_FREQ_MAP: dict[str, str] = {
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "60m": "60",
}

# 腾讯多周期实时分钟 K 线（支持 1m/5m/15m/30m/60m，严格返回不复权原价，实盘直连高稳定）
_TENCENT_MKLINE_URL = "https://ifzq.gtimg.cn/appstock/app/kline/mkline"
_TENCENT_MKLINE_MAP: dict[str, str] = {
    "1m": "m1",
    "5m": "m5",
    "15m": "m15",
    "30m": "m30",
    "60m": "m60",
}

# 新浪分钟 K 线（支持 5m/15m/30m/60m，不支持 1m，必须携带 Referer）
_SINA_KLINE_URL = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
_SINA_SCALE_MAP: dict[str, str] = {
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "60m": "60",
}

# 开盘啦当日实时 1 分钟分时（作为 1m 备源）
_KAIPANLA_LIVE_URL = "https://apphq.longhuvip.com/w1/api/index.php"

# 东方财富 HTTPS 分钟 K 线接口（端口 443 兜底，严格使用 fqt=0 拉取不复权原价）
_EM_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
_EM_KLT_MAP: dict[str, str] = {
    "1m": "1",
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "60m": "60",
}

# 依赖注入回调签名：用于单元测试或外部替换实盘网络拉取器
TdxBarFetcher = Callable[[str, str, int, int], list[dict[str, Any]]]
EastmoneyIntradayFetcher = Callable[[str, str, str, int], list[dict[str, Any]]]
BaoStockIntradayFetcher = Callable[[str, str, str, str, str], list[dict[str, Any]]]
HttpIntradayFetcher = Callable[[str, str, str, int], list[dict[str, Any]]]


def _is_intraday_session(now_sh: datetime) -> bool:
    """判断上海时间是否处于 A 股交易时段窗口（工作日 09:15-15:05，含集合竞价与收盘尾盘缓冲）。"""
    if now_sh.weekday() >= 5:
        return False
    t = now_sh.time()
    return dt_time(9, 15) <= t <= dt_time(15, 5)


def _to_cn_prefix(code: str, exchange: str) -> str:
    """将标准化代码与交易所转为腾讯/新浪通用前缀格式（``sh`` / ``sz`` / ``bj``）。"""
    ex = exchange.upper()
    if ex in {"SH", "CSI"}:
        return f"sh{code}"
    if ex == "BJ":
        return f"bj{code}"
    return f"sz{code}"


def _normalize_tencent_mkline(item: Sequence[Any]) -> dict[str, Any] | None:
    """解析腾讯 ``mkline`` 单条数组（注意其字段顺序为 ``[YYYYMMDDHHMM, open, close, high, low, vol(手)]``）。"""
    if not isinstance(item, (list, tuple)) or len(item) < 6:
        return None
    raw_ts = str(item[0] or "").strip()
    digits = "".join(ch for ch in raw_ts if ch.isdigit())
    if len(digits) < 12:
        return None
    dt_str = f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]} {digits[8:10]}:{digits[10:12]}"
    try:
        op = float(item[1])
        cl = float(item[2])
        hi = float(item[3])
        lo = float(item[4])
        vol = float(item[5])
    except (TypeError, ValueError):
        return None
    if op <= 0 or cl <= 0 or hi <= 0 or lo <= 0:
        return None
    return {
        "datetime": dt_str,
        "open": op,
        "high": hi,
        "low": lo,
        "close": cl,
        "vol": max(0.0, vol),  # 腾讯 mkline 成交量单位为手
        "amount": round(cl * max(0.0, vol) * 100.0, 2),
        "source": "tencent",
    }


def _normalize_sina_kline(item: dict[str, Any]) -> dict[str, Any] | None:
    """解析新浪 ``CN_MarketData.getKLineData`` 单条字典（成交量单位为股，换算为手）。"""
    if not isinstance(item, dict):
        return None
    dt_str = str(item.get("day") or "").strip()[:16]
    if len(dt_str) < 16:
        return None
    try:
        op = float(item["open"])
        hi = float(item["high"])
        lo = float(item["low"])
        cl = float(item["close"])
        vol_shares = float(item.get("volume") or 0.0)
    except (KeyError, TypeError, ValueError):
        return None
    if op <= 0 or cl <= 0 or hi <= 0 or lo <= 0:
        return None
    vol_hands = max(0.0, vol_shares) / 100.0
    return {
        "datetime": dt_str,
        "open": op,
        "high": hi,
        "low": lo,
        "close": cl,
        "vol": vol_hands,
        "amount": round(cl * max(0.0, vol_shares), 2),
        "source": "sina",
    }


def _normalize_kaipanla_trend(day_str: str, items: Sequence[Any]) -> list[dict[str, Any]]:
    """解析开盘啦 ``GetStockTrend`` 当日 1m 分时数组 ``[HH:MM, price, avg_px, vol(手), dir]``。"""
    digits = "".join(ch for ch in str(day_str or "") if ch.isdigit())
    if len(digits) < 8:
        return []
    ymd = f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]}"
    out: list[dict[str, Any]] = []
    prev_px: float | None = None
    for row in items:
        if not isinstance(row, (list, tuple)) or len(row) < 4:
            continue
        hhmm = str(row[0] or "").strip()[:5]
        if len(hhmm) != 5 or ":" not in hhmm:
            continue
        try:
            px = float(row[1])
            vol = float(row[3])
        except (TypeError, ValueError):
            continue
        if px <= 0:
            continue
        op = prev_px if (prev_px is not None and prev_px > 0) else px
        out.append(
            {
                "datetime": f"{ymd} {hhmm}",
                "open": op,
                "high": max(op, px),
                "low": min(op, px),
                "close": px,
                "vol": max(0.0, vol),
                "amount": round(px * max(0.0, vol) * 100.0, 2),
                "source": "kaipanla",
            }
        )
        prev_px = px
    return out


def _normalize_em_kline(raw_line: str) -> dict[str, Any] | None:
    """解析东方财富单条分钟 K 线逗号串为与通达信对齐的标准不复权字典（成交量单位：手，成交额：元）。"""
    parts = str(raw_line or "").split(",")
    if len(parts) < 7:
        return None
    dt_str = parts[0].strip()
    if len(dt_str) < 16:
        return None
    try:
        op = float(parts[1])
        cl = float(parts[2])
        hi = float(parts[3])
        lo = float(parts[4])
        vol = float(parts[5])
        amt = float(parts[6])
    except (TypeError, ValueError):
        return None
    # 过滤集合竞价阶段可能出现的 close=0.0 异常脏 K 线
    if op <= 0 or cl <= 0 or hi <= 0 or lo <= 0:
        return None
    return {
        "datetime": dt_str[:16],
        "open": op,
        "close": cl,
        "high": hi,
        "low": lo,
        "vol": vol,
        "amount": amt,
        "source": "eastmoney",
    }


def _normalize_bs_bar(row: dict[str, Any]) -> dict[str, Any] | None:
    """将 BaoStock 返回的单条分钟线记录归一化为与通达信/重采样器对齐的标准字典格式。

    若记录缺失合法时间戳或数值字段无法解析为浮点，则返回 ``None`` 供上层过滤丢弃。
    """
    raw_time = str(row.get("time") or "").strip()
    raw_date = str(row.get("date") or "").strip()
    dt_str = ""
    if len(raw_time) >= 12 and raw_time[:12].isdigit():
        # BaoStock 分钟线 time 字段格式为 17 位数字串：YYYYMMDDHHMMSSsss
        dt_str = f"{raw_time[0:4]}-{raw_time[4:6]}-{raw_time[6:8]} {raw_time[8:10]}:{raw_time[10:12]}"
    elif raw_date:
        dt_str = f"{raw_date} 15:00"
    if not dt_str:
        return None
    try:
        return {
            "datetime": dt_str,
            "open": float(row.get("open") or 0.0),
            "high": float(row.get("high") or 0.0),
            "low": float(row.get("low") or 0.0),
            "close": float(row.get("close") or 0.0),
            # BaoStock 分钟成交量单位为“股”，需除以 100 统一换算为“手”以对齐 TDX 与 resampler
            "vol": float(row.get("volume") or 0.0) / 100.0,
            "amount": float(row.get("amount") or 0.0),
            "source": "baostock",
        }
    except (TypeError, ValueError):
        return None


class TdxIntradayProvider:
    """多主站测速通达信 1m/5m 不复权分钟线客户端（带盘中/盘后自适应 TTL 缓存与 BaoStock 深度历史备源）。

    直接实现 ``api/bars_service.py`` 的 ``IntradayBarProvider`` 调用协议：
    ``provider(code, exchange, count) -> list[dict]``。
    """

    def __init__(
        self,
        *,
        hosts: Sequence[tuple[str, int]] = DEFAULT_TDX_HOSTS,
        timeout_sec: float = 5.0,
        intraday_ttl_sec: float = 10.0,
        post_market_ttl_sec: float = 28800.0,
        host_probe_ttl_sec: float = 600.0,
        negative_host_probe_ttl_sec: float = 60.0,
        max_cache_entries: int = 256,
        enable_http_primary: bool | None = None,
        enable_eastmoney_fallback: bool | None = None,
        enable_baostock_fallback: bool = True,
        tencent_fetcher: HttpIntradayFetcher | None = None,
        sina_fetcher: HttpIntradayFetcher | None = None,
        kaipanla_fetcher: HttpIntradayFetcher | None = None,
        tdx_fetcher: TdxBarFetcher | None = None,
        eastmoney_fetcher: EastmoneyIntradayFetcher | None = None,
        baostock_fetcher: BaoStockIntradayFetcher | None = None,
        clock: Callable[[], float] | None = None,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        """初始化分钟线客户端与多源降级策略（生产默认：腾讯 -> 新浪/开盘啦 -> TDX -> 东财 -> BaoStock）。"""
        self._hosts = tuple(hosts)
        self._timeout_sec = float(timeout_sec)
        self._intraday_ttl_sec = float(intraday_ttl_sec)
        self._post_market_ttl_sec = float(post_market_ttl_sec)
        self._host_probe_ttl_sec = float(host_probe_ttl_sec)
        self._negative_host_probe_ttl_sec = float(negative_host_probe_ttl_sec)
        self._max_cache_entries = max(1, int(max_cache_entries))

        has_http_mock = (
            tencent_fetcher is not None or sina_fetcher is not None or kaipanla_fetcher is not None
        )
        has_legacy_mock = (
            tdx_fetcher is not None or eastmoney_fetcher is not None or baostock_fetcher is not None
        )
        # 生产默认（无离线测试桩注入时）优先走高稳定腾讯/新浪/开盘啦 HTTPS 通道；
        # 仅注入传统 TDX/东财/BaoStock 测试桩时保持离线确定性路径不触碰外网。
        if enable_http_primary is None:
            self._enable_http_primary = has_http_mock or (not has_legacy_mock)
        else:
            self._enable_http_primary = bool(enable_http_primary)

        if enable_eastmoney_fallback is None:
            self._enable_eastmoney_fallback = (
                eastmoney_fetcher is not None
                or (not has_http_mock and tdx_fetcher is None and baostock_fetcher is None)
            )
        else:
            self._enable_eastmoney_fallback = bool(enable_eastmoney_fallback)
        self._enable_baostock_fallback = bool(enable_baostock_fallback)
        self._tencent_fetcher = tencent_fetcher
        self._sina_fetcher = sina_fetcher
        self._kaipanla_fetcher = kaipanla_fetcher
        self._tdx_fetcher = tdx_fetcher
        self._eastmoney_fetcher = eastmoney_fetcher
        self._baostock_fetcher = baostock_fetcher
        self._clock = clock or time.monotonic
        self._now_fn = now_fn or (lambda: datetime.now(TZ_SHANGHAI))

        # 线程锁保护 LRU 缓存与命中统计，网络 IO 放在锁外执行以避免相互阻塞
        self._lock = threading.Lock()
        self._cache: OrderedDict[tuple[str, str, str, int], tuple[float, list[dict[str, Any]]]] = OrderedDict()
        self._best_hosts: list[tuple[str, int]] = []
        self._best_hosts_ts: float = 0.0
        self._host_probe_failed_ts: float = -1e9
        self._hits: int = 0
        self._misses: int = 0

    def _current_ttl(self) -> float:
        """根据当前上海时间动态返回盘中短 TTL 或盘后长 TTL。"""
        now = self._now_fn()
        if now.tzinfo is None:
            now_sh = now.replace(tzinfo=TZ_SHANGHAI)
        else:
            now_sh = now.astimezone(TZ_SHANGHAI)
        return self._intraday_ttl_sec if _is_intraday_session(now_sh) else self._post_market_ttl_sec

    def _get_fast_hosts(self) -> list[tuple[str, int]]:
        """获取延迟最低的前若干个通达信行情主站，支持正向缓存与 7709 不通时的短时负向缓存。"""
        now_t = self._clock()
        if self._best_hosts and (now_t - self._best_hosts_ts) < self._host_probe_ttl_sec:
            return list(self._best_hosts)
        if (now_t - self._host_probe_failed_ts) < self._negative_host_probe_ttl_sec:
            return []
        probed = probe_fastest_hosts(self._hosts, timeout_sec=min(1.2, self._timeout_sec), top_k=4)
        if probed:
            self._best_hosts = probed
            self._best_hosts_ts = now_t
            return list(self._best_hosts)
        # 全部 7709 节点均无法握手时记录短时负缓存，避免每次切周期反复等待超时，秒切东财 HTTPS 兜底
        self._best_hosts = []
        self._host_probe_failed_ts = now_t
        return []

    def _fetch_tdx_live(self, code: str, exchange: str, category: int, count: int) -> list[dict[str, Any]]:
        """直连通达信主站分页拉取指定周期的不复权分钟线，返回按时间升序排列的最新 ``count`` 根。"""
        from pytdx.hq import TdxHq_API  # type: ignore[import-not-found]

        sym = SymbolNormalizer.normalize(code, exchange=exchange)
        tdx_mkt, tdx_code = SymbolNormalizer.to_tdx(sym)
        fast_hosts = self._get_fast_hosts()
        if not fast_hosts:
            raise RuntimeError("通达信 7709 端口当前不可达（已触发负缓存，将自动切换备源）")
        api = TdxHq_API(heartbeat=False, auto_retry=False)
        connected = False
        for host, port in fast_hosts:
            try:
                if api.connect(host, port, time_out=min(2.5, self._timeout_sec)):
                    connected = True
                    break
            except Exception as exc:
                logger.debug(f"TDX 分钟节点连接失败 {host}:{port}: {exc}")
        if not connected:
            self._best_hosts = []
            self._host_probe_failed_ts = self._clock()
            raise RuntimeError("所有通达信分钟线主站均无法连接")

        try:
            bars: list[dict[str, Any]] = []
            # 通达信协议单页上限 800 根，且 start=0 表示从最新向历史倒序翻页
            start = 0
            page = 800
            while len(bars) < count:
                chunk = min(page, count - len(bars))
                # 指数与个股/ETF 在通达信中需分别调用不同接口
                raw = (
                    api.get_index_bars(category, tdx_mkt, tdx_code, start, chunk)
                    if sym.asset_type == "index"
                    else api.get_security_bars(category, tdx_mkt, tdx_code, start, chunk)
                )
                if not raw:
                    break
                # 更早的历史页拼接在前方，保持整体序列严格按时间升序
                bars = list(raw) + bars
                if len(raw) < chunk:
                    break
                start += len(raw)
            return bars[-count:]
        finally:
            try:
                api.disconnect()
            except Exception:
                pass

    def _fetch_tencent_live(
        self,
        code: str,
        exchange: str,
        freq: str,
        count: int,
    ) -> list[dict[str, Any]]:
        """通过腾讯 ``ifzq.gtimg.cn`` 拉取 1m/5m/15m/30m/60m 不复权原价分钟 K 线。"""
        import httpx

        mk_freq = _TENCENT_MKLINE_MAP.get(freq)
        if mk_freq is None:
            return []
        sym = SymbolNormalizer.normalize(code, exchange=exchange)
        prefixed = _to_cn_prefix(sym.code, sym.exchange)
        req_len = max(10, min(int(count), 640))
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        }
        with httpx.Client(timeout=max(4.0, self._timeout_sec), headers=headers) as client:
            resp = client.get(_TENCENT_MKLINE_URL, params={"param": f"{prefixed},{mk_freq},,{req_len}"})
            resp.raise_for_status()
            payload = resp.json()
        node = ((payload.get("data") or {}).get(prefixed)) if isinstance(payload, dict) else None
        raw_bars = node.get(mk_freq) if isinstance(node, dict) else None
        if not isinstance(raw_bars, list):
            return []
        return [rec for item in raw_bars if (rec := _normalize_tencent_mkline(item)) is not None][-count:]

    def _fetch_sina_live(
        self,
        code: str,
        exchange: str,
        freq: str,
        count: int,
    ) -> list[dict[str, Any]]:
        """通过新浪 ``CN_MarketData.getKLineData`` 拉取 5m/15m/30m/60m 不复权分钟 K 线。"""
        import httpx

        scale = _SINA_SCALE_MAP.get(freq)
        if scale is None:
            return []
        sym = SymbolNormalizer.normalize(code, exchange=exchange)
        prefixed = _to_cn_prefix(sym.code, sym.exchange)
        req_len = max(10, min(int(count), 1023))
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
            "Referer": "https://finance.sina.com.cn/",
        }
        with httpx.Client(timeout=max(4.0, self._timeout_sec), headers=headers) as client:
            resp = client.get(
                _SINA_KLINE_URL,
                params={"symbol": prefixed, "scale": scale, "ma": "no", "datalen": str(req_len)},
            )
            resp.raise_for_status()
            payload = resp.json()
        if not isinstance(payload, list):
            return []
        return [rec for item in payload if (rec := _normalize_sina_kline(item)) is not None][-count:]

    def _fetch_kaipanla_1m_live(
        self,
        code: str,
        exchange: str,
        count: int,
    ) -> list[dict[str, Any]]:
        """通过开盘啦 ``StockL2Data.GetStockTrend`` 拉取当日实时 1 分钟分时（作为 1m 备源）。"""
        import httpx

        sym = SymbolNormalizer.normalize(code, exchange=exchange)
        headers = {
            "User-Agent": "lhb/5.13.0.9 (com.kaipanla.www; build:0; iOS 16.6.0) Alamofire/4.9.1",
            "Accept": "application/json, text/plain, */*",
        }
        with httpx.Client(timeout=max(4.0, self._timeout_sec), headers=headers) as client:
            resp = client.post(
                _KAIPANLA_LIVE_URL,
                data={
                    "c": "StockL2Data",
                    "a": "GetStockTrend",
                    "StockID": sym.code,
                    "apiv": "w35",
                    "PhoneOSNew": "1",
                },
            )
            resp.raise_for_status()
            payload = resp.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("trend"), list):
            return []
        day_str = str(payload.get("day") or self._now_fn().strftime("%Y%m%d"))
        return _normalize_kaipanla_trend(day_str, payload["trend"])[-count:]

    def _fetch_eastmoney_live(
        self,
        code: str,
        exchange: str,
        freq: str,
        count: int,
    ) -> list[dict[str, Any]]:
        """通过东方财富 HTTPS 接口拉取 1m/5m/15m/30m/60m 严格不复权原价分钟 K 线（443 端口穿透性强）。"""
        import httpx

        klt = _EM_KLT_MAP.get(freq)
        if klt is None:
            return []
        sym = SymbolNormalizer.normalize(code, exchange=exchange)
        market_prefix = "1" if sym.exchange in {"SH", "CSI"} else "0"
        params = {
            "secid": f"{market_prefix}.{sym.code}",
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
            "klt": klt,
            "fqt": "0",  # 严禁静态前复权，必须拉取不复权原价由本地 adj_factor 动态因果校准
            "lmt": str(max(1, min(int(count), 5000))),
            "end": "20500101",
            "ut": "fa5fd1943c7b386f172d6893dbfba10b",
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (compatible; bigb_stock/1.0)",
            "Referer": "https://quote.eastmoney.com/",
        }
        with httpx.Client(timeout=max(4.0, self._timeout_sec)) as client:
            resp = client.get(_EM_KLINE_URL, params=params, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
        klines = ((payload.get("data") or {}).get("klines")) if isinstance(payload, dict) else None
        if not isinstance(klines, list):
            return []
        return [rec for ln in klines if (rec := _normalize_em_kline(ln)) is not None][-count:]

    def _fetch_baostock_live(
        self,
        code: str,
        exchange: str,
        freq: str,
        start_date: str,
        end_date: str,
    ) -> list[dict[str, Any]]:
        """调用 BaoStock 备源拉取 5m-60m 深度历史不复权分钟线并归一化字段。"""
        from bigb_stock.ingest.providers.baostock_provider import BaoStockBatchProvider

        bs_freq = _BAOSTOCK_FREQ_MAP.get(freq)
        if bs_freq is None:
            return []
        sym = SymbolNormalizer.normalize(code, exchange=exchange)
        raw = BaoStockBatchProvider().fetch(
            "intraday_bar",
            symbol=sym.full_code,
            start_date=start_date,
            end_date=end_date,
            frequency=bs_freq,
        )
        out = [rec for r in raw if (rec := _normalize_bs_bar(r)) is not None]
        return out

    def fetch_bars(
        self,
        code: str,
        exchange: str,
        *,
        freq: str = "1m",
        count: int = 2400,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> list[dict[str, Any]]:
        """拉取不复权分钟 K 线（优先 TDX + 自适应 TTL 缓存，支持 5m-60m 回退 BaoStock）。

        Args:
            code: 证券代码（支持带交易所前缀/后缀，内部自动标准化）。
            exchange: 交易所代码（如 ``SH`` / ``SZ`` / ``BJ``）。
            freq: 基础分钟周期，支持 ``1m`` / ``5m`` / ``15m`` / ``30m`` / ``60m``。
            count: 期望返回的最大 K 线根数（默认 2400，约 10 个交易日的 1m 数据）。
            start_date: 可选起始日期（指定时若 TDX 返回不足 ``count`` 且为 5m-60m 将触发 BaoStock 补齐）。
            end_date: 可选结束日期（默认当天）。

        Returns:
            按时间升序排列的不复权分钟 K 线字典列表（返回深拷贝项，避免调用方修改污染缓存）。

        Raises:
            ValueError: 当 ``freq`` 不在支持列表内时抛出。
            Exception: 当主源与备源均失败且无任何数据时抛出原始 TDX 异常。
        """
        sym = SymbolNormalizer.normalize(code, exchange=exchange)
        freq_norm = str(freq or "1m").strip().lower()
        if freq_norm not in _TDX_CATEGORY_MAP:
            raise ValueError(f"unsupported intraday base freq {freq!r}; expected one of {sorted(_TDX_CATEGORY_MAP)}")
        category = _TDX_CATEGORY_MAP[freq_norm]
        req_count = max(1, int(count))

        cache_key = (sym.code, sym.exchange, freq_norm, req_count)
        ttl = self._current_ttl()
        now_t = self._clock()

        # 1. 先查进程内自适应 TTL 缓存，命中则刷新 LRU 顺序并返回浅拷贝防止外部篡改缓存内容
        with self._lock:
            cached = self._cache.get(cache_key)
            if cached is not None and (now_t - cached[0]) < ttl:
                self._cache.move_to_end(cache_key)
                self._hits += 1
                return [dict(b) for b in cached[1]]
            self._misses += 1

        # 2. 锁外执行多源拉取：生产环境优先腾讯 -> 新浪(5m+) / 开盘啦(1m) HTTPS 稳源，避免旧 TDX 节点超时
        bars: list[dict[str, Any]] = []
        primary_err: Exception | None = None

        if self._enable_http_primary:
            if freq_norm in _TENCENT_MKLINE_MAP:
                try:
                    if self._tencent_fetcher is not None:
                        tc_rows = list(self._tencent_fetcher(sym.code, sym.exchange, freq_norm, req_count))
                    else:
                        tc_rows = self._fetch_tencent_live(sym.code, sym.exchange, freq_norm, req_count)
                    if tc_rows:
                        bars = tc_rows[-req_count:]
                except Exception as exc:
                    primary_err = exc
                    logger.warning(f"腾讯分钟线拉取失败 {sym.full_code} ({freq_norm}): {exc}")

            if not bars and freq_norm in _SINA_SCALE_MAP:
                try:
                    if self._sina_fetcher is not None:
                        sn_rows = list(self._sina_fetcher(sym.code, sym.exchange, freq_norm, req_count))
                    else:
                        sn_rows = self._fetch_sina_live(sym.code, sym.exchange, freq_norm, req_count)
                    if sn_rows:
                        bars = sn_rows[-req_count:]
                except Exception as exc:
                    primary_err = primary_err or exc
                    logger.warning(f"新浪分钟备源失败 {sym.full_code} ({freq_norm}): {exc}")

            if not bars and freq_norm == "1m":
                try:
                    if self._kaipanla_fetcher is not None:
                        kp_rows = list(self._kaipanla_fetcher(sym.code, sym.exchange, freq_norm, req_count))
                    else:
                        kp_rows = self._fetch_kaipanla_1m_live(sym.code, sym.exchange, req_count)
                    if kp_rows:
                        bars = kp_rows[-req_count:]
                except Exception as exc:
                    primary_err = primary_err or exc
                    logger.warning(f"开盘啦 1m 分时备源失败 {sym.full_code}: {exc}")

        # 3. 当 HTTP 主源未启用或全部无结果时，走通达信 pytdx 通道
        tdx_err: Exception | None = None
        if not bars:
            try:
                if self._tdx_fetcher is not None:
                    bars = list(self._tdx_fetcher(sym.code, sym.exchange, category, req_count))
                elif not self._enable_http_primary or (
                    self._tencent_fetcher is None and self._sina_fetcher is None and self._kaipanla_fetcher is None
                ):
                    bars = self._fetch_tdx_live(sym.code, sym.exchange, category, req_count)
            except Exception as exc:
                tdx_err = exc
                logger.warning(f"TDX 分钟线拉取失败 {sym.full_code} ({freq_norm}): {exc}")

        # 4. 东方财富 HTTPS 兜底
        if not bars and self._enable_eastmoney_fallback and freq_norm in _EM_KLT_MAP:
            try:
                if self._eastmoney_fetcher is not None:
                    em_rows = list(self._eastmoney_fetcher(sym.code, sym.exchange, freq_norm, req_count))
                else:
                    em_rows = self._fetch_eastmoney_live(sym.code, sym.exchange, freq_norm, req_count)
                if em_rows:
                    bars = em_rows[-req_count:]
            except Exception as exc:
                logger.warning(f"东财 HTTPS 分钟备源失败 {sym.full_code} ({freq_norm}): {exc}")

        # 5. 当仍为空、或显式注入 1m 备源、或 5m-60m 需跨出短窗口拉取深度历史时自动回退 BaoStock
        need_bs = self._enable_baostock_fallback and (
            (not bars and freq_norm in _BAOSTOCK_FREQ_MAP)
            or (not bars and freq_norm == "1m" and self._baostock_fetcher is not None)
            or (freq_norm in _BAOSTOCK_FREQ_MAP and start_date is not None and len(bars) < req_count)
        )
        if need_bs:
            bs_freq = freq_norm if freq_norm in _BAOSTOCK_FREQ_MAP else "5m"
            now_dt = self._now_fn().date()
            e_date = (end_date or now_dt.strftime("%Y%m%d")).replace("-", "")[:8]
            s_date = (start_date or (now_dt - timedelta(days=60)).strftime("%Y%m%d")).replace("-", "")[:8]
            try:
                if self._baostock_fetcher is not None:
                    bs_rows = list(self._baostock_fetcher(sym.code, sym.exchange, bs_freq, s_date, e_date))
                else:
                    bs_rows = self._fetch_baostock_live(sym.code, sym.exchange, bs_freq, s_date, e_date)
                if bs_rows:
                    bars = bs_rows[-req_count:]
            except Exception as exc:
                logger.warning(f"BaoStock 分钟备源失败 {sym.full_code} ({bs_freq}): {exc}")
                err_to_raise = tdx_err or primary_err
                if not bars and err_to_raise is not None:
                    raise err_to_raise from exc

        err_to_raise = tdx_err or primary_err
        if not bars and err_to_raise is not None:
            raise err_to_raise

        # 5. 写回 LRU 缓存并执行容量淘汰，保护 NAS 容器内存水位
        with self._lock:
            self._cache[cache_key] = (self._clock(), [dict(b) for b in bars])
            self._cache.move_to_end(cache_key)
            while len(self._cache) > self._max_cache_entries:
                self._cache.popitem(last=False)

        return [dict(b) for b in bars]

    def __call__(self, code: str, exchange: str, count: int = 2400) -> list[dict[str, Any]]:
        """兼容 ``api.bars_service.IntradayBarProvider`` 签名：拉取 1m 不复权原价 K 线。"""
        return self.fetch_bars(code, exchange, freq="1m", count=count)

    def clear_cache(self) -> None:
        """线程安全地清空全部分钟线内存缓存。"""
        with self._lock:
            self._cache.clear()

    def cache_stats(self) -> dict[str, int]:
        """返回当前缓存条目数与累计命中/未命中统计，用于运行态可观测性诊断。"""
        with self._lock:
            return {
                "size": len(self._cache),
                "hits": self._hits,
                "misses": self._misses,
            }
