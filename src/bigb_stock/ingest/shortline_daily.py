"""短线复盘不可回补日频快照采集器。

所属层级：Tier 1 行情湖辅助采集层（``ingest``）。
设计原则与物理隔离约定：
1. **仅采不可回补快照**：收盘后从公开接口留存当日盘面广度、ETF 成交额排行与概念题材强度，
   供每日 AI 复盘与情绪周期研究使用；
2. **三表物理隔离与命名空间隔离**：
   - ``shortline_daily_market``：市场涨跌/连板/炸板率广度；
   - ``shortline_daily_etf``：ETF 排行，统一主键 ``(code, exchange)``；
   - ``shortline_daily_theme``：第三方概念题材，严格隔离在 ``(source, theme_id)`` 命名空间，
     绝不混入申万行业（``.SI``）；
3. **不阻断主日线链**：默认 ``fail_silently=True``，短线外网抖动绝不影响主行情入湖与选股流程；
4. **防脏日期覆写**：强校验返回快照日期与目标交易日一致，拒绝将过期快照错写至当日分区。
"""

from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.ingest.storage import MetaCatalog, partition_path, write_parquet_atomic

_EM_CLIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"


@dataclass(frozen=True, slots=True)
class ShortlineCollectResult:
    """短线日频快照采集执行结果。

    字段说明：
    - ``ok``：本次采集与落盘是否成功；
    - ``trade_date``：目标交易日（``YYYYMMDD``）；
    - ``written_tables``：实际写入的非空短线表列表；
    - ``row_counts``：各写入表的记录条数；
    - ``error``：失败时的异常摘要（``ok=True`` 时为 ``None``）。
    """

    ok: bool
    trade_date: str
    written_tables: list[str] = field(default_factory=list)
    row_counts: dict[str, int] = field(default_factory=dict)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """转换为可 JSON 序列化的结果字典。"""
        return {
            "ok": self.ok,
            "trade_date": self.trade_date,
            "written_tables": list(self.written_tables),
            "row_counts": dict(self.row_counts),
            "error": self.error,
        }


def _to_float(val: Any, default: float = 0.0) -> float:
    """安全转为浮点数，屏蔽空值、短横线占位符（``"-"`` / ``"--"``）及 NaN。"""
    if val is None or val in {"", "-", "--"}:
        return default
    try:
        f = float(val)
        return default if f != f else f
    except (TypeError, ValueError):
        return default


def _to_int(val: Any, default: int = 0) -> int:
    """安全转为整数（经浮点四舍五入），处理空值、占位符及 NaN。"""
    if val is None or val in {"", "-", "--"}:
        return default
    try:
        f = float(val)
        return default if f != f else int(round(f))
    except (TypeError, ValueError):
        return default


def _http_get_json(url: str, timeout_sec: float) -> dict[str, Any]:
    """发起轻量 GET 请求并解析 UTF-8 JSON 响应体。"""
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; bigb_stock/0.1)",
            "Accept": "application/json, text/plain, */*",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _default_fetch_snapshot(trade_date: str, timeout_sec: float) -> dict[str, Any]:
    """净室公开接口采集：拉取当日 ETF 成交额排行与核心概念板块强度快照。"""
    etf_params = urllib.parse.urlencode(
        {
            "pn": 1,
            "pz": 50,
            "po": 1,
            "np": 1,
            "fltt": 2,
            "invt": 2,
            "fid": "f6",
            "fs": "b:MK0021,b:MK0022,b:MK0023,b:MK0024",
            "fields": "f12,f13,f14,f2,f3,f6,f8",
        }
    )
    theme_params = urllib.parse.urlencode(
        {
            "pn": 1,
            "pz": 50,
            "po": 1,
            "np": 1,
            "fltt": 2,
            "invt": 2,
            "fid": "f3",
            "fs": "m:90+t:3",
            "fields": "f12,f14,f3,f6,f104,f105,f128,f140,f141",
        }
    )
    etf_payload = _http_get_json(f"{_EM_CLIST_URL}?{etf_params}", timeout_sec)
    theme_payload = _http_get_json(f"{_EM_CLIST_URL}?{theme_params}", timeout_sec)

    etf_diff = (etf_payload.get("data") or {}).get("diff") or []
    theme_diff = (theme_payload.get("data") or {}).get("diff") or []

    etf_rows = [
        {
            "code": str(item.get("f12") or ""),
            "market_num": item.get("f13"),
            "name": str(item.get("f14") or ""),
            "close": _to_float(item.get("f2")),
            "pct_chg": _to_float(item.get("f3")),
            "amount_yuan": _to_float(item.get("f6")),
            "turnover_rate": _to_float(item.get("f8")),
            "source": "eastmoney_etf",
        }
        for item in etf_diff
    ]
    theme_rows = [
        {
            "source": "eastmoney_theme",
            "theme_id": str(item.get("f12") or ""),
            "theme_name": str(item.get("f14") or ""),
            "pct_chg": _to_float(item.get("f3")),
            "strength_score": _to_float(item.get("f3")),
            "up_count": _to_int(item.get("f104")),
            "limit_up_count": 0,
            "leader_code": str(item.get("f140") or ""),
            "leader_market_num": item.get("f141"),
        }
        for item in theme_diff
    ]
    up_sum = sum(r["up_count"] for r in theme_rows[:1])
    market_row = {
        "trade_date": trade_date,
        "up_count": up_sum,
        "down_count": 0,
        "limit_up_count": 0,
        "limit_down_count": 0,
        "broken_count": 0,
        "broken_rate_pct": 0.0,
        "max_streak": 0,
        "market_amount_yi": round(sum(r["amount_yuan"] for r in etf_rows) / 1e8, 2),
        "source": "shortline_daily",
    }
    return {
        "trade_date": trade_date,
        "market": [market_row],
        "etf": etf_rows,
        "theme": theme_rows,
    }


class ShortlineDailyCollector:
    """净室最小化短线日频采集器（仅采无法历史回补的最新交易日快照，绝不阻断主日线链）。

    输出 3 张物理隔离表：
    - ``data/raw/shortline_daily_market/date=YYYYMMDD/data.parquet``：市场盘面广度与连板高度快照
    - ``data/raw/shortline_daily_etf/date=YYYYMMDD/data.parquet``：ETF 成交额/涨幅排行（对齐 ``(code, exchange)``）
    - ``data/raw/shortline_daily_theme/date=YYYYMMDD/data.parquet``：核心题材强度（独立 ``(source, theme_id)`` 命名空间，永不混入申万 ``.SI``）
    """

    def __init__(
        self,
        raw_dir: str | Path,
        *,
        catalog_db_path: str | Path | None = None,
        timeout_sec: float = 15.0,
        max_retries: int = 3,
        fetch_fn: Callable[[str, float], dict[str, Any]] | None = None,
    ) -> None:
        """初始化短线日频采集器。

        参数：
        - ``raw_dir``：行情湖根目录；
        - ``catalog_db_path``：可选 DuckDB 元数据目录路径（传入时同步更新 ``sync_meta``）；
        - ``timeout_sec`` / ``max_retries``：接口请求超时与重试次数（指数退避，上限 4s）；
        - ``fetch_fn``：可选采集函数注入，用于单元测试隔离外部网络。
        """
        self.raw_dir = Path(raw_dir)
        self.catalog_db_path = Path(catalog_db_path) if catalog_db_path else None
        self.timeout_sec = float(timeout_sec)
        self.max_retries = max(1, int(max_retries))
        self._fetch_fn = fetch_fn or _default_fetch_snapshot

    def _fetch_with_retry(self, td: str) -> dict[str, Any]:
        """带指数退避重试的快照拉取包装器，耗尽重试次数后抛出 ``RuntimeError``。"""
        last_err: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return self._fetch_fn(td, self.timeout_sec)
            except Exception as exc:
                last_err = exc
                if attempt < self.max_retries:
                    wait = min(0.5 * (2 ** (attempt - 1)), 4.0)
                    logger.warning(f"短线日频采集异常(第{attempt}次): {exc}，{wait:.1f}s 后重试")
                    time.sleep(wait)
        raise RuntimeError(f"shortline daily fetch failed after {self.max_retries} attempts: {last_err}") from last_err

    @staticmethod
    def _normalize_market_rows(rows: list[dict[str, Any]], td: str) -> list[dict[str, Any]]:
        """标准化市场盘面广度快照行，若上游未提供炸板率则自动按 ``broken / (limit_up + broken)`` 计算。"""
        out: list[dict[str, Any]] = []
        for r in rows:
            lu = _to_int(r.get("limit_up_count"))
            br = _to_int(r.get("broken_count"))
            denom = lu + br
            broken_rate = (
                round(_to_float(r.get("broken_rate_pct")), 2)
                if r.get("broken_rate_pct") is not None
                else (round(br / denom * 100.0, 2) if denom > 0 else 0.0)
            )
            out.append(
                {
                    "trade_date": td,
                    "up_count": _to_int(r.get("up_count")),
                    "down_count": _to_int(r.get("down_count")),
                    "limit_up_count": lu,
                    "limit_down_count": _to_int(r.get("limit_down_count")),
                    "broken_count": br,
                    "broken_rate_pct": broken_rate,
                    "max_streak": _to_int(r.get("max_streak")),
                    "market_amount_yi": round(_to_float(r.get("market_amount_yi")), 2),
                    "source": str(r.get("source") or "shortline_daily"),
                }
            )
        return out

    @staticmethod
    def _normalize_etf_rows(rows: list[dict[str, Any]], td: str) -> list[dict[str, Any]]:
        """标准化 ETF 排行记录：统一转换为 ``(code, exchange)`` 主键、去重并按排名升序返回。"""
        seen: dict[tuple[str, str], dict[str, Any]] = {}
        for idx, r in enumerate(rows, start=1):
            raw_code = str(r.get("code") or r.get("symbol") or "").strip()
            raw_exch = r.get("exchange")
            mkt_num = r.get("market_num")
            try:
                if raw_exch:
                    sym = SymbolNormalizer.normalize(raw_code, exchange=str(raw_exch), asset_type="etf")
                elif mkt_num is not None and str(mkt_num).isdigit():
                    sym = SymbolNormalizer.normalize(f"{int(mkt_num)}.{raw_code}", asset_type="etf")
                else:
                    sym = SymbolNormalizer.normalize(raw_code, asset_type="etf")
            except ValueError:
                continue
            seen[(sym.code, sym.exchange)] = {
                "code": sym.code,
                "exchange": sym.exchange,
                "asset_type": "etf",
                "trade_date": td,
                "name": str(r.get("name") or ""),
                "close": round(_to_float(r.get("close")), 4),
                "pct_chg": round(_to_float(r.get("pct_chg")), 4),
                "amount_yuan": round(_to_float(r.get("amount_yuan")), 2),
                "turnover_rate": round(_to_float(r.get("turnover_rate")), 4),
                "rank": _to_int(r.get("rank"), idx),
                "source": str(r.get("source") or "shortline_daily"),
            }
        return sorted(seen.values(), key=lambda x: (x["rank"], x["code"], x["exchange"]))

    @staticmethod
    def _normalize_theme_rows(rows: list[dict[str, Any]], td: str) -> list[dict[str, Any]]:
        """标准化概念题材强度记录：隔离在 ``(source, theme_id)`` 命名空间并解析领涨龙头股代码。"""
        seen: dict[tuple[str, str], dict[str, Any]] = {}
        for idx, r in enumerate(rows, start=1):
            src = str(r.get("source") or "shortline_theme").strip()
            tid = str(r.get("theme_id") or "").strip()
            tname = str(r.get("theme_name") or r.get("name") or "").strip()
            if not tid:
                continue
            try:
                # 第三方题材统一经 normalize_theme 生成命名空间键，避免与申万行业代码冲突
                theme = SymbolNormalizer.normalize_theme(src, tid, name=tname)
            except ValueError:
                continue

            # 解析题材领涨龙头股为标准 (code, exchange)，解析失败时置空而不丢弃整条题材
            leader_code: str | None = None
            leader_exchange: str | None = None
            raw_leader = str(r.get("leader_code") or "").strip()
            if raw_leader:
                try:
                    raw_l_exch = r.get("leader_exchange")
                    raw_l_mkt = r.get("leader_market_num")
                    if raw_l_exch:
                        lsym = SymbolNormalizer.normalize(raw_leader, exchange=str(raw_l_exch), asset_type="stock")
                    elif raw_l_mkt is not None and str(raw_l_mkt).isdigit():
                        lsym = SymbolNormalizer.normalize(f"{int(raw_l_mkt)}.{raw_leader}", asset_type="stock")
                    else:
                        lsym = SymbolNormalizer.normalize(raw_leader, asset_type="stock")
                    leader_code = lsym.code
                    leader_exchange = lsym.exchange
                except ValueError:
                    leader_code = None
                    leader_exchange = None

            seen[theme.key] = {
                "source": theme.source,
                "theme_id": theme.theme_id,
                "namespaced_id": theme.namespaced_id,
                "trade_date": td,
                "theme_name": theme.name,
                "strength_score": round(_to_float(r.get("strength_score")), 4),
                "pct_chg": round(_to_float(r.get("pct_chg")), 4),
                "up_count": _to_int(r.get("up_count")),
                "limit_up_count": _to_int(r.get("limit_up_count")),
                "leader_code": leader_code,
                "leader_exchange": leader_exchange,
                "rank": _to_int(r.get("rank"), idx),
            }
        return sorted(seen.values(), key=lambda x: (x["rank"], x["source"], x["theme_id"]))

    def collect_daily(
        self,
        trade_date: str | None = None,
        *,
        fail_silently: bool = True,
    ) -> ShortlineCollectResult:
        """采集并原子落盘当日短线不可回补数据；默认 ``fail_silently=True`` 永不阻断主日线链。

        关键防御：若返回快照的 ``trade_date`` 与目标日期不符，直接拒绝写入以防陈旧快照污染当日分区。
        """
        td = (trade_date or date.today().strftime("%Y%m%d")).replace("-", "")[:8]
        try:
            payload = self._fetch_with_retry(td)
            payload_date = str(payload.get("trade_date") or td).replace("-", "")[:8]
            # 严格校验快照日期一致性，防止非交易日或接口滞后导致跨日误覆写
            if payload_date != td:
                raise ValueError(
                    f"shortline snapshot date mismatch: expected {td}, got {payload_date} (refusing stale overwrite)"
                )

            written_tables: list[str] = []
            row_counts: dict[str, int] = {}

            market_rows = self._normalize_market_rows(list(payload.get("market") or []), td)
            if market_rows:
                write_parquet_atomic(partition_path(self.raw_dir, "shortline_daily_market", td), market_rows)
                written_tables.append("shortline_daily_market")
                row_counts["shortline_daily_market"] = len(market_rows)

            etf_rows = self._normalize_etf_rows(list(payload.get("etf") or []), td)
            if etf_rows:
                write_parquet_atomic(partition_path(self.raw_dir, "shortline_daily_etf", td), etf_rows)
                written_tables.append("shortline_daily_etf")
                row_counts["shortline_daily_etf"] = len(etf_rows)

            theme_rows = self._normalize_theme_rows(list(payload.get("theme") or []), td)
            if theme_rows:
                write_parquet_atomic(partition_path(self.raw_dir, "shortline_daily_theme", td), theme_rows)
                written_tables.append("shortline_daily_theme")
                row_counts["shortline_daily_theme"] = len(theme_rows)

            if self.catalog_db_path is not None and written_tables:
                with MetaCatalog(self.catalog_db_path) as meta:
                    for tbl in written_tables:
                        meta.update_last_date(tbl, td, source="shortline_daily")

            return ShortlineCollectResult(
                ok=True,
                trade_date=td,
                written_tables=written_tables,
                row_counts=row_counts,
            )
        except Exception as exc:
            logger.warning(f"短线日频采集跳过（不影响主链）: {exc}")
            if not fail_silently:
                raise
            return ShortlineCollectResult(ok=False, trade_date=td, error=str(exc))
