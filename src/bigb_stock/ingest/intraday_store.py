"""自选股 1 分钟不复权行情持久化仓（Tier 1 行情湖增量扩展表 ``intraday_1m``）。

所属层级：
    Tier 1 权威行情湖持久化层（``bigb_stock.ingest``）。

核心架构约束：
1. **严格只写不复权原价**：落盘路径为 ``$BIGB_HOME/data/raw/intraday_1m/symbol={code}.{exchange}/data.parquet``，
   仅存原始不复权 OHLC、成交量（手）与成交额（元），绝不落盘静态前复权价格；
   动态前复权由读端 ``bars_service`` + ``resampler`` 结合 ``adj_factor`` 实时因果计算。
2. **三层物理隔离**：
   - 写入口（``upsert_symbol_1m_bars`` / ``sync_watchlist_intraday_1m``）仅由 ``bigb-batch`` 与离线 CLI 调用；
   - 读入口（``load_stored_1m_bars``）严格只读，供 ``bigb-api`` 在 ``:ro`` 挂载下毫秒级直读；
   - 存储列严格使用联合主键 ``(code, exchange)``，绝不含 ``ts_code`` 列。
3. **原子落盘与去重**：按 ``datetime`` 升序去重（新数据覆盖同分钟旧值），经 ``write_df_parquet_atomic``
   以 Zstd 压缩原子替换，防止 NAS 断电损坏文件。
"""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.ingest.storage import write_df_parquet_atomic

INTRADAY_1M_TABLE = "intraday_1m"


def intraday_1m_path(raw_dir: str | Path, code: str, exchange: str) -> Path:
    """解析单只标的 1 分钟不复权 Parquet 仓文件路径（按股分区，零 ``ts_code`` 列）。"""
    sym = SymbolNormalizer.normalize(code, exchange=exchange)
    return Path(raw_dir) / INTRADAY_1M_TABLE / f"symbol={sym.full_code}" / "data.parquet"


def _normalize_raw_1m_row(raw: dict[str, Any], *, code: str, exchange: str) -> dict[str, Any] | None:
    """将通达信 / 东财 / BaoStock 原始分钟行统一规整为标准入库字典（不复权原价 + 手 + 元）。"""
    dt_raw = str(raw.get("datetime") or raw.get("timestamp") or "").strip()
    dt_str = ""
    trade_date = ""
    if dt_raw:
        clean = dt_raw.replace("T", " ").replace("/", "-")
        digits = "".join(ch for ch in clean if ch.isdigit())
        if len(digits) >= 12:
            trade_date = digits[:8]
            dt_str = f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]} {digits[8:10]}:{digits[10:12]}"
    elif raw.get("year") and raw.get("month") and raw.get("day"):
        y = int(raw["year"])
        m = int(raw["month"])
        d = int(raw["day"])
        hh = int(raw.get("hour") or 0)
        mm = int(raw.get("minute") or 0)
        trade_date = f"{y:04d}{m:02d}{d:02d}"
        dt_str = f"{y:04d}-{m:02d}-{d:02d} {hh:02d}:{mm:02d}"

    if not dt_str or len(trade_date) != 8:
        return None

    try:
        op = float(raw["open"])
        hi = float(raw["high"])
        lo = float(raw["low"])
        cl = float(raw["close"])
    except (KeyError, TypeError, ValueError):
        return None
    if not (op > 0 and hi > 0 and lo > 0 and cl > 0):
        return None

    vol_raw = raw.get("vol") if raw.get("vol") is not None else raw.get("volume", 0.0)
    amt_raw = raw.get("amount") if raw.get("amount") is not None else raw.get("amount_yuan", 0.0)
    try:
        vol_val = float(vol_raw or 0.0)
        amt_val = float(amt_raw or 0.0)
    except (TypeError, ValueError):
        vol_val = 0.0
        amt_val = 0.0

    return {
        "code": code,
        "exchange": exchange,
        "trade_date": trade_date,
        "datetime": dt_str,
        "open": op,
        "high": hi,
        "low": lo,
        "close": cl,
        "vol": vol_val,
        "amount": amt_val,
        "source": str(raw.get("source") or "tdx"),
    }


def load_stored_1m_bars(
    raw_dir: str | Path,
    code: str,
    exchange: str,
    *,
    up_to_date: str | None = None,
    start_date: str | None = None,
    max_bars: int | None = None,
) -> list[dict[str, Any]]:
    """严格只读加载单只标的已入库的 1 分钟不复权历史（按时间升序，严格截断 ``<= up_to_date``）。"""
    path = intraday_1m_path(raw_dir, code, exchange)
    if not path.exists():
        return []

    import polars as pl

    df = pl.read_parquet(path)
    if df.is_empty():
        return []

    if up_to_date is not None:
        up_ymd = str(up_to_date).strip().replace("-", "")[:8]
        df = df.filter(pl.col("trade_date") <= up_ymd)
    if start_date is not None:
        st_ymd = str(start_date).strip().replace("-", "")[:8]
        df = df.filter(pl.col("trade_date") >= st_ymd)

    if df.is_empty():
        return []
    df = df.sort("datetime")
    if max_bars is not None and max_bars > 0 and df.height > max_bars:
        df = df.tail(max_bars)
    return df.to_dicts()


def upsert_symbol_1m_bars(
    raw_dir: str | Path,
    code: str,
    exchange: str,
    new_bars: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """将新拉取的 1 分钟不复权 K 线与本地既有历史合并去重后原子落盘（仅限 ``bigb-batch`` / CLI 调用）。"""
    import polars as pl

    sym = SymbolNormalizer.normalize(code, exchange=exchange)
    normalized = [
        rec
        for b in new_bars
        if (rec := _normalize_raw_1m_row(b, code=sym.code, exchange=sym.exchange)) is not None
    ]
    path = intraday_1m_path(raw_dir, sym.code, sym.exchange)
    schema = {
        "code": pl.Utf8,
        "exchange": pl.Utf8,
        "trade_date": pl.Utf8,
        "datetime": pl.Utf8,
        "open": pl.Float64,
        "high": pl.Float64,
        "low": pl.Float64,
        "close": pl.Float64,
        "vol": pl.Float64,
        "amount": pl.Float64,
        "source": pl.Utf8,
    }
    if not normalized:
        existing_rows = int(pl.read_parquet(path).height) if path.exists() else 0
        return {
            "symbol": sym.full_code,
            "added": 0,
            "total_rows": existing_rows,
            "path": str(path),
        }

    new_df = pl.DataFrame(normalized, schema=schema)
    prev_rows = 0
    if path.exists():
        old_df = pl.read_parquet(path).select(list(schema.keys())).cast(schema, strict=False)
        prev_rows = old_df.height
        merged = pl.concat([old_df, new_df], how="vertical")
    else:
        merged = new_df

    merged = merged.unique(subset=["datetime"], keep="last").sort("datetime")
    write_df_parquet_atomic(path, merged)
    first_dt = str(merged["datetime"][0]) if merged.height else ""
    last_dt = str(merged["datetime"][-1]) if merged.height else ""
    return {
        "symbol": sym.full_code,
        "added": max(0, merged.height - prev_rows),
        "total_rows": merged.height,
        "first_datetime": first_dt,
        "last_datetime": last_dt,
        "path": str(path),
    }


def list_stored_intraday_symbols(raw_dir: str | Path) -> list[str]:
    """列出本地 ``data/raw/intraday_1m/`` 已沉淀分钟线的全部标的（如 ``['000001.SZ', ...]``）。"""
    root = Path(raw_dir) / INTRADAY_1M_TABLE
    if not root.exists():
        return []
    out: list[str] = []
    for p in sorted(root.iterdir()):
        if p.is_dir() and p.name.startswith("symbol=") and (p / "data.parquet").exists():
            out.append(p.name[len("symbol="):])
    return out


def summarize_intraday_store(raw_dir: str | Path) -> dict[str, Any]:
    """汇总本地 ``intraday_1m`` 仓的标的数与磁盘占用（只读元数据，供健康检查使用）。"""
    root = Path(raw_dir) / INTRADAY_1M_TABLE
    syms = list_stored_intraday_symbols(raw_dir)
    total_bytes = 0
    for s in syms:
        f = root / f"symbol={s}" / "data.parquet"
        try:
            total_bytes += f.stat().st_size
        except OSError:
            pass
    return {
        "symbol_count": len(syms),
        "total_mb": round(total_bytes / (1024 * 1024), 2),
        "symbols": syms[:30],
    }


def collect_watchlist_symbols(
    cfg: Any,
    *,
    extra_symbols: Sequence[str] = (),
    include_pg: bool = True,
) -> list[tuple[str, str]]:
    """汇总需要入库 1m 的自选股清单（融合 ``manual_watch.json``、可选 PostgreSQL ``watch_items`` 与显式参数）。"""
    seen: set[tuple[str, str]] = set()
    ordered: list[tuple[str, str]] = []

    def _add(raw_code: str, raw_exch: str | None = None) -> None:
        try:
            sym = (
                SymbolNormalizer.normalize(raw_code, exchange=raw_exch)
                if raw_exch
                else SymbolNormalizer.normalize(raw_code, asset_type="stock")
            )
        except Exception:
            return
        key = (sym.code, sym.exchange)
        if key not in seen:
            seen.add(key)
            ordered.append(key)

    # 1. 显式命令行指定的标的优先
    for item in extra_symbols:
        if str(item).strip():
            _add(str(item).strip())

    # 2. 读取 workspace/manual_watch.json（免 PG 连接即可读取最新导出自选）
    watch_json = Path(cfg.workspace_dir) / "manual_watch.json"
    if watch_json.exists():
        try:
            payload = json.loads(watch_json.read_text(encoding="utf-8"))
            rows = payload.get("items", []) if isinstance(payload, dict) else (payload if isinstance(payload, list) else [])
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if row.get("enabled") is False:
                    continue
                code = str(row.get("code") or row.get("symbol") or "").strip()
                exch = str(row.get("exchange") or "").strip() or None
                if code:
                    _add(code, exch)
        except Exception as exc:
            logger.warning(f"读取 manual_watch.json 跳过: {exc}")

    # 3. 可选读取 PostgreSQL 业务单库中的启用自选股（PG 不可达时静默降级不阻断）
    if include_pg:
        try:
            from bigb_stock.storage_pg import PostgresRepository, resolve_pg_dsn

            dsn = resolve_pg_dsn(cfg)
            if dsn:
                repo = PostgresRepository(dsn)
                for it in repo.list_watch_items(enabled_only=True):
                    _add(it.code, it.exchange)
        except Exception as exc:
            logger.debug(f"PG 自选股列表读取跳过（已使用 manual_watch.json）: {exc}")

    return ordered


def sync_watchlist_intraday_1m(
    cfg: Any,
    *,
    symbols: Sequence[str] | None = None,
    provider: Any | None = None,
    count: int = 2400,
    pause_sec: float = 0.12,
    include_pg: bool = True,
) -> dict[str, Any]:
    """批量同步自选股 1 分钟不复权 K 线至 ``data/raw/intraday_1m/``（盘后增量沉淀，单股失败不中断）。"""
    from bigb_stock.indicators.tdx_intraday import TdxIntradayProvider

    if symbols:
        targets: list[tuple[str, str]] = []
        seen: set[tuple[str, str]] = set()
        for raw in symbols:
            sym = SymbolNormalizer.normalize(str(raw).strip(), asset_type="stock")
            key = (sym.code, sym.exchange)
            if key not in seen:
                seen.add(key)
                targets.append(key)
    else:
        targets = collect_watchlist_symbols(cfg, include_pg=include_pg)

    if not targets:
        return {
            "ok": True,
            "synced": 0,
            "failed": 0,
            "total_added_bars": 0,
            "items": [],
            "errors": [],
            "note": "未发现需要同步的自选股（可通过 --symbol 指定或先加入自选）",
        }

    prov = provider or TdxIntradayProvider()
    items: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    total_added = 0

    for idx, (code, exch) in enumerate(targets):
        full_code = f"{code}.{exch}"
        try:
            if hasattr(prov, "fetch_bars"):
                raw_bars = list(prov.fetch_bars(code, exch, freq="1m", count=int(count)))
            else:
                raw_bars = list(prov(code, exch, int(count)))
            res = upsert_symbol_1m_bars(cfg.raw_dir, code, exch, raw_bars)
            total_added += int(res.get("added", 0))
            items.append(res)
        except Exception as exc:
            logger.warning(f"[intraday_1m] 同步失败 {full_code}: {exc}")
            errors.append({"symbol": full_code, "error": str(exc)})
        if pause_sec > 0 and idx + 1 < len(targets):
            time.sleep(pause_sec)

    return {
        "ok": len(errors) == 0 or len(items) > 0,
        "synced": len(items),
        "failed": len(errors),
        "total_added_bars": total_added,
        "items": items,
        "errors": errors,
    }
