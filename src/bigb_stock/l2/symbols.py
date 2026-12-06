"""L2 逐笔明细「关注名单」管理（自选表 + 历史策略标的）。

所属层级：``bigb_stock.l2`` 名单层（顶层不导入 polars，仅在读取信号快照时按需惰性导入）。

用途：全市场日频精华表 ``l2_daily_micro`` 照常覆盖 5000+ 只（选股需要），
而按股/年逐笔明细库仅保存名单内股票，硬盘与转置时间降到全量的几十分之一。
名单文件为纯文本，每行一个代码（``600732.SH`` / ``002677`` 均可），支持 ``#`` 注释与逗号/空格分隔。
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from bigb_stock.core.symbols import SymbolNormalizer

SymbolKey = tuple[str, str]  # (exchange, code)


def normalize_symbol_tokens(tokens: Iterable[str]) -> set[SymbolKey]:
    """将任意格式股票代码列表标准化为 ``{(exchange, code)}``（非法代码抛 ``ValueError`` 并指明原文）。"""
    out: set[SymbolKey] = set()
    for tok in tokens:
        t = str(tok or "").strip()
        if not t:
            continue
        try:
            sym = SymbolNormalizer.normalize(t, asset_type="stock")
        except ValueError as exc:
            raise ValueError(f"名单中存在无法识别的股票代码: {t!r} ({exc})") from exc
        out.add((sym.exchange, sym.code))
    return out


def parse_symbols_text(text: str) -> set[SymbolKey]:
    """解析名单文本（支持 ``#`` 注释、逗号/空白分隔）。"""
    tokens: list[str] = []
    for line in text.splitlines():
        body = line.split("#", 1)[0]
        tokens.extend(x for x in body.replace(",", " ").split() if x)
    return normalize_symbol_tokens(tokens)


def load_symbols_file(path: str | Path) -> set[SymbolKey]:
    """读取名单文件为标准化集合。"""
    return parse_symbols_text(Path(path).expanduser().read_text(encoding="utf-8"))


def format_symbol(key: SymbolKey) -> str:
    """``(exchange, code)`` -> ``CODE.EXCHANGE``。"""
    return f"{key[1]}.{key[0]}"


def write_symbols_file(path: str | Path, symbols: Iterable[SymbolKey], *, header: str = "") -> Path:
    """按代码排序写出名单文件（原子替换）。"""
    target = Path(path).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    lines = [f"# {ln}" for ln in header.splitlines() if ln.strip()]
    lines += [format_symbol(k) for k in sorted(set(symbols), key=lambda k: (k[1], k[0]))]
    tmp = target.with_name(f".{target.name}.tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    tmp.replace(target)
    return target


def collect_daily_picks_symbols(workspace_dir: str | Path, *, start_date: str | None = None) -> set[SymbolKey]:
    """收集 ``workspace/daily_picks/YYYYMMDD.json`` 中历史全部精选标的。"""
    root = Path(workspace_dir) / "daily_picks"
    if not root.exists():
        return set()
    s_clean = (start_date or "").replace("-", "")[:8]
    tokens: list[str] = []
    for p in sorted(root.glob("*.json")):
        if s_clean and p.stem[:8].isdigit() and p.stem[:8] < s_clean:
            continue
        try:
            payload: Any = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        picks = payload.get("picks") if isinstance(payload, dict) else None
        for pick in picks or []:
            sym = str((pick or {}).get("symbol") or "").strip() if isinstance(pick, dict) else ""
            if sym:
                tokens.append(sym)
    return _safe_normalize(tokens)


def collect_signal_snapshot_symbols(artifacts_dir: str | Path, *, start_date: str | None = None) -> set[SymbolKey]:
    """收集 ``artifacts/signals_snapshot`` 全部历史候选（数量通常远多于精选，按需开启）。"""
    root = Path(artifacts_dir) / "signals_snapshot"
    if not root.exists():
        return set()
    import polars as pl

    s_clean = (start_date or "").replace("-", "")[:8]
    tokens: list[str] = []
    for p in sorted(root.glob("date=*/data.parquet")):
        td = p.parent.name.removeprefix("date=")
        if s_clean and td < s_clean:
            continue
        try:
            cols = pl.read_parquet_schema(p)
            if "symbol" in cols:
                tokens.extend(pl.read_parquet(p, columns=["symbol"])["symbol"].cast(pl.Utf8).to_list())
            elif "code" in cols and "exchange" in cols:
                df = pl.read_parquet(p, columns=["code", "exchange"])
                tokens.extend(f"{c}.{e}" for c, e in zip(df["code"].to_list(), df["exchange"].to_list(), strict=False))
        except Exception:
            continue
    return _safe_normalize(tokens)


def collect_watchlist_symbols(repo: Any, *, include_disabled: bool = True) -> set[SymbolKey]:
    """从 PostgreSQL 自选表收集名单（默认包含已停用/同花顺软删条目，保证历史复盘有明细）。"""
    items = repo.list_watch_items(enabled_only=not include_disabled)
    return _safe_normalize(f"{it.code}.{it.exchange}" for it in items)


def _safe_normalize(tokens: Iterable[str]) -> set[SymbolKey]:
    out: set[SymbolKey] = set()
    for t in tokens:
        try:
            out |= normalize_symbol_tokens([t])
        except ValueError:
            continue
    return out
