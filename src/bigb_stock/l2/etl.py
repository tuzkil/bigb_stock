"""Level-2 逐笔成交断点续跑转置 ETL 流水线（按日 .7z/.zip/目录 -> 按股/年 Parquet 库 + 日频精华表）。

所属层级：``bigb_stock.l2`` 离线/盘后数据工程层。

核心架构（按「剩余性能 × 70%」硬顶调度，适配 Mac 离线洗数 & 飞牛 8GB RAM）：
1. **资源预算**：启动时由 ``resources.compute_resource_budget`` 锁定工作线程数与内存硬顶；
2. **Stage 1（逐日处理，多线程并发 + 内存闸门）**：
   - 解压当天 1 个包到临时目录（仅补提名单时只解压名单内股票的 CSV）；
   - N 个工作线程并发「解析一只 -> 算日频指标 -> 名单内股票的逐笔放入暂存缓冲 -> 释放」，
     每个任务开工前按 CSV 体积向内存闸门申请额度，总占用永不超过硬顶的 60%；
   - 暂存缓冲达到硬顶 15% 即刻按桶落盘（文件内按 ``exchange, code`` 排序，供 Stage 2 谓词下推裁剪），
     内存里永远不会堆积整天全市场逐笔；
   - 单只股票解析失败只记入报告，不拖垮整天；失败比例超过阈值才判定当天失败并下次重试；
3. **Stage 2（按年分桶归并）**：按「行数 × 字节 × 峰值系数」装箱分批（而非固定股票数），
   超大单票单独成批，合并已有年度文件后去重排序、Zstd 原子落盘；
4. **断点续跑**：按「日期 × 输出类型（micro / ticks / bars_1m）」分别记录，补跑某一类产出不会被误跳过；
   名单补提（backfill）使用独立断点文件，互不干扰。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import zipfile
import zlib
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic
from bigb_stock.l2.aggregator import (
    DEFAULT_LARGE_ORDER_YUAN,
    DEFAULT_SUPER_ORDER_YUAN,
    aggregate_stock_day_bars_1m,
    aggregate_stock_day_micro,
)
from bigb_stock.l2.parser import L2_TICK_COLUMNS, parse_l2_csv_file
from bigb_stock.l2.resources import (
    DEFAULT_RESOURCE_FRACTION,
    ResourceBudget,
    compute_resource_budget,
)

# 匹配文件名或目录名中的交易日（YYYY-MM-DD / YYYY_MM_DD / YYYYMMDD）
_DATE_IN_NAME_RE = re.compile(r"(?<!\d)(20\d{2})[-_]?([01]\d)[-_]?([0-3]\d)(?!\d)")
# 仅处理标准 6 位数字股票 CSV 文件名（避免误读说明文件、隐藏文件或 macOS AppleDouble `._*`）
_STOCK_CSV_STEM_RE = re.compile(r"^(?:(?:SH|SZ|BJ)[._]?)?(\d{6})(?:[._](?:SH|SZ|BJ))?$", re.IGNORECASE)

DEFAULT_NUM_BUCKETS = 32
# Stage 2 单批股票数上限（真正的分批依据是内存预算，此值只是防止单批文件句柄过多）
DEFAULT_COMPACT_CHUNK_STOCKS = 200

# 内存估算参数（实测标准逐笔表约 85 字节/行，留余量取 100）
_BYTES_PER_TICK_ROW = 100
# 单只 CSV 解析峰值 ≈ 原始字节 × 6（原始字节 + 解码副本 + 原始表 + 标准表 + 聚合中间量）
_PARSE_MEM_FACTOR = 6
# Stage 2 归并峰值 ≈ 行数 × 3（已有年度文件 + 新增 + 去重排序副本）
_COMPACT_PEAK_FACTOR = 3.0
# Stage 1 内存分配：解析闸门 60% + 暂存缓冲 15%，其余留给落盘时的拼接副本与解释器开销
_PARSE_GATE_SHARE = 0.60
_STAGING_BUFFER_SHARE = 0.15
_STAGING_ROW_GROUP = 100_000

OUTPUT_KEYS: tuple[str, ...] = ("micro", "ticks", "bars_1m")

SymbolKey = tuple[str, str]  # (exchange, code)


@dataclass(frozen=True, slots=True)
class DailyArchiveSource:
    """单个交易日的原始逐笔源定位描述（支持 .7z / .zip / .tar.gz / 已解压目录）。"""

    trade_date: str
    path: Path
    kind: str  # "7z" | "zip" | "tar" | "dir"


@dataclass(slots=True)
class L2ETLConfig:
    """L2 逐笔转置与聚合流水线运行配置。"""

    source_dir: Path
    store_dir: Path  # 大盘按股/年明细 Parquet 根目录（同时存放断点文件）
    raw_dir: Path  # BIGB_HOME/data/raw 行情湖根目录（落 l2_daily_micro / l2_bar_1m）
    start_date: str = "20180101"
    end_date: str | None = None
    write_by_stock_ticks: bool = True
    write_daily_micro: bool = True
    write_bars_1m: bool = False
    large_order_yuan: float = DEFAULT_LARGE_ORDER_YUAN
    super_order_yuan: float = DEFAULT_SUPER_ORDER_YUAN
    workers: int | None = None  # None = 按剩余 CPU × resource_fraction 自动计算
    num_buckets: int = DEFAULT_NUM_BUCKETS
    compact_chunk_stocks: int = DEFAULT_COMPACT_CHUNK_STOCKS
    temp_dir: Path | None = None
    resume: bool = True
    zstd_level: int = 3
    # 逐笔明细关注名单：None = 全市场；否则只为名单内股票写逐笔明细（日频精华表不受影响）
    tick_symbols: frozenset[SymbolKey] | None = None
    mem_budget_bytes: int | None = None  # None = 按剩余内存 × resource_fraction 自动计算
    resource_fraction: float = DEFAULT_RESOURCE_FRACTION
    # 断点文件标签：None -> _etl_state.json；补提名单时使用独立标签互不干扰
    state_tag: str | None = None
    # 单日失败股票比例超过该值则判定当天失败（不写断点，下次重试）
    max_failed_stock_ratio: float = 0.05


@dataclass(slots=True)
class L2ETLReport:
    """ETL 批处理执行汇总报告。"""

    discovered_days: int = 0
    processed_days: int = 0
    skipped_days: int = 0
    failed_days: list[dict[str, str]] = field(default_factory=list)
    total_stocks_parsed: int = 0
    total_ticks_written: int = 0
    compacted_stock_years: int = 0
    failed_stock_count: int = 0
    failed_stocks: list[dict[str, str]] = field(default_factory=list)
    budget: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """转换为纯 JSON 可序列化摘要字典。"""
        return {
            "discovered_days": self.discovered_days,
            "processed_days": self.processed_days,
            "skipped_days": self.skipped_days,
            "failed_days": list(self.failed_days),
            "total_stocks_parsed": self.total_stocks_parsed,
            "total_ticks_written": self.total_ticks_written,
            "compacted_stock_years": self.compacted_stock_years,
            "failed_stock_count": self.failed_stock_count,
            "failed_stocks": list(self.failed_stocks),
            "budget": dict(self.budget),
        }


def find_7z_binary() -> str | None:
    """自动探测系统中可用的 7-Zip 高速命令行二进制（兼容 macOS ``7zz``、Linux ``7z`` 与 Windows 默认安装目录）。"""
    for cand in ("7zz", "7z", "7za"):
        found = shutil.which(cand)
        if found:
            return found
    if sys.platform == "win32":
        win_roots = [
            os.environ.get("ProgramFiles", r"C:\Program Files"),
            os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)"),
            os.environ.get("LOCALAPPDATA", ""),
        ]
        for root in win_roots:
            if not root:
                continue
            for rel in ("7-Zip/7z.exe", "7-Zip/7za.exe", "Programs/7-Zip/7z.exe"):
                cand_path = Path(root) / rel
                if cand_path.is_file():
                    return str(cand_path)
    return None


def _extract_date_from_name(name: str) -> str | None:
    """从文件名或目录名提取合法 8 位交易日 ``YYYYMMDD``。"""
    m = _DATE_IN_NAME_RE.search(name)
    if not m:
        return None
    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not (1 <= mo <= 12 and 1 <= d <= 31):
        return None
    return f"{y:04d}{mo:02d}{d:02d}"


def _symbol_bucket(exchange: str, code: str, num_buckets: int) -> int:
    """按 ``EXCHANGE:CODE`` 计算确定性哈希桶编号（保证同一只股票始终落入同一个桶）。"""
    key = f"{exchange.upper()}:{code}".encode("ascii")
    return zlib.crc32(key) % max(1, num_buckets)


def _stem_code(name: str) -> str | None:
    """从 CSV 文件名提取 6 位代码（非股票 CSV 返回 ``None``）。"""
    p = Path(name)
    if p.suffix.lower() != ".csv" or p.name.startswith("."):
        return None
    m = _STOCK_CSV_STEM_RE.match(p.stem)
    return m.group(1) if m else None


def _stem_symbol(name: str) -> SymbolKey | None:
    """从 CSV 文件名推导 ``(exchange, code)``（无法识别返回 ``None``）。"""
    stem = Path(name).stem
    if _stem_code(name) is None:
        return None
    try:
        sym = SymbolNormalizer.normalize(stem, asset_type="stock")
    except ValueError:
        return None
    return sym.exchange, sym.code


def discover_daily_archives(
    source_dir: str | Path,
    *,
    start_date: str = "20180101",
    end_date: str | None = None,
) -> list[DailyArchiveSource]:
    """递归扫描源目录，按日期升序发现所有逐笔归档（``.7z`` / ``.zip`` / ``.tar.gz`` / 日期 CSV 目录）。

    当同一交易日同时存在多种形式时，优先级为：已解压目录 > ``.7z`` > ``.zip`` > ``.tar``。
    """
    root = Path(source_dir)
    if not root.exists():
        return []
    s_clean = start_date.replace("-", "").strip()[:8]
    e_clean = end_date.replace("-", "").strip()[:8] if end_date else "99991231"

    priority = {"dir": 4, "7z": 3, "zip": 2, "tar": 1}
    by_date: dict[str, DailyArchiveSource] = {}

    for cur_root, dirs, files in os.walk(root):
        cur_path = Path(cur_root)
        # 跳过隐藏目录与临时暂存目录
        dirs[:] = sorted(d for d in dirs if not d.startswith((".", "_")))

        dir_td = _extract_date_from_name(cur_path.name)
        if dir_td and s_clean <= dir_td <= e_clean:
            if any(_stem_code(f) is not None for f in files):
                cand = DailyArchiveSource(trade_date=dir_td, path=cur_path, kind="dir")
                prev = by_date.get(dir_td)
                if prev is None or priority[cand.kind] > priority[prev.kind]:
                    by_date[dir_td] = cand

        for fname in sorted(files):
            if fname.startswith("."):
                continue
            low = fname.lower()
            kind: str | None = None
            if low.endswith(".7z"):
                kind = "7z"
            elif low.endswith(".zip"):
                kind = "zip"
            elif low.endswith((".tar.gz", ".tgz", ".tar")):
                kind = "tar"
            if kind is None:
                continue
            td = _extract_date_from_name(fname)
            if not td or not (s_clean <= td <= e_clean):
                continue
            cand = DailyArchiveSource(trade_date=td, path=cur_path / fname, kind=kind)
            prev = by_date.get(td)
            if prev is None or priority[cand.kind] > priority[prev.kind]:
                by_date[td] = cand

    return [by_date[d] for d in sorted(by_date.keys())]


def _extract_archive_to_dir(
    src: DailyArchiveSource,
    dest_dir: Path,
    *,
    only_codes: Iterable[str] | None = None,
) -> Path:
    """将单个交易日的归档解压到 ``dest_dir``（源为目录时零拷贝直接返回）。

    ``only_codes`` 非空时只解压文件名包含这些 6 位代码的 CSV（名单补提时大幅减少写盘量）。
    """
    if src.kind == "dir":
        return src.path
    dest_dir.mkdir(parents=True, exist_ok=True)
    wanted = {str(c) for c in only_codes} if only_codes is not None else None

    if src.kind == "7z":
        bin_7z = find_7z_binary()
        if not bin_7z:
            raise RuntimeError(
                "未找到 7zz/7z 解压工具：macOS 执行 `brew install sevenzip`，"
                "Linux/Debian 执行 `apt install 7zip`，Windows 执行 `winget install 7zip.7zip`"
            )
        cmd = [bin_7z, "x", "-y", "-bd", "-bso0", str(src.path), f"-o{dest_dir}"]
        list_file: Path | None = None
        if wanted is not None:
            if not wanted:
                return dest_dir
            list_file = dest_dir.parent / f".{dest_dir.name}.7zlist"
            list_file.write_text("\n".join(f"*{c}*" for c in sorted(wanted)) + "\n", encoding="utf-8")
            cmd.append(f"-ir@{list_file}")
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        finally:
            if list_file is not None:
                list_file.unlink(missing_ok=True)
        if proc.returncode != 0:
            raise RuntimeError(f"7z 解压失败 ({src.path.name}, rc={proc.returncode}): {proc.stderr.strip()}")
        return dest_dir

    def _keep(base: str) -> bool:
        code = _stem_code(base)
        return code is not None and (wanted is None or code in wanted)

    if src.kind == "zip":
        with zipfile.ZipFile(src.path, "r") as zf:
            for info in zf.infolist():
                base = Path(info.filename).name
                if info.is_dir() or not _keep(base):
                    continue
                with zf.open(info, "r") as rf, open(dest_dir / base, "wb") as wf:
                    shutil.copyfileobj(rf, wf)
        return dest_dir

    if src.kind == "tar":
        mode = "r:gz" if src.path.name.lower().endswith((".tar.gz", ".tgz")) else "r:"
        with tarfile.open(src.path, mode) as tf:
            for member in tf:
                base = Path(member.name).name
                if not member.isfile() or not _keep(base):
                    continue
                rf = tf.extractfile(member)
                if rf is None:
                    continue
                with rf, open(dest_dir / base, "wb") as wf:
                    shutil.copyfileobj(rf, wf)
        return dest_dir

    raise ValueError(f"不支持的归档类型: {src.kind}")


def _list_stock_csvs(day_dir: Path) -> list[Path]:
    """收集单日解压目录内全部合法 A 股 6 位代码 CSV（自动过滤 ETF/可转债/隐藏文件，兼容大写 .CSV）。"""
    out: list[Path] = []
    skipped_non_stock = 0
    for p in sorted(day_dir.rglob("*")):
        if not p.is_file() or _stem_code(p.name) is None:
            continue
        rel_parts = p.relative_to(day_dir).parts
        if any(part.startswith(".") or part == "__MACOSX" for part in rel_parts):
            continue
        if _stem_symbol(p.name) is None:
            skipped_non_stock += 1
            continue
        out.append(p)
    if skipped_non_stock:
        logger.info(f"[l2_etl] {day_dir.name} 已跳过 {skipped_non_stock} 个非 A 股 CSV（ETF/可转债等）")
    return out


def _state_path(cfg: L2ETLConfig) -> Path:
    name = "_etl_state.json" if not cfg.state_tag else f"_etl_state_{cfg.state_tag}.json"
    return cfg.store_dir / name


def _load_checkpoint(state_path: Path) -> dict[str, Any]:
    """加载断点续跑状态（兼容旧版 ``completed_dates``：视为 micro + ticks 已完成）。"""
    empty: dict[str, Any] = {"version": 2, "completed": {k: [] for k in OUTPUT_KEYS}, "compacted_years": []}
    if not state_path.exists():
        return empty
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.warning(f"[l2_etl] 断点文件读取异常，将重新初始化: {exc}")
        return empty
    if not isinstance(data, dict):
        return empty
    completed = {k: [] for k in OUTPUT_KEYS}
    raw_completed = data.get("completed")
    if isinstance(raw_completed, dict):
        for k in OUTPUT_KEYS:
            completed[k] = [str(x) for x in raw_completed.get(k) or []]
    legacy = [str(x) for x in data.get("completed_dates") or []]
    if legacy:
        completed["micro"] = sorted(set(completed["micro"]) | set(legacy))
        completed["ticks"] = sorted(set(completed["ticks"]) | set(legacy))
    return {
        "version": 2,
        "completed": completed,
        "compacted_years": [str(x) for x in data.get("compacted_years") or []],
    }


def _save_checkpoint(state_path: Path, state: dict[str, Any]) -> None:
    """以临时文件 + ``os.replace`` 原子更新断点状态文件，防止中途断电损坏状态。"""
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = state_path.parent / f".{state_path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, state_path)


def _write_df_atomic(
    df: pl.DataFrame,
    out_path: Path,
    *,
    zstd_level: int = 3,
    row_group_size: int | None = None,
) -> Path:
    """以 Zstd 压缩 + 同目录临时文件 ``os.replace`` 原子落盘 Polars DataFrame。"""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.parent / f".{out_path.name}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        df.write_parquet(
            tmp,
            compression="zstd",
            compression_level=zstd_level,
            statistics=True,
            row_group_size=row_group_size,
        )
        os.replace(tmp, out_path)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
    return out_path


class _MemoryGate:
    """按字节计量的并发内存闸门：申请额度超限时阻塞等待（空闲时允许单个超大任务独占通过，避免死锁）。"""

    def __init__(self, budget_bytes: int) -> None:
        self._budget = max(1, int(budget_bytes))
        self._used = 0
        self._cv = threading.Condition()

    def acquire(self, n: int) -> int:
        need = max(1, int(n))
        with self._cv:
            while self._used > 0 and self._used + need > self._budget:
                self._cv.wait()
            self._used += need
        return need

    def release(self, n: int) -> None:
        with self._cv:
            self._used = max(0, self._used - int(n))
            self._cv.notify_all()


class _StagingBuffer:
    """线程安全的逐笔暂存缓冲：累计字节达到阈值即按桶落盘（文件内按 exchange/code 排序）。"""

    def __init__(self, staging_year: Path, trade_date: str, *, num_buckets: int, flush_bytes: int) -> None:
        self._dir = staging_year
        self._td = trade_date
        self._num_buckets = num_buckets
        self._flush_bytes = max(1, int(flush_bytes))
        self._lock = threading.Lock()
        self._parts: dict[int, list[pl.DataFrame]] = {}
        self._bytes = 0
        self._seq = 0

    def add(self, exchange: str, code: str, df: pl.DataFrame) -> None:
        bid = _symbol_bucket(exchange, code, self._num_buckets)
        size = int(df.estimated_size())
        batch: dict[int, list[pl.DataFrame]] | None = None
        with self._lock:
            self._parts.setdefault(bid, []).append(df)
            self._bytes += size
            if self._bytes >= self._flush_bytes:
                batch, seq = self._swap()
        if batch:
            self._write(batch, seq)

    def flush(self) -> None:
        with self._lock:
            batch, seq = self._swap()
        if batch:
            self._write(batch, seq)

    def _swap(self) -> tuple[dict[int, list[pl.DataFrame]], int]:
        batch, self._parts, self._bytes = self._parts, {}, 0
        seq = self._seq
        self._seq += 1
        return batch, seq

    def _write(self, batch: dict[int, list[pl.DataFrame]], seq: int) -> None:
        for bid, dfs in batch.items():
            b_df = pl.concat(dfs, how="vertical").sort(["exchange", "code", "trade_time_ms", "tran_id"])
            out_b = self._dir / f"b{bid:02d}" / f"{self._td}_p{seq:04d}.parquet"
            _write_df_atomic(b_df, out_b, zstd_level=1, row_group_size=_STAGING_ROW_GROUP)


def _clear_day_staging(staging_year: Path, trade_date: str) -> None:
    """清除某交易日残留的暂存分片（上次中途失败的半成品），保证重跑幂等。"""
    if not staging_year.exists():
        return
    for pattern in (f"b*/{trade_date}_p*.parquet", f"b*/{trade_date}.parquet"):
        for p in staging_year.glob(pattern):
            p.unlink(missing_ok=True)


def process_single_day(
    src: DailyArchiveSource,
    cfg: L2ETLConfig,
    *,
    budget: ResourceBudget | None = None,
    outputs: frozenset[str] | None = None,
) -> dict[str, Any]:
    """执行单个交易日的 Stage-1：解压 -> 并发解析（内存闸门）-> 写日频精华/1m -> 名单逐笔流式暂存。"""
    bud = budget or compute_resource_budget(
        cfg.resource_fraction, max_workers=cfg.workers, mem_budget_bytes=cfg.mem_budget_bytes
    )
    outs = outputs if outputs is not None else frozenset(
        k
        for k, on in (("micro", cfg.write_daily_micro), ("ticks", cfg.write_by_stock_ticks), ("bars_1m", cfg.write_bars_1m))
        if on
    )
    want_micro = "micro" in outs
    want_ticks = "ticks" in outs
    want_1m = "bars_1m" in outs
    whitelist = cfg.tick_symbols
    td = src.trade_date
    year = td[:4]
    staging_year = cfg.store_dir / "_staging" / year

    # 只需要名单逐笔时，只解压/只解析名单内股票
    ticks_only = want_ticks and not (want_micro or want_1m)
    only_codes = sorted({c for _, c in whitelist}) if (ticks_only and whitelist is not None) else None

    scratch_root = cfg.temp_dir or Path(tempfile.gettempdir())
    scratch_root.mkdir(parents=True, exist_ok=True)
    scratch_dir = Path(tempfile.mkdtemp(prefix=f"bigb_l2_{td}_", dir=str(scratch_root))) if src.kind != "dir" else None

    try:
        day_dir = (
            _extract_archive_to_dir(src, scratch_dir, only_codes=only_codes) if scratch_dir is not None else src.path
        )
        csv_files = _list_stock_csvs(day_dir)
        if ticks_only and whitelist is not None:
            csv_files = [p for p in csv_files if _stem_symbol(p.name) in whitelist]
        if not csv_files:
            logger.warning(f"[l2_etl] {td} ({src.path.name}) 未发现需要处理的股票 CSV")
            return {"trade_date": td, "stocks": 0, "ticks": 0, "tick_stocks": 0, "failed": []}

        if want_ticks:
            _clear_day_staging(staging_year, td)
        gate = _MemoryGate(int(bud.mem_budget_bytes * _PARSE_GATE_SHARE))
        buffer = _StagingBuffer(
            staging_year,
            td,
            num_buckets=cfg.num_buckets,
            flush_bytes=int(bud.mem_budget_bytes * _STAGING_BUFFER_SHARE),
        )

        def _work(p: Path) -> dict[str, Any]:
            try:
                est = int(p.stat().st_size) * _PARSE_MEM_FACTOR
            except OSError:
                est = 64 * 1024 * 1024
            held = gate.acquire(est)
            try:
                parsed = parse_l2_csv_file(p, trade_date=td)
                micro = (
                    aggregate_stock_day_micro(
                        parsed, large_order_yuan=cfg.large_order_yuan, super_order_yuan=cfg.super_order_yuan
                    )
                    if want_micro
                    else None
                )
                bar = (
                    aggregate_stock_day_bars_1m(
                        parsed, large_order_yuan=cfg.large_order_yuan, super_order_yuan=cfg.super_order_yuan
                    )
                    if (want_1m and not parsed.ticks_df.is_empty())
                    else None
                )
                n_ticks = 0
                key = (parsed.exchange, parsed.code)
                if want_ticks and not parsed.ticks_df.is_empty() and (whitelist is None or key in whitelist):
                    buffer.add(parsed.exchange, parsed.code, parsed.ticks_df)
                    n_ticks = parsed.ticks_df.height
                return {"ok": True, "micro": micro, "bar": bar, "ticks": n_ticks}
            except Exception as exc:
                return {"ok": False, "file": p.name, "error": f"{type(exc).__name__}: {exc}"}
            finally:
                gate.release(held)

        n_workers = max(1, min(int(bud.workers), len(csv_files)))
        if n_workers == 1:
            results = [_work(p) for p in csv_files]
        else:
            with ThreadPoolExecutor(max_workers=n_workers, thread_name_prefix="l2etl") as pool:
                results = list(pool.map(_work, csv_files))

        failed = [{"trade_date": td, "file": r["file"], "error": r["error"]} for r in results if not r["ok"]]
        if failed and len(failed) / len(csv_files) > cfg.max_failed_stock_ratio:
            raise RuntimeError(
                f"{td} 失败股票 {len(failed)}/{len(csv_files)} 超过阈值 {cfg.max_failed_stock_ratio:.0%}，"
                f"首个错误: {failed[0]['file']} {failed[0]['error']}"
            )
        for f in failed:
            logger.warning(f"[l2_etl] {td} 跳过异常股票文件 {f['file']}: {f['error']}")

        buffer.flush()
        ok_results = [r for r in results if r["ok"]]

        # 1. 原子落盘全市场日频微结构表 l2_daily_micro
        micro_rows = [r["micro"] for r in ok_results if r["micro"] is not None]
        if want_micro and micro_rows:
            micro_rows.sort(key=lambda r: (r["code"], r["exchange"]))
            write_parquet_atomic(partition_path(cfg.raw_dir, "l2_daily_micro", td), micro_rows)

        # 2. 按需原子落盘 1 分钟主力资金表 l2_bar_1m
        bar_dfs = [r["bar"] for r in ok_results if r["bar"] is not None and not r["bar"].is_empty()]
        if want_1m and bar_dfs:
            merged_1m = pl.concat(bar_dfs, how="vertical").sort(["code", "exchange", "minute"])
            _write_df_atomic(merged_1m, partition_path(cfg.raw_dir, "l2_bar_1m", td), zstd_level=cfg.zstd_level)

        return {
            "trade_date": td,
            "stocks": len(ok_results),
            "ticks": sum(int(r["ticks"]) for r in ok_results),
            "tick_stocks": sum(1 for r in ok_results if r["ticks"] > 0),
            "failed": failed,
        }
    finally:
        # 无论成功还是异常，立即销毁当日临时解压目录，保证硬盘空间不膨胀
        if scratch_dir is not None and scratch_dir.exists():
            shutil.rmtree(scratch_dir, ignore_errors=True)


def _plan_compact_chunks(
    sym_rows: list[tuple[str, str, int]],
    *,
    mem_budget_bytes: int,
    max_stocks: int,
) -> list[list[tuple[str, str, int]]]:
    """按「(新增+已有)行数 × 字节/行 × 峰值系数」贪心装箱；超大单票独占一批。"""
    chunks: list[list[tuple[str, str, int]]] = []
    cur: list[tuple[str, str, int]] = []
    cur_cost = 0.0
    for item in sym_rows:
        cost = item[2] * _BYTES_PER_TICK_ROW * _COMPACT_PEAK_FACTOR
        if cur and (cur_cost + cost > mem_budget_bytes or len(cur) >= max_stocks):
            chunks.append(cur)
            cur, cur_cost = [], 0.0
        cur.append(item)
        cur_cost += cost
    if cur:
        chunks.append(cur)
    return chunks


def compact_year_staging(
    store_dir: str | Path,
    year: str,
    *,
    chunk_stocks: int = DEFAULT_COMPACT_CHUNK_STOCKS,
    zstd_level: int = 3,
    mem_budget_bytes: int | None = None,
) -> int:
    """将 ``_staging/<year>/`` 下的暂存桶归并成 ``<store_dir>/<EXCHANGE>/<CODE>/<YYYY>.parquet``。

    分批依据为内存预算（按行数估算），而非固定股票数；返回本次写入/更新的单股年度文件数量。
    """
    root = Path(store_dir)
    staging_year = root / "_staging" / str(year)
    if not staging_year.exists():
        return 0
    budget = int(mem_budget_bytes) if mem_budget_bytes else compute_resource_budget().mem_budget_bytes

    written_files = 0
    bucket_dirs = sorted(p for p in staging_year.iterdir() if p.is_dir() and p.name.startswith("b"))
    for bdir in bucket_dirs:
        pfiles = [str(p) for p in sorted(bdir.glob("*.parquet")) if not p.name.startswith(".")]
        if not pfiles:
            shutil.rmtree(bdir, ignore_errors=True)
            continue

        # 只读 (exchange, code) 两列统计每只股票新增行数（内存极小）
        counts = (
            pl.scan_parquet(pfiles)
            .group_by(["exchange", "code"])
            .agg(pl.len().alias("n"))
            .sort(["exchange", "code"])
            .collect()
        )
        sym_rows: list[tuple[str, str, int]] = []
        for r in counts.iter_rows(named=True):
            exch, code, n_new = str(r["exchange"]), str(r["code"]), int(r["n"])
            target = root / exch / code / f"{year}.parquet"
            n_old = int(pl.scan_parquet(target).select(pl.len()).collect().item()) if target.exists() else 0
            sym_rows.append((exch, code, n_new + n_old))

        for chunk in _plan_compact_chunks(sym_rows, mem_budget_bytes=budget, max_stocks=max(1, int(chunk_stocks))):
            if len(chunk) == 1 and chunk[0][2] * _BYTES_PER_TICK_ROW * _COMPACT_PEAK_FACTOR > budget:
                logger.warning(
                    f"[l2_etl] {chunk[0][1]}.{chunk[0][0]} {year} 年约 {chunk[0][2]:,} 行，"
                    f"预计超出内存硬顶 {budget / 1024**2:.0f} MB，将单独处理"
                )
            codes = [c for _, c, _ in chunk]
            exchs = sorted({e for e, _, _ in chunk})
            # 暂存文件已按 exchange/code 排序 + 行组统计，谓词下推只读取相关行组
            sub_df = (
                pl.scan_parquet(pfiles)
                .filter(pl.col("code").is_in(codes) & pl.col("exchange").is_in(exchs))
                .select(list(L2_TICK_COLUMNS))
                .collect()
            )
            for exch, code, _ in chunk:
                stock_new = sub_df.filter((pl.col("exchange") == exch) & (pl.col("code") == code))
                if stock_new.is_empty():
                    continue
                target = root / exch / code / f"{year}.parquet"
                if target.exists():
                    existing = pl.read_parquet(target).select(list(L2_TICK_COLUMNS))
                    combined = pl.concat([existing, stock_new], how="vertical")
                    del existing
                else:
                    combined = stock_new
                combined = combined.unique(subset=["trade_date", "tran_id"], keep="last").sort(
                    ["trade_date", "trade_time_ms", "tran_id"]
                )
                _write_df_atomic(combined, target, zstd_level=zstd_level)
                written_files += 1
                del combined
            del sub_df

        # 整桶全部安全落盘后立刻删除暂存目录，释放空间
        shutil.rmtree(bdir, ignore_errors=True)

    try:
        staging_year.rmdir()
    except OSError:
        pass
    return written_files


def _fmt_duration(seconds: float) -> str:
    """将秒数格式化为简洁可读时长（如 ``18.4s`` / ``4m12s`` / ``2h15m``）。"""
    sec = max(0.0, float(seconds))
    if sec < 60.0:
        return f"{sec:.1f}s"
    total = int(round(sec))
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    if h > 0:
        return f"{h}h{m:02d}m"
    return f"{m}m{s:02d}s"


def _progress_bar(done: int, total: int, width: int = 20) -> str:
    """生成纯 ASCII 固定宽度进度条（兼容 Windows PowerShell / Linux 终端）。"""
    if total <= 0:
        return "[" + "." * width + "]"
    ratio = min(1.0, max(0.0, done / total))
    filled = int(round(ratio * width))
    return "[" + "#" * filled + "." * (width - filled) + "]"


def run_l2_etl(cfg: L2ETLConfig) -> L2ETLReport:
    """运行端到端 L2 逐笔转置与聚合流水线（按剩余性能 70% 硬顶调度，按日 × 输出类型断点续跑）。"""
    sources = discover_daily_archives(cfg.source_dir, start_date=cfg.start_date, end_date=cfg.end_date)
    report = L2ETLReport(discovered_days=len(sources))
    if not sources:
        logger.warning(f"[l2_etl] 未在 {cfg.source_dir} 发现符合范围 [{cfg.start_date}..{cfg.end_date}] 的逐笔归档")
        return report

    budget = compute_resource_budget(
        cfg.resource_fraction, max_workers=cfg.workers, mem_budget_bytes=cfg.mem_budget_bytes
    )
    report.budget = budget.to_dict()
    logger.info(
        f"[l2_etl] 资源硬顶：线程 {budget.workers}（空闲核 {budget.cpu_idle}/{budget.cpu_total}）| "
        f"内存 {budget.mem_budget_bytes / 1024**2:.0f} MB（剩余 {budget.mem_available_bytes / 1024**2:.0f} MB × "
        f"{budget.fraction:.0%}，来源 {budget.mem_source}）| 逐笔名单 "
        f"{'关闭(--no-ticks)' if not cfg.write_by_stock_ticks else ('全市场' if cfg.tick_symbols is None else f'{len(cfg.tick_symbols)} 只')}"
    )

    wanted = [
        k
        for k, on in (("micro", cfg.write_daily_micro), ("ticks", cfg.write_by_stock_ticks), ("bars_1m", cfg.write_bars_1m))
        if on
    ]
    cfg.store_dir.mkdir(parents=True, exist_ok=True)
    state_path = _state_path(cfg)
    # 始终加载已有断点（--no-resume 只是不按断点跳过，不会抹掉其他输出类型的完成记录）
    state = _load_checkpoint(state_path)
    done: dict[str, set[str]] = {k: set(state["completed"].get(k, [])) for k in OUTPUT_KEYS}

    total_days = len(sources)
    pending_days = sum(
        1 for s in sources if any(not (cfg.resume and s.trade_date in done[k]) for k in wanted)
    )
    already_done_days = total_days - pending_days
    logger.info(
        f"[l2_etl] 任务总计 {total_days} 个交易日（断点已完成 {already_done_days} 天，本次待洗 {pending_days} 天）"
    )

    years_order: list[str] = []
    by_year: dict[str, list[DailyArchiveSource]] = {}
    for s in sources:
        y = s.trade_date[:4]
        if y not in by_year:
            years_order.append(y)
            by_year[y] = []
        by_year[y].append(s)

    run_start = time.monotonic()
    attempted_this_run = 0

    for year in years_order:
        year_sources = by_year[year]
        year_had_ticks = False
        for idx, src in enumerate(year_sources, start=1):
            todo = frozenset(k for k in wanted if not (cfg.resume and src.trade_date in done[k]))
            if not todo:
                report.skipped_days += 1
                continue
            day_t0 = time.monotonic()
            try:
                res = process_single_day(src, cfg, budget=budget, outputs=todo)
            except Exception as exc:
                attempted_this_run += 1
                logger.error(f"[l2_etl] {src.trade_date} ({src.path.name}) 处理失败: {exc}")
                report.failed_days.append({"trade_date": src.trade_date, "error": str(exc)})
                continue
            day_sec = time.monotonic() - day_t0
            attempted_this_run += 1
            report.processed_days += 1
            report.total_stocks_parsed += int(res["stocks"])
            report.total_ticks_written += int(res["ticks"])
            report.failed_stock_count += len(res["failed"])
            if len(report.failed_stocks) < 500:
                report.failed_stocks.extend(res["failed"][: 500 - len(report.failed_stocks)])
            if "ticks" in todo:
                year_had_ticks = True
            for k in todo:
                done[k].add(src.trade_date)
            state["completed"] = {k: sorted(v) for k, v in done.items()}
            _save_checkpoint(state_path, state)

            done_total = already_done_days + attempted_this_run
            pct = (done_total / total_days * 100.0) if total_days else 100.0
            remaining = max(0, pending_days - attempted_this_run)
            avg_sec = (time.monotonic() - run_start) / max(1, attempted_this_run)
            eta = _fmt_duration(avg_sec * remaining) if remaining > 0 else "0.0s"
            bar = _progress_bar(done_total, total_days)
            tick_info = (
                f" | 逐笔 {res['tick_stocks']}股/{res['ticks']:,}笔"
                if res["ticks"] > 0
                else ""
            )
            logger.info(
                f"[l2_etl] {bar} {pct:5.1f}% ({done_total}/{total_days}) | {year} {idx}/{len(year_sources)} | "
                f"{src.trade_date} {res['stocks']}股 | 本日 {_fmt_duration(day_sec)} | 预计剩余 {eta}{tick_info}"
            )

        staging_year = cfg.store_dir / "_staging" / year
        if "ticks" in wanted and (year_had_ticks or staging_year.exists()):
            logger.info(f"[l2_etl] 开始归并 {year} 年按股 Parquet 明细库...")
            n_written = compact_year_staging(
                cfg.store_dir,
                year,
                chunk_stocks=cfg.compact_chunk_stocks,
                zstd_level=cfg.zstd_level,
                mem_budget_bytes=budget.mem_budget_bytes,
            )
            report.compacted_stock_years += n_written
            if year not in state["compacted_years"]:
                state["compacted_years"] = sorted(set(state["compacted_years"]) | {year})
                _save_checkpoint(state_path, state)
            logger.info(f"[l2_etl] {year} 年归并完成：更新 {n_written} 个单股年度 Parquet 文件")

    return report
