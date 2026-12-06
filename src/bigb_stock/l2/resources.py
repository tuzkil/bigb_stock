"""L2 ETL 运行资源预算探测（按「当前剩余性能 × 70%」作为硬顶）。

所属层级：``bigb_stock.l2`` 资源调度层（**本模块严禁导入 polars / duckdb / pyarrow**，
以便 CLI 在导入 Polars 之前先算出线程预算并写入 ``POLARS_MAX_THREADS``）。

设计要点：
1. **CPU**：可用核数 = min(进程可调度核数, 容器 cgroup ``cpu.max`` 配额)；
   剩余核数 = 可用核数 − 当前 1 分钟负载（``os.getloadavg``），工作线程 = ⌊剩余核数 × 70%⌋（至少 1）；
2. **内存**：剩余内存 = min(系统可用内存, 容器 cgroup 剩余额度)，内存硬顶 = 剩余内存 × 70%；
   - Linux：``/proc/meminfo`` 的 ``MemAvailable``；cgroup v2 ``memory.max − memory.current + inactive_file``；
   - macOS：``vm_stat`` 的 free + inactive + speculative + purgeable 页；
3. 预算在任务启动时**一次性测定并锁定**（避免把本进程自己的占用误判为"别人在用"而越跑越慢），
   可通过 ``--max-workers`` / ``--mem-budget`` 显式覆盖。
"""

from __future__ import annotations

import math
import os
import re
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

DEFAULT_RESOURCE_FRACTION = 0.70
# 内存预算下限（防止探测异常时预算过小导致完全无法处理大票）
MIN_MEM_BUDGET_BYTES = 256 * 1024 * 1024
# cgroup v1 未设上限时返回的超大哨兵值阈值
_CGROUP_UNLIMITED = 1 << 60


@dataclass(frozen=True, slots=True)
class ResourceBudget:
    """一次 ETL 任务锁定的资源硬顶快照。"""

    fraction: float
    cpu_total: int
    cpu_idle: float
    workers: int
    mem_available_bytes: int
    mem_budget_bytes: int
    mem_source: str

    def to_dict(self) -> dict[str, Any]:
        """转换为 JSON 友好字典（附带 MB 便于阅读）。"""
        d = asdict(self)
        d["mem_available_mb"] = round(self.mem_available_bytes / 1024 / 1024, 1)
        d["mem_budget_mb"] = round(self.mem_budget_bytes / 1024 / 1024, 1)
        return d


def parse_size(raw: str | int | None) -> int | None:
    """解析人类可读容量（``512M`` / ``2G`` / ``1.5GB`` / 纯字节数）为字节整数。"""
    if raw is None:
        return None
    if isinstance(raw, int):
        return raw
    s = str(raw).strip().upper().replace("IB", "").replace("B", "")
    if not s:
        return None
    m = re.fullmatch(r"([0-9]*\.?[0-9]+)\s*([KMGT]?)", s)
    if not m:
        raise ValueError(f"无法解析容量: {raw!r}（示例: 512M / 2G）")
    num = float(m.group(1))
    mult = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3, "T": 1024**4}[m.group(2)]
    return int(num * mult)


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return None


def _cgroup_mem_available() -> int | None:
    """读取容器 cgroup 内存剩余额度（未设上限或非 Linux 返回 ``None``）。"""
    root = Path("/sys/fs/cgroup")
    # cgroup v2
    mx = _read_text(root / "memory.max")
    if mx is not None:
        if mx == "max":
            return None
        cur = _read_text(root / "memory.current")
        if not (mx.isdigit() and cur and cur.isdigit()):
            return None
        reclaimable = 0
        stat = _read_text(root / "memory.stat") or ""
        for line in stat.splitlines():
            k, _, v = line.partition(" ")
            if k == "inactive_file" and v.isdigit():
                reclaimable = int(v)
        return max(0, int(mx) - int(cur) + reclaimable)
    # cgroup v1
    lim = _read_text(root / "memory" / "memory.limit_in_bytes")
    use = _read_text(root / "memory" / "memory.usage_in_bytes")
    if lim and use and lim.isdigit() and use.isdigit() and int(lim) < _CGROUP_UNLIMITED:
        return max(0, int(lim) - int(use))
    return None


def _cgroup_cpu_limit() -> float | None:
    """读取容器 cgroup CPU 配额（单位：核，未限制返回 ``None``）。"""
    root = Path("/sys/fs/cgroup")
    cm = _read_text(root / "cpu.max")
    if cm:
        parts = cm.split()
        if len(parts) == 2 and parts[0] != "max" and parts[0].isdigit() and parts[1].isdigit() and int(parts[1]) > 0:
            return int(parts[0]) / int(parts[1])
        return None
    q = _read_text(root / "cpu" / "cpu.cfs_quota_us")
    p = _read_text(root / "cpu" / "cpu.cfs_period_us")
    if q and p and q.lstrip("-").isdigit() and p.isdigit() and int(q) > 0 and int(p) > 0:
        return int(q) / int(p)
    return None


def _linux_mem_available() -> int | None:
    txt = _read_text(Path("/proc/meminfo"))
    if not txt:
        return None
    for line in txt.splitlines():
        if line.startswith("MemAvailable:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                return int(parts[1]) * 1024
    return None


def _macos_mem_available() -> int | None:
    try:
        out = subprocess.run(["vm_stat"], capture_output=True, text=True, timeout=3, check=False).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.search(r"page size of (\d+) bytes", out)
    page = int(m.group(1)) if m else 4096
    total_pages = 0
    for key in ("Pages free", "Pages inactive", "Pages speculative", "Pages purgeable"):
        mm = re.search(rf"{key}:\s+(\d+)", out)
        if mm:
            total_pages += int(mm.group(1))
    return total_pages * page if total_pages > 0 else None


def _windows_mem_available() -> int | None:
    """Windows 原生可用物理内存探测（标准库 ``GlobalMemoryStatusEx``，零第三方依赖）。"""
    try:
        import ctypes

        class _MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        stat = _MemoryStatusEx()
        stat.dwLength = ctypes.sizeof(_MemoryStatusEx)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):  # type: ignore[attr-defined]
            return int(stat.ullAvailPhys)
    except (AttributeError, OSError):
        return None
    return None


def detect_available_memory() -> tuple[int, str]:
    """探测当前剩余可用内存（字节）与数据来源标签。"""
    candidates: list[tuple[int, str]] = []
    if sys.platform.startswith("linux"):
        v = _linux_mem_available()
        if v is not None:
            candidates.append((v, "meminfo"))
    elif sys.platform == "darwin":
        v = _macos_mem_available()
        if v is not None:
            candidates.append((v, "vm_stat"))
    elif sys.platform == "win32":
        v = _windows_mem_available()
        if v is not None:
            candidates.append((v, "win32"))
    cg = _cgroup_mem_available()
    if cg is not None:
        candidates.append((cg, "cgroup"))
    if not candidates:
        return 2 * 1024**3, "fallback"
    return min(candidates, key=lambda t: t[0])


def detect_cpu() -> tuple[int, float]:
    """返回 ``(可用核数, 当前剩余空闲核数)``。"""
    try:
        host_total = len(os.sched_getaffinity(0))  # type: ignore[attr-defined]
    except (AttributeError, OSError):
        host_total = os.cpu_count() or 1
    total = host_total
    cg = _cgroup_cpu_limit()
    if cg is not None:
        total = max(1, min(total, math.ceil(cg)))
    try:
        load1 = os.getloadavg()[0]
    except (AttributeError, OSError):
        load1 = 0.0
    idle = max(0.0, min(float(total), float(host_total) - load1))
    return total, idle


def compute_resource_budget(
    fraction: float = DEFAULT_RESOURCE_FRACTION,
    *,
    max_workers: int | None = None,
    mem_budget_bytes: int | None = None,
) -> ResourceBudget:
    """按「剩余性能 × fraction」计算本次任务的线程与内存硬顶（显式参数优先）。"""
    frac = min(1.0, max(0.05, float(fraction)))
    total, idle = detect_cpu()
    workers = max(1, int(math.floor(idle * frac)))
    if max_workers is not None and int(max_workers) > 0:
        workers = int(max_workers)
    avail, src = detect_available_memory()
    budget = max(MIN_MEM_BUDGET_BYTES, int(avail * frac))
    if mem_budget_bytes is not None and int(mem_budget_bytes) > 0:
        budget = int(mem_budget_bytes)
        src = f"{src}+override"
    return ResourceBudget(
        fraction=frac,
        cpu_total=total,
        cpu_idle=round(idle, 2),
        workers=workers,
        mem_available_bytes=int(avail),
        mem_budget_bytes=int(budget),
        mem_source=src,
    )
