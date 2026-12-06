"""行情湖原子存储与 DuckDB 同步元数据目录。

所属层级：Tier 1 权威行情湖持久化基础层（``ingest``）。
核心职责：
1. ``MetaCatalog``：基于 DuckDB 维护各行情表的最新同步水印（``sync_meta``），支撑增量断档规划；
2. Parquet 原子落盘（``write_parquet_atomic`` / ``write_df_parquet_atomic``）：采用 Zstd 压缩
   先写 ``.parquet.tmp`` 再 ``os.replace`` 原子替换，防止 NAS 断电或进程中断留下损坏半截分区；
3. Hive 风格按日分区路径解析（``<table>/date=YYYYMMDD/data.parquet``）与缺口巡检工具。

架构红线：
- ``db/catalog.duckdb`` 必须位于 NAS 本地专用磁盘卷（``$BIGB_HOME/db/``），严禁跨 SMB/NFS
  挂载读写（避免文件锁异常导致 DuckDB 库损坏）；
- 延迟导入 ``duckdb`` 与 ``polars``，保持模块导入轻量，避免污染轻量化监控路径。
"""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any


class MetaCatalog:
    """DuckDB 行情同步元数据目录（``db/catalog.duckdb``，严禁跨 SMB/NFS 挂载读写）。

    管理 ``sync_meta`` 表，记录每张行情表最后成功落盘的交易日、数据来源及 UTC 更新时间。
    支持上下文管理器（``with MetaCatalog(...) as meta:``）自动关闭连接释放文件锁。
    """

    def __init__(self, db_path: str | Path) -> None:
        """打开或初始化 DuckDB 元数据库，并确保 ``sync_meta`` 表结构存在。"""
        import duckdb

        p = Path(db_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        self._con = duckdb.connect(str(p))
        self._con.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_meta (
                table_name VARCHAR PRIMARY KEY,
                last_date  VARCHAR,
                source     VARCHAR,
                updated_at TIMESTAMP
            )
            """
        )

    def get_last_date(self, table_name: str) -> str | None:
        """查询指定行情表最近一次成功同步的交易日（``YYYYMMDD``），无记录时返回 ``None``。"""
        row = self._con.execute(
            "SELECT last_date FROM sync_meta WHERE table_name = ?",
            [table_name],
        ).fetchone()
        return str(row[0]) if row and row[0] is not None else None

    def list_all(self) -> dict[str, dict[str, Any]]:
        """列出目录中所有行情表的同步水位、来源及更新时间，按表名升序返回。"""
        rows = self._con.execute(
            "SELECT table_name, last_date, source, updated_at FROM sync_meta ORDER BY table_name"
        ).fetchall()
        return {
            str(r[0]): {
                "last_date": str(r[1]) if r[1] is not None else None,
                "source": str(r[2]) if r[2] is not None else None,
                "updated_at": r[3],
            }
            for r in rows
        }

    def update_last_date(self, table_name: str, last_date: str, source: str = "tushare") -> None:
        """以幂等 UPSERT 方式更新指定表的最新同步日期（自动标准化为 8 位 ``YYYYMMDD``）。"""
        cleaned = str(last_date).strip().replace("-", "")[:8]
        self._con.execute(
            """
            INSERT INTO sync_meta (table_name, last_date, source, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (table_name) DO UPDATE SET
                last_date = excluded.last_date,
                source = excluded.source,
                updated_at = excluded.updated_at
            """,
            [table_name, cleaned, source, datetime.now(UTC)],
        )

    def close(self) -> None:
        """显式关闭 DuckDB 连接并释放本地文件锁。"""
        self._con.close()

    def __enter__(self) -> MetaCatalog:
        """进入上下文管理器时返回自身。"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        """退出上下文时确保关闭连接，不吞噬异常。"""
        self.close()
        return False


def write_parquet_atomic(
    path: Path,
    rows: list[dict[str, Any]],
    *,
    schema: dict[str, Any] | None = None,
) -> Path:
    """使用 Zstd 压缩 + 临时文件原子替换写入 Parquet，避免断电写坏半截分区。

    参数：
    - ``path``：目标 Parquet 文件完整路径；
    - ``rows``：待落盘的标准字典行列表；
    - ``schema``：可选 Polars 显式列类型字典（空表或含全 ``None`` 列时强烈建议传入）。

    返回：
    - 写入完成的目标 ``Path``。
    """
    import polars as pl

    path.parent.mkdir(parents=True, exist_ok=True)
    # 先写同目录临时文件再使用 POSIX 原子重命名 os.replace，保证读端永不见半写文件
    tmp_path = path.with_suffix(".parquet.tmp")
    if schema is not None:
        df = pl.DataFrame(rows, schema=schema, strict=False)
    else:
        # infer_schema_length=None 扫描全量行推断类型，防止前几行为 None 导致类型误判
        df = pl.DataFrame(rows, infer_schema_length=None, strict=False)
    df.write_parquet(tmp_path, compression="zstd")
    os.replace(tmp_path, path)
    return path


def write_df_parquet_atomic(path: Path, df: Any) -> Path:
    """将已构建好的 Polars DataFrame 以 Zstd 压缩原子落盘至 ``path``。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".parquet.tmp")
    df.write_parquet(tmp_path, compression="zstd")
    os.replace(tmp_path, path)
    return path


def partition_path(base_dir: Path, table: str, trade_date: str | date) -> Path:
    """构造标准按日分区文件路径：``<base_dir>/<table>/date=YYYYMMDD/data.parquet``。"""
    td = trade_date.strftime("%Y%m%d") if isinstance(trade_date, date) else str(trade_date).replace("-", "")[:8]
    return base_dir / table / f"date={td}" / "data.parquet"


def list_partition_dates(base_dir: Path, table: str) -> list[str]:
    """扫描指定表目录下所有包含 ``data.parquet`` 的有效分区日期（按 ``YYYYMMDD`` 升序）。"""
    tdir = base_dir / table
    if not tdir.exists():
        return []
    out: list[str] = []
    for p in sorted(tdir.iterdir()):
        # 仅认可同时具备 date= 目录名与实际 data.parquet 文件的完整分区
        if p.is_dir() and p.name.startswith("date=") and (p / "data.parquet").exists():
            out.append(p.name[5:])
    return out


def latest_partition_date(base_dir: Path, table: str) -> str | None:
    """倒序查找指定表的最新有效分区日期（仅 1 次 stat 系统调用，避免全目录千次 stat）。"""
    tdir = base_dir / table
    if not tdir.exists():
        return None
    for p in sorted(tdir.iterdir(), reverse=True):
        if p.is_dir() and p.name.startswith("date=") and (p / "data.parquet").exists():
            return p.name[5:]
    return None


def audit_missing_partitions(
    base_dir: Path,
    table: str,
    expected_trading_days: list[str],
) -> list[str]:
    """比对应有交易日列表与磁盘已有分区，返回缺失分区的交易日清单（保持原顺序）。"""
    existing = set(list_partition_dates(base_dir, table))
    return [d for d in expected_trading_days if d.replace("-", "")[:8] not in existing]
