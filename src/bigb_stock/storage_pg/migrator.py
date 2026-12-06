"""PostgreSQL 业务单库（Tier 3）版本化 SQL 迁移器与 DSN 解析模块。

架构红线：
1. 生产库全部表结构、约束、索引与审计触发器变更必须以编号 ``.sql`` 脚本纳入
   ``src/bigb_stock/storage_pg/migrations/`` 版本管理，严禁手工修改生产 DDL；
2. 迁移元表 ``schema_migrations`` 记录每个已执行脚本的 SHA-256 校验和，若已上线脚本
   被意外改动将立即触发 ``RuntimeError`` 阻断执行，保证历史迁移不可变性；
3. 每个未应用脚本在独立数据库事务中执行 DDL 并登记版本，任一步骤失败均自动回滚。
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

from bigb_stock.core.config import AppConfig

# 默认内置编号 SQL 迁移脚本所在目录
MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

# 迁移元数据账本表：以脚本版本名为主键，保存脚本正文的 SHA-256 校验和与应用时间
_CREATE_MIGRATIONS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version VARCHAR(64) PRIMARY KEY,
    checksum VARCHAR(64) NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def resolve_pg_dsn(cfg: AppConfig | None = None) -> str:
    """按优先级解析 PostgreSQL 连接串（DSN）。

    解析顺序：
    1. ``cfg.pg_dsn``（显式配置完整连接串）；
    2. 环境变量 ``BIGB_PG_DSN``；
    3. 按标准 ``PG*`` / ``BIGB_PG_*`` 环境变量与 ``cfg.pg_password`` 拼接 ``postgresql://`` DSN，
       并对用户名与密码执行 URL 编码以兼容特殊字符。

    Args:
        cfg: 可选应用配置对象。

    Returns:
        可直接传入 ``psycopg.connect`` 的 PostgreSQL DSN 字符串。
    """
    if cfg is not None and cfg.pg_dsn:
        return cfg.pg_dsn
    env_dsn = os.getenv("BIGB_PG_DSN", "").strip()
    if env_dsn:
        return env_dsn

    # 密码优先读取集中密钥注入后的 cfg.pg_password，其次回退至 BIGB_PG_PASSWORD 环境变量
    password = (cfg.pg_password if cfg is not None and cfg.pg_password else "") or os.getenv(
        "BIGB_PG_PASSWORD", ""
    )
    user = os.getenv("PGUSER", "").strip() or os.getenv("BIGB_PG_USER", "").strip() or "bigb"
    host = os.getenv("PGHOST", "").strip() or "127.0.0.1"
    port = os.getenv("PGPORT", "").strip() or "5432"
    dbname = (
        os.getenv("PGDATABASE", "").strip() or os.getenv("BIGB_PG_DB", "").strip() or "bigb_stock"
    )
    # 使用 quote_plus 编码凭据，避免密码含 @/: 等字符导致连接串解析失败
    if password:
        return f"postgresql://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/{dbname}"
    return f"postgresql://{quote_plus(user)}@{host}:{port}/{dbname}"


def discover_migrations(migrations_dir: Path | str | None = None) -> list[tuple[str, Path]]:
    """发现并按版本号字典序返回迁移脚本列表。

    Args:
        migrations_dir: 迁移脚本目录路径；为 ``None`` 时使用内置 ``MIGRATIONS_DIR``。

    Returns:
        有序的 ``(version, sql_path)`` 二元组列表，其中 ``version`` 取自文件名去后缀（如 ``0001_init``）。
    """
    root = Path(migrations_dir) if migrations_dir is not None else MIGRATIONS_DIR
    if not root.exists():
        return []
    return sorted((p.stem, p) for p in root.glob("*.sql") if p.is_file())


def _file_checksum(sql_text: str) -> str:
    """计算迁移 SQL 文本（UTF-8 编码）的 SHA-256 十六进制摘要，用于防篡改校验。"""
    return hashlib.sha256(sql_text.encode("utf-8")).hexdigest()


def run_migrations(
    dsn: str | None = None,
    *,
    migrations_dir: Path | str | None = None,
    connection: Any | None = None,
) -> list[str]:
    """按编号顺序在事务内应用全部尚未执行的 SQL 迁移脚本。

    核心防篡改与原子性保障：
    - 已登记在 ``schema_migrations`` 的版本必须与当前文件 SHA-256 完全一致，否则抛 ``RuntimeError`` 阻断；
    - 每个新迁移的 SQL 执行与 ``schema_migrations`` 插入位于同一事务内，任一失败即整体回滚；
    - 支持注入外部 ``connection``（如离线单测中的伪连接），且不会主动关闭调用方传入的连接。

    Args:
        dsn: PostgreSQL 连接串；当 ``connection`` 未传入且 ``dsn`` 为空时自动调用 ``resolve_pg_dsn()``。
        migrations_dir: 可选自定义迁移目录，默认使用内置 ``MIGRATIONS_DIR``。
        connection: 可选已打开的 DB-API 2.0 兼容连接对象（用于测试或复用连接）。

    Returns:
        本次调用实际新应用的迁移版本号有序列表（已应用过的版本不会重复出现在返回值中）。

    Raises:
        RuntimeError: 当某个已应用迁移脚本的内容校验和与数据库记录不匹配时抛出。
    """
    migrations = discover_migrations(migrations_dir)
    if not migrations:
        return []

    # 区分连接所有权：仅在内部新建 psycopg 连接时负责最终 close()
    own_conn = connection is None
    conn = connection
    if own_conn:
        if not dsn:
            dsn = resolve_pg_dsn()
        # 延迟导入 psycopg，避免离线单测或轻量导入路径强依赖数据库驱动
        import psycopg

        conn = psycopg.connect(dsn)

    assert conn is not None
    applied_now: list[str] = []
    try:
        # 阶段一：幂等初始化迁移账本表并加载历史已应用版本 -> checksum 映射
        with conn.cursor() as cur:
            cur.execute(_CREATE_MIGRATIONS_TABLE_SQL)
            cur.execute("SELECT version, checksum FROM schema_migrations")
            existing = {str(row[0]): str(row[1]) for row in cur.fetchall()}
        conn.commit()

        # 阶段二：按版本号顺序逐脚本校验或执行迁移
        for version, sql_path in migrations:
            sql_text = sql_path.read_text(encoding="utf-8")
            checksum = _file_checksum(sql_text)
            if version in existing:
                # 严格防篡改校验：禁止修改已经上线的编号 SQL 文件，新增变更必须新建更高编号脚本
                if existing[version] != checksum:
                    raise RuntimeError(
                        f"migration {version} checksum mismatch: applied={existing[version]} vs file={checksum}"
                    )
                continue
            # 阶段三：DDL 正文与迁移记录登记处于同一事务，确保原子落库
            with conn.cursor() as cur:
                cur.execute(sql_text)
                cur.execute(
                    "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s)",
                    (version, checksum),
                )
            conn.commit()
            applied_now.append(version)
        return applied_now
    except Exception:
        # 任意脚本校验失败或 SQL 执行报错均回滚当前未提交事务，避免半迁移状态
        conn.rollback()
        raise
    finally:
        if own_conn:
            conn.close()
