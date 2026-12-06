from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from bigb_stock.api.app import create_app
from bigb_stock.api.auth import ACCESS_COOKIE_NAME, AuthManager, LoginRateLimiter
from bigb_stock.api.bars_service import load_resampled_bars
from bigb_stock.core.config import AppConfig, SourcesConfig, WebConfig
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.indicators.resampler import (
    parse_timeframe,
    resample_daily_bars,
    resample_intraday_bars,
)
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic
from bigb_stock.monitor.watch_loader import WatchLoader
from bigb_stock.storage_pg.exporter import (
    export_manual_watch_json,
    validate_watch_item_for_export,
)
from bigb_stock.storage_pg.migrator import (
    MIGRATIONS_DIR,
    discover_migrations,
    resolve_pg_dsn,
    run_migrations,
)
from bigb_stock.storage_pg.repo import (
    InMemoryRepository,
    StockDimRecord,
    WatchItemRecord,
)
from bigb_stock.storage_pg.sync_dim import sync_stocks_dim_from_parquet

REPO_ROOT = Path(__file__).resolve().parents[1]
REAL_RAW_DIR = Path(os.getenv("BIGB_HOME") or (Path.home() / "bigb_stock")) / "data" / "raw"


def _has_real_lake() -> bool:
    try:
        return (REAL_RAW_DIR / "stock_basic" / "data.parquet").exists()
    except PermissionError:
        return False


class _FakeMigrationCursor:
    def __init__(self, conn: _FakeMigrationConn) -> None:
        self._conn = conn
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _FakeMigrationCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        s = sql.strip()
        self._conn.executed_sql.append(s)
        if s.upper().startswith("SELECT VERSION, CHECKSUM FROM SCHEMA_MIGRATIONS"):
            self._rows = list(self._conn.applied.items())
        elif s.upper().startswith("INSERT INTO SCHEMA_MIGRATIONS"):
            assert params is not None
            self._conn.staged[str(params[0])] = str(params[1])
            self._rows = []
        else:
            self._rows = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeMigrationConn:
    def __init__(self) -> None:
        self.applied: dict[str, str] = {}
        self.staged: dict[str, str] = {}
        self.executed_sql: list[str] = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self) -> _FakeMigrationCursor:
        return _FakeMigrationCursor(self)

    def commit(self) -> None:
        self.applied.update(self.staged)
        self.staged.clear()
        self.commits += 1

    def rollback(self) -> None:
        self.staged.clear()
        self.rollbacks += 1

    def close(self) -> None:
        return None


def _build_full_day_1m_bars(
    ymd: str,
    *,
    base_price: float,
    vol_per_min: float = 100.0,
    include_lunch_noise: bool = False,
) -> list[dict[str, Any]]:
    """Build 240 standard A-share 1m bars (09:31..11:30 & 13:01..15:00) using bar-end timestamps."""
    bars: list[dict[str, Any]] = []
    idx = 0
    for start_min, end_min in ((9 * 60 + 31, 11 * 60 + 30), (13 * 60 + 1, 15 * 60)):
        for m in range(start_min, end_min + 1):
            hh, mm = divmod(m, 60)
            p_open = base_price + (idx % 5) * 0.01
            p_high = p_open + 0.10
            p_low = p_open - 0.05
            p_close = base_price + ((idx + 1) % 5) * 0.01
            if m == 15 * 60:
                p_close = base_price
            bars.append(
                {
                    "datetime": f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]} {hh:02d}:{mm:02d}:00",
                    "open": p_open,
                    "high": p_high,
                    "low": p_low,
                    "close": p_close,
                    "vol": vol_per_min,
                    "amount_yuan": vol_per_min * 100.0 * p_close,
                }
            )
            idx += 1
        if include_lunch_noise and start_min == 9 * 60 + 31:
            bars.append(
                {
                    "datetime": f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]} 12:00:00",
                    "open": base_price * 2.0,
                    "high": base_price * 2.5,
                    "low": base_price * 0.5,
                    "close": base_price * 2.0,
                    "vol": 99999.0,
                    "amount_yuan": 99999999.0,
                }
            )
    return bars


def _seed_synthetic_lake_with_split(raw_dir: Path) -> None:
    """Seed synthetic stock_basic + 10-day daily_kline/adj_factor/daily_basic across a 2-for-1 split."""
    write_parquet_atomic(
        raw_dir / "stock_basic" / "data.parquet",
        [
            {
                "code": "000001",
                "exchange": "SZ",
                "asset_type": "stock",
                "board": "main",
                "name": "平安银行",
                "area": "深圳",
                "industry": "银行",
                "list_status": "L",
                "list_date": "19910403",
            },
            {
                "code": "600519",
                "exchange": "SH",
                "asset_type": "stock",
                "board": "main",
                "name": "贵州茅台",
                "area": "贵州",
                "industry": "白酒",
                "list_status": "L",
                "list_date": "20010827",
            },
            {
                "code": "300750",
                "exchange": "SZ",
                "asset_type": "stock",
                "board": "chinext",
                "name": "宁德时代",
                "area": "福建",
                "industry": "电气设备",
                "list_status": "L",
                "list_date": "20180611",
            },
            {
                "code": "920001",
                "exchange": "BJ",
                "asset_type": "stock",
                "board": "bse",
                "name": "北交示例",
                "area": "北京",
                "industry": "软件服务",
                "list_status": "L",
                "list_date": "20240501",
            },
            {
                "code": "000003",
                "exchange": "SZ",
                "asset_type": "stock",
                "board": "main",
                "name": "PT金田A",
                "area": "深圳",
                "industry": "综合类",
                "list_status": "D",
                "list_date": "19910703",
            },
        ],
    )
    write_parquet_atomic(
        raw_dir / "sw_classify" / "data.parquet",
        [
            {"index_code": "801780.SI", "industry_name": "银行", "level": "L1"},
            {"index_code": "801120.SI", "industry_name": "食品饮料", "level": "L1"},
        ],
    )
    write_parquet_atomic(
        raw_dir / "sw_members" / "data.parquet",
        [
            {
                "code": "000001",
                "exchange": "SZ",
                "index_code": "801780.SI",
                "in_date": "20140221",
                "out_date": None,
                "is_new": "Y",
            },
            {
                "code": "600519",
                "exchange": "SH",
                "index_code": "801120.SI",
                "in_date": "20140221",
                "out_date": None,
                "is_new": "Y",
            },
        ],
    )
    write_parquet_atomic(
        raw_dir / "stock_company" / "data.parquet",
        [
            {"code": "000001", "exchange": "SZ", "province": "广东", "city": "深圳市"},
            {"code": "600519", "exchange": "SH", "province": "贵州", "city": "遵义市"},
        ],
    )

    # 10 trading days spanning two calendar weeks; 2-for-1 split occurs on 20261130 (day index 5)
    dates = [
        "20261123",
        "20261124",
        "20261125",
        "20261126",
        "20261127",
        "20261130",
        "20261201",
        "20261202",
        "20261203",
        "20261204",
    ]
    for i, td in enumerate(dates):
        is_post = i >= 5
        af = 2.0 if is_post else 1.0
        raw_mult = 1.0 if is_post else 2.0  # Pre-split raw price is 2x post-split; QFQ = raw * (af / 2.0)
        # Underlying QFQ price rises smoothly by +0.10/day from 10.00 -> 10.90; pre_close matches previous close
        prev_qfq = 9.90 + i * 0.10
        cur_qfq = 10.00 + i * 0.10
        raw_open = prev_qfq * raw_mult
        raw_high = (cur_qfq + 0.20) * raw_mult
        raw_low = (prev_qfq - 0.10) * raw_mult
        raw_close = cur_qfq * raw_mult
        raw_pre_close = prev_qfq * raw_mult
        vol_h = 20_000.0
        float_sh = 10_000.0  # -> turnover_rate = 20000 / 10000 = 2.0%
        free_sh = 5_000.0  # -> turnover_rate_f = 20000 / 5000 = 4.0%

        write_parquet_atomic(
            partition_path(raw_dir, "daily_kline", td),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": raw_open,
                    "high": raw_high,
                    "low": raw_low,
                    "close": raw_close,
                    "pre_close": raw_pre_close,
                    "vol": vol_h,
                    "amount_yuan": vol_h * 100.0 * raw_close,
                    "amplitude_pct": round((raw_high - raw_low) / raw_pre_close * 100.0, 4),
                }
            ],
        )
        write_parquet_atomic(
            partition_path(raw_dir, "adj_factor", td),
            [{"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": td, "adj_factor": af}],
        )
        write_parquet_atomic(
            partition_path(raw_dir, "daily_basic", td),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": td,
                    "turnover_rate": 2.0,
                    "turnover_rate_f": 4.0,
                    "float_share": float_sh,
                    "free_share": free_sh,
                    "circ_mv": 100_000.0,
                }
            ],
        )


def test_0001_init_sql_schema_constraints_audit_trigger_and_migrator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    migrations = discover_migrations()
    assert migrations and migrations[0][0] == "0001_init"

    sql_text = (MIGRATIONS_DIR / "0001_init.sql").read_text(encoding="utf-8")

    # 1. All 10 Spec 5.2 tables + v_watch_items view
    expected_tables = (
        "stocks_dim",
        "watch_items",
        "watch_audit_log",
        "alert_history",
        "pending_confirmations",
        "custom_indicators",
        "chart_presets",
        "case_knowledge_base",
        "ths_sync_state",
        "auth_sessions",
    )
    for tbl in expected_tables:
        assert re.search(rf"CREATE TABLE IF NOT EXISTS\s+{tbl}\b", sql_text), f"Missing table {tbl}"
    assert "CREATE OR REPLACE VIEW v_watch_items" in sql_text

    # 2. Composite PK/FK, generated full_code, CHECK constraints, short_code, audit trigger
    assert "PRIMARY KEY (code, exchange)" in sql_text
    assert "GENERATED ALWAYS AS (code || '.' || exchange) STORED" in sql_text
    assert "UNIQUE (code, exchange)" in sql_text
    assert "REFERENCES stocks_dim (code, exchange)" in sql_text
    assert sql_text.count("^[0-9]{8}$") >= 4
    assert "stop_loss_price IS NULL OR stop_loss_price > 0" in sql_text
    assert "buy_zone_low IS NULL OR buy_zone_high IS NULL OR buy_zone_low <= buy_zone_high" in sql_text
    assert "open_min_pct < open_max_pct" in sql_text
    assert "short_code" in sql_text and "uq_pending_user_short_code" in sql_text
    assert "fn_watch_items_audit()" in sql_text
    assert "trg_watch_items_audit" in sql_text
    assert "AFTER INSERT OR UPDATE OR DELETE ON watch_items" in sql_text
    assert "current_setting('app.actor', true)" in sql_text

    # 3. Offline migrator idempotency + checksum mismatch rollback
    mig_dir = tmp_path / "migs"
    mig_dir.mkdir()
    m1 = mig_dir / "0001_init.sql"
    m1.write_text("CREATE TABLE demo_a (id INT);", encoding="utf-8")
    m2 = mig_dir / "0002_extra.sql"
    m2.write_text("CREATE TABLE demo_b (id INT);", encoding="utf-8")

    conn = _FakeMigrationConn()
    applied_first = run_migrations(migrations_dir=mig_dir, connection=conn)
    assert applied_first == ["0001_init", "0002_extra"]
    assert conn.commits == 3

    applied_second = run_migrations(migrations_dir=mig_dir, connection=conn)
    assert applied_second == []

    # Mutate an already-applied migration -> checksum guard must fail & rollback
    m1.write_text("CREATE TABLE demo_a (id BIGINT);", encoding="utf-8")
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        run_migrations(migrations_dir=mig_dir, connection=conn)
    assert conn.rollbacks == 1

    # 4. DSN resolution order
    monkeypatch.setenv("BIGB_PG_DSN", "postgresql://env_user@db:5432/bigb")
    assert resolve_pg_dsn(AppConfig(pg_dsn="postgresql://cfg_user@h:5432/db")) == "postgresql://cfg_user@h:5432/db"
    assert resolve_pg_dsn(AppConfig()) == "postgresql://env_user@db:5432/bigb"
    monkeypatch.delenv("BIGB_PG_DSN")
    monkeypatch.setenv("PGHOST", "pg-local")
    monkeypatch.setenv("PGPORT", "5433")
    monkeypatch.setenv("PGUSER", "bigb_u")
    monkeypatch.setenv("PGDATABASE", "bigb_db")
    monkeypatch.setenv("BIGB_PG_PASSWORD", "p@ss/1")
    dsn = resolve_pg_dsn(AppConfig())
    assert dsn == "postgresql://bigb_u:p%40ss%2F1@pg-local:5433/bigb_db"


def test_sync_stocks_dim_from_parquet_synthetic_and_in_memory_repo(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    _seed_synthetic_lake_with_split(raw_dir)

    repo = InMemoryRepository()
    stats = sync_stocks_dim_from_parquet(repo, raw_dir, include_delisted=True)
    assert stats == {"total": 5, "listed": 4, "delisted": 1, "with_sw_l1": 2, "with_company": 2}
    assert repo.count_stocks_dim() == 5
    assert repo.count_stocks_dim(list_status="L") == 4

    pa = repo.get_stock_dim("000001", "SZ")
    assert pa is not None
    assert pa.full_code == "000001.SZ"
    assert pa.name == "平安银行"
    assert pa.sw_industry_l1 == "银行"
    assert pa.province == "广东" and pa.city == "深圳市"

    # include_delisted=False skips delisted rows
    repo_listed = InMemoryRepository()
    stats_l = sync_stocks_dim_from_parquet(repo_listed, raw_dir, include_delisted=False)
    assert stats_l["total"] == 4 and stats_l["delisted"] == 0
    assert repo_listed.get_stock_dim("000003", "SZ") is None

    # Search by code, name, sw_industry_l1, province, city
    assert repo.search_stocks("000001")[0].full_code == "000001.SZ"
    assert repo.search_stocks("食品饮料")[0].full_code == "600519.SH"
    assert repo.search_stocks("深圳市")[0].full_code == "000001.SZ"
    assert repo.search_stocks("金田", list_status="L") == []
    assert repo.search_stocks("金田", list_status=None)[0].full_code == "000003.SZ"

    # FK & CHECK constraints on watch_items
    with pytest.raises(LookupError):
        repo.upsert_watch_item({"code": "600999", "exchange": "SH"})
    with pytest.raises(ValueError, match="stop_loss_price"):
        repo.upsert_watch_item({"code": "000001", "exchange": "SZ", "stop_loss_price": 0.0})
    with pytest.raises(ValueError, match="buy_zone_low"):
        repo.upsert_watch_item({"code": "000001", "exchange": "SZ", "buy_zone_low": 12.0, "buy_zone_high": 11.0})
    with pytest.raises(ValueError, match="open_min_pct"):
        repo.upsert_watch_item({"code": "000001", "exchange": "SZ", "open_min_pct": 5.0, "open_max_pct": 5.0})

    # INSERT -> UPDATE -> DELETE audit trail
    w1 = repo.upsert_watch_item(
        {
            "code": "000001",
            "exchange": "SZ",
            "group_name": "core",
            "buy_zone_low": 10.2,
            "buy_zone_high": 10.6,
            "breakout_price": 11.0,
            "stop_loss_price": 9.8,
            "user_note": "first",
        },
        actor="web",
    )
    assert w1.name == "平安银行" and w1.sw_industry_l1 == "银行"
    w2 = repo.patch_watch_item("000001", "SZ", {"user_note": "second"}, actor="cli")
    assert w2.user_note == "second" and w2.buy_zone_low == 10.2
    assert repo.delete_watch_item("000001", "SZ", actor="api") is True

    audits = repo.list_watch_audit_log(code="000001", exchange="SZ")
    assert [a.action for a in audits] == ["DELETE", "UPDATE", "INSERT"]
    assert [a.actor for a in audits] == ["api", "cli", "web"]
    assert audits[0].after_json is None and audits[2].before_json is None

    # Alerts & auth session lifecycle
    with pytest.raises(ValueError, match="trade_date"):
        repo.record_alert({"code": "000001", "exchange": "SZ", "trade_date": "2026-12", "title": "bad"})
    rec = repo.record_alert(
        {
            "code": "000001",
            "exchange": "SZ",
            "trade_date": "20261204",
            "alert_type": "breakout",
            "trigger_price": 11.05,
            "title": "突破预警",
            "channels": ["bark", "feishu"],
        }
    )
    assert rec.full_code == "000001.SZ" and len(repo.list_alert_history(trade_date="20261204")) == 1

    now = datetime.now(UTC)
    repo.create_auth_session("tok_ok", device_label="mac", expires_at=now + timedelta(hours=1))
    repo.create_auth_session("tok_exp", device_label="old", expires_at=now - timedelta(seconds=1))
    assert repo.is_auth_session_valid("tok_ok", now=now) is True
    assert repo.is_auth_session_valid("tok_exp", now=now) is False
    assert repo.revoke_auth_session("tok_ok") is True
    assert repo.is_auth_session_valid("tok_ok", now=now) is False


@pytest.mark.skipif(not _has_real_lake(), reason="real migrated BIGB_HOME/data/raw not mounted")
def test_sync_stocks_dim_real_migrated_lake() -> None:
    repo = InMemoryRepository()
    stats = sync_stocks_dim_from_parquet(repo, REAL_RAW_DIR, include_delisted=True)
    assert stats["listed"] == 5582
    assert stats["total"] >= 5582
    assert repo.count_stocks_dim(list_status="L") == 5582

    # All 5,582 listed stocks must have 0 null/empty name, area, industry
    listed = repo.search_stocks("", limit=10_000, list_status="L")
    assert len(listed) == 5582
    assert all(r.name.strip() for r in listed)
    assert all(r.area.strip() for r in listed)
    assert all(r.industry.strip() for r in listed)
    assert all(r.board in {"main", "chinext", "star", "bse"} for r in listed)

    pa = repo.get_stock_dim("000001", "SZ")
    assert pa is not None and pa.name == "平安银行"
    mt = repo.get_stock_dim("600519", "SH")
    assert mt is not None and mt.name == "贵州茅台"


def test_export_manual_watch_json_validation_atomic_write_and_watch_loader_roundtrip(tmp_path: Path) -> None:
    repo = InMemoryRepository()
    repo.upsert_stocks_dim(
        [
            StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main"),
            StockDimRecord(code="600519", exchange="SH", name="贵州茅台", area="贵州", industry="白酒", board="main"),
        ]
    )

    out_path = tmp_path / "workspace" / "manual_watch.json"

    # 1. Valid enabled item + disabled item -> exports only enabled item atomically and loads in WatchLoader
    repo.upsert_watch_item(
        {
            "code": "000001",
            "exchange": "SZ",
            "group_name": "swing",
            "enabled": True,
            "buy_zone_low": 10.50,
            "buy_zone_high": 10.80,
            "breakout_price": 11.20,
            "stop_loss_price": 10.10,
            "user_note": "回踩买区",
        }
    )
    repo.upsert_watch_item(
        {
            "code": "600519",
            "exchange": "SH",
            "enabled": False,
            "buy_zone_low": 1500.0,
            "stop_loss_price": 1600.0,  # disabled -> ignored by export
        }
    )
    info = export_manual_watch_json(repo, out_path)
    assert info["count"] == 1
    assert out_path.exists()
    assert list(out_path.parent.glob(".manual_watch.*.tmp")) == []

    exported_raw = json.loads(out_path.read_text(encoding="utf-8"))
    assert exported_raw["count"] == 1
    assert exported_raw["items"][0]["symbol"] == "000001.SZ"

    # Round-trip into Monitor WatchLoader
    loader = WatchLoader(plans_dir=tmp_path / "workspace" / "trade_plans", manual_watch_path=out_path)
    plans = loader.load("20261204", force=True)
    assert list(plans.keys()) == ["000001.SZ"]
    p = plans["000001.SZ"]
    assert p.buy_zone_low == pytest.approx(10.50)
    assert p.buy_zone_high == pytest.approx(10.80)
    assert p.breakout_price == pytest.approx(11.20)
    assert p.stop_loss_price == pytest.approx(10.10)

    # 2. Invalid price topology on enabled item -> raises ValueError and preserves previous file intact
    bad_rec = WatchItemRecord(
        id=99,
        code="000001",
        exchange="SZ",
        full_code="000001.SZ",
        buy_zone_low=10.50,
        buy_zone_high=11.50,
        breakout_price=11.20,  # buy_zone_high >= breakout_price
        stop_loss_price=10.60,  # stop_loss_price >= buy_zone_low
    )
    errs = validate_watch_item_for_export(bad_rec)
    assert any("stop_loss_price" in e for e in errs)
    assert any("buy_zone_high" in e for e in errs)

    prev_bytes = out_path.read_bytes()
    repo.patch_watch_item("000001", "SZ", {"stop_loss_price": 10.60})
    with pytest.raises(ValueError, match="manual_watch export aborted"):
        export_manual_watch_json(repo, out_path)
    assert out_path.read_bytes() == prev_bytes


def test_resampler_all_timeframes_ex_dividend_continuity_and_live_intraday() -> None:
    # 1. Timeframe parser strict minute vs month distinction
    assert parse_timeframe("1D").canonical == "1D"
    assert parse_timeframe("3D").step == 3
    assert parse_timeframe("1W").kind == "week"
    assert parse_timeframe("1M").kind == "month"
    assert parse_timeframe("1m").kind == "minute" and parse_timeframe("1m").step == 1
    assert parse_timeframe("8m").canonical == "8m" and parse_timeframe("8m").step == 8
    assert parse_timeframe("240m").step == 240
    for bad_tf in ("", "0m", "241m", "0D", "2W", "abc"):
        with pytest.raises(ValueError):
            parse_timeframe(bad_tf)

    # 2. Daily -> 1D / 3D / 1W / 1M across 2-for-1 split (zero ex-div jump!)
    dates = [
        "20261123",
        "20261124",
        "20261125",
        "20261126",
        "20261127",
        "20261130",
        "20261201",
        "20261202",
        "20261203",
        "20261204",
    ]
    raw_daily: list[dict[str, Any]] = []
    for i, td in enumerate(dates):
        is_post = i >= 5
        af = 2.0 if is_post else 1.0
        raw_mult = 1.0 if is_post else 2.0
        prev_q = 9.90 + i * 0.10
        cur_q = 10.00 + i * 0.10
        raw_daily.append(
            {
                "trade_date": td,
                "open": prev_q * raw_mult,
                "high": (cur_q + 0.20) * raw_mult,
                "low": (prev_q - 0.10) * raw_mult,
                "close": cur_q * raw_mult,
                "pre_close": prev_q * raw_mult,
                "vol": 20_000.0,
                "amount_yuan": 20_000.0 * 100.0 * (cur_q * raw_mult),
                "adj_factor": af,
                "float_share": 10_000.0,
                "free_share": 5_000.0,
            }
        )

    bars_1d = resample_daily_bars(raw_daily, tf="1D", adj="qfq")
    assert len(bars_1d) == 10
    # Split boundary: 20261127 (idx 4) close == 10.40 -> 20261130 (idx 5) open/pre_close == 10.40, close == 10.50
    assert bars_1d[4]["close"] == pytest.approx(10.40, abs=1e-4)
    assert bars_1d[5]["pre_close"] == pytest.approx(10.40, abs=1e-4)
    assert bars_1d[5]["open"] == pytest.approx(10.40, abs=1e-4)
    assert bars_1d[5]["close"] == pytest.approx(10.50, abs=1e-4)
    assert bars_1d[5]["pct_chg"] == pytest.approx((10.50 / 10.40 - 1.0) * 100.0, abs=1e-3)
    assert bars_1d[5]["amplitude_pct"] == pytest.approx((10.70 - 10.30) / 10.40 * 100.0, abs=1e-3)
    assert bars_1d[5]["turnover_rate"] == pytest.approx(2.0, abs=1e-4)
    assert bars_1d[5]["turnover_rate_f"] == pytest.approx(4.0, abs=1e-4)

    bars_3d = resample_daily_bars(raw_daily, tf="3D", adj="qfq")
    assert len(bars_3d) == 4  # 3 + 3 + 3 + 1
    assert [b["bar_count"] for b in bars_3d] == [3, 3, 3, 1]
    assert bars_3d[1]["turnover_rate"] == pytest.approx(6.0, abs=1e-4)
    assert bars_3d[1]["turnover_rate_f"] == pytest.approx(12.0, abs=1e-4)

    bars_1w = resample_daily_bars(raw_daily, tf="1W", adj="qfq")
    assert len(bars_1w) == 2
    assert bars_1w[0]["trade_date"] == "20261127" and bars_1w[1]["trade_date"] == "20261204"
    assert bars_1w[1]["turnover_rate"] == pytest.approx(10.0, abs=1e-4)

    bars_1m = resample_daily_bars(raw_daily, tf="1M", adj="qfq")
    assert len(bars_1m) == 2  # Nov (6 days) + Dec (4 days)
    assert bars_1m[0]["bar_count"] == 6 and bars_1m[1]["bar_count"] == 4

    # 3. Intraday 8m & 7m across lunch break + 2-for-1 split + null-share fallback
    day1_1m = _build_full_day_1m_bars("20261127", base_price=20.0, vol_per_min=100.0, include_lunch_noise=True)
    day2_1m = _build_full_day_1m_bars("20261130", base_price=10.0, vol_per_min=100.0, include_lunch_noise=True)
    daily_meta = {
        "20261127": {
            "adj_factor": 1.0,
            "pre_close": 20.0,
            "vol": 24_000.0,
            "float_share": 12_000.0,  # daily tr = 2.0%
            "free_share": 6_000.0,  # daily trf = 4.0%
        },
        "20261130": {
            "adj_factor": 2.0,
            "pre_close": 10.0,
            "vol": 24_000.0,
            # Deliberately omit float_share/free_share to verify day_vol / day_tr fallback!
            "float_share": None,
            "free_share": None,
            "turnover_rate": 2.5,
            "turnover_rate_f": 5.0,
        },
    }

    bars_8m = resample_intraday_bars(day1_1m + day2_1m, tf="8m", daily_meta=daily_meta, adj="qfq")
    assert len(bars_8m) == 60  # 30 bars per day (240 / 8)
    d1_8m = [b for b in bars_8m if b["trade_date"] == "20261127"]
    d2_8m = [b for b in bars_8m if b["trade_date"] == "20261130"]
    assert len(d1_8m) == 30 and len(d2_8m) == 30
    # Lunch break 12:00 noise excluded; morning ends at 11:30, afternoon starts 13:08, day ends 15:00
    assert d1_8m[14]["datetime"].endswith("11:30")
    assert d1_8m[15]["datetime"].endswith("13:08")
    assert d1_8m[-1]["datetime"].endswith("15:00")
    # Zero ex-dividend jump across midnight (Day 1 QFQ close == 10.0, Day 2 QFQ open/pre_close == 10.0)
    assert d1_8m[-1]["close"] == pytest.approx(10.0, abs=1e-4)
    assert d2_8m[0]["pre_close"] == pytest.approx(10.0, abs=1e-4)
    assert d2_8m[0]["open"] == pytest.approx(10.0, abs=1e-4)
    assert all(b["amplitude_pct"] > 0 for b in bars_8m)
    # Sum of intraday bar turnovers matches daily turnover both with explicit shares & null-share fallback!
    assert sum(b["turnover_rate"] for b in d1_8m) == pytest.approx(2.0, abs=1e-4)
    assert sum(b["turnover_rate_f"] for b in d1_8m) == pytest.approx(4.0, abs=1e-4)
    assert sum(b["turnover_rate"] for b in d2_8m) == pytest.approx(2.5, abs=1e-4)
    assert sum(b["turnover_rate_f"] for b in d2_8m) == pytest.approx(5.0, abs=1e-4)

    # Non-divisor timeframe (7m): 240 = 34 * 7 + 2 -> tail bar truncated at 15:00 with bar_count=2, zero cross-day merge
    bars_7m = resample_intraday_bars(day1_1m + day2_1m, tf="7m", daily_meta=daily_meta, adj="qfq")
    d1_7m = [b for b in bars_7m if b["trade_date"] == "20261127"]
    d2_7m = [b for b in bars_7m if b["trade_date"] == "20261130"]
    assert len(d1_7m) == 35 and len(d2_7m) == 35
    assert d1_7m[-1]["bar_count"] == 2 and d1_7m[-1]["datetime"].endswith("15:00")

    # 4. Live trading day T regression: T-1 has adj_factor=115.6, live day T has NO daily_meta yet
    t_prev_1m = _build_full_day_1m_bars("20261204", base_price=11.50, vol_per_min=50.0)
    t_live_1m = _build_full_day_1m_bars("20261205", base_price=11.60, vol_per_min=60.0)
    live_meta = {
        "20261204": {
            "adj_factor": 115.6,
            "pre_close": 11.45,
            "vol": 12_000.0,
            "float_share": 100_000.0,
            "free_share": 50_000.0,
        }
    }
    live_8m = resample_intraday_bars(t_prev_1m + t_live_1m, tf="8m", daily_meta=live_meta, adj="qfq")
    live_day_bars = [b for b in live_8m if b["trade_date"] == "20261205"]
    assert len(live_day_bars) == 30
    # Must forward-fill adj_factor=115.6 -> q=1.0 (price ~11.60, NOT crushed to ~0.10!)
    assert live_day_bars[-1]["close"] == pytest.approx(11.60, abs=0.05)
    assert live_day_bars[0]["turnover_rate"] is not None and live_day_bars[0]["turnover_rate"] > 0
    assert live_day_bars[0]["turnover_rate_f"] is not None and live_day_bars[0]["turnover_rate_f"] > 0


@pytest.mark.skipif(not _has_real_lake(), reason="real migrated BIGB_HOME/data/raw not mounted")
def test_resampler_real_lake_ex_dividend_000001_sz() -> None:
    reader = PointInTimeReader(REAL_RAW_DIR)
    res_1d = load_resampled_bars(
        reader,
        code="000001",
        exchange="SZ",
        tf="1D",
        adj="qfq",
        limit=10,
        as_of_date="20240620",
    )
    assert res_1d["full_code"] == "000001.SZ" and res_1d["count"] == 10
    by_td = {b["trade_date"]: b for b in res_1d["bars"]}
    assert "20240613" in by_td and "20240614" in by_td
    # 2024-06-14 is Ping An Bank's 2023 annual dividend ex-date (cash dividend 0.719 RMB/share ~6.7% raw drop);
    # under dynamic QFQ, pct_chg must be continuous (small single-day move, zero ex-div cliff).
    ex_bar = by_td["20240614"]
    assert abs(ex_bar["pct_chg"]) < 4.0
    assert ex_bar["amplitude_pct"] > 0
    assert ex_bar["turnover_rate"] is not None and ex_bar["turnover_rate"] > 0
    assert ex_bar["turnover_rate_f"] is not None and ex_bar["turnover_rate_f"] > 0

    res_3d = load_resampled_bars(
        reader,
        code="000001",
        exchange="SZ",
        tf="3D",
        adj="qfq",
        limit=5,
        as_of_date="20240620",
    )
    assert res_3d["timeframe"] == "3D" and res_3d["count"] == 5
    assert all(b["amplitude_pct"] > 0 and b["turnover_rate"] is not None for b in res_3d["bars"])


def test_fastapi_auth_private_guard_bars_watchlist_and_datasets(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    ws_dir = tmp_path / "workspace"
    _seed_synthetic_lake_with_split(raw_dir)

    # Write a plugin dataset partition for GET /api/v1/datasets/{name}
    write_parquet_atomic(
        partition_path(raw_dir, "shortline_daily_theme", "20261204"),
        [
            {
                "source": "shortline_feed",
                "theme_id": "801010",
                "namespaced_id": "shortline_feed:801010",
                "theme_name": "AI算力",
                "trade_date": "20261204",
                "pct_chg": 4.2,
            }
        ],
    )

    repo = InMemoryRepository()
    sync_stocks_dim_from_parquet(repo, raw_dir, include_delisted=True)
    repo.record_alert(
        {
            "code": "000001",
            "exchange": "SZ",
            "trade_date": "20261204",
            "alert_type": "buy_zone",
            "trigger_price": 10.45,
            "title": "进入买区",
            "body": "平安银行进入设定买区",
            "channels": ["bark"],
        }
    )

    cfg = AppConfig(
        bigb_home=tmp_path,
        raw_dir=raw_dir,
        workspace_dir=ws_dir,
        plugins_dir=tmp_path / "plugins",
        web=WebConfig(web_public_enabled=False),
    )
    src_cfg = SourcesConfig(tushare_tier="pro")
    auth_mgr = AuthManager(
        auth_password="super-secret-password",
        jwt_secret="unit-test-jwt-secret-key-at-least-32-bytes",
        rate_limiter=LoginRateLimiter(max_attempts=3, window_sec=300.0),
    )

    day1_1m = _build_full_day_1m_bars("20261127", base_price=20.80, vol_per_min=83.3333)
    day2_1m = _build_full_day_1m_bars("20261130", base_price=10.40, vol_per_min=83.3333)

    def fake_intraday_provider(code: str, exchange: str, count: int) -> list[dict[str, Any]]:
        assert code == "000001" and exchange == "SZ" and count > 0
        return day1_1m + day2_1m

    app = create_app(
        cfg=cfg,
        src_cfg=src_cfg,
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        auth_manager=auth_mgr,
        intraday_provider=fake_intraday_provider,
        web_public_enabled=False,
    )
    client = TestClient(app)

    # 1. Health & PrivateNetworkGuardMiddleware (web_public_enabled=False)
    assert client.get("/api/v1/health").status_code == 200
    assert client.get("/api/v1/health", headers={"X-Forwarded-For": "127.0.0.1"}).status_code == 200
    assert client.get("/api/v1/health", headers={"X-Forwarded-For": "192.168.1.10"}).status_code == 200
    r_pub = client.get("/api/v1/health", headers={"X-Forwarded-For": "8.8.8.8"})
    assert r_pub.status_code == 403 and "8.8.8.8" in r_pub.json()["detail"]
    assert client.get("/api/v1/system/status", headers={"X-Forwarded-For": "8.8.8.8"}).status_code == 403

    # Verify web_public_enabled=True allows public IP 8.8.8.8
    pub_app = create_app(
        cfg=cfg,
        src_cfg=src_cfg,
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        auth_manager=auth_mgr,
        web_public_enabled=True,
    )
    assert TestClient(pub_app).get("/api/v1/health", headers={"X-Forwarded-For": "8.8.8.8"}).status_code == 200

    # 2. Auth: unauthenticated -> 401, wrong password -> 401 + rate limit -> 429, login -> Bearer & Cookie, logout -> 401
    assert client.get("/api/v1/system/status").status_code == 401

    brute_hdrs = {"X-Forwarded-For": "192.168.1.99"}
    for _ in range(3):
        r_bad = client.post("/api/v1/auth/login", json={"password": "wrong"}, headers=brute_hdrs)
        assert r_bad.status_code == 401
    r_429 = client.post("/api/v1/auth/login", json={"password": "wrong"}, headers=brute_hdrs)
    assert r_429.status_code == 429 and "Retry-After" in r_429.headers

    r_login = client.post(
        "/api/v1/auth/login",
        json={"password": "super-secret-password", "device_label": "pytest"},
        headers={"X-Forwarded-For": "192.168.1.10"},
    )
    assert r_login.status_code == 200
    tok = r_login.json()["access_token"]
    assert ACCESS_COOKIE_NAME in r_login.cookies
    assert "httponly" in r_login.headers.get("set-cookie", "").lower()

    # Cookie auth works directly
    assert client.get("/api/v1/system/status").status_code == 200
    # Logout revokes token -> reusing Bearer fails with 401
    assert client.post("/api/v1/auth/logout").status_code == 200
    assert client.get("/api/v1/system/status", headers={"Authorization": f"Bearer {tok}"}).status_code == 401

    # Fresh login for remaining API tests using Bearer header
    r_login2 = client.post(
        "/api/v1/auth/login",
        json={"password": "super-secret-password", "device_label": "pytest-2"},
        headers={"X-Forwarded-For": "192.168.1.10"},
    )
    assert r_login2.status_code == 200
    auth_hdrs = {"Authorization": f"Bearer {r_login2.json()['access_token']}"}

    # 3. System status & plugins
    st = client.get("/api/v1/system/status", headers=auth_hdrs)
    assert st.status_code == 200
    assert st.json()["stocks_dim_listed"] == 4
    plg = client.get("/api/v1/system/plugins?check_health=true", headers=auth_hdrs)
    assert plg.status_code == 200
    assert any(p["plugin_id"] == "shortline_feed" for p in plg.json()["plugins"])

    # 4. Stock search & profile
    sr = client.get("/api/v1/stocks/search", params={"q": "银行"}, headers=auth_hdrs)
    assert sr.status_code == 200 and sr.json()["items"][0]["full_code"] == "000001.SZ"
    prof = client.get("/api/v1/stocks/SZ/000001/profile", headers=auth_hdrs)
    assert prof.status_code == 200
    assert prof.json()["stock"]["name"] == "平安银行"
    assert len(prof.json()["recent_alerts"]) == 1

    # 5. GET /bars across 1D / 3D / 1W / 8m (zero ex-div jump + amplitude + dual turnover)
    for tf, exp_count in (("1D", 10), ("3D", 4), ("1W", 2)):
        rb = client.get(
            "/api/v1/bars/SZ/000001",
            params={"tf": tf, "adj": "qfq", "as_of_date": "20261204"},
            headers=auth_hdrs,
        )
        assert rb.status_code == 200, rb.text
        data = rb.json()
        assert data["timeframe"] == tf and data["count"] == exp_count
        assert all(
            b["amplitude_pct"] > 0 and b["turnover_rate"] is not None and b["turnover_rate_f"] is not None
            for b in data["bars"]
        )
        if tf == "1D":
            by_d = {b["trade_date"]: b for b in data["bars"]}
            assert by_d["20261127"]["close"] == pytest.approx(by_d["20261130"]["pre_close"], abs=1e-4)

    rb_8m = client.get(
        "/api/v1/bars/SZ/000001",
        params={"tf": "8m", "adj": "qfq", "as_of_date": "20261204"},
        headers=auth_hdrs,
    )
    assert rb_8m.status_code == 200, rb_8m.text
    bars_8m = rb_8m.json()["bars"]
    assert len(bars_8m) == 60
    d1_last = [b for b in bars_8m if b["trade_date"] == "20261127"][-1]
    d2_first = [b for b in bars_8m if b["trade_date"] == "20261130"][0]
    assert d1_last["close"] == pytest.approx(d2_first["pre_close"], abs=1e-4)
    assert all(b["amplitude_pct"] > 0 and b["turnover_rate"] is not None and b["turnover_rate_f"] is not None for b in bars_8m)

    assert client.get("/api/v1/bars/SZ/000001", params={"tf": "0m"}, headers=auth_hdrs).status_code == 400

    # 6. Watchlist CRUD + validation + non-mutating import-preview + audit + atomic export
    bad_sl = client.post(
        "/api/v1/watchlist",
        json={"code": "000001", "exchange": "SZ", "buy_zone_low": 10.5, "stop_loss_price": 10.8},
        headers=auth_hdrs,
    )
    assert bad_sl.status_code == 422

    bad_neg = client.post(
        "/api/v1/watchlist",
        json={"code": "000001", "exchange": "SZ", "stop_loss_price": -1.0},
        headers=auth_hdrs,
    )
    assert bad_neg.status_code == 422

    miss_fk = client.post(
        "/api/v1/watchlist",
        json={"code": "600999", "exchange": "SH"},
        headers=auth_hdrs,
    )
    assert miss_fk.status_code == 404

    created = client.post(
        "/api/v1/watchlist",
        json={
            "code": "000001",
            "exchange": "SZ",
            "group_name": "core",
            "buy_zone_low": 10.2,
            "buy_zone_high": 10.6,
            "breakout_price": 11.2,
            "stop_loss_price": 9.8,
            "user_note": "初始观察",
        },
        headers=auth_hdrs,
    )
    assert created.status_code == 200
    assert created.json()["export"]["count"] == 1
    assert (ws_dir / "manual_watch.json").exists()

    # Add second stock to test unchanged in import-preview
    created2 = client.post(
        "/api/v1/watchlist",
        json={"code": "300750", "exchange": "SZ", "group_name": "core", "user_note": "电池龙头"},
        headers=auth_hdrs,
    )
    assert created2.status_code == 200

    patched = client.patch(
        "/api/v1/watchlist/SZ/000001",
        json={"buy_zone_high": 10.7, "user_note": "上调买区上限", "actor": "web"},
        headers=auth_hdrs,
    )
    assert patched.status_code == 200
    assert patched.json()["item"]["buy_zone_high"] == pytest.approx(10.7)

    # Non-mutating import-preview
    before_wl = client.get("/api/v1/watchlist", headers=auth_hdrs).json()
    preview = client.post(
        "/api/v1/watchlist/import-preview",
        json={
            "default_group": "core",
            "items": [
                {"code": "600519", "exchange": "SH", "user_note": "新增茅台"},  # added
                {"code": "000001", "exchange": "SZ", "user_note": "拟修改备注"},  # updated
                {"code": "300750", "exchange": "SZ", "user_note": "电池龙头"},  # unchanged
                {"code": "600999", "exchange": "SH"},  # invalid (not in stocks_dim)
            ],
        },
        headers=auth_hdrs,
    )
    assert preview.status_code == 200
    p_data = preview.json()
    assert p_data["summary"] == {"added": 1, "updated": 1, "unchanged": 1, "invalid": 1}
    # Assert zero mutation occurred in repo!
    after_wl = client.get("/api/v1/watchlist", headers=auth_hdrs).json()
    assert after_wl == before_wl

    # Audit log & Delete
    aud = client.get("/api/v1/watchlist/audit", params={"code": "000001", "exchange": "SZ"}, headers=auth_hdrs)
    assert aud.status_code == 200
    assert [x["action"] for x in aud.json()["items"]] == ["UPDATE", "INSERT"]

    del_res = client.delete("/api/v1/watchlist/SZ/000001", headers=auth_hdrs)
    assert del_res.status_code == 200 and del_res.json()["deleted"] is True
    assert del_res.json()["export"]["count"] == 1

    # 7. Alerts history & Datasets read-only endpoint
    ah = client.get("/api/v1/alerts/history", params={"trade_date": "20261204"}, headers=auth_hdrs)
    assert ah.status_code == 200 and ah.json()["count"] == 1

    ds = client.get("/api/v1/datasets/shortline_daily_theme", params={"date": "20261204"}, headers=auth_hdrs)
    assert ds.status_code == 200
    assert ds.json()["count"] == 1 and ds.json()["rows"][0]["theme_id"] == "801010"
    assert client.get("/api/v1/datasets/bad-name!", headers=auth_hdrs).status_code == 400
    assert client.get("/api/v1/datasets/nonexistent_table", headers=auth_hdrs).status_code == 404


def test_m2_docker_compose_and_dockerfile_api() -> None:
    compose = yaml.safe_load((REPO_ROOT / "deploy" / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert set(services.keys()) == {"bigb-pg", "bigb-monitor", "bigb-batch", "bigb-api"}

    api_svc = services["bigb-api"]
    assert api_svc["mem_limit"] == "1g"
    assert float(api_svc["cpus"]) == pytest.approx(2.0)
    assert api_svc["environment"]["BIGB_DUCKDB_MEMORY_LIMIT"] == "512MB"
    assert str(api_svc["environment"]["BIGB_DUCKDB_THREADS"]) == "2"
    assert api_svc["depends_on"]["bigb-pg"]["condition"] == "service_healthy"
    assert any("18930:18930" in str(p) for p in api_svc["ports"])

    vols = [str(v) for v in api_svc["volumes"]]
    assert any(v.endswith("/data:/app/data:ro") for v in vols), f"bigb-api must mount data:ro, got {vols}"
    assert any(v.endswith("/db:/app/db:ro") for v in vols), f"bigb-api must mount db:ro, got {vols}"
    assert any(v.endswith("/workspace:/app/workspace") for v in vols), f"bigb-api must mount workspace rw, got {vols}"
    hc = api_svc.get("healthcheck") or {}
    assert "/api/v1/health" in " ".join(str(x) for x in hc.get("test", []))

    api_df = (REPO_ROOT / "deploy" / "Dockerfile.api").read_text(encoding="utf-8")
    assert "linux/amd64" in api_df and "python:3.12-slim" in api_df
    assert "--extra batch --extra api" in api_df
    assert "EXPOSE 18930" in api_df
    assert "bigb" in api_df and "api" in api_df and "start" in api_df


def test_xff_trusted_proxy_right_to_left_and_rate_limiter_bounds() -> None:
    from types import SimpleNamespace

    from bigb_stock.api.auth import extract_client_ip

    def _req(peer: str, xff: str = "", x_real: str = "", proxies: tuple[str, ...] = ()) -> Any:
        headers: dict[str, str] = {}
        if xff:
            headers["x-forwarded-for"] = xff
        if x_real:
            headers["x-real-ip"] = x_real
        return SimpleNamespace(
            client=SimpleNamespace(host=peer),
            headers=headers,
            app=SimpleNamespace(state=SimpleNamespace(trusted_proxies=proxies)),
        )

    # 1. 未配置 trusted_proxies 时，任何真实内网主机伪造 XFF 一律被忽略，返回真实对端 IP
    assert extract_client_ip(_req("192.168.2.50", xff="10.0.0.1")) == "192.168.2.50"
    assert extract_client_ip(_req("172.18.0.1", xff="8.8.8.8")) == "172.18.0.1"

    # 2. 配置受信任反代后，从右向左取第一个非受信任 IP：客户端左侧伪造 10.0.0.1 无法绕过公网拦截
    assert (
        extract_client_ip(
            _req("172.18.0.1", xff="10.0.0.1, 203.0.113.5", proxies=("172.18.0.0/16",))
        )
        == "203.0.113.5"
    )
    assert (
        extract_client_ip(
            _req("172.18.0.1", xff="10.0.0.1, 192.168.2.88, 172.18.0.2", proxies=("172.18.0.0/16",))
        )
        == "192.168.2.88"
    )

    # 3. LoginRateLimiter 键容量上限与全局上限保护
    limiter = LoginRateLimiter(max_attempts=3, window_sec=60.0, max_keys=16, global_max_attempts=20)
    for idx in range(25):
        limiter.record_failure(f"192.168.1.{idx}", now=100.0 + idx * 0.1)
    assert len(limiter._failures) <= 16
    allowed, retry_after = limiter.check_allowed("192.168.9.9", now=105.0)
    assert allowed is False and retry_after >= 1
