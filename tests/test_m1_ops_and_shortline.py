from __future__ import annotations

import json
import os
import re
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from click.testing import CliRunner

from bigb_stock.cli import cli
from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.notifier import ConsoleChannel, NotificationRouter
from bigb_stock.ingest.quality_report import (
    generate_quality_report,
    run_quality_report,
    write_batch_status,
)
from bigb_stock.ingest.shortline_daily import ShortlineDailyCollector
from bigb_stock.ingest.storage import MetaCatalog, partition_path, write_parquet_atomic
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.monitor.runner import MonitorRunner
from bigb_stock.monitor.watch_loader import WatchLoader
from bigb_stock.monitor.watchdog import (
    check_batch_deadline,
    check_monitor_heartbeat,
    check_system_health,
    write_heartbeat_atomic,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _seed_two_day_lake(raw_dir: Path, *, day2_count: int = 100, day2_null_trf: int = 0, day2_adj_count: int = 100) -> None:
    for td, n_rows, n_null, n_adj in (
        ("20261203", 100, 0, 100),
        ("20261204", day2_count, day2_null_trf, day2_adj_count),
    ):
        k_rows, a_rows, b_rows, l_rows, m_rows = [], [], [], [], []
        for i in range(n_rows):
            code = f"60{i:04d}"
            k_rows.append(
                {
                    "code": code,
                    "exchange": "SH",
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.8,
                    "close": 10.2,
                    "pre_close": 10.0,
                    "vol": 10_000.0,
                    "amount_yuan": 10_200_000.0,
                    "amplitude_pct": 7.0,
                }
            )
            b_rows.append(
                {
                    "code": code,
                    "exchange": "SH",
                    "asset_type": "stock",
                    "trade_date": td,
                    "turnover_rate": 2.0,
                    "turnover_rate_f": None if i < n_null else 3.0,
                    "circ_mv": 500_000.0,
                }
            )
            l_rows.append(
                {
                    "code": code,
                    "exchange": "SH",
                    "asset_type": "stock",
                    "trade_date": td,
                    "up_limit": 11.0,
                    "down_limit": 9.0,
                    "pre_close": 10.0,
                }
            )
            m_rows.append(
                {
                    "code": code,
                    "exchange": "SH",
                    "asset_type": "stock",
                    "trade_date": td,
                    "buy_lg_amount": 500.0,
                    "sell_lg_amount": 400.0,
                }
            )
            if i < n_adj:
                a_rows.append(
                    {
                        "code": code,
                        "exchange": "SH",
                        "asset_type": "stock",
                        "trade_date": td,
                        "adj_factor": 1.25,
                    }
                )
        write_parquet_atomic(partition_path(raw_dir, "daily_kline", td), k_rows)
        write_parquet_atomic(partition_path(raw_dir, "daily_basic", td), b_rows)
        write_parquet_atomic(partition_path(raw_dir, "stk_limit", td), l_rows)
        write_parquet_atomic(partition_path(raw_dir, "moneyflow", td), m_rows)
        if a_rows:
            write_parquet_atomic(partition_path(raw_dir, "adj_factor", td), a_rows)
        write_parquet_atomic(
            partition_path(raw_dir, "index_daily", td),
            [{"code": "000001", "exchange": "SH", "asset_type": "index", "trade_date": td, "close": 3300.0}],
        )


def test_quality_report_anomaly_detection_and_notifications(tmp_path: Path) -> None:
    # 1. Clean 2-day lake -> ok=True, info alert, batch_status written as ok
    raw_ok = tmp_path / "ok" / "raw"
    ws_ok = tmp_path / "ok" / "ws"
    _seed_two_day_lake(raw_ok)
    con_ok = ConsoleChannel()
    rep_ok = run_quality_report(
        AppConfig(raw_dir=raw_ok, workspace_dir=ws_ok),
        SourcesConfig(tushare_tier="pro"),
        trade_date="20261204",
        notifier=NotificationRouter(fallback_console=con_ok),
        write_status=True,
    )
    assert rep_ok.ok is True
    assert rep_ok.adj_factor_aligned is True
    assert rep_ok.adj_factor_coverage == 1.0
    assert len(con_ok.sent) == 1 and con_ok.sent[0].level == "info"
    st = json.loads((ws_ok / "batch_status.json").read_text(encoding="utf-8"))
    assert st["last_completed_date"] == "20261204" and st["status"] == "ok" and st["aligned"] is True

    # 2. Row count swing > ±3% (100 -> 90, -10%) + critical null rate + low adj_factor coverage (80/90 = 88.9%)
    raw_bad = tmp_path / "bad" / "raw"
    ws_bad = tmp_path / "bad" / "ws"
    _seed_two_day_lake(raw_bad, day2_count=90, day2_null_trf=5, day2_adj_count=80)
    con_bad = ConsoleChannel()
    rep_bad = run_quality_report(
        AppConfig(raw_dir=raw_bad, workspace_dir=ws_bad),
        SourcesConfig(tushare_tier="pro"),
        trade_date="20261204",
        notifier=NotificationRouter(fallback_console=con_bad),
        write_status=True,
    )
    assert rep_bad.ok is False
    assert any("行数环比异常" in w for w in rep_bad.warnings)
    assert any("turnover_rate_f" in w and "空值率" in w for w in rep_bad.warnings)
    assert any("adj_factor 覆盖率偏低" in w for w in rep_bad.warnings)
    # Anomaly must dispatch valid 'error' level (conforming to AlertMessage.level Literal)
    assert len(con_bad.sent) == 1 and con_bad.sent[0].level == "error"

    # 3. Missing adj_factor partition on Day 2 -> adj_factor_aligned=False
    raw_lag = tmp_path / "lag" / "raw"
    _seed_two_day_lake(raw_lag, day2_adj_count=0)
    rep_lag = generate_quality_report(raw_lag, trade_date="20261204", tier="pro")
    assert rep_lag.ok is False
    assert rep_lag.adj_factor_aligned is False
    assert any("未与 daily_kline 对齐" in w for w in rep_lag.warnings)


def test_monitor_heartbeat_deadman_and_1840_batch_deadline(tmp_path: Path) -> None:
    ws = tmp_path / "workspace"
    ws.mkdir(parents=True, exist_ok=True)
    active_dt = datetime(2026, 12, 3, 10, 30, 0, tzinfo=TZ_SHANGHAI)

    # 1. Missing heartbeat during active trading hours -> critical alert
    ok, age, detail, alert = check_monitor_heartbeat(ws, now_dt=active_dt, max_stale_sec=300.0)
    assert ok is False and age is None and detail == "missing_heartbeat"
    assert alert is not None and alert.level == "critical"

    # 2. MonitorRunner.write_heartbeat writes fresh atomic JSON -> healthy
    class _DummyAdapter:
        name = "eastmoney"

        async def stream(self, symbols_fn):
            yield  # pragma: no cover

    runner = MonitorRunner(
        cfg=AppConfig(workspace_dir=ws),
        watch_loader=WatchLoader(plans_dir=ws / "trade_plans", manual_watch_path=ws / "manual_watch.json"),
        primary_adapter=_DummyAdapter(),
        clock=lambda: active_dt - timedelta(minutes=2),
    )
    assert runner.write_heartbeat(force=True) is True
    assert (ws / "monitor_heartbeat.json").exists()
    ok2, age2, _d2, alert2 = check_monitor_heartbeat(ws, now_dt=active_dt, max_stale_sec=300.0)
    assert ok2 is True and age2 == pytest.approx(120.0, abs=1.0) and alert2 is None

    # 3. Stale heartbeat (> 5 min: 6m 30s) -> critical alert routed to Bark + Feishu!
    write_heartbeat_atomic(ws / "monitor_heartbeat.json", now_dt=active_dt - timedelta(seconds=390))
    bark_sent: list[str] = []

    class _FakeBark:
        enabled = True

        def send(self, msg) -> bool:
            bark_sent.append(msg.title)
            return True

    res_stale = check_system_health(
        ws,
        notifier=NotificationRouter(bark=_FakeBark()),  # type: ignore[arg-type]
        check_heartbeat=True,
        check_deadline=False,
        now_dt=active_dt,
        max_stale_sec=300.0,
    )
    assert res_stale.ok is False and res_stale.heartbeat_ok is False
    assert len(bark_sent) == 1 and "心跳超时" in bark_sent[0]

    # 4. Off-hours (18:00) & Holiday -> no false alarm
    ok_off, _, det_off, _ = check_monitor_heartbeat(ws, now_dt=datetime(2026, 12, 3, 18, 0, tzinfo=TZ_SHANGHAI))
    assert ok_off is True and det_off == "outside_trading_hours"
    (ws / "holidays.json").write_text(json.dumps(["20261203"]), encoding="utf-8")
    ok_hol, _, _, _ = check_monitor_heartbeat(ws, now_dt=active_dt)
    assert ok_hol is True
    (ws / "holidays.json").unlink()

    # 5. 18:40 batch completion deadline checks
    before_dl = datetime(2026, 12, 3, 18, 35, tzinfo=TZ_SHANGHAI)
    after_dl = datetime(2026, 12, 3, 18, 45, tzinfo=TZ_SHANGHAI)
    weekend_dt = datetime(2026, 12, 5, 19, 0, tzinfo=TZ_SHANGHAI)

    assert check_batch_deadline(ws, now_dt=before_dl)[0] is True
    assert check_batch_deadline(ws, now_dt=weekend_dt)[0] is True

    # Missing batch_status.json after 18:40 -> error alert
    ok_miss, det_miss, alert_miss = check_batch_deadline(ws, now_dt=after_dl)
    assert ok_miss is False and det_miss == "missing_batch_status"
    assert alert_miss is not None and alert_miss.level == "error"

    # Blocked unaligned status after 18:40 -> error alert
    write_batch_status(ws, completed_date="20261203", status="blocked_unaligned", aligned=False)
    ok_blk, _, alert_blk = check_batch_deadline(ws, now_dt=after_dl)
    assert ok_blk is False and alert_blk is not None and alert_blk.level == "error"

    # Completed for today -> healthy
    write_batch_status(ws, completed_date="20261203", status="completed", aligned=True)
    ok_done, det_done, alert_done = check_batch_deadline(ws, now_dt=after_dl)
    assert ok_done is True and "completed" in det_done and alert_done is None

    # CLI check-health smoke test
    cli_runner = CliRunner()
    res_cli = cli_runner.invoke(
        cli,
        ["--home", str(tmp_path), "monitor", "check-health", "--heartbeat", "--deadline", "--no-notify"],
    )
    assert res_cli.exit_code == 0, res_cli.output
    assert "heartbeat_ok" in res_cli.output and "batch_ok" in res_cli.output


def test_clean_room_shortline_daily_collector_and_non_blocking_failure(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    db_path = tmp_path / "catalog.duckdb"

    def recorded_snapshot(td: str, timeout_sec: float) -> dict[str, Any]:
        assert timeout_sec == 15.0
        return {
            "trade_date": td,
            "market": [
                {
                    "up_count": 3200,
                    "down_count": 1800,
                    "limit_up_count": 72,
                    "limit_down_count": 4,
                    "broken_count": 18,
                    "max_streak": 6,
                    "market_amount_yi": 14800.5,
                }
            ],
            "etf": [
                {
                    "code": "510300",
                    "market_num": 1,
                    "name": "沪深300ETF",
                    "close": 4.12,
                    "pct_chg": 1.25,
                    "amount_yuan": 4_500_000_000.0,
                    "turnover_rate": 2.1,
                },
                {
                    "code": "159915",
                    "market_num": 0,
                    "name": "创业板ETF",
                    "close": 2.35,
                    "pct_chg": 2.40,
                    "amount_yuan": 3_100_000_000.0,
                    "turnover_rate": 3.8,
                },
            ],
            "theme": [
                {
                    "source": "eastmoney_theme",
                    "theme_id": "801010",  # Same digits as Shenwan 801010.SI -> MUST stay isolated!
                    "theme_name": "AI算力",
                    "pct_chg": 4.5,
                    "strength_score": 92.3,
                    "up_count": 48,
                    "limit_up_count": 9,
                    "leader_code": "000001",
                    "leader_market_num": 0,
                }
            ],
        }

    collector = ShortlineDailyCollector(
        raw_dir,
        catalog_db_path=db_path,
        timeout_sec=15.0,
        max_retries=2,
        fetch_fn=recorded_snapshot,
    )
    res = collector.collect_daily("20261204")
    assert res.ok is True
    assert set(res.written_tables) == {"shortline_daily_market", "shortline_daily_etf", "shortline_daily_theme"}

    # Verify schemas, ZERO ts_code, (code, exchange) for ETF, isolated (source, theme_id) for theme
    mkt_df = pl.read_parquet(partition_path(raw_dir, "shortline_daily_market", "20261204"))
    assert mkt_df["broken_rate_pct"].to_list() == [pytest.approx(20.0)]  # 18 / (72 + 18) * 100
    assert mkt_df["trade_date"].to_list() == ["20261204"]

    etf_df = pl.read_parquet(partition_path(raw_dir, "shortline_daily_etf", "20261204"))
    assert "ts_code" not in etf_df.columns
    assert set(zip(etf_df["code"].to_list(), etf_df["exchange"].to_list(), strict=True)) == {
        ("510300", "SH"),
        ("159915", "SZ"),
    }
    assert set(etf_df["asset_type"].to_list()) == {"etf"}

    theme_df = pl.read_parquet(partition_path(raw_dir, "shortline_daily_theme", "20261204"))
    assert "ts_code" not in theme_df.columns
    row_t = theme_df.to_dicts()[0]
    assert row_t["source"] == "eastmoney_theme"
    assert row_t["theme_id"] == "801010"
    assert row_t["namespaced_id"] == "eastmoney_theme:801010"
    assert row_t["leader_code"] == "000001" and row_t["leader_exchange"] == "SZ"
    assert row_t["trade_date"] == "20261204"

    with MetaCatalog(db_path) as meta:
        assert meta.get_last_date("shortline_daily_theme") == "20261204"

    # Date mismatch guard refuses stale overwrite
    stale_collector = ShortlineDailyCollector(
        raw_dir,
        max_retries=1,
        fetch_fn=lambda td, to: {"trade_date": "20261201", "market": []},
    )
    stale_res = stale_collector.collect_daily("20261204", fail_silently=True)
    assert stale_res.ok is False and "mismatch" in (stale_res.error or "")

    # Network failure is retried and non-blocking when fail_silently=True
    attempts = {"n": 0}

    def failing_fetch(td: str, to: float) -> dict[str, Any]:
        attempts["n"] += 1
        raise TimeoutError("upstream 15s timeout")

    fail_collector = ShortlineDailyCollector(raw_dir, max_retries=2, fetch_fn=failing_fetch)
    fail_res = fail_collector.collect_daily("20261204", fail_silently=True)
    assert fail_res.ok is False and attempts["n"] == 2
    assert "timeout" in (fail_res.error or "").lower()

    with pytest.raises(RuntimeError):
        ShortlineDailyCollector(raw_dir, max_retries=1, fetch_fn=failing_fetch).collect_daily(
            "20261204", fail_silently=False
        )


def test_m1_docker_compose_dockerfiles_crontab_and_backup_scripts(tmp_path: Path) -> None:
    compose_text = (REPO_ROOT / "deploy" / "docker-compose.yml").read_text(encoding="utf-8")
    batch_df = (REPO_ROOT / "deploy" / "Dockerfile.batch").read_text(encoding="utf-8")
    monitor_df = (REPO_ROOT / "deploy" / "Dockerfile.monitor").read_text(encoding="utf-8")
    crontab_text = (REPO_ROOT / "deploy" / "crontab.batch").read_text(encoding="utf-8")

    # 1. docker-compose.yml resource budgets & secret hygiene
    assert "postgres:16-alpine" in compose_text
    assert "mem_limit: 512m" in compose_text and "cpus: 1.0" in compose_text
    assert "shared_buffers=128MB" in compose_text and "work_mem=8MB" in compose_text and "max_connections=30" in compose_text
    assert "mem_limit: 192m" in compose_text and "cpus: 0.5" in compose_text
    assert "mem_limit: 3g" in compose_text and "cpus: 3.0" in compose_text
    assert 'POLARS_MAX_THREADS: "3"' in compose_text
    assert "BIGB_DUCKDB_MEMORY_LIMIT: 1.5GB" in compose_text
    assert "/config/secrets.env" in compose_text
    # Ensure BIGB_PG_PASSWORD is NEVER interpolated at host compose parse time (must use $$ runtime expansion)
    host_vars = set(re.findall(r"(?<!\$)\$\{([A-Z0-9_]+)", compose_text))
    assert host_vars <= {
        "BIGB_HOME",
        "BIGB_PG_BIND_IP",
        "BIGB_PG_HOST_PORT",
        "BIGB_API_BIND_IP",
        "BIGB_APT_MIRROR",
        "BIGB_PIP_INDEX_URL",
    }, (
        f"Unexpected host-level compose vars: {host_vars}"
    )

    # 2. Dockerfiles
    assert "linux/amd64" in batch_df and "python:3.12-slim" in batch_df
    assert "fonts-noto-cjk" in batch_df and "supercronic" in batch_df and "postgresql-client" in batch_df
    assert "--extra batch --extra ml" in batch_df

    assert "linux/amd64" in monitor_df and "python:3.12-slim" in monitor_df
    assert "--extra monitor" in monitor_df
    assert "--extra batch" not in monitor_df and "--extra ml" not in monitor_df

    # 3. Crontab schedule completeness + flock mutual exclusion & no 18:10 collision
    for expected_cmd in (
        "bigb batch evening",
        "bigb ingest drip-sync",
        "bigb monitor check-health --heartbeat",
        "bigb monitor check-health --deadline",
        "/app/scripts/backup_pg.sh",
    ):
        assert expected_cmd in crontab_text
    assert "flock -n /bigb/logs/.duckdb.lock" in crontab_text
    assert "10 * * * *" not in crontab_text
    assert "${BIGB_HOME:?BIGB_HOME must be set" in compose_text
    assert "/Users/" not in compose_text
    assert (REPO_ROOT / ".dockerignore").exists()
    assert "pg_dump --version" in batch_df and "python:3.12-slim-trixie" in batch_df

    # 4. Backup scripts dry-run + encrypted offsite round-trip verification
    fake_home = tmp_path / "bigb_home"
    (fake_home / "config").mkdir(parents=True)
    (fake_home / "skills" / "demo").mkdir(parents=True)
    (fake_home / "workspace" / "backups" / "pg").mkdir(parents=True)
    secret_marker = "TOP_SECRET_TOKEN_XYZ_987654"
    (fake_home / "config" / "secrets.env").write_text(
        f'BIGB_TUSHARE_TOKEN="{secret_marker}"\nBIGB_BACKUP_PASSPHRASE="test-pass-phrase-2026"\n',
        encoding="utf-8",
    )
    (fake_home / "config" / "settings.toml").write_text("[strategy]\nmax_daily_picks = 5\n", encoding="utf-8")
    (fake_home / "skills" / "demo" / "SKILL.md").write_text("# Demo Skill\n", encoding="utf-8")
    (fake_home / "workspace" / "backups" / "pg" / "20261204.dump").write_bytes(b"PGDMP_DUMMY_PAYLOAD")

    env = {**os.environ, "BIGB_HOME": str(fake_home), "BACKUP_DATE": "20261206"}
    pg_dry = subprocess.run(
        [str(REPO_ROOT / "scripts" / "backup_pg.sh"), "--dry-run"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "DRY-RUN" in pg_dry.stdout and secret_marker not in pg_dry.stdout

    offsite_run = subprocess.run(
        [str(REPO_ROOT / "scripts" / "backup_offsite.sh"), "--verify"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "Done:" in offsite_run.stdout and secret_marker not in offsite_run.stdout
    enc_files = list((fake_home / "workspace" / "backups" / "offsite").glob("bigb_offsite_20261206.tar.gz.*"))
    enc_archive = next(p for p in enc_files if p.suffix in {".enc", ".age"})
    assert (enc_archive.stat().st_mode & 0o777) == 0o600
    assert secret_marker.encode("utf-8") not in enc_archive.read_bytes()
    assert Path(f"{enc_archive}.sha256").exists()
