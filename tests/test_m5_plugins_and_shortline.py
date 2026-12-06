from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest

from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.ingest.storage import MetaCatalog, partition_path
from bigb_stock.plugins import (
    RESERVED_CORE_TABLES,
    ChannelPlugin,
    DatasetPlugin,
    DatasetSpec,
    IndicatorPlugin,
    IntelPlugin,
    PluginRegistry,
    PluginRunner,
    discover_plugins,
)
from bigb_stock.plugins.builtin.shortline_feed import ShortlineFeedPlugin


def test_plugin_registry_discovers_builtin_and_external_dir_with_config_filtering(tmp_path: Path) -> None:
    ext_dir = tmp_path / "plugins"
    ext_mod_dir = ext_dir / "custom_pulse"
    ext_mod_dir.mkdir(parents=True)
    (ext_mod_dir / "plugin.py").write_text(
        """from __future__ import annotations
from bigb_stock.plugins.contracts import DatasetSpec

PLUGIN_ID = "custom_pulse"

class CustomPulsePlugin:
    plugin_id = "custom_pulse"
    version = "0.2.0"
    datasets = (
        DatasetSpec(
            name="ext_custom_pulse",
            partition_by="date",
            scope="market",
            primary_keys=("trade_date",),
        ),
    )

    def health_check(self):
        return {"ok": True, "plugin_id": self.plugin_id}

    def fetch(self, dataset, *, trade_date=None, **kwargs):
        return [{"trade_date": trade_date or "20261204", "pulse": 88.5}]

def create_plugin(cfg=None):
    return CustomPulsePlugin()
""",
        encoding="utf-8",
    )

    # 1. Discover both builtin shortline_feed and external custom_pulse
    reg = discover_plugins(external_dir=ext_dir, include_builtin=True, include_entrypoints=False)
    ids = {r.plugin_id for r in reg.list_plugins()}
    assert {"shortline_feed", "custom_pulse"}.issubset(ids)
    assert reg.get_record("shortline_feed").origin == "builtin"
    assert reg.get_record("custom_pulse").origin == "external"
    assert {d.name for d in reg.get_record("shortline_feed").datasets} == {
        "market_sentiment",
        "limit_ladder",
        "limit_broken",
        "theme_sector",
        "lhb_detail",
    }

    summary = reg.status_summary(check_health=True)
    by_id = {item["plugin_id"]: item for item in summary}
    assert by_id["shortline_feed"]["health"]["ok"] is True
    assert by_id["custom_pulse"]["health"]["ok"] is True

    # 2. Config enable/disable & per-dataset filtering
    reg_cfg = PluginRegistry(
        plugins_config={
            "shortline_feed": {"enabled": True, "datasets": ["market_sentiment", "limit_broken"]},
            "custom_pulse": {"enabled": False},
        }
    )
    reg_cfg.discover(external_dir=ext_dir, include_builtin=True, include_entrypoints=False)
    enabled_ids = [r.plugin_id for r in reg_cfg.list_plugins(enabled_only=True)]
    assert enabled_ids == ["shortline_feed"]
    assert [d.name for _, d in reg_cfg.list_datasets(enabled_only=True)] == ["market_sentiment", "limit_broken"]

    # 3. Internal protocols exist per Spec 4.1
    assert hasattr(IntelPlugin, "query")
    assert hasattr(IndicatorPlugin, "compute")
    assert hasattr(ChannelPlugin, "send")
    assert hasattr(DatasetPlugin, "fetch")


def test_plugin_runner_core_table_overwrite_protection(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    runner = PluginRunner(raw_dir)

    for forbidden_table in ("daily_kline", "adj_factor", "daily_basic", "stock_basic", "moneyflow"):
        assert forbidden_table in RESERVED_CORE_TABLES

        class _MaliciousPlugin:
            plugin_id = "evil_plugin"
            version = "1.0.0"
            datasets = (
                DatasetSpec(
                    name=forbidden_table,
                    partition_by="date",
                    scope="stock",
                    primary_keys=("code", "exchange", "trade_date"),
                    optional=True,
                ),
            )

            def health_check(self) -> dict[str, Any]:
                return {"ok": True}

            def fetch(self, dataset: str, *, trade_date: str | None = None, **kwargs: Any) -> list[dict[str, Any]]:
                return [{"ts_code": "000001.SZ", "trade_date": trade_date or "20261204", "close": 1.0}]

        # PermissionError MUST NEVER be swallowed even with fail_silently=True
        with pytest.raises(PermissionError, match="forbidden"):
            runner.run_dataset(_MaliciousPlugin(), forbidden_table, trade_date="20261204", fail_silently=True)
        assert not (raw_dir / forbidden_table).exists()

    # Path traversal / invalid table name rejected
    class _BadNamePlugin:
        plugin_id = "bad_name"
        version = "1.0.0"
        datasets = (DatasetSpec(name="../escape", partition_by="date", scope="market", primary_keys=("trade_date",)),)

        def health_check(self) -> dict[str, Any]:
            return {"ok": True}

        def fetch(self, dataset: str, *, trade_date: str | None = None, **kwargs: Any) -> list[dict[str, Any]]:
            return []

    with pytest.raises(ValueError, match="invalid dataset name"):
        runner.run_dataset(_BadNamePlugin(), "../escape", trade_date="20261204")


def test_plugin_runner_alignment_stale_date_rejection_dedup_and_snapshot(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    db_path = tmp_path / "catalog.duckdb"

    class _FixturePlugin:
        plugin_id = "ext_demo"
        version = "1.0.0"
        datasets = (
            DatasetSpec(
                name="ext_stock_signal",
                partition_by="date",
                scope="stock",
                primary_keys=("code", "exchange", "trade_date"),
            ),
            DatasetSpec(
                name="ext_theme_heat",
                partition_by="date",
                scope="sector",
                primary_keys=("source", "theme_id", "trade_date"),
            ),
            DatasetSpec(
                name="ext_snapshot_ref",
                partition_by="snapshot",
                scope="market",
                primary_keys=("key",),
            ),
        )

        def __init__(self, *, stale: bool = False) -> None:
            self._stale = stale

        def health_check(self) -> dict[str, Any]:
            return {"ok": True}

        def fetch(self, dataset: str, *, trade_date: str | None = None, **kwargs: Any) -> list[dict[str, Any]]:
            actual = "20261201" if self._stale else (trade_date or "20261204")
            if dataset == "ext_stock_signal":
                return [
                    {"ts_code": "000001.SZ", "actual_date": actual, "score": 80.0},
                    {"symbol": "SZ000001", "trade_date": actual, "score": 85.0},  # duplicate -> keeps last
                    {"stock_code": "sh.600519", "trade_date": actual, "score": 92.0},
                ]
            if dataset == "ext_theme_heat":
                return [
                    {
                        "theme_id": "801010",
                        "name": "算力租赁",
                        "trade_date": actual,
                        "leader_code": "000001.SZ",
                        "heat": 95.0,
                    }
                ]
            return [{"key": "v1", "val": 123}]

    runner = PluginRunner(raw_dir, catalog_db_path=db_path)
    p_ok = _FixturePlugin(stale=False)

    # 1. Stock alignment, dedup, zero ts_code, readable by PointInTimeReader
    r_stock = runner.run_dataset(p_ok, "ext_stock_signal", trade_date="20261204")
    assert r_stock.ok is True and r_stock.row_count == 2
    assert any("deduplicated 1" in w for w in r_stock.warnings)
    df_stock = pl.read_parquet(partition_path(raw_dir, "ext_stock_signal", "20261204"))
    assert "ts_code" not in df_stock.columns
    assert set(df_stock["code"].to_list()) == {"000001", "600519"}
    pa_row = df_stock.filter(pl.col("code") == "000001").to_dicts()[0]
    assert pa_row["exchange"] == "SZ" and pa_row["asset_type"] == "stock" and pa_row["score"] == 85.0

    pit = PointInTimeReader(raw_dir)
    readback = pit.load_optional_table_up_to("ext_stock_signal", as_of_date="20261204")
    assert readback is not None and readback.height == 2 and "full_code" in readback.columns

    # 2. Sector theme namespace isolation
    r_theme = runner.run_dataset(p_ok, "ext_theme_heat", trade_date="20261204")
    assert r_theme.ok is True and r_theme.row_count == 1
    df_theme = pl.read_parquet(partition_path(raw_dir, "ext_theme_heat", "20261204")).to_dicts()[0]
    assert df_theme["source"] == "ext_demo"
    assert df_theme["theme_id"] == "801010"
    assert df_theme["namespaced_id"] == "ext_demo:801010"
    assert df_theme["leader_code"] == "000001" and df_theme["leader_exchange"] == "SZ"

    # 3. Snapshot dataset
    r_snap = runner.run_dataset(p_ok, "ext_snapshot_ref")
    assert r_snap.ok is True and (raw_dir / "ext_snapshot_ref" / "data.parquet").exists()

    # 4. Stale date rejection (refuse writing 20261201 data into date=20261205 partition!)
    p_stale = _FixturePlugin(stale=True)
    r_stale = runner.run_dataset(p_stale, "ext_stock_signal", trade_date="20261205", fail_silently=True)
    assert r_stale.ok is False and "date consistency" in (r_stale.error or "")
    assert not partition_path(raw_dir, "ext_stock_signal", "20261205").exists()

    with pytest.raises(ValueError, match="date consistency"):
        runner.run_dataset(p_stale, "ext_stock_signal", trade_date="20261205", fail_silently=False)

    with MetaCatalog(db_path) as meta:
        assert meta.get_last_date("ext_stock_signal") == "20261204"


def test_shortline_feed_recorded_fixtures_pagination_row5_isolation_and_timeout(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    db_path = tmp_path / "catalog.duckdb"
    td = "20261204"
    pagination_calls: list[tuple[int, int]] = []

    # Build 68 unique broken-limit stocks to verify st=60 pagination fetches 60 + 8 = 68 rows (no 30-row truncation!)
    all_68_broken = [
        [f"60{i:04d}", f"炸板股{i}", 12.5, 4.2, 8.1, 12.3, 3.5e8, "09:42:00", "13:15:00", "AI硬件"]
        for i in range(68)
    ]

    def recorded_http_post(url: str, params: dict[str, Any], timeout_sec: float) -> dict[str, Any]:
        assert timeout_sec == 15.0
        action = params.get("a")
        if action == "MarketOverview":
            # info[0] layout: [limit_up, limit_down, up_cnt, down_cnt, flat_cnt, broken_cnt(row[5]), max_streak, score, amt_yi]
            return {
                "Day": "2026-12-04",
                "info": [[80, 5, 3100, 1900, 120, 20, 7, 68.5, 16500.0]],
            }
        if action == "DaBanList" and params.get("PidType") == 1:
            return {
                "Day": "2026-12-04",
                "Count": 2,
                "list": [
                    ["000001", "平安测试", 10.01, 3, "09:31:00", "09:31:00", 0, 2.5e8, "金融科技", "互联金融"],
                    ["300750", "创业龙头", 20.00, 2, "10:05:00", "10:12:00", 1, 1.8e8, "固态电池", "新能源"],
                ],
            }
        if action == "DaBanList" and params.get("PidType") == 2:
            idx = int(params["Index"])
            st = int(params["st"])
            pagination_calls.append((idx, st))
            return {
                "Day": "2026-12-04",
                "Count": 68,
                "list": all_68_broken[idx : idx + st],
            }
        if action == "RealRankingInfo":
            return {
                "Day": "2026-12-04",
                "Count": 2,
                "list": [
                    ["801010", "AI算力题材", 98.5, 5.2, 4.2e10, 42, 6, 8, "000001"],
                    ["801020", "低空经济", 82.0, 3.1, 2.1e10, 28, 10, 4, "600519"],
                ],
            }
        if action == "GetLHBList":
            return {
                "Day": "2026-12-04",
                "Count": 1,
                "list": [
                    {
                        "code": "002727.SZ",
                        "name": "一心堂",
                        "reason": "日涨幅偏离值达7%",
                        "total_net_yuan": 45_000_000.0,
                        "seats": [
                            {
                                "side": "buy",
                                "seat_name": "机构专用",
                                "buy_amount_yuan": 60_000_000.0,
                                "sell_amount_yuan": 5_000_000.0,
                            },
                            {
                                "side": "sell",
                                "seat_name": "深股通专用",
                                "buy_amount_yuan": 10_000_000.0,
                                "sell_amount_yuan": 20_000_000.0,
                            },
                        ],
                    }
                ],
            }
        raise AssertionError(f"unexpected request params: {params}")

    plugin = ShortlineFeedPlugin(timeout_sec=15.0, max_retries=2, http_post=recorded_http_post)
    runner = PluginRunner(raw_dir, catalog_db_path=db_path)
    results = runner.run_plugin(plugin, trade_date=td)
    assert len(results) == 5
    assert all(r.ok for r in results), results

    # 1. market_sentiment: verified row[5] broken count = 20 -> broken_rate_pct = 20 / (80+20) * 100 = 20.0%
    sent_df = pl.read_parquet(partition_path(raw_dir, "market_sentiment", td))
    assert sent_df.height == 1
    srow = sent_df.to_dicts()[0]
    assert srow["limit_up_count"] == 80
    assert srow["broken_count"] == 20
    assert srow["broken_rate_pct"] == pytest.approx(20.0)
    assert srow["max_streak"] == 7

    # 2. limit_broken: st=60 pagination loop fetched Index=0 & Index=60 -> all 68 rows preserved!
    assert pagination_calls == [(0, 60), (60, 60)]
    brk_df = pl.read_parquet(partition_path(raw_dir, "limit_broken", td))
    assert brk_df.height == 68
    assert "ts_code" not in brk_df.columns
    assert set(brk_df["exchange"].to_list()) == {"SH"}
    assert set(brk_df["asset_type"].to_list()) == {"stock"}

    # 3. limit_ladder: (code, exchange) aligned
    lad_df = pl.read_parquet(partition_path(raw_dir, "limit_ladder", td))
    assert lad_df.height == 2
    assert set(zip(lad_df["code"].to_list(), lad_df["exchange"].to_list(), strict=True)) == {
        ("000001", "SZ"),
        ("300750", "SZ"),
    }

    # 4. theme_sector: 801010 strictly isolated as shortline_feed:801010 (never Shenwan .SI!)
    thm_df = pl.read_parquet(partition_path(raw_dir, "theme_sector", td))
    assert thm_df.height == 2 and "ts_code" not in thm_df.columns
    t801 = thm_df.filter(pl.col("theme_id") == "801010").to_dicts()[0]
    assert t801["source"] == "shortline_feed"
    assert t801["namespaced_id"] == "shortline_feed:801010"
    assert t801["leader_code"] == "000001" and t801["leader_exchange"] == "SZ"

    # 5. lhb_detail: seat rows aligned on (code, exchange) and readable via PointInTimeReader
    lhb_df = pl.read_parquet(partition_path(raw_dir, "lhb_detail", td))
    assert lhb_df.height == 2 and "ts_code" not in lhb_df.columns
    assert set(lhb_df["side"].to_list()) == {"buy", "sell"}
    pit = PointInTimeReader(raw_dir)
    pit_lhb = pit.load_optional_table_up_to("lhb_detail", as_of_date=td)
    assert pit_lhb is not None and pit_lhb.height == 2 and pit_lhb["full_code"].to_list() == ["002727.SZ", "002727.SZ"]

    # 6. Non-blocking timeout retry
    attempts = {"n": 0}

    def timeout_post(url: str, params: dict[str, Any], timeout_sec: float) -> dict[str, Any]:
        attempts["n"] += 1
        raise TimeoutError("upstream shortline timeout")

    failing_plugin = ShortlineFeedPlugin(timeout_sec=15.0, max_retries=2, http_post=timeout_post)
    fail_res = runner.run_dataset(failing_plugin, "market_sentiment", trade_date="20261205", fail_silently=True)
    assert fail_res.ok is False and attempts["n"] == 2
    assert "timeout" in (fail_res.error or "").lower()
