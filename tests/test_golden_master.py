from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from bigb_stock.cli import cli

BIGB_HOME = Path(os.getenv("BIGB_HOME") or (Path.home() / "bigb_stock"))
RAW_DIR = BIGB_HOME / "data" / "raw"
BASELINE_DIR = BIGB_HOME / "workspace" / "golden_baseline"
DATES_PATH = BASELINE_DIR / "dates.json"


def _has_golden_baseline() -> bool:
    try:
        return RAW_DIR.exists() and DATES_PATH.exists()
    except PermissionError:
        return False


def _load_dates() -> list[str]:
    if not _has_golden_baseline():
        return []
    return list(json.loads(DATES_PATH.read_text(encoding="utf-8")))


GOLDEN_DATES = _load_dates()

pytestmark = pytest.mark.skipif(
    not _has_golden_baseline(),
    reason="Local migrated data lake or golden_baseline not accessible",
)


def _assert_pick_matches_legacy(new_pick: dict[str, Any], legacy_pick: dict[str, Any], ctx: str) -> None:
    assert "ts_code" not in new_pick, f"{ctx}: new pick must not emit legacy 'ts_code'"
    assert "code" in new_pick and "exchange" in new_pick and "full_code" in new_pick, (
        f"{ctx}: new pick missing code/exchange/full_code"
    )
    assert f"{new_pick['code']}.{new_pick['exchange']}" == new_pick["full_code"], (
        f"{ctx}: inconsistent code/exchange/full_code: {new_pick}"
    )
    assert new_pick["full_code"] == legacy_pick["ts_code"], (
        f"{ctx}: symbol mismatch new={new_pick['full_code']} vs legacy={legacy_pick['ts_code']}"
    )

    new_rest = {k: v for k, v in new_pick.items() if k not in {"code", "exchange", "full_code"}}
    legacy_rest = {k: v for k, v in legacy_pick.items() if k != "ts_code"}
    assert set(new_rest.keys()) == set(legacy_rest.keys()), (
        f"{ctx}: key set mismatch new={sorted(new_rest)} vs legacy={sorted(legacy_rest)}"
    )
    for key in sorted(legacy_rest.keys()):
        assert new_rest[key] == legacy_rest[key], (
            f"{ctx} [{new_pick['full_code']}] field '{key}' mismatch: "
            f"new={new_rest[key]!r} vs legacy={legacy_rest[key]!r}"
        )


def test_golden_baseline_has_20_dates() -> None:
    assert len(GOLDEN_DATES) == 20
    assert "20261130" in GOLDEN_DATES
    assert "20261204" in GOLDEN_DATES


@pytest.mark.parametrize("trade_date", GOLDEN_DATES)
def test_golden_master_dual_v2(trade_date: str, tmp_path: Path) -> None:
    legacy = json.loads((BASELINE_DIR / "dual_v2" / f"{trade_date}.json").read_text(encoding="utf-8"))
    out_file = tmp_path / f"dual_v2_{trade_date}.json"

    runner = CliRunner()
    res = runner.invoke(
        cli,
        ["--home", str(BIGB_HOME), "signal", "dual-v2", "--date", trade_date, "--json-out", str(out_file)],
    )
    assert res.exit_code == 0, f"CLI failed on dual-v2 {trade_date}: {res.output}"
    assert out_file.exists()
    actual = json.loads(out_file.read_text(encoding="utf-8"))
    assert json.loads(res.output) == actual

    for top_key in ("strategy_version", "exit_mode", "trade_date", "market_regime", "counts", "params"):
        assert actual[top_key] == legacy[top_key], (
            f"dual-v2 {trade_date} '{top_key}' mismatch: new={actual[top_key]!r} vs legacy={legacy[top_key]!r}"
        )

    assert len(actual["picks"]) == len(legacy["picks"]), (
        f"dual-v2 {trade_date} pick count mismatch: {len(actual['picks'])} vs {len(legacy['picks'])}"
    )
    for idx, (new_p, leg_p) in enumerate(zip(actual["picks"], legacy["picks"], strict=True), start=1):
        _assert_pick_matches_legacy(new_p, leg_p, f"dual-v2 {trade_date} pick#{idx}")


@pytest.mark.parametrize("trade_date", GOLDEN_DATES)
def test_golden_master_vpa_monthly(trade_date: str, tmp_path: Path) -> None:
    legacy = json.loads((BASELINE_DIR / "vpa_monthly" / f"{trade_date}.json").read_text(encoding="utf-8"))
    out_file = tmp_path / f"vpa_monthly_{trade_date}.json"

    runner = CliRunner()
    res = runner.invoke(
        cli,
        [
            "--home",
            str(BIGB_HOME),
            "signal",
            "vpa-monthly",
            "--date",
            trade_date,
            "--output",
            "json",
            "--json-out",
            str(out_file),
        ],
    )
    assert res.exit_code == 0, f"CLI failed on vpa-monthly {trade_date}: {res.output}"
    assert out_file.exists()
    actual = json.loads(out_file.read_text(encoding="utf-8"))
    assert json.loads(res.output) == actual

    for top_key in (
        "requested_date",
        "signal_date",
        "mode",
        "macro_regime",
        "dual_mode_status",
        "active_execution",
        "params",
    ):
        assert actual[top_key] == legacy[top_key], (
            f"vpa-monthly {trade_date} '{top_key}' mismatch: new={actual[top_key]!r} vs legacy={legacy[top_key]!r}"
        )

    for bucket in ("picks", "backups", "watchlist"):
        assert len(actual[bucket]) == len(legacy[bucket]), (
            f"vpa-monthly {trade_date} {bucket} count mismatch: {len(actual[bucket])} vs {len(legacy[bucket])}"
        )
        for idx, (new_item, leg_item) in enumerate(zip(actual[bucket], legacy[bucket], strict=True), start=1):
            _assert_pick_matches_legacy(new_item, leg_item, f"vpa-monthly {trade_date} {bucket}#{idx}")
