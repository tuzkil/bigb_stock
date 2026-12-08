from __future__ import annotations

import json
from pathlib import Path

import pytest

from bigb_stock.core.calendar import TradingCalendar, export_holidays_json
from bigb_stock.core.config import (
    REDACTED,
    SecretRedactor,
    create_redaction_filter,
    load_app_config,
    load_archetypes_config,
    load_sources_config,
)
from bigb_stock.core.contracts import (
    DailyPick,
    SignalOutcome,
    SignalSnapshot,
    SymbolRef,
    TradePlan,
)
from bigb_stock.core.validators import build_fallback_trade_plan, validate_trade_plan


def test_contract_serialization_and_schema() -> None:
    ref = SymbolRef(code="000001", exchange="SZ", name="平安银行")
    assert ref.full_code == "000001.SZ"
    ref2 = SymbolRef(symbol="000001.SH", asset_type="index")
    assert ref2.code == "000001" and ref2.exchange == "SH"

    snap = SignalSnapshot(
        symbol="002727.SZ",
        signal_date="20261123",
        close=11.64,
        vol_ratio=4.06,
        rps_20=85.0,
    )
    raw = snap.to_json()
    restored = SignalSnapshot.from_json(raw)
    assert restored.symbol == "002727.SZ"
    assert restored.vol_ratio == 4.06
    assert restored.schema_version == "1.0"

    schema = TradePlan.json_schema()
    assert schema["type"] == "object"
    assert "buy_zone_low" in schema["properties"]
    assert "stop_loss_price" in schema["required"]

    out = SignalOutcome(symbol="002727.SZ", signal_date="20261123", ret_5d=6.2, ret_20d=14.5)
    assert SignalOutcome.from_dict(out.to_dict()).ret_20d == 14.5

    pick = DailyPick(
        symbol="002727.SZ",
        signal_date="20261123",
        rank=1,
        score=88.5,
        ranker_name="whitebox",
    )
    assert DailyPick.from_dict(pick.to_dict()).rank == 1


def test_validate_trade_plan_guardrails() -> None:
    anchors = {"close": 10.00, "atr14": 0.40, "ema20": 9.60, "high_20": 10.20, "low_5": 9.40}

    good = TradePlan(
        symbol="002727.SZ",
        signal_date="20261123",
        plan_date="20261124",
        buy_zone_low=9.60,
        buy_zone_high=9.85,
        breakout_price=10.30,
        stop_loss_price=9.15,
        open_min_pct=-3.0,
        open_max_pct=4.5,
    )
    assert validate_trade_plan(good, anchors).valid is True

    # Invalid topology: stop_loss_price > buy_zone_low
    bad_topo = TradePlan(
        symbol="002727.SZ",
        signal_date="20261123",
        plan_date="20261124",
        buy_zone_low=9.60,
        buy_zone_high=9.85,
        breakout_price=10.30,
        stop_loss_price=9.70,
    )
    res_topo = validate_trade_plan(bad_topo, anchors)
    assert res_topo.valid is False
    assert any("topology" in e for e in res_topo.errors)

    # Excessive stop distance (> max(2*4%, 10%) = 10%)
    bad_stop = TradePlan(
        symbol="002727.SZ",
        signal_date="20261123",
        plan_date="20261124",
        buy_zone_low=9.60,
        buy_zone_high=9.85,
        breakout_price=10.30,
        stop_loss_price=7.80,
    )
    res_stop = validate_trade_plan(bad_stop, anchors)
    assert res_stop.valid is False
    assert any("stop distance" in e for e in res_stop.errors)


def test_fallback_plan_always_passes_validator() -> None:
    anchors = {"close": 11.64, "atr14": 0.42, "ema20": 10.91, "high_20": 11.79, "low_5": 10.85}
    fb = build_fallback_trade_plan(
        symbol="002727.SZ",
        name="一心堂",
        signal_date="20261123",
        plan_date="20261124",
        anchors=anchors,
        reason="API超时",
    )
    assert fb.is_fallback is True
    assert fb.status == "fallback"
    assert "[规则兜底]" in fb.summary
    assert validate_trade_plan(fb, anchors).valid is True


def test_config_loaders_secrets_isolation_and_calendar(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = Path(__file__).resolve().parents[1]
    monkeypatch.setenv("BIGB_TUSHARE_TOKEN", "env_override_token_xyz")
    cfg = load_app_config(root / "config" / "settings.example.toml", home=tmp_path)
    assert cfg.tushare_token == "env_override_token_xyz"
    assert cfg.max_daily_picks == 5
    # Secret must not appear in repr()
    assert "env_override_token_xyz" not in repr(cfg)

    # Secrets loaded from secrets.env when env var absent
    monkeypatch.delenv("BIGB_TUSHARE_TOKEN", raising=False)
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "settings.toml").write_text("[strategy]\nmax_daily_picks = 7\n", encoding="utf-8")
    (cfg_dir / "secrets.env").write_text(
        'BIGB_TUSHARE_TOKEN="file_secret_token_987654"\nBIGB_PG_PASSWORD=pg_pass_secret_123\n',
        encoding="utf-8",
    )
    cfg2 = load_app_config(home=tmp_path)
    assert cfg2.tushare_token == "file_secret_token_987654"
    assert cfg2.pg_password == "pg_pass_secret_123"
    assert cfg2.max_daily_picks == 7
    assert "file_secret_token_987654" not in repr(cfg2)

    # SourcesConfig tier & routing
    src = load_sources_config(root / "config" / "sources.example.toml", home=tmp_path)
    assert src.tushare_tier in {"pro", "free"}
    assert src.batch_routing["daily_kline"] == "tushare"
    assert src.batch_routing["hist_st_flags"] == "baostock"
    assert src.realtime_primary == "tencent"
    assert src.realtime_fallback == "sina"

    monkeypatch.setenv("BIGB_TUSHARE_TIER", "free")
    assert load_sources_config(root / "config" / "sources.example.toml", home=tmp_path).tushare_tier == "free"
    monkeypatch.setenv("BIGB_TUSHARE_TIER", "invalid_tier")
    with pytest.raises(ValueError, match="tushare_tier"):
        load_sources_config(root / "config" / "sources.example.toml", home=tmp_path)
    monkeypatch.delenv("BIGB_TUSHARE_TIER", raising=False)

    archs = load_archetypes_config(root / "config" / "stock_archetypes.toml")
    assert "mid_small_elastic" in archs

    # TradingCalendar + atomic holidays.json export
    cal = TradingCalendar(["20261120", "20261123", "20261124", "20261126"])
    assert cal.is_open("2026-11-23") is True
    assert cal.is_open("20261122") is False
    assert cal.prev_trading_day("20261123") == "20261120"
    assert cal.next_trading_day("20261123") == "20261124"
    assert cal.offset_trading_day("20261120", 2) == "20261124"
    assert cal.trading_days_between("20261121", "20261126") == ["20261123", "20261124", "20261126"]

    hol_path = tmp_path / "workspace" / "holidays.json"
    holidays = export_holidays_json(cal, hol_path, start_date="20261120", end_date="20261126")
    assert holidays == ["20261125"]
    assert json.loads(hol_path.read_text(encoding="utf-8")) == ["20261125"]


def test_secret_redactor_and_loguru_filter() -> None:
    redactor = SecretRedactor()
    redactor.register("super_secret_token_abcdef")
    masked = redactor.redact("connecting with super_secret_token_abcdef and Bearer my_jwt_token_123456")
    assert "super_secret_token_abcdef" not in masked
    assert "my_jwt_token_123456" not in masked
    assert REDACTED in masked

    filt = create_redaction_filter(extra_secrets=("extra_api_key_99999",))
    record = {
        "message": "request failed for key=extra_api_key_99999",
        "extra": {"header": "Authorization: Bearer another_secret_987654"},
    }
    assert filt(record) is True
    assert "extra_api_key_99999" not in record["message"]
    assert "another_secret_987654" not in record["extra"]["header"]
