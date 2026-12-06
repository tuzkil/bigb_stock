from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path

from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.contracts import QuoteTick, TradePlan
from bigb_stock.core.notifier import ConsoleChannel, NotificationRouter
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.monitor.runner import MonitorRunner
from bigb_stock.monitor.watch_loader import WatchLoader


def _write_plan_file(plans_dir: Path, plan_date: str, plans: list[TradePlan]) -> Path:
    plans_dir.mkdir(parents=True, exist_ok=True)
    p = plans_dir / f"{plan_date}.json"
    p.write_text(json.dumps({"plans": [pl.to_dict() for pl in plans]}, ensure_ascii=False), encoding="utf-8")
    return p


def test_monitor_runner_switches_trade_plans_across_midnight(tmp_path: Path) -> None:
    """Verify MonitorRunner switches from Day 1 trade_plans/YYYYMMDD.json to Day 2 across midnight
    and resets IntradayStateEngine + PlanEvaluator so Day 2 triggers cleanly without stale state."""
    plans_dir = tmp_path / "trade_plans"
    manual_file = tmp_path / "manual_watch.json"
    manual_file.write_text(json.dumps({"items": []}), encoding="utf-8")

    # Day 1 (Thursday 2026-12-03): 002727.SZ + 000001.SZ (buy zone 10.00-10.20)
    _write_plan_file(
        plans_dir,
        "20261203",
        [
            TradePlan(
                symbol="002727.SZ",
                name="一心堂",
                signal_date="20261202",
                plan_date="20261203",
                buy_zone_low=11.00,
                buy_zone_high=11.30,
                breakout_price=11.80,
                stop_loss_price=10.50,
                min_intraday_vol_ratio=1.2,
                require_above_vwap=True,
            ),
            TradePlan(
                symbol="000001.SZ",
                name="平安银行",
                signal_date="20261202",
                plan_date="20261203",
                buy_zone_low=10.00,
                buy_zone_high=10.20,
                breakout_price=10.80,
                stop_loss_price=9.50,
                min_intraday_vol_ratio=1.2,
                require_above_vwap=True,
            ),
        ],
    )
    # Day 2 (Friday 2026-12-04): 600519.SH replaces 002727.SZ; 000001.SZ moves to updated buy zone 10.50-10.70
    _write_plan_file(
        plans_dir,
        "20261204",
        [
            TradePlan(
                symbol="600519.SH",
                name="贵州茅台",
                signal_date="20261203",
                plan_date="20261204",
                buy_zone_low=1500.0,
                buy_zone_high=1520.0,
                breakout_price=1580.0,
                stop_loss_price=1450.0,
                min_intraday_vol_ratio=1.2,
                require_above_vwap=True,
            ),
            TradePlan(
                symbol="000001.SZ",
                name="平安银行",
                signal_date="20261203",
                plan_date="20261204",
                buy_zone_low=10.50,
                buy_zone_high=10.70,
                breakout_price=11.20,
                stop_loss_price=10.10,
                min_intraday_vol_ratio=1.2,
                require_above_vwap=True,
            ),
        ],
    )

    # Simulated clock: Day 1 active -> Day 1 evening sleep -> Day 2 morning active
    now_holder = {"dt": datetime(2026, 12, 3, 14, 55, tzinfo=TZ_SHANGHAI)}
    seen_symbol_sets: list[set[str]] = []
    stream_calls = {"n": 0}

    class CrossMidnightAdapter:
        name = "mock_feed"

        async def stream(self, symbols_fn):
            stream_calls["n"] += 1
            seen_symbol_sets.append(set(symbols_fn()))
            if stream_calls["n"] == 1:
                # Day 1 tick triggers buy-zone alert on 000001.SZ and 002727.SZ
                yield QuoteTick(
                    symbol="000001.SZ",
                    timestamp="2026-12-03T14:55:10+08:00",
                    last_price=10.15,
                    open_price=10.10,
                    high_price=10.20,
                    low_price=10.05,
                    pre_close=10.10,
                    volume=100_000,
                    amount=1_012_000,  # vwap 10.12 <= 10.15
                    vol_ratio=1.5,
                )
                # Advance clock past market close so loop exits stream and enters overnight sleep
                now_holder["dt"] = datetime(2026, 12, 3, 23, 59, tzinfo=TZ_SHANGHAI)
                yield QuoteTick(
                    symbol="002727.SZ",
                    timestamp="2026-12-03T14:59:55+08:00",
                    last_price=11.20,
                    open_price=11.15,
                    high_price=11.25,
                    low_price=11.10,
                    pre_close=11.20,
                    volume=100_000,
                    amount=1_118_000,
                    vol_ratio=1.5,
                )
            else:
                # Day 2 active session after midnight rollover!
                # Confirm 600519.SH (Day 2 only) and 000001.SZ (updated Day 2 levels) both trigger
                yield QuoteTick(
                    symbol="600519.SH",
                    timestamp="2026-12-04T09:35:00+08:00",
                    last_price=1510.0,
                    open_price=1505.0,
                    high_price=1515.0,
                    low_price=1502.0,
                    pre_close=1500.0,
                    volume=10_000,
                    amount=15_080_000,  # vwap 1508 <= 1510
                    vol_ratio=1.6,
                )
                yield QuoteTick(
                    symbol="000001.SZ",
                    timestamp="2026-12-04T09:36:00+08:00",
                    last_price=10.60,
                    open_price=10.55,
                    high_price=10.65,
                    low_price=10.50,
                    pre_close=10.50,
                    volume=100_000,
                    amount=1_058_000,  # vwap 10.58 <= 10.60
                    vol_ratio=1.6,
                )
                # Stale Day 1 symbol 002727.SZ must NOT trigger anything on Day 2
                yield QuoteTick(
                    symbol="002727.SZ",
                    timestamp="2026-12-04T09:37:00+08:00",
                    last_price=11.20,
                    open_price=11.15,
                    high_price=11.25,
                    low_price=11.10,
                    pre_close=11.20,
                    volume=100_000,
                    amount=1_118_000,
                    vol_ratio=1.6,
                )
                raise asyncio.CancelledError()

    con = ConsoleChannel()
    cfg = AppConfig(workspace_dir=tmp_path, alert_cooldown_sec=3600.0)
    # Build via from_configs on Day 1 so dynamic plans_dir mode is exercised end-to-end
    runner = MonitorRunner.from_configs(
        cfg=cfg,
        src_cfg=SourcesConfig(),
        notifier=NotificationRouter(fallback_console=con),
        clock=lambda: now_holder["dt"],
    )
    runner.primary = CrossMidnightAdapter()
    runner.fallback = None
    runner.idle_sleep_sec = 0.0

    orig_sleep = asyncio.sleep

    async def _advance_past_midnight(_sec: float) -> None:
        # When runner sleeps overnight on 2026-12-03 23:59, jump clock past midnight to 2026-12-04 09:35
        if now_holder["dt"].date().day == 3:
            now_holder["dt"] = datetime(2026, 12, 4, 9, 35, tzinfo=TZ_SHANGHAI)
        await orig_sleep(0)

    async def _run() -> None:
        asyncio.sleep = _advance_past_midnight  # type: ignore[assignment]
        try:
            await runner.run_forever(max_cycles=5)
        except asyncio.CancelledError:
            pass
        finally:
            asyncio.sleep = orig_sleep

    asyncio.run(_run())

    # Day 1 loaded 20261203.json; Day 2 switched to 20261204.json
    assert seen_symbol_sets == [{"002727.SZ", "000001.SZ"}, {"600519.SH", "000001.SZ"}]
    assert runner.watch_loader.plans_path == plans_dir / "20261204.json"
    assert runner._current_plan_date == "20261204"

    # Alerts: Day 1 triggered 000001.SZ; Day 2 triggered 600519.SH AND 000001.SZ (cooldown was reset!)
    # Day 2 MUST NOT trigger stale 002727.SZ!
    triggered_syms = [m.symbol for m in con.sent if m.level == "trigger"]
    assert triggered_syms == ["000001.SZ", "600519.SH", "000001.SZ"]


def test_monitor_midstream_midnight_rollover_and_explicit_dated_path(tmp_path: Path) -> None:
    """Even when WatchLoader is initialized with an explicit dated file (20261203.json)
    and the stream never disconnects across midnight, MonitorRunner must switch to 20261204.json."""
    plans_dir = tmp_path / "trade_plans"
    manual_file = tmp_path / "manual_watch.json"

    p1 = _write_plan_file(
        plans_dir,
        "20261203",
        [
            TradePlan(
                symbol="002727.SZ",
                name="一心堂",
                signal_date="20261202",
                plan_date="20261203",
                buy_zone_low=11.00,
                buy_zone_high=11.30,
                breakout_price=11.80,
                stop_loss_price=10.50,
            )
        ],
    )
    _write_plan_file(
        plans_dir,
        "20261204",
        [
            TradePlan(
                symbol="300750.SZ",
                name="宁德时代",
                signal_date="20261203",
                plan_date="20261204",
                buy_zone_low=240.0,
                buy_zone_high=245.0,
                breakout_price=260.0,
                stop_loss_price=228.0,
            )
        ],
    )

    now_holder = {"dt": datetime(2026, 12, 3, 23, 59, 50, tzinfo=TZ_SHANGHAI)}

    class ContinuousStreamAdapter:
        name = "continuous"

        async def stream(self, symbols_fn):
            assert set(symbols_fn()) == {"002727.SZ"}
            yield QuoteTick(
                symbol="002727.SZ",
                timestamp="2026-12-03T23:59:55+08:00",
                last_price=11.20,
                open_price=11.15,
                high_price=11.25,
                low_price=11.10,
                pre_close=11.20,
                volume=100_000,
                amount=1_115_000,
                vol_ratio=1.5,
            )
            # Roll clock across midnight inside the same stream!
            now_holder["dt"] = datetime(2026, 12, 4, 0, 0, 5, tzinfo=TZ_SHANGHAI)
            yield QuoteTick(
                symbol="300750.SZ",
                timestamp="2026-12-04T00:00:05+08:00",
                last_price=242.0,
                open_price=241.0,
                high_price=243.0,
                low_price=240.0,
                pre_close=240.0,
                volume=50_000,
                amount=12_080_000,
                vol_ratio=1.5,
            )
            assert set(symbols_fn()) == {"300750.SZ"}
            raise asyncio.CancelledError()

    con = ConsoleChannel()
    loader = WatchLoader(plans_path=p1, manual_watch_path=manual_file)
    runner = MonitorRunner(
        cfg=AppConfig(workspace_dir=tmp_path),
        watch_loader=loader,
        primary_adapter=ContinuousStreamAdapter(),
        notifier=NotificationRouter(fallback_console=con),
        enforce_trading_hours=False,
        clock=lambda: now_holder["dt"],
    )

    try:
        asyncio.run(runner.run_forever(max_cycles=2))
    except asyncio.CancelledError:
        pass

    assert loader.plans_path == plans_dir / "20261204.json"
    triggered_syms = [m.symbol for m in con.sent if m.level == "trigger"]
    assert triggered_syms == ["002727.SZ", "300750.SZ"]
