from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path

from bigb_stock.core.config import AppConfig
from bigb_stock.core.contracts import QuoteTick, TradePlan
from bigb_stock.core.notifier import ConsoleChannel, NotificationRouter
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.monitor import is_monitor_active_time
from bigb_stock.monitor.adapters import TradingViewWebhookHandler, parse_eastmoney_quotes
from bigb_stock.monitor.evaluator import PlanEvaluator
from bigb_stock.monitor.runner import MonitorRunner
from bigb_stock.monitor.state import IntradayStateEngine
from bigb_stock.monitor.watch_loader import WatchLoader


def test_eastmoney_parser_and_tv_webhook() -> None:
    payload = {
        "data": {
            "diff": [
                {
                    "f12": "002727",
                    "f13": 0,
                    "f2": 11.40,
                    "f17": 11.50,
                    "f15": 11.62,
                    "f16": 11.30,
                    "f18": 11.64,
                    "f5": 12000,       # lots
                    "f6": 13800000.0,  # yuan -> vwap = 13800000 / 1200000 = 11.50
                    "f10": 1.65,
                }
            ]
        }
    }
    ticks = parse_eastmoney_quotes(payload, ts_iso="2026-11-24T09:45:00+08:00")
    assert len(ticks) == 1
    assert ticks[0].symbol == "002727.SZ"
    assert ticks[0].volume == 1_200_000.0

    wh = TradingViewWebhookHandler(expected_token="tv_sec_99")
    code401, _ = wh.handle_payload({"ticker": "SSE:600519", "token": "wrong"})
    assert code401 == 401
    code200, ev = wh.handle_payload(
        {"ticker": "SSE:600519", "trigger": "DemandZoneTouch", "price": 1500.0},
        auth_header="Bearer tv_sec_99",
    )
    assert code200 == 200
    assert ev.symbol == "600519.SH"


def test_watch_loader_hot_reload_and_evaluator(tmp_path: Path) -> None:
    plans_file = tmp_path / "trade_plans" / "20261124.json"
    manual_file = tmp_path / "manual_watch.json"
    plans_file.parent.mkdir(parents=True, exist_ok=True)

    plan = TradePlan(
        symbol="002727.SZ",
        name="一心堂",
        signal_date="20261123",
        plan_date="20261124",
        open_min_pct=-3.0,
        open_max_pct=4.0,
        buy_zone_low=11.10,
        buy_zone_high=11.40,
        breakout_price=11.90,
        stop_loss_price=10.75,
        min_intraday_vol_ratio=1.2,
        require_above_vwap=True,
    )
    plans_file.write_text(json.dumps({"plans": [plan.to_dict()]}), encoding="utf-8")
    manual_file.write_text(json.dumps({"items": []}), encoding="utf-8")

    loader = WatchLoader(plans_file, manual_file)
    loaded = loader.load("20261124")
    assert list(loaded.keys()) == ["002727.SZ"]

    manual_file.write_text(
        json.dumps(
            {
                "items": [
                    {
                        "symbol": "600519.SH",
                        "name": "贵州茅台",
                        "enabled": True,
                        "buy_zone_low": 1500.0,
                        "buy_zone_high": 1520.0,
                        "breakout_price": 1580.0,
                        "stop_loss_price": 1450.0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    reloaded = loader.load("20261124", force=True)
    assert set(reloaded.keys()) == {"002727.SZ", "600519.SH"}

    state_eng = IntradayStateEngine()
    ev = PlanEvaluator(cooldown_sec=60.0)
    p = reloaded["002727.SZ"]

    t_auc = QuoteTick(
        symbol="002727.SZ",
        timestamp="2026-11-24T09:25:05+08:00",
        last_price=11.55,
        open_price=11.55,
        high_price=11.55,
        low_price=11.55,
        pre_close=11.64,
        volume=100_000,
        amount=1_155_000,
        vol_ratio=1.4,
    )
    st, _ = state_eng.update(t_auc)
    a1 = ev.evaluate_event(p, t_auc, st, now_ts=10.0)
    assert a1 is not None and "竞价通过" in a1.title

    t_buy = QuoteTick(
        symbol="002727.SZ",
        timestamp="2026-11-24T09:42:00+08:00",
        last_price=11.35,
        open_price=11.55,
        high_price=11.55,
        low_price=11.30,
        pre_close=11.64,
        volume=500_000,
        amount=5_660_000,
        vol_ratio=1.6,
    )
    st2, bar = state_eng.update(t_buy)
    assert bar is not None and bar.freq == "1m"
    a2 = ev.evaluate_event(p, t_buy, st2, now_ts=100.0)
    assert a2 is not None and a2.level == "trigger" and "需求区买点" in a2.title

    assert ev.evaluate_event(p, t_buy, st2, now_ts=120.0) is None

    t_stop = QuoteTick(
        symbol="002727.SZ",
        timestamp="2026-11-24T10:15:00+08:00",
        last_price=10.70,
        open_price=11.55,
        high_price=11.55,
        low_price=10.70,
        pre_close=11.64,
        volume=800_000,
        amount=8_800_000,
        vol_ratio=1.8,
    )
    st3, _ = state_eng.update(t_stop)
    a3 = ev.evaluate_event(p, t_stop, st3, now_ts=200.0)
    assert a3 is not None and a3.level == "critical" and p.status == "invalidated"


def test_monitor_async_failover(tmp_path: Path) -> None:
    plans_file = tmp_path / "20261124.json"
    manual_file = tmp_path / "manual.json"
    plan = TradePlan(
        symbol="002727.SZ",
        name="一心堂",
        signal_date="20261123",
        plan_date="20261124",
        buy_zone_low=11.10,
        buy_zone_high=11.40,
        breakout_price=11.90,
        stop_loss_price=10.75,
    )
    plans_file.write_text(json.dumps({"plans": [plan.to_dict()]}), encoding="utf-8")

    class FailingPrimary:
        name = "qmt"

        async def stream(self, symbols_fn):
            raise ConnectionError("NUC offline")
            yield  # pragma: no cover

    class HealthyFallback:
        name = "eastmoney"

        async def stream(self, symbols_fn):
            yield QuoteTick(
                symbol="002727.SZ",
                timestamp="2026-11-24T10:00:00+08:00",
                last_price=11.30,
                open_price=11.40,
                high_price=11.45,
                low_price=11.25,
                pre_close=11.50,
                volume=100_000,
                amount=1_128_000,
                vol_ratio=1.5,
                source="eastmoney",
            )
            raise asyncio.CancelledError()

    con = ConsoleChannel()
    runner = MonitorRunner(
        cfg=AppConfig(workspace_dir=tmp_path),
        watch_loader=WatchLoader(plans_file, manual_file),
        primary_adapter=FailingPrimary(),
        fallback_adapter=HealthyFallback(),
        notifier=NotificationRouter(fallback_console=con),
        enforce_trading_hours=False,
        clock=lambda: datetime(2026, 11, 24, 10, 0, tzinfo=TZ_SHANGHAI),
    )

    async def _run() -> None:
        orig_sleep = asyncio.sleep
        asyncio.sleep = lambda _: orig_sleep(0)  # type: ignore[assignment]
        try:
            await runner.run_forever(max_failures_before_switch=1)
        except asyncio.CancelledError:
            pass
        finally:
            asyncio.sleep = orig_sleep

    asyncio.run(_run())
    titles = [m.title for m in con.sent]
    assert any("行情断流告警" in t for t in titles)
    assert any("需求区买点" in t for t in titles)


def test_monitor_trading_hours_auto_sleep(tmp_path: Path) -> None:
    assert is_monitor_active_time(datetime(2026, 11, 24, 10, 30, tzinfo=TZ_SHANGHAI)) is True
    assert is_monitor_active_time(datetime(2026, 11, 24, 18, 0, tzinfo=TZ_SHANGHAI)) is False
    assert is_monitor_active_time(datetime(2026, 11, 28, 10, 30, tzinfo=TZ_SHANGHAI)) is False
    assert is_monitor_active_time(datetime(2026, 11, 24, 10, 30, tzinfo=TZ_SHANGHAI), holidays={"20261124"}) is False

    called = {"stream": 0}

    class ShouldNotPollAdapter:
        name = "eastmoney"

        async def stream(self, symbols_fn):
            called["stream"] += 1
            yield  # pragma: no cover

    plans_file = tmp_path / "20261124.json"
    manual_file = tmp_path / "manual.json"
    runner = MonitorRunner(
        cfg=AppConfig(workspace_dir=tmp_path),
        watch_loader=WatchLoader(plans_file, manual_file),
        primary_adapter=ShouldNotPollAdapter(),
        enforce_trading_hours=True,
        clock=lambda: datetime(2026, 11, 24, 20, 0, tzinfo=TZ_SHANGHAI),
        idle_sleep_sec=0.0,
    )
    asyncio.run(runner.run_forever(max_cycles=2))
    assert called["stream"] == 0
