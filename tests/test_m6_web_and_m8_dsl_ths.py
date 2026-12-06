from __future__ import annotations

import json
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from bigb_stock.api.app import create_app
from bigb_stock.api.auth import AuthManager
from bigb_stock.core.config import AppConfig, SourcesConfig, WebConfig
from bigb_stock.core.notifier import ConsoleChannel, NotificationRouter
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.indicators.alert_scheduler import (
    BarCloseAlertScheduler,
    is_bar_close_time,
    list_bar_close_times,
)
from bigb_stock.indicators.builtin import IndicatorInstance, compute_indicators
from bigb_stock.indicators.dsl import (
    MAX_FORMULA_CHARS,
    MAX_NESTING_DEPTH,
    MAX_STATEMENTS,
    DSLError,
    DSLSecurityError,
    DSLSyntaxError,
    evaluate_dsl,
    parse_dsl,
    translate_formula_to_dsl,
)
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic
from bigb_stock.markets import TZ_SHANGHAI
from bigb_stock.plugins.builtin.ths_watchlist import (
    ThsCloudClient,
    ThsWatchlistSyncService,
    decrypt_cookie,
    encrypt_cookie,
    run_ths_poc,
)
from bigb_stock.review.llm_client import (
    DualSlotLLMRouter,
    LLMResponse,
    LLMSlotConfig,
    LLMUsage,
    ModelInfo,
)
from bigb_stock.storage_pg.repo import InMemoryRepository, StockDimRecord

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_oscillating_bars(n: int = 45) -> list[dict[str, Any]]:
    """Deterministic bars with a clear pullback then breakout crossover on the final bar."""
    start = datetime(2026, 10, 1)
    bars: list[dict[str, Any]] = []
    # 0..24 gentle rise, 25..39 mild pullback, 40..44 sharp rebound triggering CROSS(MA5, MA10)
    closes: list[float] = []
    for i in range(n):
        if i < 25:
            closes.append(10.0 + i * 0.15)
        elif i < 40:
            closes.append(13.6 - (i - 25) * 0.14)
        else:
            closes.append(11.6 + (i - 39) * 0.65)

    for i, c in enumerate(closes):
        td = (start + timedelta(days=i)).strftime("%Y%m%d")
        pc = closes[i - 1] if i > 0 else c
        o = round((pc + c) / 2.0, 4)
        h = round(max(o, c) + 0.15, 4)
        lo = round(min(o, c) - 0.12, 4)
        bars.append(
            {
                "trade_date": td,
                "open": o,
                "high": h,
                "low": lo,
                "close": round(c, 4),
                "pre_close": round(pc, 4),
                "vol": 20_000.0 + i * 150.0,
                "amount_yuan": (20_000.0 + i * 150.0) * 100.0 * c,
                "amplitude_pct": round((h - lo) / pc * 100.0, 4),
                "turnover_rate": 2.2,
                "turnover_rate_f": 4.8,
            }
        )
    return bars


def _seed_bars_parquet(raw_dir: Path, bars: list[dict[str, Any]]) -> None:
    for b in bars:
        td = b["trade_date"]
        write_parquet_atomic(
            partition_path(raw_dir, "daily_kline", td),
            [{"code": "000001", "exchange": "SZ", "asset_type": "stock", **b}],
        )
        write_parquet_atomic(
            partition_path(raw_dir, "adj_factor", td),
            [{"code": "000001", "exchange": "SZ", "asset_type": "stock", "trade_date": td, "adj_factor": 1.0}],
        )
        write_parquet_atomic(
            partition_path(raw_dir, "daily_basic", td),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": td,
                    "turnover_rate": b["turnover_rate"],
                    "turnover_rate_f": b["turnover_rate_f"],
                    "float_share": 10_000.0,
                    "free_share": 5_000.0,
                }
            ],
        )


def test_dsl_math_accuracy_all_functions_and_llm_translation() -> None:
    bars = _make_oscillating_bars(45)

    formula = """
    // Full multi-function formula verifying all whitelisted primitives
    UP, MID, LO := BOLL(C, 20, 2.0);
    MA5 := MA(C, 5);
    MA10 := MA(C, 10);
    MA20 := MA(C, 20);
    EMA20 := EMA(C, 20);
    WMA := SMA(C, 6, 2);
    PREV_C := REF(C, 1);
    H10 := HHV(H, 10);
    L10 := LLV(L, 10);
    SD20 := STD(C, 20);
    A14 := ATR(14);
    R14 := RSI(C, 14);
    DIF, DEA, HIST := MACD(C, 12, 26, 9);
    XUP := CROSS(MA5, MA10);
    XDN := CROSS(MA10, MA5);
    CNT := COUNT(C > EMA20, 5);
    BL := BARSLAST(XUP);
    SPREAD := ABS(H - L);
    HI_BAND := MAX(UP, H10);
    LO_BAND := MIN(LO, L10);
    TAG := IF(C > MID AND TRF > 1.0 AND AMP > 0, 1, 0);
    PLOT(UP, "BOLL_UP", color="#ff9800", pane="main");
    PLOT(MID, "BOLL_MID", color="#2962ff", pane="main");
    PLOT(LO, "BOLL_LO", color="#ff9800", pane="main");
    PLOT(EMA20, "EMA20", color="#e040fb", pane="main");
    PLOT(A14, "ATR14", color="#26c6da", pane="sub");
    PLOT(R14, "RSI14", color="#ffd54f", pane="sub");
    PLOT(HIST, "MACD_HIST", color="#ef5350", pane="sub", kind="histogram");
    PLOT(TAG, "TAG", pane="sub");
    SIGNAL(XUP, "BUY", label="金叉买点");
    SIGNAL(XDN, "SELL", label="死叉卖点");
    """
    dsl_res = evaluate_dsl(formula, bars)
    assert dsl_res["count"] == len(bars)
    assert len(dsl_res["overlays"]) == 4 and len(dsl_res["panes"]) == 4
    assert any(s["direction"] == "BUY" and s["label"] == "金叉买点" for s in dsl_res["signals"])
    assert any(s["direction"] == "SELL" and s["label"] == "死叉卖点" for s in dsl_res["signals"])

    # Exact parity against builtin compute_indicators for BOLL(20, 2.0), EMA(20), ATR(14)
    builtin_res = compute_indicators(
        bars,
        [
            IndicatorInstance("b2", "BOLL", {"length": 20, "mult": 2.0}),
            IndicatorInstance("e20", "EMA", {"length": 20}),
            IndicatorInstance("a14", "ATR", {"length": 14}),
        ],
    )
    ov_dsl = {o["label"]: o["latest"][o["label"]] for o in dsl_res["overlays"]}
    pn_dsl = {p["label"]: p["latest"][p["label"]] for p in dsl_res["panes"]}
    b2_ref = builtin_res["overlays"][0]["latest"]
    e20_ref = builtin_res["overlays"][1]["latest"]["ema"]
    a14_ref = builtin_res["panes"][0]["latest"]["atr"]

    assert ov_dsl["BOLL_UP"] == pytest.approx(b2_ref["upper"], abs=1e-3)
    assert ov_dsl["BOLL_MID"] == pytest.approx(b2_ref["mid"], abs=1e-3)
    assert ov_dsl["BOLL_LO"] == pytest.approx(b2_ref["lower"], abs=1e-3)
    assert ov_dsl["EMA20"] == pytest.approx(e20_ref, abs=1e-3)
    assert pn_dsl["ATR14"] == pytest.approx(a14_ref, abs=1e-3)
    assert 0.0 <= pn_dsl["RSI14"] <= 100.0
    assert pn_dsl["TAG"] == 1.0

    # Test translate_formula_to_dsl against a REAL DualSlotLLMRouter instance (regression for #55/#56)
    class _MockSlot:
        def __init__(self, out_text: str) -> None:
            self.config = LLMSlotConfig(provider="openai", model="gpt-4.1", api_key="k")
            self._out_text = out_text
            self.last_system_prompt: str | None = None

        def generate(self, messages: Any, *, system_prompt: str | None = None, **kwargs: Any) -> LLMResponse:
            self.last_system_prompt = system_prompt
            return LLMResponse(text=self._out_text, usage=LLMUsage(20, 10, 30), provider="openai", model="gpt-4.1")

        def list_models(self) -> list[ModelInfo]:
            return []

    good_slot = _MockSlot('```dsl\nF := EMA(C, 5);\nS := EMA(C, 20);\nPLOT(F, "EMA5", pane="main");\nSIGNAL(CROSS(F, S), "BUY", label="金叉");\n```')
    good_tr = translate_formula_to_dsl("ta.crossover(ta.ema(close,5), ta.ema(close,20))", DualSlotLLMRouter(chat_llm=good_slot), source_lang="pine")
    assert good_tr["valid"] is True and good_tr["error"] is None
    assert good_slot.last_system_prompt is not None and "受限公式 DSL" in good_slot.last_system_prompt

    evil_slot = _MockSlot('X := __import__("os").system("whoami");')
    evil_tr = translate_formula_to_dsl("bad", DualSlotLLMRouter(chat_llm=evil_slot))
    assert evil_tr["valid"] is False and evil_tr["error"] is not None


def test_dsl_security_zero_eval_exec_ast_and_attack_rejections() -> None:
    # 1. Static source check: ZERO eval(), ZERO exec(), ZERO Python ast import in dsl.py!
    dsl_src = (REPO_ROOT / "src" / "bigb_stock" / "indicators" / "dsl.py").read_text(encoding="utf-8")
    assert "eval(" not in dsl_src
    assert "exec(" not in dsl_src
    assert "import ast" not in dsl_src and "from ast " not in dsl_src

    # 2. Security attack payloads MUST all be rejected by DSLSecurityError / DSLSyntaxError!
    attacks = [
        "__import__('os')",
        "X := __import__('os');",
        "X := open('/etc/passwd');",
        "X := os.system('id');",
        "X := C.__class__;",
        "X := C.close;",
        "X := C[0];",
        "X := eval('1+1');",
        "X := exec('a=1');",
        "X := getattr(C, 'x');",
        "X := globals();",
        "C := 123;",
        "MA := 5;",
        "X := UNKNOWN_IDENT + 1;",
        "X := 1; " * (MAX_STATEMENTS + 2),
        "X := " + ("(" * (MAX_NESTING_DEPTH + 3)) + "C" + (")" * (MAX_NESTING_DEPTH + 3)) + ";",
        "X := C; " + (" " * MAX_FORMULA_CHARS),
    ]
    for payload in attacks:
        with pytest.raises((DSLSecurityError, DSLSyntaxError)):
            parse_dsl(payload)

    # Window period overflow rejected at evaluation time
    with pytest.raises(DSLError):
        evaluate_dsl("X := MA(C, 99999);", _make_oscillating_bars(10))


def test_bar_close_alert_scheduler_exact_8m_schedule_lunch_skip_dedup_and_history() -> None:
    # 1. Verify exact 8m A-share bar-close schedule (30 bars/day, skipping lunch 11:31-12:59)
    closes_8m = list_bar_close_times(8)
    assert len(closes_8m) == 30
    assert closes_8m[0] == "09:38"
    assert closes_8m[14] == "11:30"
    assert closes_8m[15] == "13:08"
    assert closes_8m[-1] == "15:00"
    assert all(not ("11:31" <= t <= "13:00") for t in closes_8m)

    # Non-close, lunch, off-hours, weekend, holiday return None
    assert is_bar_close_time(datetime(2026, 12, 4, 9, 37, tzinfo=TZ_SHANGHAI), 8) is None
    assert is_bar_close_time(datetime(2026, 12, 4, 9, 38, tzinfo=TZ_SHANGHAI), 8) == "2026-12-04 09:38"
    assert is_bar_close_time(datetime(2026, 12, 4, 11, 30, tzinfo=TZ_SHANGHAI), 8) == "2026-12-04 11:30"
    assert is_bar_close_time(datetime(2026, 12, 4, 12, 0, tzinfo=TZ_SHANGHAI), 8) is None
    assert is_bar_close_time(datetime(2026, 12, 4, 13, 0, tzinfo=TZ_SHANGHAI), 8) is None
    assert is_bar_close_time(datetime(2026, 12, 4, 13, 8, tzinfo=TZ_SHANGHAI), 8) == "2026-12-04 13:08"
    assert is_bar_close_time(datetime(2026, 12, 4, 15, 0, tzinfo=TZ_SHANGHAI), 8) == "2026-12-04 15:00"
    assert is_bar_close_time(datetime(2026, 12, 4, 15, 8, tzinfo=TZ_SHANGHAI), 8) is None
    assert is_bar_close_time(datetime(2026, 12, 5, 9, 38, tzinfo=TZ_SHANGHAI), 8) is None  # Saturday
    assert is_bar_close_time(datetime(2026, 12, 4, 9, 38, tzinfo=TZ_SHANGHAI), 8, holidays={"20261204"}) is None

    # 2. BarCloseAlertScheduler end-to-end: fires ONLY on close, deduplicates, persists alert_history & notifies
    repo = InMemoryRepository()
    repo.upsert_stocks_dim([StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main")])
    repo.upsert_watch_item({"code": "000001", "exchange": "SZ", "enabled": True})
    repo.upsert_indicator(
        {
            "name": "breakout_8m",
            "display_mode": "overlay",
            "formula": 'COND := C > REF(C, 1); SIGNAL(COND, "BUY", label="8m收阳");',
            "alert_enabled": True,
            "alert_timeframe": "8m",
        }
    )

    sample_bars = [
        {"datetime": "2026-12-04 09:30", "trade_date": "20261204", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0},
        {"datetime": "2026-12-04 09:38", "trade_date": "20261204", "open": 10.0, "high": 10.3, "low": 10.0, "close": 10.25},
    ]
    console = ConsoleChannel()
    scheduler = BarCloseAlertScheduler(
        repo,
        lambda **kwargs: {"bars": sample_bars},
        notifier=NotificationRouter(fallback_console=console),
    )

    # Non-close minute -> 0 alerts
    assert scheduler.evaluate_tick(datetime(2026, 12, 4, 9, 37, tzinfo=TZ_SHANGHAI)) == []
    # Lunch break -> 0 alerts
    assert scheduler.evaluate_tick(datetime(2026, 12, 4, 12, 0, tzinfo=TZ_SHANGHAI)) == []

    # Exact 09:38 close -> fires 1 alert, records to alert_history, dispatches notification
    fired1 = scheduler.evaluate_tick(datetime(2026, 12, 4, 9, 38, tzinfo=TZ_SHANGHAI))
    assert len(fired1) == 1 and fired1[0]["direction"] == "BUY" and fired1[0]["bar_close_time"] == "2026-12-04 09:38"
    assert len(repo.list_alert_history(code="000001", exchange="SZ", trade_date="20261204")) == 1
    assert len(console.sent) == 1

    # Duplicate tick at same 09:38 bar close -> cooldown dedup suppresses repeat!
    assert scheduler.evaluate_tick(datetime(2026, 12, 4, 9, 38, tzinfo=TZ_SHANGHAI)) == []

    # Next 09:46 bar close -> fires cleanly
    fired2 = scheduler.evaluate_tick(datetime(2026, 12, 4, 9, 46, tzinfo=TZ_SHANGHAI))
    assert len(fired2) == 1 and len(repo.list_alert_history(trade_date="20261204")) == 2

    scheduler.reset_daily()
    assert len(scheduler.evaluate_tick(datetime(2026, 12, 4, 9, 38, tzinfo=TZ_SHANGHAI))) == 1


def test_ths_watchlist_sync_fernet_soft_disable_preserves_notes_and_expiry_alert(tmp_path: Path) -> None:
    enc_key = "bigb-m8-ths-encryption-key-2026"
    raw_cookie = "v=SECRET_THS_COOKIE_TOKEN_XYZ_9988; userid=42"

    # 1. Fernet encryption round-trip
    cipher = encrypt_cookie(raw_cookie, enc_key)
    assert raw_cookie not in cipher
    assert decrypt_cookie(cipher, enc_key) == raw_cookie

    repo = InMemoryRepository()
    repo.upsert_stocks_dim(
        [
            StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main"),
            StockDimRecord(code="600519", exchange="SH", name="贵州茅台", area="贵州", industry="白酒", board="main"),
            StockDimRecord(code="300750", exchange="SZ", name="宁德时代", area="福建", industry="电池", board="chinext"),
        ]
    )
    # Pre-existing manual item that THS sync must NEVER touch
    repo.upsert_watch_item(
        {"code": "300750", "exchange": "SZ", "source": "manual", "group_name": "manual_core", "user_note": "人工精选"}
    )

    remote_state: dict[str, Any] = {
        "mode": "ok",
        "stocks": [
            {"code": "000001", "name": "平安银行", "group_name": "同花顺龙头"},
            {"code": "600519", "name": "贵州茅台", "group_name": "同花顺龙头"},
            {"code": "600999", "name": "未知股票"},  # not in stocks_dim -> skipped cleanly
        ],
    }

    def ths_http_handler(req: httpx.Request) -> httpx.Response:
        if remote_state["mode"] == "expired":
            return httpx.Response(401, json={"errorcode": 401, "errormsg": "未登录"})
        return httpx.Response(200, json={"errorcode": 0, "result": remote_state["stocks"]})

    ths_http = httpx.Client(transport=httpx.MockTransport(ths_http_handler))
    client = ThsCloudClient(http_client=ths_http, backoff_sec=0.0)
    console = ConsoleChannel()
    mw_path = tmp_path / "workspace" / "manual_watch.json"

    svc = ThsWatchlistSyncService(
        repo,
        client=client,
        notifier=NotificationRouter(fallback_console=console),
        manual_watch_path=mw_path,
        encryption_key=enc_key,
    )

    # 2. Save cookie -> Fernet-encrypted at rest, get_status() NEVER leaks plaintext or ciphertext!
    st_saved = svc.save_cookie(raw_cookie)
    assert st_saved["has_cookie"] is True and st_saved["status"] == "active"
    assert raw_cookie not in json.dumps(st_saved)
    assert "cookie_encrypted" not in st_saved
    raw_state = repo.get_ths_sync_state()
    assert raw_state is not None and raw_cookie not in raw_state.cookie_encrypted

    # 3. Sync 1: adds 000001.SZ + 600519.SH, skips unknown 600999.SH, exports manual_watch.json
    res1 = svc.sync_once()
    assert res1["ok"] is True
    assert set(res1["added"]) == {"000001.SZ", "600519.SH"}
    assert "600999.SH" in res1["skipped"]
    assert mw_path.exists() and json.loads(mw_path.read_text(encoding="utf-8"))["count"] == 3

    # User annotates 000001.SZ with personal note & exact price levels
    repo.patch_watch_item(
        "000001",
        "SZ",
        {"buy_zone_low": 10.2, "buy_zone_high": 10.6, "stop_loss_price": 9.8, "user_note": "绝不可丢失的核心复盘笔记"},
        actor="web",
    )

    # 4. Sync 2: Tonghuashun removes 000001 -> SOFT-DISABLE ONLY, keeping user_note & prices 100% untouched!
    remote_state["stocks"] = [{"code": "600519", "name": "贵州茅台", "group_name": "同花顺龙头"}]
    res2 = svc.sync_once()
    assert res2["ok"] is True and res2["soft_disabled"] == ["000001.SZ"]
    w_pa = repo.get_watch_item("000001", "SZ")
    assert w_pa is not None
    assert w_pa.enabled is False and w_pa.ths_removed is True
    assert w_pa.user_note == "绝不可丢失的核心复盘笔记"
    assert w_pa.buy_zone_low == pytest.approx(10.2) and w_pa.stop_loss_price == pytest.approx(9.8)
    # Manual stock untouched & exported JSON now has 2 enabled items (600519 + 300750)
    assert repo.get_watch_item("300750", "SZ").enabled is True  # type: ignore[union-attr]
    assert json.loads(mw_path.read_text(encoding="utf-8"))["count"] == 2

    # 5. Sync 3: Tonghuashun re-adds 000001 -> reactivates while preserving user_note & prices!
    remote_state["stocks"] = [
        {"code": "000001", "name": "平安银行"},
        {"code": "600519", "name": "贵州茅台"},
    ]
    res3 = svc.sync_once()
    assert res3["ok"] is True and res3["reactivated"] == ["000001.SZ"]
    w_pa2 = repo.get_watch_item("000001", "SZ")
    assert w_pa2 is not None and w_pa2.enabled is True and w_pa2.ths_removed is False
    assert w_pa2.user_note == "绝不可丢失的核心复盘笔记" and w_pa2.stop_loss_price == pytest.approx(9.8)

    # 6. Sync 4: Cookie expiry (401) -> status="expired", dispatches error alert, ZERO deletions!
    remote_state["mode"] = "expired"
    res4 = svc.sync_once()
    assert res4["ok"] is False and res4["status"] == "expired"
    assert svc.get_status()["status"] == "expired"
    assert raw_cookie not in json.dumps(svc.get_status())
    assert len(console.sent) == 1 and console.sent[0].level == "error"
    assert len(repo.list_watch_items(enabled_only=False)) == 3

    # 7. run_ths_poc helper verification
    poc_exp = run_ths_poc(raw_cookie, client=client)
    assert poc_exp["ok"] is False and poc_exp["status"] == "expired"
    remote_state["mode"] = "ok"
    poc_ok = run_ths_poc(raw_cookie, client=client)
    assert poc_ok["ok"] is True and poc_ok["count"] == 2
    ths_http.close()


def test_m6_web_terminal_static_assets_attribution_node_check_and_m8_api_routes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Node syntax check on ALL web/js/*.js ES modules (if node installed)
    js_files = sorted((REPO_ROOT / "web" / "js").glob("*.js"))
    assert len(js_files) >= 8
    if shutil.which("node"):
        for jsf in js_files:
            proc = subprocess.run(["node", "--check", str(jsf)], capture_output=True, text=True)
            assert proc.returncode == 0, f"node --check failed for {jsf.name}: {proc.stderr}"

    # 2. TradingView Apache-2.0 attribution + Workbench M8 dark reskin + Dockerfile/README checks
    web_html = (REPO_ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert "TradingView" in web_html and "Apache License 2.0" in web_html
    vendor_js = (REPO_ROOT / "web" / "vendor" / "lightweight-charts.standalone.production.js").read_text(encoding="utf-8")
    assert "TradingView" in vendor_js[:500] and "Apache License 2.0" in vendor_js[:500]
    wb_html = (REPO_ROOT / "src" / "bigb_stock" / "workbench" / "static" / "index.html").read_text(encoding="utf-8")
    assert "#0b0e14" in wb_html and "#131722" in wb_html and "TradingView" in wb_html
    api_df = (REPO_ROOT / "deploy" / "Dockerfile.api").read_text(encoding="utf-8")
    assert "COPY web ./web" in api_df and "fonts-noto-cjk" in api_df and "BIGB_WEB_DIR=/opt/bigb/web" in api_df
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert "bigb bot ilink-poc" in readme and "TradingView" in readme

    # 3. FastAPI M6 static hosting + PrivateNetworkGuardMiddleware + ALL 6 M8 API routes
    raw_dir = tmp_path / "raw"
    ws_dir = tmp_path / "workspace"
    bars = _make_oscillating_bars(45)
    _seed_bars_parquet(raw_dir, bars)

    repo = InMemoryRepository()
    repo.upsert_stocks_dim([StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main")])

    class _TranslateLLM:
        config = LLMSlotConfig(provider="openai", model="gpt-4.1", api_key="k")

        def generate(self, messages: Any, **kwargs: Any) -> LLMResponse:
            return LLMResponse(
                text='M5 := MA(C, 5);\nM10 := MA(C, 10);\nPLOT(M5, "MA5", pane="main");\nSIGNAL(CROSS(M5, M10), "BUY", label="金叉");',
                usage=LLMUsage(20, 10, 30),
                provider="openai",
                model="gpt-4.1",
            )

        def list_models(self) -> list[ModelInfo]:
            return []

    ths_client = ThsCloudClient(fetch_fn=lambda cookie: {"result": [{"code": "000001", "name": "平安银行"}]})
    monkeypatch.setenv("BIGB_ENCRYPTION_KEY", "test-api-m8-key-2026")
    ths_svc = ThsWatchlistSyncService(
        repo,
        client=ths_client,
        manual_watch_path=ws_dir / "manual_watch.json",
        encryption_key="test-api-m8-key-2026",
    )

    cfg = AppConfig(
        bigb_home=tmp_path,
        raw_dir=raw_dir,
        workspace_dir=ws_dir,
        plugins_dir=tmp_path / "plugins",
        skills_dir=tmp_path / "skills",
        web=WebConfig(web_public_enabled=False),
    )
    app = create_app(
        cfg=cfg,
        src_cfg=SourcesConfig(tushare_tier="pro"),
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        auth_manager=AuthManager(auth_password="pw", jwt_secret="secret-key-for-m6-m8-api-tests-32bytes"),
        llm_router=DualSlotLLMRouter(chat_llm=_TranslateLLM()),
        ths_sync_service=ths_svc,
        web_dir=REPO_ROOT / "web",
        web_public_enabled=False,
    )
    client = TestClient(app)

    # Static Web Terminal hosting + Private IP Guard on `/` and `/assets/*`
    r_root = client.get("/")
    assert r_root.status_code == 200 and "text/html" in r_root.headers["content-type"]
    assert "bigb_stock" in r_root.text and "TradingView Lightweight Charts" in r_root.text
    assert client.get("/", headers={"X-Forwarded-For": "8.8.8.8"}).status_code == 403
    assert client.get("/assets/styles/terminal.css").status_code == 200
    assert client.get("/assets/js/app.js").status_code == 200
    assert client.get("/assets/vendor/lightweight-charts.standalone.production.js").status_code == 200
    assert client.get("/assets/..%2Fpyproject.toml").status_code in {400, 403, 404}

    tok = client.post("/api/v1/auth/login", json={"password": "pw"}).json()["access_token"]
    hdrs = {"Authorization": f"Bearer {tok}"}

    # M8 Route 1: POST /api/v1/indicators/dsl/run (valid -> 200; evil -> 422)
    r_dsl = client.post(
        "/api/v1/indicators/dsl/run",
        json={
            "code": "000001",
            "exchange": "SZ",
            "tf": "1D",
            "formula": 'F := MA(C, 5); S := MA(C, 10); PLOT(F, "MA5", pane="main"); SIGNAL(CROSS(F, S), "BUY", label="金叉");',
        },
        headers=hdrs,
    )
    assert r_dsl.status_code == 200 and len(r_dsl.json()["overlays"]) == 1 and len(r_dsl.json()["signals"]) >= 1

    r_evil = client.post(
        "/api/v1/indicators/dsl/run",
        json={"code": "000001", "exchange": "SZ", "tf": "1D", "formula": "X := __import__('os');"},
        headers=hdrs,
    )
    assert r_evil.status_code == 422

    # M8 Route 2: POST /api/v1/indicators/dsl/translate
    r_tr = client.post(
        "/api/v1/indicators/dsl/translate",
        json={"source_formula": "MA5:=MA(C,5);", "source_lang": "tdx"},
        headers=hdrs,
    )
    assert r_tr.status_code == 200 and r_tr.json()["valid"] is True

    # M8 Route 3: GET/POST/DELETE /api/v1/indicators/custom
    r_ci_bad = client.post(
        "/api/v1/indicators/custom",
        json={"name": "evil", "display_mode": "overlay", "formula": "X := open('/etc/passwd');"},
        headers=hdrs,
    )
    assert r_ci_bad.status_code == 422

    r_ci = client.post(
        "/api/v1/indicators/custom",
        json={
            "name": "cross_8m",
            "display_mode": "overlay",
            "formula": 'F := EMA(C, 5); PLOT(F, "EMA5", pane="main");',
            "alert_enabled": True,
            "alert_timeframe": "8m",
        },
        headers=hdrs,
    )
    assert r_ci.status_code == 200 and r_ci.json()["indicator"]["alert_timeframe"] == "8m"
    assert client.get("/api/v1/indicators/custom", headers=hdrs).json()["count"] == 1
    assert client.delete("/api/v1/indicators/custom/cross_8m", headers=hdrs).status_code == 200

    # M8 Routes 4-6: GET /channels/ths/status, POST /channels/ths/cookie, POST /channels/ths/sync
    assert client.get("/api/v1/channels/ths/status", headers=hdrs).json()["configured"] is False
    secret_cookie = "ths_api_secret_cookie_12345"
    r_ck = client.post("/api/v1/channels/ths/cookie", json={"cookie": secret_cookie}, headers=hdrs)
    assert r_ck.status_code == 200 and r_ck.json()["saved"] is True
    assert secret_cookie not in r_ck.text
    r_sy = client.post("/api/v1/channels/ths/sync", headers=hdrs)
    assert r_sy.status_code == 200 and r_sy.json()["ok"] is True and r_sy.json()["added"] == ["000001.SZ"]
    st_after = client.get("/api/v1/channels/ths/status", headers=hdrs).json()
    assert st_after["status"] == "active" and st_after["synced_count"] == 1 and secret_cookie not in json.dumps(st_after)
