from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from bigb_stock.bot.agent import (
    AI_SECTION_HEADER,
    MAX_TOOL_ROUNDS,
    RAW_SECTION_HEADER,
    WeChatBotAgent,
)
from bigb_stock.bot.ilink import (
    ILinkClient,
    ILinkCredential,
    ILinkCredentialStore,
    InboundMessage,
    WeChatBotChannel,
    run_ilink_poc,
)
from bigb_stock.bot.tools import PROPOSAL_TOOL_NAMES, BotToolRegistry
from bigb_stock.core.config import AppConfig, GeminiConfig
from bigb_stock.core.contracts import AlertMessage
from bigb_stock.core.notifier import ConsoleChannel, NotificationRouter
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic
from bigb_stock.review.llm_client import (
    DailyTokenBudget,
    DualSlotLLMRouter,
    GeminiSlotClient,
    LLMResponse,
    LLMSlotConfig,
    LLMToolCall,
    LLMUsage,
    ModelInfo,
    OpenAISlotClient,
)
from bigb_stock.review.skills import SkillRegistry
from bigb_stock.storage_pg.migrator import MIGRATIONS_DIR, discover_migrations
from bigb_stock.storage_pg.repo import (
    MAX_ACTIVE_PENDING_PER_USER,
    InMemoryRepository,
    PendingLimitError,
    StockDimRecord,
)

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
MINI_PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\rIDATx\x9cc\xf8\xcf"
    b"\xc0\xf0\x1f\x00\x05\x00\x01\xff\x89\x99=\x1d\x00\x00\x00\x00IEND\xaeB`\x82"
)


class _ScriptedSlotClient:
    """Deterministic scripted LLM slot client for offline WeChatBotAgent tests."""

    def __init__(self, responses: list[LLMResponse], *, provider: str = "gemini", model: str = "gemini-2.5-flash") -> None:
        self.config = LLMSlotConfig(provider=provider, model=model, api_key="test-key")  # type: ignore[arg-type]
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def generate(
        self,
        messages: Any,
        *,
        tools: Any = None,
        image_bytes: bytes | None = None,
        image_mime: str = "image/png",
        response_schema: Any = None,
        system_prompt: str | None = None,
    ) -> LLMResponse:
        self.calls.append(
            {
                "messages": list(messages),
                "tools": tools,
                "has_image": image_bytes is not None,
                "system_prompt": system_prompt,
            }
        )
        if not self._responses:
            return LLMResponse(text="默认综合解读", usage=LLMUsage(10, 5, 15), provider=self.config.provider, model=self.config.model)
        return self._responses.pop(0)

    def list_models(self) -> list[ModelInfo]:
        return [ModelInfo(id=self.config.model, provider=self.config.provider, supports_vision=True, supports_thinking=True)]


def _seed_mini_lake(raw_dir: Path) -> None:
    """Seed 25 trading days of steady rising bars for 000001.SZ (creates EMA20 gap bars on tail)."""
    base = datetime(2026, 10, 1)
    price = 10.0
    for i in range(25):
        td = (base + timedelta(days=i)).strftime("%Y%m%d")
        o = round(price, 4)
        c = round(price + 0.20, 4)
        h = round(c + 0.08, 4)
        lo = round(o - 0.04, 4)
        pc = round(price, 4)
        write_parquet_atomic(
            partition_path(raw_dir, "daily_kline", td),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": o,
                    "high": h,
                    "low": lo,
                    "close": c,
                    "pre_close": pc,
                    "vol": 20_000.0,
                    "amount_yuan": 20_000.0 * 100.0 * c,
                    "amplitude_pct": round((h - lo) / pc * 100.0, 4),
                }
            ],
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
                    "turnover_rate": 2.0,
                    "turnover_rate_f": 4.0,
                    "float_share": 10_000.0,
                    "free_share": 5_000.0,
                }
            ],
        )
        price = c


def test_dual_slot_llm_gemini_openai_thinking_list_models_and_daily_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. Mock Gemini native SDK client (verifies thinking_level + thinking_budget + proxy scoping + list_models)
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    captured_gemini: dict[str, Any] = {}

    class _FakeGeminiModels:
        def generate_content(self, *, model: str, contents: Any, config: dict[str, Any]) -> Any:
            import os

            captured_gemini["model"] = model
            captured_gemini["config"] = config
            captured_gemini["proxy_during_call"] = os.environ.get("HTTPS_PROXY")
            return SimpleNamespace(
                text="Gemini 视觉复盘结论",
                function_calls=[SimpleNamespace(id="g1", name="search_stock", args={"query": "平安"})],
                usage_metadata=SimpleNamespace(prompt_token_count=300, candidates_token_count=150, total_token_count=450),
            )

        def list(self) -> list[Any]:
            return [
                SimpleNamespace(name="models/gemini-2.5-pro", display_name="Gemini 2.5 Pro"),
                SimpleNamespace(name="models/gemini-2.5-flash", display_name="Gemini 2.5 Flash"),
            ]

    gem_cfg = LLMSlotConfig(
        provider="gemini",
        model="gemini-2.5-pro",
        api_key="fake-gemini-key",
        proxy_url="http://127.0.0.1:7890",
        thinking_level="high",
        thinking_budget=4096,
    )
    gem_client = GeminiSlotClient(gem_cfg, sdk_client=SimpleNamespace(models=_FakeGeminiModels()))

    # 2. Mock OpenAI-compatible httpx client (verifies reasoning_effort + tool calls + list_models)
    captured_openai: dict[str, Any] = {}

    def openai_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/models"):
            return httpx.Response(200, json={"data": [{"id": "gpt-4.1"}, {"id": "o3-mini"}]})
        if req.url.path.endswith("/chat/completions"):
            body = json.loads(req.content.decode("utf-8"))
            captured_openai["payload"] = body
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": "OpenAI 对话解读",
                                "tool_calls": [
                                    {
                                        "id": "o1",
                                        "type": "function",
                                        "function": {"name": "list_watchlist", "arguments": '{"enabled_only": true}'},
                                    }
                                ],
                            }
                        }
                    ],
                    "usage": {"prompt_tokens": 200, "completion_tokens": 100, "total_tokens": 300},
                },
            )
        return httpx.Response(404)

    oai_http = httpx.Client(transport=httpx.MockTransport(openai_handler))
    oai_cfg = LLMSlotConfig(
        provider="openai",
        model="o3-mini",
        api_key="fake-openai-key",
        base_url="https://api.example.com/v1",
        thinking_level="medium",
    )
    oai_client = OpenAISlotClient(oai_cfg, http_client=oai_http)

    # 3. Dual-slot router + DailyTokenBudget threshold alert
    warnings_seen: list[str] = []
    console = ConsoleChannel()
    budget = DailyTokenBudget(
        daily_limit=700,
        warn_ratio=0.8,
        notifier=NotificationRouter(fallback_console=console),
        on_warning=warnings_seen.append,
    )
    router = DualSlotLLMRouter(chat_llm=oai_client, vision_llm=gem_client, budget=budget)

    r_chat = router.chat([{"role": "user", "content": "查自选"}], tools=BotToolRegistry.tool_schemas())
    assert r_chat.provider == "openai" and r_chat.text == "OpenAI 对话解读"
    assert r_chat.tool_calls[0].name == "list_watchlist"
    assert captured_openai["payload"]["reasoning_effort"] == "medium"
    assert r_chat.budget_warning is None  # 300 / 700 < 0.8

    r_vis = router.vision([{"role": "user", "content": "复盘附图"}], image_bytes=MINI_PNG)
    assert r_vis.provider == "gemini" and r_vis.text == "Gemini 视觉复盘结论"
    assert captured_gemini["config"]["thinking_config"] == {"thinking_level": "high", "thinking_budget": 4096}
    # 线程安全代理隔离：绝不修改进程全局 os.environ，代理仅透传至客户端级 http_options.client_args
    assert captured_gemini["proxy_during_call"] is None
    assert gem_client._build_http_options()["client_args"] == {"proxy": "http://127.0.0.1:7890"}
    import os

    assert os.environ.get("HTTPS_PROXY") is None
    # Cumulative 300 + 450 = 750 >= 700 -> daily budget warning + alert dispatched!
    assert r_vis.budget_warning is not None and "exceeded" in r_vis.budget_warning
    assert len(warnings_seen) == 1 and len(console.sent) == 1

    models = router.list_models(slot="all")
    assert [m["id"] for m in models["chat"]] == ["gpt-4.1", "o3-mini"]
    assert [m["id"] for m in models["vision"]] == ["gemini-2.5-pro", "gemini-2.5-flash"]
    oai_http.close()


def test_ilink_client_qrcode_updates_upload_fallback_credentials_and_poc(tmp_path: Path) -> None:
    # 1. Fernet encrypted credential store (0o600 mode, zero plaintext on disk)
    cred_path = tmp_path / "workspace" / "ilink_credentials.enc"
    store = ILinkCredentialStore(cred_path, encryption_key="super-strong-test-key-2026")
    raw_token = "ilink_secret_bot_token_999888"
    store.save(ILinkCredential(bot_token=raw_token, bot_id="bot-01", user_id="u-01"))
    assert (cred_path.stat().st_mode & 0o777) == 0o600
    assert raw_token.encode("utf-8") not in cred_path.read_bytes()
    loaded = store.load()
    assert loaded is not None and loaded.bot_token == raw_token and loaded.bot_id == "bot-01"
    # Wrong key fails cleanly
    assert ILinkCredentialStore(cred_path, encryption_key="wrong-key").load() is None
    store.clear()

    # 2. Mock iLink HTTP endpoints (qrcode -> poll -> updates -> typing -> upload -> sendmessage)
    state: dict[str, Any] = {"poll_count": 0, "fail_upload": False, "sent_messages": [], "uploaded_bytes": 0}

    def ilink_handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if path.endswith("/get_bot_qrcode"):
            return httpx.Response(200, json={"qrcode": "qr-abc", "qrcode_img_content": "https://qr.example/abc", "expires_in": 300})
        if path.endswith("/get_qrcode_status"):
            state["poll_count"] += 1
            if state["poll_count"] == 1:
                return httpx.Response(200, json={"status": "wait"})
            return httpx.Response(
                200,
                json={
                    "status": "confirmed",
                    "bot_token": raw_token,
                    "ilink_bot_id": "bot-01",
                    "ilink_user_id": "wx-owner-1",
                    "baseurl": "https://ilinkai.weixin.qq.com",
                },
            )
        if path.endswith("/getupdates"):
            return httpx.Response(
                200,
                json={
                    "get_updates_buf": "cursor-42",
                    "msgs": [
                        {
                            "message_id": "m-1",
                            "from_user_id": "wx-owner-1",
                            "context_token": "ctx-99",
                            "item_list": [{"type": 1, "text_item": {"text": "查一下 000001"}}],
                        }
                    ],
                },
            )
        if path.endswith("/sendtyping"):
            return httpx.Response(200, json={"errcode": 0})
        if path.endswith("/getuploadurl"):
            if state["fail_upload"]:
                return httpx.Response(500, json={"error": "upload service down"})
            return httpx.Response(
                200,
                json={
                    "upload_url": "https://upload.example.com/media/1",
                    "media_id": "media-123",
                    "filekey": "fk-123",
                },
            )
        if req.method == "PUT" and "upload.example.com" in str(req.url):
            state["uploaded_bytes"] = len(req.content)
            return httpx.Response(200, text="ok")
        if path.endswith("/sendmessage"):
            body = json.loads(req.content.decode("utf-8"))
            state["sent_messages"].append(body["msg"])
            return httpx.Response(200, json={"errcode": 0})
        return httpx.Response(404)

    http = httpx.Client(transport=httpx.MockTransport(ilink_handler))
    client = ILinkClient(credential_store=store, http_client=http)

    # Full M3 PoC run (QR -> poll wait -> confirmed -> text -> PNG -> echo)
    poc = run_ilink_poc(client, poll_timeout_sec=5.0, poll_interval_sec=0.01, test_image_bytes=MINI_PNG, wait_echo=True)
    assert poc["verdict"] == "PASS"
    assert poc["qrcode_ok"] and poc["auth_ok"] and poc["text_send_ok"] and poc["image_send_ok"]
    assert poc["inbound_echo_ok"] is True and state["uploaded_bytes"] == len(MINI_PNG)
    assert client.credential.sync_cursor == "cursor-42"

    # Graceful image-to-text degradation when upload fails!
    state["fail_upload"] = True
    state["sent_messages"].clear()
    res_deg = client.send_message("wx-owner-1", text="核心结论文本", image_bytes=MINI_PNG, context_token="ctx-99")
    assert res_deg.ok is True
    assert res_deg.image_sent is False and res_deg.text_sent is True and res_deg.degraded_to_text is True
    sent_txt = state["sent_messages"][-1]["item_list"][0]["text_item"]["text"]
    assert "降级" in sent_txt and "核心结论文本" in sent_txt

    # NotifierChannel compliance
    state["fail_upload"] = False
    ch = WeChatBotChannel(client)
    assert ch.enabled is True
    img_file = tmp_path / "alert.png"
    img_file.write_bytes(MINI_PNG)
    assert ch.send(AlertMessage(level="trigger", title="买区触发", body="000001.SZ 触及买区", image_paths=[str(img_file)])) is True
    http.close()


def test_bot_write_confirmation_state_machine_zero_direct_write_ambiguity_limit_ttl_and_export(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    ws_dir = tmp_path / "workspace"
    _seed_mini_lake(raw_dir)

    # 1. Verify ZERO direct-write tools are exposed in LLM schemas
    schemas = BotToolRegistry.tool_schemas()
    schema_names = {s["name"] for s in schemas}
    for name in schema_names:
        if any(kw in name for kw in ("add", "update", "remove", "delete", "save", "write", "upsert")):
            assert name in PROPOSAL_TOOL_NAMES, f"Direct write tool leaked to LLM: {name}"

    repo = InMemoryRepository()
    repo.upsert_stocks_dim(
        [
            StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main"),
            StockDimRecord(code="600519", exchange="SH", name="贵州茅台", area="贵州", industry="白酒", board="main"),
            StockDimRecord(code="300750", exchange="SZ", name="宁德时代", area="福建", industry="电池", board="chinext"),
            StockDimRecord(code="600036", exchange="SH", name="招商银行", area="深圳", industry="银行", board="main"),
        ]
    )

    cfg = AppConfig(bigb_home=tmp_path, raw_dir=raw_dir, workspace_dir=ws_dir, skills_dir=tmp_path / "skills")
    t0 = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)

    # Scripted LLM proposes adding 000001.SZ, then 600519.SH, then 300750.SZ, then 600036.SH
    scripted = _ScriptedSlotClient(
        [
            LLMResponse(
                text="",
                tool_calls=[
                    LLMToolCall(
                        id="c1",
                        name="propose_add_watch",
                        arguments={
                            "symbol": "000001.SZ",
                            "group_name": "core",
                            "buy_zone_low": 10.2,
                            "buy_zone_high": 10.6,
                            "breakout_price": 11.2,
                            "stop_loss_price": 9.8,
                            "user_note": "微信提案1",
                        },
                    )
                ],
                usage=LLMUsage(50, 20, 70),
            ),
            LLMResponse(text="已生成平安银行新增提案，请核对短码确认。", usage=LLMUsage(40, 20, 60)),
            LLMResponse(
                text="",
                tool_calls=[
                    LLMToolCall(
                        id="c2",
                        name="propose_add_watch",
                        arguments={"symbol": "600519.SH", "group_name": "core", "stop_loss_price": 1400.0},
                    )
                ],
                usage=LLMUsage(50, 20, 70),
            ),
            LLMResponse(text="已生成贵州茅台新增提案。", usage=LLMUsage(40, 20, 60)),
        ]
    )
    agent = WeChatBotAgent(
        cfg=cfg,
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        llm_router=DualSlotLLMRouter(chat_llm=scripted),
        skill_registry=SkillRegistry(skills_dir=tmp_path / "skills"),
    )

    # Proposal 1: creates pending confirmation, NEVER mutates watch_items or manual_watch.json!
    r1 = agent.handle_message("把000001加入自选", user_id="u1", now=t0)
    assert len(r1.pending_cards) == 1
    sc1 = r1.pending_cards[0]["short_code"]
    assert len(sc1) == 2 and sc1.isdigit()
    assert RAW_SECTION_HEADER in r1.text and AI_SECTION_HEADER in r1.text
    assert f"确认 {sc1}" in r1.text
    assert repo.list_watch_items() == []
    assert not (ws_dir / "manual_watch.json").exists()

    # Proposal 2: 2 active pending items
    r2 = agent.handle_message("把600519也加入自选", user_id="u1", now=t0 + timedelta(seconds=10))
    sc2 = r2.pending_cards[0]["short_code"]
    assert sc2 != sc1 and len(repo.list_pending("u1", now=t0 + timedelta(seconds=10))) == 2

    # 2. 2-pending ambiguity: bare "确认" MUST NOT guess, MUST consume 0 LLM calls, MUST list both codes!
    calls_before = len(scripted.calls)
    r_amb = agent.handle_message("确认", user_id="u1", now=t0 + timedelta(seconds=20))
    assert r_amb.fast_path is True and r_amb.llm_calls == 0
    assert len(scripted.calls) == calls_before
    assert sc1 in r_amb.text and sc2 in r_amb.text
    assert repo.list_watch_items() == []

    # 3. Max 3 active pending confirmations per user enforced
    p3 = repo.create_pending("u1", "add_watch", {"code": "300750", "exchange": "SZ"}, "add 300750", now=t0 + timedelta(seconds=30))
    assert len(repo.list_pending("u1", now=t0 + timedelta(seconds=30))) == MAX_ACTIVE_PENDING_PER_USER
    with pytest.raises(PendingLimitError):
        repo.create_pending("u1", "add_watch", {"code": "600036", "exchange": "SH"}, "add 600036", now=t0 + timedelta(seconds=31))

    # 4. 5-minute TTL expiry: after +301s, confirming sc1 MUST fail cleanly with 0 LLM calls and zero DB mutation!
    r_exp = agent.handle_message(f"确认 {sc1}", user_id="u1", now=t0 + timedelta(seconds=301))
    assert r_exp.fast_path is True and r_exp.llm_calls == 0
    assert "过期" in r_exp.text or "5 分钟" in r_exp.text
    assert repo.list_watch_items() == []
    assert len(scripted.calls) == calls_before
    _ = p3

    # 5. Fresh confirm with short code: 0 LLM calls -> commits to PG + watch_audit_log (actor="wechat") + atomic manual_watch.json!
    t1 = t0 + timedelta(minutes=10)
    pa = repo.create_pending(
        "u1",
        "add_watch",
        {
            "code": "000001",
            "exchange": "SZ",
            "group_name": "core",
            "source": "wechat",
            "enabled": True,
            "buy_zone_low": 10.2,
            "buy_zone_high": 10.6,
            "breakout_price": 11.2,
            "stop_loss_price": 9.8,
            "user_note": "确认后生效",
        },
        "新增自选 000001.SZ 平安银行",
        now=t1,
    )
    pb = repo.create_pending("u1", "add_watch", {"code": "600519", "exchange": "SH"}, "新增自选 600519.SH", now=t1)

    r_cancel = agent.handle_message(f"取消 {pb.short_code}", user_id="u1", now=t1 + timedelta(seconds=5))
    assert r_cancel.fast_path is True and r_cancel.llm_calls == 0 and "已取消" in r_cancel.text

    r_ok = agent.handle_message(f"确认 {pa.short_code}", user_id="u1", now=t1 + timedelta(seconds=10))
    assert r_ok.fast_path is True and r_ok.llm_calls == 0 and r_ok.confirmed_action == "add_watch"
    assert len(scripted.calls) == calls_before

    saved = repo.get_watch_item("000001", "SZ")
    assert saved is not None and saved.stop_loss_price == pytest.approx(9.8)
    audits = repo.list_watch_audit_log(code="000001", exchange="SZ")
    assert len(audits) == 1 and audits[0].action == "INSERT" and audits[0].actor == "wechat"
    mw_path = ws_dir / "manual_watch.json"
    assert mw_path.exists()
    mw = json.loads(mw_path.read_text(encoding="utf-8"))
    assert mw["count"] == 1 and mw["items"][0]["symbol"] == "000001.SZ"


def test_bot_max_5_tool_rounds_audit_log_and_two_section_format(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    ws_dir = tmp_path / "workspace"
    _seed_mini_lake(raw_dir)

    repo = InMemoryRepository()
    repo.upsert_stocks_dim(
        [StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main")]
    )
    cfg = AppConfig(bigb_home=tmp_path, raw_dir=raw_dir, workspace_dir=ws_dir, skills_dir=tmp_path / "skills")
    now_dt = datetime(2026, 12, 4, 14, 0, 0, tzinfo=UTC)

    # Script LLM to try calling tools 8 times in a row (including 1 illegal direct-write tool attempt!)
    responses = [
        LLMResponse(
            text="",
            tool_calls=[LLMToolCall(id="t1", name="get_bars_and_chart", arguments={"symbol": "000001.SZ", "tf": "1D"})],
            usage=LLMUsage(100, 30, 130),
            provider="gemini",
            model="gemini-2.5-flash",
        ),
        LLMResponse(
            text="",
            tool_calls=[LLMToolCall(id="t2", name="direct_delete_all", arguments={"table": "watch_items"})],
            usage=LLMUsage(80, 20, 100),
            provider="gemini",
            model="gemini-2.5-flash",
        ),
    ] + [
        LLMResponse(
            text="",
            tool_calls=[LLMToolCall(id=f"t{k}", name="search_stock", arguments={"query": "平安"})],
            usage=LLMUsage(50, 10, 60),
            provider="gemini",
            model="gemini-2.5-flash",
        )
        for k in range(3, 9)
    ] + [
        LLMResponse(text="最终两段式综合解读：多头趋势延续。", usage=LLMUsage(60, 25, 85), provider="gemini", model="gemini-2.5-flash")
    ]
    # Put final summary text on the 6th call (index 5) which receives tools=None after round 5!
    responses_capped = responses[:5] + [
        LLMResponse(text="最终两段式综合解读：多头趋势延续。", usage=LLMUsage(60, 25, 85), provider="gemini", model="gemini-2.5-flash")
    ]
    scripted = _ScriptedSlotClient(responses_capped)

    agent = WeChatBotAgent(
        cfg=cfg,
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        llm_router=DualSlotLLMRouter(chat_llm=scripted),
        skill_registry=SkillRegistry(skills_dir=tmp_path / "skills"),
    )

    reply = agent.handle_message("看下 000001 日线图和结构", user_id="u1", now=now_dt)

    # 1. Hard max 5 tool rounds cap + final summary call with tools=None
    assert reply.tool_rounds == MAX_TOOL_ROUNDS == 5
    assert reply.llm_calls == 6
    assert scripted.calls[-1]["tools"] is None

    # 2. Hard two-section format + rendered PNG + EMA20 gap flag present
    assert reply.text.index(RAW_SECTION_HEADER) < reply.text.index(AI_SECTION_HEADER)
    assert "000001.SZ 平安银行" in reply.text
    assert "EMA20缺口K" in reply.text
    assert "最终两段式综合解读" in reply.text
    assert reply.image_bytes is not None and reply.image_bytes.startswith(PNG_MAGIC)

    # 3. Every tool call logged in llm_tool_audit_log with accurate args_json, ok, error, and daily tokens!
    logs = repo.list_llm_tool_calls(user_id="u1", trade_date="20261204")
    assert len(logs) == 5
    by_tool = {log.tool_name: log for log in logs}
    assert by_tool["get_bars_and_chart"].ok is True
    assert by_tool["get_bars_and_chart"].args_json == {"symbol": "000001.SZ", "tf": "1D"}
    assert by_tool["direct_delete_all"].ok is False
    assert "not registered" in by_tool["direct_delete_all"].error
    assert by_tool["direct_delete_all"].args_json == {"table": "watch_items"}

    usage = repo.get_daily_token_usage("20261204")
    assert usage["calls"] == 5 and usage["total_tokens"] == 130 + 100 + 60 * 3

    # 4. Also verify InboundMessage -> process_inbound sends image then text
    sent: list[dict[str, Any]] = []

    def _ilink_mock(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/sendtyping"):
            return httpx.Response(200, json={"errcode": 0})
        if req.url.path.endswith("/getuploadurl"):
            return httpx.Response(200, json={"upload_url": "https://up.local/1", "media_id": "m1", "filekey": "k1"})
        if req.method == "PUT":
            return httpx.Response(200, text="ok")
        if req.url.path.endswith("/sendmessage"):
            sent.append(json.loads(req.content.decode("utf-8"))["msg"])
            return httpx.Response(200, json={"errcode": 0})
        return httpx.Response(200, json={})

    ilink_http = httpx.Client(transport=httpx.MockTransport(_ilink_mock))
    ilink = ILinkClient(bot_token="tok", bot_id="b1", user_id="u1", http_client=ilink_http)
    scripted2 = _ScriptedSlotClient([LLMResponse(text="快评完成", usage=LLMUsage(10, 5, 15))])
    agent2 = WeChatBotAgent(
        cfg=cfg,
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        llm_router=DualSlotLLMRouter(chat_llm=scripted2),
        skill_registry=SkillRegistry(skills_dir=tmp_path / "skills"),
    )
    _rep2, send_res = agent2.process_inbound(InboundMessage(msg_id="1", from_user_id="u1", text="你好"), ilink)
    assert send_res.ok is True and send_res.text_sent is True and len(sent) == 1
    ilink_http.close()


def test_0002_migration_sql_and_new_repo_tables() -> None:
    migs = dict(discover_migrations())
    assert "0002_llm_audit_and_defaults" in migs
    sql = (MIGRATIONS_DIR / "0002_llm_audit_and_defaults.sql").read_text(encoding="utf-8")
    assert "CREATE TABLE IF NOT EXISTS llm_tool_audit_log" in sql
    assert "trade_date CHAR(8) NOT NULL CHECK (trade_date ~ '^[0-9]{8}$')" in sql
    assert "default_dual_boll" in sql and "boll_20_1" in sql and "boll_20_2" in sql

    repo = InMemoryRepository()
    default_preset = repo.get_default_chart_preset()
    assert default_preset is not None and default_preset.name == "default_dual_boll"
    assert len(default_preset.instances) == 5

    # Chart presets & custom indicators CRUD
    p = repo.upsert_chart_preset({"name": "intraday_8m", "is_default": False, "timeframe": "8m", "instances": []})
    assert repo.get_chart_preset("intraday_8m") == p
    assert repo.delete_chart_preset("intraday_8m") is True

    ind = repo.upsert_indicator({"name": "my_ema_gap", "display_mode": "overlay", "formula": "close > ema(close, 20)"})
    assert len(repo.list_indicators()) == 1 and ind.name == "my_ema_gap"
    assert repo.delete_indicator(ind.id) is True


def test_llm_router_runtime_config_switch_and_thinking_level_validation() -> None:
    cfg = AppConfig(
        gemini=GeminiConfig(
            enabled=True,
            api_key="dummy-key-123",
            model="gemini-3.5-flash-lite",
            thinking_level="low",
        )
    )
    router = DualSlotLLMRouter.from_app_config(cfg)
    assert router.vision_llm.config.model == "gemini-3.5-flash-lite"
    assert router.vision_llm.config.thinking_level == "low"

    updated = router.update_slot_config("vision", model="gemini-4-neon", thinking_level="medium")
    assert updated["vision"]["model"] == "gemini-4-neon"
    assert updated["vision"]["thinking_level"] == "medium"
    assert router.chat_llm.config.model == "gemini-3.5-flash-lite"

    # Reset thinking_level to None via empty string, and reject invalid values
    updated2 = router.update_slot_config("vision", thinking_level="")
    assert updated2["vision"]["thinking_level"] is None
    with pytest.raises(ValueError, match="unsupported thinking_level"):
        router.update_slot_config("vision", thinking_level="ultra_invalid")


def test_offline_qr_iso18004_vectors_and_ilink_protocol_headers_and_cdn_aes(tmp_path: Path) -> None:
    import base64

    from bigb_stock.bot.qr_render import (
        _GF_EXP,
        _format_bits_l,
        _gf_mul,
        _rs_encode,
        _version_bits,
        encode_qr_matrix,
        render_qr_svg_data_uri,
        render_qr_terminal,
    )

    # 1. Exact ISO/IEC 18004 mathematical test vectors (Tables C.1, D.1, Annex I) + RS syndrome proof

    assert _format_bits_l(0) == 0x77C4
    assert _version_bits(7) == 0x07C94
    v1m_data = [0x10, 0x20, 0x0C, 0x56, 0x61, 0x80, 0xEC, 0x11, 0xEC, 0x11, 0xEC, 0x11, 0xEC, 0x11, 0xEC, 0x11]
    v1m_ec = _rs_encode(v1m_data, 10)
    assert v1m_ec == [0xA5, 0x24, 0xD4, 0xC1, 0xED, 0x36, 0xC7, 0x87, 0x2C, 0x55]
    # Algebraic proof: full codeword polynomial evaluates to 0 at every generator root alpha^0..alpha^9 in GF(256)
    full_cw = v1m_data + v1m_ec
    for root_exp in range(10):
        alpha = _GF_EXP[root_exp]
        val = 0
        for coeff in full_cw:
            val = _gf_mul(val, alpha) ^ coeff
        assert val == 0

    sample_url = "https://liteapp.weixin.qq.com/q/7GiQu1?qrcode=abcdef1234567890&bot_type=3"
    mat = encode_qr_matrix(sample_url)
    assert len(mat) == len(mat[0]) and len(mat) in {33, 37, 41}
    svg_uri = render_qr_svg_data_uri(sample_url)
    assert svg_uri.startswith("data:image/svg+xml;base64,")
    assert "<svg " in base64.b64decode(svg_uri.split(",", 1)[1]).decode("utf-8")
    term_qr = render_qr_terminal(sample_url)
    assert "█" in term_qr and "\n" in term_qr

    # 2. iLink protocol headers (iLink-App-ClientVersion, X-WECHAT-UIN), context_token persistence & CDN AES upload
    seen_headers: list[dict[str, str]] = []
    sent_payloads: list[dict[str, Any]] = []
    cdn_upload_bytes: list[bytes] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(req.headers))
        path = req.url.path
        if path.endswith("/get_bot_qrcode"):
            assert req.headers.get("iLink-App-Id") == "bot"
            assert req.headers.get("iLink-App-ClientVersion") == "131331"
            assert req.headers.get("X-WECHAT-UIN")
            return httpx.Response(200, json={"qrcode": "qr-live-1", "qrcode_img_content": sample_url})
        if path.endswith("/getupdates"):
            uin = base64.b64decode(req.headers["X-WECHAT-UIN"]).decode("ascii")
            assert uin.isdigit() and 1 <= int(uin) <= 0xFFFFFFFF
            return httpx.Response(
                200,
                json={
                    "get_updates_buf": "cur-9",
                    "msgs": [{"message_id": "m9", "from_user_id": "wx-u9", "context_token": "ctx-live-88", "text": "hi"}],
                },
            )
        if path.endswith("/getuploadurl"):
            body = json.loads(req.content.decode("utf-8"))
            assert body["filesize"] % 16 == 0 and len(body["aeskey"]) == 32
            return httpx.Response(
                200,
                json={
                    "upload_full_url": f"https://novac2c.cdn.weixin.qq.com/c2c/upload?encrypted_query_param=up_param_xyz&filekey={body['filekey']}&taskid=t1",
                    "filekey": body["filekey"],
                },
            )
        if "novac2c.cdn.weixin.qq.com" in str(req.url) and req.method == "POST":
            cdn_upload_bytes.append(req.content)
            return httpx.Response(200, headers={"x-encrypted-param": "dl_param_final_999"}, text="ok")
        if path.endswith("/sendmessage"):
            sent_payloads.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(200, json={"errcode": 0})
        return httpx.Response(404)

    store = ILinkCredentialStore(tmp_path / "ilink_cred.enc", encryption_key="test-enc-key-2026")
    http = httpx.Client(transport=httpx.MockTransport(handler))
    try:
        cli_obj = ILinkClient(bot_token="tok-live", bot_id="bot-live", user_id="wx-u9", credential_store=store, http_client=http)
        qr_dict = cli_obj.get_bot_qrcode().to_dict()
        assert qr_dict["qrcode_svg_data_uri"].startswith("data:image/svg+xml;base64,")

        upd = cli_obj.get_updates()
        assert len(upd.messages) == 1 and cli_obj.credential.last_context_token == "ctx-live-88"

        # Send image + text WITHOUT passing context_token -> auto-fills persisted last_context_token & uses CDN AES
        res = cli_obj.send_message("wx-u9", text="K线图测试", image_bytes=MINI_PNG)
        assert res.ok is True and res.image_sent is True and res.text_sent is True
        assert len(cdn_upload_bytes) == 1 and len(cdn_upload_bytes[0]) % 16 == 0
        img_msg = sent_payloads[0]["msg"]
        assert img_msg["context_token"] == "ctx-live-88"
        assert img_msg["item_list"][0]["image_item"]["media"]["encrypt_query_param"] == "dl_param_final_999"
        assert sent_payloads[1]["msg"]["context_token"] == "ctx-live-88"

        st = cli_obj.status_dict()
        assert st["connected"] is True and st["bound"] is True and st["has_context_token"] is True
    finally:
        http.close()
