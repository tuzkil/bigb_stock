from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from bigb_stock.api.app import create_app
from bigb_stock.api.auth import AuthManager
from bigb_stock.bot.ilink import ILinkClient
from bigb_stock.bot.tools import BotToolContext, BotToolRegistry
from bigb_stock.cases import (
    DEFAULT_TEMPLATE_VERSION,
    CaseService,
    build_case_comparison,
    extract_feature_snapshot,
    validate_structured_content,
)
from bigb_stock.core.config import AppConfig, SourcesConfig, WebConfig
from bigb_stock.core.contracts import DailyPick
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.ingest.storage import partition_path, write_parquet_atomic
from bigb_stock.review.llm_client import (
    DualSlotLLMRouter,
    LLMResponse,
    LLMSlotConfig,
    LLMUsage,
    ModelInfo,
)
from bigb_stock.review.mcp_intel import WindMCPIntelClient, should_trigger_wind
from bigb_stock.review.pa_features import compute_pa_features
from bigb_stock.review.skills import DEFAULT_A_SHARE_PA_SOP_NAME, SkillIndexEntry, SkillRegistry
from bigb_stock.review.sop import build_review_prompt
from bigb_stock.storage_pg.repo import InMemoryRepository, StockDimRecord

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def _make_series(base: float, step: float, *, count: int = 35, start_ymd: str = "20261001") -> list[dict[str, Any]]:
    start_dt = datetime.strptime(start_ymd, "%Y%m%d")
    bars: list[dict[str, Any]] = []
    price = base
    for i in range(count):
        td = (start_dt + timedelta(days=i)).strftime("%Y%m%d")
        o = round(price, 4)
        c = round(max(1.0, price + step + (0.03 if i % 2 == 0 else -0.01)), 4)
        h = round(max(o, c) + 0.12, 4)
        lo = round(min(o, c) - 0.08, 4)
        pc = round(bars[-1]["close"] if bars else o, 4)
        bars.append(
            {
                "trade_date": td,
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "pre_close": pc,
                "vol": 20_000.0 + i * 100.0,
                "amount_yuan": (20_000.0 + i * 100.0) * 100.0 * c,
                "pct_chg": round((c / pc - 1.0) * 100.0, 4),
                "amplitude_pct": round((h - lo) / pc * 100.0, 4),
                "turnover_rate": 2.4 if step > 0 else 0.7,
                "turnover_rate_f": 5.2 if step > 0 else 1.4,
            }
        )
        price = c
    return bars


def _seed_parquet_for_api(raw_dir: Path, bars: list[dict[str, Any]]) -> None:
    for b in bars:
        td = b["trade_date"]
        write_parquet_atomic(
            partition_path(raw_dir, "daily_kline", td),
            [
                {
                    "code": "000001",
                    "exchange": "SZ",
                    "asset_type": "stock",
                    "trade_date": td,
                    "open": b["open"],
                    "high": b["high"],
                    "low": b["low"],
                    "close": b["close"],
                    "pre_close": b["pre_close"],
                    "vol": b["vol"],
                    "amount_yuan": b["amount_yuan"],
                    "amplitude_pct": b["amplitude_pct"],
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
                    "turnover_rate": b["turnover_rate"],
                    "turnover_rate_f": b["turnover_rate_f"],
                    "float_share": 10_000.0,
                    "free_share": 5_000.0,
                }
            ],
        )


def test_case_knowledge_base_validation_frozen_snapshot_png_similarity_and_raw_diff(tmp_path: Path) -> None:
    # 1. Template schema validation (v1 required fields + extensible extra)
    with pytest.raises(ValueError, match="setup_summary"):
        validate_structured_content({"entry_logic": "a", "risk_control": "b"})
    with pytest.raises(ValueError, match="unsupported case template_version"):
        validate_structured_content({"setup_summary": "a", "entry_logic": "b", "risk_control": "c"}, template_version="v99")

    valid_sc = validate_structured_content(
        {
            "market_context": "主升浪初期",
            "setup_summary": "双布林带缩口后放量突破上轨",
            "entry_logic": "回踩 EMA20 出现 H2 阳线确认",
            "risk_control": "跌破 10.20 止损",
            "lesson": "自由换手 > 5% 时突破最干脆",
            "extra": {"sector_leader": True},
            "custom_user_field": "future_ready",
        }
    )
    assert valid_sc["extra"] == {"sector_leader": True} and valid_sc["custom_user_field"] == "future_ready"

    # 2. Save 2 contrasting cases (bull breakout vs bear breakdown) with frozen snapshot + dark PNG
    repo = InMemoryRepository()
    repo.upsert_stocks_dim(
        [
            StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main"),
            StockDimRecord(code="600519", exchange="SH", name="贵州茅台", area="贵州", industry="白酒", board="main"),
        ]
    )
    ws_dir = tmp_path / "workspace"
    svc = CaseService(repo, reader=None, workspace_dir=ws_dir)

    bull_bars = _make_series(10.0, +0.25, count=35)
    bear_bars = _make_series(25.0, -0.35, count=35)

    with pytest.raises(ValueError, match="start_date"):
        svc.save_case(
            {
                "code": "000001",
                "exchange": "SZ",
                "title": "bad dates",
                "start_date": "20261110",
                "end_date": "20261101",
                "structured_content": valid_sc,
            },
            bars=bull_bars,
        )

    c_bull = svc.save_case(
        {
            "code": "000001",
            "exchange": "SZ",
            "title": "强趋势突破经典正例",
            "start_date": bull_bars[0]["trade_date"],
            "end_date": bull_bars[-1]["trade_date"],
            "outcome_tag": "win",
            "tags": ["双布林带", "H2突破"],
            "template_version": DEFAULT_TEMPLATE_VERSION,
            "structured_content": valid_sc,
        },
        bars=bull_bars,
        market_sentiment={"limit_up_count": 78, "broken_rate_pct": 18.5},
        render_chart=True,
    )
    c_bear = svc.save_case(
        {
            "code": "600519",
            "exchange": "SH",
            "title": "阴跌破位反面教材",
            "start_date": bear_bars[0]["trade_date"],
            "end_date": bear_bars[-1]["trade_date"],
            "outcome_tag": "loss",
            "tags": ["破位"],
            "structured_content": {
                "setup_summary": "跌破EMA20无量阴跌",
                "entry_logic": "左侧盲目抄底",
                "risk_control": "未及时止损",
            },
        },
        bars=bear_bars,
        render_chart=True,
    )

    # Verify frozen feature_snapshot + frozen PNG on disk
    assert c_bull.feature_snapshot["boll_20_2_width_pct"] is not None
    assert c_bull.feature_snapshot["ema20_dist_pct"] > 0
    assert c_bull.feature_snapshot["turnover_rate_f"] == pytest.approx(5.2)
    assert c_bull.feature_snapshot["market_sentiment"]["limit_up_count"] == 78
    assert "pa_features" in c_bull.feature_snapshot
    png_path = Path(c_bull.chart_image_path)
    assert png_path.exists() and png_path.read_bytes().startswith(PNG_MAGIC)
    assert png_path.parent.name == "case_charts"

    # 3. Similarity matching ranks bull case #1 for a new bullish trend target
    query_bars = _make_series(14.0, +0.28, count=35)
    query_snap = extract_feature_snapshot(query_bars)
    matches = svc.match_similar_cases(query_snap, top_k=2)
    assert len(matches) == 2
    assert matches[0]["case"]["id"] == c_bull.id
    assert matches[0]["similarity"] > matches[1]["similarity"]

    # 4. Deterministic 0%-AI raw diff comparison table
    comp = build_case_comparison(query_snap, c_bull)
    assert comp["case_summary"]["id"] == c_bull.id
    assert len(comp["raw_diff_table"]) >= 8
    assert "| 指标 | 当前标的 | 历史案例 | 差值 (当前-案例) |" in comp["raw_markdown_table"]
    assert "current_pullback_state" in comp["pa_comparison"]

    # Patch & delete
    patched = svc.patch_case(c_bear.id, {"outcome_tag": "miss", "title": "修订标题"})
    assert patched.outcome_tag == "miss" and patched.title == "修订标题"
    assert svc.delete_case(c_bear.id) is True and svc.get_case(c_bear.id) is None


def test_skill_registry_hot_discovery_progressive_loading_and_wyckoff_routing(tmp_path: Path) -> None:
    skills_dir = tmp_path / "skills"
    skills_dir.mkdir()
    reg = SkillRegistry(skills_dir=skills_dir, include_builtin=True)

    # 1. Stage 1 index returns lightweight metadata ONLY (zero body field!)
    idx0 = reg.list_index()
    assert len(idx0) == 1 and isinstance(idx0[0], SkillIndexEntry)
    assert idx0[0].name == DEFAULT_A_SHARE_PA_SOP_NAME
    assert "body" not in idx0[0].to_dict()

    default_doc = reg.get_default_review_skill()
    assert len(default_doc.body) < 2500
    assert "T+1" in default_doc.body and "turnover_rate_f" in default_doc.body

    # 2. Hot-pluggable drop-in: write a new SKILL.md while registry is already instantiated (NO restart!)
    wyckoff_md = skills_dir / "wyckoff" / "SKILL.md"
    wyckoff_md.parent.mkdir(parents=True)
    wyckoff_md.write_text(
        """---
name: wyckoff
description: 威科夫吸筹派发与弹簧测试分析法
modes: [chat, review]
triggers: [威科夫, 弹簧, 吸筹, wyckoff]
default_for_review: false
---
# 威科夫 A 股实战检查清单
1. 识别吸筹区间（SC/AR/ST/Spring/SOS）。
2. 检查弹簧测试（Spring）缩量回踩与放量拉起。
""",
        encoding="utf-8",
    )

    # Immediately discoverable without recreating SkillRegistry!
    idx1 = reg.list_index(mode="chat")
    assert {e.name for e in idx1} == {DEFAULT_A_SHARE_PA_SOP_NAME, "wyckoff"}

    # 3. Routing "用威科夫看 000001" loads Stage-2 full body of wyckoff
    matched = reg.match_skill("用威科夫看 000001", mode="chat")
    assert matched is not None and matched.name == "wyckoff"
    assert "Spring" in matched.body and "威科夫" in matched.body

    # 4. Backward-compatible review/sop.py injection with pa_features + skill
    pick = DailyPick(
        symbol="000001.SZ",
        signal_date="20261204",
        rank=1,
        score=88.0,
        ranker_name="scorecard",
        name="平安银行",
        close=12.5,
    )
    bars = _make_series(10.0, +0.20, count=30)
    pa_rep = compute_pa_features(bars)
    anchors = {"close": 12.5, "atr14": 0.35, "ema20": 11.8}
    arch_cfg = {"default_stop_cap_pct": 10.0, "atr_stop_multiplier": 2.0}
    legacy_prompt = build_review_prompt(pick, anchors, "mid_small_elastic", arch_cfg)
    assert "000001.SZ" in legacy_prompt
    enriched_prompt = build_review_prompt(
        pick, anchors, "mid_small_elastic", arch_cfg, pa_features=pa_rep, skill=matched
    )
    assert "威科夫" in enriched_prompt and "pa_features" in enriched_prompt.lower()


def test_wind_mcp_readonly_trigger_gating_w1_citations_and_zero_raw_writes(tmp_path: Path) -> None:
    # 1. Trigger gating accuracy
    assert should_trigger_wind("用wind查一下000001最近有没有减持公告") is True
    assert should_trigger_wind("帮我财报排雷 600519") is True
    assert should_trigger_wind("wind扫雷 300750") is True
    assert should_trigger_wind("看看 000001 今天 8分钟 K线和双布林带") is False
    assert should_trigger_wind("把 000001 加入自选，止损 9.8") is False

    # 2. WindMCPIntelClient over mocked JSON-RPC HTTP transport -> [W1]/[W2] citations, read_only=True
    rpc_calls: list[dict[str, Any]] = []

    def wind_rpc_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        rpc_calls.append(body)
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {
                    "items": [
                        {
                            "ann_date": "2026-12-03",
                            "category": "减持公告",
                            "title": "持股5%以上股东计划减持不超过1%股份",
                            "ratio_pct": 1.0,
                        },
                        {
                            "ann_date": "20261120",
                            "category": "业绩预告",
                            "title": "2026年度净利润预增15%-25%",
                            "yoy_low": 15.0,
                        },
                    ]
                },
            },
        )

    wind_http = httpx.Client(transport=httpx.MockTransport(wind_rpc_handler))
    wind = WindMCPIntelClient(endpoint_url="https://wind.local/mcp", token="w-tok", http_client=wind_http)
    res = wind.query("000001.SZ", topic="risk_check", trade_date="20261204")
    assert res["ok"] is True and res["read_only"] is True and res["source"] == "wind_mcp"
    assert len(res["items"]) == 2
    assert res["items"][0]["id"] == "W1" and res["items"][0]["citation"] == "[W1]"
    assert res["items"][0]["ann_date"] == "20261203"
    assert "[W1] (20261203) [减持公告]" in res["cited_summary_lines"][0]

    # 3. BotToolRegistry strict gating + ZERO writes to data/raw/
    raw_dir = tmp_path / "raw"
    bars = _make_series(10.0, +0.15, count=25)
    _seed_parquet_for_api(raw_dir, bars)

    def _snapshot_raw_tree(root: Path) -> list[tuple[str, int, int]]:
        return sorted(
            (str(p.relative_to(root)), p.stat().st_size, p.stat().st_mtime_ns)
            for p in root.rglob("*")
            if p.is_file()
        )

    before_tree = _snapshot_raw_tree(raw_dir)
    repo = InMemoryRepository()
    repo.upsert_stocks_dim([StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main")])
    cfg = AppConfig(bigb_home=tmp_path, raw_dir=raw_dir, workspace_dir=tmp_path / "ws", skills_dir=tmp_path / "skills")
    tools = BotToolRegistry()

    # Normal query -> MUST skip Wind without making any RPC call!
    rpc_calls.clear()
    ctx_normal = BotToolContext(
        cfg=cfg,
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        skill_registry=SkillRegistry(skills_dir=tmp_path / "skills"),
        wind_client=wind,
        user_text="帮我看看 000001 日线形态",
    )
    skip_res = tools.execute(ctx_normal, "wind_risk_check", {"symbol": "000001.SZ"})
    assert skip_res["ok"] is False and skip_res["skipped"] is True and len(rpc_calls) == 0

    # Explicit "用wind" query -> triggers Wind RPC and injects [W1] citation into raw_fact_blocks
    ctx_wind = BotToolContext(
        cfg=cfg,
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        skill_registry=SkillRegistry(skills_dir=tmp_path / "skills"),
        wind_client=wind,
        user_text="用wind扫雷一下 000001",
    )
    ok_res = tools.execute(ctx_wind, "wind_risk_check", {"symbol": "000001.SZ"})
    assert ok_res["ok"] is True and len(rpc_calls) == 1
    assert any("[W1]" in b for b in ctx_wind.artifacts.raw_fact_blocks)

    # Zero writes to data/raw/
    assert _snapshot_raw_tree(raw_dir) == before_tree
    wind_http.close()


def test_m4_m7_all_13_fastapi_endpoints(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    ws_dir = tmp_path / "workspace"
    skills_dir = tmp_path / "skills"
    skills_dir.mkdir(parents=True)

    bars = _make_series(10.0, +0.20, count=35)
    _seed_parquet_for_api(raw_dir, bars)

    repo = InMemoryRepository()
    repo.upsert_stocks_dim([StockDimRecord(code="000001", exchange="SZ", name="平安银行", area="深圳", industry="银行", board="main")])

    class _FakeLLM:
        def __init__(self, provider: str, model: str) -> None:
            self.config = LLMSlotConfig(provider=provider, model=model, api_key="k", thinking_level="medium")  # type: ignore[arg-type]

        def generate(self, messages: Any, **kwargs: Any) -> LLMResponse:
            return LLMResponse(
                text="AI 视觉复盘：双布林带开口向上，留意回踩买区。",
                usage=LLMUsage(120, 40, 160),
                provider=self.config.provider,
                model=self.config.model,
            )

        def list_models(self) -> list[ModelInfo]:
            return [ModelInfo(id=self.config.model, provider=self.config.provider, supports_vision=True, supports_thinking=True)]

    llm_router = DualSlotLLMRouter(chat_llm=_FakeLLM("openai", "gpt-4.1"), vision_llm=_FakeLLM("gemini", "gemini-2.5-pro"))
    wind_client = WindMCPIntelClient(
        transport_fn=lambda tool, args: {
            "items": [{"ann_date": "20261203", "category": "公告", "title": "经营情况正常", "detail": "ok"}]
        }
    )

    def _ilink_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/get_bot_qrcode"):
            return httpx.Response(200, json={"qrcode": "qr-1", "qrcode_img_content": "https://qr.local/1", "expires_in": 300})
        if req.url.path.endswith("/get_qrcode_status"):
            return httpx.Response(
                200,
                json={"status": "confirmed", "bot_token": "tok-123", "ilink_bot_id": "b1", "ilink_user_id": "u1"},
            )
        return httpx.Response(200, json={})

    ilink_http = httpx.Client(transport=httpx.MockTransport(_ilink_handler))
    ilink = ILinkClient(http_client=ilink_http)

    cfg = AppConfig(
        bigb_home=tmp_path,
        raw_dir=raw_dir,
        workspace_dir=ws_dir,
        plugins_dir=tmp_path / "plugins",
        skills_dir=skills_dir,
        web=WebConfig(web_public_enabled=False),
    )
    auth_mgr = AuthManager(auth_password="pw", jwt_secret="secret-key-for-m4-m7-api-tests-32bytes")

    app = create_app(
        cfg=cfg,
        src_cfg=SourcesConfig(tushare_tier="pro"),
        repo=repo,
        reader=PointInTimeReader(raw_dir),
        auth_manager=auth_mgr,
        llm_router=llm_router,
        skill_registry=SkillRegistry(skills_dir=skills_dir),
        wind_client=wind_client,
        case_service=CaseService(repo, reader=PointInTimeReader(raw_dir), workspace_dir=ws_dir),
        ilink_client=ilink,
        web_public_enabled=False,
    )
    client = TestClient(app)
    tok = client.post("/api/v1/auth/login", json={"password": "pw"}).json()["access_token"]
    hdrs = {"Authorization": f"Bearer {tok}"}

    # 1. GET /api/v1/llm/models
    r_m = client.get("/api/v1/llm/models", params={"slot": "all"}, headers=hdrs)
    assert r_m.status_code == 200
    assert r_m.json()["models"]["chat"][0]["id"] == "gpt-4.1"
    assert r_m.json()["models"]["vision"][0]["id"] == "gemini-2.5-pro"

    # 2. GET/POST/DELETE /api/v1/chart-presets
    assert client.get("/api/v1/chart-presets", headers=hdrs).json()["count"] >= 1
    r_cp = client.post(
        "/api/v1/chart-presets",
        json={
            "name": "dual_boll_hv",
            "is_default": False,
            "timeframe": "1D",
            "instances": [
                {"instance_id": "b1", "template_id": "BOLL", "params": {"length": 20, "mult": 1.0}},
                {"instance_id": "b2", "template_id": "BOLL", "params": {"length": 20, "mult": 2.0}},
                {"instance_id": "hv20", "template_id": "HV", "params": {"length": 20}},
            ],
        },
        headers=hdrs,
    )
    assert r_cp.status_code == 200 and r_cp.json()["preset"]["name"] == "dual_boll_hv"
    assert client.delete("/api/v1/chart-presets/dual_boll_hv", headers=hdrs).status_code == 200

    # 3. POST /api/v1/indicators/run
    r_ind = client.post(
        "/api/v1/indicators/run",
        json={"code": "000001", "exchange": "SZ", "tf": "1D", "preset": "default"},
        headers=hdrs,
    )
    assert r_ind.status_code == 200
    assert len(r_ind.json()["overlays"]) == 4 and len(r_ind.json()["panes"]) == 1

    # 4. GET /api/v1/bars/{exchange}/{code}/chart.png
    r_png = client.get("/api/v1/bars/SZ/000001/chart.png", params={"tf": "1D"}, headers=hdrs)
    assert r_png.status_code == 200 and r_png.headers["content-type"] == "image/png"
    assert r_png.content.startswith(PNG_MAGIC)

    # 5-7. Cases CRUD + match-similar + compare
    r_c = client.post(
        "/api/v1/cases",
        json={
            "code": "000001",
            "exchange": "SZ",
            "title": "API 经典案例",
            "start_date": bars[0]["trade_date"],
            "end_date": bars[-1]["trade_date"],
            "outcome_tag": "win",
            "tags": ["双布林带"],
            "structured_content": {
                "setup_summary": "沿上轨推升",
                "entry_logic": "EMA20回踩阳线",
                "risk_control": "跌破止损",
            },
        },
        headers=hdrs,
    )
    assert r_c.status_code == 200, r_c.text
    cid = r_c.json()["case"]["id"]
    assert Path(r_c.json()["case"]["chart_image_path"]).exists()
    assert client.get("/api/v1/cases", headers=hdrs).json()["count"] == 1
    assert client.get(f"/api/v1/cases/{cid}", headers=hdrs).status_code == 200
    assert client.patch(f"/api/v1/cases/{cid}", json={"title": "API 案例修订"}, headers=hdrs).json()["case"]["title"] == "API 案例修订"

    r_sim = client.post("/api/v1/cases/match-similar", json={"code": "000001", "exchange": "SZ", "top_k": 3}, headers=hdrs)
    assert r_sim.status_code == 200 and r_sim.json()["count"] == 1 and r_sim.json()["matches"][0]["similarity"] > 0.9

    r_cmp = client.post("/api/v1/cases/compare", json={"code": "000001", "exchange": "SZ", "case_id": cid}, headers=hdrs)
    assert r_cmp.status_code == 200 and len(r_cmp.json()["raw_diff_table"]) >= 8

    # 8. GET /api/v1/skills (hot drop-in verified through API!)
    (skills_dir / "chanlun").mkdir()
    (skills_dir / "chanlun" / "SKILL.md").write_text(
        "---\nname: chanlun\ndescription: 缠论中枢笔段\nmodes: [chat, review]\ntriggers: [缠论]\n---\n# 缠论规则\n三买确认。",
        encoding="utf-8",
    )
    r_sk = client.get("/api/v1/skills", headers=hdrs)
    assert r_sk.status_code == 200 and any(s["name"] == "chanlun" for s in r_sk.json()["skills"])
    assert all("body" not in s for s in r_sk.json()["skills"])
    r_sk_doc = client.get("/api/v1/skills", params={"name": "chanlun"}, headers=hdrs)
    assert r_sk_doc.status_code == 200 and "三买确认" in r_sk_doc.json()["skill"]["body"]

    # 9. POST /api/v1/ai/review/{exchange}/{code}
    r_rev = client.post(
        "/api/v1/ai/review/SZ/000001",
        json={"tf": "1D", "skill_name": "chanlun", "include_wind": True},
        headers=hdrs,
    )
    assert r_rev.status_code == 200
    rev_data = r_rev.json()
    assert rev_data["skill"]["name"] == "chanlun"
    assert rev_data["llm"]["used_llm"] is True and rev_data["chart_png_bytes"] > 10_000
    assert rev_data["raw_facts"]["wind_intel"]["items"][0]["citation"] == "[W1]"

    # 10. POST /api/v1/ai/wind-check
    r_w = client.post("/api/v1/ai/wind-check", json={"symbol": "000001.SZ", "topic": "risk_check"}, headers=hdrs)
    assert r_w.status_code == 200 and r_w.json()["read_only"] is True and r_w.json()["items"][0]["citation"] == "[W1]"

    # 11-13. WeChat iLink status / qrcode / poll
    assert client.get("/api/v1/channels/wechat/status", headers=hdrs).json()["connected"] is False
    r_qr = client.post("/api/v1/channels/wechat/qrcode", json={"bot_type": "3"}, headers=hdrs)
    assert r_qr.status_code == 200 and r_qr.json()["qrcode"] == "qr-1"
    r_poll = client.post("/api/v1/channels/wechat/qrcode/poll", json={"qrcode": "qr-1"}, headers=hdrs)
    assert r_poll.status_code == 200 and r_poll.json()["connected"] is True
    assert client.get("/api/v1/channels/wechat/status", headers=hdrs).json()["connected"] is True

    # Delete case cleanly
    assert client.delete(f"/api/v1/cases/{cid}", headers=hdrs).status_code == 200
    ilink_http.close()


def test_wind_mcp_streamable_http_sse_handshake_discovery_and_redaction(tmp_path: Path) -> None:
    """验证 Wind AliceMarket 标准 Streamable HTTP + SSE 握手、工具自动发现、参数适配、只读守卫与密钥脱敏。"""
    methods_seen: list[str] = []
    call_records: list[tuple[dict[str, Any], dict[str, str]]] = []
    fake_secret = "ak_wind_super_secret_token_987654321"

    def sse_wind_handler(req: httpx.Request) -> httpx.Response:
        assert req.headers.get("authorization") == f"Bearer {fake_secret}"
        assert "text/event-stream" in req.headers.get("accept", "")
        body = json.loads(req.content.decode("utf-8"))
        method = body.get("method", "")
        methods_seen.append(method)

        if method == "initialize":
            sse_payload = (
                "event: message\n"
                + "data: "
                + json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {
                            "protocolVersion": "2025-03-26",
                            "serverInfo": {"name": "vserver_wind_tools", "version": "1.2.0"},
                            "capabilities": {"tools": {}},
                        },
                    }
                )
                + "\n\n"
            )
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream", "Mcp-Session-Id": "sess-wind-001"},
                text=sse_payload,
            )

        if method == "notifications/initialized":
            assert req.headers.get("mcp-session-id") == "sess-wind-001"
            return httpx.Response(202)

        if method == "tools/list":
            assert req.headers.get("mcp-session-id") == "sess-wind-001"
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {
                        "tools": [
                            {
                                "name": "get_company_announcements",
                                "description": "查询上市公司公告与监管披露",
                                "inputSchema": {
                                    "type": "object",
                                    "required": ["wind_code"],
                                    "properties": {
                                        "wind_code": {"type": "string", "description": "Wind代码 如 000001.SZ"},
                                        "start_date": {"type": "string", "description": "开始日期 YYYY-MM-DD"},
                                        "end_date": {"type": "string", "description": "结束日期 YYYY-MM-DD"},
                                        "limit": {"type": "integer"},
                                    },
                                },
                            },
                            {
                                "name": "get_stock_events",
                                "description": "查询个股减持/质押/重大事件风险",
                                "inputSchema": {
                                    "type": "object",
                                    "required": ["wind_codes"],
                                    "properties": {
                                        "wind_codes": {"type": "array", "items": {"type": "string"}},
                                        "start_date": {"type": "string", "description": "开始日期 YYYYMMDD"},
                                        "end_date": {"type": "string", "description": "结束日期 YYYYMMDD"},
                                    },
                                },
                            },
                            {
                                "name": "delete_watchlist_item",
                                "description": "非只读危险工具（应被守卫忽略）",
                                "inputSchema": {"type": "object", "properties": {}},
                            },
                        ]
                    },
                },
            )

        if method == "tools/call":
            assert req.headers.get("mcp-session-id") == "sess-wind-001"
            call_records.append((body["params"], dict(req.headers)))
            tname = body["params"]["name"]
            if tname == "get_company_announcements":
                payload_text = json.dumps(
                    {
                        "data": [
                            {
                                "publish_date": "2026-12-03",
                                "notice_type": "减持计划",
                                "notice_title": "关于持股5%以上股东减持股份预披露公告",
                                "ratio": 0.85,
                            }
                        ]
                    },
                    ensure_ascii=False,
                )
            else:
                payload_text = json.dumps(
                    {
                        "events": [
                            {
                                "event_date": "20261128",
                                "event_type": "质押提醒",
                                "event_desc": "控股股东部分股份补充质押",
                            }
                        ]
                    },
                    ensure_ascii=False,
                )
            sse_call = (
                "event: message\n"
                + "data: "
                + json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {"content": [{"type": "text", "text": payload_text}], "isError": False},
                    },
                    ensure_ascii=False,
                )
                + "\n\n"
            )
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=sse_call)

        raise AssertionError(f"unexpected method: {method}")

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True)
    mcp_toml = cfg_dir / "mcp_servers.toml"
    mcp_toml.write_text(
        '[[servers]]\n'
        'name = "wind_alice"\n'
        'transport = "streamable_http"\n'
        'url = "https://mcp.wind.com.cn/vserver_wind_tools/mcp/"\n'
        'token_env = "BIGB_WIND_MCP_TOKEN"\n'
        'timeout_sec = 15.0\n'
        'enabled = true\n',
        encoding="utf-8",
    )

    cfg = AppConfig(
        bigb_home=tmp_path,
        raw_dir=tmp_path / "raw",
        workspace_dir=tmp_path / "ws",
        skills_dir=tmp_path / "skills",
        mcp_config_path=mcp_toml,
        wind_mcp_token=fake_secret,
    )
    http_client = httpx.Client(transport=httpx.MockTransport(sse_wind_handler))
    wind = WindMCPIntelClient.from_app_config(cfg, http_client=http_client)

    # 1. Status must NEVER expose secret token text
    st = wind.status_dict()
    assert st["enabled"] is True and st["token_configured"] is True
    assert fake_secret not in json.dumps(st)

    # 2. Ping executes initialize + notifications/initialized + tools/list
    ping_res = wind.ping()
    assert ping_res["ok"] is True
    assert ping_res["results"][0]["session_established"] is True
    assert ping_res["results"][0]["tools_count"] == 3
    assert "get_company_announcements" in ping_res["results"][0]["matched_risk_tools"]
    assert "delete_watchlist_item" not in ping_res["results"][0]["matched_risk_tools"]

    # 3. Query dynamically maps schemas (string vs array, YYYY-MM-DD vs YYYYMMDD) and returns [W1]/[W2]
    q_res = wind.query("000001.SZ", topic="risk_check", trade_date="20261204", lookback_days=30)
    assert q_res["ok"] is True and q_res["read_only"] is True
    assert set(q_res["tools_used"]) == {"get_company_announcements", "get_stock_events"}
    assert len(q_res["items"]) == 2
    assert q_res["items"][0]["citation"] == "[W1]" and q_res["items"][0]["ann_date"] == "20261203"
    assert q_res["items"][1]["citation"] == "[W2]" and q_res["items"][1]["ann_date"] == "20261128"

    called_by_name = {params["name"]: params["arguments"] for params, _ in call_records}
    assert called_by_name["get_company_announcements"]["wind_code"] == "000001.SZ"
    assert called_by_name["get_company_announcements"]["end_date"] == "2026-12-04"
    assert called_by_name["get_stock_events"]["wind_codes"] == ["000001.SZ"]
    assert called_by_name["get_stock_events"]["end_date"] == "20261204"
    assert "initialize" in methods_seen and "notifications/initialized" in methods_seen and "tools/list" in methods_seen

    # 4. Read-only guard rejects mutating tool names
    with pytest.raises(ValueError, match="non-read-only"):
        wind.call_tool("delete_watchlist_item", {})

    # 5. Error responses must redact secret tokens
    def err_handler(req: httpx.Request) -> httpx.Response:
        raise RuntimeError(f"upstream rejected Bearer {fake_secret}")

    err_http = httpx.Client(transport=httpx.MockTransport(err_handler))
    wind_err = WindMCPIntelClient(
        endpoint_url="https://mcp.wind.com.cn/vserver_wind_tools/mcp/",
        token=fake_secret,
        http_client=err_http,
    )
    bad = wind_err.query("000001.SZ")
    assert bad["ok"] is False
    assert fake_secret not in (bad["error"] or "")
    assert "***REDACTED***" in (bad["error"] or "")

    http_client.close()
    err_http.close()


def test_api_wires_wind_from_mcp_servers_toml_and_exposes_redacted_status(tmp_path: Path) -> None:
    """验证 create_app 自动按 cfg.mcp_config_path 加载 Wind 配置且 /api/v1/ai/wind-status 不泄露密钥。"""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True)
    mcp_toml = cfg_dir / "mcp_servers.toml"
    mcp_toml.write_text(
        '[[servers]]\n'
        'name = "wind_alice"\n'
        'transport = "streamable_http"\n'
        'url = "https://mcp.wind.com.cn/vserver_wind_tools/mcp/"\n'
        'token_env = "BIGB_WIND_MCP_TOKEN"\n'
        'enabled = true\n',
        encoding="utf-8",
    )
    fake_secret = "ak_api_status_secret_123456"
    cfg = AppConfig(
        bigb_home=tmp_path,
        raw_dir=raw_dir,
        workspace_dir=tmp_path / "ws",
        skills_dir=tmp_path / "skills",
        mcp_config_path=mcp_toml,
        wind_mcp_token=fake_secret,
    )
    auth = AuthManager(auth_password="pw-test-1234", jwt_secret="jwt-test-secret-0123456789-32bytes")
    app = create_app(cfg=cfg, repo=InMemoryRepository(), auth_manager=auth)
    assert app.state.wind_client.enabled is True
    assert app.state.wind_client.endpoint_url == "https://mcp.wind.com.cn/vserver_wind_tools/mcp/"

    client = TestClient(app)
    token = client.post("/api/v1/auth/login", json={"password": "pw-test-1234"}).json()["access_token"]
    r_st = client.get("/api/v1/ai/wind-status", headers={"Authorization": f"Bearer {token}"})
    assert r_st.status_code == 200
    body = r_st.json()
    assert body["enabled"] is True and body["token_configured"] is True
    assert body["servers"][0]["url"] == "https://mcp.wind.com.cn/vserver_wind_tools/mcp/"
    assert fake_secret not in r_st.text


def test_cli_wind_status_reports_redacted_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 `bigb wind status` 正确读取 BIGB_HOME/config/mcp_servers.toml 且永不泄露明文密钥。"""
    from click.testing import CliRunner

    from bigb_stock.cli import cli

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True)
    fake_secret = "ak_cli_wind_secret_never_print_me_999"
    (cfg_dir / "secrets.env").write_text(f"BIGB_WIND_MCP_TOKEN={fake_secret}\n", encoding="utf-8")
    (cfg_dir / "mcp_servers.toml").write_text(
        '[[servers]]\n'
        'name = "wind_alice"\n'
        'transport = "streamable_http"\n'
        'url = "https://mcp.wind.com.cn/vserver_wind_tools/mcp/"\n'
        'token_env = "BIGB_WIND_MCP_TOKEN"\n'
        'enabled = true\n',
        encoding="utf-8",
    )
    monkeypatch.delenv("BIGB_WIND_MCP_TOKEN", raising=False)
    runner = CliRunner()
    res = runner.invoke(cli, ["--home", str(tmp_path), "wind", "status"])
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["enabled"] is True and data["token_configured"] is True
    assert data["servers"][0]["name"] == "wind_alice"
    assert fake_secret not in res.output


def test_wind_alice_two_step_meta_gateway_search_and_call_tool() -> None:
    """验证 Wind AliceMarket 两步元网关（market_search_tools columnNames/rows -> market_call_tool）完整闭环。"""
    import httpx

    fake_token = "ak_alice_meta_gateway_test_token_999"
    dispatched: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == f"Bearer {fake_token}"
        payload = json.loads(request.content.decode("utf-8"))
        method = payload.get("method")
        rid = payload.get("id")
        if method == "initialize":
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "serverInfo": {"name": "wind-mcp-streamable-http-stateless", "version": "1.25.0"},
                    },
                },
            )
        if method == "notifications/initialized":
            return httpx.Response(202, text="")
        if method == "tools/list":
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {
                        "tools": [
                            {
                                "name": "market_search_tools",
                                "description": "查找 Wind 金融数据工具",
                                "inputSchema": {
                                    "type": "object",
                                    "required": ["question"],
                                    "properties": {"question": {"type": "string"}, "topK": {"type": "integer"}},
                                },
                            },
                            {
                                "name": "market_call_tool",
                                "description": "调用 Wind 工具",
                                "inputSchema": {
                                    "type": "object",
                                    "required": ["toolName", "arguments"],
                                    "properties": {"toolName": {"type": "string"}, "arguments": {"type": "object"}},
                                },
                            },
                        ]
                    },
                },
            )
        if method == "tools/call":
            tname = payload["params"]["name"]
            targs = payload["params"]["arguments"]
            dispatched.append((tname, targs))
            if tname == "market_search_tools":
                catalog_payload = {
                    "columnNames": ["toolName", "serverId", "score", "description", "params"],
                    "rows": [
                        [
                            "get_company_announcements",
                            "vserver_financial_docs",
                            "0.87",
                            "检索上市公司公告文本",
                            {
                                "type": "object",
                                "required": ["query"],
                                "properties": {
                                    "query": {"type": "string"},
                                    "top_k": {"type": "integer", "maximum": 20},
                                },
                            },
                        ],
                        [
                            "stock_get_company_updates",
                            "vserver_stock_research",
                            "0.42",
                            "按股票代码汇总公司近期事件、公告与最新动态",
                            {
                                "type": "object",
                                "required": ["windCode"],
                                "additionalProperties": False,
                                "properties": {"windCode": {"type": "string"}},
                            },
                        ],
                        [
                            "company_get_abnormal_operation",
                            "vserver_company_data",
                            "0.10",
                            "查询企业经营异常（需企业全称）",
                            {
                                "type": "object",
                                "required": ["companyKey"],
                                "properties": {"companyKey": {"type": "string"}},
                            },
                        ],
                    ],
                }
                return httpx.Response(
                    200,
                    json={
                        "jsonrpc": "2.0",
                        "id": rid,
                        "result": {"content": [{"type": "text", "text": json.dumps(catalog_payload, ensure_ascii=False)}]},
                    },
                )
            if tname == "market_call_tool":
                inner_name = targs["toolName"]
                inner_args = targs["arguments"]
                if inner_name == "get_company_announcements":
                    assert "002667.SZ" in inner_args["query"] and "威领股份" in inner_args["query"]
                    return httpx.Response(
                        200,
                        json={
                            "jsonrpc": "2.0",
                            "id": rid,
                            "result": {
                                "content": [
                                    {
                                        "type": "text",
                                        "text": json.dumps(
                                            {
                                                "columnNames": ["publish_date", "title", "category"],
                                                "rows": [["2026-12-01", "关于股东减持计划进展公告", "减持公告"]],
                                            },
                                            ensure_ascii=False,
                                        ),
                                    }
                                ]
                            },
                        },
                    )
                if inner_name == "stock_get_company_updates":
                    assert inner_args == {"windCode": "002667.SZ"}
                    return httpx.Response(
                        200,
                        json={
                            "jsonrpc": "2.0",
                            "id": rid,
                            "result": {
                                "content": [
                                    {
                                        "type": "text",
                                        "text": json.dumps(
                                            {
                                                "recentEvent": [
                                                    {
                                                        "abstract": "退市风险提示与控股股东增持综述",
                                                        "content": "## 综合拆解\n- 资金面活跃\n- 净资产承压",
                                                    }
                                                ],
                                                "events": [
                                                    {"event_date": "2026-12-04", "title": "互动易回应锂矿产能进展"}
                                                ],
                                            },
                                            ensure_ascii=False,
                                        ),
                                    }
                                ]
                            },
                        },
                    )
        raise AssertionError(f"Unexpected MCP call: {payload}")

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    try:
        wind = WindMCPIntelClient(
            endpoint_url="https://mcp.wind.com.cn/vserver_wind_tools/mcp/",
            token=fake_token,
            http_client=http_client,
        )
        ping_res = wind.ping()
        assert ping_res["ok"] is True
        assert ping_res["results"][0]["gateway_mode"] == "alice_meta"
        assert set(ping_res["results"][0]["matched_risk_tools"]) == {
            "get_company_announcements",
            "stock_get_company_updates",
        }
        assert "company_get_abnormal_operation" not in ping_res["results"][0]["matched_risk_tools"]

        q_res = wind.query("002667.SZ", topic="risk_check", trade_date="20261206", stock_name="威领股份")
        assert q_res["ok"] is True
        assert set(q_res["tools_used"]) == {"get_company_announcements", "stock_get_company_updates"}
        assert len(q_res["items"]) == 3
        assert q_res["items"][0]["citation"] == "[W1]"
        assert "减持计划" in q_res["items"][0]["title"]
        assert q_res["items"][1]["category"] == "recentEvent"
        assert "退市风险提示" in q_res["items"][1]["title"]
        assert "## 综合拆解" in q_res["items"][1]["raw_fields"]["content"]
        assert q_res["items"][2]["citation"] == "[W3]"
        assert "锂矿产能" in q_res["items"][2]["title"]
        assert any(t == "market_call_tool" for t, _ in dispatched)

        # 空元信息壳子绝不应被误当成 "Wind项#1" 返回
        assert WindMCPIntelClient._extract_raw_records({"queryDate": "2026-12-06", "matchedCount": 0, "message": "无数据"}) == []
    finally:
        http_client.close()
