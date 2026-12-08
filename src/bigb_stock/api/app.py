"""bigb-api FastAPI 业务接口与暗色 Web 终端托管主入口。

架构定位与数据边界：
- 作为四容器架构中的业务网关层（`bigb-api`，内存预算 1GB），向 Web 终端、CLI 与外部客户端暴露统一 RESTful API。
- **第一层（只读行情湖）**：经 `PointInTimeReader` 与 `bars_service` 只读读取 `data/raw/`（容器以 `:ro` 挂载），绝不回写。
- **第二层（外部只读情报）**：Wind MCP 仅通过显式端点 `/api/v1/ai/wind-check` 或复盘显式开启时调用，不污染行情湖。
- **第三层（PostgreSQL 业务单库）**：自选股、价位审计、图表预设、自定义 DSL 指标、案例知识库与登录会话统一通过 `BigBRepository` 读写。

安全防线：
1. 全站挂载 `PrivateNetworkGuardMiddleware`：当 `web_public_enabled=false` 时拒绝一切公网 IP（含反代穿透识别）。
2. 除 `/api/v1/health`、`/api/v1/auth/login` 与静态页外，全部业务接口强制依赖 `require_auth`（Bearer Token / HttpOnly Cookie 双通道 JWT 校验）。
3. 自选股每次写操作均先通过导出价位预检，写库成功后立即原子同步 `manual_watch.json` 供盘中盯盘容器热加载。
4. AI 复盘返回结构强制拆分 `raw_facts`（0% AI 参与原值）与 `ai_commentary`（模型解读），并在 LLM 异常时自动降级保留客观原值。
"""

from __future__ import annotations

import hashlib
import os
import re
import threading
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.responses import FileResponse, HTMLResponse
from loguru import logger

from bigb_stock.api.auth import (
    ACCESS_COOKIE_NAME,
    AuthManager,
    PrivateNetworkGuardMiddleware,
    extract_client_ip,
    require_auth,
)
from bigb_stock.api.bars_service import (
    IntradayBarProvider,
    collect_lake_status,
    load_resampled_bars,
    query_dataset_rows,
)
from bigb_stock.api.schemas import (
    AIReviewRequest,
    CaseCompareRequest,
    CaseCreateRequest,
    CaseMatchSimilarRequest,
    CasePatchRequest,
    ChartPresetUpsert,
    CustomIndicatorUpsert,
    DslRunRequest,
    DslTranslateRequest,
    IndicatorRunRequest,
    LLMConfigUpdateRequest,
    LoginRequest,
    LoginResponse,
    ThsCookieRequest,
    WatchImportPreviewRequest,
    WatchItemCreate,
    WatchItemPatch,
    WeChatQRCodePollRequest,
    WeChatQRCodeRequest,
    WindCheckRequest,
)
from bigb_stock.bot.ilink import ILinkClient
from bigb_stock.cases import CaseService, extract_feature_snapshot
from bigb_stock.core.config import AppConfig, SourcesConfig, load_app_config, load_sources_config
from bigb_stock.core.pit_reader import PointInTimeReader
from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.indicators import (
    DEFAULT_DUAL_BOLL_INSTANCES,
    DSLError,
    IndicatorInstance,
    TdxIntradayProvider,
    compute_indicators,
    evaluate_dsl,
    parse_dsl,
    parse_timeframe,
    render_pro_chart_png,
    translate_formula_to_dsl,
)
from bigb_stock.plugins import PluginRegistry, discover_plugins
from bigb_stock.plugins.builtin.ths_watchlist import (
    ThsWatchlistSyncService,
    resolve_ths_encryption_key,
)
from bigb_stock.review import (
    DualSlotLLMRouter,
    SkillRegistry,
    WindMCPIntelClient,
    compute_pa_features,
    should_trigger_wind,
)
from bigb_stock.storage_pg import (
    BigBRepository,
    PostgresRepository,
    WatchItemRecord,
    export_manual_watch_json,
    preview_watchlist_import,
    resolve_pg_dsn,
    validate_watch_item_for_export,
)


def _find_recent_review_reports(cfg: AppConfig, code: str, full_code: str, limit: int = 5) -> list[dict[str, Any]]:
    """扫描工作区与产物目录，按文件名倒序读取指定标的最近 `limit` 份 Markdown 历史复盘报告。"""
    candidates: list[Path] = []
    for base in (cfg.workspace_dir / "review_reports", cfg.artifacts_dir / "reviews"):
        if not base.exists():
            continue
        for md in sorted(base.rglob("*.md"), reverse=True):
            name = md.name
            if full_code in name or code in name:
                candidates.append(md)
                if len(candidates) >= limit:
                    break
    out: list[dict[str, Any]] = []
    for p in candidates[:limit]:
        try:
            content = p.read_text(encoding="utf-8")
        except Exception:
            continue
        out.append({"file": p.name, "path": str(p), "content": content})
    return out


def _resolve_watch_ref(repo: BigBRepository, item_ref: str) -> tuple[str, str]:
    """将单段路径引用 `item_ref` 解析为 `(code, exchange)`：短数字视为自选主键 ID，否则按证券代码规范化。"""
    raw = str(item_ref or "").strip()
    if raw.isdigit() and len(raw) < 6:
        # 少于 6 位的纯数字不会与 A 股 6 位证券代码冲突，按数据库自增主键查询
        rec = repo.get_watch_item_by_id(int(raw))
        if rec is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Watch item id={raw} not found")
        return rec.code, rec.exchange
    try:
        sym = SymbolNormalizer.normalize(raw)
        return sym.code, sym.exchange
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


# 路由级统一 JWT/Cookie 鉴权依赖单例
_AUTH_DEP = Depends(require_auth)
# 兼容不同 Starlette/FastAPI 版本对 HTTP 422 常量名的差异
_HTTP_422 = getattr(status, "HTTP_422_UNPROCESSABLE_CONTENT", 422)


def _validate_candidate_for_export(candidate: WatchItemRecord) -> None:
    """对启用状态的自选股候选记录预检 `manual_watch.json` 导出规则（如止损/买区价位逻辑），不合法则抛 422。"""
    if not candidate.enabled:
        return
    errors = validate_watch_item_for_export(candidate)
    if errors:
        raise HTTPException(
            status_code=_HTTP_422,
            detail="; ".join(errors),
        )


_HTML_ASSET_RE = re.compile(r"""((?:href|src)=["']/assets/(?:js|styles)/[A-Za-z0-9_./-]+)(?:\?[^"']*)?(["'])""")
_JS_REL_IMPORT_RE = re.compile(r"""(from\s+["']\./[A-Za-z0-9_.-]+\.js)(?:\?[^"']*)?(["'])""")


def _resolve_web_dir(explicit: str | Path | None) -> Path:
    """解析 Web 终端静态资源根目录：显式传参 > 环境变量 `BIGB_WEB_DIR` > 仓库根目录 `web/`。"""
    if explicit is not None:
        return Path(explicit).resolve()
    env_dir = os.environ.get("BIGB_WEB_DIR", "").strip()
    if env_dir:
        return Path(env_dir).resolve()
    return (Path(__file__).resolve().parents[3] / "web").resolve()


def _compute_web_asset_version(web_dir: Path) -> str:
    """根据 `web/` 下业务前端文件的路径、大小与修改时间生成短内容指纹，彻底杜绝 Safari ES 模块跨版缓存串台。"""
    h = hashlib.sha1()
    if web_dir.is_dir():
        for p in sorted(web_dir.rglob("*")):
            if not p.is_file() or "vendor" in p.parts:
                continue
            st = p.stat()
            h.update(f"{p.relative_to(web_dir)}:{st.st_size}:{st.st_mtime_ns}\n".encode())
    return h.hexdigest()[:10] or "dev"


def create_app(
    *,
    cfg: AppConfig | None = None,
    src_cfg: SourcesConfig | None = None,
    repo: BigBRepository | None = None,
    reader: PointInTimeReader | None = None,
    plugin_registry: PluginRegistry | None = None,
    auth_manager: AuthManager | None = None,
    intraday_provider: IntradayBarProvider | None = None,
    llm_router: DualSlotLLMRouter | None = None,
    skill_registry: SkillRegistry | None = None,
    wind_client: WindMCPIntelClient | None = None,
    case_service: CaseService | None = None,
    ilink_client: ILinkClient | None = None,
    ths_sync_service: ThsWatchlistSyncService | None = None,
    web_dir: str | Path | None = None,
    web_public_enabled: bool | None = None,
    trusted_proxies: Sequence[str] | None = None,
    manual_watch_path: str | Path | None = None,
    enable_wechat_bot_poller: bool = False,
) -> FastAPI:
    """构建 bigb-api FastAPI 应用（所有外部依赖支持注入，支持离线单元测试与生产只读行情湖挂载）。"""
    resolved_cfg = cfg or load_app_config()
    resolved_src_cfg = src_cfg or load_sources_config(home=resolved_cfg.bigb_home)
    resolved_repo: BigBRepository = repo if repo is not None else PostgresRepository(resolve_pg_dsn(resolved_cfg))
    resolved_reader = reader or PointInTimeReader(resolved_cfg.raw_dir)
    resolved_registry = plugin_registry or discover_plugins(cfg=resolved_cfg, src_cfg=resolved_src_cfg)
    resolved_auth = auth_manager or AuthManager.from_config(resolved_cfg)
    resolved_intraday: IntradayBarProvider = intraday_provider if intraday_provider is not None else TdxIntradayProvider()
    resolved_llm = llm_router or DualSlotLLMRouter.from_app_config(resolved_cfg, repo=resolved_repo)
    resolved_skills = skill_registry or SkillRegistry(skills_dir=resolved_cfg.skills_dir, home=resolved_cfg.bigb_home)
    resolved_wind = wind_client or WindMCPIntelClient.from_app_config(resolved_cfg)
    resolved_cases = case_service or CaseService(
        resolved_repo,
        reader=resolved_reader,
        chart_renderer=render_pro_chart_png,
        workspace_dir=resolved_cfg.workspace_dir,
    )
    resolved_ilink = ilink_client or ILinkClient.from_config(resolved_cfg)
    resolved_public = (
        bool(web_public_enabled)
        if web_public_enabled is not None
        else bool(resolved_cfg.web.web_public_enabled)
    )
    resolved_watch_export = (
        Path(manual_watch_path) if manual_watch_path is not None else (resolved_cfg.workspace_dir / "manual_watch.json")
    )
    resolved_web_dir = _resolve_web_dir(web_dir)
    resolved_ths = ths_sync_service or ThsWatchlistSyncService(
        resolved_repo,
        manual_watch_path=resolved_watch_export,
        encryption_key=resolve_ths_encryption_key() or resolved_auth.jwt_secret or None,
    )

    bot_state: dict[str, Any] = {"running": False, "stop_event": threading.Event(), "thread": None}

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if enable_wechat_bot_poller:
            from bigb_stock.bot.agent import WeChatBotAgent

            stop_evt: threading.Event = bot_state["stop_event"]
            stop_evt.clear()

            def _bot_worker() -> None:
                agent = WeChatBotAgent(
                    cfg=resolved_cfg,
                    repo=resolved_repo,
                    reader=resolved_reader,
                    llm_router=resolved_llm,
                    skill_registry=resolved_skills,
                    wind_client=resolved_wind,
                    case_service=resolved_cases,
                    intraday_provider=resolved_intraday,
                    manual_watch_path=resolved_watch_export,
                )
                while not stop_evt.is_set():
                    if not resolved_ilink.is_authenticated and not resolved_ilink.reload_credential():
                        bot_state["running"] = False
                        stop_evt.wait(5.0)
                        continue
                    bot_state["running"] = True
                    logger.info(
                        f"[bigb-api] 启动内置微信 ClawBot 常驻守护 (bot_id={resolved_ilink.credential.bot_id}, "
                        f"user_id={resolved_ilink.credential.user_id})"
                    )
                    agent.run_forever(resolved_ilink, poll_timeout_sec=35.0, stop_event=stop_evt)
                bot_state["running"] = False

            t = threading.Thread(target=_bot_worker, name="bigb-wechat-bot", daemon=True)
            bot_state["thread"] = t
            t.start()
        try:
            yield
        finally:
            bot_state["stop_event"].set()
            bot_state["running"] = False

    app = FastAPI(
        title="bigb_stock API",
        version="0.1.0",
        docs_url="/api/v1/docs",
        openapi_url="/api/v1/openapi.json",
        lifespan=_lifespan,
    )

    # 将全部核心组件挂载至 app.state，便于中间件、鉴权依赖及测试检查/热替换
    app.state.cfg = resolved_cfg
    app.state.src_cfg = resolved_src_cfg
    app.state.repo = resolved_repo
    app.state.reader = resolved_reader
    app.state.plugin_registry = resolved_registry
    app.state.auth_manager = resolved_auth
    app.state.intraday_provider = resolved_intraday
    app.state.llm_router = resolved_llm
    app.state.skill_registry = resolved_skills
    app.state.wind_client = resolved_wind
    app.state.case_service = resolved_cases
    app.state.ilink_client = resolved_ilink
    app.state.ths_sync_service = resolved_ths
    app.state.web_dir = resolved_web_dir
    resolved_trusted_proxies = (
        tuple(trusted_proxies)
        if trusted_proxies is not None
        else tuple(resolved_cfg.web.trusted_proxies)
    )
    app.state.web_public_enabled = resolved_public
    app.state.trusted_proxies = resolved_trusted_proxies
    app.state.manual_watch_path = resolved_watch_export
    app.state.revoked_tokens = set()

    # 注册内网 IP 守卫中间件：web_public_enabled=false 时最先拦截所有公网请求
    app.add_middleware(
        PrivateNetworkGuardMiddleware,
        web_public_enabled=resolved_public,
        trusted_proxies=resolved_trusted_proxies,
    )

    # ------------------------------------------------------------------
    # M6：暗色金融 Web 终端静态文件托管（受 PrivateNetworkGuardMiddleware 保护）
    # ------------------------------------------------------------------

    web_asset_ver = _compute_web_asset_version(resolved_web_dir)
    no_store_headers = {"Cache-Control": "no-store, no-cache, must-revalidate", "Pragma": "no-cache"}

    @app.get("/", include_in_schema=False)
    def serve_web_index() -> HTMLResponse:
        """返回暗色金融 Web 终端首页 `index.html`，自动注入当前内容指纹防止 Safari 滞留旧版脚本。"""
        index_file = resolved_web_dir / "index.html"
        if not index_file.is_file():
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Web terminal assets not found",
            )
        html = index_file.read_text(encoding="utf-8")
        html = _HTML_ASSET_RE.sub(rf"\1?v={web_asset_ver}\2", html)
        return HTMLResponse(content=html, headers=no_store_headers)

    @app.get("/assets/{asset_path:path}", include_in_schema=False)
    def serve_web_asset(asset_path: str) -> Response:
        """安全托管 Web 终端静态资源（严格拦截 `..`、隐藏点文件及符号链接逃逸；业务 JS 自动重写相对导入版本号防 Safari 缓存）。"""
        rel = Path(asset_path)
        if not asset_path or rel.is_absolute() or any(part in {"..", ""} or part.startswith(".") for part in rel.parts):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Asset not found")
        target = (resolved_web_dir / rel).resolve()
        # 二次验证 resolve 后的真实路径仍严格位于 web 根目录内，防止软链穿越
        if not target.is_relative_to(resolved_web_dir) or not target.is_file():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Asset not found")
        if rel.parts and rel.parts[0] == "vendor":
            return FileResponse(target, headers={"Cache-Control": "public, max-age=86400"})
        if rel.parts and rel.parts[0] == "js" and target.suffix == ".js":
            src = target.read_text(encoding="utf-8")
            src = _JS_REL_IMPORT_RE.sub(rf"\1?v={web_asset_ver}\2", src)
            return Response(
                content=src,
                media_type="application/javascript; charset=utf-8",
                headers=no_store_headers,
            )
        return FileResponse(target, headers=no_store_headers)

    # ------------------------------------------------------------------
    # 健康检查与 JWT / HttpOnly Cookie 认证
    # ------------------------------------------------------------------

    @app.get("/api/v1/health")
    def health() -> dict[str, Any]:
        """容器探活与基础元数据接口（免登录，但仍受内网 IP 守卫约束）。"""
        return {
            "status": "ok",
            "service": "bigb-api",
            "tier": resolved_src_cfg.tushare_tier,
            "web_public_enabled": app.state.web_public_enabled,
            "timestamp": datetime.now(UTC).isoformat(),
        }

    @app.post("/api/v1/auth/login", response_model=LoginResponse)
    def login(body: LoginRequest, request: Request, response: Response) -> LoginResponse:
        """口令登录接口：防暴力限流 -> 常量时间验密 -> 签发 HS256 JWT -> 落库会话并种入 HttpOnly Cookie。"""
        client_ip = extract_client_ip(request, trusted_proxies=app.state.trusted_proxies) or "unknown"
        limiter = resolved_auth.rate_limiter
        # 1) 滑动时间窗限流检查，超限直接返回 429 与 Retry-After 响应头
        if limiter is not None:
            allowed, retry_after = limiter.check_allowed(client_ip)
            if not allowed:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail=f"Too many failed login attempts; retry after {retry_after}s",
                    headers={"Retry-After": str(retry_after)},
                )

        # 2) 校验主口令；失败时累加该 IP 的失败计数
        if not resolved_auth.verify_password(body.password):
            if limiter is not None:
                limiter.record_failure(client_ip)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )

        # 3) 登录成功清空失败计数，签发 JWT 并仅以 SHA-256 摘要落盘会话审计
        if limiter is not None:
            limiter.reset(client_ip)

        token, expires_at = resolved_auth.issue_token(subject="owner", device_label=body.device_label)
        resolved_repo.create_auth_session(
            resolved_auth.hash_token(token),
            device_label=body.device_label,
            expires_at=expires_at,
        )
        # 同步种入 HttpOnly + SameSite=lax Cookie（Web 端防 XSS 窃取 Token；HTTPS 下自动启用 Secure）
        response.set_cookie(
            key=ACCESS_COOKIE_NAME,
            value=token,
            max_age=resolved_auth.token_ttl_sec,
            httponly=True,
            samesite="lax",
            secure=bool(request.url.scheme == "https"),
            path="/",
        )
        return LoginResponse(
            access_token=token,
            token_type="bearer",
            expires_at=expires_at.isoformat(),
            device_label=body.device_label,
        )

    @app.post("/api/v1/auth/logout", dependencies=[_AUTH_DEP])
    def logout(request: Request, response: Response) -> dict[str, Any]:
        """主动登出接口：同时吊销内存撤销集与数据库会话，并清除浏览器 HttpOnly Cookie。"""
        token = resolved_auth.extract_token(request)
        if token:
            tok_hash = resolved_auth.hash_token(token)
            app.state.revoked_tokens.add(tok_hash)
            resolved_repo.revoke_auth_session(tok_hash)
        response.delete_cookie(key=ACCESS_COOKIE_NAME, path="/")
        return {"status": "logged_out"}

    # ------------------------------------------------------------------
    # 系统状态与插件巡检
    # ------------------------------------------------------------------

    @app.get("/api/v1/system/status", dependencies=[_AUTH_DEP])
    def system_status() -> dict[str, Any]:
        """聚合行情湖最新分区日期、盘后批处理状态、盘中监控心跳及维表/自选股计数。"""
        lake = collect_lake_status(resolved_reader.raw_dir, resolved_cfg.workspace_dir)
        return {
            "status": "ok",
            "tier": resolved_src_cfg.tushare_tier,
            "web_public_enabled": app.state.web_public_enabled,
            "stocks_dim_total": resolved_repo.count_stocks_dim(),
            "stocks_dim_listed": resolved_repo.count_stocks_dim(list_status="L"),
            "watchlist_count": len(resolved_repo.list_watch_items()),
            "watchlist_enabled": len(resolved_repo.list_watch_items(enabled_only=True)),
            **lake,
        }

    @app.get("/api/v1/system/plugins", dependencies=[_AUTH_DEP])
    def system_plugins(
        check_health: Annotated[bool, Query()] = False,
    ) -> dict[str, Any]:
        """列出所有已发现的数据源/数据集/策略/通道插件状态（可选触发实时健康检查）。"""
        summary = resolved_registry.status_summary(check_health=check_health)
        return {"count": len(summary), "plugins": summary}

    # ------------------------------------------------------------------
    # 标的检索、个股档案与多周期前复权 K 线
    # ------------------------------------------------------------------

    @app.get("/api/v1/stocks/search", dependencies=[_AUTH_DEP])
    def stocks_search(
        q: Annotated[str, Query(max_length=64)] = "",
        limit: Annotated[int, Query(ge=1, le=200)] = 20,
        list_status: Annotated[str | None, Query()] = "L",
    ) -> dict[str, Any]:
        """按代码、中文名称、行业或地域模糊搜索股票维表（支持按上市状态过滤）。"""
        eff_status = None if (list_status is None or list_status.strip().lower() in {"", "all"}) else list_status.strip().upper()
        items = resolved_repo.search_stocks(q, limit=limit, list_status=eff_status)
        return {
            "query": q,
            "count": len(items),
            "items": [x.to_dict() for x in items],
        }

    @app.get("/api/v1/stocks/{exchange}/{code}/profile", dependencies=[_AUTH_DEP])
    def stock_profile(
        exchange: str,
        code: str,
    ) -> dict[str, Any]:
        """获取个股基础维表档案、自选股配置、最近 20 条盘中告警及历史 Markdown 复盘报告。"""
        try:
            sym = SymbolNormalizer.normalize(code, exchange=exchange)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

        dim = resolved_repo.get_stock_dim(sym.code, sym.exchange)
        if dim is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Stock {sym.full_code} not found in stocks_dim",
            )
        watch = resolved_repo.get_watch_item(sym.code, sym.exchange)
        alerts = resolved_repo.list_alert_history(code=sym.code, exchange=sym.exchange, limit=20)
        reviews = _find_recent_review_reports(resolved_cfg, sym.code, sym.full_code, limit=5)
        return {
            "stock": dim.to_dict(),
            "watch_item": watch.to_dict() if watch is not None else None,
            "recent_alerts": [a.to_dict() for a in alerts],
            "review_reports": reviews,
        }

    @app.get("/api/v1/bars/{exchange}/{code}", dependencies=[_AUTH_DEP])
    def get_bars(
        exchange: str,
        code: str,
        response: Response,
        tf: Annotated[str, Query()] = "1D",
        adj: Annotated[str, Query()] = "qfq",
        limit: Annotated[int, Query(ge=0, le=50000)] = 0,
        as_of_date: Annotated[str | None, Query()] = None,
    ) -> dict[str, Any]:
        """只读拉取指定标的任意周期（日/多日/周/月/分钟）动态因果复权 K 线。"""
        response.headers["Cache-Control"] = "no-store"
        try:
            return load_resampled_bars(
                resolved_reader,
                code=code,
                exchange=exchange,
                tf=tf,
                adj=adj,
                limit=limit,
                as_of_date=as_of_date,
                intraday_provider=app.state.intraday_provider,
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc

    # ------------------------------------------------------------------
    # 自选股 CRUD、变更审计、原子导出与只读导入预览
    # ------------------------------------------------------------------

    @app.get("/api/v1/watchlist", dependencies=[_AUTH_DEP])
    def list_watchlist(
        group_name: Annotated[str | None, Query()] = None,
        enabled_only: Annotated[bool, Query()] = False,
    ) -> dict[str, Any]:
        """按分组或启用状态查询自选股池列表。"""
        items = resolved_repo.list_watch_items(group_name=group_name, enabled_only=enabled_only)
        return {"count": len(items), "items": [x.to_dict() for x in items]}

    @app.post("/api/v1/watchlist", dependencies=[_AUTH_DEP])
    def create_or_upsert_watchlist_item(
        body: WatchItemCreate,
    ) -> dict[str, Any]:
        """新增或覆盖单只自选股：导出价位预检 -> 写入 PG 并记审计 -> 原子同步 `manual_watch.json`。"""
        try:
            sym = SymbolNormalizer.normalize(body.code, exchange=body.exchange)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

        # 写入前先预检导出价位约束（如 stop_loss < buy_zone_low），防止污染业务库
        preview_rec = WatchItemRecord(
            id=0,
            code=sym.code,
            exchange=sym.exchange,
            full_code=sym.full_code,
            group_name=body.group_name,
            source=body.source,
            enabled=body.enabled,
            ths_removed=body.ths_removed,
            buy_zone_low=body.buy_zone_low,
            buy_zone_high=body.buy_zone_high,
            breakout_price=body.breakout_price,
            stop_loss_price=body.stop_loss_price,
            open_min_pct=body.open_min_pct,
            open_max_pct=body.open_max_pct,
            min_intraday_vol_ratio=body.min_intraday_vol_ratio,
            require_above_vwap=body.require_above_vwap,
            user_note=body.user_note,
            ai_note=body.ai_note,
        )
        _validate_candidate_for_export(preview_rec)

        payload = body.model_dump(exclude={"actor"})
        payload["code"] = sym.code
        payload["exchange"] = sym.exchange
        try:
            saved = resolved_repo.upsert_watch_item(payload, actor=body.actor)
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc

        # 每次写库成功后立即导出监控快照，使盘中 bigb-monitor 容器无需直连数据库即可感知变更
        try:
            export_info = export_manual_watch_json(resolved_repo, resolved_watch_export)
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc
        return {"item": saved.to_dict(), "export": export_info}

    def _apply_watch_patch(code: str, exchange: str, body: WatchItemPatch) -> dict[str, Any]:
        """内部复用逻辑：合并已有自选记录与 PATCH 字段做导出预检，通过后落库并导出监控 JSON。"""
        existing = resolved_repo.get_watch_item(code, exchange)
        if existing is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Watch item {code}.{exchange} not found",
            )
        patch_dict = body.model_dump(exclude_unset=True, exclude={"actor"})
        merged_fields = existing.to_dict()
        merged_fields.update(patch_dict)
        candidate = WatchItemRecord(**merged_fields)
        _validate_candidate_for_export(candidate)

        try:
            updated = resolved_repo.patch_watch_item(code, exchange, patch_dict, actor=body.actor)
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc

        try:
            export_info = export_manual_watch_json(resolved_repo, resolved_watch_export)
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc
        return {"item": updated.to_dict(), "export": export_info}

    def _apply_watch_delete(code: str, exchange: str, actor: str) -> dict[str, Any]:
        """内部复用逻辑：按联合主键删除自选股记录并原子重导出 `manual_watch.json`。"""
        deleted = resolved_repo.delete_watch_item(code, exchange, actor=actor)
        if not deleted:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Watch item {code}.{exchange} not found",
            )
        export_info = export_manual_watch_json(resolved_repo, resolved_watch_export)
        return {
            "deleted": True,
            "code": code,
            "exchange": exchange,
            "full_code": f"{code}.{exchange}",
            "export": export_info,
        }

    @app.patch("/api/v1/watchlist/{exchange}/{code}", dependencies=[_AUTH_DEP])
    def patch_watchlist_by_key(
        exchange: str,
        code: str,
        body: WatchItemPatch,
    ) -> dict[str, Any]:
        """按联合主键 `(exchange, code)` 局部更新自选股价位、备注或启停状态。"""
        try:
            sym = SymbolNormalizer.normalize(code, exchange=exchange)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        return _apply_watch_patch(sym.code, sym.exchange, body)

    @app.patch("/api/v1/watchlist/{item_ref}", dependencies=[_AUTH_DEP])
    def patch_watchlist_by_ref(
        item_ref: str,
        body: WatchItemPatch,
    ) -> dict[str, Any]:
        """按数字主键 ID 或完整代码引用（如 `000001.SZ`）局部更新自选股。"""
        code, exchange = _resolve_watch_ref(resolved_repo, item_ref)
        return _apply_watch_patch(code, exchange, body)

    @app.delete("/api/v1/watchlist/{exchange}/{code}", dependencies=[_AUTH_DEP])
    def delete_watchlist_by_key(
        exchange: str,
        code: str,
        actor: Annotated[str, Query()] = "web",
    ) -> dict[str, Any]:
        """按联合主键 `(exchange, code)` 删除自选股并记录删除审计操作者。"""
        try:
            sym = SymbolNormalizer.normalize(code, exchange=exchange)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        return _apply_watch_delete(sym.code, sym.exchange, actor)

    @app.delete("/api/v1/watchlist/{item_ref}", dependencies=[_AUTH_DEP])
    def delete_watchlist_by_ref(
        item_ref: str,
        actor: Annotated[str, Query()] = "web",
    ) -> dict[str, Any]:
        """按数字主键 ID 或代码引用删除自选股。"""
        code, exchange = _resolve_watch_ref(resolved_repo, item_ref)
        return _apply_watch_delete(code, exchange, actor)

    @app.post("/api/v1/watchlist/export", dependencies=[_AUTH_DEP])
    def export_watchlist() -> dict[str, Any]:
        """手动触发将当前启用自选股池全量校验并原子导出为 `manual_watch.json`。"""
        try:
            return export_manual_watch_json(resolved_repo, resolved_watch_export)
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc

    @app.post("/api/v1/watchlist/import-preview", dependencies=[_AUTH_DEP])
    def import_preview_watchlist(
        body: WatchImportPreviewRequest,
    ) -> dict[str, Any]:
        """只读计算批量导入自选股的新增/更新/非法条目差异预览（绝不修改数据库）。"""
        incoming: list[dict[str, Any]] = []
        for raw in body.items:
            row = dict(raw)
            row.setdefault("group_name", body.default_group)
            row.setdefault("source", body.default_source)
            incoming.append(row)
        return preview_watchlist_import(resolved_repo, incoming)

    @app.get("/api/v1/watchlist/audit", dependencies=[_AUTH_DEP])
    def watchlist_audit(
        code: Annotated[str | None, Query()] = None,
        exchange: Annotated[str | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
    ) -> dict[str, Any]:
        """查询自选股池的历史增删改审计日志。"""
        logs = resolved_repo.list_watch_audit_log(code=code, exchange=exchange, limit=limit)
        return {"count": len(logs), "items": [x.to_dict() for x in logs]}

    # ------------------------------------------------------------------
    # 盘中告警历史与行情湖插件数据集（严格只读）
    # ------------------------------------------------------------------

    @app.get("/api/v1/alerts/history", dependencies=[_AUTH_DEP])
    def alerts_history(
        code: Annotated[str | None, Query()] = None,
        exchange: Annotated[str | None, Query()] = None,
        trade_date: Annotated[str | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    ) -> dict[str, Any]:
        """按标的或交易日筛选查询盘中告警历史记录。"""
        items = resolved_repo.list_alert_history(
            code=code,
            exchange=exchange,
            trade_date=trade_date,
            limit=limit,
        )
        return {"count": len(items), "items": [x.to_dict() for x in items]}

    @app.get("/api/v1/datasets/{name}", dependencies=[_AUTH_DEP])
    def get_dataset(
        name: str,
        trade_date: Annotated[str | None, Query(alias="date")] = None,
        limit: Annotated[int, Query(ge=1, le=5000)] = 500,
    ) -> dict[str, Any]:
        """只读查询行情湖中任意已注册 DatasetPlugin 产出的分区表或快照表。"""
        try:
            return query_dataset_rows(resolved_reader.raw_dir, name, trade_date=trade_date, limit=limit)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        except FileNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    # ------------------------------------------------------------------
    # M4：LLM 模型列表、多实例指标计算、图表预设管理与高清暗色 PNG 出图
    # ------------------------------------------------------------------

    def _resolve_instances_for_api(
        instances_raw: list[dict[str, Any]] | None,
        preset_name: str | None,
    ) -> tuple[str, list[IndicatorInstance]]:
        """解析接口请求的指标实例集合：显式 `instances` > 指定命名预设 > 数据库默认预设 > 双布林默认兜底。"""
        if instances_raw:
            return "custom", [IndicatorInstance.from_dict(x) for x in instances_raw]
        rec = None
        if preset_name and preset_name.strip().lower() not in {"default", "auto"}:
            rec = resolved_repo.get_chart_preset(preset_name.strip())
        if rec is None:
            rec = resolved_repo.get_default_chart_preset()
        if rec is not None and rec.instances:
            return rec.name, [IndicatorInstance.from_dict(x) for x in rec.instances]
        return "default_dual_boll", list(DEFAULT_DUAL_BOLL_INSTANCES)

    @app.get("/api/v1/llm/models", dependencies=[_AUTH_DEP])
    def llm_models(
        slot: Annotated[str, Query()] = "all",
    ) -> dict[str, Any]:
        """查询双槽位（chat / vision / all）可用 LLM 模型目录与当前生效的思考预算配置。"""
        slot_norm = slot.strip().lower()
        if slot_norm not in {"chat", "vision", "all"}:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"invalid slot: {slot!r}")
        try:
            models = resolved_llm.list_models(slot=slot_norm)  # type: ignore[arg-type]
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc
        return {
            "slot": slot_norm,
            "models": models,
            "active_config": {
                "chat": {
                    "provider": resolved_llm.chat_llm.config.provider,
                    "model": resolved_llm.chat_llm.config.model,
                    "thinking_level": resolved_llm.chat_llm.config.thinking_level,
                    "thinking_budget": resolved_llm.chat_llm.config.thinking_budget,
                },
                "vision": {
                    "provider": resolved_llm.vision_llm.config.provider,
                    "model": resolved_llm.vision_llm.config.model,
                    "thinking_level": resolved_llm.vision_llm.config.thinking_level,
                    "thinking_budget": resolved_llm.vision_llm.config.thinking_budget,
                },
            },
        }

    @app.post("/api/v1/llm/config", dependencies=[_AUTH_DEP])
    def update_llm_config(body: LLMConfigUpdateRequest) -> dict[str, Any]:
        """运行期热切换当前生效的 LLM 默认模型 ID 与思考强度。"""
        if not hasattr(resolved_llm, "update_slot_config"):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="LLM router does not support runtime switch")
        try:
            active = resolved_llm.update_slot_config(
                body.slot,
                model=body.model,
                thinking_level=body.thinking_level,
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        return {"ok": True, "active_config": active}

    @app.get("/api/v1/chart-presets", dependencies=[_AUTH_DEP])
    def list_chart_presets() -> dict[str, Any]:
        """列出所有已保存的多实例图表指标预设。"""
        items = resolved_repo.list_chart_presets()
        return {"count": len(items), "items": [p.to_dict() for p in items]}

    @app.post("/api/v1/chart-presets", dependencies=[_AUTH_DEP])
    def upsert_chart_preset(body: ChartPresetUpsert) -> dict[str, Any]:
        """新增或更新图表指标预设（入库前校验所有 `IndicatorInstance` 参数合法性）。"""
        try:
            validated_instances = [IndicatorInstance.from_dict(x).to_dict() for x in body.instances]
            saved = resolved_repo.upsert_chart_preset(
                {
                    "name": body.name,
                    "is_default": body.is_default,
                    "timeframe": body.timeframe,
                    "instances": validated_instances,
                }
            )
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc
        return {"preset": saved.to_dict()}

    @app.delete("/api/v1/chart-presets/{name_or_id}", dependencies=[_AUTH_DEP])
    def delete_chart_preset(name_or_id: str) -> dict[str, Any]:
        """按预设名称或数字主键 ID 删除图表指标预设。"""
        target: int | str = int(name_or_id) if name_or_id.isdigit() else name_or_id
        deleted = resolved_repo.delete_chart_preset(target)
        if not deleted:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Chart preset {name_or_id!r} not found",
            )
        return {"deleted": True, "target": name_or_id}

    @app.post("/api/v1/indicators/run", dependencies=[_AUTH_DEP])
    def run_indicators(body: IndicatorRunRequest) -> dict[str, Any]:
        """按需计算多实例叠加指标与副图指标（支持直传 `bars` 或后端按标的自行情湖重采样）。"""
        bars = body.bars
        eff_tf = body.tf
        if bars is None:
            if not body.code or not body.exchange:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Either 'bars' or ('code' and 'exchange') must be provided",
                )
            try:
                bar_res = load_resampled_bars(
                    resolved_reader,
                    code=body.code,
                    exchange=body.exchange,
                    tf=body.tf,
                    adj=body.adj,
                    limit=body.limit,
                    as_of_date=body.as_of_date,
                    intraday_provider=app.state.intraday_provider,
                )
            except ValueError as exc:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
            bars = bar_res["bars"]
            eff_tf = bar_res["timeframe"]

        try:
            preset_used, instances = _resolve_instances_for_api(body.instances, body.preset)
            ind_res = compute_indicators(bars, instances=instances)
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc

        return {
            "timeframe": eff_tf,
            "preset": preset_used,
            **ind_res,
        }

    @app.get("/api/v1/bars/{exchange}/{code}/chart.png", dependencies=[_AUTH_DEP])
    def get_bars_chart_png(
        exchange: str,
        code: str,
        tf: Annotated[str, Query()] = "1D",
        adj: Annotated[str, Query()] = "qfq",
        limit: Annotated[int, Query(ge=10, le=500)] = 120,
        preset: Annotated[str, Query()] = "default",
        as_of_date: Annotated[str | None, Query()] = None,
        include_pa: Annotated[bool, Query()] = True,
    ) -> Response:
        """渲染个股高清暗色 PNG 图表（叠加预设多实例指标、自选买区/突破/止损线及可选裸 K 标注）。"""
        try:
            sym = SymbolNormalizer.normalize(code, exchange=exchange)
            bar_res = load_resampled_bars(
                resolved_reader,
                code=sym.code,
                exchange=sym.exchange,
                tf=tf,
                adj=adj,
                limit=limit,
                as_of_date=as_of_date,
                intraday_provider=app.state.intraday_provider,
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc

        bars = bar_res["bars"]
        if not bars:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No bars found for {sym.full_code} ({tf})",
            )

        _, instances = _resolve_instances_for_api(None, preset)
        ind_res = compute_indicators(bars, instances=instances)
        pa_report = compute_pa_features(bars) if include_pa else None
        dim = resolved_repo.get_stock_dim(sym.code, sym.exchange)
        watch = resolved_repo.get_watch_item(sym.code, sym.exchange)

        png_bytes = render_pro_chart_png(
            bars,
            code=sym.code,
            exchange=sym.exchange,
            name=dim.name if dim else sym.full_code,
            timeframe=bar_res["timeframe"],
            indicator_result=ind_res,
            watch_item=watch.to_dict() if watch is not None else None,
            pa_features=pa_report,
        )
        return Response(content=png_bytes, media_type="image/png")

    # ------------------------------------------------------------------
    # M7：经典复盘案例知识库、热插拔分析流派 Skill、视觉 AI 复盘与 Wind MCP
    # ------------------------------------------------------------------

    @app.get("/api/v1/cases", dependencies=[_AUTH_DEP])
    def list_cases(
        code: Annotated[str | None, Query()] = None,
        exchange: Annotated[str | None, Query()] = None,
        tag: Annotated[str | None, Query()] = None,
        outcome_tag: Annotated[str | None, Query()] = None,
        industry: Annotated[str | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> dict[str, Any]:
        """按标的、标签、胜负结果或行业筛选历史经典复盘案例。"""
        items = resolved_cases.list_cases(
            code=code,
            exchange=exchange,
            tag=tag,
            outcome_tag=outcome_tag,
            industry=industry,
            limit=limit,
        )
        return {"count": len(items), "items": [c.to_dict() for c in items]}

    @app.get("/api/v1/cases/{case_id}", dependencies=[_AUTH_DEP])
    def get_case(case_id: int) -> dict[str, Any]:
        """按主键 ID 查询单条复盘案例详情（含冻结特征与结构化笔记）。"""
        rec = resolved_cases.get_case(case_id)
        if rec is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Case id={case_id} not found")
        return {"case": rec.to_dict()}

    @app.post("/api/v1/cases", dependencies=[_AUTH_DEP])
    def create_case(body: CaseCreateRequest) -> dict[str, Any]:
        """新建复盘案例：规范化代码、冻结区间行情特征快照并可选渲染归档 K 线图。"""
        try:
            sym = SymbolNormalizer.normalize(body.code, exchange=body.exchange)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        payload = body.model_dump(exclude={"bars", "render_chart"})
        payload["code"] = sym.code
        payload["exchange"] = sym.exchange
        try:
            rec = resolved_cases.save_case(
                payload,
                bars=body.bars,
                render_chart=body.render_chart,
            )
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        return {"case": rec.to_dict()}

    @app.patch("/api/v1/cases/{case_id}", dependencies=[_AUTH_DEP])
    def patch_case(case_id: int, body: CasePatchRequest) -> dict[str, Any]:
        """局部更新复盘案例标题、胜负标签、标签集合或结构化正文。"""
        patch_dict = body.model_dump(exclude_unset=True)
        try:
            rec = resolved_cases.patch_case(case_id, patch_dict)
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc
        return {"case": rec.to_dict()}

    @app.delete("/api/v1/cases/{case_id}", dependencies=[_AUTH_DEP])
    def delete_case(case_id: int) -> dict[str, Any]:
        """按主键 ID 删除指定复盘案例。"""
        deleted = resolved_cases.delete_case(case_id)
        if not deleted:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Case id={case_id} not found")
        return {"deleted": True, "case_id": case_id}

    @app.post("/api/v1/cases/match-similar", dependencies=[_AUTH_DEP])
    def match_similar_cases(body: CaseMatchSimilarRequest) -> dict[str, Any]:
        """按量价特征相似度检索历史 Top-K 案例（支持直传特征字典或按标的实时抽取特征）。"""
        features = body.features
        if features is None:
            if not body.code or not body.exchange:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Either 'features' or ('code' and 'exchange') must be provided",
                )
            bar_res = load_resampled_bars(
                resolved_reader,
                code=body.code,
                exchange=body.exchange,
                tf=body.tf,
                adj=body.adj,
                limit=body.limit,
                intraday_provider=app.state.intraday_provider,
            )
            if not bar_res["bars"]:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="No bars available for similarity check")
            features = extract_feature_snapshot(bar_res["bars"])

        matches = resolved_cases.match_similar_cases(
            features,
            top_k=body.top_k,
            outcome_tag=body.outcome_tag,
            industry=body.industry,
            tag=body.tag,
        )
        serialized = [
            {
                "case": m["case"].to_dict() if hasattr(m["case"], "to_dict") else m["case"],
                "similarity": m["similarity"],
                "matched_features": m["matched_features"],
                "feature_diffs": m["feature_diffs"],
            }
            for m in matches
        ]
        return {"count": len(serialized), "current_features": features, "matches": serialized}

    @app.post("/api/v1/cases/compare", dependencies=[_AUTH_DEP])
    def compare_case(body: CaseCompareRequest) -> dict[str, Any]:
        """计算当前标的快照与指定历史案例的确定性逐项指标差异表。"""
        snapshot = body.current_snapshot
        if snapshot is None:
            if not body.code or not body.exchange:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Either 'current_snapshot' or ('code' and 'exchange') must be provided",
                )
            bar_res = load_resampled_bars(
                resolved_reader,
                code=body.code,
                exchange=body.exchange,
                tf=body.tf,
                adj=body.adj,
                limit=body.limit,
                intraday_provider=app.state.intraday_provider,
            )
            if not bar_res["bars"]:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="No bars available for comparison")
            snapshot = extract_feature_snapshot(bar_res["bars"])

        try:
            return resolved_cases.compare_with_case(snapshot, body.case_id)
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    @app.get("/api/v1/skills", dependencies=[_AUTH_DEP])
    def list_skills(
        mode: Annotated[str | None, Query()] = None,
        name: Annotated[str | None, Query()] = None,
    ) -> dict[str, Any]:
        """列出热插拔分析流派 Skill 轻索引；传入 `name` 时按需返回该 Skill 的完整方法论正文。"""
        if name:
            try:
                doc = resolved_skills.load_skill(name)
            except KeyError as exc:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Skill {name!r} not found") from exc
            return {"skill": doc.to_dict()}
        entries = resolved_skills.list_index(mode=mode)
        return {"count": len(entries), "skills": [e.to_dict() for e in entries]}

    @app.post("/api/v1/ai/review/{exchange}/{code}", dependencies=[_AUTH_DEP])
    def ai_review_stock(
        exchange: str,
        code: str,
        body: AIReviewRequest | None = None,
    ) -> dict[str, Any]:
        """执行个股视觉 AI 复盘：严格隔离 `raw_facts`（0% AI 客观原值）与 `ai_commentary`（视觉模型解读）。"""
        req = body or AIReviewRequest()
        try:
            sym = SymbolNormalizer.normalize(code, exchange=exchange)
            bar_res = load_resampled_bars(
                resolved_reader,
                code=sym.code,
                exchange=sym.exchange,
                tf=req.tf,
                adj=req.adj,
                limit=req.limit,
                intraday_provider=app.state.intraday_provider,
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

        bars = bar_res["bars"]
        if not bars:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"No bars found for {sym.full_code}")

        preset_used, instances = _resolve_instances_for_api(None, req.preset)
        ind_res = compute_indicators(bars, instances=instances)
        pa_report = compute_pa_features(bars)
        dim = resolved_repo.get_stock_dim(sym.code, sym.exchange)
        watch = resolved_repo.get_watch_item(sym.code, sym.exchange)

        # 按「显式指定 -> 触发词匹配 -> 用户提示词匹配 -> 默认复盘流派」四级解析 Skill
        skill_doc = None
        if req.skill_name:
            try:
                skill_doc = resolved_skills.load_skill(req.skill_name)
            except KeyError:
                skill_doc = resolved_skills.match_skill(req.skill_name)
        if skill_doc is None and req.user_prompt:
            skill_doc = resolved_skills.match_skill(req.user_prompt)
        if skill_doc is None:
            skill_doc = resolved_skills.get_default_review_skill()

        # 先由 Python 渲染带指标与自选价位线的高清暗色图，供 vision 槽位看图分析
        png_bytes = render_pro_chart_png(
            bars,
            code=sym.code,
            exchange=sym.exchange,
            name=dim.name if dim else sym.full_code,
            timeframe=bar_res["timeframe"],
            indicator_result=ind_res,
            watch_item=watch.to_dict() if watch is not None else None,
            pa_features=pa_report,
        )

        # Wind MCP 只读扫雷门控：仅显式开启或提示词触发时才调用，不污染行情湖
        wind_result: dict[str, Any] | None = None
        if req.include_wind or (req.user_prompt and should_trigger_wind(req.user_prompt)):
            wind_result = resolved_wind.query(sym.full_code, topic="risk_check")

        # 客观原值事实段（0% AI 参与）：即便视觉模型超时或失败，前端仍能完整拿到真实数据
        raw_facts = {
            "full_code": sym.full_code,
            "name": dim.name if dim else sym.full_code,
            "timeframe": bar_res["timeframe"],
            "preset": preset_used,
            "latest_bar": bars[-1],
            "pa_latest": pa_report.latest,
            "measured_move_magnets": pa_report.measured_move_magnets,
            "watch_item": watch.to_dict() if watch is not None else None,
            "wind_intel": wind_result,
        }

        ai_text = ""
        llm_meta: dict[str, Any] = {"provider": "", "model": "", "used_llm": False}
        prompt = (
            f"请严格依据以下 Python 客观原值与附图，按 Skill《{skill_doc.name}》方法论输出简洁复盘：\n"
            f"--- SKILL ---\n{skill_doc.body}\n"
            f"--- RAW FACTS ---\n{raw_facts}\n"
            + (f"--- USER NOTE ---\n{req.user_prompt}\n" if req.user_prompt else "")
        )
        try:
            vision_kwargs: dict[str, Any] = {"image_bytes": png_bytes}
            if req.model and req.model.strip():
                vision_kwargs["model"] = req.model.strip()
            if req.thinking_level is not None:
                vision_kwargs["thinking_level"] = req.thinking_level
            llm_resp = resolved_llm.vision(
                [{"role": "user", "content": prompt}],
                **vision_kwargs,
            )
            ai_text = llm_resp.text
            eff_thinking = (
                (req.thinking_level.strip().lower() or None)
                if req.thinking_level is not None
                else getattr(getattr(resolved_llm, "vision_llm", None), "config", None)
                and resolved_llm.vision_llm.config.thinking_level
            )
            llm_meta = {
                "provider": llm_resp.provider,
                "model": llm_resp.model,
                "thinking_level": eff_thinking,
                "usage": llm_resp.usage.to_dict(),
                "budget_warning": llm_resp.budget_warning,
                "used_llm": True,
            }
        except Exception as exc:
            # 视觉 LLM 不可用时优雅降级，保留客观原值响应不抛 500
            ai_text = f"LLM 视觉复盘不可用（已返回 0% AI 客观原值）：{exc}"
            llm_meta["error"] = str(exc)

        return {
            "full_code": sym.full_code,
            "skill": skill_doc.to_index().to_dict(),
            "raw_facts": raw_facts,
            "ai_commentary": ai_text,
            "llm": llm_meta,
            "chart_png_bytes": len(png_bytes),
        }

    @app.get("/api/v1/ai/wind-status", dependencies=[_AUTH_DEP])
    def ai_wind_status() -> dict[str, Any]:
        """返回 Wind MCP 只读通道脱敏配置状态（绝不返回 Token 明文）。"""
        return resolved_wind.status_dict()

    @app.post("/api/v1/ai/wind-check", dependencies=[_AUTH_DEP])
    def ai_wind_check(body: WindCheckRequest) -> dict[str, Any]:
        """显式触发 Wind MCP 只读风险/公告情报核查（第二层外部只读情报，绝不写行情湖）。"""
        raw_sym = (body.symbol or "").strip()
        try:
            if raw_sym:
                sym = SymbolNormalizer.normalize(raw_sym)
            elif body.code:
                sym = SymbolNormalizer.normalize(body.code, exchange=body.exchange)
            else:
                raise ValueError("Either 'symbol' or 'code' must be provided")
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        dim = resolved_repo.get_stock_dim(sym.code, sym.exchange)
        return resolved_wind.query(
            sym.full_code,
            topic=body.topic,
            trade_date=body.trade_date,
            lookback_days=body.lookback_days,
            tool_name=body.tool_name,
            stock_name=dim.name if dim else "",
        )

    # ------------------------------------------------------------------
    # M4：微信 ClawBot iLink 通道状态与扫码授权接口
    # ------------------------------------------------------------------

    @app.get("/api/v1/channels/wechat/status", dependencies=[_AUTH_DEP])
    def wechat_status() -> dict[str, Any]:
        """返回微信 iLink 通道脱敏绑定状态与内置守护监听运行态（绝不返回 `bot_token` 明文）。"""
        if not resolved_ilink.is_authenticated:
            resolved_ilink.reload_credential()
        st = resolved_ilink.status_dict()
        st["bot_poller_running"] = bool(bot_state["running"])
        return st

    @app.post("/api/v1/channels/wechat/qrcode", dependencies=[_AUTH_DEP])
    def wechat_qrcode(body: WeChatQRCodeRequest | None = None) -> dict[str, Any]:
        """向微信 iLink 申请新的登录二维码会话，供前端弹窗扫码绑定。"""
        req = body or WeChatQRCodeRequest()
        try:
            return resolved_ilink.get_bot_qrcode(bot_type=req.bot_type).to_dict()
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc

    @app.post("/api/v1/channels/wechat/qrcode/poll", dependencies=[_AUTH_DEP])
    def wechat_qrcode_poll(body: WeChatQRCodePollRequest) -> dict[str, Any]:
        """轮询微信扫码授权进度；用户确认后后端自动 Fernet 加密持久化凭证并返回脱敏状态。"""
        try:
            return resolved_ilink.poll_qrcode_status(body.qrcode).public_dict()
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc

    # ------------------------------------------------------------------
    # M8：零 eval 安全公式 DSL、自定义指标管理与同花顺单向自选同步
    # ------------------------------------------------------------------

    @app.post("/api/v1/indicators/dsl/run", dependencies=[_AUTH_DEP])
    def run_dsl_indicator(body: DslRunRequest) -> dict[str, Any]:
        """使用白名单递归下降引擎安全求值自定义 DSL 指标公式（严禁 `eval`/`exec`）。"""
        bars = body.bars
        eff_tf = body.tf
        if bars is None:
            if not body.code or not body.exchange:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Either 'bars' or ('code' and 'exchange') must be provided",
                )
            try:
                bar_res = load_resampled_bars(
                    resolved_reader,
                    code=body.code,
                    exchange=body.exchange,
                    tf=body.tf,
                    adj=body.adj,
                    limit=body.limit,
                    as_of_date=body.as_of_date,
                    intraday_provider=app.state.intraday_provider,
                )
            except ValueError as exc:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
            except RuntimeError as exc:
                raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc
            bars = bar_res["bars"]
            eff_tf = bar_res["timeframe"]

        try:
            result = evaluate_dsl(body.formula, bars)
        except DSLError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc

        return {"timeframe": eff_tf, **result}

    @app.post("/api/v1/indicators/dsl/translate", dependencies=[_AUTH_DEP])
    def translate_dsl_indicator(body: DslTranslateRequest) -> dict[str, Any]:
        """借助 LLM 将通达信/PineScript/自然语言指标转为受限安全 DSL 并校验语法。"""
        return translate_formula_to_dsl(
            body.source_formula,
            resolved_llm,
            source_lang=body.source_lang,
        )

    @app.get("/api/v1/indicators/custom", dependencies=[_AUTH_DEP])
    def list_custom_indicators() -> dict[str, Any]:
        """列出业务库中保存的所有自定义 DSL 指标公式。"""
        items = resolved_repo.list_indicators()
        return {"count": len(items), "items": [item.to_dict() for item in items]}

    @app.post("/api/v1/indicators/custom", dependencies=[_AUTH_DEP])
    def upsert_custom_indicator(body: CustomIndicatorUpsert) -> dict[str, Any]:
        """新增或更新自定义指标：入库前先经 `parse_dsl` 语法与白名单函数静态校验，阻断非法表达式落库。"""
        try:
            parse_dsl(body.formula)
            if body.alert_enabled and body.alert_timeframe:
                parse_timeframe(body.alert_timeframe)
            saved = resolved_repo.upsert_indicator(body.model_dump())
        except (DSLError, ValueError) as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc
        return {"indicator": saved.to_dict()}

    @app.delete("/api/v1/indicators/custom/{name_or_id}", dependencies=[_AUTH_DEP])
    def delete_custom_indicator(name_or_id: str) -> dict[str, Any]:
        """按指标名称或数字主键 ID 删除自定义 DSL 指标。"""
        target: int | str = int(name_or_id) if name_or_id.isdigit() else name_or_id
        deleted = resolved_repo.delete_indicator(target)
        if not deleted:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Custom indicator {name_or_id!r} not found",
            )
        return {"deleted": True, "target": name_or_id}

    @app.get("/api/v1/channels/ths/status", dependencies=[_AUTH_DEP])
    def ths_channel_status() -> dict[str, Any]:
        """查询同花顺单向自选股同步通道的配置与最近同步状态。"""
        return resolved_ths.get_status()

    @app.post("/api/v1/channels/ths/cookie", dependencies=[_AUTH_DEP])
    def ths_channel_save_cookie(body: ThsCookieRequest) -> dict[str, Any]:
        """加密保存同花顺网页端 Cookie 供单向拉取自选股使用。"""
        try:
            st = resolved_ths.save_cookie(body.cookie)
        except ValueError as exc:
            raise HTTPException(status_code=_HTTP_422, detail=str(exc)) from exc
        return {"saved": True, "status": st}

    @app.post("/api/v1/channels/ths/sync", dependencies=[_AUTH_DEP])
    def ths_channel_sync() -> dict[str, Any]:
        """手动触发一次同花顺单向自选股拉取同步（同步完成后自动刷新监控导出）。"""
        return resolved_ths.sync_once()

    return app


def run_api_server(
    *,
    cfg: AppConfig | None = None,
    src_cfg: SourcesConfig | None = None,
    host: str = "0.0.0.0",
    port: int = 18930,
) -> None:
    """启动 uvicorn 承载 bigb-api 服务，并默认内置轻量级微信 ClawBot 常驻守护线程（零额外容器）。"""
    import uvicorn

    bot_flag = os.environ.get("BIGB_WECHAT_BOT_ENABLED", "true").strip().lower() not in {"0", "false", "no", "off"}
    app = create_app(cfg=cfg, src_cfg=src_cfg, enable_wechat_bot_poller=bot_flag)
    uvicorn.run(app, host=host, port=port, log_level="info")
