"""bigb-api 请求与响应 Pydantic v2 数据契约（Schemas）定义模块。

架构定位：
- 负责 FastAPI 路由的入参反序列化、字段范围约束及跨字段业务校验（例如买区区间、开盘涨跌幅区间、量比下限）。
- 所有模型字段名直接对应对外 REST API 与前端 Web 终端 JSON 契约，严禁随意更名或改变类型。
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator


class LoginRequest(BaseModel):
    """登录接口 `/api/v1/auth/login` 请求体：提交主口令与可选设备标签。"""

    password: str = Field(min_length=1)
    device_label: str = Field(default="", max_length=128)


class LoginResponse(BaseModel):
    """登录成功响应体：同时下发 Bearer 访问令牌与 ISO-8601 过期时间戳。"""

    access_token: str
    token_type: str = "bearer"
    expires_at: str
    device_label: str = ""


class WatchItemCreate(BaseModel):
    """新增或覆盖自选股条目请求体，内置价格区间与盘中监控过滤条件的前置校验。"""

    code: str = Field(min_length=1, max_length=24)
    exchange: str | None = Field(default=None, max_length=8)
    group_name: str = Field(default="default", max_length=64)
    source: Literal["manual", "ths", "ai", "wechat"] = "manual"
    enabled: bool = True
    ths_removed: bool = False
    buy_zone_low: float | None = None
    buy_zone_high: float | None = None
    breakout_price: float | None = None
    stop_loss_price: float | None = None
    open_min_pct: float = -4.0
    open_max_pct: float = 6.0
    min_intraday_vol_ratio: float = 1.0
    require_above_vwap: bool = False
    user_note: str = ""
    ai_note: str = ""
    actor: Literal["web", "wechat", "ths", "datagrip", "api", "cli"] = "web"

    @model_validator(mode="after")
    def _validate_prices(self) -> WatchItemCreate:
        """校验关键价格正数约束、买区上下界顺序、开盘涨跌幅窗口及最小盘中量比。"""
        if self.stop_loss_price is not None and self.stop_loss_price <= 0:
            raise ValueError("stop_loss_price must be > 0")
        if self.breakout_price is not None and self.breakout_price <= 0:
            raise ValueError("breakout_price must be > 0")
        if self.buy_zone_low is not None and self.buy_zone_low <= 0:
            raise ValueError("buy_zone_low must be > 0")
        if self.buy_zone_high is not None and self.buy_zone_high <= 0:
            raise ValueError("buy_zone_high must be > 0")
        if (
            self.buy_zone_low is not None
            and self.buy_zone_high is not None
            and self.buy_zone_low > self.buy_zone_high
        ):
            raise ValueError("buy_zone_low must be <= buy_zone_high")
        if self.open_min_pct >= self.open_max_pct:
            raise ValueError("open_min_pct must be < open_max_pct")
        if self.min_intraday_vol_ratio < 0:
            raise ValueError("min_intraday_vol_ratio must be >= 0")
        return self


class WatchItemPatch(BaseModel):
    """局部更新自选股条目请求体（仅传需变更字段，路由层配合 `exclude_unset=True` 应用补丁）。"""

    group_name: str | None = Field(default=None, max_length=64)
    source: Literal["manual", "ths", "ai", "wechat"] | None = None
    enabled: bool | None = None
    ths_removed: bool | None = None
    buy_zone_low: float | None = None
    buy_zone_high: float | None = None
    breakout_price: float | None = None
    stop_loss_price: float | None = None
    open_min_pct: float | None = None
    open_max_pct: float | None = None
    min_intraday_vol_ratio: float | None = None
    require_above_vwap: bool | None = None
    user_note: str | None = None
    ai_note: str | None = None
    actor: Literal["web", "wechat", "ths", "datagrip", "api", "cli"] = "web"

    @model_validator(mode="after")
    def _validate_prices(self) -> WatchItemPatch:
        """对本次 PATCH 显式提供的价格与风控阈值字段执行合法性校验。"""
        if self.stop_loss_price is not None and self.stop_loss_price <= 0:
            raise ValueError("stop_loss_price must be > 0")
        if self.breakout_price is not None and self.breakout_price <= 0:
            raise ValueError("breakout_price must be > 0")
        if self.buy_zone_low is not None and self.buy_zone_low <= 0:
            raise ValueError("buy_zone_low must be > 0")
        if self.buy_zone_high is not None and self.buy_zone_high <= 0:
            raise ValueError("buy_zone_high must be > 0")
        if (
            self.buy_zone_low is not None
            and self.buy_zone_high is not None
            and self.buy_zone_low > self.buy_zone_high
        ):
            raise ValueError("buy_zone_low must be <= buy_zone_high")
        if (
            self.open_min_pct is not None
            and self.open_max_pct is not None
            and self.open_min_pct >= self.open_max_pct
        ):
            raise ValueError("open_min_pct must be < open_max_pct")
        if self.min_intraday_vol_ratio is not None and self.min_intraday_vol_ratio < 0:
            raise ValueError("min_intraday_vol_ratio must be >= 0")
        return self


class WatchImportPreviewRequest(BaseModel):
    """自选股批量导入只读预览请求体（不落库，仅计算增删改差异预览）。"""

    items: list[dict[str, Any]] = Field(default_factory=list)
    default_group: str = Field(default="default", max_length=64)
    default_source: Literal["manual", "ths", "ai", "wechat"] = "manual"


class ChartPresetUpsert(BaseModel):
    """图表多实例指标预设保存/更新请求体（支持设为主默认预设与默认周期）。"""

    name: str = Field(min_length=1, max_length=64)
    is_default: bool = False
    timeframe: str = Field(default="1D", max_length=16)
    instances: list[dict[str, Any]] = Field(default_factory=list)


class IndicatorRunRequest(BaseModel):
    """按需计算多实例指标请求体：支持直接传入 `bars`，或指定 `(code, exchange)` 由后端加载行情湖计算。"""

    bars: list[dict[str, Any]] | None = None
    code: str | None = None
    exchange: str | None = None
    tf: str = Field(default="1D", max_length=16)
    adj: str = Field(default="qfq", max_length=16)
    limit: int = Field(default=300, ge=1, le=5000)
    as_of_date: str | None = None
    preset: str | None = None
    instances: list[dict[str, Any]] | None = None


class CaseCreateRequest(BaseModel):
    """新建经典复盘案例请求体：支持指定区间自动冻结特征快照并可选渲染历史 K 线截图。"""

    code: str = Field(min_length=1, max_length=24)
    exchange: str | None = Field(default=None, max_length=8)
    name: str = ""
    industry: str = ""
    area: str = ""
    timeframe: str = Field(default="1D", max_length=16)
    start_date: str = Field(min_length=8, max_length=10)
    end_date: str = Field(min_length=8, max_length=10)
    title: str = Field(min_length=1, max_length=200)
    outcome_tag: str = Field(default="win", max_length=32)
    tags: list[str] = Field(default_factory=list)
    template_version: str = Field(default="v1", max_length=16)
    structured_content: dict[str, Any] = Field(default_factory=dict)
    bars: list[dict[str, Any]] | None = None
    render_chart: bool = True


class CasePatchRequest(BaseModel):
    """局部更新已保存复盘案例元信息与结构化正文请求体。"""

    title: str | None = None
    outcome_tag: str | None = None
    tags: list[str] | None = None
    template_version: str | None = None
    structured_content: dict[str, Any] | None = None


class CaseMatchSimilarRequest(BaseModel):
    """相似历史案例检索请求体：可直传特征快照 `features`，或传入标的由后端实时抽取特征匹配。"""

    features: dict[str, Any] | None = None
    code: str | None = None
    exchange: str | None = None
    tf: str = "1D"
    adj: str = "qfq"
    limit: int = Field(default=120, ge=10, le=1000)
    top_k: int = Field(default=3, ge=1, le=20)
    outcome_tag: str | None = None
    industry: str | None = None
    tag: str | None = None


class CaseCompareRequest(BaseModel):
    """当前标的与指定历史案例确定性指标差异对比请求体。"""

    case_id: int = Field(ge=1)
    current_snapshot: dict[str, Any] | None = None
    code: str | None = None
    exchange: str | None = None
    tf: str = "1D"
    adj: str = "qfq"
    limit: int = Field(default=120, ge=10, le=1000)


class AIReviewRequest(BaseModel):
    """个股 AI 视觉/方法论复盘请求体，支持指定 Skill 流派、模型/思考强度覆盖与显式开关 Wind 风险核查。"""

    tf: str = Field(default="1D", max_length=16)
    adj: str = Field(default="qfq", max_length=16)
    preset: str = Field(default="default", max_length=64)
    skill_name: str | None = None
    include_wind: bool = False
    user_prompt: str = ""
    limit: int = Field(default=120, ge=20, le=500)
    model: str | None = Field(default=None, max_length=128)
    thinking_level: str | None = Field(default=None, max_length=32)


class LLMConfigUpdateRequest(BaseModel):
    """运行期热切换默认 LLM 模型与思考强度请求体。"""

    slot: Literal["chat", "vision", "all"] = "all"
    model: str | None = Field(default=None, max_length=128)
    thinking_level: str | None = Field(default=None, max_length=32)


class WindCheckRequest(BaseModel):
    """显式触发 Wind MCP 只读风险/公告情报核查的请求体。"""

    symbol: str | None = None
    code: str | None = None
    exchange: str | None = None
    topic: str = Field(default="risk_check", max_length=64)
    trade_date: str | None = None
    lookback_days: int = Field(default=90, ge=1, le=365)
    tool_name: str | None = Field(default=None, max_length=128)


class WeChatQRCodeRequest(BaseModel):
    """申请微信 ClawBot iLink 扫码登录二维码请求体。"""

    bot_type: str = Field(default="3", max_length=16)


class WeChatQRCodePollRequest(BaseModel):
    """轮询微信扫码授权状态请求体，携带前置接口返回的 `qrcode` 凭证标识。"""

    qrcode: str = Field(min_length=1, max_length=512)


class DslRunRequest(BaseModel):
    """安全公式 DSL 试运行请求体（由零 `eval` 白名单递归下降引擎求值）。"""

    formula: str = Field(min_length=1, max_length=4096)
    bars: list[dict[str, Any]] | None = None
    code: str | None = None
    exchange: str | None = None
    tf: str = Field(default="1D", max_length=16)
    adj: str = Field(default="qfq", max_length=16)
    limit: int = Field(default=240, ge=1, le=5000)
    as_of_date: str | None = None


class DslTranslateRequest(BaseModel):
    """将通达信/PineScript/自然语言指标公式辅助翻译为受限安全 DSL 的请求体。"""

    source_formula: str = Field(min_length=1, max_length=8192)
    source_lang: str = Field(default="auto", max_length=32)


class CustomIndicatorUpsert(BaseModel):
    """保存或更新自定义安全公式指标定义请求体（入库前强制校验 DSL 语法）。"""

    name: str = Field(min_length=1, max_length=64)
    display_mode: Literal["overlay", "pane"] = "overlay"
    formula: str = Field(min_length=1, max_length=4096)
    params_schema: dict[str, Any] = Field(default_factory=dict)
    alert_enabled: bool = False
    alert_timeframe: str | None = Field(default=None, max_length=16)


class ThsCookieRequest(BaseModel):
    """保存同花顺单向自选股同步加密 Cookie 的请求体。"""

    cookie: str = Field(min_length=1, max_length=16384)
