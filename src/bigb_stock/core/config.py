"""集中配置加载、双目录路径解析与单点密钥自动脱敏模块。

所属层级：
    Core 基础设施层（全局配置与密钥安全边界的唯一入口）。

核心架构约束：
    1. **双目录分离**：代码仓只保留 ``*.example.toml`` 与 ``secrets.env.example`` 模板，
       实际配置（``settings.toml``、``sources.toml``）与唯一密钥文件 ``secrets.env``（权限 ``0600``）
       全部位于运行目录 ``$BIGB_HOME/config/`` 下；
    2. **配置优先级**：进程环境变量 > ``secrets.env`` > TOML 配置文件 > 内置安全默认值；
    3. **单点密钥与自动脱敏**：
       - 所有承载敏感凭据的 ``dataclass`` 字段均显式声明 ``repr=False``，防止打印对象时泄露；
       - 加载 ``secrets.env`` 或 ``AppConfig`` / ``SourcesConfig`` 时，自动将有效密钥注册到
         进程级线程安全单例 ``_GLOBAL_REDACTOR``（``SecretRedactor``）；
       - 通过 ``install_loguru_redaction`` 安装全局 Loguru patcher，在所有日志 Sink 写出前，
         同时执行“已注册明文精确替换（按长度降序防子串残留）”与“正则模式兜底脱敏（Bearer / KV 键值对）”。
"""

from __future__ import annotations

import os
import re
import threading
import tomllib
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

# 本地开发默认运行根目录（可通过环境变量 BIGB_HOME 覆盖，例如飞牛 NAS 上设为 /vol2/bigb_stock）
DEFAULT_BIGB_HOME = Path.home() / "bigb_stock"
# 脱敏替换占位符，严禁在日志中输出真实密钥片段
REDACTED = "***REDACTED***"

# 正则兜底脱敏规则：即使某条第三方库日志中的密钥未事先注册，也能自动遮蔽 Bearer Token 与常见 key=value 凭据
_SECRET_PATTERN_RES: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)\b(bearer\s+)([A-Za-z0-9._\-]{8,})"),
    re.compile(
        r"(?i)\b((?:tushare_token|api_key|app_secret|device_key|password|token|secret)\s*[=:]\s*['\"]?)([^\s'\",;}{]{6,})"
    ),
)

# 已知必然包含敏感凭据的环境变量白名单（加载 secrets.env 时强制纳入脱敏集合）
_SECRET_ENV_KEYS: frozenset[str] = frozenset(
    {
        "BIGB_TUSHARE_TOKEN",
        "BIGB_BARK_DEVICE_KEY",
        "BIGB_FEISHU_APP_SECRET",
        "BIGB_GEMINI_API_KEY",
        "BIGB_OPENAI_API_KEY",
        "BIGB_WIND_MCP_TOKEN",
        "WIND_API_KEY",
        "BIGB_PG_PASSWORD",
        "BIGB_PG_DSN",
        "BIGB_WEB_AUTH_SECRET",
        "BIGB_COOKIE_ENC_KEY",
        "BIGB_TV_WEBHOOK_TOKEN",
        "BIGB_NUC_BRIDGE_TOKEN",
        "BIGB_CHOICE_PASSWORD",
    }
)


def _is_valid_secret(val: str) -> bool:
    """判断字符串是否为需要纳入脱敏的真实密钥。

    过滤掉过短字符串（< 6 字符，避免误伤常规业务文本）以及模板示例占位符
    （含 ``your_`` / ``change_me`` / ``placeholder``）。
    """
    s = val.strip()
    if len(s) < 6:
        return False
    low = s.lower()
    return "your_" not in low and "change_me" not in low and "placeholder" not in low


class SecretRedactor:
    """线程安全的进程级密钥注册表与文本脱敏器（服务于 Loguru 等全部输出通道）。"""

    def __init__(self) -> None:
        """初始化互斥锁与待脱敏密钥集合。"""
        self._lock = threading.Lock()
        self._secrets: set[str] = set()

    def register(self, value: str | None) -> None:
        """注册单个密钥值；空值、过短值或示例占位符会被自动忽略。"""
        if not value:
            return
        cleaned = value.strip()
        if _is_valid_secret(cleaned):
            with self._lock:
                self._secrets.add(cleaned)

    def register_many(self, values: Iterable[str | None]) -> None:
        """批量注册多个密钥值。"""
        for val in values:
            self.register(val)

    def clear(self) -> None:
        """清空当前已注册的密钥集合（主要用于单元测试隔离）。"""
        with self._lock:
            self._secrets.clear()

    def snapshot(self) -> tuple[str, ...]:
        """线程安全地获取当前密钥快照，并按字符串长度降序排列。

        按长度降序可确保复合凭据（如包含密码的完整 DSN）优先于其子串（单独密码）被整体替换。
        """
        with self._lock:
            return tuple(sorted(self._secrets, key=len, reverse=True))

    def redact(self, text: str, extra_secrets: Iterable[str] = ()) -> str:
        """对任意文本执行两阶段脱敏，返回已遮蔽敏感信息的字符串。

        阶段 1：将已注册密钥与临时 ``extra_secrets`` 合并并按长度降序精确替换；
        阶段 2：应用 ``_SECRET_PATTERN_RES`` 正则模式，兜底遮蔽未注册的 Bearer/KV 凭据。
        """
        if not text:
            return text
        masked = text
        combined = set(self.snapshot())
        for item in extra_secrets:
            if item and _is_valid_secret(item):
                combined.add(item.strip())
        # 按长度从长到短替换，避免短子串先被替换破坏长密钥的完整匹配
        for secret in sorted(combined, key=len, reverse=True):
            if secret in masked:
                masked = masked.replace(secret, REDACTED)
        # 正则二次扫尾，拦截第三方异常栈或 HTTP 头中临时出现的未知凭据
        for pat in _SECRET_PATTERN_RES:
            masked = pat.sub(rf"\1{REDACTED}", masked)
        return masked


# 进程内全局脱敏器单例，贯穿配置加载与日志记录全生命周期
_GLOBAL_REDACTOR = SecretRedactor()


def register_secret(value: str | None) -> None:
    """向全局脱敏器注册一条敏感密钥。"""
    _GLOBAL_REDACTOR.register(value)


def redact_secrets(text: str, extra_secrets: Iterable[str] = ()) -> str:
    """使用全局脱敏器对给定文本进行敏感信息遮蔽。"""
    return _GLOBAL_REDACTOR.redact(text, extra_secrets=extra_secrets)


def create_redaction_filter(
    extra_secrets: Iterable[str] = (),
) -> Callable[[dict[str, Any]], bool]:
    """构造 Loguru 兼容的脱敏过滤函数，同时遮蔽 ``record["message"]`` 与 ``record["extra"]`` 中的字符串。"""
    extras = tuple(s for s in extra_secrets if s and _is_valid_secret(s))

    def _filter(record: dict[str, Any]) -> bool:
        """原地脱敏单条 Loguru 日志记录，并始终放行记录继续输出。"""
        msg = record.get("message")
        if isinstance(msg, str):
            record["message"] = _GLOBAL_REDACTOR.redact(msg, extra_secrets=extras)
        extra = record.get("extra")
        if isinstance(extra, dict):
            for k, v in list(extra.items()):
                if isinstance(v, str):
                    extra[k] = _GLOBAL_REDACTOR.redact(v, extra_secrets=extras)
        return True

    return _filter


def install_loguru_redaction(extra_secrets: Iterable[str] = ()) -> None:
    """将密钥自动脱敏挂载为 Loguru 全局 ``patcher``，覆盖后续所有终端与文件 Sink。"""
    from loguru import logger

    _GLOBAL_REDACTOR.register_many(extra_secrets)
    filt = create_redaction_filter()

    def _patcher(record: dict[str, Any]) -> None:
        filt(record)

    logger.configure(patcher=_patcher)


def resolve_bigb_home(home: str | Path | None = None) -> Path:
    """解析运行与数据根目录 ``BIGB_HOME``（优先级：显式参数 > 环境变量 > ``DEFAULT_BIGB_HOME``）。"""
    if home is not None:
        return Path(home).expanduser()
    env_home = os.getenv("BIGB_HOME", "").strip()
    if env_home:
        return Path(env_home).expanduser()
    return DEFAULT_BIGB_HOME


def _parse_env_file(path: Path) -> dict[str, str]:
    """轻量解析 ``.env`` 风格密钥文件，支持注释行、``export `` 前缀、首尾成对引号与行内注释。"""
    parsed: dict[str, str] = {}
    if not path.exists():
        return parsed
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        # 剥离首尾对称引号；非引号包裹的值允许使用 " #" 追加行尾注释（不误删密码内的 # 字符）
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        parsed[key] = value
    return parsed


def load_secrets_env(
    path: str | Path | None = None,
    *,
    home: str | Path | None = None,
) -> dict[str, str]:
    """静默加载单点密钥文件 ``$BIGB_HOME/config/secrets.env``，并将敏感项自动注册至全局脱敏器。

    查找优先级：显式 ``path`` > 环境变量 ``BIGB_SECRETS_FILE`` > ``<BIGB_HOME>/config/secrets.env``。
    """
    if path is not None:
        target = Path(path).expanduser()
    else:
        env_file = os.getenv("BIGB_SECRETS_FILE", "").strip()
        target = (
            Path(env_file).expanduser()
            if env_file
            else resolve_bigb_home(home) / "config" / "secrets.env"
        )
    secrets = _parse_env_file(target)
    # 命中已知敏感键或键名含 TOKEN/SECRET/KEY/PASSWORD 时立即登记，保证后续日志全自动脱敏
    for k, v in secrets.items():
        if k in _SECRET_ENV_KEYS or any(
            tok in k.upper() for tok in ("TOKEN", "SECRET", "KEY", "PASSWORD")
        ):
            _GLOBAL_REDACTOR.register(v)
    return secrets


def _lookup(key: str, secrets: dict[str, str], default: str = "") -> str:
    """按“进程环境变量 > secrets.env > 默认值”三级优先级读取字符串配置项。"""
    env_val = os.getenv(key)
    if env_val is not None and env_val != "":
        return env_val
    sec_val = secrets.get(key)
    if sec_val is not None and sec_val != "":
        return sec_val
    return default


def _lookup_bool(key: str, secrets: dict[str, str], default: bool) -> bool:
    """按三级优先级读取布尔开关配置（``1/true/yes/on`` 解析为 True）。"""
    raw = _lookup(key, secrets, "")
    if raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _resolve_path(raw: str, base_dir: Path) -> Path:
    """解析目录/文件路径：绝对路径原样展开，相对路径相对于 ``base_dir``（即 ``BIGB_HOME``）解析。"""
    p = Path(raw).expanduser()
    return p if p.is_absolute() else (base_dir / p)


def _parse_trusted_proxies(env_raw: str, toml_raw: Any) -> tuple[str, ...]:
    """解析受信任反代白名单（支持环境变量逗号分隔或 TOML 列表），默认返回空元组。"""
    if env_raw.strip():
        return tuple(p.strip() for p in env_raw.split(",") if p.strip())
    if isinstance(toml_raw, list):
        return tuple(str(p).strip() for p in toml_raw if str(p).strip())
    if isinstance(toml_raw, str) and toml_raw.strip():
        return tuple(p.strip() for p in toml_raw.split(",") if p.strip())
    return ()


@dataclass(frozen=True, slots=True)
class FeishuConfig:
    """飞书自建应用推送通道配置（``app_secret`` 隐藏于 repr）。"""

    enabled: bool = False  # 是否启用飞书推送
    app_id: str = ""  # 飞书应用 App ID
    app_secret: str = field(default="", repr=False)  # 飞书应用密钥（仅存于 secrets.env）
    receive_id_type: str = "open_id"  # 接收方 ID 类型（open_id / chat_id / user_id）
    receive_id: str = ""  # 接收消息的目标 ID


@dataclass(frozen=True, slots=True)
class BarkConfig:
    """iOS Bark 强提醒推送通道配置（``device_key`` 隐藏于 repr）。"""

    enabled: bool = False  # 是否启用 Bark 推送
    server_url: str = "https://api.day.app"  # Bark 服务端基础地址（支持自建）
    device_key: str = field(default="", repr=False)  # iOS 设备推送 Key
    group: str = "bigb_stock"  # 通知栏分组名
    sound: str = "alarm"  # 触发提醒铃声
    critical_level: str = "critical"  # 高优告警级别（critical 可穿透 iOS 静音模式）


@dataclass(frozen=True, slots=True)
class GeminiConfig:
    """Google Gemini 多模态复盘与 AI 助手配置（NAS 可直连，``proxy_url`` 可留空）。"""

    enabled: bool = False  # 是否启用 Gemini 模型
    api_key: str = field(default="", repr=False)  # Gemini API Key
    model: str = "gemini-2.5-flash"  # 默认调用模型名称
    proxy_url: str = ""  # 可选 HTTP/SOCKS 代理地址；直连环境留空
    base_url: str = ""  # 可选自定义中转网关 URL
    timeout_sec: float = 60.0  # 单次推理 HTTP 超时时间（秒）
    thinking_level: str | None = None  # 可选思考强度（minimal/low/medium/high/xhigh）
    thinking_budget: int | None = None  # 可选思考 Token 预算上限（整数，0=关闭）


@dataclass(frozen=True, slots=True)
class OpenAIConfig:
    """OpenAI 兼容接口配置（用于备选复盘/助手大模型通道）。"""

    enabled: bool = False  # 是否启用 OpenAI 兼容模型
    api_key: str = field(default="", repr=False)  # API Key
    model: str = "gpt-4o-mini"  # 模型名称
    base_url: str = ""  # 兼容网关地址（为空时走官方默认端点）
    timeout_sec: float = 60.0  # 请求超时（秒）


@dataclass(frozen=True, slots=True)
class WebConfig:
    """Web API 与看板服务监听与访问边界配置。"""

    host: str = "0.0.0.0"  # 监听地址
    port: int = 8080  # 监听端口
    web_public_enabled: bool = False  # 默认仅允许内网访问，开启公网前须先配置强认证密钥
    trusted_proxies: tuple[str, ...] = ()  # 显式受信任反代 IP/CIDR 白名单；默认空（不信任任何代理头）


@dataclass(frozen=True, slots=True)
class NucBridgeConfig:
    """局域网 Windows NUC 实时行情/券商桥接客户端配置。"""

    enabled: bool = False  # 是否启用 NUC 桥接行情源
    host: str = "192.168.1.50"  # NUC 局域网 IP
    port: int = 18900  # 桥接服务端口
    token: str = field(default="", repr=False)  # 桥接鉴权 Token
    heartbeat_timeout_sec: float = 15.0  # 心跳失联判定阈值（秒）


@dataclass(frozen=True, slots=True)
class AppConfig:
    """系统全局主配置快照（不可变对象，敏感字段全部声明 ``repr=False``）。

    汇总目录布局、数据湖与数据库凭据、推送通道、大模型配置、Web 安全参数、
    TradingView 联动、策略风控阈值及盘中盯盘轮询参数。
    """

    bigb_home: Path = DEFAULT_BIGB_HOME  # 运行数据根目录
    data_dir: Path = DEFAULT_BIGB_HOME / "data"  # 数据目录根路径
    raw_dir: Path = DEFAULT_BIGB_HOME / "data" / "raw"  # 第一层 Parquet 行情湖目录
    db_path: Path = DEFAULT_BIGB_HOME / "db" / "catalog.duckdb"  # DuckDB 本地目录库路径
    workspace_dir: Path = DEFAULT_BIGB_HOME / "workspace"  # 跨容器共享工作区（计划/自选/节假日 JSON）
    artifacts_dir: Path = DEFAULT_BIGB_HOME / "artifacts"  # 复盘图表与研究报告产出目录
    log_dir: Path = DEFAULT_BIGB_HOME / "logs"  # 运行日志目录
    plugins_dir: Path = DEFAULT_BIGB_HOME / "plugins"  # 外部数据源插件目录
    skills_dir: Path = DEFAULT_BIGB_HOME / "skills"  # AI 助手扩展技能目录
    mcp_config_path: Path = DEFAULT_BIGB_HOME / "config" / "mcp_servers.toml"  # 第二层只读 MCP 配置文件路径
    tushare_token: str = field(default="", repr=False)  # Tushare Pro API Token
    tushare_interval_sec: float = 0.22  # Tushare 请求限流最小间隔（秒）
    feishu: FeishuConfig = field(default_factory=FeishuConfig)  # 飞书通道配置
    bark: BarkConfig = field(default_factory=BarkConfig)  # Bark 通道配置
    gemini: GeminiConfig = field(default_factory=GeminiConfig)  # Gemini 大模型配置
    openai: OpenAIConfig = field(default_factory=OpenAIConfig)  # OpenAI 兼容配置
    web: WebConfig = field(default_factory=WebConfig)  # Web 服务配置
    nuc_bridge: NucBridgeConfig = field(default_factory=NucBridgeConfig)  # NUC 行情桥接配置
    wind_mcp_token: str = field(default="", repr=False)  # 第二层外部只读情报 Wind MCP Token
    pg_password: str = field(default="", repr=False)  # 第三层 PostgreSQL 密码
    pg_dsn: str = field(default="", repr=False)  # PostgreSQL 完整连接串
    web_auth_secret: str = field(default="", repr=False)  # Web 会话/令牌签名密钥
    cookie_enc_key: str = field(default="", repr=False)  # Cookie 加密密钥
    tv_watchlist_enabled: bool = True  # 是否生成 TradingView 自选导入清单
    tv_webhook_enabled: bool = False  # 是否启用 TradingView Webhook 告警接收
    tv_webhook_token: str = field(default="", repr=False)  # TradingView Webhook 校验令牌
    tv_webhook_port: int = 18910  # Webhook 监听端口
    default_backfill_start: str = "2022-01-01"  # 首次全量回补默认起始日期
    max_daily_picks: int = 5  # 每日精选最大入选数量
    max_limit_up_streak: int = 3  # 候选连板数硬上限（过滤高位博弈）
    weak_market_breadth_floor: float = 0.35  # 弱市保护阈值（全市场站上 MA20 占比下限）
    allow_zero_picks_on_weak_market: bool = True  # 弱市下是否允许空仓（返回 0 只精选）
    poll_interval_sec: float = 3.0  # 盘中行情轮询周期（秒）
    watch_reload_interval_sec: float = 30.0  # 手工自选与计划热重载检查间隔（秒）
    alert_cooldown_sec: float = 300.0  # 同标的同类型告警冷却时间（秒，防刷屏）
    auction_open_min_pct: float = -3.0  # 默认集合竞价开盘跌幅下限（%）
    auction_open_max_pct: float = 5.0  # 默认集合竞价开盘涨幅上限（%）
    min_intraday_vol_ratio: float = 1.2  # 默认突破触发最小盘中量比
    require_above_vwap: bool = True  # 默认是否要求现价位于分时均价上方

    def __post_init__(self) -> None:
        """当显式指定非默认 `bigb_home` 时，将未单独覆盖的子路径默认重定位到该 `bigb_home` 下。"""
        if self.bigb_home != DEFAULT_BIGB_HOME:
            derived = (
                ("data_dir", "data"),
                ("raw_dir", "data/raw"),
                ("db_path", "db/catalog.duckdb"),
                ("workspace_dir", "workspace"),
                ("artifacts_dir", "artifacts"),
                ("log_dir", "logs"),
                ("plugins_dir", "plugins"),
                ("skills_dir", "skills"),
                ("mcp_config_path", "config/mcp_servers.toml"),
            )
            for attr, rel in derived:
                if getattr(self, attr) == DEFAULT_BIGB_HOME / rel:
                    object.__setattr__(self, attr, self.bigb_home / rel)


@dataclass(frozen=True, slots=True)
class SourcesConfig:
    """多数据源路由与档位配置（对应 ``sources.toml``）。

    用于决定 Tushare 账户档位（``pro`` / ``free``）、各类行情表的批处理主源路由
    （保证 ``daily_kline`` 与 ``adj_factor`` 主源一致，资金流按档位隔离）及实时行情主备切换。
    """

    tushare_tier: Literal["pro", "free"] = "pro"  # Tushare 积分档位（影响资金流与高阶表路由）
    batch_routing: dict[str, str] = field(default_factory=dict)  # 批处理表名 -> 数据源名称映射
    realtime_primary: str = "tencent"  # 盘中实时行情主源（tencent / sina / eastmoney / tdx / qmt）
    realtime_fallback: str = "sina"  # 盘中实时行情兜底备源
    poll_interval_sec: float = 3.0  # 实时源轮询周期（秒）
    plugins: dict[str, dict[str, Any]] = field(default_factory=dict)  # 第三方数据源插件配置块
    choice_enabled: bool = False  # 是否启用东方财富 Choice 终端数据接入
    choice_username: str = field(default="", repr=False)  # Choice 登录账号
    choice_password: str = field(default="", repr=False)  # Choice 登录密码
    choice_auto_logout: bool = True  # 批处理采集结束后是否自动登出 Choice 释放会话


def register_secrets_from_config(cfg: AppConfig) -> None:
    """将 ``AppConfig`` 中所有已知敏感字段一次性注册到全局 ``SecretRedactor``。"""
    _GLOBAL_REDACTOR.register_many(
        (
            cfg.tushare_token,
            cfg.feishu.app_secret,
            cfg.bark.device_key,
            cfg.gemini.api_key,
            cfg.openai.api_key,
            cfg.nuc_bridge.token,
            cfg.wind_mcp_token,
            cfg.pg_password,
            cfg.pg_dsn,
            cfg.web_auth_secret,
            cfg.cookie_enc_key,
            cfg.tv_webhook_token,
        )
    )


def _resolve_config_file(
    path: str | Path | None,
    *,
    home: Path,
    default_name: str,
    example_name: str,
) -> Path | None:
    """按回退顺序定位实际可读的 TOML 配置文件。

    - 若指定了 ``path``：优先使用该路径 -> 不存在时回退 ``$BIGB_HOME/config/<default_name>`` -> 再回退同级模板 ``<example_name>``；
    - 若未指定 ``path``：优先 ``$BIGB_HOME/config/<default_name>`` -> 回退 ``$BIGB_HOME/config/<example_name>``。
    """
    if path is not None:
        p = Path(path).expanduser()
        if p.exists():
            return p
        home_cand = home / "config" / default_name
        if home_cand.exists():
            return home_cand
        fallback = p.parent / example_name
        return fallback if fallback.exists() else None
    home_cand = home / "config" / default_name
    if home_cand.exists():
        return home_cand
    home_example = home / "config" / example_name
    return home_example if home_example.exists() else None


def _resolve_secrets_for_config(
    cfg_file: Path | None,
    *,
    home: Path,
    secrets_path: str | Path | None,
) -> dict[str, str]:
    """根据配置文件上下文解析对应的 ``secrets.env``，避免独立目录测试误读宿主全局密钥。

    解析顺序：
        1. 显式传入的 ``secrets_path``；
        2. 与 ``cfg_file`` 同目录下的 ``secrets.env``；
        3. 环境变量 ``BIGB_SECRETS_FILE``；
        4. 仅当未指定独立外部配置目录（即 ``cfg_file`` 为空或正位于 ``$BIGB_HOME/config`` 下）时，
           才加载默认 ``$BIGB_HOME/config/secrets.env``。
    """
    if secrets_path is not None:
        return load_secrets_env(secrets_path, home=home)
    if cfg_file is not None:
        sibling = cfg_file.parent / "secrets.env"
        if sibling.exists():
            return load_secrets_env(sibling, home=home)
    env_secrets = os.getenv("BIGB_SECRETS_FILE", "").strip()
    if env_secrets:
        return load_secrets_env(env_secrets, home=home)
    default_secrets = home / "config" / "secrets.env"
    if cfg_file is None or cfg_file.resolve().parent == (home / "config").resolve():
        return load_secrets_env(default_secrets, home=home)
    return {}


def load_app_config(
    path: str | Path | None = None,
    *,
    secrets_path: str | Path | None = None,
    home: str | Path | None = None,
) -> AppConfig:
    """加载并组装全局 ``AppConfig``，并在返回前自动注册全部密钥至脱敏器。

    Args:
        path: 可选 ``settings.toml`` 文件路径；缺省时在 ``BIGB_HOME/config/`` 下查找。
        secrets_path: 可选 ``secrets.env`` 路径覆盖。
        home: 可选 ``BIGB_HOME`` 根目录覆盖。

    Returns:
        已完成路径解析、优先级合并与脱敏登记的不可变 ``AppConfig`` 实例。
    """
    bigb_home = resolve_bigb_home(home)
    cfg_file = _resolve_config_file(
        path,
        home=bigb_home,
        default_name="settings.toml",
        example_name="settings.example.toml",
    )
    raw: dict[str, Any] = {}
    if cfg_file is not None:
        with open(cfg_file, "rb") as f:
            raw = tomllib.load(f)

    secrets = _resolve_secrets_for_config(cfg_file, home=bigb_home, secrets_path=secrets_path)

    paths = raw.get("paths", {})
    ts = raw.get("tushare", {})
    fs = raw.get("feishu", {})
    bk = raw.get("bark", {})
    gm = raw.get("gemini", {})
    oa = raw.get("openai", {})
    wb = raw.get("web", {})
    nuc = raw.get("nuc_bridge", {})
    tv = raw.get("tradingview", {})
    st = raw.get("strategy", {})
    mon = raw.get("monitor", {})

    cfg = AppConfig(
        bigb_home=bigb_home,
        data_dir=_resolve_path(_lookup("BIGB_DATA_DIR", secrets, str(paths.get("data_dir", "data"))), bigb_home),
        raw_dir=_resolve_path(_lookup("BIGB_RAW_DIR", secrets, str(paths.get("raw_dir", "data/raw"))), bigb_home),
        db_path=_resolve_path(_lookup("BIGB_DB_PATH", secrets, str(paths.get("db_path", "db/catalog.duckdb"))), bigb_home),
        workspace_dir=_resolve_path(
            _lookup("BIGB_WORKSPACE_DIR", secrets, str(paths.get("workspace_dir", "workspace"))),
            bigb_home,
        ),
        artifacts_dir=_resolve_path(
            _lookup("BIGB_ARTIFACTS_DIR", secrets, str(paths.get("artifacts_dir", "artifacts"))),
            bigb_home,
        ),
        log_dir=_resolve_path(_lookup("BIGB_LOG_DIR", secrets, str(paths.get("log_dir", "logs"))), bigb_home),
        plugins_dir=_resolve_path(
            _lookup("BIGB_PLUGINS_DIR", secrets, str(paths.get("plugins_dir", "plugins"))),
            bigb_home,
        ),
        skills_dir=_resolve_path(
            _lookup("BIGB_SKILLS_DIR", secrets, str(paths.get("skills_dir", "skills"))),
            bigb_home,
        ),
        mcp_config_path=_resolve_path(
            _lookup("BIGB_MCP_CONFIG", secrets, str(paths.get("mcp_config_path", "config/mcp_servers.toml"))),
            bigb_home,
        ),
        tushare_token=_lookup("BIGB_TUSHARE_TOKEN", secrets, str(ts.get("token", ""))),
        tushare_interval_sec=float(ts.get("request_interval_sec", 0.22)),
        feishu=FeishuConfig(
            enabled=_lookup_bool("BIGB_FEISHU_ENABLED", secrets, bool(fs.get("enabled", False))),
            app_id=_lookup("BIGB_FEISHU_APP_ID", secrets, str(fs.get("app_id", ""))),
            app_secret=_lookup("BIGB_FEISHU_APP_SECRET", secrets, str(fs.get("app_secret", ""))),
            receive_id_type=_lookup(
                "BIGB_FEISHU_RECEIVE_ID_TYPE",
                secrets,
                str(fs.get("receive_id_type", "open_id")),
            ),
            receive_id=_lookup("BIGB_FEISHU_RECEIVE_ID", secrets, str(fs.get("receive_id", ""))),
        ),
        bark=BarkConfig(
            enabled=_lookup_bool("BIGB_BARK_ENABLED", secrets, bool(bk.get("enabled", False))),
            server_url=_lookup(
                "BIGB_BARK_SERVER_URL",
                secrets,
                str(bk.get("server_url", "https://api.day.app")),
            ),
            device_key=_lookup("BIGB_BARK_DEVICE_KEY", secrets, str(bk.get("device_key", ""))),
            group=_lookup("BIGB_BARK_GROUP", secrets, str(bk.get("group", "bigb_stock"))),
            sound=_lookup("BIGB_BARK_SOUND", secrets, str(bk.get("sound", "alarm"))),
            critical_level=_lookup(
                "BIGB_BARK_LEVEL",
                secrets,
                str(bk.get("critical_level", "critical")),
            ),
        ),
        gemini=GeminiConfig(
            enabled=_lookup_bool("BIGB_GEMINI_ENABLED", secrets, bool(gm.get("enabled", False))),
            api_key=_lookup("BIGB_GEMINI_API_KEY", secrets, str(gm.get("api_key", ""))),
            model=_lookup("BIGB_GEMINI_MODEL", secrets, str(gm.get("model", "gemini-2.5-flash"))),
            proxy_url=_lookup("BIGB_GEMINI_PROXY_URL", secrets, str(gm.get("proxy_url", ""))),
            base_url=_lookup("BIGB_GEMINI_BASE_URL", secrets, str(gm.get("base_url", ""))),
            timeout_sec=float(_lookup("BIGB_GEMINI_TIMEOUT", secrets, str(gm.get("timeout_sec", 60.0)))),
            thinking_level=(
                _lookup("BIGB_GEMINI_THINKING_LEVEL", secrets, str(gm.get("thinking_level", "") or "")).strip() or None
            ),
            thinking_budget=(
                int(tb)
                if (tb := _lookup("BIGB_GEMINI_THINKING_BUDGET", secrets, str(gm.get("thinking_budget", "") or "")).strip())
                else None
            ),
        ),
        openai=OpenAIConfig(
            enabled=_lookup_bool("BIGB_OPENAI_ENABLED", secrets, bool(oa.get("enabled", False))),
            api_key=_lookup("BIGB_OPENAI_API_KEY", secrets, str(oa.get("api_key", ""))),
            model=_lookup("BIGB_OPENAI_MODEL", secrets, str(oa.get("model", "gpt-4o-mini"))),
            base_url=_lookup("BIGB_OPENAI_BASE_URL", secrets, str(oa.get("base_url", ""))),
            timeout_sec=float(_lookup("BIGB_OPENAI_TIMEOUT", secrets, str(oa.get("timeout_sec", 60.0)))),
        ),
        web=WebConfig(
            host=_lookup("BIGB_WEB_HOST", secrets, str(wb.get("host", "0.0.0.0"))),
            port=int(_lookup("BIGB_WEB_PORT", secrets, str(wb.get("port", 8080)))),
            web_public_enabled=_lookup_bool(
                "BIGB_WEB_PUBLIC_ENABLED",
                secrets,
                bool(wb.get("web_public_enabled", False)),
            ),
            trusted_proxies=_parse_trusted_proxies(
                _lookup("BIGB_TRUSTED_PROXIES", secrets, ""),
                wb.get("trusted_proxies"),
            ),
        ),
        nuc_bridge=NucBridgeConfig(
            enabled=_lookup_bool("BIGB_NUC_BRIDGE_ENABLED", secrets, bool(nuc.get("enabled", False))),
            host=_lookup("BIGB_NUC_BRIDGE_HOST", secrets, str(nuc.get("host", "192.168.1.50"))),
            port=int(_lookup("BIGB_NUC_BRIDGE_PORT", secrets, str(nuc.get("port", 18900)))),
            token=_lookup("BIGB_NUC_BRIDGE_TOKEN", secrets, str(nuc.get("token", ""))),
            heartbeat_timeout_sec=float(nuc.get("heartbeat_timeout_sec", 15.0)),
        ),
        wind_mcp_token=_lookup("BIGB_WIND_MCP_TOKEN", secrets, ""),
        pg_password=_lookup("BIGB_PG_PASSWORD", secrets, ""),
        pg_dsn=_lookup("BIGB_PG_DSN", secrets, ""),
        web_auth_secret=_lookup("BIGB_WEB_AUTH_SECRET", secrets, ""),
        cookie_enc_key=_lookup("BIGB_COOKIE_ENC_KEY", secrets, ""),
        tv_watchlist_enabled=bool(tv.get("watchlist_enabled", True)),
        tv_webhook_enabled=_lookup_bool(
            "BIGB_TV_WEBHOOK_ENABLED",
            secrets,
            bool(tv.get("webhook_enabled", False)),
        ),
        tv_webhook_token=_lookup("BIGB_TV_WEBHOOK_TOKEN", secrets, str(tv.get("webhook_token", ""))),
        tv_webhook_port=int(tv.get("webhook_port", 18910)),
        default_backfill_start=str(st.get("default_backfill_start", "2022-01-01")),
        max_daily_picks=int(st.get("max_daily_picks", 5)),
        max_limit_up_streak=int(st.get("max_limit_up_streak", 3)),
        weak_market_breadth_floor=float(st.get("weak_market_breadth_floor", 0.35)),
        allow_zero_picks_on_weak_market=bool(st.get("allow_zero_picks_on_weak_market", True)),
        poll_interval_sec=float(mon.get("poll_interval_sec", 3.0)),
        watch_reload_interval_sec=float(mon.get("watch_reload_interval_sec", 30.0)),
        alert_cooldown_sec=float(mon.get("alert_cooldown_sec", 300.0)),
        auction_open_min_pct=float(mon.get("auction_open_min_pct", -3.0)),
        auction_open_max_pct=float(mon.get("auction_open_max_pct", 5.0)),
        min_intraday_vol_ratio=float(mon.get("min_intraday_vol_ratio", 1.2)),
        require_above_vwap=bool(mon.get("require_above_vwap", True)),
    )
    # 将所有敏感字段集中登记到全局脱敏器，确保后续业务与异常日志不泄露凭据
    register_secrets_from_config(cfg)
    return cfg


def load_sources_config(
    path: str | Path | None = None,
    *,
    secrets_path: str | Path | None = None,
    home: str | Path | None = None,
) -> SourcesConfig:
    """加载多数据源路由配置（``sources.toml``），校验 Tushare 档位并注册 Choice 密钥。

    架构约定：
        - 默认批处理路由确保 ``daily_kline`` 与 ``adj_factor`` 共享 ``tushare`` 主源，防止复权漂移；
        - 免费档东方财富资金流物理隔离在 ``moneyflow_em`` 表，与 Tushare ``moneyflow`` 互不污染；
        - 若配置了 Choice 密码则立即登记至全局 ``SecretRedactor``。

    Raises:
        ValueError: 当 ``tushare_tier`` 非 ``"pro"`` 且非 ``"free"`` 时抛出。
    """
    bigb_home = resolve_bigb_home(home)
    cfg_file = _resolve_config_file(
        path,
        home=bigb_home,
        default_name="sources.toml",
        example_name="sources.example.toml",
    )
    secrets = _resolve_secrets_for_config(cfg_file, home=bigb_home, secrets_path=secrets_path)

    # 默认多源路由表：K 线与复权因子绑定同一主源，免费档资金流独立落入 moneyflow_em
    default_routing = {
        "trade_cal": "tushare",
        "stock_basic": "tushare",
        "daily_kline": "tushare",
        "adj_factor": "tushare",
        "daily_basic": "tushare",
        "sw_index": "tushare",
        "index_daily": "tushare",
        "stk_limit": "tushare",
        "moneyflow": "tushare",
        "moneyflow_em": "eastmoney",
        "hist_st_flags": "baostock",
        "intraday_bar": "tdx",
        "l2_archive": "l2_local",
    }

    if cfg_file is None:
        tier_raw = _lookup("BIGB_TUSHARE_TIER", secrets, "pro").strip().lower()
        if tier_raw not in {"pro", "free"}:
            raise ValueError(f"invalid tushare_tier: {tier_raw!r}, expected 'pro' or 'free'")
        tier: Literal["pro", "free"] = "free" if tier_raw == "free" else "pro"
        return SourcesConfig(
            tushare_tier=tier,
            batch_routing=default_routing,
            realtime_primary=_lookup("BIGB_REALTIME_PRIMARY", secrets, "tencent"),
            realtime_fallback=_lookup("BIGB_REALTIME_FALLBACK", secrets, "sina"),
        )

    with open(cfg_file, "rb") as f:
        raw = tomllib.load(f)

    ts_section = raw.get("tushare", {})
    raw_tier = _lookup(
        "BIGB_TUSHARE_TIER",
        secrets,
        str(raw.get("tushare_tier", ts_section.get("tier", "pro"))),
    ).strip().lower()
    if raw_tier not in {"pro", "free"}:
        raise ValueError(f"invalid tushare_tier: {raw_tier!r}, expected 'pro' or 'free'")
    resolved_tier: Literal["pro", "free"] = "free" if raw_tier == "free" else "pro"

    batch = {str(k): str(v) for k, v in raw.get("batch_routing", {}).items()} or default_routing
    rt = raw.get("realtime_routing", {})
    ch = raw.get("choice", {})
    plugins = {str(k): dict(v) for k, v in raw.get("plugins", {}).items() if isinstance(v, dict)}

    # Choice 密码可能仅存在于 sources.toml 或环境变量中，此处同样纳入全局脱敏器
    choice_pw = _lookup("BIGB_CHOICE_PASSWORD", secrets, str(ch.get("password", "")))
    if choice_pw:
        _GLOBAL_REDACTOR.register(choice_pw)

    return SourcesConfig(
        tushare_tier=resolved_tier,
        batch_routing=batch,
        realtime_primary=_lookup("BIGB_REALTIME_PRIMARY", secrets, str(rt.get("primary", "tencent"))),
        realtime_fallback=_lookup("BIGB_REALTIME_FALLBACK", secrets, str(rt.get("fallback", "sina"))),
        poll_interval_sec=float(rt.get("poll_interval_sec", 3.0)),
        plugins=plugins,
        choice_enabled=_lookup_bool("BIGB_CHOICE_ENABLED", secrets, bool(ch.get("enabled", False))),
        choice_username=_lookup("BIGB_CHOICE_USERNAME", secrets, str(ch.get("username", ""))),
        choice_password=choice_pw,
        choice_auto_logout=bool(ch.get("auto_logout", True)),
    )


def load_archetypes_config(
    path: str | Path | None = None,
    *,
    home: str | Path | None = None,
) -> dict[str, dict[str, Any]]:
    """加载股性分类参数模板（``stock_archetypes.toml``），供复盘风控与兜底计划使用。

    优先读取运行目录 ``$BIGB_HOME/config/stock_archetypes.toml``，若不存在则回退到
    代码仓内置的默认 ``config/stock_archetypes.toml``。
    """
    candidates: list[Path] = []
    if path is not None:
        candidates.append(Path(path).expanduser())
    else:
        candidates.append(resolve_bigb_home(home) / "config" / "stock_archetypes.toml")
        candidates.append(Path(__file__).resolve().parents[3] / "config" / "stock_archetypes.toml")
    target = next((p for p in candidates if p.exists()), None)
    if target is None:
        return {}
    with open(target, "rb") as f:
        raw = tomllib.load(f)
    return dict(raw.get("archetypes", {}))
