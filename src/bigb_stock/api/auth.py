"""bigb-api 网络边界守卫、登录限流与双通道 JWT 鉴权模块。

架构定位与安全模型：
1. **内网 IP 守卫（PrivateNetworkGuardMiddleware）**：
   - 当配置 `web_public_enabled=false` 时，强制拦截一切公网来访 IP（返回 403 Forbidden），仅放行回环、RFC1918/RFC4193 私有段及链路本地地址。
   - 代理头防伪造原则：若直连对端已是公网 IP，绝不轻信 `X-Forwarded-For` / `X-Real-IP`；仅当直连来自内网反代或本机测试客户端时，才穿透读取真实来访 IP。
2. **滑动时间窗登录限流（LoginRateLimiter）**：
   - 按来访 IP 维护失败时间戳队列，防止对 `/api/v1/auth/login` 的暴力口令枚举，超限时返回 429 与 `Retry-After`。
3. **双通道 JWT 鉴权（AuthManager & require_auth）**：
   - 支持 `Authorization: Bearer <token>`（CLI/脚本/外部调用）与 `HttpOnly` Cookie（Web 终端）双通道提取。
   - 密码比对使用常量时间 `hmac.compare_digest` 防止计时侧信道；密码与 JWT 密钥均自动注册到全局脱敏器。
   - 登出或吊销时按 SHA-256 哈希加入内存与数据库撤销表，避免明文 Token 落盘或泄露。
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import os
import threading
import time
import uuid
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import jwt
from fastapi import HTTPException, Request, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from bigb_stock.core.config import AppConfig, load_secrets_env, register_secret

# Web 终端 HttpOnly 鉴权 Cookie 名称（前后端与测试契约约定，切勿修改）
ACCESS_COOKIE_NAME = "bigb_access_token"
# JWT 签名算法固定为对称 HMAC-SHA256，防止 alg=none 等降级攻击
_JWT_ALGORITHM = "HS256"


def _clean_ip_literal(raw: str | None) -> str:
    """清洗原始 IP 字符串，剥离方括号、端口号及 IPv6 网卡区域后缀（`%eth0`）。

    参数:
        raw: 原始来访主机字符串，可能为 `[::1]:8080`、`192.168.1.2:51234` 或带 `%zone` 的链路本地地址。

    返回:
        规范化后的纯 IP 或主机名字面量；空输入返回空字符串。
    """
    if not raw:
        return ""
    s = raw.strip()
    if s.startswith("[") and "]" in s:
        # 处理形如 [2001:db8::1] 或 [::1]:8080 的 IPv6 带括号格式
        s = s[1 : s.index("]")]
    elif s.count(":") == 1 and "." in s:
        # 处理 IPv4:port 形式，仅保留冒号前的 IPv4 地址部分
        s = s.split(":", 1)[0]
    if "%" in s:
        # 剥离 IPv6 link-local 地址后的网卡接口标识（如 fe80::1%en0）
        s = s.split("%", 1)[0]
    return s.strip()


def is_private_or_loopback_ip(host: str | None) -> bool:
    """判定来访 IP 是否属于回环 / 局域网私有段 / Docker 内网段（RFC1918 / RFC4193 / link-local）。

    说明:
        - 对 `localhost` 与 FastAPI/Starlette 测试用的 `testclient` 放行。
        - 对 IPv4-mapped IPv6（如 `::ffff:192.168.1.10`）先解包为纯 IPv4 地址再判断，防止绕过或误判。
    """
    cleaned = _clean_ip_literal(host)
    if not cleaned:
        return False
    if cleaned.lower() in {"localhost", "testclient"}:
        return True
    try:
        addr = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        # 将 ::ffff:a.b.c.d 映射回 IPv4，确保使用标准 IPv4 私有网段规则判定
        addr = addr.ipv4_mapped
    return bool(addr.is_loopback or addr.is_private or addr.is_link_local)


def is_trusted_proxy(
    host: str | None,
    trusted_proxies: Sequence[str] | None = None,
) -> bool:
    """判断直连对端是否属于显式配置的受信任反向代理（支持单个 IP 或 CIDR 网段）。

    安全规则：
        - 任何真实 TCP 套接字对端（包括 127.0.0.1、局域网主机或 Docker 网关）**默认均不信任**，
          必须显式配置在 ``trusted_proxies`` 白名单中，方可解析 ``X-Forwarded-For`` / ``X-Real-IP``；
        - 仅 Starlette 进程内测试客户端字面量 ``"testclient"``（真实网络套接字永远不会出现）
          允许用于单测模拟反代头穿透。
    """
    cleaned = _clean_ip_literal(host)
    if not cleaned:
        return False
    if cleaned.lower() == "testclient":
        return True
    if not trusted_proxies:
        return False
    try:
        peer_addr = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if isinstance(peer_addr, ipaddress.IPv6Address) and peer_addr.ipv4_mapped is not None:
        peer_addr = peer_addr.ipv4_mapped
    for entry in trusted_proxies:
        raw = _clean_ip_literal(str(entry))
        if not raw:
            continue
        try:
            if "/" in raw:
                net = ipaddress.ip_network(raw, strict=False)
                if peer_addr in net:
                    return True
            else:
                addr = ipaddress.ip_address(raw)
                if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
                    addr = addr.ipv4_mapped
                if peer_addr == addr:
                    return True
        except ValueError:
            continue
    return False


def extract_client_ip(
    request: Request,
    *,
    trusted_proxies: Sequence[str] | None = None,
) -> str:
    """安全提取客户端真实 IP：仅当直连对端位于受信任代理白名单时才按右向左解析 XFF。

    安全原理（防止 XFF 伪造绕过内网守卫与登录限流）：
        - 若直连对端 ``peer`` 不在 ``trusted_proxies`` 白名单内，无条件返回 ``peer`` 并忽略一切代理头；
        - 若 ``peer`` 确为受信任反代，则从右向左扫描 ``X-Forwarded-For`` 链路，取**最右侧第一个不在
          ``trusted_proxies`` 中的 IP**——即使公网攻击者在请求头左侧伪造 ``XFF: 10.0.0.1``，
          受信任反代追加在右侧的真实公网 IP 仍会被准确识别并拦截；
        - 若未携带有效 XFF，则回退读取 ``X-Real-IP``，最后回退 ``peer``。
    """
    peer = _clean_ip_literal(request.client.host if request.client else "")
    proxies = (
        trusted_proxies
        if trusted_proxies is not None
        else getattr(request.app.state, "trusted_proxies", ())
    )
    if not is_trusted_proxy(peer, proxies):
        return peer

    xff = request.headers.get("x-forwarded-for", "").strip()
    if xff:
        hops = [_clean_ip_literal(part) for part in xff.split(",")]
        hops = [h for h in hops if h]
        # 从右向左寻找第一个非受信任代理的真实来访地址，抵御客户端左侧伪造 XFF
        for hop in reversed(hops):
            if not is_trusted_proxy(hop, proxies):
                return hop
        if hops:
            return hops[0]

    x_real = _clean_ip_literal(request.headers.get("x-real-ip", ""))
    if x_real:
        return x_real

    return peer


class PrivateNetworkGuardMiddleware(BaseHTTPMiddleware):
    """当 web_public_enabled=false 时拦截一切公网来访 IP（返回 403 Forbidden）。

    适用场景:
        - 飞牛 NAS 等家庭内网部署默认关闭公网暴露；即使用户误配端口映射或反代，本中间件仍提供最后一道网络防线。
        - 支持通过 `request.app.state.web_public_enabled` 与 `trusted_proxies` 在运行时或测试中动态覆盖开关。
    """

    def __init__(
        self,
        app: Any,
        *,
        web_public_enabled: bool = False,
        trusted_proxies: Sequence[str] = (),
    ) -> None:
        """初始化内网守卫中间件并保存默认公网访问开关与受信任代理白名单。"""
        super().__init__(app)
        self.web_public_enabled = bool(web_public_enabled)
        self.trusted_proxies = tuple(trusted_proxies)

    async def dispatch(self, request: Request, call_next: Any):
        """拦截所有入站 HTTP 请求；若关闭公网访问且来访为公网 IP，则直接短路返回 403 JSON。"""
        # 优先读取 app.state 上的开关，便于测试或热配置覆盖构造函数默认值
        public_enabled = getattr(request.app.state, "web_public_enabled", self.web_public_enabled)
        if not public_enabled:
            proxies = getattr(request.app.state, "trusted_proxies", self.trusted_proxies)
            client_ip = extract_client_ip(request, trusted_proxies=proxies)
            if not is_private_or_loopback_ip(client_ip):
                return JSONResponse(
                    status_code=status.HTTP_403_FORBIDDEN,
                    content={
                        "detail": (
                            f"Public network access is disabled (web_public_enabled=false); "
                            f"rejected client IP {client_ip or 'unknown'}"
                        )
                    },
                )
        return await call_next(request)


class LoginRateLimiter:
    """按来访 IP 维度 + 全局维度防暴力破解登录限流器（线程安全的单调时钟滑动时间窗，有界内存）。

    设计要点:
        - 使用 `time.monotonic()` 避免系统校时/NTP 跳变导致窗口异常；
        - 通过 `max_keys` 上限与过期驱逐防止随机键撑爆进程内存（抗内存 DoS）；
        - 同时维护全局失败窗口 `global_max_attempts`，防御多来源分布式口令枚举。
    """

    def __init__(
        self,
        *,
        max_attempts: int = 10,
        window_sec: float = 300.0,
        max_keys: int = 4096,
        global_max_attempts: int = 100,
    ) -> None:
        """初始化限流阈值、窗口时长、键容量上限与全局失败上限。"""
        self.max_attempts = max(1, int(max_attempts))
        self.window_sec = max(1.0, float(window_sec))
        self.max_keys = max(16, int(max_keys))
        self.global_max_attempts = max(self.max_attempts, int(global_max_attempts))
        self._lock = threading.Lock()
        self._failures: dict[str, deque[float]] = {}
        self._global_failures: deque[float] = deque()

    def _prune(self, dq: deque[float], now: float) -> None:
        """移除已滑出当前时间窗的过期失败时间戳（调用方需持有 `_lock`）。"""
        cutoff = now - self.window_sec
        while dq and dq[0] <= cutoff:
            dq.popleft()

    def _evict_if_full(self, now: float) -> None:
        """在键数量达到 ``max_keys`` 时先清理全部过期键，若仍满则淘汰最旧活跃键（需持有 `_lock`）。"""
        if len(self._failures) < self.max_keys:
            return
        expired = []
        for k, dq in self._failures.items():
            self._prune(dq, now)
            if not dq:
                expired.append(k)
        for k in expired:
            self._failures.pop(k, None)
        while len(self._failures) >= self.max_keys:
            oldest_key = min(
                self._failures.items(),
                key=lambda kv: kv[1][-1] if kv[1] else -1.0,
            )[0]
            self._failures.pop(oldest_key, None)

    def check_allowed(self, key: str, *, now: float | None = None) -> tuple[bool, int]:
        """检查指定客户端键及全局窗口是否允许继续尝试登录。

        返回:
            `(allowed, retry_after_sec)`；若未超限返回 `(True, 0)`，超限则返回 `(False, 需等待秒数)`。
        """
        ts = time.monotonic() if now is None else now
        with self._lock:
            self._prune(self._global_failures, ts)
            if len(self._global_failures) >= self.global_max_attempts:
                retry_after = max(1, int(self.window_sec - (ts - self._global_failures[0])) + 1)
                return False, retry_after
            dq = self._failures.get(key)
            if not dq:
                return True, 0
            self._prune(dq, ts)
            if not dq:
                self._failures.pop(key, None)
                return True, 0
            if len(dq) >= self.max_attempts:
                # 以窗口内最早一条失败记录到期时间估算最小可重试等待秒数
                retry_after = max(1, int(self.window_sec - (ts - dq[0])) + 1)
                return False, retry_after
            return True, 0

    def record_failure(self, key: str, *, now: float | None = None) -> int:
        """记录一次登录失败（同步计入单键与全局窗口）并返回当前窗口内该键的累计失败次数。"""
        ts = time.monotonic() if now is None else now
        with self._lock:
            self._prune(self._global_failures, ts)
            self._global_failures.append(ts)
            if key not in self._failures:
                self._evict_if_full(ts)
            dq = self._failures.setdefault(key, deque())
            self._prune(dq, ts)
            dq.append(ts)
            return len(dq)

    def reset(self, key: str) -> None:
        """登录成功后清空该客户端的失败计数记录。"""
        with self._lock:
            self._failures.pop(key, None)


@dataclass(slots=True)
class AuthManager:
    """Bearer Token / HttpOnly Cookie 双通道 JWT 鉴权管理器。

    属性:
        auth_password: API 主登录口令（仅存于 `$BIGB_HOME/config/secrets.env` 或环境变量）。
        jwt_secret: 用于签发与校验 HS256 JWT 的对称密钥。
        token_ttl_sec: 令牌有效期（秒），默认 7 天。
        rate_limiter: 登录失败滑动窗限流器，缺省自动创建默认实例。
    """

    auth_password: str
    jwt_secret: str
    token_ttl_sec: int = 7 * 24 * 3600
    rate_limiter: LoginRateLimiter | None = None

    def __post_init__(self) -> None:
        """补齐默认限流器，并将口令与 JWT 密钥注册到日志脱敏白名单，防意外打印泄露。"""
        if self.rate_limiter is None:
            self.rate_limiter = LoginRateLimiter()
        register_secret(self.auth_password)
        register_secret(self.jwt_secret)

    @classmethod
    def from_config(
        cls,
        cfg: AppConfig,
        *,
        auth_password: str | None = None,
        jwt_secret: str | None = None,
        token_ttl_sec: int = 7 * 24 * 3600,
        max_login_attempts: int = 10,
        login_window_sec: float = 300.0,
    ) -> AuthManager:
        """从环境变量、`secrets.env` 与 `AppConfig` 分级解析鉴权凭据并构造 `AuthManager`。

        优先级:
            显式入参 > 进程环境变量 > `$BIGB_HOME/config/secrets.env` > 旧版配置回退字段。
        """
        secrets = load_secrets_env(home=cfg.bigb_home)
        resolved_pw = (
            auth_password
            if auth_password is not None
            else (os.getenv("BIGB_API_AUTH_PASSWORD") or secrets.get("BIGB_API_AUTH_PASSWORD") or "")
        )
        # JWT 密钥兼容 API 专用键与历史 Web 鉴权密钥，保证平滑升级
        resolved_jwt = (
            jwt_secret
            if jwt_secret is not None
            else (
                os.getenv("BIGB_API_JWT_SECRET")
                or secrets.get("BIGB_API_JWT_SECRET")
                or cfg.web_auth_secret
                or os.getenv("BIGB_WEB_AUTH_SECRET")
                or secrets.get("BIGB_WEB_AUTH_SECRET")
                or ""
            )
        )
        return cls(
            auth_password=resolved_pw,
            jwt_secret=resolved_jwt,
            token_ttl_sec=token_ttl_sec,
            rate_limiter=LoginRateLimiter(max_attempts=max_login_attempts, window_sec=login_window_sec),
        )

    def verify_password(self, candidate: str) -> bool:
        """常量时间校验用户提交口令；未配置主口令时默认拒绝登录。"""
        if not self.auth_password or not candidate:
            return False
        return hmac.compare_digest(candidate.encode("utf-8"), self.auth_password.encode("utf-8"))

    def issue_token(self, *, subject: str = "owner", device_label: str = "") -> tuple[str, datetime]:
        """签发带唯一 `jti` 与过期时间的 HS256 JWT，返回 `(token_str, expires_at_utc)`。"""
        if not self.jwt_secret:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="BIGB_API_JWT_SECRET is not configured",
            )
        now = datetime.now(UTC)
        exp = now + timedelta(seconds=self.token_ttl_sec)
        payload: dict[str, Any] = {
            "sub": subject,
            "iat": int(now.timestamp()),
            "exp": int(exp.timestamp()),
            "jti": uuid.uuid4().hex,
            "device_label": device_label,
        }
        token = jwt.encode(payload, self.jwt_secret, algorithm=_JWT_ALGORITHM)
        return str(token), exp

    def decode_token(self, token: str) -> dict[str, Any]:
        """验签并解码 JWT 载荷；过期或签名非法时抛出标准 401 `HTTPException`。"""
        if not self.jwt_secret:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="BIGB_API_JWT_SECRET is not configured",
            )
        try:
            decoded = jwt.decode(token, self.jwt_secret, algorithms=[_JWT_ALGORITHM])
            return dict(decoded)
        except jwt.ExpiredSignatureError as exc:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Access token expired",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc
        except jwt.InvalidTokenError as exc:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid access token",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc

    @staticmethod
    def hash_token(token: str) -> str:
        """计算令牌的 SHA-256 十六进制摘要，用于数据库会话存储与内存吊销列表比对。"""
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    @staticmethod
    def extract_token(request: Request) -> str | None:
        """从请求中提取 JWT：优先 `Authorization: Bearer` 请求头，其次回退 `HttpOnly` Cookie。"""
        auth_header = request.headers.get("authorization", "").strip()
        if auth_header.lower().startswith("bearer "):
            tok = auth_header[7:].strip()
            if tok:
                return tok
        cookie_tok = request.cookies.get(ACCESS_COOKIE_NAME, "").strip()
        return cookie_tok or None


def require_auth(request: Request) -> dict[str, Any]:
    """FastAPI 路由鉴权依赖：强制校验 Bearer Token 或 HttpOnly Cookie 中的有效 JWT。

    校验顺序:
        1. 提取 Bearer Header 或 HttpOnly Cookie 中的 Token，缺失则返回 401。
        2. 核对进程内已吊销 Token 哈希集合（登出即刻生效），命中则拒绝。
        3. 执行 HS256 签名与 `exp` 过期校验，返回解码后的 JWT Claims 字典。
    """
    manager: AuthManager = request.app.state.auth_manager
    token = manager.extract_token(request)
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required (Bearer token or HttpOnly cookie)",
            headers={"WWW-Authenticate": "Bearer"},
        )
    # 登出接口会将 Token 摘要写入 app.state.revoked_tokens，此处在解码前优先阻断
    revoked: set[str] = getattr(request.app.state, "revoked_tokens", set())
    if manager.hash_token(token) in revoked:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Access token has been revoked",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return manager.decode_token(token)
