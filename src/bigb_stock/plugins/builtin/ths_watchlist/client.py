"""同花顺云端自选股只读 HTTP 客户端模块（bigb_stock.plugins.builtin.ths_watchlist.client）。

所属层级：内置业务集成插件网络客户端层。
核心设计：
- **纯 Linux/NAS 个人低频只读拉取**：仅通过携带个人登录态 Cookie 的 GET 请求读取云端自选列表，
  绝不向同花顺发起任何写操作；
- **精确故障分类**：清晰区分“Cookie 失效/未登录（``ThsAuthExpiredError``，不重试并触发过期通知）”
  与“瞬时网络/超时故障（``ThsClientError``，按退避策略重试）”；
- **脱敏护栏**：传入 Cookie 立即通过 ``register_secret`` 注册全局日志脱敏器，杜绝凭证泄露；
- **多形态响应容错**：兼容同花顺可能返回的列表、嵌套字典及“按分组名映射列表”等多种 JSON 载荷结构。
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

import httpx

from bigb_stock.core.config import register_secret

DEFAULT_THS_BASE_URL = "https://t.10jqka.com.cn"
DEFAULT_THS_WATCHLIST_PATH = "/newcircle/group/getSelfStockWithMarket/"


class ThsClientError(RuntimeError):
    """与同花顺云端自选接口通信时的瞬时网络或协议异常。"""


class ThsAuthExpiredError(ThsClientError):
    """同花顺 Cookie 缺失、无效或登录态过期时抛出的鉴权异常。"""


@dataclass(frozen=True, slots=True)
class ThsRemoteStock:
    """从同花顺云端拉取的单条原始自选股记录（未做本地代码规范化前的传输模型）。

    字段说明:
        raw_code: 远端返回的原始股票代码（可能含市场前缀或 6 位纯数字）。
        name: 股票简称（若接口未返回则为空串）。
        group_name: 云端自选分组名（默认 ``"同花顺自选"``）。
    """

    raw_code: str
    name: str = ""
    group_name: str = "同花顺自选"

    def to_dict(self) -> dict[str, Any]:
        """转换为普通字典，便于调试与序列化输出。"""
        return asdict(self)


def _looks_like_auth_failure(payload: Any) -> str | None:
    """启发式识别 JSON 响应中隐含的“登录失效/鉴权失败”业务错误，命中时返回可读原因串。"""
    if not isinstance(payload, dict):
        return None
    err_code = payload.get("errorcode")
    if err_code is None:
        err_code = payload.get("code")
    err_msg = str(
        payload.get("errormsg")
        or payload.get("message")
        or payload.get("msg")
        or payload.get("error")
        or ""
    ).strip()

    # 同花顺及常见网关未登录/鉴权失败业务码集合
    if err_code in {-1, -2, 401, 403, 10001, "401", "403", "-1", "-2"}:
        return err_msg or f"auth error code={err_code}"
    low = err_msg.lower()
    if any(
        kw in low
        for kw in ("未登录", "请登录", "登录失效", "登录超时", "not login", "login required", "cookie")
    ):
        return err_msg
    return None


def _parse_watchlist_payload(
    payload: Any,
    *,
    default_group: str = "同花顺自选",
) -> list[ThsRemoteStock]:
    """容错解析同花顺自选接口 JSON 响应为 ``ThsRemoteStock`` 列表。

    兼容结构：
    1. 顶层即为列表 ``[...]``；
    2. 顶层字典包含 ``result`` / ``data`` / ``stocks`` / ``items`` / ``selfstock`` / ``list``；
    3. 二层嵌套字典包含子列表，或按分组名映射 ``{"分组A": [stock1, stock2]}``。

    异常:
        ThsAuthExpiredError: 检测到响应中携带登录过期错误码或关键词时抛出。
    """
    auth_err = _looks_like_auth_failure(payload)
    if auth_err is not None:
        raise ThsAuthExpiredError(f"Tonghuashun session expired: {auth_err}")

    raw_items: list[Any] = []
    if isinstance(payload, list):
        raw_items = payload
    elif isinstance(payload, dict):
        for key in ("result", "data", "stocks", "items", "selfstock", "list"):
            val = payload.get(key)
            if isinstance(val, list):
                raw_items = val
                break
            if isinstance(val, dict):
                for sub_key in ("list", "stocks", "items", "selfstock"):
                    sub = val.get(sub_key)
                    if isinstance(sub, list):
                        raw_items = sub
                        break
                if raw_items:
                    break
                # 分组字典结构：{"分组名": [条目1, 条目2]}，将键名回填为每只股票的 group_name
                grouped: list[dict[str, Any]] = []
                for gname, entries in val.items():
                    if isinstance(entries, list):
                        for entry in entries:
                            if isinstance(entry, dict):
                                merged = dict(entry)
                                merged.setdefault("group_name", str(gname))
                                grouped.append(merged)
                            elif isinstance(entry, str):
                                grouped.append({"code": entry, "group_name": str(gname)})
                if grouped:
                    raw_items = grouped
                    break

    stocks: list[ThsRemoteStock] = []
    for item in raw_items:
        if isinstance(item, ThsRemoteStock):
            stocks.append(item)
        elif isinstance(item, str):
            s = item.strip()
            if s:
                stocks.append(ThsRemoteStock(raw_code=s, group_name=default_group))
        elif isinstance(item, dict):
            # 兼容不同接口版本字段别名（code / stockcode / symbol / dm）
            raw_code = str(
                item.get("code")
                or item.get("stockcode")
                or item.get("symbol")
                or item.get("dm")
                or ""
            ).strip()
            if not raw_code:
                continue
            name = str(item.get("name") or item.get("stockname") or item.get("mc") or "").strip()
            grp = str(
                item.get("group_name") or item.get("group") or default_group
            ).strip() or default_group
            stocks.append(ThsRemoteStock(raw_code=raw_code, name=name, group_name=grp))
    return stocks


class ThsCloudClient:
    """纯 Linux/NAS 同花顺云端自选只读拉取客户端（面向个人低频轮询）。"""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_THS_BASE_URL,
        watchlist_path: str = DEFAULT_THS_WATCHLIST_PATH,
        timeout_sec: float = 15.0,
        max_retries: int = 2,
        backoff_sec: float = 0.5,
        default_group: str = "同花顺自选",
        http_client: httpx.Client | None = None,
        fetch_fn: Callable[[str], Any] | None = None,
    ) -> None:
        """初始化同花顺云端只读客户端。

        参数:
            base_url: 同花顺服务基础域名。
            watchlist_path: 云端自选列表接口路径。
            timeout_sec: HTTP 请求超时秒数（默认 15 秒）。
            max_retries: 瞬时网络异常时的最大尝试次数（默认 2 次）。
            backoff_sec: 线性退避基准秒数。
            default_group: 接口未返回分组信息时的默认分组名称。
            http_client: 可选外部复用或 Mock 的 ``httpx.Client``。
            fetch_fn: 可选直接返回原始载荷的离线测试回调。
        """
        self.base_url = base_url.rstrip("/")
        self.watchlist_path = watchlist_path
        self.timeout_sec = float(timeout_sec)
        self.max_retries = max(1, int(max_retries))
        self.backoff_sec = float(backoff_sec)
        self.default_group = default_group
        self._http_client = http_client
        self._fetch_fn = fetch_fn

    def fetch_watchlist(self, raw_cookie: str) -> list[ThsRemoteStock]:
        """使用用户个人 Cookie 拉取同花顺云端自选股列表。

        安全与异常处理：
        - 调用入口立即将明文 Cookie 注册至全局脱敏器；
        - HTTP 401/403、空响应体、返回 HTML 登录页（``<...``）或 JSON 鉴权错误码均判定为
          ``ThsAuthExpiredError`` 并立即终止（不做无意义重试）；
        - 其他网络超时或 5xx 错误按 ``backoff_sec`` 重试后统一包装为 ``ThsClientError``。
        """
        cookie = (raw_cookie or "").strip()
        if not cookie:
            raise ThsAuthExpiredError("Tonghuashun cookie is empty")
        register_secret(cookie)

        if self._fetch_fn is not None:
            payload = self._fetch_fn(cookie)
            return _parse_watchlist_payload(payload, default_group=self.default_group)

        url = f"{self.base_url}{self.watchlist_path}"
        headers = {
            "Cookie": cookie,
            "User-Agent": (
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            "Referer": f"{self.base_url}/",
            "Accept": "application/json, text/plain, */*",
        }

        client = self._http_client or httpx.Client(timeout=self.timeout_sec)
        close_after = self._http_client is None
        last_exc: Exception | None = None
        try:
            for attempt in range(self.max_retries):
                try:
                    resp = client.get(url, headers=headers, timeout=self.timeout_sec)
                    if resp.status_code in {401, 403}:
                        raise ThsAuthExpiredError(
                            f"Tonghuashun cloud returned HTTP {resp.status_code} (cookie expired)"
                        )
                    resp.raise_for_status()
                    text = resp.text.strip()
                    if not text:
                        raise ThsAuthExpiredError("Tonghuashun returned empty body (login required)")
                    # 同花顺登录态过期时经常 200 重定向/返回 HTML 登录页，需显式识别为鉴权失效
                    if text.lstrip().startswith("<"):
                        raise ThsAuthExpiredError(
                            "Tonghuashun returned HTML login page instead of JSON"
                        )
                    payload = resp.json()
                    return _parse_watchlist_payload(payload, default_group=self.default_group)
                except ThsAuthExpiredError:
                    # 鉴权失效重试无意义，直接上抛以便上层置状态为 expired 并推送告警
                    raise
                except Exception as exc:
                    last_exc = exc
                    if attempt + 1 < self.max_retries and self.backoff_sec > 0:
                        time.sleep(self.backoff_sec * (attempt + 1))
            raise ThsClientError(f"Tonghuashun watchlist request failed: {last_exc}") from last_exc
        finally:
            if close_after:
                client.close()
