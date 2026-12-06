"""短线盘面数据 HTTP 传输客户端模块（bigb_stock.plugins.builtin.shortline_feed.client）。

所属层级：内置扩展数据集插件传输层。
核心特性：
- **实时/历史双端点分流**：支持 ``live_base_url`` 与 ``hist_base_url``，并可通过环境变量
  ``BIGB_SHORTLINE_LIVE_URL`` / ``BIGB_SHORTLINE_HIST_URL`` 在部署时覆写；
- **严格超时与指数退避重试**：单次请求硬限 15 秒超时，失败后按 0.5s -> 1.0s -> 2.0s（封顶 4.0s）指数退避；
- **连接池复用与可测试性**：懒初始化复用单一 ``httpx.Client``，同时支持通过 ``http_post`` 注入离线桩函数。
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from typing import Any

from loguru import logger

DEFAULT_LIVE_BASE_URL = "https://apphq.longhuvip.com/w1/api/index.php"
DEFAULT_HIST_BASE_URL = "https://apphis.longhuvip.com/w1/api/index.php"

HttpPostFn = Callable[[str, dict[str, Any], float], dict[str, Any]]


class ShortlineHttpClient:
    """净室短线行情 HTTP 客户端（连接复用 + 严格 15s 超时 + 指数退避重试 + 可注入离线桩）。"""

    def __init__(
        self,
        *,
        live_base_url: str | None = None,
        hist_base_url: str | None = None,
        timeout_sec: float = 15.0,
        max_retries: int = 3,
        http_post: HttpPostFn | None = None,
    ) -> None:
        """初始化短线 HTTP 客户端。

        参数:
            live_base_url: 当日实时盘面接口地址（未传时依次回退环境变量与默认地址）。
            hist_base_url: 历史交易日回补接口地址（未传时依次回退环境变量与默认地址）。
            timeout_sec: 单次 HTTP 请求超时秒数（默认 15 秒）。
            max_retries: 最大尝试次数（至少 1 次）。
            http_post: 可选离线桩回调 ``(url, params, timeout_sec) -> dict``，用于单测与回放。
        """
        self.live_base_url = (
            live_base_url
            or os.getenv("BIGB_SHORTLINE_LIVE_URL", "").strip()
            or DEFAULT_LIVE_BASE_URL
        )
        self.hist_base_url = (
            hist_base_url
            or os.getenv("BIGB_SHORTLINE_HIST_URL", "").strip()
            or DEFAULT_HIST_BASE_URL
        )
        self.timeout_sec = float(timeout_sec)
        self.max_retries = max(1, int(max_retries))
        self._http_post = http_post
        self._client: Any = None

    def _get_httpx_client(self):
        """懒初始化并复用底层 ``httpx.Client``，减少重复 TLS 握手开销。"""
        if self._client is None:
            import httpx

            self._client = httpx.Client(
                timeout=self.timeout_sec,
                headers={
                    "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36",
                    "Accept": "application/json, text/plain, */*",
                },
                follow_redirects=True,
            )
        return self._client

    def close(self) -> None:
        """显式关闭底层 HTTP 连接池并释放资源。"""
        if self._client is not None:
            try:
                self._client.close()
            finally:
                self._client = None

    def post(
        self,
        params: dict[str, Any],
        *,
        historical: bool = False,
    ) -> dict[str, Any]:
        """以表单 POST 方式请求短线接口并返回解析后的 JSON 字典对象。

        参数:
            params: 表单查询参数字典。
            historical: 为 ``True`` 时路由至历史回补端点，否则路由至当日实时端点。

        返回:
            服务端返回的顶层 JSON 字典。

        异常:
            RuntimeError: 耗尽全部重试次数仍失败（或返回非 JSON 对象）时抛出。
        """
        url = self.hist_base_url if historical else self.live_base_url
        last_err: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            try:
                # 若注入离线测试桩则直接走内存调用，跳过真实网络 I/O
                if self._http_post is not None:
                    return self._http_post(url, dict(params), self.timeout_sec)
                client = self._get_httpx_client()
                resp = client.post(url, data=params, timeout=self.timeout_sec)
                resp.raise_for_status()
                payload = resp.json()
                if not isinstance(payload, dict):
                    raise ValueError(f"unexpected non-object response: {type(payload).__name__}")
                return payload
            except Exception as exc:
                last_err = exc
                if attempt < self.max_retries:
                    # 指数退避等待：0.5s -> 1.0s -> 2.0s，上限封顶 4.0s
                    wait = min(0.5 * (2 ** (attempt - 1)), 4.0)
                    logger.warning(
                        f"shortline_feed 请求失败(第{attempt}/{self.max_retries}次): {exc}，{wait:.1f}s 后重试"
                    )
                    time.sleep(wait)
        raise RuntimeError(
            f"shortline_feed request failed after {self.max_retries} attempts: {last_err}"
        ) from last_err
