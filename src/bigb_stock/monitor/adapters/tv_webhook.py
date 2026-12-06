"""TradingView 画线警报 Webhook 接收器与极轻 HTTP 服务（bigb_stock.monitor.adapters.tv_webhook）。

所属层级：盘中实时监控接入层（``bigb-monitor``，严格零重依赖，192MB 内存上限）。
安全与架构要点：
- **纯标准库实现**：直接基于 ``asyncio.start_server`` 解析精简 HTTP/1.1 请求，不引入 FastAPI/Uvicorn 等重型 Web 框架；
- **恒定时间鉴权**：使用 ``hmac.compare_digest`` 校验 ``Authorization: Bearer ...`` 或 JSON ``token`` 字段，抵御时序侧信道攻击；
- **多格式代码兼容**：自动将 TradingView 的 ``SSE:600519`` / ``SZSE:000001`` / ``BSE:...`` 转换为系统标准 ``code.EXCH``；
- **解耦可测**：协议校验与载荷解析封装在纯同步类 ``TradingViewWebhookHandler`` 中，可脱离端口绑定直接单测。
"""

from __future__ import annotations

import asyncio
import hmac
import inspect
import json
from collections.abc import Callable
from datetime import datetime
from typing import Any

from bigb_stock.core.contracts import ExternalAlertEvent
from bigb_stock.markets import TZ_SHANGHAI, CNAStockMarket


class TradingViewWebhookHandler:
    """带鉴权 Token 的 TradingView 画线警报接收器（解耦于端口绑定，便于进程内单测）。"""

    def __init__(self, expected_token: str) -> None:
        """初始化 Webhook 处理器。

        参数:
            expected_token: 预期的共享鉴权密钥（来自 ``secrets.env``）；为空时拒绝所有请求。
        """
        self._token = expected_token
        self._market = CNAStockMarket()

    def handle_payload(self, payload: dict[str, Any], auth_header: str = "") -> tuple[int, ExternalAlertEvent | dict[str, str]]:
        """校验鉴权凭证并将 TradingView Webhook JSON 载荷转换为 ``ExternalAlertEvent``。

        参数:
            payload: 解析后的 JSON 请求体字典。
            auth_header: HTTP ``Authorization`` 请求头值（优先于载荷内 ``token`` 字段）。

        返回:
            二元组 ``(http_status_code, event_or_error_dict)``：鉴权失败返回 ``401``，
            成功返回 ``200`` 与标准化 ``ExternalAlertEvent``。
        """
        supplied = str(payload.get("token") or "")
        if auth_header.startswith("Bearer "):
            supplied = auth_header[7:].strip()
        # 采用恒定时间比较防止 Token 被逐字节时序爆破；未配置密钥时一律拒绝
        if not self._token or not hmac.compare_digest(supplied, self._token):
            return 401, {"error": "unauthorized"}

        raw_sym = str(payload.get("ticker") or payload.get("symbol") or "")
        # 支持 TradingView 常见写法 SSE:600519 / SZSE:000001 / BSE:430047 或标准 600519.SH
        if ":" in raw_sym:
            exch, code = raw_sym.split(":", 1)
            exch_map = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}
            raw_sym = f"{code}.{exch_map.get(exch.upper(), exch.upper())}"
        symbol = self._market.normalize_symbol(raw_sym)

        ev = ExternalAlertEvent(
            market=str(payload.get("market", "CN_A")),
            symbol=symbol,
            timestamp=str(payload.get("timestamp") or datetime.now(TZ_SHANGHAI).isoformat()),
            trigger_name=str(payload.get("trigger") or payload.get("alert_name") or "tv_line_alert"),
            price=float(payload.get("price") or 0.0),
            message=str(payload.get("message") or ""),
            source="tradingview",
        )
        return 200, ev


async def start_tv_webhook_server(
    host: str,
    port: int,
    handler: TradingViewWebhookHandler,
    on_event: Callable[[ExternalAlertEvent], Any],
) -> asyncio.AbstractServer:
    """纯标准库 ``asyncio`` 极轻 TradingView Webhook 监听服务（无重框架依赖）。

    参数:
        host: 监听地址（如 ``"0.0.0.0"`` 或 ``"127.0.0.1"``）。
        port: 监听端口。
        handler: 负责鉴权与载荷解析的 ``TradingViewWebhookHandler`` 实例。
        on_event: 事件投递回调（支持同步函数或协程函数，通常绑定 ``MonitorRunner.process_event``）。

    返回:
        已启动的 ``asyncio.AbstractServer`` 实例，由调用方在退出时 ``close()`` / ``wait_closed()``。
    """

    async def _handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """处理单个 HTTP/1.1 短连接，限定读取超时以防慢连接耗尽协程资源。"""
        try:
            # 5 秒超时读完 HTTP 请求头，抵御恶意半开慢速连接
            raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
            head_text = raw_head.decode("utf-8", errors="replace")
            lines = head_text.split("\r\n")
            req_line = lines[0].split(" ")
            method = req_line[0].upper() if req_line else "GET"
            path = req_line[1] if len(req_line) > 1 else "/"

            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            content_len = int(headers.get("content-length", "0"))
            body_bytes = await asyncio.wait_for(reader.readexactly(content_len), timeout=5.0) if content_len > 0 else b"{}"

            # 仅开放 POST /webhook/tv* 入口，其余路径统一返回 404
            if method != "POST" or not path.startswith("/webhook/tv"):
                code, resp_obj = 404, {"error": "not_found"}
            else:
                payload = json.loads(body_bytes.decode("utf-8") or "{}")
                code, res = handler.handle_payload(payload, auth_header=headers.get("authorization", ""))
                if isinstance(res, ExternalAlertEvent):
                    # 兼容同步与异步事件回调
                    maybe = on_event(res)
                    if inspect.isawaitable(maybe):
                        await maybe
                    resp_obj = {"status": "accepted", "symbol": res.symbol}
                else:
                    resp_obj = res

            raw_resp = json.dumps(resp_obj, ensure_ascii=False).encode("utf-8")
            status_text = {200: "OK", 401: "Unauthorized", 404: "Not Found"}.get(code, "Bad Request")
            writer.write(
                f"HTTP/1.1 {code} {status_text}\r\n"
                f"Content-Type: application/json; charset=utf-8\r\n"
                f"Content-Length: {len(raw_resp)}\r\n"
                f"Connection: close\r\n\r\n".encode("ascii")
                + raw_resp
            )
            await writer.drain()
        except Exception:
            # JSON 畸形、缺少内容或字段校验失败时统一降级返回 400，避免泄露内部堆栈
            try:
                writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                await writer.drain()
            except Exception:
                pass
        finally:
            writer.close()

    return await asyncio.start_server(_handle_conn, host=host, port=port)
