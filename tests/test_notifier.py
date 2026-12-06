from __future__ import annotations

import json
from pathlib import Path

import httpx

from bigb_stock.core.config import BarkConfig, FeishuConfig
from bigb_stock.core.contracts import AlertMessage
from bigb_stock.core.notifier import (
    BarkChannel,
    ConsoleChannel,
    FeishuChannel,
    NotificationRouter,
)


def test_bark_channel_critical_vs_info() -> None:
    captured: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append({"url": str(request.url), "json": json.loads(request.content.decode("utf-8"))})
        return httpx.Response(200, json={"code": 200, "message": "success"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    bark = BarkChannel(
        BarkConfig(
            enabled=True,
            server_url="https://api.day.app",
            device_key="test_key_123",
            critical_level="critical",
        ),
        client=client,
    )

    ok1 = bark.send(
        AlertMessage(
            level="trigger",
            title="需求区买点",
            body="触发买入信号",
            tv_url="https://www.tradingview.com/chart/?symbol=SZSE:002727",
        )
    )
    ok2 = bark.send(AlertMessage(level="info", title="竞价通过", body="正常开盘"))
    assert ok1 is True and ok2 is True
    assert captured[0]["url"] == "https://api.day.app/test_key_123"
    assert captured[0]["json"]["level"] == "critical"
    assert captured[0]["json"]["volume"] == 1.0
    assert captured[1]["json"]["level"] == "active"


def test_feishu_channel_with_image_upload(tmp_path: Path) -> None:
    img = tmp_path / "chart.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\nfake_png_bytes")
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("/tenant_access_token/internal"):
            return httpx.Response(200, json={"code": 0, "tenant_access_token": "t_tok_1", "expire": 7200})
        if request.url.path.endswith("/im/v1/images"):
            return httpx.Response(200, json={"code": 0, "data": {"image_key": "img_k_999"}})
        if request.url.path.endswith("/im/v1/messages"):
            body = json.loads(request.content.decode("utf-8"))
            assert "img_k_999" in body["content"]
            return httpx.Response(200, json={"code": 0, "data": {"message_id": "om_1"}})
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    fs = FeishuChannel(
        FeishuConfig(enabled=True, app_id="cli_1", app_secret="sec_1", receive_id="ou_1"),
        client=client,
    )
    ok = fs.send(
        AlertMessage(
            level="review",
            title="盘后复盘卡",
            body="第一行\n第二行",
            image_paths=[str(img)],
            tv_url="https://www.tradingview.com/chart/?symbol=SSE:600519",
        )
    )
    assert ok is True
    assert len(calls) == 3


def test_notification_router_routing() -> None:
    fs_calls: list[str] = []
    bk_calls: list[str] = []

    class DummyFS:
        enabled = True

        def send(self, msg: AlertMessage) -> bool:
            fs_calls.append(msg.title)
            return True

    class DummyBK:
        enabled = True

        def send(self, msg: AlertMessage) -> bool:
            bk_calls.append(msg.title)
            return True

    router = NotificationRouter(feishu=DummyFS(), bark=DummyBK())  # type: ignore[arg-type]
    r_review = router.dispatch(AlertMessage(level="review", title="盘后卡", body="ok"))
    assert r_review == {"feishu": True}
    assert fs_calls == ["盘后卡"] and bk_calls == []

    r_trigger = router.dispatch(AlertMessage(level="trigger", title="买点触发", body="go"))
    assert r_trigger == {"bark": True, "feishu": True}
    assert bk_calls == ["买点触发"]

    con = ConsoleChannel()
    r_console = NotificationRouter(fallback_console=con).dispatch(
        AlertMessage(level="info", title="本地调试", body="console")
    )
    assert r_console == {"console": True}
    assert len(con.sent) == 1
