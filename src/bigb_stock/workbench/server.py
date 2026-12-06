"""离线人工审阅工作台（Workbench）本地 HTTP 服务模块。

所属层级：``workbench`` 离线研究交互服务层（与在线 FastAPI 终端 ``api/`` 独立）。
架构设计：
- 仅使用 Python 标准库 ``http.server.ThreadingHTTPServer`` 实现零外部 Web 框架依赖；
- 将业务路由与磁盘 IO 逻辑封装在 ``WorkbenchApp`` 中，与 TCP Socket 传输层（``WorkbenchHandler``）完全解耦，
  既便于单测直接调用 ``handle_get``/``handle_post``，又能通过 ``threading.Lock`` 保障并发标注读写安全；
- 提供静态前端托管（含路径规范化防目录穿越校验）、审阅数据集与标注加载、单卡标注原子保存、
  规则实时蒸馏（``/api/distill``）及 2026 锁定黑盒样本外回测（``/api/backtest2026``）接口。
"""

from __future__ import annotations

import json
import mimetypes
import threading
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from bigb_stock.eval_lab.workbench_distill import (
    backtest_blackbox_2026,
    distill_annotations,
    load_annotations,
    save_annotation_atomic,
)

# 工作台内置静态资源目录（含 index.html 与 TradingView Lightweight Charts 独立包）
STATIC_DIR = Path(__file__).resolve().parent / "static"


@dataclass(frozen=True, slots=True)
class WorkbenchPaths:
    """工作台后端依赖的三类本地持久化文件路径集合。

    字段说明：
    - ``dataset_path``: 2022~2025 审阅信号卡 JSON 包路径；
    - ``annotations_path``: 人工打标结果持久化 JSON 文件路径；
    - ``blackbox_path``: 严格样本外隔离的 2026 黑盒信号 Parquet 路径。
    """

    dataset_path: Path
    annotations_path: Path
    blackbox_path: Path


class WorkbenchApp:
    """与 TCP 传输层解耦的线程安全工作台 HTTP 请求分发器。

    使用 ``self.io_lock`` 串行化标注与数据集的并发读写，防止多线程 HTTP 请求同时修改
    ``annotations.json`` 产生覆盖竞态。
    """

    def __init__(self, paths: WorkbenchPaths) -> None:
        """初始化工作台分发器并创建文件读写互斥锁。"""
        self.paths = paths
        self.io_lock = threading.Lock()

    def handle_get(self, path: str) -> tuple[int, str, bytes]:
        """处理工作台全部 GET 请求，返回 ``(HTTP状态码, Content-Type, 响应字节流)``。

        支持路由：
        - ``/``、``/index.html``: 返回单页审阅工作台主页面；
        - ``/static/*``: 返回内置静态资源（强制检查规范化路径位于 ``STATIC_DIR`` 内，阻止目录穿越）；
        - ``/api/health``: 健康检查探针；
        - ``/api/dataset``: 原子读取审阅数据包与当前全部人工标注；
        - ``/api/distill``: 实时触发标注经验蒸馏，返回态度统计、卖点分析与候选过滤规则。
        """
        if path == "/" or path == "/index.html":
            return self._read_static(STATIC_DIR / "index.html")
        if path.startswith("/static/"):
            rel = path[len("/static/") :]
            target = (STATIC_DIR / rel).resolve()
            # 安全守卫：拒绝 ``..`` 等目录穿越或访问 STATIC_DIR 根目录本身
            if target == STATIC_DIR or STATIC_DIR.resolve() not in target.parents:
                return self._json_resp(HTTPStatus.FORBIDDEN, {"error": "forbidden"})
            return self._read_static(target)
        if path == "/api/health":
            return self._json_resp(HTTPStatus.OK, {"ok": True})
        if path == "/api/dataset":
            if not self.paths.dataset_path.exists():
                return self._json_resp(
                    HTTPStatus.NOT_FOUND,
                    {"error": f"dataset not built yet: {self.paths.dataset_path}"},
                )
            with self.io_lock:
                dataset = json.loads(self.paths.dataset_path.read_text(encoding="utf-8"))
                annotations = load_annotations(self.paths.annotations_path)
            return self._json_resp(HTTPStatus.OK, {"dataset": dataset, "annotations": annotations})
        if path == "/api/distill":
            if not self.paths.dataset_path.exists():
                return self._json_resp(HTTPStatus.NOT_FOUND, {"error": "dataset missing"})
            with self.io_lock:
                report = distill_annotations(self.paths.dataset_path, self.paths.annotations_path)
            return self._json_resp(HTTPStatus.OK, report)
        return self._json_resp(HTTPStatus.NOT_FOUND, {"error": "unknown route"})

    def handle_post(self, path: str, body: dict[str, Any]) -> tuple[int, str, bytes]:
        """处理工作台全部 POST 请求，返回 ``(HTTP状态码, Content-Type, 响应字节流)``。

        支持路由：
        - ``/api/annotation``: 校验 ``card_id`` 后加锁原子保存单张卡片的人工标注；
        - ``/api/backtest2026``: 将前端勾选/调整后的蒸馏规则送入 2026 黑盒样本执行样本外聚合回测。
        """
        if path == "/api/annotation":
            card_id = str(body.get("card_id") or "").strip()
            if not card_id:
                return self._json_resp(HTTPStatus.BAD_REQUEST, {"error": "card_id is required"})
            with self.io_lock:
                saved = save_annotation_atomic(self.paths.annotations_path, card_id, body)
            return self._json_resp(HTTPStatus.OK, {"ok": True, "annotation": saved})
        if path == "/api/backtest2026":
            rules = body.get("rules") or []
            if not isinstance(rules, list):
                return self._json_resp(HTTPStatus.BAD_REQUEST, {"error": "rules must be a list"})
            try:
                result = backtest_blackbox_2026(self.paths.blackbox_path, rules)
            except FileNotFoundError as exc:
                return self._json_resp(HTTPStatus.NOT_FOUND, {"error": str(exc)})
            return self._json_resp(HTTPStatus.OK, result)
        return self._json_resp(HTTPStatus.NOT_FOUND, {"error": "unknown route"})

    @staticmethod
    def _json_resp(status: int, payload: Any) -> tuple[int, str, bytes]:
        """将任意 JSON 可序列化对象编码为紧凑 UTF-8 字节流及标准响应三元组。"""
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return int(status), "application/json; charset=utf-8", raw

    def _read_static(self, file_path: Path) -> tuple[int, str, bytes]:
        """读取静态资源文件并推导 MIME 类型（显式为 ``.js``/``.html`` 补齐 UTF-8 字符集）。"""
        if not file_path.exists() or not file_path.is_file():
            return self._json_resp(HTTPStatus.NOT_FOUND, {"error": "not found"})
        data = file_path.read_bytes()
        ctype, _ = mimetypes.guess_type(str(file_path))
        if file_path.suffix == ".js":
            ctype = "application/javascript; charset=utf-8"
        elif file_path.suffix == ".html":
            ctype = "text/html; charset=utf-8"
        else:
            ctype = ctype or "application/octet-stream"
        return int(HTTPStatus.OK), ctype, data


def _build_handler(app: WorkbenchApp) -> type[BaseHTTPRequestHandler]:
    """动态构造绑定指定 ``WorkbenchApp`` 实例的 HTTP/1.1 请求处理器类。"""
    class WorkbenchHandler(BaseHTTPRequestHandler):
        """标准库 HTTP 处理器薄适配层，仅负责解析请求报文与回写响应头/体。"""

        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            """静默标准库默认 stderr 访问日志，保持 CLI 与测试输出整洁。"""
            return

        def _write_resp(self, status: int, content_type: str, body: bytes) -> None:
            """写入 HTTP 响应状态、头与正文；JSON 接口强制 ``no-store`` 防止浏览器读到过期标注。"""
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store" if content_type.startswith("application/json") else "no-cache")
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            """读取并校验 POST JSON 对象载荷（限制正文不超过 2MB 以防异常大包占用内存）。"""
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0 or length > 2_000_000:
                raise ValueError("invalid content length")
            raw = self.rfile.read(length)
            obj = json.loads(raw.decode("utf-8"))
            if not isinstance(obj, dict):
                raise ValueError("json body must be an object")
            return obj

        def do_GET(self) -> None:  # noqa: N802
            """转发 GET 请求至 ``WorkbenchApp.handle_get``。"""
            status, ctype, body = app.handle_get(urlparse(self.path).path)
            self._write_resp(status, ctype, body)

        def do_POST(self) -> None:  # noqa: N802
            """解析 JSON 请求体并转发 POST 请求至 ``WorkbenchApp.handle_post``。"""
            path = urlparse(self.path).path
            try:
                body_obj = self._read_json_body()
            except Exception as exc:
                st, ct, raw = app._json_resp(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                self._write_resp(st, ct, raw)
                return
            status, ctype, raw = app.handle_post(path, body_obj)
            self._write_resp(status, ctype, raw)

    return WorkbenchHandler


def create_workbench_server(
    host: str = "0.0.0.0",
    port: int = 18920,
    *,
    paths: WorkbenchPaths,
) -> ThreadingHTTPServer:
    """创建并绑定多线程工作台 HTTP 服务器实例（启用地址复用以便快速重启）。"""
    handler = _build_handler(WorkbenchApp(paths))
    ThreadingHTTPServer.allow_reuse_address = True
    return ThreadingHTTPServer((host, port), handler)


def run_workbench_server(host: str, port: int, *, paths: WorkbenchPaths) -> None:
    """启动离线审阅工作台 HTTP 服务并阻塞监听，退出时自动释放套接字。"""
    server = create_workbench_server(host=host, port=port, paths=paths)
    try:
        server.serve_forever()
    finally:
        server.server_close()
