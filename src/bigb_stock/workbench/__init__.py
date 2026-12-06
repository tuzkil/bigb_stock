"""离线人工审阅工作台（Workbench）本地 Web 服务包入口。

对外导出工作台文件路由配置（``WorkbenchPaths``）以及基于标准库 ``ThreadingHTTPServer``
的轻量 HTTP 服务端构建与启动函数，支撑本地浏览器审阅 2022~2025 信号卡与 2026 黑盒回测。
"""

from bigb_stock.workbench.server import (
    WorkbenchPaths,
    create_workbench_server,
    run_workbench_server,
)

__all__ = ["WorkbenchPaths", "create_workbench_server", "run_workbench_server"]
