"""bigb_stock API 层公共导出入口。

架构定位：
- 属于三层物理隔离架构中的业务接口与展示网关层（承载 `bigb-api` 容器）。
- 对外统一导出 FastAPI 应用工厂、内网守卫中间件、JWT/Cookie 鉴权组件以及只读行情重采样服务。

数据隔离约束：
- 行情湖（`data/raw/`）在生产容器内严格以 `:ro` 只读挂载，仅通过本包中的只读服务层访问。
- 业务状态变更统一委托给 PostgreSQL 业务单库仓储层，严禁越权写入行情湖。
"""

from __future__ import annotations

from bigb_stock.api.app import create_app, run_api_server
from bigb_stock.api.auth import (
    ACCESS_COOKIE_NAME,
    AuthManager,
    LoginRateLimiter,
    PrivateNetworkGuardMiddleware,
    extract_client_ip,
    is_private_or_loopback_ip,
    require_auth,
)
from bigb_stock.api.bars_service import (
    IntradayBarProvider,
    collect_lake_status,
    load_resampled_bars,
    query_dataset_rows,
)

__all__ = [
    "ACCESS_COOKIE_NAME",
    "AuthManager",
    "IntradayBarProvider",
    "LoginRateLimiter",
    "PrivateNetworkGuardMiddleware",
    "collect_lake_status",
    "create_app",
    "extract_client_ip",
    "is_private_or_loopback_ip",
    "load_resampled_bars",
    "query_dataset_rows",
    "require_auth",
    "run_api_server",
]
