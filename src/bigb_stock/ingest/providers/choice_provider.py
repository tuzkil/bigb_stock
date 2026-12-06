"""东财 Choice / EmQuantAPI 商业数据源适配器。

所属层级：Tier 1 行情采集层（``ingest.providers``）。
设计意图：
- 预留商业数据源接入点，具备权限后在 ``config/sources.toml`` 启用即可通过能力路由秒切；
- 内置自动登出保护（``auto_logout=True``），避免单端登录限制与桌面 Choice 客户端互踢；
- 强约束采用单次抓取并持久化至本地 Parquet 的模式，不重复消耗商业流量配额。
"""

from __future__ import annotations

from typing import Any

from loguru import logger


class ChoiceBatchProvider:
    """东财 Choice / EmQuantAPI 插件适配器（未来有权限后配置开启即可秒切）。

    注意：Choice 通常限制单端登录，调用完毕即自动 logout 防止与桌面客户端互踢，
    且强约束一次落盘本地 Parquet，绝不重复刷流量配额。
    """

    name = "choice"
    capabilities = frozenset(
        {
            "daily_kline",
            "adj_factor",
            "dynamic_sector",
            "moneyflow",
            "intraday_bar",
        }
    )

    def __init__(self, username: str = "", password: str = "", auto_logout: bool = True) -> None:
        """初始化 Choice 适配器凭据与会话释放策略。

        参数：
        - ``username`` / ``password``：Choice 登录账号密码（来源应限定于 ``secrets.env``）；
        - ``auto_logout``：是否在每次 ``fetch`` 结束后调用 ``c.stop()`` 立即释放单端会话。
        """
        self._username = username
        self._password = password
        self._auto_logout = auto_logout

    def fetch(self, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        """连接 EmQuantAPI 抓取指定逻辑表原始数据，并在退出时保障释放登录态。

        异常：
        - ``ValueError``：请求了未声明支持的表名；
        - ``RuntimeError``：未安装 ``EmQuantAPI`` SDK 或账号登录失败；
        - ``NotImplementedError``：各具体表适配逻辑待开通账号后按表补充。
        """
        if table not in self.capabilities:
            raise ValueError(f"unsupported table for choice: {table}")
        try:
            # 延迟导入专有商业 SDK，避免无商业授权环境导入失败
            from EmQuantAPI import c  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "未安装东财 EmQuantAPI SDK；请安装后并在 config/sources.toml 中开启 [choice]"
            ) from exc

        options = f"UserName={self._username},PassWord={self._password}" if self._username else ""
        login_res = c.start(options)
        if getattr(login_res, "ErrorCode", 0) != 0:
            raise RuntimeError(f"EmQuantAPI 登录失败: {getattr(login_res, 'ErrorMsg', login_res)}")
        try:
            logger.info(f"Choice EmQuantAPI 已连接，执行表 {table} 抓取")
            raise NotImplementedError(f"Choice table adapter hook ready for implementation: {table}")
        finally:
            # 无论抓取成功或异常，默认立即登出防止占用单端席位导致桌面端掉线
            if self._auto_logout:
                c.stop()
