"""短线盘面情绪与题材龙虎榜内置数据集插件包（bigb_stock.plugins.builtin.shortline_feed）。

所属层级：内置扩展数据集插件层（通过 ``PluginRegistry.discover_builtin`` 自动发现）。
统一导出 ``ShortlineFeedPlugin``、工厂函数 ``create_plugin``、五张短线扩展表契约
``SHORTLINE_FEED_DATASETS`` 及底层 HTTP 客户端 ``ShortlineHttpClient``。
"""

from bigb_stock.plugins.builtin.shortline_feed.client import ShortlineHttpClient
from bigb_stock.plugins.builtin.shortline_feed.plugin import (
    DEFAULT_PAGE_SIZE,
    PLUGIN_ID,
    PLUGIN_VERSION,
    SHORTLINE_FEED_DATASETS,
    ShortlineFeedPlugin,
    create_plugin,
)

__all__ = [
    "DEFAULT_PAGE_SIZE",
    "PLUGIN_ID",
    "PLUGIN_VERSION",
    "SHORTLINE_FEED_DATASETS",
    "ShortlineFeedPlugin",
    "ShortlineHttpClient",
    "create_plugin",
]
