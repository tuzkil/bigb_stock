"""内置插件命名空间包（bigb_stock.plugins.builtin）。

说明：``PluginRegistry.discover_builtin()`` 会扫描本包下的一级子包，
仅自动注册暴露了合规 ``DatasetPlugin`` 的子包（如 ``shortline_feed``）；
非数据集表同步类内置能力（如 ``ths_watchlist`` 同花顺云端自选同步服务）不暴露 ``DatasetPlugin``，
因此不会误接入行情湖落盘管道。
"""

from __future__ import annotations
