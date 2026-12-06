"""TradingView 看盘链接生成与每日自选股清单导出工具。

本模块将系统内部统一证券标识转换为 TradingView 交易所前缀格式（如 `SSE:600519`、
`SZSE:002727`），用于盘后推送消息一键跳图及批量导入 TradingView 自选列表。
"""

from __future__ import annotations

from pathlib import Path

from bigb_stock.markets import CNAStockMarket


def build_tradingview_url(symbol: str) -> str:
    """将 A 股证券代码转换为可直接打开的 TradingView 图表 URL。

    Args:
        symbol: 统一证券标识或原始 A 股代码（如 `600519.SH`、`002727`）。

    Returns:
        带 `symbol=<EXCHANGE>:<CODE>` 查询参数的 TradingView 网页链接。
    """
    tv_sym = CNAStockMarket().to_tradingview(symbol)
    return f"https://www.tradingview.com/chart/?symbol={tv_sym}"


def export_tv_watchlist(symbols: list[str], out_path: str | Path) -> Path:
    """导出每日 TradingView 一键导入自选文本（每行一只，如 `SSE:600519`、`SZSE:002727`）。

    Args:
        symbols: 待导出的证券代码列表，顺序与盘后交易计划保持一致。
        out_path: 目标文本文件路径，父目录不存在时自动创建。

    Returns:
        实际写入的自选清单 `Path` 对象；列表为空时写出空文件。
    """
    mkt = CNAStockMarket()
    tv_codes = [mkt.to_tradingview(s) for s in symbols]
    p = Path(out_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("\n".join(tv_codes) + ("\n" if tv_codes else ""), encoding="utf-8")
    return p
