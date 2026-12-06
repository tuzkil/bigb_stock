"""本地 Level-2 归档压缩包定点微结构特征抽取器。

所属层级：Tier 1 行情采集层（``ingest.providers``）。
硬件与内存约束（适配 8GB RAM 飞牛 NAS）：
- 原始 L2 逐笔成交归档按日打包（``.zip`` / ``.tar.gz`` / ``.tgz`` / ``.tar``），全市场体量可达 TB 级；
- 本模块严禁全盘解压或批量载入 DataFrame，而是**按目标标的清单定点匹配压缩包内单股 CSV**，
  使用标准库 ``csv.DictReader`` 流式逐行聚合（常数级内存），计算主动买卖净流入、大单净流入、
  主动买盘占比及早盘集合竞价（09:15:00~09:25:59）量额特征，确保单日峰值内存严格 < 300 MB。
"""

from __future__ import annotations

import csv
import io
import tarfile
import zipfile
from pathlib import Path
from typing import Any

from bigb_stock.core.symbols import NormalizedSymbol, SymbolNormalizer


def _matches_symbol(member_name: str, sym: NormalizedSymbol) -> bool:
    """判断压缩包内成员文件名是否匹配目标标的。

    兼容 ``002727.SZ.csv`` / ``002727.csv`` / ``sz002727.csv`` / ``sz.002727.csv`` /
    ``002727_SZ.csv`` 等常见第三方 L2 归档命名风格（大小写不敏感）。
    """
    stem = Path(member_name).stem.upper()
    digits = sym.code
    exch = sym.exchange.upper()
    candidates = {
        sym.full_code.upper(),
        digits,
        f"{exch}{digits}",
        f"{exch}.{digits}",
        f"{digits}_{exch}",
    }
    return stem in candidates


def compute_l2_features_from_csv_stream(
    text_stream: io.TextIOBase,
    symbol: str | NormalizedSymbol,
    trade_date: str,
    large_order_yuan: float = 200_000.0,
) -> dict[str, Any]:
    """流式计算单只股票单日 L2 核心微结构特征（纯标准库 CSV 流式，峰值内存极低）。

    参数：
    - ``text_stream``：单只股票逐笔成交 CSV 文本流；
    - ``symbol``：目标证券代码或 ``NormalizedSymbol``；
    - ``trade_date``：交易日（``YYYYMMDD`` 或 ``YYYY-MM-DD``）；
    - ``large_order_yuan``：大单成交额门槛（元），默认 20 万元。

    返回：
    - 聚合后的单日 L2 特征字典，包含逐笔数、总成交额、主买/主卖净流入、大单净流入、
      主动买入占比（无方向成交时回退为 ``0.5``）以及 09:15~09:25 集合竞价量额。
    """
    norm_sym = (
        symbol
        if isinstance(symbol, NormalizedSymbol)
        else SymbolNormalizer.normalize(symbol, asset_type="stock")
    )
    reader = csv.DictReader(text_stream)
    total_amt = 0.0
    buy_amt = 0.0
    sell_amt = 0.0
    large_buy_amt = 0.0
    large_sell_amt = 0.0
    auction_vol = 0.0
    auction_amt = 0.0
    tick_count = 0

    for row in reader:
        tick_count += 1
        # 兼容各 L2 供应商常见的大小写及别名列名
        price = float(row.get("price") or row.get("Price") or row.get("last") or 0.0)
        vol = float(row.get("volume") or row.get("vol") or row.get("Volume") or 0.0)
        amt_raw = row.get("amount") or row.get("Amount") or row.get("turnover")
        amt = float(amt_raw) if amt_raw not in (None, "") else price * vol
        total_amt += amt

        # 识别逐笔内外盘方向（B/BUY/1 为主动买，S/SELL/2/-1 为主动卖）并累计大单净流向
        bs = str(row.get("side") or row.get("bs_flag") or row.get("BSFlag") or row.get("Type") or "").strip().upper()
        if bs in {"B", "BUY", "1"}:
            buy_amt += amt
            if amt >= large_order_yuan:
                large_buy_amt += amt
        elif bs in {"S", "SELL", "2", "-1"}:
            sell_amt += amt
            if amt >= large_order_yuan:
                large_sell_amt += amt

        # 提取早盘集合竞价窗口（09:15:00 ~ 09:25:59）成交量与成交额
        ts = str(row.get("time") or row.get("Time") or row.get("timestamp") or "").strip()
        compact_t = ts.replace(":", "")[-6:]
        if compact_t.isdigit() and "091500" <= compact_t <= "092559":
            auction_vol += vol
            auction_amt += amt

    active_total = buy_amt + sell_amt
    return {
        "code": norm_sym.code,
        "exchange": norm_sym.exchange,
        "asset_type": norm_sym.asset_type,
        "trade_date": trade_date.replace("-", "")[:8],
        "l2_tick_count": tick_count,
        "l2_total_amount_yuan": round(total_amt, 2),
        "l2_net_inflow_yuan": round(buy_amt - sell_amt, 2),
        "l2_large_net_inflow_yuan": round(large_buy_amt - large_sell_amt, 2),
        "l2_active_buy_ratio": round(buy_amt / active_total, 4) if active_total > 0 else 0.5,
        "l2_auction_volume": round(auction_vol, 2),
        "l2_auction_amount_yuan": round(auction_amt, 2),
        "source": "l2_local",
    }


class L2LocalArchiveProvider:
    """L2 定点特征抽取器：按日期打开压缩包，仅抽取命中的少量股票 CSV。

    绝不扫描或解压全市场 TB 级 L2 压缩包，确保单日切片峰值内存 < 300 MB。
    """

    name = "l2_local"
    capabilities = frozenset({"l2_archive"})

    def __init__(self, archive_dir: str | Path, large_order_yuan: float = 200_000.0) -> None:
        """初始化本地归档根目录与大单认定阈值（默认 20 万元）。"""
        self.archive_dir = Path(archive_dir)
        self.large_order_yuan = large_order_yuan

    def _find_archive(self, trade_date: str) -> Path | None:
        """按 ``YYYYMMDD`` 与 ``YYYY-MM-DD`` 两种命名约定查找当日 L2 压缩归档文件。"""
        td = trade_date.replace("-", "")[:8]
        dashed = f"{td[:4]}-{td[4:6]}-{td[6:8]}"
        for stem in (td, dashed):
            for ext in (".zip", ".tar.gz", ".tgz", ".tar"):
                cand = self.archive_dir / f"{stem}{ext}"
                if cand.exists():
                    return cand
        return None

    def fetch(self, table: str = "l2_archive", **kwargs: Any) -> list[dict[str, Any]]:
        """从当日归档压缩包中定点流式抽取指定标的列表的 L2 日频特征。

        参数：
        - ``table``：必须为 ``"l2_archive"``；
        - ``trade_date``：目标交易日；
        - ``symbols``：待抽取的证券代码列表（为空或当日无归档时返回空列表）。

        返回：
        - 按 ``(code, exchange)`` 升序排列的 L2 特征字典列表。
        """
        if table not in self.capabilities:
            raise ValueError(f"unsupported table for l2_local: {table}")
        trade_date = str(kwargs["trade_date"]).replace("-", "")[:8]
        raw_symbols = list(kwargs.get("symbols") or [])
        if not raw_symbols:
            return []
        targets = [SymbolNormalizer.normalize(s, asset_type="stock") for s in raw_symbols]
        archive_path = self._find_archive(trade_date)
        if archive_path is None:
            return []

        results: list[dict[str, Any]] = []
        if archive_path.suffix == ".zip":
            # Zip 支持基于中央目录直接定位流式读取，无需落地解压临时文件
            with zipfile.ZipFile(archive_path, "r") as zf:
                for info in zf.infolist():
                    if info.is_dir() or not info.filename.lower().endswith(".csv"):
                        continue
                    matched = next((sym for sym in targets if _matches_symbol(info.filename, sym)), None)
                    if matched is None:
                        continue
                    with zf.open(info, "r") as raw_f:
                        # 使用 utf-8-sig 自动剥离 Windows 导出 CSV 常见的 UTF-8 BOM
                        text_f = io.TextIOWrapper(raw_f, encoding="utf-8-sig", errors="replace")
                        results.append(
                            compute_l2_features_from_csv_stream(
                                text_f,
                                symbol=matched,
                                trade_date=trade_date,
                                large_order_yuan=self.large_order_yuan,
                            )
                        )
        else:
            mode = "r:gz" if archive_path.name.endswith((".tar.gz", ".tgz")) else "r:"
            with tarfile.open(archive_path, mode) as tf:
                for member in tf:
                    if not member.isfile() or not member.name.lower().endswith(".csv"):
                        continue
                    matched = next((sym for sym in targets if _matches_symbol(member.name, sym)), None)
                    if matched is None:
                        continue
                    raw_f = tf.extractfile(member)
                    if raw_f is None:
                        continue
                    with raw_f:
                        text_f = io.TextIOWrapper(raw_f, encoding="utf-8-sig", errors="replace")
                        results.append(
                            compute_l2_features_from_csv_stream(
                                text_f,
                                symbol=matched,
                                trade_date=trade_date,
                                large_order_yuan=self.large_order_yuan,
                            )
                        )
        return sorted(results, key=lambda x: (x["code"], x["exchange"]))
