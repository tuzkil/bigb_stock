"""Level-2 逐笔成交解析、母单还原微结构聚合、按股/年转置 ETL 与 DuckDB 查询专项单测。"""

from __future__ import annotations

import json
import subprocess
import zipfile
from pathlib import Path

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from bigb_stock.cli import cli
from bigb_stock.l2 import (
    L2ETLConfig,
    L2MicroDatasetPlugin,
    L2TickStore,
    aggregate_stock_day_bars_1m,
    aggregate_stock_day_micro,
    find_7z_binary,
    parse_l2_csv_bytes,
    run_l2_etl,
)
from bigb_stock.plugins import PluginRegistry, PluginRunner

_ENHANCED_CSV_SZ = """\ufeffTranID,Time,Price,Volume,SaleOrderVolume,BuyOrderVolume,Type,SaleOrderID,SaleOrderPrice,BuyOrderID,BuyOrderPrice
1,09:25:00,10.00,5000,10000,5000,B,100,9.95,200,10.50
2,09:30:05,10.10,10000,50000,120000,B,101,10.10,201,10.30
3,09:30:10,10.15,20000,50000,120000,B,102,10.15,201,10.30
4,09:35:00,10.05,30000,40000,30000,S,300,9.90,150,10.05
5,14:45:00,10.20,5000,5000,150000,B,400,10.20,500,10.50
6,14:59:59,10.25,2000,2000,2000,S,600,10.25,550,10.25
"""

_ENHANCED_CSV_SH = """\ufeffTranID,Time,Price,Volume,SaleOrderVolume,BuyOrderVolume,Type,SaleOrderID,SaleOrderPrice,BuyOrderID,BuyOrderPrice
1,09:25:00,20.00,1000,2000,1000,B,10,19.80,20,20.20
2,09:31:00,20.50,10000,10000,60000,B,11,20.50,21,21.00
3,14:40:00,20.10,5000,60000,5000,S,30,19.90,15,20.10
"""

_LEGACY_CN_CSV_SZ = """万得代码,交易所代码,自然日,时间,成交编号,成交代码,委托代码,BS标志,成交价格,成交数量,叫卖序号,叫买序号
000001.SZ,000001,20180102,91459000,1,,0,B,0,100,1,2
000001.SZ,000001,20180102,92000000,2,C,0,,0,5000,0,10
000001.SZ,000001,20180102,93005000,3,,0,B,100000,12000,100,200
000001.SZ,000001,20180102,93006000,4,,0,B,100000,15000,101,200
000001.SZ,000001,20180102,144500000,5,,0,S,99000,5000,300,150
"""


def test_parse_enhanced_and_legacy_csv_with_parent_order_modes() -> None:
    # 1. Enhanced 2025 schema (BuyOrderVolume / BuyOrderPrice pre-joined)
    parsed_sz = parse_l2_csv_bytes(_ENHANCED_CSV_SZ.encode("utf-8"), symbol_hint="002677.csv", trade_date="20250102")
    assert parsed_sz.code == "002677" and parsed_sz.exchange == "SZ"
    assert parsed_sz.has_order_volume is True
    assert parsed_sz.ticks_df.height == 6
    assert "ts_code" not in parsed_sz.ticks_df.columns and "万得代码" not in parsed_sz.ticks_df.columns

    micro = aggregate_stock_day_micro(parsed_sz)
    assert micro["l2_parent_order_mode"] == "order_vol"
    assert micro["l2_tick_count"] == 6
    assert micro["l2_auction_vol"] == 5000
    # BuyOrderID=201 (120000*10.30=123.6万>=100万) 与 BuyOrderID=500 (150000*10.50=157.5万>=100万) 均被还原为特大单
    assert micro["l2_super_buy_yuan"] == pytest.approx(10.10 * 10000 + 10.15 * 20000 + 10.20 * 5000)
    # 四象限被动大单与大单互殴：仅 TranID=5(51,000) 为大买吃小卖，TranID=2/3/4 为大单互殴自动抵消
    assert micro["l2_passive_large_buy_yuan"] == pytest.approx(10.05 * 30000)
    assert micro["l2_passive_large_sell_yuan"] == pytest.approx(10.10 * 10000 + 10.15 * 20000)
    assert micro["l2_large_vs_large_yuan"] == pytest.approx(10.10 * 10000 + 10.15 * 20000 + 10.05 * 30000)
    assert micro["l2_total_large_net_yuan"] == pytest.approx(10.20 * 5000)
    assert micro["l2_aggressive_buy_yuan"] > 0.0 and micro["l2_aggressive_sell_yuan"] > 0.0
    assert micro["l2_open30m_net_inflow_yuan"] == pytest.approx(
        10.10 * 10000 + 10.15 * 20000 - 10.05 * 30000
    )

    bars_1m = aggregate_stock_day_bars_1m(parsed_sz)
    assert bars_1m.height >= 4
    assert "09:25" in bars_1m["minute"].to_list() and "09:30" in bars_1m["minute"].to_list()

    # 2. Legacy GB18030 Chinese schema (10000x price + SZ C cancellation + order_id_sum fallback)
    parsed_legacy = parse_l2_csv_bytes(
        _LEGACY_CN_CSV_SZ.encode("gb18030"), symbol_hint="000001.csv", trade_date="20180102"
    )
    assert parsed_legacy.code == "000001" and parsed_legacy.exchange == "SZ"
    assert parsed_legacy.cancel_count == 1 and parsed_legacy.cancel_vol == 5000
    assert parsed_legacy.ticks_df.height == 3  # 剔除了 09:14:59 的 0 价行与撤单行
    assert parsed_legacy.ticks_df["price"].to_list() == [pytest.approx(10.0), pytest.approx(10.0), pytest.approx(9.9)]

    micro_leg = aggregate_stock_day_micro(parsed_legacy)
    assert micro_leg["l2_parent_order_mode"] == "order_id_sum"
    # BuyOrderID=200 两笔合计 (12000+15000)*10.0 = 27万 >= 20万，还原为大单买
    assert micro_leg["l2_large_buy_yuan"] == pytest.approx(270_000.0)
    assert micro_leg["l2_cancel_count"] == 1 and micro_leg["l2_cancel_vol"] == 5000


def test_four_quadrant_passive_absorption_and_capping() -> None:
    """验证被动大单承接（小卖砸大托单）与被动大单压盘（小买撞大压单）四象限精确拆分。"""
    # 场景 1：低位散户连续主动砸盘（S），但全被 50 万大托单一口吃下 -> 主动净流出但全口径大单净吸筹为正
    csv_absorb = """\ufeffTranID,Time,Price,Volume,SaleOrderVolume,BuyOrderVolume,Type,SaleOrderID,SaleOrderPrice,BuyOrderID,BuyOrderPrice
1,09:35:00,10.00,4000,4000,50000,S,101,10.00,201,10.00
2,09:36:00,10.00,6000,6000,50000,S,102,10.00,201,10.00
"""
    p_ab = parse_l2_csv_bytes(csv_absorb.encode("utf-8"), symbol_hint="002677.csv", trade_date="20250102")
    m_ab = aggregate_stock_day_micro(p_ab)
    assert m_ab["l2_net_inflow_yuan"] == pytest.approx(-100_000.0)
    assert m_ab["l2_large_net_inflow_yuan"] == pytest.approx(0.0)
    assert m_ab["l2_passive_large_buy_yuan"] == pytest.approx(100_000.0)
    assert m_ab["l2_passive_large_sell_yuan"] == pytest.approx(0.0)
    assert m_ab["l2_large_vs_large_yuan"] == pytest.approx(0.0)
    assert m_ab["l2_total_large_net_yuan"] == pytest.approx(100_000.0)
    assert m_ab["l2_total_large_net_ratio"] == pytest.approx(1.0)

    # 场景 2：高位散户主动追买（B），但全撞在 60 万大卖压单上 -> 主动净流入但全口径大单净派发为负
    csv_cap = """\ufeffTranID,Time,Price,Volume,SaleOrderVolume,BuyOrderVolume,Type,SaleOrderID,SaleOrderPrice,BuyOrderID,BuyOrderPrice
1,10:15:00,12.00,5000,50000,5000,B,301,12.00,401,12.00
"""
    p_cap = parse_l2_csv_bytes(csv_cap.encode("utf-8"), symbol_hint="600732.csv", trade_date="20250102")
    m_cap = aggregate_stock_day_micro(p_cap)
    assert m_cap["l2_net_inflow_yuan"] == pytest.approx(60_000.0)
    assert m_cap["l2_passive_large_sell_yuan"] == pytest.approx(60_000.0)
    assert m_cap["l2_total_large_net_yuan"] == pytest.approx(-60_000.0)
    assert m_cap["l2_total_large_net_ratio"] == pytest.approx(-1.0)

    # 场景 3：大单互殴（买方 50 万母单 vs 卖方 60 万母单）-> 计入 large_vs_large 并在全口径净吸筹中精确抵消归零
    csv_clash = """\ufeffTranID,Time,Price,Volume,SaleOrderVolume,BuyOrderVolume,Type,SaleOrderID,SaleOrderPrice,BuyOrderID,BuyOrderPrice
1,11:00:00,10.00,10000,60000,50000,B,501,10.00,601,10.00
"""
    p_cl = parse_l2_csv_bytes(csv_clash.encode("utf-8"), symbol_hint="600732.csv", trade_date="20250102")
    m_cl = aggregate_stock_day_micro(p_cl)
    assert m_cl["l2_large_buy_yuan"] == pytest.approx(100_000.0)
    assert m_cl["l2_passive_large_sell_yuan"] == pytest.approx(100_000.0)
    assert m_cl["l2_large_vs_large_yuan"] == pytest.approx(100_000.0)
    assert m_cl["l2_large_vs_large_ratio"] == pytest.approx(1.0)
    assert m_cl["l2_total_large_net_yuan"] == pytest.approx(0.0)
    assert m_cl["l2_total_large_net_ratio"] == pytest.approx(0.0)


def test_resumable_by_stock_etl_query_profile_whales_duckdb_and_plugin(tmp_path: Path) -> None:
    src_root = tmp_path / "l2_archives"
    store_dir = tmp_path / "l2_by_stock"
    raw_dir = tmp_path / "bigb_home" / "data" / "raw"

    # 构造 2024 年 1 天（zip）+ 2025 年 1 天（目录，或 7z 若已安装 7zz）
    y2024_dir = src_root / "2024年" / "12月"
    y2024_dir.mkdir(parents=True)
    with zipfile.ZipFile(y2024_dir / "2024-12-31.zip", "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("002677.csv", _ENHANCED_CSV_SZ.encode("utf-8"))
        zf.writestr("600732.csv", _ENHANCED_CSV_SH.encode("utf-8"))

    y2025_dir = src_root / "2025年" / "01月" / "2025-01-02"
    y2025_dir.mkdir(parents=True)
    (y2025_dir / "002677.csv").write_text(_ENHANCED_CSV_SZ, encoding="utf-8")
    (y2025_dir / "600732.csv").write_text(_ENHANCED_CSV_SH, encoding="utf-8")

    # 若本机装有 7zz/7z，额外验证真实 .7z 归档解压全链路
    has_7z = find_7z_binary() is not None
    if has_7z:
        d3_tmp = tmp_path / "mk7z"
        d3_tmp.mkdir()
        (d3_tmp / "002677.csv").write_text(_ENHANCED_CSV_SZ, encoding="utf-8")
        arch_7z = src_root / "2025年" / "01月" / "2025-01-03.7z"
        proc = subprocess.run(
            [find_7z_binary(), "a", "-y", str(arch_7z), str(d3_tmp / "002677.csv")],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr

    etl_cfg = L2ETLConfig(
        source_dir=src_root,
        store_dir=store_dir,
        raw_dir=raw_dir,
        start_date="20240101",
        write_by_stock_ticks=True,
        write_daily_micro=True,
        write_bars_1m=True,
        workers=2,
        num_buckets=4,
    )
    rep1 = run_l2_etl(etl_cfg)
    expected_days = 3 if has_7z else 2
    assert rep1.discovered_days == expected_days
    assert rep1.processed_days == expected_days and rep1.skipped_days == 0 and rep1.failed_days == []

    # 断点续跑：重复执行应全部跳过（0 重复处理）
    rep2 = run_l2_etl(etl_cfg)
    assert rep2.processed_days == 0 and rep2.skipped_days == expected_days

    # 验证按「股票+年」落盘布局与零 ts_code 红线
    p_2024 = store_dir / "SZ" / "002677" / "2024.parquet"
    p_2025 = store_dir / "SZ" / "002677" / "2025.parquet"
    p_sh = store_dir / "SH" / "600732" / "2025.parquet"
    assert p_2024.exists() and p_2025.exists() and p_sh.exists()
    assert "ts_code" not in pq.read_schema(p_2025).names
    assert (raw_dir / "l2_daily_micro" / "date=20250102" / "data.parquet").exists()
    assert (raw_dir / "l2_bar_1m" / "date=20250102" / "data.parquet").exists()

    # 验证 L2TickStore 跨年单股毫秒级查询、筹码分布、大单时间轴与 DuckDB 视图库
    store = L2TickStore(store_dir)
    cross_df = store.query_ticks("002677.SZ", "20241231", "20250103")
    assert cross_df.height == (18 if has_7z else 12)
    whale_df = store.query_ticks("002677", "20250102", "20250102", side="B", min_parent_yuan=1_000_000.0)
    assert whale_df.height == 3

    vp = store.volume_profile("002677.SZ", "20241231", "20250102", bins=10)
    assert vp["poc_price"] is not None and vp["value_area_low"] <= vp["poc_price"] <= vp["value_area_high"]
    whales = store.whale_timeline("002677.SZ", "20250102", min_parent_yuan=1_000_000.0)
    assert len(whales) >= 2 and any(w["label"] == "主动抢筹扫单" for w in whales)

    view_db = store.create_duckdb_view(tmp_path / "l2_ticks.duckdb")
    con = duckdb.connect(str(view_db), read_only=True)
    try:
        cnt = con.execute("SELECT COUNT(*) FROM l2_ticks WHERE code = '002677' AND exchange = 'SZ'").fetchone()[0]
        assert cnt == (18 if has_7z else 12)
    finally:
        con.close()

    # 验证 DatasetPlugin + PluginRunner 集成
    plg = L2MicroDatasetPlugin({"source_dir": str(src_root)})
    assert plg.health_check()["ok"] is True
    reg = PluginRegistry()
    reg.register(plg, origin="external", enabled=True)
    runner = PluginRunner(raw_dir=tmp_path / "plugin_raw", registry=reg)
    pr_list = runner.run_plugin("l2_micro", trade_date="20250102")
    assert len(pr_list) == 1 and pr_list[0].ok and pr_list[0].row_count == 2
    df_plg = pl.read_parquet(tmp_path / "plugin_raw" / "l2_daily_micro" / "date=20250102" / "data.parquet")
    assert set(df_plg["code"].to_list()) == {"002677", "600732"}

    # 验证 CLI query / profile / whales 命令
    cli_runner = CliRunner()
    r_q = cli_runner.invoke(
        cli, ["l2", "query", "002677.SZ", "--store-dir", str(store_dir), "--start-date", "20250102"]
    )
    assert r_q.exit_code == 0 and json.loads(r_q.output)["count"] == 6
    r_w = cli_runner.invoke(
        cli, ["l2", "whales", "002677.SZ", "--store-dir", str(store_dir), "--date", "20250102"]
    )
    assert r_w.exit_code == 0 and len(json.loads(r_w.output)["events"]) >= 2
