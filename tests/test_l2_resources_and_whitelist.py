"""L2 ETL 资源硬顶、关注名单、流式暂存、单股异常隔离与分输出断点续跑专项单测。"""

from __future__ import annotations

import json
import subprocess
import zipfile
from pathlib import Path

import polars as pl
import pytest
from click.testing import CliRunner

from bigb_stock.cli import cli
from bigb_stock.l2 import L2ETLConfig, find_7z_binary, parse_l2_csv_bytes, run_l2_etl
from bigb_stock.l2.resources import MIN_MEM_BUDGET_BYTES, compute_resource_budget, parse_size
from bigb_stock.l2.symbols import (
    collect_daily_picks_symbols,
    parse_symbols_text,
    write_symbols_file,
)

_HDR = "TranID,Time,Price,Volume,SaleOrderVolume,BuyOrderVolume,Type,SaleOrderID,SaleOrderPrice,BuyOrderID,BuyOrderPrice"


def _csv(rows: list[str]) -> str:
    return "\ufeff" + _HDR + "\n" + "\n".join(rows) + "\n"


_SZ = _csv(
    [
        "1,09:30:05,10.10,10000,50000,120000,B,101,10.10,201,10.30",
        "2,09:35:00,10.05,30000,40000,30000,S,300,9.90,150,10.05",
        "3,14:45:00,10.20,5000,5000,150000,B,400,10.20,500,10.50",
    ]
)
_SH = _csv(
    [
        "1,09:31:00,20.50,10000,10000,60000,B,11,20.50,21,21.00",
        "2,14:40:00,20.10,5000,60000,5000,S,30,19.90,15,20.10",
    ]
)


def _make_sources(root: Path, *, broken: bool = False) -> None:
    d1 = root / "2025年" / "01月"
    d1.mkdir(parents=True)
    with zipfile.ZipFile(d1 / "2025-01-02.zip", "w") as zf:
        zf.writestr("002677.csv", _SZ)
        zf.writestr("600732.csv", _SH)
        if broken:
            zf.writestr("000001.csv", "foo,bar\n1,2\n")
    d2 = root / "2025年" / "01月" / "2025-01-03"
    d2.mkdir(parents=True)
    (d2 / "002677.csv").write_text(_SZ, encoding="utf-8")
    (d2 / "600732.csv").write_text(_SH, encoding="utf-8")


def test_resource_budget_and_parse_size() -> None:
    b = compute_resource_budget()
    assert b.workers >= 1 and b.mem_budget_bytes >= MIN_MEM_BUDGET_BYTES
    assert 0 < b.fraction <= 1.0 and b.cpu_total >= 1
    b2 = compute_resource_budget(0.7, max_workers=3, mem_budget_bytes=parse_size("1.5G"))
    assert b2.workers == 3 and b2.mem_budget_bytes == int(1.5 * 1024**3)
    assert parse_size("512M") == 512 * 1024**2 and parse_size("2GB") == 2 * 1024**3 and parse_size(None) is None
    with pytest.raises(ValueError):
        parse_size("abc")


def test_parser_explicit_types_and_tran_id_guard() -> None:
    # 前几行都是整数价，后面出现小数价：显式 Float64 后不能被静默丢弃
    csv_int_px = _csv(
        [
            "1,09:30:00,10,100,100,100,B,1,10,2,10",
            "2,09:30:01,10,100,100,100,B,3,10,4,10",
            "3,09:30:02,10.01,100,100,100,S,6,10.01,5,10.01",
        ]
    )
    p = parse_l2_csv_bytes(csv_int_px.encode(), symbol_hint="600732.csv", trade_date="20250102")
    assert p.ticks_df.height == 3 and p.rows_raw == 3 and p.rows_dropped == 0
    assert p.ticks_df["price"].to_list()[-1] == pytest.approx(10.01)

    # TranID 重复/非法：改用原始行号兜底，保证下游去重不会误删
    csv_dup = _csv(
        [
            "7,09:30:00,10.00,100,100,100,B,1,10,2,10",
            "7,09:30:01,10.00,100,100,100,B,3,10,4,10",
            "x,09:30:02,10.00,100,100,100,S,6,10,5,10",
        ]
    )
    p2 = parse_l2_csv_bytes(csv_dup.encode(), symbol_hint="600732.csv", trade_date="20250102")
    assert p2.tran_id_fallback is True and p2.ticks_df["tran_id"].n_unique() == 3


def test_symbols_text_and_picks(tmp_path: Path) -> None:
    keys = parse_symbols_text("600732.SH, 002677  # 注释\n\n000001.SZ")
    assert keys == {("SH", "600732"), ("SZ", "002677"), ("SZ", "000001")}
    out = write_symbols_file(tmp_path / "l2_symbols.txt", keys, header="t")
    assert out.read_text(encoding="utf-8").splitlines()[1] == "000001.SZ"

    picks_dir = tmp_path / "workspace" / "daily_picks"
    picks_dir.mkdir(parents=True)
    (picks_dir / "20250102.json").write_text(json.dumps({"picks": [{"symbol": "600732.SH"}]}), encoding="utf-8")
    (picks_dir / "20240102.json").write_text(json.dumps({"picks": [{"symbol": "002677.SZ"}]}), encoding="utf-8")
    assert collect_daily_picks_symbols(tmp_path / "workspace", start_date="20250101") == {("SH", "600732")}


def test_whitelist_streaming_isolation_and_per_output_checkpoint(tmp_path: Path) -> None:
    src = tmp_path / "src"
    store = tmp_path / "store"
    raw = tmp_path / "raw"
    _make_sources(src, broken=True)

    # 1) 先只跑日频精华表（--no-ticks），损坏的 000001.csv 只记失败不拖垮整天
    cfg_micro = L2ETLConfig(
        source_dir=src,
        store_dir=store,
        raw_dir=raw,
        start_date="20250101",
        write_by_stock_ticks=False,
        workers=2,
        max_failed_stock_ratio=0.5,
    )
    r1 = run_l2_etl(cfg_micro)
    assert r1.processed_days == 2 and r1.failed_days == [] and r1.failed_stock_count == 1
    micro = pl.read_parquet(raw / "l2_daily_micro" / "date=20250102" / "data.parquet")
    assert set(micro["code"].to_list()) == {"002677", "600732"}
    assert {"l2_rows_raw", "l2_rows_dropped", "l2_tran_id_fallback"} <= set(micro.columns)

    # 2) 再开逐笔明细（名单只含 600732），断点按输出类型区分：micro 已完成，ticks 仍需处理
    cfg_ticks = L2ETLConfig(
        source_dir=src,
        store_dir=store,
        raw_dir=raw,
        start_date="20250101",
        workers=2,
        tick_symbols=frozenset({("SH", "600732")}),
        mem_budget_bytes=4096,  # 极小内存硬顶：强制每只股票即刻落盘 + 归并单票成批
        max_failed_stock_ratio=0.5,
    )
    r2 = run_l2_etl(cfg_ticks)
    assert r2.processed_days == 2 and r2.skipped_days == 0
    assert (store / "SH" / "600732" / "2025.parquet").exists()
    assert not (store / "SZ" / "002677").exists()
    assert pl.read_parquet(store / "SH" / "600732" / "2025.parquet").height == 4
    assert not (store / "_staging" / "2025").exists()

    # 3) 再跑一次：全部输出均已完成 -> 全部跳过
    r3 = run_l2_etl(cfg_ticks)
    assert r3.processed_days == 0 and r3.skipped_days == 2


def test_backfill_cli_only_extracts_named_symbols(tmp_path: Path) -> None:
    src = tmp_path / "src"
    store = tmp_path / "store"
    _make_sources(src)
    if find_7z_binary():
        stage = tmp_path / "mk"
        stage.mkdir()
        (stage / "002677.csv").write_text(_SZ, encoding="utf-8")
        (stage / "600732.csv").write_text(_SH, encoding="utf-8")
        arch = src / "2025年" / "01月" / "2025-01-06.7z"
        proc = subprocess.run(
            [find_7z_binary(), "a", "-y", str(arch), "002677.csv", "600732.csv"],
            cwd=stage,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr

    res = CliRunner().invoke(
        cli,
        [
            "l2",
            "backfill",
            "--source-dir",
            str(src),
            "--store-dir",
            str(store),
            "--symbols",
            "002677",
            "--start-date",
            "20250101",
            "--workers",
            "2",
        ],
    )
    assert res.exit_code == 0, res.output
    payload = json.loads(res.output)
    assert payload["symbols"] == ["002677.SZ"] and payload["failed_days"] == []
    df = pl.read_parquet(store / "SZ" / "002677" / "2025.parquet")
    days = 3 if find_7z_binary() else 2
    assert df.height == 3 * days and df["trade_date"].n_unique() == days
    assert not (store / "SH").exists()
    assert (store / f"_etl_state_{payload['state_tag']}.json").exists()


def test_non_stock_etf_and_cb_csvs_are_skipped_cleanly(tmp_path: Path) -> None:
    """2025 真实归档混入 ETF（159/51/56/58）与可转债（11/12）时，应自动跳过且不计入失败熔断。"""
    src = tmp_path / "src"
    day_dir = src / "2025年" / "10月" / "2025-10-31"
    day_dir.mkdir(parents=True)
    (day_dir / "600732.csv").write_text(_SH, encoding="utf-8")
    # 故意放入 5 个非 A 股 CSV（占比 > 80%），验证不会触发 5% 失败率熔断
    for non_stock in ("110062.csv", "123039.csv", "159915.csv", "510300.csv", "588000.csv"):
        (day_dir / non_stock).write_text(_SZ, encoding="utf-8")

    rep = run_l2_etl(
        L2ETLConfig(
            source_dir=src,
            store_dir=tmp_path / "store",
            raw_dir=tmp_path / "raw",
            start_date="20250101",
            workers=1,
        )
    )
    assert rep.processed_days == 1 and rep.failed_days == [] and rep.failed_stock_count == 0
    assert rep.total_stocks_parsed == 1
    micro = pl.read_parquet(tmp_path / "raw" / "l2_daily_micro" / "date=20251031" / "data.parquet")
    assert micro["code"].to_list() == ["600732"]


def test_windows_memory_and_7z_fallback_detection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 Windows 平台路径下的剩余内存来源路由与默认目录 7z.exe 自动发现。"""
    import bigb_stock.l2.etl as etl_mod
    import bigb_stock.l2.resources as res_mod

    monkeypatch.setattr(res_mod.sys, "platform", "win32")
    monkeypatch.setattr(res_mod, "_windows_mem_available", lambda: 20 * 1024**3)
    monkeypatch.setattr(res_mod, "_cgroup_mem_available", lambda: None)
    avail, src = res_mod.detect_available_memory()
    assert avail == 20 * 1024**3 and src == "win32"

    fake_pf = tmp_path / "ProgramFiles"
    fake_7z = fake_pf / "7-Zip" / "7z.exe"
    fake_7z.parent.mkdir(parents=True)
    fake_7z.write_bytes(b"MZ")
    monkeypatch.setattr(etl_mod.shutil, "which", lambda _: None)
    monkeypatch.setattr(etl_mod.sys, "platform", "win32")
    monkeypatch.setenv("ProgramFiles", str(fake_pf))
    monkeypatch.setenv("ProgramFiles(x86)", "")
    monkeypatch.setenv("LOCALAPPDATA", "")
    assert etl_mod.find_7z_binary() == str(fake_7z)
