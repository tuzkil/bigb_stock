from __future__ import annotations

import ast
from pathlib import Path

SRC_ROOT = Path(__file__).resolve().parents[1] / "src" / "bigb_stock"


def _collect_imports(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imports.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            imports.add(mod)
            for alias in node.names:
                if mod:
                    imports.add(f"{mod}.{alias.name}")
    return imports


def _pkg_files(pkg: str) -> list[Path]:
    return sorted((SRC_ROOT / pkg).rglob("*.py"))


def test_signal_isolation_guard() -> None:
    forbidden_prefixes = ("bigb_stock.eval_lab", "bigb_stock.review", "bigb_stock.monitor")
    for f in _pkg_files("signal"):
        imps = _collect_imports(f)
        for imp in imps:
            assert not imp.startswith(forbidden_prefixes), f"{f} illegally imports {imp}"
            assert "OutcomeReader" not in imp, f"{f} must never import OutcomeReader"


def test_ranker_isolation_guard() -> None:
    forbidden_prefixes = ("bigb_stock.eval_lab", "bigb_stock.review", "bigb_stock.monitor")
    for f in _pkg_files("ranker"):
        imps = _collect_imports(f)
        for imp in imps:
            assert not imp.startswith(forbidden_prefixes), f"{f} illegally imports {imp}"
            assert "OutcomeReader" not in imp, f"{f} must never import OutcomeReader"


def test_monitor_lightweight_and_isolation_guard() -> None:
    forbidden_prefixes = (
        "tushare",
        "baostock",
        "pandas",
        "polars",
        "duckdb",
        "pyarrow",
        "lightgbm",
        "sklearn",
        "mplfinance",
        "matplotlib",
        "google.genai",
        "bigb_stock.signal",
        "bigb_stock.eval_lab",
        "bigb_stock.ranker",
        "bigb_stock.review",
        "bigb_stock.ingest",
    )
    for f in _pkg_files("monitor"):
        imps = _collect_imports(f)
        for imp in imps:
            assert not imp.startswith(forbidden_prefixes), (
                f"monitor module {f.name} violates lightweight boundary by importing {imp}"
            )


def test_only_eval_lab_imports_outcome_reader() -> None:
    for pkg_dir in SRC_ROOT.iterdir():
        if not pkg_dir.is_dir() or pkg_dir.name in {"eval_lab", "__pycache__"}:
            continue
        for f in pkg_dir.rglob("*.py"):
            if f.name == "pit_reader.py":
                continue
            imps = _collect_imports(f)
            for imp in imps:
                assert "OutcomeReader" not in imp, (
                    f"{f} is outside eval_lab and must not import OutcomeReader"
                )


def test_pit_reader_never_queries_static_qfq_or_bfill() -> None:
    pit_path = SRC_ROOT / "core" / "pit_reader.py"
    source = pit_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(pit_path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for arg in list(node.args) + [kw.value for kw in node.keywords]:
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    assert "daily_kline_qfq" not in arg.value, "pit_reader must never query daily_kline_qfq"
                    assert ".bfill(" not in arg.value
        if isinstance(node, ast.Attribute):
            assert node.attr != "bfill", "pit_reader must never call bfill()"


def test_tradingview_apache_attribution_preserved() -> None:
    js_path = SRC_ROOT / "workbench" / "static" / "lightweight-charts.standalone.production.js"
    assert js_path.exists()
    head = js_path.read_text(encoding="utf-8", errors="ignore")[:2000]
    assert "TradingView" in head
