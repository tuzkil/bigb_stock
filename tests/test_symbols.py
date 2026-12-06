from __future__ import annotations

import pytest

from bigb_stock.core.symbols import (
    NormalizedSymbol,
    SymbolNormalizer,
    ThemeSymbol,
    normalize_symbol,
)


def test_tushare_and_suffix_formats() -> None:
    s_pingan = SymbolNormalizer.normalize("000001.SZ")
    assert s_pingan == NormalizedSymbol(
        code="000001",
        exchange="SZ",
        asset_type="stock",
        board="main",
        full_code="000001.SZ",
    )
    assert s_pingan.key == ("000001", "SZ")

    s_sse = SymbolNormalizer.normalize("000001.SH")
    assert s_sse == NormalizedSymbol(
        code="000001",
        exchange="SH",
        asset_type="index",
        board=None,
        full_code="000001.SH",
    )
    assert s_sse.key == ("000001", "SH")

    s_moutai = normalize_symbol("600519.SH")
    assert s_moutai.exchange == "SH"
    assert s_moutai.asset_type == "stock"
    assert s_moutai.board == "main"

    s_catl = normalize_symbol("300750.SZ")
    assert s_catl.exchange == "SZ"
    assert s_catl.asset_type == "stock"
    assert s_catl.board == "chinext"

    s_star = normalize_symbol("688111.SH")
    assert s_star.exchange == "SH"
    assert s_star.asset_type == "stock"
    assert s_star.board == "star"

    s_etf_sh = normalize_symbol("510300.SH")
    assert s_etf_sh.asset_type == "etf" and s_etf_sh.board is None

    s_etf_sz = normalize_symbol("159915.SZ")
    assert s_etf_sz.asset_type == "etf" and s_etf_sz.board is None

    s_sz_idx = normalize_symbol("399001.SZ")
    assert s_sz_idx.asset_type == "index" and s_sz_idx.board is None

    # Exchange aliases
    assert normalize_symbol("600519.SSE").full_code == "600519.SH"
    assert normalize_symbol("000001.SZSE").full_code == "000001.SZ"
    assert normalize_symbol("600519.XSHG").full_code == "600519.SH"
    assert normalize_symbol("000001.XSHE").full_code == "000001.SZ"


def test_bse_92xxxx_and_csi_930xxx_and_shenwan_si() -> None:
    # BSE 92xxxx.BJ + legacy 83/87/43/88 prefixes + 899 index
    for raw in ("920000.BJ", "920001", "bj.920000", "BJ920000", "BSE:920000", (2, "920000"), (0, "920000"), "0.920000"):
        sym = SymbolNormalizer.normalize(raw)
        assert sym.exchange == "BJ"
        assert sym.asset_type == "stock"
        assert sym.board == "bse"
        assert sym.code.startswith("92000")

    bse_idx = SymbolNormalizer.normalize("899050.BJ")
    assert bse_idx.exchange == "BJ"
    assert bse_idx.asset_type == "index"
    assert bse_idx.board is None

    # CSI 930xxx.CSI
    for raw in ("930901.CSI", "CSI930901", "csi.930901", "930901"):
        sym = SymbolNormalizer.normalize(raw)
        assert sym == NormalizedSymbol(
            code="930901",
            exchange="CSI",
            asset_type="index",
            board=None,
            full_code="930901.CSI",
        )
    with pytest.raises(ValueError):
        SymbolNormalizer.normalize("930901.CSI", asset_type="stock")

    # Shenwan 801010.SI
    sw = SymbolNormalizer.normalize("801010.SI")
    assert sw == NormalizedSymbol(
        code="801010",
        exchange="SI",
        asset_type="sector",
        board=None,
        full_code="801010.SI",
    )
    sw_as_idx = SymbolNormalizer.normalize("801010.SI", asset_type="index")
    assert sw_as_idx.asset_type == "index" and sw_as_idx.exchange == "SI"
    assert SymbolNormalizer.normalize("801010", exchange="SI", source="tushare").full_code == "801010.SI"


def test_baostock_tdx_eastmoney_prefix_and_plain_formats() -> None:
    # BaoStock
    assert normalize_symbol("sz.000001").full_code == "000001.SZ"
    assert normalize_symbol("sz.000001").asset_type == "stock"
    assert normalize_symbol("sh.000001").full_code == "000001.SH"
    assert normalize_symbol("sh.000001").asset_type == "index"
    assert normalize_symbol("sh.600519").full_code == "600519.SH"
    assert normalize_symbol("sz.399001").asset_type == "index"

    # TDX tuples
    tdx_sz = normalize_symbol((0, "000001"))
    tdx_sh = normalize_symbol((1, "000001"))
    assert tdx_sz.full_code == "000001.SZ" and tdx_sz.asset_type == "stock"
    assert tdx_sh.full_code == "000001.SH" and tdx_sh.asset_type == "index"
    assert normalize_symbol((1, "600519")).full_code == "600519.SH"
    assert normalize_symbol((2, "920000")).full_code == "920000.BJ"

    # Eastmoney
    em_sz = normalize_symbol("0.000001")
    em_sh = normalize_symbol("1.000001")
    assert em_sz.full_code == "000001.SZ" and em_sz.asset_type == "stock"
    assert em_sh.full_code == "000001.SH" and em_sh.asset_type == "index"
    assert normalize_symbol("1.600519").full_code == "600519.SH"
    assert normalize_symbol("0.300750").board == "chinext"

    # Prefix & TradingView
    assert normalize_symbol("SZ000001").full_code == "000001.SZ"
    assert normalize_symbol("SH000001").full_code == "000001.SH"
    assert normalize_symbol("SZSE:000001").full_code == "000001.SZ"
    assert normalize_symbol("SSE:000001").full_code == "000001.SH"
    assert normalize_symbol("SH-600519").full_code == "600519.SH"
    assert normalize_symbol("SZ_002727").full_code == "002727.SZ"

    # Unambiguous plain 6-digit codes
    assert normalize_symbol("600519").full_code == "600519.SH"
    assert normalize_symbol("002727").full_code == "002727.SZ"
    assert normalize_symbol("300750").full_code == "300750.SZ"
    assert normalize_symbol("688111").full_code == "688111.SH"
    assert normalize_symbol("920000").full_code == "920000.BJ"
    assert normalize_symbol("399001").full_code == "399001.SZ"
    assert normalize_symbol("510300").full_code == "510300.SH"
    assert normalize_symbol("159915").full_code == "159915.SZ"

    # Plain 6-digit with explicit hints
    assert normalize_symbol("000001", asset_type="stock").full_code == "000001.SZ"
    assert normalize_symbol("000001", asset_type="index").full_code == "000001.SH"
    assert normalize_symbol("000001", exchange="SZ").full_code == "000001.SZ"
    assert normalize_symbol("000001", exchange="SH").full_code == "000001.SH"


def test_collision_guards_000001_and_shenwan_vs_themes() -> None:
    # 1. 000001.SZ stock vs 000001.SH index MUST NEVER collide
    stock = SymbolNormalizer.normalize("000001.SZ")
    index = SymbolNormalizer.normalize("000001.SH")
    assert stock.code == index.code == "000001"
    assert stock.key != index.key
    assert stock.exchange == "SZ" and index.exchange == "SH"
    assert stock.asset_type == "stock" and index.asset_type == "index"
    assert stock.board == "main" and index.board is None
    assert len({stock.key, index.key}) == 2

    # Ambiguous plain 000001 without hint MUST raise
    with pytest.raises(ValueError, match="ambiguous"):
        SymbolNormalizer.normalize("000001")

    # Conflicting hints MUST raise
    with pytest.raises(ValueError):
        SymbolNormalizer.normalize("000001.SZ", asset_type="index")
    with pytest.raises(ValueError):
        SymbolNormalizer.normalize("000001.SH", asset_type="stock")
    with pytest.raises(ValueError):
        SymbolNormalizer.normalize("000001.SZ", exchange="SH")

    # 2. 801010.SI Shenwan index vs third-party theme IDs MUST NEVER collide
    sw = SymbolNormalizer.normalize("801010.SI")
    theme = SymbolNormalizer.normalize_theme("shortline_feed", "801010", name="AI算力")
    assert isinstance(theme, ThemeSymbol)
    assert sw.key == ("801010", "SI")
    assert theme.key == ("shortline_feed", "801010")
    assert theme.namespaced_id == "shortline_feed:801010"
    assert sw.key != theme.key

    # Ambiguous plain 801010 without exchange='SI' MUST raise
    with pytest.raises(ValueError, match="ambiguous"):
        SymbolNormalizer.normalize("801010")
    with pytest.raises(ValueError):
        SymbolNormalizer.normalize("801010", asset_type="sector")

    # Third-party source MUST NOT emit into Shenwan SI namespace
    with pytest.raises(ValueError, match="third-party"):
        SymbolNormalizer.normalize("801010.SI", source="shortline_feed")
    with pytest.raises(ValueError, match="third-party"):
        SymbolNormalizer.normalize(sw, source="shortline_feed")

    # Reserved exchange/SW names MUST NOT be used as third-party theme source
    for reserved in ("si", "SI", "sw", "shenwan", "sh", "sz", "csi"):
        with pytest.raises(ValueError, match="reserved"):
            SymbolNormalizer.normalize_theme(reserved, "801010")

    # Theme IDs must not carry exchange suffixes
    with pytest.raises(ValueError):
        SymbolNormalizer.normalize_theme("shortline_feed", "801010.SI")


def test_cross_source_formatters_and_invalid_inputs() -> None:
    assert SymbolNormalizer.to_tushare("sz.000001") == "000001.SZ"
    assert SymbolNormalizer.to_baostock("000001.SZ") == "sz.000001"
    assert SymbolNormalizer.to_baostock("000001.SH") == "sh.000001"
    assert SymbolNormalizer.to_baostock("920000.BJ") == "bj.920000"
    assert SymbolNormalizer.to_eastmoney("000001.SZ") == "0.000001"
    assert SymbolNormalizer.to_eastmoney("000001.SH") == "1.000001"
    assert SymbolNormalizer.to_eastmoney("920000.BJ") == "0.920000"
    assert SymbolNormalizer.to_tdx("000001.SZ") == (0, "000001")
    assert SymbolNormalizer.to_tdx("000001.SH") == (1, "000001")
    assert SymbolNormalizer.to_tdx("920000.BJ") == (2, "920000")
    assert SymbolNormalizer.to_tradingview("600519.SH") == "SSE:600519"
    assert SymbolNormalizer.to_tradingview("000001.SZ") == "SZSE:000001"
    assert SymbolNormalizer.to_tradingview("920000.BJ") == "BSE:920000"

    # CSI / SI unsupported by BaoStock / Eastmoney / TDX
    for fn in (SymbolNormalizer.to_baostock, SymbolNormalizer.to_eastmoney, SymbolNormalizer.to_tdx):
        with pytest.raises(ValueError):
            fn("930901.CSI")
        with pytest.raises(ValueError):
            fn("801010.SI")

    # Malformed inputs
    for bad in ("", "   ", "ABC", "12345", "1234567", "000001.XX"):
        with pytest.raises(ValueError):
            SymbolNormalizer.normalize(bad)
    with pytest.raises(ValueError):
        SymbolNormalizer.normalize((True, "000001"))  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        SymbolNormalizer.normalize(123456)  # type: ignore[arg-type]
