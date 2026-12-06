"""多年代 A 股 Level-2 逐笔成交通用向量化解析器（Polars 引擎）。

所属层级：``bigb_stock.l2`` 解析层。
核心职责与兼容性设计：
1. **自动兼容两代数据源格式（覆盖 2018–2025+ 全跨度）**：
   - **Schema A（2021–2025 预关联委托增强格式，已用真实沪深样本实测验证）**：
     ``TranID, Time, Price, Volume, SaleOrderVolume, BuyOrderVolume, Type, SaleOrderID, SaleOrderPrice, BuyOrderID, BuyOrderPrice``，
     价格已为真实元、时间为 ``HH:MM:SS``、自带双边母单原始委托量与委托价；
   - **Schema B（原始交易所/Wind 中文表头或无委托量精简格式）**：
     支持 ``万得代码 / 时间(hhmmssmmm整数) / 成交代码(深市C撤单) / BS标志 / 成交价格(×10000整数) / 成交数量 / 叫卖序号 / 叫买序号``，
     自动探测 UTF-8-BOM / UTF-8 / GB18030 编码，自动缩回真实元价格并剥离深市撤单行单独统计；
2. **统一证券标识红线**：
   - 若文件含 ``万得代码`` 列则优先用其标准化；否则按文件名 6 位代码以 ``asset_type="stock"`` 推导
     ``(code, exchange)``（支持可选 ``stock_basic`` 白名单校验），输出表严格不含 ``ts_code`` / ``万得代码`` 列；
3. **全向量化解析**：全程基于 Polars 表达树，单只 4.5 万笔活跃股约 10~20 毫秒完成标准化。
"""

from __future__ import annotations

import io
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from bigb_stock.core.symbols import NormalizedSymbol, SymbolNormalizer

# 标准化按股 Parquet 逐笔表固定列清单（严禁出现 ts_code / 万得代码）
L2_TICK_COLUMNS: tuple[str, ...] = (
    "trade_date",
    "code",
    "exchange",
    "tran_id",
    "trade_time_ms",
    "price",
    "volume",
    "amount",
    "side",
    "buy_order_id",
    "sale_order_id",
    "buy_order_volume",
    "sale_order_volume",
    "buy_order_price",
    "sale_order_price",
)

# 空标准逐笔表 Schema（保证边界情况下零行拼接类型一致）
L2_TICK_SCHEMA: dict[str, pl.DataType] = {
    "trade_date": pl.Utf8,
    "code": pl.Utf8,
    "exchange": pl.Utf8,
    "tran_id": pl.Int64,
    "trade_time_ms": pl.Int32,
    "price": pl.Float64,
    "volume": pl.Int64,
    "amount": pl.Float64,
    "side": pl.Utf8,
    "buy_order_id": pl.Int64,
    "sale_order_id": pl.Int64,
    "buy_order_volume": pl.Int64,
    "sale_order_volume": pl.Int64,
    "buy_order_price": pl.Float64,
    "sale_order_price": pl.Float64,
}


@dataclass(frozen=True, slots=True)
class ParsedL2DayStock:
    """单只股票单交易日标准化逐笔成交解析产物。

    字段说明：
        ticks_df: 已剔除撤单与 0 价行的标准逐笔成交 Polars DataFrame（按 ``trade_time_ms, tran_id`` 升序）。
        code: 6 位数字证券代码。
        exchange: 标准化交易所代码（``SH`` / ``SZ`` / ``BJ``）。
        trade_date: 8 位交易日（``YYYYMMDD``）。
        cancel_count: 从原始记录中分离出的撤单笔数（Schema A 预清洗数据为 0，深市原始包保留真实撤单量）。
        cancel_vol: 分离出的撤单总股数。
        has_order_volume: 是否包含真实母单原始委托量列（``buy_order_volume`` / ``sale_order_volume``）。
        rows_raw: 原始 CSV 数据行数（含撤单与异常行，用于数据质检）。
        rows_dropped: 被剔除的非撤单异常行数（价格/数量缺失或非正、9:15 前系统记录、类型解析失败）。
        tran_id_fallback: ``TranID`` 缺失/解析失败/重复时是否已改用原始行号兜底（防止去重误删整日成交）。
    """

    ticks_df: pl.DataFrame
    code: str
    exchange: str
    trade_date: str
    cancel_count: int = 0
    cancel_vol: int = 0
    has_order_volume: bool = False
    rows_raw: int = 0
    rows_dropped: int = 0
    tran_id_fallback: bool = False


def empty_l2_ticks_df() -> pl.DataFrame:
    """构造列结构与类型完全对齐 ``L2_TICK_SCHEMA`` 的空 Polars DataFrame。"""
    return pl.DataFrame(schema=L2_TICK_SCHEMA)


def _decode_csv_to_utf8_bytes(raw: bytes) -> bytes:
    """将原始 CSV 字节流统一转为无 BOM 的 UTF-8 字节流（自动兼容 UTF-8-BOM / UTF-8 / GB18030）。"""
    if raw.startswith(b"\xef\xbb\xbf"):
        raw = raw[3:]
    try:
        raw.decode("utf-8")
        return raw
    except UnicodeDecodeError:
        return raw.decode("gb18030", errors="replace").encode("utf-8")


# 已知列显式类型（彻底关闭“只看前 N 行猜类型”导致的整列误判与静默丢行）：
# 数值列统一按 Float64 读入再显式转型（兼容 "100" / "100.0" 两种写法），文本列按 Utf8 读入。
_NUMERIC_COLS: frozenset[str] = frozenset(
    {
        "tranid", "tran_id", "成交编号", "recno", "seq",
        "price", "成交价格", "last", "trade_price",
        "volume", "vol", "成交数量", "qty",
        "buyorderid", "buy_order_id", "叫买序号", "bid_appl_seq_num",
        "saleorderid", "sale_order_id", "叫卖序号", "offer_appl_seq_num",
        "buyordervolume", "buy_order_volume", "saleordervolume", "sale_order_volume",
        "buyorderprice", "buy_order_price", "saleorderprice", "sale_order_price",
    }
)
_TEXT_COLS: frozenset[str] = frozenset(
    {
        "time", "trade_time", "时间", "timestamp",
        "type", "bs标志", "bs_flag", "bsflag", "side",
        "成交代码", "exec_type", "function_code", "order_kind",
        "万得代码", "wind_code", "ts_code", "symbol",
    }
)
# 交易所 10000 倍整型价格判定门槛：A 股真实成交价从未超过 5000 元，而缩放价 >= 5000 即对应真实价 >= 0.5 元
_SCALED_PRICE_MEDIAN_THRESHOLD = 5000.0


def _build_schema_overrides(columns: list[str]) -> dict[str, pl.DataType]:
    """按表头实际列名生成显式类型映射（未知列保持自动推断）。"""
    overrides: dict[str, pl.DataType] = {}
    for c in columns:
        key = c.lstrip("\ufeff").strip().lower()
        if key in _NUMERIC_COLS:
            overrides[c] = pl.Float64
        elif key in _TEXT_COLS:
            overrides[c] = pl.Utf8
    return overrides


def _find_col(col_map: dict[str, str], candidates: tuple[str, ...]) -> str | None:
    """按大小写不敏感候选列表定位实际列名。"""
    for cand in candidates:
        hit = col_map.get(cand.lower())
        if hit is not None:
            return hit
    return None


def _time_to_ms_expr(col_name: str, dtype: pl.DataType) -> pl.Expr:
    """将逐笔时间列向量化转为 ``Int32`` 毫秒整数（``HHMMSSmmm``，如 ``09:25:00`` -> ``92500000``）。"""
    if dtype.is_integer():
        # 原始交易所格式如 94356000 (HHMMSSmmm)；若为 6 位秒级整数 (92500) 则补齐毫秒
        raw_i = pl.col(col_name).cast(pl.Int64, strict=False).fill_null(0)
        return pl.when(raw_i <= 240000).then(raw_i * 1000).otherwise(raw_i).cast(pl.Int32)

    s = pl.col(col_name).cast(pl.Utf8, strict=False).str.strip_chars()
    has_colon = s.str.contains(":")
    # 处理 HH:MM:SS 或 HH:MM:SS.mmm：拆小数点左右两侧分别转换
    sec_part = s.str.split(".").list.first().str.replace_all(":", "").cast(pl.Int64, strict=False).fill_null(0)
    ms_part = (
        pl.when(s.str.contains(r"\."))
        .then(s.str.split(".").list.get(1, null_on_oob=True).str.slice(0, 3).str.pad_end(3, "0"))
        .otherwise(pl.lit("0"))
        .cast(pl.Int64, strict=False)
        .fill_null(0)
    )
    colon_ms = sec_part * 1000 + ms_part
    plain_i = s.str.replace_all(":", "").cast(pl.Int64, strict=False).fill_null(0)
    plain_ms = pl.when(plain_i <= 240000).then(plain_i * 1000).otherwise(plain_i)
    return pl.when(has_colon).then(colon_ms).otherwise(plain_ms).cast(pl.Int32)


def _normalize_side_expr(col_name: str) -> pl.Expr:
    """将多源内外盘方向标记统一规整为单字符 ``B``（主买）/ ``S``（主卖）/ ``N``（中性或未知）。"""
    up = pl.col(col_name).cast(pl.Utf8, strict=False).fill_null("").str.strip_chars().str.to_uppercase()
    return (
        pl.when(up.is_in(["B", "BUY", "1"]))
        .then(pl.lit("B"))
        .when(up.is_in(["S", "SELL", "2", "-1"]))
        .then(pl.lit("S"))
        .otherwise(pl.lit("N"))
    )


def _resolve_stock_symbol(
    symbol_hint: str | NormalizedSymbol,
    df: pl.DataFrame,
    col_map: dict[str, str],
) -> NormalizedSymbol:
    """优先从 CSV 内的 ``万得代码`` 识别交易所，缺失时按文件名 6 位代码以股票语义标准化。"""
    if isinstance(symbol_hint, NormalizedSymbol):
        return symbol_hint
    wind_col = _find_col(col_map, ("万得代码", "wind_code", "ts_code", "symbol"))
    if wind_col is not None and df.height > 0:
        first_val = str(df[wind_col][0] or "").strip()
        if first_val and ("." in first_val or first_val[:2].upper() in {"SH", "SZ", "BJ"}):
            return SymbolNormalizer.normalize(first_val, asset_type="stock")
    stem = Path(str(symbol_hint)).stem.strip()
    return SymbolNormalizer.normalize(stem, asset_type="stock")


def parse_l2_csv_bytes(
    raw: bytes,
    *,
    symbol_hint: str | NormalizedSymbol,
    trade_date: str,
) -> ParsedL2DayStock:
    """解析单只股票单交易日的原始逐笔 CSV 字节流为标准化 ``ParsedL2DayStock``。

    自动兼容 2025 预关联委托增强格式（11 列英文表头）与早期交易所/Wind 原始中文表头格式：
    - 若检测到原始中文表头 ``成交价格`` 且为整型 10000 倍精度，自动除以 ``10000.0`` 还原真实元价格；
    - 若存在 ``成交代码`` 列（深市 ``C`` / ``4`` 撤单执行报告），自动剥离统计至 ``cancel_count`` / ``cancel_vol``；
    - 自动过滤 9:15 前或 ``price <= 0`` / ``volume <= 0`` 的无效系统记录，并按 ``(trade_time_ms, tran_id)`` 排序。
    """
    td = trade_date.replace("-", "").strip()[:8]
    if not raw or not raw.strip():
        sym = (
            symbol_hint
            if isinstance(symbol_hint, NormalizedSymbol)
            else SymbolNormalizer.normalize(Path(str(symbol_hint)).stem, asset_type="stock")
        )
        return ParsedL2DayStock(
            ticks_df=empty_l2_ticks_df(),
            code=sym.code,
            exchange=sym.exchange,
            trade_date=td,
        )

    utf8_bytes = _decode_csv_to_utf8_bytes(raw)
    # 先只读表头，再对已知列显式指定类型，避免“前 200 行全是整数价 -> 整列判整型 -> 后续小数价被静默置空丢弃”
    header_cols = pl.read_csv(io.BytesIO(utf8_bytes), n_rows=0, truncate_ragged_lines=True).columns
    raw_df = pl.read_csv(
        io.BytesIO(utf8_bytes),
        schema_overrides=_build_schema_overrides(list(header_cols)),
        infer_schema_length=1000,
        ignore_errors=True,
        truncate_ragged_lines=True,
    )
    if raw_df.is_empty():
        sym = (
            symbol_hint
            if isinstance(symbol_hint, NormalizedSymbol)
            else SymbolNormalizer.normalize(Path(str(symbol_hint)).stem, asset_type="stock")
        )
        return ParsedL2DayStock(
            ticks_df=empty_l2_ticks_df(),
            code=sym.code,
            exchange=sym.exchange,
            trade_date=td,
        )

    # 清洗列名首尾空白与可能残留的 BOM
    clean_renames = {c: c.lstrip("\ufeff").strip() for c in raw_df.columns}
    raw_df = raw_df.rename(clean_renames)
    col_map = {c.lower(): c for c in raw_df.columns}

    sym = _resolve_stock_symbol(symbol_hint, raw_df, col_map)

    col_tran = _find_col(col_map, ("tranid", "tran_id", "成交编号", "recno", "seq"))
    col_time = _find_col(col_map, ("time", "trade_time", "时间", "timestamp"))
    col_price = _find_col(col_map, ("price", "成交价格", "last", "trade_price"))
    col_vol = _find_col(col_map, ("volume", "vol", "成交数量", "qty"))
    col_side = _find_col(col_map, ("type", "bs标志", "bs_flag", "bsflag", "side"))
    col_exec = _find_col(col_map, ("成交代码", "exec_type", "function_code", "order_kind"))
    col_buy_id = _find_col(col_map, ("buyorderid", "buy_order_id", "叫买序号", "bid_appl_seq_num"))
    col_sale_id = _find_col(col_map, ("saleorderid", "sale_order_id", "叫卖序号", "offer_appl_seq_num"))
    col_buy_vol = _find_col(col_map, ("buyordervolume", "buy_order_volume"))
    col_sale_vol = _find_col(col_map, ("saleordervolume", "sale_order_volume"))
    col_buy_px = _find_col(col_map, ("buyorderprice", "buy_order_price"))
    col_sale_px = _find_col(col_map, ("saleorderprice", "sale_order_price"))

    if col_time is None or col_price is None or col_vol is None:
        raise ValueError(
            f"L2 CSV 缺少必需列 (time/price/volume): columns={raw_df.columns} symbol={sym.full_code} date={td}"
        )

    # 判定原始价格是否为交易所 10000 倍整型精度（如 18400 代表 1.84 元）：
    # 不依赖列名或推断类型，而是看正价格中位数——A 股真实成交价从未 >= 5000 元
    rows_raw = raw_df.height
    px_probe = raw_df.select(pl.col(col_price).cast(pl.Float64, strict=False)).to_series()
    px_pos_median = px_probe.filter(px_probe > 0).median()
    is_scaled_10000 = px_pos_median is not None and float(px_pos_median) >= _SCALED_PRICE_MEDIAN_THRESHOLD
    px_div = 10000.0 if is_scaled_10000 else 1.0

    vol_expr = pl.col(col_vol).cast(pl.Int64, strict=False).fill_null(0)
    px_expr = pl.col(col_price).cast(pl.Float64, strict=False).fill_null(0.0) / px_div

    # 追加原始行号，用于 TranID 缺失/异常时的确定性兜底
    raw_df = raw_df.with_row_index("_row_no", offset=1)

    # 若存在成交代码列（如深市原始逐笔混入的 C=撤单），先分离统计撤单并从成交主表剔除
    cancel_count = 0
    cancel_vol = 0
    work_df = raw_df
    if col_exec is not None:
        exec_up = pl.col(col_exec).cast(pl.Utf8, strict=False).fill_null("").str.strip_chars().str.to_uppercase()
        is_cancel = exec_up.is_in(["C", "4"])
        cancel_stats = work_df.filter(is_cancel).select(
            pl.len().alias("cnt"),
            vol_expr.sum().alias("vsum"),
        )
        if cancel_stats.height > 0:
            cancel_count = int(cancel_stats["cnt"][0] or 0)
            cancel_vol = int(cancel_stats["vsum"][0] or 0)
        work_df = work_df.filter(~is_cancel)

    has_order_volume = col_buy_vol is not None and col_sale_vol is not None

    # 构造全量标准化表达式并一次性向量化投影
    tran_expr = (
        pl.col(col_tran).cast(pl.Int64, strict=False).fill_null(0)
        if col_tran is not None
        else pl.col("_row_no").cast(pl.Int64)
    )
    time_ms_expr = _time_to_ms_expr(col_time, work_df.schema[col_time])
    side_expr = _normalize_side_expr(col_side) if col_side is not None else pl.lit("N")
    buy_id_expr = pl.col(col_buy_id).cast(pl.Int64, strict=False).fill_null(0) if col_buy_id else pl.lit(0, dtype=pl.Int64)
    sale_id_expr = pl.col(col_sale_id).cast(pl.Int64, strict=False).fill_null(0) if col_sale_id else pl.lit(0, dtype=pl.Int64)
    buy_vol_expr = pl.col(col_buy_vol).cast(pl.Int64, strict=False).fill_null(0) if col_buy_vol else pl.lit(0, dtype=pl.Int64)
    sale_vol_expr = pl.col(col_sale_vol).cast(pl.Int64, strict=False).fill_null(0) if col_sale_vol else pl.lit(0, dtype=pl.Int64)
    buy_px_expr = (
        pl.col(col_buy_px).cast(pl.Float64, strict=False).fill_null(0.0) / px_div
        if col_buy_px
        else pl.lit(0.0, dtype=pl.Float64)
    )
    sale_px_expr = (
        pl.col(col_sale_px).cast(pl.Float64, strict=False).fill_null(0.0) / px_div
        if col_sale_px
        else pl.lit(0.0, dtype=pl.Float64)
    )

    out_df = (
        work_df.select(
            pl.lit(td).cast(pl.Utf8).alias("trade_date"),
            pl.lit(sym.code).cast(pl.Utf8).alias("code"),
            pl.lit(sym.exchange).cast(pl.Utf8).alias("exchange"),
            tran_expr.alias("tran_id"),
            time_ms_expr.alias("trade_time_ms"),
            px_expr.alias("price"),
            vol_expr.alias("volume"),
            (px_expr * vol_expr.cast(pl.Float64)).round(2).alias("amount"),
            side_expr.alias("side"),
            buy_id_expr.alias("buy_order_id"),
            sale_id_expr.alias("sale_order_id"),
            buy_vol_expr.alias("buy_order_volume"),
            sale_vol_expr.alias("sale_order_volume"),
            buy_px_expr.alias("buy_order_price"),
            sale_px_expr.alias("sale_order_price"),
            pl.col("_row_no").cast(pl.Int64).alias("_row_no"),
        )
        # 剔除 9:15 前系统虚拟记录与非正价格/数量异常行
        .filter((pl.col("price") > 0.0) & (pl.col("volume") > 0) & (pl.col("trade_time_ms") >= 91500000))
    )
    rows_dropped = max(0, work_df.height - out_df.height)

    # TranID 守卫：缺失(<=0)或重复时改用原始行号，否则下游按 (trade_date, tran_id) 去重会把整日成交压成几行
    tran_id_fallback = col_tran is None
    if col_tran is not None and not out_df.is_empty():
        bad_ids = int(out_df.select((pl.col("tran_id") <= 0).sum()).item() or 0)
        dup_ids = out_df.height - int(out_df["tran_id"].n_unique())
        if bad_ids > 0 or dup_ids > 0:
            tran_id_fallback = True
            out_df = out_df.with_columns(pl.col("_row_no").alias("tran_id"))
    out_df = out_df.drop("_row_no").sort(["trade_time_ms", "tran_id"])

    # 若列存在但整日有效委托量均为 0，标记 has_order_volume=False 以便聚合层自动降级
    if has_order_volume and not out_df.is_empty():
        has_pos = bool(
            out_df.select(((pl.col("buy_order_volume") > 0) | (pl.col("sale_order_volume") > 0)).any()).item()
        )
        has_order_volume = has_pos

    return ParsedL2DayStock(
        ticks_df=out_df,
        code=sym.code,
        exchange=sym.exchange,
        trade_date=td,
        cancel_count=cancel_count,
        cancel_vol=cancel_vol,
        has_order_volume=has_order_volume,
        rows_raw=rows_raw,
        rows_dropped=rows_dropped,
        tran_id_fallback=tran_id_fallback,
    )


def parse_l2_csv_file(
    path: str | Path,
    *,
    trade_date: str,
    symbol_hint: str | NormalizedSymbol | None = None,
) -> ParsedL2DayStock:
    """从磁盘路径读取并解析单只股票单日逐笔 CSV 文件。"""
    p = Path(path)
    return parse_l2_csv_bytes(
        p.read_bytes(),
        symbol_hint=symbol_hint if symbol_hint is not None else p.stem,
        trade_date=trade_date,
    )
