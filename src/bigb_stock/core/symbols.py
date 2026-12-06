"""统一证券标识体系与多数据源编码双向标准化网关。

所属层级：
    Core 基础设施层（全系统证券主键规范与多源适配的唯一真源）。

核心架构红线：
    1. **联合主键 ``(code, exchange)``**：系统内部（含 Parquet 行情湖、DuckDB 查询、PostgreSQL 业务表）
       一律以 ``(code, exchange)``（交易所取值 ``SH`` / ``SZ`` / ``BJ`` / ``CSI`` / ``SI``）作为联合主键，
       辅以 ``asset_type`` 与 ``board``。这样 ``000001.SZ``（平安银行股票）与 ``000001.SH``（上证综指）
       永不碰撞，存储层零 ``ts_code`` 依赖；
    2. **严格歧义拦截**：当输入为纯 6 位代码且未提供 ``exchange`` 或 ``asset_type`` 提示时，
       对存在跨资产冲突的号段（如 ``000xxx`` 同时涵盖深市主板股票与上证指数；``801xxx`` / ``85xxxx``
       同时涵盖申万行业指数与第三方题材编码）强制抛出 ``ValueError``，杜绝静默误判；
    3. **第三方题材命名空间物理隔离**：东方财富/同花顺等第三方概念题材必须使用
       ``ThemeSymbol(source, theme_id)`` 建模，禁止任何非申万来源写入 ``.SI`` 命名空间。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

# 合法交易所/指数发布机构代码：上交所、深交所、北交所、中证指数、申万行业指数
Exchange = Literal["SH", "SZ", "BJ", "CSI", "SI"]
# 统一资产大类：股票、宽基/主题指数、场内 ETF、申万行业板块
AssetType = Literal["stock", "index", "etf", "sector"]
# 股票交易板块：主板、创业板、科创板、北交所（非股票或 B 股为 None）
BoardType = Literal["main", "chinext", "star", "bse"]

_VALID_EXCHANGES: frozenset[str] = frozenset({"SH", "SZ", "BJ", "CSI", "SI"})
# 多数据源交易所别称归一化映射（含 ISO 10383 MIC 码 XSHG/XSHE 与 TradingView 前缀 SSE/SZSE/BSE）
_EXCHANGE_ALIASES: dict[str, Exchange] = {
    "SH": "SH",
    "SSE": "SH",
    "XSHG": "SH",
    "SZ": "SZ",
    "SZSE": "SZ",
    "XSHE": "SZ",
    "BJ": "BJ",
    "BSE": "BJ",
    "CSI": "CSI",
    "SI": "SI",
}
# 允许使用申万 .SI 命名空间的官方/受信任来源集合
_SHENWAN_SOURCES: frozenset[str] = frozenset({"", "tushare", "sw", "shenwan"})
# 保留给交易所与申万的来源名，禁止第三方题材占用
_RESERVED_THEME_SOURCES: frozenset[str] = frozenset(
    {"sh", "sz", "bj", "csi", "si", "sse", "szse", "bse", "sw", "shenwan"}
)

# 中国 A 股及场内 ETF 官方号段前缀常量（覆盖 2024+ 北交所新 920 号段）
_BSE_STOCK_PREFIXES: tuple[str, ...] = ("43", "83", "87", "88", "92")
_SH_ETF_PREFIXES: tuple[str, ...] = ("51", "56", "58")
_SH_MAIN_PREFIXES: tuple[str, ...] = ("60",)
_SH_STAR_PREFIXES: tuple[str, ...] = ("68",)
_SZ_MAIN_PREFIXES: tuple[str, ...] = ("00",)
_SZ_CHINEXT_PREFIXES: tuple[str, ...] = ("30",)

# 四类受支持输入字符串格式的正则匹配模式：
# 1) 后缀式：000001.SZ / 600519.SSE / 000001.XSHG
_SUFFIX_RE = re.compile(r"^(\d{6})\.(SH|SZ|BJ|CSI|SI|SSE|SZSE|BSE|XSHG|XSHE)$", re.IGNORECASE)
# 2) 前缀式：sz.000001（BaoStock）/ SZ000001 / SSE:600519（TradingView）/ sh-600519
_PREFIX_RE = re.compile(r"^(SH|SZ|BJ|CSI|SI|SSE|SZSE|BSE)[.\-_:]?(\d{6})$", re.IGNORECASE)
# 3) 东方财富数字市场前缀式：0.000001 / 1.600519 / 2.920001
_EM_RE = re.compile(r"^(0|1|2)\.(\d{6})$")
# 4) 纯 6 位数字代码（需结合无歧义号段或显式提示解析）
_PLAIN_RE = re.compile(r"^(\d{6})$")


@dataclass(frozen=True, slots=True)
class NormalizedSymbol:
    """跨全数据源的统一证券身份值对象（不可变）。

    核心联合主键始终为 ``(code, exchange)``，确保 ``000001.SZ``（平安银行）
    与 ``000001.SH``（上证指数）在行情湖与数据库 Join 时绝不重号碰撞。

    Attributes:
        code: 6 位数字证券代码。
        exchange: 标准化交易所/发布方标识（``SH`` / ``SZ`` / ``BJ`` / ``CSI`` / ``SI``）。
        asset_type: 资产大类（``stock`` / ``index`` / ``etf`` / ``sector``）。
        board: 股票所属板块（``main`` / ``chinext`` / ``star`` / ``bse``），非股票及 B 股为 ``None``。
        full_code: 展示与外接适配全码 ``"{code}.{exchange}"``（构造时自动补齐并校验一致性）。
    """

    code: str
    exchange: Exchange
    asset_type: AssetType
    board: BoardType | None = None
    full_code: str = ""

    def __post_init__(self) -> None:
        """校验 6 位数字码、合法交易所、``full_code`` 一致性及非股票 ``board`` 必须为空。"""
        if not (len(self.code) == 6 and self.code.isdigit()):
            raise ValueError(f"code must be a 6-digit string, got {self.code!r}")
        if self.exchange not in _VALID_EXCHANGES:
            raise ValueError(f"unsupported exchange: {self.exchange!r}")
        expected_full = f"{self.code}.{self.exchange}"
        if not self.full_code:
            object.__setattr__(self, "full_code", expected_full)
        elif self.full_code != expected_full:
            raise ValueError(
                f"full_code {self.full_code!r} inconsistent with {expected_full!r}"
            )
        if self.asset_type != "stock" and self.board is not None:
            raise ValueError(
                f"board must be None for asset_type={self.asset_type!r}, got {self.board!r}"
            )

    @property
    def key(self) -> tuple[str, Exchange]:
        """返回核心联合主键 ``(code, exchange)``，用于字典索引与关系表关联。"""
        return (self.code, self.exchange)


@dataclass(frozen=True, slots=True)
class ThemeSymbol:
    """隔离命名空间的第三方题材/概念板块标识符（不可变）。

    联合主键为 ``(source, theme_id)``，从机制上保证第三方题材代码（例如 ``801xxx``）
    永不与申万官方行业指数（``801xxx.SI``）混表或冲突。

    Attributes:
        source: 第三方题材来源标识（自动转小写，如 ``eastmoney`` / ``ths`` / ``cls``）。
        theme_id: 来源内部题材编号（禁止包含 ``.`` 交易所后缀）。
        name: 题材中文名称（可选）。
    """

    source: str
    theme_id: str
    name: str = ""

    def __post_init__(self) -> None:
        """校验来源非空、非交易所/申万保留字，且 ``theme_id`` 不含交易所点号后缀。"""
        src = self.source.strip().lower()
        tid = self.theme_id.strip()
        if not src:
            raise ValueError("theme source must not be empty")
        if src in _RESERVED_THEME_SOURCES:
            raise ValueError(
                f"theme source {self.source!r} is reserved for exchange/Shenwan namespaces"
            )
        if not tid:
            raise ValueError("theme_id must not be empty")
        if "." in tid:
            raise ValueError(
                f"theme_id must not contain exchange suffix (got {self.theme_id!r}); "
                "use SymbolNormalizer.normalize() for Shenwan .SI indices"
            )
        object.__setattr__(self, "source", src)
        object.__setattr__(self, "theme_id", tid)

    @property
    def key(self) -> tuple[str, str]:
        """返回第三方题材联合主键 ``(source, theme_id)``。"""
        return (self.source, self.theme_id)

    @property
    def namespaced_id(self) -> str:
        """返回带命名空间前缀的全局唯一展示串 ``"{source}:{theme_id}"``。"""
        return f"{self.source}:{self.theme_id}"


def _canon_exchange(raw_exchange: str | None) -> Exchange | None:
    """将交易所别称归一化为五种标准 ``Exchange`` 值之一；空输入返回 ``None``。"""
    if raw_exchange is None:
        return None
    cleaned = raw_exchange.strip().upper()
    if not cleaned:
        return None
    mapped = _EXCHANGE_ALIASES.get(cleaned)
    if mapped is None:
        raise ValueError(f"unsupported exchange: {raw_exchange!r}")
    return mapped


def _infer_type_and_board(
    code: str,
    exchange: Exchange,
    asset_type_hint: AssetType | None = None,
) -> tuple[AssetType, BoardType | None]:
    """根据 ``(code, exchange)`` 号段规则推断资产类型与股票板块，并校验与 ``asset_type_hint`` 无冲突。

    号段规则摘要：
        - ``CSI``：中证指数（``index``）；``SI``：申万行业指数（默认 ``sector``，允许提示 ``index``）；
        - ``SH``：``000`` 指数、``51/56/58`` ETF、``68`` 科创板、``60`` 沪市主板、``900`` 沪市 B 股；
        - ``SZ``：``399`` 指数、``159`` ETF、``30`` 创业板、``00`` 深市主板、``200`` 深市 B 股；
        - ``BJ``：``899`` 北证指数、``43/83/87/88/92`` 北交所股票。
    """
    if exchange == "CSI":
        if asset_type_hint not in (None, "index"):
            raise ValueError(f"{code}.CSI is a CSI index, incompatible with asset_type={asset_type_hint!r}")
        return "index", None

    if exchange == "SI":
        if asset_type_hint not in (None, "sector", "index"):
            raise ValueError(f"{code}.SI is a Shenwan sector index, incompatible with asset_type={asset_type_hint!r}")
        resolved: AssetType = "index" if asset_type_hint == "index" else "sector"
        return resolved, None

    if exchange == "SH":
        if code.startswith("000"):
            if asset_type_hint not in (None, "index"):
                raise ValueError(
                    f"{code}.SH is a Shanghai index, incompatible with asset_type={asset_type_hint!r}"
                )
            return "index", None
        if code.startswith(_SH_ETF_PREFIXES):
            if asset_type_hint not in (None, "etf"):
                raise ValueError(
                    f"{code}.SH is a Shanghai ETF, incompatible with asset_type={asset_type_hint!r}"
                )
            return "etf", None
        if code.startswith(_SH_STAR_PREFIXES):
            if asset_type_hint not in (None, "stock"):
                raise ValueError(
                    f"{code}.SH is a STAR stock, incompatible with asset_type={asset_type_hint!r}"
                )
            return "stock", "star"
        if code.startswith(_SH_MAIN_PREFIXES):
            if asset_type_hint not in (None, "stock"):
                raise ValueError(
                    f"{code}.SH is a Shanghai main-board stock, incompatible with asset_type={asset_type_hint!r}"
                )
            return "stock", "main"
        if code.startswith("900"):
            if asset_type_hint not in (None, "stock"):
                raise ValueError(
                    f"{code}.SH is a Shanghai B-share stock, incompatible with asset_type={asset_type_hint!r}"
                )
            return "stock", None
        if asset_type_hint == "index":
            return "index", None
        if asset_type_hint == "etf" and code.startswith("5"):
            return "etf", None
        raise ValueError(f"cannot classify Shanghai symbol {code}.SH")

    if exchange == "SZ":
        if code.startswith("399"):
            if asset_type_hint not in (None, "index"):
                raise ValueError(
                    f"{code}.SZ is a Shenzhen index, incompatible with asset_type={asset_type_hint!r}"
                )
            return "index", None
        if code.startswith("159"):
            if asset_type_hint not in (None, "etf"):
                raise ValueError(
                    f"{code}.SZ is a Shenzhen ETF, incompatible with asset_type={asset_type_hint!r}"
                )
            return "etf", None
        if code.startswith(_SZ_CHINEXT_PREFIXES):
            if asset_type_hint not in (None, "stock"):
                raise ValueError(
                    f"{code}.SZ is a ChiNext stock, incompatible with asset_type={asset_type_hint!r}"
                )
            return "stock", "chinext"
        if code.startswith(_SZ_MAIN_PREFIXES):
            if asset_type_hint not in (None, "stock"):
                raise ValueError(
                    f"{code}.SZ is a Shenzhen main-board stock, incompatible with asset_type={asset_type_hint!r}"
                )
            return "stock", "main"
        if code.startswith("200"):
            if asset_type_hint not in (None, "stock"):
                raise ValueError(
                    f"{code}.SZ is a Shenzhen B-share stock, incompatible with asset_type={asset_type_hint!r}"
                )
            return "stock", None
        if asset_type_hint == "index":
            return "index", None
        if asset_type_hint == "etf" and code.startswith("15"):
            return "etf", None
        raise ValueError(f"cannot classify Shenzhen symbol {code}.SZ")

    if exchange == "BJ":
        if code.startswith("899"):
            if asset_type_hint not in (None, "index"):
                raise ValueError(
                    f"{code}.BJ is a BSE index, incompatible with asset_type={asset_type_hint!r}"
                )
            return "index", None
        if code.startswith(_BSE_STOCK_PREFIXES):
            if asset_type_hint not in (None, "stock"):
                raise ValueError(
                    f"{code}.BJ is a BSE stock, incompatible with asset_type={asset_type_hint!r}"
                )
            return "stock", "bse"
        raise ValueError(f"cannot classify Beijing symbol {code}.BJ")

    raise ValueError(f"unsupported exchange: {exchange!r}")


def _infer_exchange_from_plain(
    code: str,
    asset_type_hint: AssetType | None,
) -> Exchange:
    """从纯 6 位数字代码推断交易所；对跨资产重号家族严格报错而非猜测。

    防冲突策略：
        - 给定 ``asset_type_hint`` 时按该资产大类独有号段精确归属；
        - 未给定 ``asset_type_hint`` 时，对 ``000xxx``（深股 vs 上证指数）与 ``801xxx`` / ``85xxxx``
          （申万行业 vs 第三方题材）直接拒绝并提示调用方显式传参，消除隐式错误。
    """
    if asset_type_hint == "stock":
        if code.startswith((*_SH_MAIN_PREFIXES, *_SH_STAR_PREFIXES, "900")):
            return "SH"
        if code.startswith((*_SZ_MAIN_PREFIXES, *_SZ_CHINEXT_PREFIXES, "200")):
            return "SZ"
        if code.startswith(_BSE_STOCK_PREFIXES):
            return "BJ"
        raise ValueError(f"plain 6-digit code {code!r} is not a recognized CN A-share stock")

    if asset_type_hint == "index":
        if code.startswith("000"):
            return "SH"
        if code.startswith("399"):
            return "SZ"
        if code.startswith("899"):
            return "BJ"
        if code.startswith("93"):
            return "CSI"
        raise ValueError(
            f"cannot infer exchange for plain index code {code!r}; pass explicit exchange"
        )

    if asset_type_hint == "etf":
        if code.startswith(_SH_ETF_PREFIXES):
            return "SH"
        if code.startswith("159"):
            return "SZ"
        raise ValueError(f"plain 6-digit code {code!r} is not a recognized CN ETF")

    if asset_type_hint == "sector":
        raise ValueError(
            f"plain sector/theme code {code!r} requires explicit exchange='SI' (or '.SI' suffix) "
            "for Shenwan indices, or use normalize_theme(source, theme_id) for third-party themes"
        )

    # 无交易所且无资产类型提示：拦截已知跨资产重号前缀，严禁静默猜错交易所
    if code.startswith("000"):
        raise ValueError(
            f"ambiguous plain code {code!r} collides between SZ stock ({code}.SZ) and SH index "
            f"({code}.SH); pass asset_type='stock'|'index' or exchange='SZ'|'SH'"
        )
    if code.startswith(("801", "85")):
        raise ValueError(
            f"ambiguous plain code {code!r} collides between Shenwan industry index ({code}.SI) "
            "and third-party theme IDs; use '.SI' / exchange='SI' or normalize_theme(source, theme_id)"
        )
    if code.startswith((*_SH_MAIN_PREFIXES, *_SH_STAR_PREFIXES, "900")):
        return "SH"
    if code.startswith(("001", "002", "003", *_SZ_CHINEXT_PREFIXES, "200")):
        return "SZ"
    if code.startswith(_BSE_STOCK_PREFIXES):
        return "BJ"
    if code.startswith("399"):
        return "SZ"
    if code.startswith("899"):
        return "BJ"
    if code.startswith("93"):
        return "CSI"
    if code.startswith(_SH_ETF_PREFIXES):
        return "SH"
    if code.startswith("159"):
        return "SZ"
    raise ValueError(f"cannot infer exchange for plain 6-digit code: {code!r}")


def _resolve_numeric_market(
    mkt_num: int,
    code: str,
    asset_type_hint: AssetType | None,
) -> Exchange:
    """解析东方财富/通达信数字市场编码（``1=SH``、``2=BJ``、``0=SZ 或兼容北交所``）。

    东方财富与旧版通达信习惯将北交所归入市场码 ``0``，此处结合 ``899`` 与北交所股票前缀
    将其准确还原为 ``BJ``，确保联合主键不丢失北交所属性。
    """
    if mkt_num == 1:
        return "SH"
    if mkt_num == 2:
        return "BJ"
    if mkt_num == 0:
        if code.startswith("899") and asset_type_hint in (None, "index"):
            return "BJ"
        if code.startswith(_BSE_STOCK_PREFIXES) and asset_type_hint in (None, "stock"):
            return "BJ"
        return "SZ"
    raise ValueError(f"unsupported numeric market code: {mkt_num!r}")


class SymbolNormalizer:
    """bigb_stock 统一多数据源证券代码标准化与格式转换网关。

    支持的输入格式：
        - Tushare / 标准后缀式：``000001.SZ``、``000001.SH``、``930901.CSI``、``801010.SI``、``920001.BJ``；
        - BaoStock 点前缀式：``sz.000001``、``sh.000001``、``bj.920001``；
        - 通达信（TDX）二元组：``(0, '000001')``、``(1, '000001')``、``(2, '920001')``；
        - 东方财富数字市场前缀式：``0.000001``、``1.000001``、``1.600519``、``0.920001``；
        - 紧凑前缀 / TradingView 式：``SZ000001``、``SH000001``、``SSE:600519``、``SZSE:000001``；
        - 纯 6 位数字代码（对歧义号段要求显式传入 ``asset_type`` 或 ``exchange`` 提示）。
    """

    @classmethod
    def normalize(
        cls,
        raw: str | tuple[int, str] | NormalizedSymbol,
        *,
        asset_type: AssetType | None = None,
        exchange: str | None = None,
        source: str | None = None,
    ) -> NormalizedSymbol:
        """将任意受支持格式的证券标识解析为标准化 ``NormalizedSymbol``。

        同时执行三项安全校验：
            1. 显式传入的 ``exchange`` / ``asset_type`` 提示不得与编码自身语义冲突；
            2. 非申万受信任来源（``source``）严禁解析进 ``.SI`` 申万行业命名空间；
            3. 结合号段规则精准推导 ``asset_type`` 与 ``board``。

        Raises:
            ValueError: 格式无法识别、提示冲突、存在号段歧义或非法占用 ``.SI`` 命名空间时抛出。
            TypeError: 输入类型非 ``str`` / ``tuple`` / ``NormalizedSymbol`` 时抛出。
        """
        exch_hint = _canon_exchange(exchange)
        src_clean = (source or "").strip().lower()

        if isinstance(raw, NormalizedSymbol):
            if exch_hint is not None and exch_hint != raw.exchange:
                raise ValueError(
                    f"exchange hint {exch_hint!r} conflicts with symbol {raw.full_code!r}"
                )
            if asset_type is not None and asset_type != raw.asset_type:
                raise ValueError(
                    f"asset_type hint {asset_type!r} conflicts with symbol {raw.full_code!r} ({raw.asset_type})"
                )
            if raw.exchange == "SI" and src_clean not in _SHENWAN_SOURCES:
                raise ValueError(
                    f"third-party source {source!r} cannot emit Shenwan .SI code {raw.full_code!r}; "
                    "use normalize_theme(source, theme_id)"
                )
            return raw

        code: str
        resolved_exchange: Exchange

        if isinstance(raw, tuple):
            if len(raw) != 2:
                raise ValueError(f"TDX tuple must be (market_int, 6_digit_code), got {raw!r}")
            mkt_raw, digits_raw = raw
            if not isinstance(mkt_raw, int) or isinstance(mkt_raw, bool):
                raise ValueError(f"TDX market code must be int (0/1/2), got {mkt_raw!r}")
            digits = str(digits_raw).strip()
            if not _PLAIN_RE.match(digits):
                raise ValueError(f"TDX code must be 6 digits, got {digits_raw!r}")
            code = digits
            resolved_exchange = _resolve_numeric_market(mkt_raw, code, asset_type)
            if exch_hint is not None and exch_hint != resolved_exchange:
                raise ValueError(
                    f"exchange hint {exch_hint!r} conflicts with TDX tuple {raw!r} ({resolved_exchange})"
                )
        elif isinstance(raw, str):
            s = raw.strip()
            if not s:
                raise ValueError("symbol must not be empty")

            m_suffix = _SUFFIX_RE.match(s)
            m_prefix = _PREFIX_RE.match(s) if not m_suffix else None
            m_em = _EM_RE.match(s) if not (m_suffix or m_prefix) else None
            m_plain = _PLAIN_RE.match(s) if not (m_suffix or m_prefix or m_em) else None

            if m_suffix:
                code = m_suffix.group(1)
                resolved_exchange = _EXCHANGE_ALIASES[m_suffix.group(2).upper()]
                if exch_hint is not None and exch_hint != resolved_exchange:
                    raise ValueError(
                        f"exchange hint {exch_hint!r} conflicts with symbol {raw!r}"
                    )
            elif m_prefix:
                resolved_exchange = _EXCHANGE_ALIASES[m_prefix.group(1).upper()]
                code = m_prefix.group(2)
                if exch_hint is not None and exch_hint != resolved_exchange:
                    raise ValueError(
                        f"exchange hint {exch_hint!r} conflicts with symbol {raw!r}"
                    )
            elif m_em:
                mkt_num = int(m_em.group(1))
                code = m_em.group(2)
                resolved_exchange = _resolve_numeric_market(mkt_num, code, asset_type)
                if exch_hint is not None and exch_hint != resolved_exchange:
                    raise ValueError(
                        f"exchange hint {exch_hint!r} conflicts with Eastmoney symbol {raw!r}"
                    )
            elif m_plain:
                code = m_plain.group(1)
                if exch_hint is not None:
                    resolved_exchange = exch_hint
                else:
                    resolved_exchange = _infer_exchange_from_plain(code, asset_type)
            else:
                raise ValueError(f"unsupported symbol format: {raw!r}")
        else:
            raise TypeError(f"unsupported symbol type: {type(raw).__name__}")

        # 防止第三方题材/概念数据源借壳写入申万 .SI 行业指数空间
        if resolved_exchange == "SI" and src_clean not in _SHENWAN_SOURCES:
            raise ValueError(
                f"third-party source {source!r} cannot map into Shenwan SI namespace ({code}.SI); "
                "use normalize_theme(source, theme_id)"
            )

        resolved_type, resolved_board = _infer_type_and_board(
            code,
            resolved_exchange,
            asset_type_hint=asset_type,
        )
        return NormalizedSymbol(
            code=code,
            exchange=resolved_exchange,
            asset_type=resolved_type,
            board=resolved_board,
            full_code=f"{code}.{resolved_exchange}",
        )

    @classmethod
    def normalize_theme(
        cls,
        source: str,
        theme_id: str,
        *,
        name: str = "",
    ) -> ThemeSymbol:
        """创建命名空间隔离的第三方题材标识符，主键为 ``(source, theme_id)``。"""
        return ThemeSymbol(source=source, theme_id=str(theme_id), name=name)

    @classmethod
    def to_full_code(
        cls,
        raw: str | tuple[int, str] | NormalizedSymbol,
        *,
        asset_type: AssetType | None = None,
        exchange: str | None = None,
    ) -> str:
        """转换为标准 ``code.exchange`` 展示全码（如 ``000001.SZ``）。"""
        return cls.normalize(raw, asset_type=asset_type, exchange=exchange).full_code

    @classmethod
    def to_tushare(
        cls,
        raw: str | tuple[int, str] | NormalizedSymbol,
        *,
        asset_type: AssetType | None = None,
        exchange: str | None = None,
    ) -> str:
        """仅在 Tushare 采集器接口边界使用，输出其要求的 ``code.exchange`` 格式。"""
        return cls.normalize(raw, asset_type=asset_type, exchange=exchange).full_code

    @classmethod
    def to_baostock(
        cls,
        raw: str | tuple[int, str] | NormalizedSymbol,
        *,
        asset_type: AssetType | None = None,
        exchange: str | None = None,
    ) -> str:
        """转换为 BaoStock 格式（如 ``sh.600519`` / ``sz.000001``，仅支持 SH/SZ/BJ）。"""
        sym = cls.normalize(raw, asset_type=asset_type, exchange=exchange)
        if sym.exchange not in {"SH", "SZ", "BJ"}:
            raise ValueError(f"BaoStock format does not support exchange {sym.exchange!r}")
        return f"{sym.exchange.lower()}.{sym.code}"

    @classmethod
    def to_eastmoney(
        cls,
        raw: str | tuple[int, str] | NormalizedSymbol,
        *,
        asset_type: AssetType | None = None,
        exchange: str | None = None,
    ) -> str:
        """转换为东方财富 SecID 格式（沪市前缀 ``1``，深市与北交所前缀 ``0``）。"""
        sym = cls.normalize(raw, asset_type=asset_type, exchange=exchange)
        if sym.exchange not in {"SH", "SZ", "BJ"}:
            raise ValueError(f"Eastmoney format does not support exchange {sym.exchange!r}")
        prefix = "1" if sym.exchange == "SH" else "0"
        return f"{prefix}.{sym.code}"

    @classmethod
    def to_tdx(
        cls,
        raw: str | tuple[int, str] | NormalizedSymbol,
        *,
        asset_type: AssetType | None = None,
        exchange: str | None = None,
    ) -> tuple[int, str]:
        """转换为通达信标准市场元组（``1=SH``、``0=SZ``、``2=BJ``）。"""
        sym = cls.normalize(raw, asset_type=asset_type, exchange=exchange)
        if sym.exchange not in {"SH", "SZ", "BJ"}:
            raise ValueError(f"TDX format does not support exchange {sym.exchange!r}")
        if sym.exchange == "SH":
            return (1, sym.code)
        if sym.exchange == "BJ":
            return (2, sym.code)
        return (0, sym.code)

    @classmethod
    def to_tradingview(
        cls,
        raw: str | tuple[int, str] | NormalizedSymbol,
        *,
        asset_type: AssetType | None = None,
        exchange: str | None = None,
    ) -> str:
        """转换为 TradingView 图表代码（``SSE:600519`` / ``SZSE:000001`` / ``BSE:920001``）。"""
        sym = cls.normalize(raw, asset_type=asset_type, exchange=exchange)
        tv_exch = {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE"}.get(sym.exchange, sym.exchange)
        return f"{tv_exch}:{sym.code}"


def normalize_symbol(
    raw: str | tuple[int, str] | NormalizedSymbol,
    *,
    asset_type: AssetType | None = None,
    exchange: str | None = None,
    source: str | None = None,
) -> NormalizedSymbol:
    """模块级快捷入口，等价于 :meth:`SymbolNormalizer.normalize`。"""
    return SymbolNormalizer.normalize(
        raw,
        asset_type=asset_type,
        exchange=exchange,
        source=source,
    )
