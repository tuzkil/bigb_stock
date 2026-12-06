"""短线盘面五表内置数据集插件模块（bigb_stock.plugins.builtin.shortline_feed.plugin）。

所属层级：内置扩展数据集插件层，实现 ``DatasetPlugin`` 协议并由 ``PluginRunner`` 统一调度入库。
声明数据集（全部为 ``optional=True`` 扩展表，绝不触碰核心权威行情表）：
1. ``market_sentiment``：全市场短线情绪、涨跌家数、涨跌停及经校验的炸板数/炸板率；
2. ``limit_ladder``：每日连板梯队与封单明细（``(code, exchange)`` 对齐）；
3. ``limit_broken``：每日全量炸板股池（``st=60`` 全量分页防截断）；
4. ``theme_sector``：每日动态题材板块强度（隔离在 ``(source, theme_id)`` 命名空间，绝不混入申万 ``.SI``）；
5. ``lhb_detail``：每日龙虎榜及游资营业部席位明细。
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from typing import Any

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.plugins.builtin.shortline_feed.client import HttpPostFn, ShortlineHttpClient
from bigb_stock.plugins.contracts import DatasetSpec

PLUGIN_ID = "shortline_feed"
PLUGIN_VERSION = "1.0.0"

# 分页步长 60（彻底解决历史 30 行翻页截断问题）
DEFAULT_PAGE_SIZE = 60

SHORTLINE_FEED_DATASETS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        name="market_sentiment",
        partition_by="date",
        scope="market",
        primary_keys=("trade_date",),
        schedule="post_market",
        allow_backfill=True,
        optional=True,
        description="全市场短线情绪、涨跌家数、涨跌停及修正后炸板数/炸板率",
    ),
    DatasetSpec(
        name="limit_ladder",
        partition_by="date",
        scope="stock",
        primary_keys=("code", "exchange", "trade_date"),
        schedule="post_market",
        allow_backfill=True,
        optional=True,
        description="每日连板梯队与封单明细（(code, exchange) 对齐）",
    ),
    DatasetSpec(
        name="limit_broken",
        partition_by="date",
        scope="stock",
        primary_keys=("code", "exchange", "trade_date"),
        schedule="post_market",
        allow_backfill=True,
        optional=True,
        description="每日全量炸板股池（st=60 分页防截断，(code, exchange) 对齐）",
    ),
    DatasetSpec(
        name="theme_sector",
        partition_by="date",
        scope="sector",
        primary_keys=("source", "theme_id", "trade_date"),
        schedule="post_market",
        allow_backfill=True,
        optional=True,
        description="每日动态题材板块强度（独立 (source, theme_id) 命名空间，永不混入申万 .SI）",
    ),
    DatasetSpec(
        name="lhb_detail",
        partition_by="date",
        scope="stock",
        primary_keys=("code", "exchange", "trade_date", "seat_name", "side"),
        schedule="post_market",
        allow_backfill=True,
        optional=True,
        description="每日龙虎榜及游资席位明细（(code, exchange) 对齐）",
    ),
)


def _to_float(val: Any, default: float = 0.0) -> float:
    """安全将接口原始值转为浮点数，空值、占位符（``-``/``--``）及 ``NaN`` 统一回退 ``default``。"""
    if val is None or val in {"", "-", "--"}:
        return default
    try:
        f = float(val)
        # f != f 为 IEEE 754 NaN 判断，防止脏 NaN 落入 Parquet 统计列
        return default if f != f else f
    except (TypeError, ValueError):
        return default


def _to_int(val: Any, default: int = 0) -> int:
    """安全将接口原始值四舍五入转为整数，空值、占位符及 ``NaN`` 统一回退 ``default``。"""
    if val is None or val in {"", "-", "--"}:
        return default
    try:
        f = float(val)
        return default if f != f else int(round(f))
    except (TypeError, ValueError):
        return default


def _norm_td(trade_date: str | None) -> str:
    """规范化交易日参数为 8 位 ``YYYYMMDD``，未传时默认当日。"""
    if not trade_date:
        return date.today().strftime("%Y%m%d")
    s = str(trade_date).strip().replace("-", "")[:8]
    if len(s) != 8 or not s.isdigit():
        raise ValueError(f"invalid trade_date: {trade_date!r}")
    return s


def _to_iso(td: str) -> str:
    """将 8 位紧凑日期 ``YYYYMMDD`` 转换为远程接口所需的 ``YYYY-MM-DD`` 格式。"""
    return f"{td[:4]}-{td[4:6]}-{td[6:8]}"


def _extract_payload_date(payload: dict[str, Any], fallback_td: str) -> str:
    """从接口响应顶层提取服务端真实数据日期，交由 ``PluginRunner`` 执行日期防污校验。"""
    for key in ("Day", "Date", "trade_date", "day", "date"):
        val = payload.get(key)
        if val not in (None, ""):
            cleaned = str(val).strip().replace("-", "")[:8]
            if len(cleaned) == 8 and cleaned.isdigit():
                return cleaned
    return fallback_td


def _parse_stock_code(raw_code: Any) -> tuple[str, str] | None:
    """将第三方原始证券代码规范化为 ``(code, exchange)`` 二元组；非法代码返回 ``None`` 供上层跳过。"""
    s = str(raw_code or "").strip()
    if not s:
        return None
    try:
        sym = SymbolNormalizer.normalize(s, asset_type="stock")
        return sym.code, sym.exchange
    except ValueError:
        return None


class ShortlineFeedPlugin:
    """净室重写短线情绪/连板/炸板/题材/龙虎榜内置数据集插件。

    根治三大历史接口缺陷：
    1. 炸板率统计统一取经校验的 ``row[5]``（炸板数），消除字段错位；
    2. 炸板池与连板池采用 ``st=60`` 全量分页循环直至拉完，彻底消除 >30 行截断；
    3. 全链路强制 15s 超时、指数退避重试与 ``(code, exchange)`` / ``(source, theme_id)`` 隔离。
    """

    plugin_id: str = PLUGIN_ID
    version: str = PLUGIN_VERSION
    datasets: tuple[DatasetSpec, ...] = SHORTLINE_FEED_DATASETS

    def __init__(
        self,
        *,
        timeout_sec: float = 15.0,
        max_retries: int = 3,
        page_size: int = DEFAULT_PAGE_SIZE,
        live_base_url: str | None = None,
        hist_base_url: str | None = None,
        http_post: HttpPostFn | None = None,
        fetch_fn: Callable[[str, str], list[dict[str, Any]]] | None = None,
    ) -> None:
        """初始化短线数据集插件。

        参数:
            timeout_sec: HTTP 请求超时秒数（默认 15 秒）。
            max_retries: 单次请求最大重试次数（默认 3 次）。
            page_size: 分页拉取每页步长（默认 60）。
            live_base_url / hist_base_url: 可选覆盖实时/历史服务端点。
            http_post: 底层 HTTP 离线测试桩。
            fetch_fn: 数据集级直接替换回调 ``(dataset, trade_date) -> rows``，便于端到端单测。
        """
        self._timeout_sec = float(timeout_sec)
        self._max_retries = max(1, int(max_retries))
        self._page_size = max(1, int(page_size))
        self._client = ShortlineHttpClient(
            live_base_url=live_base_url,
            hist_base_url=hist_base_url,
            timeout_sec=self._timeout_sec,
            max_retries=self._max_retries,
            http_post=http_post,
        )
        self._fetch_fn = fetch_fn

    def close(self) -> None:
        """释放底层 HTTP 客户端连接池。"""
        self._client.close()

    def health_check(self) -> dict[str, Any]:
        """返回插件版本、支持数据集与当前超参配置快照。"""
        return {
            "plugin_id": self.plugin_id,
            "version": self.version,
            "ok": True,
            "datasets": [d.name for d in self.datasets],
            "timeout_sec": self._timeout_sec,
            "max_retries": self._max_retries,
            "page_size": self._page_size,
        }

    def fetch(
        self,
        dataset: str,
        *,
        trade_date: str | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """按数据集名称分发拉取逻辑，并自动判定是否路由至历史回补端点。

        参数:
            dataset: 目标数据集名（必须属于 ``SHORTLINE_FEED_DATASETS``）。
            trade_date: 目标交易日（``YYYYMMDD`` 或 ``YYYY-MM-DD``）。
            **kwargs: 可显式传入 ``historical=True/False`` 覆盖自动日期判断。
        """
        td = _norm_td(trade_date)
        valid_names = {d.name for d in self.datasets}
        if dataset not in valid_names:
            raise ValueError(f"unsupported dataset {dataset!r} for plugin {self.plugin_id!r}")

        if self._fetch_fn is not None:
            return list(self._fetch_fn(dataset, td))

        # 目标交易日早于今日时自动切换至历史回补端点（HisHomeDingPan / apphis）
        historical = bool(kwargs.get("historical", td < date.today().strftime("%Y%m%d")))
        if dataset == "market_sentiment":
            return self._fetch_market_sentiment(td, historical=historical)
        if dataset == "limit_ladder":
            return self._fetch_limit_ladder(td, historical=historical)
        if dataset == "limit_broken":
            return self._fetch_limit_broken(td, historical=historical)
        if dataset == "theme_sector":
            return self._fetch_theme_sector(td, historical=historical)
        if dataset == "lhb_detail":
            return self._fetch_lhb_detail(td, historical=historical)
        raise ValueError(dataset)

    def _fetch_paginated_list(
        self,
        base_params: dict[str, Any],
        *,
        historical: bool,
        max_pages: int = 50,
    ) -> tuple[list[Any], dict[str, Any]]:
        """通用分页拉取循环（默认 ``st=60``），避免服务端单页截断丢失尾部数据。

        终止条件（满足任一即停）：
        - 当前页 ``list``/``info`` 为空或非列表；
        - 已累计条数达到服务端声明的总数 ``Count``/``count``/``total``；
        - 本页返回条数小于步长 ``st``（说明已到达末页）；
        - 达到安全翻页上限 ``max_pages``（防止服务端异常循环返回重复页造成死循环）。
        """
        all_items: list[Any] = []
        first_payload: dict[str, Any] = {}
        index = 0
        st = self._page_size

        for _ in range(max_pages):
            params = {**base_params, "Index": index, "st": st}
            payload = self._client.post(params, historical=historical)
            if not first_payload:
                first_payload = payload

            raw_list = payload.get("list")
            if raw_list is None:
                raw_list = payload.get("info")
            if not isinstance(raw_list, list) or not raw_list:
                break

            all_items.extend(raw_list)
            total_count = _to_int(payload.get("Count") or payload.get("count") or payload.get("total"), 0)
            if total_count > 0 and len(all_items) >= total_count:
                break
            if len(raw_list) < st:
                break
            index += st

        return all_items, first_payload

    def _fetch_market_sentiment(self, td: str, *, historical: bool) -> list[dict[str, Any]]:
        """拉取全市场短线情绪总览并计算修正后的炸板率（``broken / (limit_up + broken)``）。"""
        params = {
            "a": "MarketOverview",
            "c": "HisHomeDingPan" if historical else "HomeDingPan",
            "Day": _to_iso(td),
        }
        payload = self._client.post(params, historical=historical)
        actual_td = _extract_payload_date(payload, td)

        # 兼容两种返回结构：
        # 1) 列表行结构 info = [limit_up, limit_down, up_cnt, down_cnt, flat_cnt, broken_cnt, max_streak, score, amt_yi]
        #    其中 row[5] 明确为炸板数（修复历史 row 错位缺陷）
        # 2) 字典结构 info = {"limit_up": ..., "broken": ..., ...}
        info = payload.get("info")
        if isinstance(info, list) and info and isinstance(info[0], list):
            row = info[0]
            limit_up = _to_int(row[0] if len(row) > 0 else 0)
            limit_down = _to_int(row[1] if len(row) > 1 else 0)
            up_cnt = _to_int(row[2] if len(row) > 2 else 0)
            down_cnt = _to_int(row[3] if len(row) > 3 else 0)
            broken_cnt = _to_int(row[5] if len(row) > 5 else 0)
            max_streak = _to_int(row[6] if len(row) > 6 else 0)
            score = round(_to_float(row[7] if len(row) > 7 else 0.0), 2)
            amt_yi = round(_to_float(row[8] if len(row) > 8 else 0.0), 2)
        elif isinstance(info, list) and len(info) >= 6:
            limit_up = _to_int(info[0])
            limit_down = _to_int(info[1])
            up_cnt = _to_int(info[2])
            down_cnt = _to_int(info[3])
            broken_cnt = _to_int(info[5])
            max_streak = _to_int(info[6] if len(info) > 6 else 0)
            score = round(_to_float(info[7] if len(info) > 7 else 0.0), 2)
            amt_yi = round(_to_float(info[8] if len(info) > 8 else 0.0), 2)
        elif isinstance(info, dict):
            limit_up = _to_int(info.get("limit_up_count") or info.get("SJZT") or info.get("limit_up"))
            limit_down = _to_int(info.get("limit_down_count") or info.get("SJDT") or info.get("limit_down"))
            up_cnt = _to_int(info.get("up_count") or info.get("SZJS"))
            down_cnt = _to_int(info.get("down_count") or info.get("XDJS"))
            broken_cnt = _to_int(info.get("broken_count") or info.get("ZBS") or info.get("broken"))
            max_streak = _to_int(info.get("max_streak") or info.get("MaxBoard"))
            score = round(_to_float(info.get("sentiment_score") or info.get("QSD")), 2)
            amt_yi = round(_to_float(info.get("market_amount_yi") or info.get("QSCLN")), 2)
        else:
            return []

        # 炸板率分母为“收盘封死涨停家数 + 盘中曾涨停炸板家数”
        denom = limit_up + broken_cnt
        broken_rate_pct = round(broken_cnt / denom * 100.0, 2) if denom > 0 else 0.0
        return [
            {
                "trade_date": actual_td,
                "up_count": up_cnt,
                "down_count": down_cnt,
                "limit_up_count": limit_up,
                "limit_down_count": limit_down,
                "broken_count": broken_cnt,
                "broken_rate_pct": broken_rate_pct,
                "max_streak": max_streak,
                "sentiment_score": score,
                "market_amount_yi": amt_yi,
                "source": self.plugin_id,
            }
        ]

    def _fetch_limit_ladder(self, td: str, *, historical: bool) -> list[dict[str, Any]]:
        """分页拉取当日涨停连板梯队明细（``PidType=1``），同时兼容字典行与位置数组行。"""
        params = {
            "a": "DaBanList",
            "c": "HisHomeDingPan" if historical else "HomeDingPan",
            "PidType": 1,
            "Day": _to_iso(td),
        }
        items, first_payload = self._fetch_paginated_list(params, historical=historical)
        actual_td = _extract_payload_date(first_payload, td)

        rows: list[dict[str, Any]] = []
        for item in items:
            if isinstance(item, dict):
                raw_code = item.get("code") or item.get("stock_code") or item.get("symbol")
                name = str(item.get("name") or "")
                streak = _to_int(item.get("streak_days") or item.get("boards"), 1)
                first_t = str(item.get("first_limit_time") or "")
                last_t = str(item.get("last_limit_time") or "")
                open_times = _to_int(item.get("open_times"), 0)
                seal_amt = _to_float(item.get("seal_amount_yuan"), 0.0)
                reason = str(item.get("limit_reason") or "")
                theme = str(item.get("theme_name") or "")
                pct_chg = _to_float(item.get("pct_chg"), 0.0)
            elif isinstance(item, list) and len(item) >= 4:
                raw_code = item[0]
                name = str(item[1] or "")
                pct_chg = _to_float(item[2])
                streak = _to_int(item[3], 1)
                first_t = str(item[4] or "") if len(item) > 4 else ""
                last_t = str(item[5] or "") if len(item) > 5 else ""
                open_times = _to_int(item[6], 0) if len(item) > 6 else 0
                seal_amt = _to_float(item[7], 0.0) if len(item) > 7 else 0.0
                reason = str(item[8] or "") if len(item) > 8 else ""
                theme = str(item[9] or "") if len(item) > 9 else ""
            else:
                continue

            parsed = _parse_stock_code(raw_code)
            if parsed is None:
                continue
            code, exchange = parsed
            rows.append(
                {
                    "code": code,
                    "exchange": exchange,
                    "asset_type": "stock",
                    "trade_date": actual_td,
                    "name": name,
                    "streak_days": streak,
                    "first_limit_time": first_t,
                    "last_limit_time": last_t,
                    "open_times": open_times,
                    "seal_amount_yuan": round(seal_amt, 2),
                    "limit_reason": reason,
                    "theme_name": theme,
                    "pct_chg": round(pct_chg, 4),
                    "source": self.plugin_id,
                }
            )
        return rows

    def _fetch_limit_broken(self, td: str, *, historical: bool) -> list[dict[str, Any]]:
        """分页拉取当日全量炸板股池（``PidType=2``），规避单页截断并对齐 ``(code, exchange)``。"""
        params = {
            "a": "DaBanList",
            "c": "HisHomeDingPan" if historical else "HomeDingPan",
            "PidType": 2,
            "Day": _to_iso(td),
        }
        items, first_payload = self._fetch_paginated_list(params, historical=historical)
        actual_td = _extract_payload_date(first_payload, td)

        rows: list[dict[str, Any]] = []
        for item in items:
            if isinstance(item, dict):
                raw_code = item.get("code") or item.get("stock_code") or item.get("symbol")
                name = str(item.get("name") or "")
                close = _to_float(item.get("close"))
                pct_chg = _to_float(item.get("pct_chg"))
                amp = _to_float(item.get("amplitude_pct"))
                tr = _to_float(item.get("turnover_rate"))
                amt = _to_float(item.get("amount_yuan"))
                first_t = str(item.get("first_limit_time") or "")
                break_t = str(item.get("break_time") or "")
                theme = str(item.get("theme_name") or "")
            elif isinstance(item, list) and len(item) >= 4:
                raw_code = item[0]
                name = str(item[1] or "")
                close = _to_float(item[2])
                pct_chg = _to_float(item[3])
                amp = _to_float(item[4]) if len(item) > 4 else 0.0
                tr = _to_float(item[5]) if len(item) > 5 else 0.0
                amt = _to_float(item[6]) if len(item) > 6 else 0.0
                first_t = str(item[7] or "") if len(item) > 7 else ""
                break_t = str(item[8] or "") if len(item) > 8 else ""
                theme = str(item[9] or "") if len(item) > 9 else ""
            else:
                continue

            parsed = _parse_stock_code(raw_code)
            if parsed is None:
                continue
            code, exchange = parsed
            rows.append(
                {
                    "code": code,
                    "exchange": exchange,
                    "asset_type": "stock",
                    "trade_date": actual_td,
                    "name": name,
                    "close": round(close, 4),
                    "pct_chg": round(pct_chg, 4),
                    "amplitude_pct": round(amp, 4),
                    "turnover_rate": round(tr, 4),
                    "amount_yuan": round(amt, 2),
                    "first_limit_time": first_t,
                    "break_time": break_t,
                    "theme_name": theme,
                    "source": self.plugin_id,
                }
            )
        return rows

    def _fetch_theme_sector(self, td: str, *, historical: bool) -> list[dict[str, Any]]:
        """拉取每日动态题材板块强度榜（``ZSType=7``），强制隔离至 ``(source, theme_id)`` 命名空间。"""
        params = {
            "a": "RealRankingInfo",
            "c": "ZhiShuRanking",
            "ZSType": 7,
            "Day": _to_iso(td),
        }
        items, first_payload = self._fetch_paginated_list(params, historical=historical, max_pages=10)
        actual_td = _extract_payload_date(first_payload, td)

        rows: list[dict[str, Any]] = []
        for idx, item in enumerate(items, start=1):
            if isinstance(item, dict):
                tid = str(item.get("theme_id") or item.get("code") or "").strip()
                tname = str(item.get("theme_name") or item.get("name") or "").strip()
                strength = _to_float(item.get("strength_score"))
                pct_chg = _to_float(item.get("pct_chg"))
                up_cnt = _to_int(item.get("up_count"))
                down_cnt = _to_int(item.get("down_count"))
                lu_cnt = _to_int(item.get("limit_up_count"))
                amt = _to_float(item.get("amount_yuan"))
                raw_leader = item.get("leader_code")
                rank = _to_int(item.get("rank"), idx)
            elif isinstance(item, list) and len(item) >= 4:
                tid = str(item[0] or "").strip()
                tname = str(item[1] or "").strip()
                strength = _to_float(item[2])
                pct_chg = _to_float(item[3])
                amt = _to_float(item[4]) if len(item) > 4 else 0.0
                up_cnt = _to_int(item[5]) if len(item) > 5 else 0
                down_cnt = _to_int(item[6]) if len(item) > 6 else 0
                lu_cnt = _to_int(item[7]) if len(item) > 7 else 0
                raw_leader = item[8] if len(item) > 8 else None
                rank = idx
            else:
                continue

            if not tid:
                continue
            # 强制独立 (source, theme_id) 命名空间，永不与申万 801xxx.SI 混淆
            theme = SymbolNormalizer.normalize_theme(self.plugin_id, tid, name=tname)
            leader_parsed = _parse_stock_code(raw_leader) if raw_leader else None

            rows.append(
                {
                    "source": theme.source,
                    "theme_id": theme.theme_id,
                    "namespaced_id": theme.namespaced_id,
                    "trade_date": actual_td,
                    "theme_name": theme.name,
                    "strength_score": round(strength, 4),
                    "pct_chg": round(pct_chg, 4),
                    "up_count": up_cnt,
                    "down_count": down_cnt,
                    "limit_up_count": lu_cnt,
                    "amount_yuan": round(amt, 2),
                    "leader_code": leader_parsed[0] if leader_parsed else None,
                    "leader_exchange": leader_parsed[1] if leader_parsed else None,
                    "rank": rank,
                }
            )
        return rows

    def _fetch_lhb_detail(self, td: str, *, historical: bool) -> list[dict[str, Any]]:
        """分页拉取当日龙虎榜数据，自动展开嵌套 ``seats`` 营业部明细或保留单行汇总记录。"""
        params = {
            "a": "GetLHBList",
            "c": "LongHuBang",
            "Day": _to_iso(td),
        }
        items, first_payload = self._fetch_paginated_list(params, historical=historical, max_pages=20)
        actual_td = _extract_payload_date(first_payload, td)

        rows: list[dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            parsed = _parse_stock_code(item.get("code") or item.get("stock_code") or item.get("symbol"))
            if parsed is None:
                continue
            code, exchange = parsed
            name = str(item.get("name") or "")
            reason = str(item.get("reason") or "")
            total_net = _to_float(item.get("total_net_yuan"))

            seats = item.get("seats")
            if isinstance(seats, list) and seats:
                # 嵌套席位列表结构：按营业部与买卖方向拆分为多行明细，匹配联合主键 (code, exchange, trade_date, seat_name, side)
                for seat in seats:
                    if not isinstance(seat, dict):
                        continue
                    side_raw = str(seat.get("side") or "buy").strip().lower()
                    side = "sell" if side_raw in {"sell", "s", "2"} else "buy"
                    buy_amt = _to_float(seat.get("buy_amount_yuan"))
                    sell_amt = _to_float(seat.get("sell_amount_yuan"))
                    net_amt = (
                        _to_float(seat.get("net_amount_yuan"))
                        if seat.get("net_amount_yuan") is not None
                        else (buy_amt - sell_amt)
                    )
                    rows.append(
                        {
                            "code": code,
                            "exchange": exchange,
                            "asset_type": "stock",
                            "trade_date": actual_td,
                            "name": name,
                            "reason": reason,
                            "side": side,
                            "seat_name": str(seat.get("seat_name") or "未知营业部").strip(),
                            "buy_amount_yuan": round(buy_amt, 2),
                            "sell_amount_yuan": round(sell_amt, 2),
                            "net_amount_yuan": round(net_amt, 2),
                            "total_net_yuan": round(total_net, 2),
                            "source": self.plugin_id,
                        }
                    )
            else:
                # 无嵌套席位明细时退化为标的级汇总行（seat_name 默认 "汇总"）
                buy_amt = _to_float(item.get("buy_amount_yuan"))
                sell_amt = _to_float(item.get("sell_amount_yuan"))
                net_amt = (
                    _to_float(item.get("net_amount_yuan"))
                    if item.get("net_amount_yuan") is not None
                    else (buy_amt - sell_amt)
                )
                side_raw = str(item.get("side") or "buy").strip().lower()
                side = "sell" if side_raw in {"sell", "s", "2"} else "buy"
                rows.append(
                    {
                        "code": code,
                        "exchange": exchange,
                        "asset_type": "stock",
                        "trade_date": actual_td,
                        "name": name,
                        "reason": reason,
                        "side": side,
                        "seat_name": str(item.get("seat_name") or "汇总").strip(),
                        "buy_amount_yuan": round(buy_amt, 2),
                        "sell_amount_yuan": round(sell_amt, 2),
                        "net_amount_yuan": round(net_amt, 2),
                        "total_net_yuan": round(total_net or net_amt, 2),
                        "source": self.plugin_id,
                    }
                )
        return rows


def create_plugin(config: dict[str, Any] | None = None) -> ShortlineFeedPlugin:
    """插件注册表自动发现工厂入口：从 ``sources.toml`` 配置字典实例化 ``ShortlineFeedPlugin``。"""
    cfg = config or {}
    return ShortlineFeedPlugin(
        timeout_sec=float(cfg.get("timeout_sec", 15.0)),
        max_retries=int(cfg.get("max_retries", 3)),
        page_size=int(cfg.get("page_size", DEFAULT_PAGE_SIZE)),
        live_base_url=str(cfg["live_base_url"]) if cfg.get("live_base_url") else None,
        hist_base_url=str(cfg["hist_base_url"]) if cfg.get("hist_base_url") else None,
    )
