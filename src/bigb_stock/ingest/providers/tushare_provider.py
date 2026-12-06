"""Tushare Pro / Free 双档批量数据源适配器。

所属层级：Tier 1 行情采集层（``ingest.providers``）。
核心机制与架构约束：
1. **双档频控与能力兼容**：
   - ``pro`` 档：默认短间隔（0.22s）高速采集全表（含退市/暂停上市股票、每日指标、涨跌停、资金流）；
   - ``free`` 档：强制拉大默认请求间隔至 >= 1.2s，``stock_basic`` 仅拉在市状态 ``"L"``，
     触发积分/权限不足时立即抛出 ``PermissionError`` 跳过无效重试，交由上层管线优雅降级；
2. **``ts_code`` 边界隔离**：
   - ``ts_code`` 仅存在于本适配层与 Tushare API 交互边界内，后续经 ``DataNormalizer``
     剥离拆分为统一联合主键 ``(code, exchange)``，Parquet 行情湖禁止出现 ``ts_code`` 列；
3. **交易日历 5 年分段拉取**：
   - 规避 Tushare 单次返回行数上限导致超长年份区间被静默截断；
4. **单点密钥红线**：Token 仅通过外部配置/``secrets.env`` 注入，不在日志中打印任何真值。
"""

from __future__ import annotations

import time
from datetime import date
from typing import Any

from loguru import logger


def _df_to_records(df) -> list[dict[str, Any]]:
    """将 pandas DataFrame 转为标准字典列表，并将所有 ``NaN``/``NaT`` 统一转换为 ``None``。"""
    if df is None or df.empty:
        return []
    return df.astype(object).where(df.notna(), None).to_dict("records")


class TushareBatchProvider:
    """Tushare 批量数据源适配器（支持 Pro / Free 双档，ts_code 严格限制在本适配层边界内）。"""

    name = "tushare"
    capabilities = frozenset(
        {
            "trade_cal",
            "stock_basic",
            "sw_classify",
            "stock_company",
            "daily_kline",
            "adj_factor",
            "daily_basic",
            "sw_index",
            "index_daily",
            "stk_limit",
            "moneyflow",
            "namechange",
        }
    )

    def __init__(
        self,
        token: str,
        interval_sec: float = 0.22,
        max_retries: int = 3,
        tier: str = "pro",
        *,
        pro_client: Any = None,
    ) -> None:
        """初始化 Tushare 批量适配器。

        参数：
        - ``token``：Tushare API Token（禁止硬编码，由配置层从 ``secrets.env`` 读取）；
        - ``interval_sec``：单次请求后的最小节流休眠秒数；
        - ``max_retries``：遇网络抖动或频控触发时的最大重试次数；
        - ``tier``：运行档位（``"pro"`` 或 ``"free"``）；
        - ``pro_client``：可选注入的客户端对象，用于离线单元测试。
        """
        self._token = token
        self._tier = tier.lower().strip() or "pro"
        # Free 档接口每分钟频控严格，适当放宽默认请求间隔
        self._interval_sec = max(interval_sec, 1.2) if self._tier == "free" else interval_sec
        self._max_retries = max_retries
        self._pro = pro_client

    @property
    def tier(self) -> str:
        """返回当前规范化后的 Tushare 档位（``"pro"`` 或 ``"free"``）。"""
        return self._tier

    def _client(self):
        """惰性初始化 ``tushare.pro_api`` 客户端，校验 Token 未处于占位符状态。"""
        if self._pro is None:
            import tushare as ts

            if not self._token or "YOUR_" in self._token:
                raise RuntimeError("Tushare token 未配置，请设置 BIGB_TUSHARE_TOKEN 或 config/secrets.env")
            self._pro = ts.pro_api(self._token)
        return self._pro

    def _call_with_retry(self, fn, *args, **kwargs):
        """带限流节流、权限快速失败与频控指数退避的统一接口调用包装器。

        退避策略：
        - 识别到 ``"权限"`` 或 ``"积分"`` 错误：直接抛出 ``PermissionError``，不做无意义重试；
        - 识别到每分钟频控错误（``"每分钟"`` / ``"最多访问"`` / ``"freq"``）：至少退避 3.0s；
        - 其他瞬时网络异常：按 ``interval_sec * 2**attempt`` 指数退避重试。
        """
        last_err: Exception | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                res = fn(*args, **kwargs)
                if self._interval_sec > 0:
                    time.sleep(self._interval_sec)
                return res
            except Exception as exc:
                msg = str(exc)
                # 权限/积分不足属于确定性失败，重试无用且浪费配额，直接上抛供管线降级
                if "权限" in msg or "积分" in msg:
                    logger.warning(f"Tushare 权限或积分不足，跳过重试: {exc}")
                    raise PermissionError(f"Tushare 权限不足: {exc}") from exc
                last_err = exc
                if "每分钟" in msg or "最多访问" in msg or "freq" in msg.lower():
                    wait = max(self._interval_sec * (2**attempt), 3.0)
                else:
                    wait = self._interval_sec * (2**attempt)
                logger.warning(f"Tushare 请求异常(第{attempt}次): {exc}，{wait:.1f}s 后重试")
                if wait > 0:
                    time.sleep(wait)
        raise RuntimeError(f"Tushare 请求失败: {last_err}") from last_err

    def _fetch_trade_cal_chunked(
        self,
        pro: Any,
        exchange: str,
        start_date: str,
        end_date: str,
    ) -> list[dict[str, Any]]:
        """按 5 年分段拉取交易日历，彻底避免 Tushare 单次返回行数上限导致历史被截断。"""
        s_year = int(start_date[:4])
        e_year = int(end_date[:4])
        by_cal_date: dict[str, dict[str, Any]] = {}

        year = s_year
        while year <= e_year:
            chunk_start = max(start_date, f"{year}0101")
            chunk_end = min(end_date, f"{min(year + 4, e_year)}1231")
            df = self._call_with_retry(
                pro.trade_cal,
                exchange=exchange,
                start_date=chunk_start,
                end_date=chunk_end,
            )
            for rec in _df_to_records(df):
                cd = str(rec.get("cal_date") or "").replace("-", "")[:8]
                if cd:
                    by_cal_date[cd] = rec
            year += 5

        return [by_cal_date[k] for k in sorted(by_cal_date.keys())]

    def fetch(self, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        """按逻辑表名路由至对应 Tushare 接口，返回原始字典列表供 ``DataNormalizer`` 清洗。

        支持两类表：
        - 基础维度/区间类表：``trade_cal``、``stock_basic``、``sw_classify``、``stock_company``、
          ``namechange``、``index_daily``；
        - 按单日切片表（需传 ``trade_date``）：``daily_kline``、``adj_factor``、``daily_basic``、
          ``stk_limit``、``moneyflow``、``sw_index``。
        """
        if table not in self.capabilities:
            raise ValueError(f"unsupported table for tushare: {table}")
        pro = self._client()

        if table == "trade_cal":
            exchange = kwargs.get("exchange", "SSE")
            start_date = str(kwargs.get("start_date", "20100101")).replace("-", "")[:8]
            end_date = str(kwargs.get("end_date", f"{date.today().year + 1}1231")).replace("-", "")[:8]
            return self._fetch_trade_cal_chunked(pro, exchange, start_date, end_date)

        if table == "stock_basic":
            by_code: dict[str, dict[str, Any]] = {}
            fields = "ts_code,symbol,name,area,industry,market,exchange,list_status,list_date,delist_date,is_hs"
            # Pro 档全量覆盖在市(L)/退市(D)/暂停上市(P)/过会(G)以杜绝幸存者偏差；Free 档仅拉 L 节省配额
            statuses = ("L",) if self._tier == "free" else ("L", "D", "P", "G")
            for status in statuses:
                try:
                    df = self._call_with_retry(
                        pro.stock_basic,
                        exchange="",
                        list_status=status,
                        fields=fields,
                    )
                except Exception as exc:
                    # 在市列表(L)是核心基线，失败必须上抛；退市/暂停等次级状态失败则降级跳过
                    if status == "L":
                        raise
                    logger.warning(f"stock_basic(list_status={status}) 拉取跳过: {exc}")
                    continue
                for rec in _df_to_records(df):
                    code = str(rec.get("ts_code", "")).strip()
                    if code and code not in by_code:
                        by_code[code] = rec
            return list(by_code.values())

        if table == "sw_classify":
            level = str(kwargs.get("level") or "L1")
            src = str(kwargs.get("src") or "SW2021")
            df = self._call_with_retry(pro.index_classify, level=level, src=src)
            return _df_to_records(df)

        if table == "stock_company":
            exchanges = kwargs.get("exchanges") or ("SSE", "SZSE", "BSE")
            fields = "ts_code,exchange,chairman,manager,province,city,main_business,business_scope,setup_date"
            rows: list[dict[str, Any]] = []
            for exch in exchanges:
                try:
                    df = self._call_with_retry(pro.stock_company, exchange=exch, fields=fields)
                    rows.extend(_df_to_records(df))
                except Exception as exc:
                    logger.warning(f"stock_company(exchange={exch}) 拉取跳过: {exc}")
            return rows

        if table == "namechange":
            start_date = str(kwargs.get("start_date", "")).replace("-", "")[:8]
            end_date = str(kwargs.get("end_date", "")).replace("-", "")[:8]
            call_kw: dict[str, Any] = {}
            if start_date:
                call_kw["start_date"] = start_date
            if end_date:
                call_kw["end_date"] = end_date
            df = self._call_with_retry(pro.namechange, **call_kw)
            return _df_to_records(df)

        if table == "index_daily":
            codes = kwargs.get("index_codes") or [
                "000001.SH",
                "399001.SZ",
                "000300.SH",
                "000905.SH",
                "000852.SH",
            ]
            td_fallback = str(kwargs.get("trade_date") or "").replace("-", "")[:8]
            s_date = str(kwargs.get("start_date") or td_fallback).replace("-", "")[:8]
            e_date = str(kwargs.get("end_date") or td_fallback).replace("-", "")[:8]
            rows = []
            for code in codes:
                idf = self._call_with_retry(
                    pro.index_daily,
                    ts_code=code,
                    start_date=s_date,
                    end_date=e_date,
                )
                rows.extend(_df_to_records(idf))
            return rows

        # 按单交易日全市场截面拉取（每日仅需 1 次 API 调用覆盖全部 A 股）
        trade_date = str(kwargs["trade_date"]).replace("-", "")[:8]
        if table == "daily_kline":
            df = self._call_with_retry(pro.daily, trade_date=trade_date)
        elif table == "adj_factor":
            df = self._call_with_retry(pro.adj_factor, trade_date=trade_date)
        elif table == "daily_basic":
            # 显式指定字段白名单，过滤掉无需落盘的冗余指标以缩减传输与存储体积
            df = self._call_with_retry(
                pro.daily_basic,
                trade_date=trade_date,
                fields=(
                    "ts_code,trade_date,turnover_rate,turnover_rate_f,volume_ratio,"
                    "total_share,float_share,free_share,total_mv,circ_mv"
                ),
            )
        elif table == "stk_limit":
            df = self._call_with_retry(pro.stk_limit, trade_date=trade_date)
        elif table == "moneyflow":
            df = self._call_with_retry(pro.moneyflow, trade_date=trade_date)
        elif table == "sw_index":
            df = self._call_with_retry(pro.sw_daily, trade_date=trade_date)
        else:
            raise ValueError(table)

        return _df_to_records(df)

    def fetch_sw_members(self, level: str = "L1") -> list[dict[str, Any]]:
        """拉取申万行业分类（默认 SW2021）及各行业下的当前成分股列表。"""
        pro = self._client()
        cls_df = self._call_with_retry(pro.index_classify, level=level, src="SW2021")
        if cls_df is None or cls_df.empty:
            return []
        records: list[dict[str, Any]] = []
        for idx_code in cls_df["index_code"].tolist():
            mem_df = self._call_with_retry(pro.index_member, index_code=idx_code)
            records.extend(_df_to_records(mem_df))
        return records
