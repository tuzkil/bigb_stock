"""东方财富免费日频资金流适配器（``moneyflow_em``）。

所属层级：Tier 1 行情采集层（``ingest.providers``）。
架构红线（物理隔离）：
- 东方财富的主力/超大单/大单/中单/小单拆分口径与 Tushare Pro ``moneyflow`` 存在本质差异；
- 因此本适配器声明的能力严格限定为 ``moneyflow_em``，落盘至独立目录 ``data/raw/moneyflow_em/``，
  **严禁**将免费资金流数据混写入 Pro 档的 ``data/raw/moneyflow/``，防止口径漂移污染回测。
- 网络通道说明：国内直连东财 push2 接口，通过分页遍历与指数退避重试抓取全 A 股当日资金流快照。
"""

from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import date
from typing import Any

from loguru import logger

from bigb_stock.core.symbols import SymbolNormalizer

# 东财全市场行情与资金流分页接口
_EM_CLIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
# 请求字段：代码/市场/简称/成交额/主力净流入/主力净占比/超大单/大单/中单/小单净流入
_EM_MONEYFLOW_FIELDS = "f12,f13,f14,f6,f62,f184,f66,f72,f78,f84"


def _to_float(val: Any, default: float = 0.0) -> float:
    """将东财字段安全转为浮点数；自动过滤空值、占位符 ``"-"`` / ``"--"`` 与 NaN。"""
    if val is None or val in {"", "-", "--"}:
        return default
    try:
        f = float(val)
        return default if f != f else f
    except (TypeError, ValueError):
        return default


def _default_http_get_json(url: str, timeout_sec: float) -> dict[str, Any]:
    """使用标准库 ``urllib`` 发起 GET 请求并解析 UTF-8 JSON 响应（零三方 HTTP 依赖）。"""
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; bigb_stock/0.1)",
            "Accept": "application/json, text/plain, */*",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        return json.loads(resp.read().decode("utf-8"))


class EastmoneyBatchProvider:
    """东方财富免费日频资金流适配器（仅写入隔离表 moneyflow_em，永不混入 Pro moneyflow）。

    字段映射（东财原始金额为元，统一换算为万元以对齐资金流体系）：
    - f12: 6位代码, f13: 市场(0=SZ/BJ, 1=SH)
    - f6: 总成交额(元) -> mf_turnover_wan
    - f62: 主力净流入(元) -> main_net_wan
    - f184: 主力净占比(%) -> main_net_pct
    - f66: 超大单净流入(元) -> elg_net_wan
    - f72: 大单净流入(元) -> lg_net_wan
    - f78: 中单净流入(元) -> md_net_wan
    - f84: 小单净流入(元) -> sm_net_wan
    """

    name = "eastmoney"
    capabilities = frozenset({"moneyflow_em"})

    def __init__(
        self,
        *,
        timeout_sec: float = 15.0,
        max_retries: int = 3,
        page_size: int = 500,
        http_get_json: Callable[[str, float], dict[str, Any]] | None = None,
    ) -> None:
        """初始化东财资金流适配器。

        参数：
        - ``timeout_sec``：单页 HTTP 请求超时秒数；
        - ``max_retries``：单页失败后的最大重试次数（指数退避，上限 5 秒）；
        - ``page_size``：单页拉取条数，默认 500（约 11~12 页覆盖全市场）；
        - ``http_get_json``：可注入自定义请求函数，用于单测回放录制样本。
        """
        self._timeout_sec = timeout_sec
        self._max_retries = max_retries
        self._page_size = page_size
        self._http_get_json = http_get_json or _default_http_get_json

    def _request_page(self, page: int) -> dict[str, Any]:
        """分页请求东财全 A 股资金流列表，失败时按指数退避（1s/2s/4s，上限 5s）重试。"""
        params = urllib.parse.urlencode(
            {
                "pn": page,
                "pz": self._page_size,
                "po": 1,
                "np": 1,
                "fltt": 2,
                "invt": 2,
                "fid": "f62",  # 按主力净流入排序分页
                # 覆盖沪深主板、创业板、科创板及北交所全部 A 股板块代码段
                "fs": "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23,m:0+t:81+s:2048",
                "fields": _EM_MONEYFLOW_FIELDS,
            }
        )
        url = f"{_EM_CLIST_URL}?{params}"
        last_err: Exception | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                return self._http_get_json(url, self._timeout_sec)
            except Exception as exc:
                last_err = exc
                wait = min(1.0 * (2 ** (attempt - 1)), 5.0)
                logger.warning(f"东财资金流第{page}页拉取失败(第{attempt}次): {exc}，{wait:.1f}s 后重试")
                time.sleep(wait)
        raise RuntimeError(f"Eastmoney moneyflow_em fetch failed on page {page}: {last_err}") from last_err

    def fetch(self, table: str = "moneyflow_em", **kwargs: Any) -> list[dict[str, Any]]:
        """分页拉取全市场当日东财资金流快照并换算为标准万元字段。

        参数：
        - ``table``：必须为 ``"moneyflow_em"``；
        - ``trade_date``：归属交易日（默认取当天日期，因东财 clist 为当日实时/收盘快照）；
        - ``max_pages``：最大翻页上限（默认 30 页，防接口异常死循环）。

        返回：
        - 含 ``(code, exchange, trade_date)`` 及各类资金流万元字段的字典列表。
        """
        if table not in self.capabilities:
            raise ValueError(f"unsupported table for eastmoney: {table}")

        td = str(kwargs.get("trade_date") or date.today().strftime("%Y%m%d")).replace("-", "")[:8]
        all_items: list[dict[str, Any]] = []
        page = 1
        max_pages = int(kwargs.get("max_pages") or 30)

        while page <= max_pages:
            payload = self._request_page(page)
            data = payload.get("data") or {}
            diff = data.get("diff") or []
            # 东财接口在不同 np 参数下可能返回 dict（索引键）或 list，统一展开为 list
            if isinstance(diff, dict):
                diff = list(diff.values())
            if not diff:
                break

            for item in diff:
                raw_code = str(item.get("f12") or item.get("code") or "").strip()
                raw_mkt = item.get("f13")
                raw_exch = item.get("exchange")
                try:
                    # 统一转换为内部 (code, exchange) 联合主键，忽略无法识别的非 A 股代码
                    if raw_exch:
                        sym = SymbolNormalizer.normalize(raw_code, exchange=str(raw_exch), asset_type="stock")
                    elif raw_mkt is not None:
                        sym = SymbolNormalizer.normalize(f"{int(raw_mkt)}.{raw_code}", asset_type="stock")
                    else:
                        sym = SymbolNormalizer.normalize(raw_code, asset_type="stock")
                except (ValueError, TypeError):
                    continue

                # 兼容已换算为万元的录制样本字段与原始东财元字段
                if "main_net_wan" in item:
                    main_net_wan = _to_float(item.get("main_net_wan"))
                    elg_net_wan = _to_float(item.get("elg_net_wan"))
                    lg_net_wan = _to_float(item.get("lg_net_wan"))
                    md_net_wan = _to_float(item.get("md_net_wan"))
                    sm_net_wan = _to_float(item.get("sm_net_wan"))
                    mf_turnover_wan = _to_float(item.get("mf_turnover_wan"))
                    main_net_pct = _to_float(item.get("main_net_pct"))
                else:
                    main_net_wan = round(_to_float(item.get("f62")) / 10_000.0, 4)
                    elg_net_wan = round(_to_float(item.get("f66")) / 10_000.0, 4)
                    lg_net_wan = round(_to_float(item.get("f72")) / 10_000.0, 4)
                    md_net_wan = round(_to_float(item.get("f78")) / 10_000.0, 4)
                    sm_net_wan = round(_to_float(item.get("f84")) / 10_000.0, 4)
                    mf_turnover_wan = round(_to_float(item.get("f6")) / 10_000.0, 4)
                    main_net_pct = round(_to_float(item.get("f184")), 4)

                all_items.append(
                    {
                        "code": sym.code,
                        "exchange": sym.exchange,
                        "asset_type": "stock",
                        "trade_date": str(item.get("trade_date") or td).replace("-", "")[:8],
                        "main_net_wan": main_net_wan,
                        "elg_net_wan": elg_net_wan,
                        "lg_net_wan": lg_net_wan,
                        "md_net_wan": md_net_wan,
                        "sm_net_wan": sm_net_wan,
                        "main_net_pct": main_net_pct,
                        "mf_turnover_wan": mf_turnover_wan,
                        "source": "eastmoney",
                    }
                )

            # 达到总条数或末页不足 page_size 时提前结束翻页
            total = int(data.get("total") or 0)
            if total > 0 and page * self._page_size >= total:
                break
            if len(diff) < self._page_size:
                break
            page += 1

        return all_items
