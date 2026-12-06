"""A 股交易日历工具与节假日 JSON 原子导出模块。

所属层级：
    Core 基础设施层。

核心职责与架构约束：
    1. 维护升序去重的开市交易日序列（统一为 ``YYYYMMDD`` 字符串），基于二分查找
       提供 O(log N) 复杂度的前后交易日定位、交易日偏移（``offset_trading_day``）
       及区间交易日/休市日计算；
    2. ``from_parquet`` 在方法内部延迟导入 ``duckdb``，保证 ``bigb-monitor``
       只读取批处理导出的 ``workspace/holidays.json`` 而不触碰任何数据湖重依赖；
    3. ``export_holidays_json`` 采用同目录临时文件 + ``os.replace`` 原子替换写入，
       防止盘中监控进程读到半截 JSON 文件。
"""

from __future__ import annotations

import json
import os
import tempfile
from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta
from pathlib import Path


def _norm_date(d: str) -> str:
    """将 ``YYYYMMDD`` 或 ``YYYY-MM-DD`` 日期字符串统一规范化为 8 位 ``YYYYMMDD``。"""
    s = d.strip().replace("-", "")
    if len(s) != 8 or not s.isdigit():
        raise ValueError(f"invalid date format, expect YYYYMMDD or YYYY-MM-DD: {d!r}")
    return s


class TradingCalendar:
    """A 股交易日历工具类（支持内存构造或从行情湖 Parquet 延迟加载）。"""

    def __init__(self, open_dates: list[str] | None = None) -> None:
        """初始化交易日历。

        Args:
            open_dates: 开市日期字符串列表（允许 ``YYYYMMDD`` 或 ``YYYY-MM-DD``），
                内部会自动规范化、去重并按字典序升序排列，同时建立集合用于 O(1) 开市判断。
        """
        cleaned = sorted({_norm_date(d) for d in (open_dates or [])})
        self._dates = cleaned
        self._date_set = set(cleaned)

    @classmethod
    def from_parquet(
        cls,
        raw_dir: Path,
        exchange: str = "SSE",
    ) -> TradingCalendar:
        """从行情湖 ``trade_cal`` Parquet 文件加载开市日历。

        同时兼容单文件快照（``trade_cal/data.parquet``）与按交易所分区路径
        （``trade_cal/exchange=SSE/data.parquet``），并兼容 ``cal_date`` / ``trade_date``
        两种日期列名以及 DATE / VARCHAR 两种列类型。

        Args:
            raw_dir: 行情湖根目录（对应 ``$BIGB_HOME/data/raw``）。
            exchange: 交易所分区标识，默认 ``"SSE"``（沪深交易日历一致）。

        Raises:
            FileNotFoundError: 指定目录下未找到交易日历 Parquet 文件时抛出。
        """
        # 延迟导入 duckdb，严格维持模块顶层轻量，避免 bigb-monitor 容器引入重依赖
        import duckdb  # lazy import to keep monitor lightweight

        candidates = [
            raw_dir / "trade_cal" / "data.parquet",
            raw_dir / "trade_cal" / f"exchange={exchange}" / "data.parquet",
        ]
        target = next((p for p in candidates if p.exists()), None)
        if target is None:
            raise FileNotFoundError(f"trade_cal parquet not found under {raw_dir}")

        con = duckdb.connect()
        try:
            # 探测实际列名以兼容不同数据源导出的 cal_date / trade_date 结构
            cols = {
                str(r[0])
                for r in con.execute(
                    "DESCRIBE SELECT * FROM read_parquet(?)",
                    [str(target)],
                ).fetchall()
            }
            date_col = "cal_date" if "cal_date" in cols else "trade_date"
            # 同时兼容原生 DATE 与 'YYYYMMDD' 字符串，以及 1/true/t 多种开市布尔表示
            rows = con.execute(
                f"""
                SELECT DISTINCT strftime(
                    COALESCE(
                        TRY_CAST({date_col} AS DATE),
                        TRY_CAST(strptime(CAST({date_col} AS VARCHAR), '%Y%m%d') AS DATE)
                    ),
                    '%Y%m%d'
                )
                FROM read_parquet(?)
                WHERE LOWER(CAST(is_open AS VARCHAR)) IN ('1', 'true', 't')
                ORDER BY 1
                """,
                [str(target)],
            ).fetchall()
        finally:
            con.close()
        return cls([r[0] for r in rows if r[0]])

    @property
    def dates(self) -> list[str]:
        """返回升序排列的全部开市交易日副本（``YYYYMMDD`` 列表）。"""
        return list(self._dates)

    def is_open(self, trade_date: str) -> bool:
        """判断指定日期是否为开市交易日。"""
        return _norm_date(trade_date) in self._date_set

    def prev_trading_day(self, ref_date: str, inclusive: bool = False) -> str | None:
        """查找参考日期之前的最近一个交易日。

        Args:
            ref_date: 参考日期。
            inclusive: 为 ``True`` 时，若 ``ref_date`` 本身是交易日则直接返回它；
                为 ``False`` 时严格返回小于 ``ref_date`` 的最近交易日。

        Returns:
            匹配的 ``YYYYMMDD`` 日期；若超出日历最早范围则返回 ``None``。
        """
        d = _norm_date(ref_date)
        idx = bisect_right(self._dates, d) if inclusive else bisect_left(self._dates, d)
        pos = idx - 1
        return self._dates[pos] if pos >= 0 else None

    def next_trading_day(self, ref_date: str, inclusive: bool = False) -> str | None:
        """查找参考日期之后的最近一个交易日。

        Args:
            ref_date: 参考日期。
            inclusive: 为 ``True`` 时，若 ``ref_date`` 本身是交易日则直接返回它；
                为 ``False`` 时严格返回大于 ``ref_date`` 的最近交易日。

        Returns:
            匹配的 ``YYYYMMDD`` 日期；若超出日历最晚范围则返回 ``None``。
        """
        d = _norm_date(ref_date)
        pos = bisect_left(self._dates, d) if inclusive else bisect_right(self._dates, d)
        return self._dates[pos] if pos < len(self._dates) else None

    def offset_trading_day(self, ref_date: str, offset: int) -> str | None:
        """按交易日步数对参考日期做正向或负向偏移。

        边界语义：
            - 当 ``ref_date`` 为交易日时，直接按索引加减 ``offset``（``offset == 0`` 返回自身）；
            - 当 ``ref_date`` 为休市日时：
              - ``offset > 0``：将下一个交易日视作第 +1 步，再向后走 ``offset - 1`` 步；
              - ``offset < 0``：将上一个交易日视作第 -1 步，再向前走 ``offset + 1`` 步；
              - ``offset == 0``：因休市日非有效交易日，返回 ``None``。
        """
        d = _norm_date(ref_date)
        if d not in self._date_set:
            if offset > 0:
                base = self.next_trading_day(d, inclusive=False)
                if base is None:
                    return None
                idx = self._dates.index(base) + (offset - 1)
            elif offset < 0:
                base = self.prev_trading_day(d, inclusive=False)
                if base is None:
                    return None
                idx = self._dates.index(base) + (offset + 1)
            else:
                return None
        else:
            idx = self._dates.index(d) + offset
        return self._dates[idx] if 0 <= idx < len(self._dates) else None

    def trading_days_between(self, start_date: str, end_date: str) -> list[str]:
        """返回闭区间 ``[start_date, end_date]`` 内的全部交易日列表。"""
        s = _norm_date(start_date)
        e = _norm_date(end_date)
        if e < s:
            return []
        lo = bisect_left(self._dates, s)
        hi = bisect_right(self._dates, e)
        return self._dates[lo:hi]

    def holidays_between(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        *,
        include_weekends: bool = False,
    ) -> list[str]:
        """计算闭区间 ``[start_date, end_date]`` 内的交易所休市日（``YYYYMMDD`` 列表）。

        Args:
            start_date: 起始日期，缺省时取日历首日。
            end_date: 结束日期，缺省时取日历末日。
            include_weekends: 默认 ``False``（仅导出周一至周五中的法定节假日，
                因为监控端可直接通过 ``weekday()`` 判断周末，减小导出文件体积）。
        """
        if not self._dates:
            return []
        s = _norm_date(start_date) if start_date else self._dates[0]
        e = _norm_date(end_date) if end_date else self._dates[-1]
        if e < s:
            return []
        cur = datetime.strptime(s, "%Y%m%d").date()
        end = datetime.strptime(e, "%Y%m%d").date()
        holidays: list[str] = []
        while cur <= end:
            # 默认仅记录工作日中的非开市日（法定假日），减少 holidays.json 冗余条目
            if include_weekends or cur.weekday() < 5:
                ymd = cur.strftime("%Y%m%d")
                if ymd not in self._date_set:
                    holidays.append(ymd)
            cur += timedelta(days=1)
        return holidays

    def export_holidays_json(
        self,
        output_path: str | Path,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        include_weekends: bool = False,
    ) -> list[str]:
        """将休市日列表原子写入为 JSON 数组（供 ``bigb-monitor`` 无 DuckDB 读取）。

        写入过程使用目标同目录下的临时文件 + ``os.replace``，确保 POSIX 原子替换，
        并在写入异常时自动清理残留临时文件。
        """
        holidays = self.holidays_between(
            start_date=start_date,
            end_date=end_date,
            include_weekends=include_weekends,
        )
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(holidays, ensure_ascii=False, indent=2) + "\n"
        # 在目标同目录创建临时文件以保证与目标位于同一文件系统，确保 os.replace 原子生效
        fd, tmp_name = tempfile.mkstemp(prefix=".holidays.", suffix=".tmp", dir=str(out.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(payload)
            os.replace(tmp_name, out)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise
        return holidays


def export_holidays_json(
    calendar: TradingCalendar,
    output_path: str | Path,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    include_weekends: bool = False,
) -> list[str]:
    """模块级便捷函数：原子导出 ``workspace/holidays.json`` 供 ``bigb-monitor`` 使用。"""
    return calendar.export_holidays_json(
        output_path,
        start_date=start_date,
        end_date=end_date,
        include_weekends=include_weekends,
    )
