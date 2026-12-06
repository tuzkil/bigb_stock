"""本地行情湖 Parquet 到业务库 ``stocks_dim`` 股票维表的单向只读同步模块。

所属层级：第一层（行情湖 Parquet）向第三层（PostgreSQL 业务单库）的维度数据同步桥接层。
核心数据流与架构约束：
1. 仅以临时内存 DuckDB 连接只读扫描 ``raw_dir`` 下的权威 Parquet 文件，绝不写回行情湖；
2. 必选主表 ``stock_basic/data.parquet`` 提供基础证券列表，并按需左连接可选的申万行业分类
   （``sw_classify`` / ``sw_members``）与公司地理信息（``stock_company``）；
3. 全部证券统一经 ``SymbolNormalizer`` 规范化为 ``(code, exchange)`` 联合键后批量 upsert 至 ``stocks_dim``，
   为 ``watch_items`` 外键约束与前端模糊搜索提供完整维度支撑。
"""

from __future__ import annotations

from pathlib import Path

from bigb_stock.core.symbols import SymbolNormalizer
from bigb_stock.storage_pg.repo import BigBRepository, StockDimRecord


def sync_stocks_dim_from_parquet(
    repo: BigBRepository,
    raw_dir: str | Path,
    *,
    include_delisted: bool = True,
) -> dict[str, int]:
    """从本地权威 Parquet 行情湖刷新业务库 ``stocks_dim`` 股票维表。

    读取必选表 ``stock_basic/data.parquet``，并按文件存在性可选合并 ``sw_members``、
    ``sw_classify`` 与 ``stock_company`` 补充申万一级行业与省市地域字段。

    Args:
        repo: 目标业务仓储实例（支持 PostgreSQL 与内存仓储）。
        raw_dir: 本地行情湖根目录路径（通常为 ``$BIGB_HOME/data/raw``）。
        include_delisted: 是否包含退市（``D``）和暂停上市（``P``）股票；默认 ``True`` 以支持历史复盘案例关联。

    Returns:
        同步统计字典，包含 ``total``（写入总条数）、``listed``（在市数）、``delisted``（非在市数）、
        ``with_sw_l1``（含申万一级行业数）与 ``with_company``（含省市信息数）。

    Raises:
        FileNotFoundError: 当必选主表 ``stock_basic/data.parquet`` 不存在时抛出。
    """
    # 延迟导入 duckdb，避免被仅需轻量依赖的组件（如 bigb-monitor）在模块导入阶段拉起重依赖
    import duckdb

    root = Path(raw_dir)
    basic_path = root / "stock_basic" / "data.parquet"
    if not basic_path.exists():
        raise FileNotFoundError(f"stock_basic parquet not found: {basic_path}")

    # 使用无状态内存 DuckDB 实例只读查询 Parquet，不占用或锁住持久化 catalog.duckdb
    con = duckdb.connect()
    try:
        # 步骤 1：读取可选申万分类字典（index_code -> 中文行业名称）
        sw_names: dict[str, str] = {}
        sw_classify_path = root / "sw_classify" / "data.parquet"
        if sw_classify_path.exists():
            rows = con.execute(
                "SELECT index_code, industry_name FROM read_parquet(?) WHERE index_code IS NOT NULL",
                [str(sw_classify_path)],
            ).fetchall()
            for idx_code, ind_name in rows:
                if idx_code and ind_name:
                    sw_names[str(idx_code).strip()] = str(ind_name).strip()

        # 步骤 2：读取可选申万成分映射，按“未剔除(out_date为空) > 最新标识(is_new='Y') > 纳入日期倒序”
        # 排序后为每只 (code, exchange) 仅保留首条最新有效归属，避免历史调出记录覆盖当前行业
        sw_by_stock: dict[tuple[str, str], str] = {}
        sw_members_path = root / "sw_members" / "data.parquet"
        if sw_members_path.exists():
            rows = con.execute(
                """
                SELECT code, exchange, index_code, out_date, is_new, in_date
                FROM read_parquet(?)
                WHERE code IS NOT NULL AND exchange IS NOT NULL AND index_code IS NOT NULL
                ORDER BY
                    CASE WHEN out_date IS NULL OR TRIM(CAST(out_date AS VARCHAR)) = '' THEN 0 ELSE 1 END,
                    CASE WHEN UPPER(CAST(is_new AS VARCHAR)) = 'Y' THEN 0 ELSE 1 END,
                    COALESCE(CAST(in_date AS VARCHAR), '') DESC
                """,
                [str(sw_members_path)],
            ).fetchall()
            for code, exch, idx_code, _out_d, _is_new, _in_d in rows:
                key = (str(code).strip(), str(exch).strip().upper())
                if key in sw_by_stock:
                    continue
                idx_str = str(idx_code).strip()
                # 优先映射为可读申万中文行业名，字典缺失时退化保留指数代码
                sw_by_stock[key] = sw_names.get(idx_str, idx_str)

        # 步骤 3：读取可选上市公司基本信息，提取注册省份与城市
        company_by_stock: dict[tuple[str, str], tuple[str, str]] = {}
        company_path = root / "stock_company" / "data.parquet"
        if company_path.exists():
            rows = con.execute(
                """
                SELECT code, exchange, province, city
                FROM read_parquet(?)
                WHERE code IS NOT NULL AND exchange IS NOT NULL
                """,
                [str(company_path)],
            ).fetchall()
            for code, exch, prov, city in rows:
                key = (str(code).strip(), str(exch).strip().upper())
                company_by_stock[key] = (
                    str(prov).strip() if prov is not None else "",
                    str(city).strip() if city is not None else "",
                )

        # 步骤 4：读取权威股票基础列表，按 (code, exchange) 确定性排序
        basic_rows = con.execute(
            """
            SELECT code, exchange, board, name, area, industry, list_status, list_date
            FROM read_parquet(?)
            WHERE code IS NOT NULL AND exchange IS NOT NULL
            ORDER BY code, exchange
            """,
            [str(basic_path)],
        ).fetchall()
    finally:
        # 读取完毕立即关闭内存 DuckDB 连接，释放 Parquet 扫描缓冲
        con.close()

    records: list[StockDimRecord] = []
    listed_cnt = 0
    delisted_cnt = 0
    with_sw_cnt = 0
    with_company_cnt = 0

    # 步骤 5：逐条执行枚举清洗、证券联合键标准化、日期格式规整与维度字段拼接
    for code, exch, board, name, area, industry, list_status, list_date in basic_rows:
        status = str(list_status or "L").strip().upper()
        # 异常或缺失上市状态按在市('L')兜底，满足 stocks_dim 的 list_status CHECK 约束
        if status not in {"L", "D", "P"}:
            status = "L"
        if not include_delisted and status != "L":
            continue
        # 通过统一证券标准化器校验代码与交易所合法性，跳过无法识别的异常记录
        try:
            sym = SymbolNormalizer.normalize(str(code).strip(), exchange=str(exch).strip().upper())
        except ValueError:
            continue

        key = (sym.code, sym.exchange)
        sw_l1 = sw_by_stock.get(key, "")
        prov, city = company_by_stock.get(key, ("", ""))
        if sw_l1:
            with_sw_cnt += 1
        if prov or city:
            with_company_cnt += 1
        if status == "L":
            listed_cnt += 1
        else:
            delisted_cnt += 1

        # 上市日期严格归一化为 8 位 YYYYMMDD；不符合格式的脏值置为 None 以满足数据库正则约束
        ld_clean: str | None = None
        if list_date is not None and str(list_date).strip():
            cand = str(list_date).strip().replace("-", "")[:8]
            if len(cand) == 8 and cand.isdigit():
                ld_clean = cand

        # 板块字段若缺失或不在合法枚举内，回退使用 SymbolNormalizer 按代码号段推断的结果
        resolved_board = str(board).strip() if board else sym.board
        if resolved_board not in {"main", "chinext", "star", "bse"}:
            resolved_board = sym.board

        records.append(
            StockDimRecord(
                code=sym.code,
                exchange=sym.exchange,
                full_code=sym.full_code,
                name=str(name or "").strip(),
                industry=str(industry or "").strip(),
                sw_industry_l1=sw_l1,
                area=str(area or "").strip(),
                province=prov,
                city=city,
                board=resolved_board,
                list_status=status,
                list_date=ld_clean,
            )
        )

    # 批量幂等写入业务库 stocks_dim，并返回覆盖率统计
    upserted = repo.upsert_stocks_dim(records)
    return {
        "total": upserted,
        "listed": listed_cnt,
        "delisted": delisted_cnt,
        "with_sw_l1": with_sw_cnt,
        "with_company": with_company_cnt,
    }
