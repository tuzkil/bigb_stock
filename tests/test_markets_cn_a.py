from __future__ import annotations

from datetime import datetime

from bigb_stock.markets import TZ_SHANGHAI, CNAStockMarket


def test_symbol_normalization_and_cross_source_formats() -> None:
    mkt = CNAStockMarket()
    assert mkt.normalize_symbol("600519.SH") == "600519.SH"
    assert mkt.normalize_symbol("sh.600519") == "600519.SH"
    assert mkt.normalize_symbol("sh600519") == "600519.SH"
    assert mkt.normalize_symbol("1.600519") == "600519.SH"
    assert mkt.normalize_symbol("600519") == "600519.SH"

    assert mkt.normalize_symbol("sz.002727") == "002727.SZ"
    assert mkt.normalize_symbol("0.002727") == "002727.SZ"
    assert mkt.normalize_symbol("300750") == "300750.SZ"
    assert mkt.normalize_symbol("830799") == "830799.BJ"
    assert mkt.normalize_symbol("920000") == "920000.BJ"
    assert mkt.normalize_symbol("000001") == "000001.SZ"

    assert mkt.to_baostock("600519.SH") == "sh.600519"
    assert mkt.to_eastmoney("002727.SZ") == "0.002727"
    assert mkt.to_eastmoney("600519.SH") == "1.600519"
    assert mkt.to_tdx("600519.SH") == (1, "600519")
    assert mkt.to_tdx("002727.SZ") == (0, "002727")
    assert mkt.to_tradingview("600519.SH") == "SSE:600519"
    assert mkt.to_tradingview("002727.SZ") == "SZSE:002727"
    assert mkt.to_tradingview("920000.BJ") == "BSE:920000"


def test_board_classification_and_universe() -> None:
    mkt = CNAStockMarket()
    assert mkt.classify_board("600519.SH") == "main_board"
    assert mkt.classify_board("002727.SZ") == "main_board"
    assert mkt.classify_board("300750.SZ") == "chinext"
    assert mkt.classify_board("688001.SH") == "star"
    assert mkt.classify_board("830799.BJ") == "bse"
    assert mkt.classify_board("920000.BJ") == "bse"
    assert mkt.classify_board("000001.SH") == "other"

    assert mkt.is_eligible_universe("600519.SH", main_board_only=True) is True
    assert mkt.is_eligible_universe("300750.SZ", main_board_only=True) is False
    assert mkt.is_eligible_universe("300750.SZ", main_board_only=False) is True
    assert mkt.is_eligible_universe("920000.BJ", main_board_only=False) is False
    assert mkt.is_eligible_universe("T600018.SH", main_board_only=True) is False
    assert mkt.is_eligible_universe("T600018.SH", main_board_only=False) is False


def test_exact_limit_price_rounding_and_t1_buyability() -> None:
    mkt = CNAStockMarket()
    # 10.05 * 1.10 = 11.055 -> half-up to cent 11.06
    lim = mkt.calc_limit_prices(10.05, "002727.SZ", is_st=False)
    assert lim.limit_up == 11.06
    assert lim.limit_down == 9.05
    assert lim.limit_pct == 10.0

    # ST 5%
    st_lim = mkt.calc_limit_prices(10.00, "600519.SH", is_st=True)
    assert st_lim.limit_up == 10.50
    assert st_lim.limit_down == 9.50

    # STAR 20%
    star_lim = mkt.calc_limit_prices(10.00, "688001.SH", is_st=False)
    assert star_lim.limit_up == 12.00

    # BSE 30%
    bse_lim = mkt.calc_limit_prices(10.00, "920000.BJ", is_st=False)
    assert bse_lim.limit_up == 13.00
    assert bse_lim.limit_down == 7.00
    assert bse_lim.limit_pct == 30.0

    # One-price limit-up is unbuyable
    ok, reason = mkt.is_t1_buyable(11.06, 11.06, 11.06, 11.06, 10.05, "002727.SZ")
    assert ok is False
    assert reason == "one_price_limit_up"

    # Suspended is unbuyable
    ok2, reason2 = mkt.is_t1_buyable(0.0, 0.0, 0.0, 0.0, 10.05, "002727.SZ")
    assert ok2 is False
    assert reason2 == "invalid_or_suspended"

    # Normal gap up is buyable
    ok3, reason3 = mkt.is_t1_buyable(10.35, 11.06, 10.20, 10.95, 10.05, "002727.SZ")
    assert ok3 is True
    assert reason3 == "buyable"


def test_trading_session_windows() -> None:
    mkt = CNAStockMarket()
    assert mkt.is_auction_window(datetime(2026, 11, 24, 9, 25, tzinfo=TZ_SHANGHAI)) is True
    assert mkt.is_auction_window(datetime(2026, 11, 24, 9, 31, tzinfo=TZ_SHANGHAI)) is False
    assert mkt.is_continuous_trading(datetime(2026, 11, 24, 10, 15, tzinfo=TZ_SHANGHAI)) is True
    assert mkt.is_continuous_trading(datetime(2026, 11, 24, 12, 15, tzinfo=TZ_SHANGHAI)) is False
    assert mkt.is_continuous_trading(datetime(2026, 11, 24, 14, 45, tzinfo=TZ_SHANGHAI)) is True


def test_st_20260706_switch_bse_rounding_and_ipo_no_limit_windows() -> None:
    from bigb_stock.review.levels import compute_objective_anchors
    from bigb_stock.signal.features import count_limit_up_streak

    mkt = CNAStockMarket()

    # 1. 主板 ST/*ST 2026-07-06 新旧制度分界（前 5%，生效日及之后 10%），未股改 S 股维持 5%
    st_old = mkt.calc_limit_prices(10.00, "600519.SH", is_st=True, trade_date="20260703")
    assert (st_old.limit_up, st_old.limit_down, st_old.limit_pct, st_old.no_limit) == (10.50, 9.50, 5.0, False)
    st_new = mkt.calc_limit_prices(10.00, "600519.SH", is_st=True, trade_date="20260706")
    assert (st_new.limit_up, st_new.limit_down, st_new.limit_pct, st_new.no_limit) == (11.00, 9.00, 10.0, False)
    s_share = mkt.calc_limit_prices(10.00, "600182.SH", is_st=False, trade_date="20261204", name="S佳通")
    assert (s_share.limit_up, s_share.limit_down, s_share.limit_pct) == (10.50, 9.50, 5.0)

    # 2. 北交所 ±30% 单边收敛截断（涨停向下舍、跌停向上入）
    bse_round = mkt.calc_limit_prices(10.03, "920000.BJ", is_st=False, trade_date="20261204")
    assert (bse_round.limit_up, bse_round.limit_down, bse_round.limit_pct) == (13.03, 7.03, 30.0)

    # 3. 全面注册制沪深主板/创业板/科创板新股：上市前 5 个交易日（跨节假日按交易日历精确计数）不设涨跌幅，第 6 日恢复
    cal_with_holiday = ["20260929", "20260930", "20261008", "20261009", "20261012", "20261013"]
    for d_idx, td in enumerate(cal_with_holiday[:5], start=1):
        assert mkt.is_ipo_no_limit_day("603999.SH", td, list_date="20260929", trading_dates=cal_with_holiday) is True, d_idx
        lim = mkt.calc_limit_prices(20.0 if d_idx > 1 else 0.0, "603999.SH", trade_date=td, list_date="20260929", trading_dates=cal_with_holiday)
        assert lim.no_limit is True and lim.limit_up is None and lim.limit_down is None and lim.limit_pct is None
    # 第 6 个交易日恢复 ±10%
    lim_d6 = mkt.calc_limit_prices(20.0, "603999.SH", trade_date="20261013", list_date="20260929", trading_dates=cal_with_holiday)
    assert (lim_d6.limit_up, lim_d6.limit_down, lim_d6.limit_pct, lim_d6.no_limit) == (22.0, 18.0, 10.0, False)

    # 创业板与科创板第 5 日不设涨跌幅，第 6 日恢复 ±20%
    assert mkt.calc_limit_prices(20.0, "301999.SZ", trade_date="20261012", list_date="20260929", trading_dates=cal_with_holiday).no_limit is True
    assert mkt.calc_limit_prices(20.0, "301999.SZ", trade_date="20261013", list_date="20260929", trading_dates=cal_with_holiday).limit_pct == 20.0
    assert mkt.calc_limit_prices(20.0, "688999.SH", trade_date="20261012", list_date="20260929", trading_dates=cal_with_holiday).no_limit is True
    assert mkt.calc_limit_prices(20.0, "688999.SH", trade_date="20261013", list_date="20260929", trading_dates=cal_with_holiday).limit_pct == 20.0

    # 4. 北交所新股仅上市首日不设涨跌幅，第 2 日起 ±30%
    assert mkt.calc_limit_prices(0.0, "920999.BJ", trade_date="20260929", list_date="20260929", trading_dates=cal_with_holiday).no_limit is True
    bse_d2 = mkt.calc_limit_prices(10.0, "920999.BJ", trade_date="20260930", list_date="20260929", trading_dates=cal_with_holiday)
    assert (bse_d2.limit_up, bse_d2.limit_down, bse_d2.limit_pct, bse_d2.no_limit) == (13.0, 7.0, 30.0, False)

    # 5. 历史核准制主板（2023-04-10 前上市）第 2 日起即为 ±10%，无 5 日无涨跌幅期
    hist_mb = mkt.calc_limit_prices(10.0, "603001.SH", trade_date="20220602", list_date="20220601")
    assert (hist_mb.limit_up, hist_mb.limit_down, hist_mb.no_limit) == (11.0, 9.0, False)

    # 6. T+1 可买性：新股无限制窗口内高开一字不应误判涨停；2026-07-06 起 5% 一字板不触发旧版疑似 ST 5% 拦截
    ok_ipo, reason_ipo = mkt.is_t1_buyable(
        28.0, 28.0, 28.0, 28.0, 20.0, "603999.SH",
        trade_date="20260930", list_date="20260929", trading_dates=cal_with_holiday,
    )
    assert (ok_ipo, reason_ipo) == (True, "buyable")
    ok_post, reason_post = mkt.is_t1_buyable(10.50, 10.50, 10.50, 10.50, 10.00, "600519.SH", is_st=False, trade_date="20261204")
    assert (ok_post, reason_post) == (True, "buyable")
    ok_pre, reason_pre = mkt.is_t1_buyable(10.50, 10.50, 10.50, 10.50, 10.00, "600519.SH", is_st=False, trade_date="20260703")
    assert (ok_pre, reason_pre) == (False, "suspected_st_one_price_up")

    # 7. 连板计数与复盘锚点正确识别 2026-07-06 主板 ST 10% 与新股无涨跌幅窗口
    assert count_limit_up_streak([10.50], [10.00], [1000.0], "600519.SH", st_flags=[True], trade_dates=["20260703"]) == 1
    assert count_limit_up_streak([10.50], [10.00], [1000.0], "600519.SH", st_flags=[True], trade_dates=["20260706"]) == 0
    assert count_limit_up_streak([11.00], [10.00], [1000.0], "600519.SH", st_flags=[True], trade_dates=["20260706"]) == 1
    assert count_limit_up_streak(
        [25.0], [20.0], [1000.0], "603999.SH",
        trade_dates=["20260930"], list_date="20260929", trading_dates=cal_with_holiday,
    ) == 0

    bars_st = [{"trade_date": "20261204", "open": 9.8, "high": 10.2, "low": 9.7, "close": 10.0}]
    anc = compute_objective_anchors(bars_st, "600519.SH", is_st=True)
    assert anc["next_limit_up"] == 11.0 and anc["next_limit_down"] == 9.0 and anc["next_no_limit"] is False
    anc_ipo = compute_objective_anchors(
        [{"trade_date": "20260930", "open": 21.0, "high": 24.0, "low": 20.5, "close": 23.0, "list_date": "20260929"}],
        "603999.SH",
        trading_dates=cal_with_holiday,
    )
    assert anc_ipo["next_limit_up"] is None and anc_ipo["next_limit_down"] is None and anc_ipo["next_no_limit"] is True
