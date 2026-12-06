from __future__ import annotations

import numpy as np
import pytest

from bigb_stock.eval_lab.workbench_data import simulate_exit
from bigb_stock.signal import DualV2Params, build_exit_plan


def test_dual_v2_params_and_exit_plans() -> None:
    p = DualV2Params()
    assert p.a2_min_price == 4.0
    assert p.a2_min_t_pct_chg == 1.2
    assert p.b2_max_avg_tr_20d == 6.5
    assert p.b2_min_vol_ratio_ma20 == 0.45

    plan_a_e2 = build_exit_plan("A2", "E2")
    assert plan_a_e2["sl_pct"] == -8.0
    assert plan_a_e2["t3_below_ema20_exit"] is True
    assert plan_a_e2["trail_dd_pct"] == 10.0
    assert plan_a_e2["floor_pct"] == 12.0
    assert plan_a_e2["max_hold_days"] == 40

    plan_b_u2 = build_exit_plan("B2", "U2")
    assert plan_b_u2["sl_pct"] is None
    assert plan_b_u2["t3_below_ema20_exit"] is False
    assert plan_b_u2["ma10_close_exit"] is True
    assert plan_b_u2["floor_pct"] == 10.0
    assert plan_b_u2["max_hold_days"] == 50

    with pytest.raises(ValueError):
        build_exit_plan("A2", "UNKNOWN")


def test_simulate_exit_e2_and_u2_paths() -> None:
    o = np.array([0.0, 2.0, 24.0, 18.0, 14.0, 14.0])
    h = np.array([4.0, 30.0, 25.0, 19.0, 15.0, 15.0])
    lo = np.array([-1.0, 1.0, 16.0, 14.0, 13.0, 13.0])
    c = np.array([3.0, 25.0, 18.0, 15.0, 14.0, 14.0])
    ma10 = np.array([0.0, 5.0, 12.0, 18.0, 18.0, 18.0])

    res_e2 = simulate_exit(
        o,
        h,
        lo,
        c,
        ma10,
        rule="E2",
        sl=-8.0,
        t3_below_ema20_exit=False,
        t3_below_ema20_flag=False,
    )
    assert res_e2.split_offset is None
    assert res_e2.sell_offset == 2
    assert pytest.approx(res_e2.net_ret_pct, abs=0.05) == 17.0 - 0.15

    res_u2 = simulate_exit(
        o,
        h,
        lo,
        c,
        ma10,
        rule="U2",
        sl=-8.0,
        t3_below_ema20_exit=False,
        t3_below_ema20_flag=False,
    )
    assert res_u2.split_offset is None
    assert res_u2.sell_offset == 4
    assert "MA10" in res_u2.exit_reason
    assert pytest.approx(res_u2.net_ret_pct, abs=0.05) == 14.0 - 0.15

    res_e4 = simulate_exit(
        o,
        h,
        lo,
        c,
        ma10,
        rule="E4",
        sl=-8.0,
        t3_below_ema20_exit=False,
        t3_below_ema20_flag=False,
    )
    assert res_e4.split_offset == 1
    assert res_e4.sell_offset == 2
