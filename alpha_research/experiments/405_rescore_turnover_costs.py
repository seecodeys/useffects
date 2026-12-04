"""405 - Re-score of 2026-12-04 multi-day calendar experiments with TURNOVER-based costs.
lib.register/evaluate charge 2*cost_bp on every held day (designed for open->close day trades). For multi-day
close->close windows that charges the round trip every day; PROTOCOL says multi-day holds use turnover costs
(lib.backtest_weights). This script re-runs each experiment with lib.register intercepted, rebuilds
net = pos*ret - |diff(pos)|*cost_bp, and registers it (cost 0 inside register) under '<exp>__turnover'.
Same positions, same pre-specified variants; only the cost convention changes. Every row is registered (test count
grows honestly). Experiments that already passed a pre-netted series (391, 393) or single-day holds are skipped.
"""
import os, sys, runpy
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

FILES = ["389_capgain_distributions", "390_usd_quarter_end_funding", "392_yen_fy_repatriation",
         "394_muni_summer_reinvest", "395_gold_fnd_roll", "396_uso_ung_roll_frontrun", "398_hy_midmonth_coupon",
         "399_cny_liquidity_cycle", "400_korea_yearend_dividend", "401_japan_div_reinvest_cumdate",
         "402_australia_fy_end", "403_isa_rrsp_deadlines", "404_euro_dividend_season_fx"]
captured = []
real_register = lib.register
def fake(exp, variant, pos, ret, cost_bp=0.5, notes=""):
    captured.append((exp, variant, pos.copy(), ret.copy(), cost_bp))
    return lib.split_eval(pos, ret, cost_bp) | {"experiment": exp}
lib.register = fake
devnull = open(os.devnull, "w")
for f in FILES:
    so = sys.stdout; sys.stdout = devnull
    try:
        runpy.run_path(os.path.join(lib.HERE, "experiments", f + ".py"), run_name="__main__")
    finally:
        sys.stdout = so
lib.register = real_register
print(f"captured {len(captured)} variants")
for exp, variant, pos, ret, c in captured:
    pos = pos.reindex(ret.index).fillna(0)
    # register() scores pos*ret; pass |pos| and a per-unit net return so that |pos|*ret_eff = turnover-netted pnl.
    # Round trip (2*c per unit) is charged on each window's entry day, so the exit leg is not lost on a flat day.
    entry = (pos != 0) & (pos != pos.shift(1).fillna(0))
    ret_eff = np.sign(pos) * ret.fillna(0) - entry.astype(float) * 2 * c / 1e4
    res = lib.register(exp + "__turnover", variant, pos.abs(), ret_eff, 0.0, f"turnover-cost re-score, {c}bp/side")
    flag = "  <== GATE" if lib.passes_gate(res) else ""
    print(f"{exp[:28]:<28} {variant[:50]:<50} tr t={res['train_t']:+.2f} va t={res['valid_t']:+.2f} "
          f"va SR={res['valid_sharpe']:+.2f} bp={res['valid_bp_per_trade']:+.1f}{flag}")
