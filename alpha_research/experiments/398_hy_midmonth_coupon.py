"""398 - High-yield mid-month coupon reinvestment. HY bonds pay semi-annual coupons concentrated on the 1st and 15th;
the month-start bucket coincides with the (already-tested) month-end index-extension bid, but the 15th is a separate
cash wave that HY funds/SMAs must reinvest. Hypothesis: HYG outperforms duration-matched Treasuries (IEF, beta 0.3)
over the sessions starting on/after the 15th. Prior: 209 (Treasury 15th reinvestment, TLT/IEF), 362 (MBS payment
days) - not credit. Spread HYG - 0.3*IEF, close->close, 2bp/side.
PRE-SPECIFIED VARIANTS:
 H1 long spread over the first 3 sessions dated on/after the 15th
 H2 long spread over the 2 sessions before the 15th (pre-positioning)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "398_hy_midmonth_coupon"
a, b = lib.get("HYG"), lib.get("IEF")
idx = a.index.intersection(b.index)
spr = (a.loc[idx, "cc"] - 0.3 * b.loc[idx, "cc"]).fillna(0)
ym = idx.to_period("M")
after = pd.Series(idx.day >= 15, index=idx)
k = after.astype(int).groupby(ym).cumsum()            # 1,2,3... from first session on/after the 15th
before = pd.Series(idx.day < 15, index=idx)
kb = before[::-1].astype(int).groupby(ym[::-1]).cumsum()[::-1]   # 1 = last session before the 15th
V = {"H1 long HYG-0.3IEF first 3 sessions on/after 15th": (after & (k <= 3)).astype(float),
     "H2 long HYG-0.3IEF 2 sessions before 15th": (before & (kb <= 2)).astype(float)}
for name, pos in V.items():
    res = lib.register(EXP, name, pos, spr, 2.0, "HYG-0.3*IEF close->close")
    print(f"{name:<52} {lib.fmt(res)} gate={lib.passes_gate(res)}")
