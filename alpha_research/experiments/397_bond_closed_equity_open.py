"""397 - Bond-market-closed / equity-open days (Columbus Day, Veterans Day; SIFMA closes cash Treasuries, NYSE open).
With the cash bond market shut, balanced/risk-parity rebalancers, dealer duration hedgers and Treasury-funded leverage
are mostly idle; equity volume is thin and dominated by retail/systematic flows. Hypothesis: the missing
institutional (net-selling/hedging) flow leaves a positive equity drift that day, and the deferred rebalancing trades
print the next session (mild reversal). Not covered before (no SIFMA-calendar test in the log).
Dates: Columbus = 2nd Monday of October; Veterans = Nov 11 (Mon-Fri; Sunday -> Monday 12th). SPY close->close, 2bp/side.
PRE-SPECIFIED VARIANTS:
 B1 long SPY on bond-closed equity-open days
 B2 short SPY on the following session (deferred rebalancing catch-up)
 B3 long IWM on bond-closed days (retail-heavy small caps)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "397_bond_closed_equity_open"
days = []
for y in range(1993, 2027):
    oct1 = pd.Timestamp(y, 10, 1)
    first_mon = oct1 + pd.Timedelta(days=(0 - oct1.weekday()) % 7)
    days.append(first_mon + pd.Timedelta(days=7))
    v = pd.Timestamp(y, 11, 11)
    if v.weekday() == 6:
        v = v + pd.Timedelta(days=1)
    if v.weekday() < 5:
        days.append(v)
days = pd.DatetimeIndex(days)
for sym, tag_specs in [("SPY", [("B1", 0, 1), ("B2", 1, -1)]), ("IWM", [("B3", 0, 1)])]:
    d = lib.get(sym)
    idx = d.index
    r = d["cc"].fillna(0)
    hit = idx.isin(days)
    for tag, lag, sgn in tag_specs:
        flag = pd.Series(hit, index=idx).shift(lag, fill_value=False).astype(float)
        pos = sgn * flag
        name = f"{tag} {'long' if sgn > 0 else 'short'} {sym} {'bond-closed day' if lag == 0 else 'day after bond-closed day'}"
        res = lib.register(EXP, name, pos, r, 2.0, "SIFMA bond-closed/NYSE-open days")
        ev = (pos * r)[pos != 0] * 1e4
        per = {k: f"n={len(ev.loc[a:b])} {ev.loc[a:b].mean():+.1f}bp hit={(ev.loc[a:b] > 0).mean():.0%}" for k, (a, b) in lib.PERIODS.items()}
        print(f"{name:<44} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
