"""392 - Japanese fiscal-year-end (Mar 31) / half-year-end (Sep 30) repatriation in USDJPY. Japanese lifers, banks and
exporters convert foreign income/gains to yen and raise hedge ratios into book closes, then resume foreign buying in the
new fiscal period (lifers' April/October investment plans). Prediction: yen strengthens (USDJPY falls) into Mar/Sep-end,
weakens in the first sessions of Apr/Oct. 028 tested EWJ equity window dressing only, not the currency.
HistData USDJPY 1-min, level at 16:00 NY on US trading days, 2001-2022. 1bp per side per event.
PRE-SPECIFIED VARIANTS:
 Y1 short USDJPY over the last 10 US sessions of March and September
 Y2 short USDJPY over the last 10 US sessions of March only (full FY end)
 Y3 long USDJPY over the first 5 US sessions of April and October
"""
import os, sys, importlib
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib
sys.path.insert(0, os.path.join(lib.HERE, "experiments"))
fx = importlib.import_module("003_overnight_fx")

EXP = "392_yen_fy_repatriation"
D = lib.get("SPY").loc["2000-12-01":"2022-12-31"].index
px = fx.ny_minute_close("USDJPY", range(2000, 2023))
lv = fx.level_at(px, D, 16, 0, 20).ffill()
r = lv.pct_change().fillna(0)
ym = D.to_period("M")
fwd = pd.Series(1, index=D).groupby(ym).cumsum()
bwd = pd.Series(1, index=D)[::-1].groupby(ym[::-1]).cumsum()[::-1]
m = pd.Series(D.month, index=D)

V = {"Y1 short USDJPY last 10 sessions of Mar+Sep": (-(m.isin([3, 9]) & (bwd <= 10)).astype(float)),
     "Y2 short USDJPY last 10 sessions of Mar": (-((m == 3) & (bwd <= 10)).astype(float)),
     "Y3 long USDJPY first 5 sessions of Apr+Oct": ((m.isin([4, 10]) & (fwd <= 5)).astype(float))}
for name, pos in V.items():
    pos = pos.loc["2001-01-01":]
    rr = r.loc[pos.index]
    res = lib.register(EXP, name, pos, rr, 0.5, "HistData USDJPY 16:00 NY")
    ev = (pos * rr).groupby([pos.index.year, pos.index.month]).sum()
    ev = ev[ev != 0] * 1e4
    per = {}
    for k, (a, b) in lib.PERIODS.items():
        e = ev.loc[int(a[:4]):int(b[:4])]
        per[k] = f"n={len(e)} {e.mean():+.1f}bp hit={(e > 0).mean():.0%}"
    print(f"{name:<46} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
