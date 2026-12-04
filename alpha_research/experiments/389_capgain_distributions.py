"""389 - December mutual-fund capital-gains distributions. Active equity mutual funds pay realised capital gains once a
year, with ex/pay dates clustered in the 2nd-3rd week of December. Funds must raise cash for the part not reinvested
(taxable holders taking cash, plus redemptions timed around ex-dates to dodge the distribution), so they sell in the
days around ex/pay; reinvested/redeployed money comes back after pay date. Active funds are over-weight small caps,
so the pressure should be larger in IWM than SPY.
Window (pre-specified, calendar-based): December trading days 6-12 (approx Dec 8-18) = "distribution week(s)".
PRE-SPECIFIED VARIANTS (close->close, entered at prior close; 0.5bp/side SPY, 1bp IWM):
 V1 short SPY on December trading days 6-12
 V2 short IWM on December trading days 6-12
 V3 long IWM on December trading days 13-17 (redeployment after pay date)
Prior coverage: 026/327 holiday weeks, 342 Oct-31 fund year-end; nothing on the mid-December distribution window.
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "389_capgain_distributions"


def dec_rank(idx):
    s = pd.Series(1, index=idx)
    ym = idx.to_period("M")
    return s.groupby(ym).cumsum().where(idx.month == 12, 0)


for name, sym, lo, hi, sg, c in [("V1 short SPY Dec trading days 6-12", "SPY", 6, 12, -1, 0.5),
                                 ("V2 short IWM Dec trading days 6-12", "IWM", 6, 12, -1, 1.0),
                                 ("V3 long IWM Dec trading days 13-17", "IWM", 13, 17, 1, 1.0)]:
    d = lib.get(sym)
    rk = dec_rank(d.index)
    pos = ((rk >= lo) & (rk <= hi)).astype(float) * sg
    res = lib.register(EXP, name, pos, d["cc"].fillna(0), c, "calendar window, close->close")
    yr = (pos * d["cc"]).groupby(d.index.year).sum()[lambda x: x != 0] * 1e4
    per = {k: f"{yr.loc[int(a[:4]):int(b[:4])].mean():+.0f}bp/yr hit={(yr.loc[int(a[:4]):int(b[:4])] > 0).mean():.0%}"
           for k, (a, b) in lib.PERIODS.items()}
    print(f"{name:<40} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
