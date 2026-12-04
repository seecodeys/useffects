"""394 - Municipal-bond summer reinvestment technicals. Muni coupons and maturities are heavily concentrated on Jun 1,
Jul 1 and Aug 1 (fiscal-year conventions of issuers); holders (SMAs, muni funds, retail) reinvest that cash into a market
with thin new supply in summer -> munis richen vs Treasuries around those dates and through June-July. Autumn (Oct)
is the mirror: heavy issuance, low reinvestment. Prior coverage: 209 (Treasury coupon 15th), 280 (MUB month-end bid);
not the muni redemption calendar.
Spread = MUB - IEF (similar duration, ~6-7y), close->close, 1.5bp/side per unit of spread. MUB 2007-09+.
PRE-SPECIFIED VARIANTS:
 M1 long MUB-IEF over the last 2 sessions of May/Jun/Jul + first 3 sessions of Jun/Jul/Aug (around each 1st)
 M2 long MUB-IEF over all of June and July
 M3 short MUB-IEF over all of October
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "394_muni_summer_reinvest"
a, b = lib.get("MUB"), lib.get("IEF")
idx = a.index.intersection(b.index)
idx = idx[idx >= "2007-10-01"]
spr = (a.loc[idx, "cc"] - b.loc[idx, "cc"]).fillna(0)
ym = idx.to_period("M")
fwd = pd.Series(1, index=idx).groupby(ym).cumsum()
bwd = pd.Series(1, index=idx)[::-1].groupby(ym[::-1]).cumsum()[::-1]
m = pd.Series(idx.month, index=idx)
around = (m.isin([5, 6, 7]) & (bwd <= 2)) | (m.isin([6, 7, 8]) & (fwd <= 3))
V = {"M1 long MUB-IEF around Jun1/Jul1/Aug1 (-2..+3 sessions)": around.astype(float),
     "M2 long MUB-IEF all of June+July": m.isin([6, 7]).astype(float),
     "M3 short MUB-IEF all of October": -(m == 10).astype(float)}
for name, pos in V.items():
    res = lib.register(EXP, name, pos, spr, 1.5, "MUB-IEF spread close->close")
    yr = (pos * spr).groupby(idx.year).sum()[lambda x: x != 0] * 1e4
    per = {k: f"n={len(yr.loc[int(x[:4]):int(y[:4])])} {yr.loc[int(x[:4]):int(y[:4])].mean():+.0f}bp/yr hit={(yr.loc[int(x[:4]):int(y[:4])] > 0).mean():.0%}"
           for k, (x, y) in lib.PERIODS.items()}
    print(f"{name:<56} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
