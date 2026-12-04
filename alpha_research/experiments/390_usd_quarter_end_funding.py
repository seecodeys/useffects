"""390 - Quarter-end / year-end USD funding squeeze. Foreign (esp. Japanese/European) banks window-dress balance sheets at
quarter-ends; FX-swap and repo dealers shrink, so USD funding via FX swaps gets expensive (the "turn") and some
borrowers buy USD spot to cover -> USD bid into quarter-end, unwinds after. G-SIB constraints make year-end strongest.
Prior coverage: 176 (Treasury window dressing, TLT), 197 (month-end FX hedge rebalancing sign rule) - nothing on a plain
USD bid into quarter-end. UUP (USD index ETF, 2007+), close->close, 2bp/side.
PRE-SPECIFIED VARIANTS:
 V1 long UUP over the last 5 sessions of each calendar quarter
 V2 long UUP over the last 5 sessions of December only
 V3 short UUP over the first 3 sessions of each new quarter (unwind)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "390_usd_quarter_end_funding"
u = lib.get("UUP")
idx = u.index
ym = idx.to_period("M")
fwd = pd.Series(1, index=idx).groupby(ym).cumsum()
bwd = pd.Series(1, index=idx)[::-1].groupby(ym[::-1]).cumsum()[::-1]
qend = pd.Series(idx.month % 3 == 0, index=idx)
qstart = pd.Series(idx.month % 3 == 1, index=idx)
dec = pd.Series(idx.month == 12, index=idx)
last_full = idx[-1].to_period("M")
complete = pd.Series(ym < last_full, index=idx)

V = {"V1 long UUP last 5 sessions of each quarter": ((qend & (bwd <= 5) & complete).astype(float)),
     "V2 long UUP last 5 sessions of December": ((dec & (bwd <= 5) & complete).astype(float)),
     "V3 short UUP first 3 sessions of new quarter": (-(qstart & (fwd <= 3)).astype(float))}
for name, pos in V.items():
    res = lib.register(EXP, name, pos, u["cc"].fillna(0), 2.0, "UUP close->close; window known in advance")
    yr = (pos * u["cc"]).groupby([idx.year, (idx.month - 1) // 3]).sum()
    yr = yr[yr != 0] * 1e4
    per = {}
    for k, (a, b) in lib.PERIODS.items():
        e = yr.loc[int(a[:4]):int(b[:4])]
        if len(e):
            per[k] = f"n={len(e)} {e.mean():+.1f}bp hit={(e > 0).mean():.0%}"
    print(f"{name:<46} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
