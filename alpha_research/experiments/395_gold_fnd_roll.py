"""395 - COMEX gold first-notice-day roll pressure. Speculative/CTA longs in the active gold contract (Feb, Apr, Jun,
Aug, Dec) must roll or liquidate before First Notice Day (last business day of the month before delivery). The roll is
concentrated in the ~5 sessions before FND; if front-month selling is not fully absorbed by the calendar spread, spot-
linked GLD softens into FND and recovers after. Prior coverage: 226 (risk-parity month-end gold), 346 (PM fix), 037/115
(equity/LETF rolls) - not the COMEX metals delivery cycle.
GLD close->close, 2005+ (GLD inception Nov-2004), 2bp/side.
PRE-SPECIFIED VARIANTS:
 G1 short GLD over the last 5 sessions of Jan/Mar/May/Jul/Nov (pre-FND roll window)
 G2 long GLD over the first 3 sessions of Feb/Apr/Jun/Aug/Dec (post-FND recovery)
 G3 short GLD over the last 5 sessions of Nov only (Dec = largest open interest)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "395_gold_fnd_roll"
g = lib.get("GLD")
idx = g.index[g.index >= "2005-01-01"]
r = g.loc[idx, "cc"].fillna(0)
ym = idx.to_period("M")
fwd = pd.Series(1, index=idx).groupby(ym).cumsum()
bwd = pd.Series(1, index=idx)[::-1].groupby(ym[::-1]).cumsum()[::-1]
m = pd.Series(idx.month, index=idx)
complete = pd.Series(ym < idx[-1].to_period("M"), index=idx)
V = {"G1 short GLD last 5 sessions pre-FND (Jan/Mar/May/Jul/Nov)": -(m.isin([1, 3, 5, 7, 11]) & (bwd <= 5) & complete).astype(float),
     "G2 long GLD first 3 sessions of Feb/Apr/Jun/Aug/Dec": (m.isin([2, 4, 6, 8, 12]) & (fwd <= 3)).astype(float),
     "G3 short GLD last 5 sessions of Nov": -((m == 11) & (bwd <= 5) & complete).astype(float)}
for name, pos in V.items():
    res = lib.register(EXP, name, pos, r, 2.0, "GLD close->close")
    ev = (pos * r).groupby([idx.year, idx.month]).sum()
    ev = ev[ev != 0] * 1e4
    per = {}
    for k, (a, b) in lib.PERIODS.items():
        e = ev.loc[int(a[:4]):int(b[:4])]
        if len(e):
            per[k] = f"n={len(e)} {e.mean():+.1f}bp hit={(e > 0).mean():.0%}"
    print(f"{name:<60} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
