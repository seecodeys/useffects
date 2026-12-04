"""402 - Australian fiscal-year end (Jun 30): tax-loss selling into June, then super-contribution inflows in July.
Australian investors realise capital losses before Jun 30 (CGT year), and concessional super contributions (cap
deadline Jun 30) arrive at funds in late June/July and are invested in July. Hypothesis: EWA lags SPY over the last
sessions of June and outperforms in early July. Prior: none on Australian FY (393 was super FX hedging at month-ends).
Spread EWA - SPY close->close, 2bp/side, 2001+.
PRE-SPECIFIED VARIANTS:
 A1 short EWA-SPY over the last 7 US sessions of June
 A2 long EWA-SPY over the first 7 US sessions of July
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "402_australia_fy_end"
a, b = lib.get("EWA"), lib.get("SPY")
idx = a.index.intersection(b.index)
idx = idx[idx >= "2001-01-01"]
spr = (a.loc[idx, "cc"] - b.loc[idx, "cc"]).fillna(0)
ym = idx.to_period("M")
fwd = pd.Series(1, index=idx).groupby(ym).cumsum()
bwd = pd.Series(1, index=idx)[::-1].groupby(ym[::-1]).cumsum()[::-1]
m = pd.Series(idx.month, index=idx)
complete = pd.Series(ym < idx[-1].to_period("M"), index=idx)
V = {"A1 short EWA-SPY last 7 June sessions": -((m == 6) & (bwd <= 7) & complete).astype(float),
     "A2 long EWA-SPY first 7 July sessions": ((m == 7) & (fwd <= 7)).astype(float)}
for name, pos in V.items():
    res = lib.register(EXP, name, pos, spr, 2.0, "EWA-SPY close->close")
    ev = (pos * spr).groupby(idx.year).sum()[lambda x: x != 0] * 1e4
    per = {k: f"n={len(ev.loc[int(x[:4]):int(y[:4])])} {ev.loc[int(x[:4]):int(y[:4])].mean():+.0f}bp hit={(ev.loc[int(x[:4]):int(y[:4])] > 0).mean():.0%}" for k, (x, y) in lib.PERIODS.items()}
    print(f"{name:<40} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
