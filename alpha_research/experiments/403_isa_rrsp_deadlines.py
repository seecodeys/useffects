"""403 - Retail tax-wrapper contribution deadlines outside the US. Canada: RRSP contribution deadline ~Mar 1 (60 days
after year-end) -> 'RRSP season' mutual-fund inflows concentrated in February, invested with a home bias (Canadian
equities). UK: ISA allowance is use-it-or-lose-it at tax-year end Apr 5 -> 'ISA season' inflows in late Mar/early Apr
with UK home bias. Hypothesis: home market ETF outperforms SPY during its season. Prior: 381/165 US paydays; no
foreign tax-wrapper deadlines. Spreads vs SPY close->close, 2bp/side, 2001+.
PRE-SPECIFIED VARIANTS:
 C1 long EWC-SPY over the last 10 US sessions of February (RRSP rush)
 U1 long EWU-SPY over the last 5 sessions of March + first 3 sessions of April (ISA rush, through Apr 5)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "403_isa_rrsp_deadlines"
s = lib.get("SPY")
for sym, tag in [("EWC", "C1"), ("EWU", "U1")]:
    a = lib.get(sym)
    idx = a.index.intersection(s.index)
    idx = idx[idx >= "2001-01-01"]
    spr = (a.loc[idx, "cc"] - s.loc[idx, "cc"]).fillna(0)
    ym = idx.to_period("M")
    fwd = pd.Series(1, index=idx).groupby(ym).cumsum()
    bwd = pd.Series(1, index=idx)[::-1].groupby(ym[::-1]).cumsum()[::-1]
    m = pd.Series(idx.month, index=idx)
    complete = pd.Series(ym < idx[-1].to_period("M"), index=idx)
    if tag == "C1":
        pos = ((m == 2) & (bwd <= 10) & complete).astype(float); name = "C1 long EWC-SPY last 10 Feb sessions (RRSP)"
    else:
        pos = (((m == 3) & (bwd <= 5) & complete) | ((m == 4) & (fwd <= 3))).astype(float); name = "U1 long EWU-SPY late Mar-early Apr (ISA)"
    res = lib.register(EXP, name, pos, spr, 2.0, f"{sym}-SPY close->close")
    ev = (pos * spr).groupby(idx.year).sum()[lambda x: x != 0] * 1e4
    per = {k: f"n={len(ev.loc[int(x[:4]):int(y[:4])])} {ev.loc[int(x[:4]):int(y[:4])].mean():+.0f}bp hit={(ev.loc[int(x[:4]):int(y[:4])] > 0).mean():.0%}" for k, (x, y) in lib.PERIODS.items()}
    print(f"{name:<46} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
