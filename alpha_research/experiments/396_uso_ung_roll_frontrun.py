"""396 - Front-running the USO/UNG monthly roll (Mou 2011, "Limits to arbitrage and commodity index investment:
front-running the Goldman roll"; Bessembinder et al. 2016 on USO roll costs). USO and UNG hold the front futures and
roll into the next contract over 4 publicly-scheduled days each month; traders sell the front / buy the next contract
ahead of and during the roll, so the front underperforms deferred contracts in those windows. ETF-level test: the front-
month fund minus its 12-month-strip sibling (USO-USL, UNG-UNL) isolates front-contract pressure from the outright
commodity move. 037 tested outright USO open->close in days 5-9 (dead); not the front-vs-strip spread.
Business-day-of-month windows (approx. published schedules): USO roll ~bdays 6-9; UNG roll ~bdays 9-12.
Spread close->close, 5bp per side per unit of spread (thin USL/UNL).
PRE-SPECIFIED VARIANTS:
 R1 short USO-USL over bdays 1-5 (front-run, pre-roll)
 R2 short USO-USL over bdays 6-9 (roll window)
 R3 short UNG-UNL over bdays 4-8 (front-run, pre-roll)
 R4 short UNG-UNL over bdays 9-12 (roll window)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "396_uso_ung_roll_frontrun"
def spread(f, s, start):
    a, b = lib.get(f), lib.get(s)
    idx = a.index.intersection(b.index)
    idx = idx[idx >= start]
    return (a.loc[idx, "cc"] - b.loc[idx, "cc"]).fillna(0)

for (f, s, start), wins in [(("USO", "USL", "2008-01-02"), [("R1", 1, 5), ("R2", 6, 9)]),
                            (("UNG", "UNL", "2010-01-05"), [("R3", 4, 8), ("R4", 9, 12)])]:
    spr = spread(f, s, start)
    idx = spr.index
    bd = pd.Series(1, index=idx).groupby(idx.to_period("M")).cumsum()
    for tag, lo, hi in wins:
        pos = -((bd >= lo) & (bd <= hi)).astype(float)
        name = f"{tag} short {f}-{s} bdays {lo}-{hi}"
        res = lib.register(EXP, name, pos, spr, 5.0, f"{f}-{s} spread close->close")
        ev = (pos * spr).groupby([idx.year, idx.month]).sum()
        ev = ev[ev != 0] * 1e4
        per = {k: f"n={len(ev.loc[int(a[:4]):int(b[:4])])} {ev.loc[int(a[:4]):int(b[:4])].mean():+.1f}bp hit={(ev.loc[int(a[:4]):int(b[:4])] > 0).mean():.0%}"
               for k, (a, b) in lib.PERIODS.items()}
        print(f"{name:<32} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
