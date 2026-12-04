"""404 - European dividend-season FX repatriation. Euro-area (and UK) companies pay most annual dividends in
April-May; ~40-50% of euro-area large caps are foreign-owned, so foreign holders receive EUR (GBP) and convert to home
currency -> seasonal EUR (GBP) selling in Q2 (sell-side 'dividend season' FX flow). Hypothesis: FXE (FXB) falls over
Apr 15-May 31 relative to the rest of the year. Prior: no dividend-repatriation FX test in the log.
FXE/FXB close->close (trust units, include interest), 2006+ (train 2006-14), 2bp/side.
PRE-SPECIFIED VARIANTS:
 E1 short FXE from the first session on/after Apr 15 through the last session of May
 B1 short FXB same window
 E2 short FXE over May only (peak payment month for DAX/CAC/IBEX payers)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "404_euro_dividend_season_fx"
for sym, tag, mayonly in [("FXE", "E1", False), ("FXB", "B1", False), ("FXE", "E2", True)]:
    d = lib.get(sym)
    idx = d.index[d.index >= "2006-01-01"]
    r = d.loc[idx, "cc"].fillna(0)
    mm, dd = idx.month, idx.day
    if mayonly:
        flag = (mm == 5)
        name = f"{tag} short {sym} May"
    else:
        flag = ((mm == 4) & (dd >= 15)) | (mm == 5)
        name = f"{tag} short {sym} Apr15-May31"
    pos = -pd.Series(flag.astype(float), index=idx)
    res = lib.register(EXP, name, pos, r, 2.0, f"{sym} close->close")
    ev = (pos * r).groupby(idx.year).sum()[lambda x: x != 0] * 1e4
    per = {k: f"n={len(ev.loc[int(x[:4]):int(y[:4])])} {ev.loc[int(x[:4]):int(y[:4])].mean():+.0f}bp hit={(ev.loc[int(x[:4]):int(y[:4])] > 0).mean():.0%}" for k, (x, y) in lib.PERIODS.items()}
    print(f"{name:<30} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
