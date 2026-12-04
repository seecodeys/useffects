"""399 - Chinese New Year liquidity cycle in China equities (FXI). Before CNY, households/firms withdraw record cash
(bonuses, gifts), banks' excess reserves drain and interbank rates spike -> mainland/HK investors sell to raise cash;
after the holiday cash returns to deposits, the PBOC's pre-holiday injections linger and Q1 new-loan issuance is
front-loaded -> a post-holiday liquidity rally (documented 'pre-holiday cash squeeze / post-holiday restocking').
Prior: 2xx closure-gap fade (ETF vs home index across closures) - not the pre/post liquidity drift.
FXI close->close, 2005+, 2bp/side. CNY day (first day of lunar year) hardcoded.
PRE-SPECIFIED VARIANTS:
 L1 short FXI over the 10 US sessions ending the last session before CNY day
 L2 long FXI over the 10 US sessions starting the first session on/after CNY day
 L3 long FXI-SPY over the same post-CNY window (strip US beta, 1:1)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "399_cny_liquidity_cycle"
CNY = pd.to_datetime(["2005-02-09", "2006-01-29", "2007-02-18", "2008-02-07", "2009-01-26", "2010-02-14", "2011-02-03",
                      "2012-01-23", "2013-02-10", "2014-01-31", "2015-02-19", "2016-02-08", "2017-01-28", "2018-02-16",
                      "2019-02-05", "2020-01-25", "2021-02-12", "2022-02-01", "2023-01-22", "2024-02-10", "2025-01-29",
                      "2026-02-17"])
f, s = lib.get("FXI"), lib.get("SPY")
idx = f.index.intersection(s.index)
idx = idx[idx >= "2005-01-01"]
rf = f.loc[idx, "cc"].fillna(0)
rs = (f.loc[idx, "cc"] - s.loc[idx, "cc"]).fillna(0)
pre = pd.Series(0.0, index=idx); post = pd.Series(0.0, index=idx)
for d in CNY:
    i = idx.searchsorted(d)
    if i < 10 or i + 10 > len(idx):
        continue
    pre.iloc[i - 10:i] = 1.0
    post.iloc[i:i + 10] = 1.0
for name, pos, r in [("L1 short FXI 10 sessions pre-CNY", -pre, rf),
                     ("L2 long FXI 10 sessions post-CNY", post, rf),
                     ("L3 long FXI-SPY 10 sessions post-CNY", post, rs)]:
    res = lib.register(EXP, name, pos, r, 2.0, "FXI close->close; CNY dates hardcoded")
    ev = (pos * r).groupby(idx.year).sum()[lambda x: x != 0] * 1e4
    per = {k: f"n={len(ev.loc[int(a[:4]):int(b[:4])])} {ev.loc[int(a[:4]):int(b[:4])].mean():+.0f}bp hit={(ev.loc[int(a[:4]):int(b[:4])] > 0).mean():.0%}" for k, (a, b) in lib.PERIODS.items()}
    print(f"{name:<40} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
