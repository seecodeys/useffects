"""400 - Korean year-end dividend record-date flows (EWY). Until the 2023-24 reform almost all Korean companies had a
Dec-31 dividend record date; domestic institutions (NPS, insurers) and the KRX 'program' arbitrage desks buy high-
dividend/large caps into the last sessions of December (index-futures basis arbitrage switches to cash), then unwind in
the first sessions of January after the ex-date. Hypothesis: EWY outperforms SPY into Korea's last trading day and
underperforms in early January. Prior: no Korea/dividend-record-date test (capgain 389 is US-fund distributions).
Spread EWY - SPY close->close, 2bp/side. Holdout (2023+) also coincides with the reform; train/valid 2001-2022 only.
PRE-SPECIFIED VARIANTS:
 K1 long EWY-SPY over the last 7 US sessions of December
 K2 short EWY-SPY over the first 5 US sessions of January
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "400_korea_yearend_dividend"
a, b = lib.get("EWY"), lib.get("SPY")
idx = a.index.intersection(b.index)
idx = idx[idx >= "2001-01-01"]
spr = (a.loc[idx, "cc"] - b.loc[idx, "cc"]).fillna(0)
ym = idx.to_period("M")
fwd = pd.Series(1, index=idx).groupby(ym).cumsum()
bwd = pd.Series(1, index=idx)[::-1].groupby(ym[::-1]).cumsum()[::-1]
m = pd.Series(idx.month, index=idx)
complete = pd.Series(ym < idx[-1].to_period("M"), index=idx)
V = {"K1 long EWY-SPY last 7 Dec sessions": ((m == 12) & (bwd <= 7) & complete).astype(float),
     "K2 short EWY-SPY first 5 Jan sessions": -((m == 1) & (fwd <= 5)).astype(float)}
for name, pos in V.items():
    res = lib.register(EXP, name, pos, spr, 2.0, "EWY-SPY close->close")
    ev = (pos * spr).groupby(idx.year).sum()[lambda x: x != 0] * 1e4
    per = {k: f"n={len(ev.loc[int(x[:4]):int(y[:4])])} {ev.loc[int(x[:4]):int(y[:4])].mean():+.0f}bp hit={(ev.loc[int(x[:4]):int(y[:4])] > 0).mean():.0%}" for k, (x, y) in lib.PERIODS.items()}
    print(f"{name:<40} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
