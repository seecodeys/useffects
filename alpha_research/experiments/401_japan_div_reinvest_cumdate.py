"""401 - Japan dividend-reinvestment futures buying on the last cum-dividend day (Mar/Sep). ~70% of Japanese firms
have Mar-31 / Sep-30 record dates; on the last cum day (3 Tokyo business days before month-end under T+2) passive
TOPIX/Nikkei funds pre-buy futures (~JPY1tn) to cover the ex-date price drop -> a known end-of-day bid in Tokyo. EWJ's
US-session close-to-close return on day T includes the Tokyo close of day T, so the cum-day bid lands in EWJ's return
around the 3rd-last US session of Mar/Sep. 028 tested the LAST day of Mar/Sep (different date, window dressing);
this tests the cum-date pre-buy. Spread EWJ - SPY close->close, 2bp/side, 2001+.
PRE-SPECIFIED VARIANTS:
 J1 long EWJ-SPY over the 3 US sessions ending at the 3rd-last US session of Mar/Sep (pre-buy window)
 J2 short EWJ-SPY over the 2nd-last and last US sessions of Mar/Sep (ex-date reversal of the futures bid)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "401_japan_div_reinvest_cumdate"
a, b = lib.get("EWJ"), lib.get("SPY")
idx = a.index.intersection(b.index)
idx = idx[idx >= "2001-01-01"]
spr = (a.loc[idx, "cc"] - b.loc[idx, "cc"]).fillna(0)
ym = idx.to_period("M")
bwd = pd.Series(1, index=idx)[::-1].groupby(ym[::-1]).cumsum()[::-1]
ms = pd.Series(idx.month, index=idx).isin([3, 9])
complete = pd.Series(ym < idx[-1].to_period("M"), index=idx)
V = {"J1 long EWJ-SPY bwd 3-5 of Mar/Sep (cum-date pre-buy)": (ms & bwd.between(3, 5) & complete).astype(float),
     "J2 short EWJ-SPY bwd 1-2 of Mar/Sep (ex-date reversal)": -(ms & (bwd <= 2) & complete).astype(float)}
for name, pos in V.items():
    res = lib.register(EXP, name, pos, spr, 2.0, "EWJ-SPY close->close")
    print(f"{name:<56} {lib.fmt(res)} gate={lib.passes_gate(res)}")
