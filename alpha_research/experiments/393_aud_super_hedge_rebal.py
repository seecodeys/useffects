"""393 - Australian superannuation FX-hedge rebalancing at month-end. Super funds (~A$4tn) hold large unhedged-to-
partly-hedged foreign equity books with target hedge ratios, rebalanced around the month-end WM/R 4pm London fix
(11:00 NY). When foreign equities rise month-to-date, the USD value of the hedged book grows -> funds sell more USD
forward / buy AUD to restore the hedge ratio; when they fall, they buy back USD. Prediction: AUD rises into the
month-end fix after positive global-equity MTD and falls after negative MTD. 197 tested the analogous rule for USD vs
EFA on UUP/USDJPY (dead); this is the AUD-specific super-fund channel.
Signal (known at prior close): s = sign(SPY MTD through the close BEFORE the last US trading day of the month).
HistData AUDUSD 1-min, NY local time, 2001-2022 (complete months). 0.5bp/side.
PRE-SPECIFIED VARIANTS:
 A1 pos_AUD = s, from 16:00 NY on the prior day to 11:05 NY on the last trading day (spans the London 4pm fix)
 A2 pos_AUD = s, from 16:00 NY prior day to 16:00 NY on the last trading day
"""
import os, sys, importlib
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib
sys.path.insert(0, os.path.join(lib.HERE, "experiments"))
fx = importlib.import_module("003_overnight_fx")

EXP = "393_aud_super_hedge_rebal"
spy = lib.get("SPY").loc["2000-12-01":"2022-12-31"]
D = spy.index
ym = D.to_period("M")
bwd = pd.Series(1, index=D)[::-1].groupby(ym[::-1]).cumsum()[::-1]
last = D[(bwd == 1).values]
# MTD through prior close: close(t-1)/close(last day of prior month) - 1
c = spy["aC"]
prev_month_end = c.groupby(ym).transform("last").shift(1)
pme = c.groupby(ym).apply(lambda x: x.iloc[-1])
mtd_prior = {}
for d in last:
    i = D.get_loc(d)
    pm = (pd.Period(d, "M") - 1)
    if pm not in pme.index:
        continue
    mtd_prior[d] = c.iloc[i - 1] / pme.loc[pm] - 1
s = np.sign(pd.Series(mtd_prior))
s = s.loc["2001-01-01":]
prev = pd.Series([D[D.get_loc(d) - 1] for d in s.index], index=s.index)

px = fx.ny_minute_close("AUDUSD", range(2000, 2023))
p0 = fx.level_at(px, pd.DatetimeIndex(prev.values), 16, 0, 20).values
p1 = fx.level_at(px, s.index, 11, 5, 10).values
p2 = fx.level_at(px, s.index, 16, 0, 20).values
C = 1e-4
for name, pend in [("A1 AUD by SPY-MTD sign, prior 16:00 -> 11:05 last day (fix)", p1),
                   ("A2 AUD by SPY-MTD sign, prior 16:00 -> 16:00 last day", p2)]:
    ev = pd.Series(s.values * (pend / p0 - 1) - C, index=s.index).dropna()
    full = pd.Series(0.0, index=D); full.loc[ev.index] = ev
    traded = (full != 0).astype(float)
    res = lib.register(EXP, name, traded, full, 0.0, "HistData AUDUSD; 1bp round trip")
    out = []
    for k, (a, b) in lib.PERIODS.items():
        e = ev.loc[a:b] * 1e4
        out.append(f"{k} n={len(e)} {e.mean():+.1f}bp hit={(e > 0).mean():.0%}")
    print(f"{name:<64} {lib.fmt(res)} gate={lib.passes_gate(res)} | {' | '.join(out)}")
