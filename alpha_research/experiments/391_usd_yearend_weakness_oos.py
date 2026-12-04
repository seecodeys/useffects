"""391 - Independent-period check of the 390 observation: USD WEAKENS over the last 5 US sessions of December.
390 found this on UUP 2007-22 with the opposite sign to its hypothesis, so a sign-flipped rule on the same data would
be data-mined. Here the flipped rule is pre-registered and confirmed only on data 390 never saw: HistData USDJPY and
AUDUSD 2001-2006 (before UUP existed). Story if real: foreign holders of USD assets top up FX hedges / repatriate for
their own year-end, and US multinationals repatriate foreign cash for Dec-31 balance sheets in the other direction is
smaller; either way the dollar sells into Dec 31.
USD basket return = mean(-USDJPY ret, +AUDUSD ret) measured as SHORT-USD, 16:00 NY to 16:00 NY on US trading days.
PRE-SPECIFIED (confirmatory test is C1 on 2001-06 only; 2007-22 is shown descriptively, it overlaps 390's UUP):
 C1 short USD basket over the last 5 US sessions of December, 2001-2006   <- the test (6 events; expect +, hit>=5/6)
 C2 same rule, all years 2001-2022 (registered; train/valid split as usual)
Cost 1bp round trip per event.
"""
import os, sys, importlib
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib
sys.path.insert(0, os.path.join(lib.HERE, "experiments"))
fx = importlib.import_module("003_overnight_fx")

EXP = "391_usd_yearend_weakness_oos"
spy = lib.get("SPY").loc["2000-12-01":"2022-12-31"]
D = spy.index
lv = {}
for p in ["USDJPY", "AUDUSD"]:
    px = fx.ny_minute_close(p, range(2000, 2023))
    lv[p] = fx.level_at(px, D, 16, 0, 20)
L = pd.DataFrame(lv).ffill()
r = L.pct_change()
short_usd = 0.5 * (-r["USDJPY"] + r["AUDUSD"])

ym = D.to_period("M")
bwd = pd.Series(1, index=D)[::-1].groupby(ym[::-1]).cumsum()[::-1]
win = ((D.month == 12) & (bwd <= 5)).astype(float)
pos = pd.Series(win, index=D)
ev = (pos * short_usd).groupby(D.year).sum()[lambda x: x != 0] * 1e4 - 1.0
print("per-year short-USD bp (last 5 Dec sessions, net 1bp):")
print(ev.round(1).to_string())
c1 = ev.loc[2001:2006]
print(f"C1 2001-06: n={len(c1)} mean {c1.mean():+.1f}bp  hit {(c1 > 0).sum()}/{len(c1)}  t={c1.mean() / c1.std(ddof=1) * np.sqrt(len(c1)):+.2f}")

ret_net = (pos * short_usd).fillna(0)
p1 = pos.copy(); p1.loc["2007-01-01":] = 0
lib.register(EXP, "C1 short USD basket last 5 Dec sessions, 2001-06 only (OOS for 390)", p1, ret_net, 0.5,
             "HistData USDJPY/AUDUSD 16:00 NY")
res = lib.register(EXP, "C2 short USD basket last 5 Dec sessions, 2001-22", pos, ret_net, 0.5,
                   "HistData USDJPY/AUDUSD 16:00 NY")
print("C2", lib.fmt(res), "gate=", lib.passes_gate(res))
for k, (a, b) in lib.PERIODS.items():
    e = ev.loc[int(a[:4]):int(b[:4])]
    print(f"  {k}: n={len(e)} {e.mean():+.1f}bp hit={(e > 0).mean():.0%}")
