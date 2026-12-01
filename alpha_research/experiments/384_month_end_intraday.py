"""384 - Where in the last trading day does the 013 month-end rebalancing move happen? (BACKLOG 166)
Story: balanced funds/pensions rebalance stock-bond weights at month-end, much of it via market-on-close orders. If so,
013's open->close edge should concentrate in the afternoon / last hour, and a shorter, later window keeps most of the
edge with less exposure. 013c saw a strong last hour on Yahoo 1h bars, 2023-26 only (holdout era, descriptive).
Here: HistData SPX CFD 1-min (NY local time), 2010-14 train, 2015-22 valid. Signal exactly as 013:
sig = -sign(SPY MTD - TLT MTD through prior close), last trading day of a completed month.
Costs 0.5bp/side (1bp round trip) per window.

PRE-SPECIFIED VARIANTS (all registered):
 E  09:30->15:59 full session on CFD (control: reproduces 013 on this data)
 A  09:30->12:30 morning
 B  12:30->15:00 early afternoon
 C  15:00->15:59 last hour            <- candidate
 D  15:30->15:59 last half hour       <- candidate
"""
import os, sys, importlib, contextlib, io
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib
sys.path.insert(0, os.path.join(lib.HERE, "experiments"))
fx = importlib.import_module("003_overnight_fx")

EXP = "384_month_end_intraday"
END = "2022-12-31"
C1 = 1e-4

ns = {"__file__": os.path.join(lib.HERE, "experiments", "013_month_end_rebalance.py")}
with contextlib.redirect_stdout(io.StringIO()):
    exec(open(ns["__file__"]).read().split("S = {")[0], ns)
last1, gap = ns["last1"], ns["gap_mtd"]
sig = (-np.sign(gap)).where(last1, 0).fillna(0).loc["2010-01-01":END]
ev_days = sig.index[sig != 0]

px = fx.ny_minute_close("SPXUSD", range(2010, 2023))


def lvl(hh, mm):
    return fx.level_at(px, ev_days, hh, mm, 5)


W = {"E 09:30->15:59 full session (control)": ((9, 31), (15, 59)),
     "A 09:30->12:30 morning": ((9, 31), (12, 30)),
     "B 12:30->15:00 early afternoon": ((12, 30), (15, 0)),
     "C 15:00->15:59 last hour": ((15, 0), (15, 59)),
     "D 15:30->15:59 last half hour": ((15, 30), (15, 59))}

D = sig.index
for name, (t1, t2) in W.items():
    raw = lvl(*t2) / lvl(*t1) - 1
    ev = (sig.loc[ev_days] * raw - C1).dropna()
    full = pd.Series(0.0, index=D)
    full.loc[ev.index] = ev
    traded = (full != 0).astype(float)
    r = lib.register(EXP, name, traded, full, 0.0, "SPX CFD; 013 signal; 1bp round trip")
    out = []
    for nm, (a, b) in lib.PERIODS.items():
        e = ev.loc[a:b] * 1e4
        if len(e):
            out.append(f"{nm} n={len(e)} {e.mean():+.1f}bp hit={(e > 0).mean():.0%}")
    print(f"{name:<40} {lib.fmt(r)} gate={lib.passes_gate(r)} | {' | '.join(out)}")
