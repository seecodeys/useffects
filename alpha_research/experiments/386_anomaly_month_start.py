"""386 - Anomaly-driven demand at the start of the month (paper: "Anomaly-Driven Demand", 2026; factor funds
rebalance their long legs in the first trading days of the month, with price pressure seen open-to-close).
ETF translation: value is the oldest, most-tracked anomaly long leg; factor/smart-beta funds re-form portfolios at the
turn of the month, buying cheap (value) names. Prediction: value beats growth open->close on the first trading days.
Spread = long value ETF / short growth ETF, equal dollars, open->close, 1bp per side per leg (2bp round trip/leg ->
cost_bp=1.0 per unit of the spread position on each side, conservative).
PRE-SPECIFIED VARIANTS:
 V1 IWD-IWF (large value - large growth), first 2 trading days of month
 V2 IWN-IWO (small value - small growth), first 2 trading days of month
 V3 IWN-IWO, first trading day only
Prior coverage: turn-of-month market longs (001/110) dead; nothing on style spreads at month start.
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "386_anomaly_month_start"


def spread(a, b):
    A, B = lib.get(a), lib.get(b)
    i = A.index.intersection(B.index)
    return (A.loc[i, "oc"] - B.loc[i, "oc"]), i


def first_n(idx, n):
    ym = idx.to_period("M")
    rk = pd.Series(1, index=idx).groupby(ym).cumsum()
    full_first = pd.Series(ym != ym[0], index=idx)        # skip a partial first month
    return ((rk <= n) & full_first).astype(float)


for name, (a, b, n) in {"V1 IWD-IWF value-growth open->close, first 2 days of month": ("IWD", "IWF", 2),
                        "V2 IWN-IWO small value-growth open->close, first 2 days": ("IWN", "IWO", 2),
                        "V3 IWN-IWO small value-growth open->close, first day": ("IWN", "IWO", 1)}.items():
    r, i = spread(a, b)
    pos = first_n(i, n)
    res = lib.register(EXP, name, pos, r, 1.0, "equal-dollar spread")
    ctrl = r[pos == 0].loc[:"2022"].mean() * 1e4
    print(f"{name:<60} {lib.fmt(res)} gate={lib.passes_gate(res)} | other days mean {ctrl:+.2f}bp")
