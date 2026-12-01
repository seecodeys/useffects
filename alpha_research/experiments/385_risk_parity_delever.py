"""385 - Risk-parity / balanced-leverage deleveraging after a joint stock-bond selloff.
Story: levered risk-parity and vol-targeted multi-asset funds size positions by recent volatility and the stock-bond
correlation. A day on which stocks AND bonds both fall sharply raises measured portfolio vol (correlation flips
positive), so these funds cut gross exposure in BOTH assets over the next sessions (they trade with a lag / spread
execution). Prediction: after a joint selloff, SPY and TLT keep underperforming for a few days. Prior coverage: 018/325
vol-target (equity-only vol), not the joint stock-bond trigger.

Trigger at close of day t (known then): SPY cc < -1 x its trailing 60d sd AND TLT cc < -1 x its trailing 60d sd.
Trade from the NEXT open (no close->close lag issue). Portfolio = 50/50 SPY+TLT (vol-matched would need more choices).
PRE-SPECIFIED VARIANTS:
 R1 short 50/50 SPY+TLT, day t+1 open->close                        (cost 0.5bp SPY + 1bp TLT per side, avg 0.75)
 R2 short 50/50 SPY+TLT, t+1 open -> t+3 close (3 sessions)
 R3 control/mirror: joint RALLY (both > +1 sd) -> long 50/50, t+1 open->close (re-levering; not a candidate)
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "385_risk_parity_delever"
s, t = lib.get("SPY"), lib.get("TLT")
idx = s.index.intersection(t.index)
s, t = s.loc[idx], t.loc[idx]
zs = s["cc"] / s["cc"].rolling(60).std().shift(1)
zt = t["cc"] / t["cc"].rolling(60).std().shift(1)
down = ((zs < -1) & (zt < -1)).astype(float)
up = ((zs > 1) & (zt > 1)).astype(float)

oc = 0.5 * (s["oc"] + t["oc"])
# open(t+1) -> close(t+3): (1+oc_{t+1})(1+cc_{t+2})(1+cc_{t+3}) - 1 , attributed to day t+1
cc = 0.5 * (s["cc"] + t["cc"])
hold3 = (1 + oc) * (1 + cc.shift(-1)) * (1 + cc.shift(-2)) - 1

pos1 = -down.shift(1).fillna(0)
r = {"R1 joint selloff -> short 50/50 SPY+TLT next open->close": (pos1, oc),
     "R2 joint selloff -> short 50/50 SPY+TLT next open -> +3 close": (pos1, hold3.fillna(0)),
     "R3 control: joint rally -> long 50/50 next open->close": (up.shift(1).fillna(0), oc)}
for name, (pos, ret) in r.items():
    res = lib.register(EXP, name, pos, ret, 0.75, "trigger: both cc < -1 trailing 60d sd")
    n = {k: int((pos.loc[a:b] != 0).sum()) for k, (a, b) in lib.PERIODS.items()}
    print(f"{name:<62} {lib.fmt(res)} gate={lib.passes_gate(res)} n={n}")
