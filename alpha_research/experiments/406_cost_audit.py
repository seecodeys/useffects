"""406 - Audit of the daily-cost convention across all pre-405 registry rows.
Upper bound: add back the full daily cost (zero-cost t/Sharpe/bp from registry stats). Any row that fails the gate even
at ZERO cost cannot be rescued by a cheaper cost convention. Rows that pass at zero cost but fail at cost are listed;
only multi-day windows are actually overcharged (open->close/intraday daily trades are charged correctly).
Result (see LOG): 10 such rows; 9 are one-day/intraday (correctly charged). The only multi-day one is
391 C2 (short USD basket, last 5 Dec sessions) -> re-scored here with lib.register_turnover (0.5bp/side, 1bp RT/event).
"""
import os, sys, runpy
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

cap = []
real = lib.register
lib.register = lambda e, v, p, r, c=0.5, n="": (cap.append((v, p.copy(), r.copy(), c)), lib.split_eval(p, r, c))[1]
so = sys.stdout; sys.stdout = open(os.devnull, "w")
runpy.run_path(os.path.join(lib.HERE, "experiments", "391_usd_yearend_weakness_oos.py"), run_name="__main__")
sys.stdout = so
lib.register = real
v, pos, ret, c = [x for x in cap if x[0].startswith("C2")][0]
res = lib.register_turnover("391_usd_yearend_weakness_oos__turnover", v, pos, ret, 0.5, "406 cost audit")
print(v, lib.fmt(res), "gate=", lib.passes_gate(res))
