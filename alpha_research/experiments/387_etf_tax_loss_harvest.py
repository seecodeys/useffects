"""387 - December tax-loss harvesting in ETFs (flow: taxable investors / advisors / robo direct-indexing sell YTD-losing
ETFs before Dec 31 to realise losses, then rebuy (or swap back) after the 30-day wash-sale window / in early January).
Stock-level version is the classic Dec-loser / Jan-rebound; ETFs are now the main wrapper for taxable retail and
advisor money, so the pressure should show up at the ETF level too. Prior coverage: 342 (mutual-fund Oct-31 year-end),
039/046 (corp bonds), 379 (TDF January) - nothing on cross-sectional YTD-loser equity ETFs in December.

Universe: 9 original sector SPDRs + 17 iShares country ETFs (whatever is in lib). Rank on YTD total return (adjusted
close) as of the last close on/before Dec 10. Losers = bottom third, winners = top third, equal weight.
Spread L-W, close->close returns. Cost 2bp per side per unit of spread (conservative for 12-18 ETF legs).
PRE-SPECIFIED VARIANTS:
 V1 Dec pressure : SHORT L-W from the Dec-10 close to the last December close
 V2 Jan rebound  : LONG  L-W from the last December close to the 5th January trading-day close
 V3 Jan rebound  : LONG  L-W from the last December close to the 10th January trading-day close
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib

EXP = "387_etf_tax_loss_harvest"
UNI = ["XLB", "XLE", "XLF", "XLI", "XLK", "XLP", "XLU", "XLV", "XLY",
       "EWJ", "EWG", "EWU", "EWC", "EWA", "EWH", "EWS", "EWZ", "EWW", "EWT", "EWY", "EWQ", "EWL", "EWP", "EWI",
       "EWN", "EWD", "EWM"]

px = {}
for s in UNI:
    try:
        d = lib.get(s)
        if d is not None and len(d) > 500:
            px[s] = d["aC"]
    except Exception:
        pass
P = pd.DataFrame(px).sort_index()
R = P.pct_change()
D = P.index
print("universe:", list(P.columns))

cal = pd.Series(D, index=D)
years = sorted(set(D.year))
rows = []
for y in years[1:]:
    prev_end = cal[(cal.index.year == y - 1)]
    dec = cal[(cal.index.year == y) & (cal.index.month == 12)]
    jan = cal[(cal.index.year == y + 1) & (cal.index.month == 1)]
    if len(prev_end) == 0 or len(dec) < 10 or len(jan) < 10:
        continue
    base = prev_end.index[-1]
    rk = dec.index[dec.index.day <= 10][-1]
    ytd = (P.loc[rk] / P.loc[base] - 1).dropna()
    if len(ytd) < 9:
        continue
    k = len(ytd) // 3
    srt = ytd.sort_values()
    rows.append(dict(rk=rk, dec_end=dec.index[-1], jan5=jan.index[4], jan10=jan.index[9],
                     L=list(srt.index[:k]), W=list(srt.index[-k:])))


def build(start_key, end_key, sign):
    pos = pd.Series(0.0, index=D)
    ret = pd.Series(0.0, index=D)
    for r in rows:
        a, b = r[start_key], r[end_key]
        win = D[(D > a) & (D <= b)]
        spr = R.loc[win, r["L"]].mean(axis=1) - R.loc[win, r["W"]].mean(axis=1)
        pos.loc[win] = sign
        ret.loc[win] = spr.fillna(0)
    return pos, ret


V = {"V1 Dec pressure: short YTD losers-winners Dec10 close -> Dec end": ("rk", "dec_end", -1),
     "V2 Jan rebound: long losers-winners Dec end -> Jan day 5": ("dec_end", "jan5", 1),
     "V3 Jan rebound: long losers-winners Dec end -> Jan day 10": ("dec_end", "jan10", 1)}
for name, (a, b, sg) in V.items():
    pos, ret = build(a, b, sg)
    res = lib.register(EXP, name, pos, ret, 2.0, "sector SPDR + country ETF YTD terciles, rank Dec 10")
    ev = []
    for r in rows:
        win = D[(D > r[a]) & (D <= r[b])]
        ev.append((r[a].year, float(((1 + pos.loc[win] * ret.loc[win]).prod() - 1) * 1e4)))
    e = pd.Series(dict(ev))
    per = {k: f"{e.loc[int(x[:4]):int(yy[:4])].mean():+.0f}bp hit={(e.loc[int(x[:4]):int(yy[:4])] > 0).mean():.0%}"
           for k, (x, yy) in lib.PERIODS.items() if len(e.loc[int(x[:4]):int(yy[:4])])}
    print(f"{name:<66} {lib.fmt(res)} gate={lib.passes_gate(res)} | {per}")
