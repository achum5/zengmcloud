# WHAT EACH PUSH CHANGED: the same stretches of the same games under one build
# after another (runs of find.ts, each with the first as its --base), every
# fault's count a game beside the last one's.
#
#   python3 steps.py "before=/tmp/bugs" "c234a1f glitches=/tmp/run2" ...
#
# **better** and **WORSE**: further from the run before it than luck goes.
import json
import os
import sys

from bugs import before, over, rates, unseen

runs = [a.rsplit("=", 1) for a in sys.argv[1:]]
R = [json.load(open(os.path.join(d, "bugs.json"))) for _, d in runs]
same = set.intersection(*(set(r["each"]) for r in R))
O = [over(r, same) for r in R]
T = [rates(o) for o in O]
print(f"{O[0]['minutes']:.0f} minutes of play, {O[0]['games']:.1f} games' worth, {len(same)} parts in all of them.\n")
print("| What goes wrong, a game | real | " + " | ".join(n for n, _ in runs) + " |")
print("|---|---|" + "---|" * len(runs))
for n in sorted({k for t in T for k in t}, key=lambda n: -max(t[n]["score"] for t in T if n in t)):
    if max(t[n]["n"] for t in T if n in t) * O[0]["games"] < 2:
        continue
    cells, last = [], None
    for o, t in zip(O, T):
        r = None if n not in t or unseen(n, o) else t[n]
        if r is None:
            cells.append("-")
        elif last is None:
            cells.append(f"{r['n']:.1f}")
        else:
            said = before(last, r, o["games"])
            cells.append(f"{r['n']:.1f}" + (" **better**" if "better" in said else " **WORSE**" if "WORSE" in said else ""))
        last = r or last
    r = T[-1].get(n) or T[0][n]
    print(f"| {r['title']} (`{n}`) | {'' if r['real'] is None else round(r['real'], 1)} | " + " | ".join(cells) + " |")
