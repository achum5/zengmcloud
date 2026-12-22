# Grades the sportsbook's live lines: reads what
# src/worker/core/sportsbook/liveCalibration.test.ts wrote and prints how the
# engine picked up partway, and the formulas, did against how the games ended.
#   python3 tools/liveCalibration.py folder/*.jsonl
import json
import math
import sys
from collections import defaultdict

rows = []
for path in sys.argv[1:]:
    with open(path) as f:
        rows += [json.loads(line) for line in f]
print(len(rows), "moments")

REG = 2880


def secs_left(r):
    return r["left"] + max(0, 3 - r["period"]) * 720


BANDS = [
    ("tip-Q1", 2160, 2881),
    ("Q2", 1440, 2160),
    ("Q3", 720, 1440),
    ("Q4 to 3:00", 180, 720),
    ("3:00-1:00", 60, 180),
    ("last minute", 0, 60),
]


def band(r):
    if r["period"] > 3:
        return "overtime"
    s = secs_left(r)
    return next(n for n, a, b in BANDS if a <= s < b)


def mean(xs):
    return sum(xs) / len(xs) if xs else float("nan")


def pit(sims, x):
    lo = sum(1 for s in sims if s < x)
    eq = sum(1 for s in sims if s == x)
    return (lo + 0.5 * eq + 0.5) / (len(sims) + 1)


def show(name, pairs, pits):
    # pairs: (said, came to). The PIT's variance is 1/12 = 0.083 when the
    # spread of what was said is right (more: too narrow; less: too wide).
    n = len(pairs)
    err = [b - a for a, b in pairs]
    se = (mean([e * e for e in err]) / n) ** 0.5
    v = mean([(p - 0.5) ** 2 for p in pits]) if pits else float("nan")
    print(
        f"  {name:14} n {n:6}  came in {mean(err):+6.2f} (se {se:4.2f}) of what was said"
        f"   rms {mean([e * e for e in err]) ** 0.5:5.2f}   spread {v:.4f}"
    )


by = defaultdict(list)
for r in rows:
    by[band(r)].append(r)
for name in [b[0] for b in BANDS] + ["overtime"]:
    rs = by[name]
    if not rs:
        continue
    print(name)
    m = [
        (mean([a - b for a, b in r["sims"]]), r["final"][0] - r["final"][1]) for r in rs
    ]
    show(
        "margin",
        m,
        [pit([a - b for a, b in r["sims"]], r["final"][0] - r["final"][1]) for r in rs],
    )
    show(
        "total",
        [(mean([a + b for a, b in r["sims"]]), sum(r["final"])) for r in rs],
        [pit([a + b for a, b in r["sims"]], sum(r["final"])) for r in rs],
    )
    won = [
        (
            mean([1 if a > b else 0 for a, b in r["sims"]]),
            1 if r["final"][0] > r["final"][1] else 0,
        )
        for r in rs
    ]
    show("home wins", won, None)
    ot = [
        (r["simsOt"], 1 if r["ot"] > 0 else 0) for r in rs if r["period"] <= 3
    ]
    if ot:
        show("overtime", ot, None)
    for stat in ["min", "pts", "trb", "ast", "stl", "blk", "tp", "tov"]:
        ps = [p[stat] for r in rs for p in r["men"] if not p["out"]]
        show(
            stat,
            [(p[1], p[2]) for p in ps],
            [(p[3] + p[4]) / 2 for p in ps],
        )
