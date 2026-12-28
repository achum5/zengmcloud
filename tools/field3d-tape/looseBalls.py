# LOOSE BALLS BESIDE THE NFL'S (see README.md): from when the ball comes out to
# when somebody has it, and a second after - how long that is, how far off
# everybody is, who comes in and how quick. Feet and seconds; a quarter of
# them less than the first number, half, three quarters.
#
#   python looseBalls.py NFL_DIR /tmp/loose.json ...
#
# NFL_DIR has a week of tracking (2022-week1.parquet) and plays.csv. The NFL's:
# fumbles on runs, catches and sacks, recovered - not the snaps dropped.
import json
import sys

import numpy as np
import pandas as pd

OUT = ["fumble", "qb_strip_sack"]
HAD = ["fumble_offense_recovered", "fumble_defense_recovered"]


def nfl(folder):
    d = pd.read_parquet(f"{folder}/2022-week1.parquet")
    plays = pd.read_csv(f"{folder}/plays.csv").set_index(["gameId", "playId"])
    some = d[d.event.isin(OUT + HAD)][["gameId", "playId"]].drop_duplicates()
    d = d.merge(some, on=["gameId", "playId"])
    out = []
    for key, q in d.groupby(["gameId", "playId"]):
        first = lambda names, after=0: q[
            q.event.isin(names) & (q.frameId > after)
        ].frameId.min()
        f0 = first(OUT)
        f1 = first(HAD, f0) if f0 == f0 else np.nan
        said = plays.loc[key].playDescription
        dropped = f0 - first(["ball_snap"]) < 16 and "sacked" not in said
        if f1 != f1 or "Aborted" in said or (dropped and "and recovers" in said):
            continue
        ball = q[q.nflId.isna()].set_index("frameId")[["x", "y"]] * 3
        men = [
            (m.set_index("frameId")[["x", "y"]] * 3).reindex(ball.index).values
            for _, m in q[q.nflId.notna()].groupby("nflId")
        ]
        at = ball.index[0]
        out.append((int(f0 - at), int(f1 - at), np.array(men), ball.values))
    return out


def ours(file):
    return [
        (
            q["out"],
            q["had"],
            np.array(q["men"], float).transpose(1, 0, 2),
            np.array(q["ball"], float),
        )
        for q in json.load(open(file))
    ]


def measure(q):
    f0, f1, men, ball = q
    n = len(ball)
    lies = ball[f1]
    off = np.linalg.norm(men - lies, axis=2)
    pace = np.linalg.norm(np.diff(men, axis=1), axis=2) * 10
    r = {
        "loose, s": (f1 - f0) / 10,
        "the ball goes, ft": np.linalg.norm(ball[f1] - ball[f0]),
        "who has it, off it as it is out, ft": off[np.nanargmin(off[:, f1]), f0],
    }
    for when, f in (("out", f0), ("had", f1), ("half a second on", f1 + 5)):
        d = np.sort(off[:, min(f, n - 1)])
        for k in (6, 9, 15):
            r[f"{when}: men within {k} ft"] = np.sum(d < k)
        for k in (2, 3, 5, 8, 12):
            r[f"{when}: man {k} nearest, ft"] = d[k - 1]
    for a, b in ((3, 9), (9, 20), (20, 45)):
        who = (off[:, f0] >= a) & (off[:, f0] < b)
        if who.any() and f0 + 5 < min(f1, n - 2):
            r[f"half a second in, from {a}-{b} ft: pace, ft/s"] = pace[who, f0 + 5].mean()
    near = (off[:, f1] > 5) & (off[:, f1] < 30)
    if near.any():
        still = pace[near, min(f1, n - 2)] < 3
        r["had: of those 5-30 ft off, stood, %"] = 100 * still.mean()
    return r


lots = [("NFL", nfl(sys.argv[1]))] + [(f.split("/")[-1], ours(f)) for f in sys.argv[2:]]
rows = [(name, [measure(q) for q in lot]) for name, lot in lots]
print(" " * 48 + "".join(f"{f'{name[:16]} ({len(ms)})':>24}" for name, ms in rows))
for k in dict.fromkeys(k for _, ms in rows for m in ms for k in m):
    line = f"{k:48}"
    for _, ms in rows:
        v = [m[k] for m in ms if m.get(k) == m.get(k) and k in m]
        line += f"{'%7.1f %7.1f %7.1f' % tuple(np.percentile(v, [25, 50, 75])) if v else '-':>24}"
    print(line)
