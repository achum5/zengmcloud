# TACKLES BESIDE THE NFL'S (see README.md): how long the men who bring him down
# are on him before he goes, how he slows, and which side of him they are.
# Feet and seconds; a quarter of them less than the first number, half, three
# quarters.
#
#   python tackles.py NFL_DIR /tmp/tackles.json ...
#
# NFL_DIR has a week of tracking (2022-week1.parquet); his "tackle" there is as
# he goes down here.
import json
import sys

import numpy as np
import pandas as pd

BEFORE = 25
AFTER = 10


def nfl(folder):
    d = pd.read_parquet(f"{folder}/2022-week1.parquet")
    out = []
    for _, q in d.groupby(["gameId", "playId"]):
        f = q[q.event == "tackle"].frameId.min()
        ball = q[q.nflId.isna() & (q.frameId == f)]
        now = q[q.nflId.notna() & (q.frameId == f)]
        if f != f or ball.empty or now.empty:
            continue
        far = np.hypot(now.x - ball.x.iloc[0], now.y - ball.y.iloc[0]) * 3
        if far.min() > 5:
            continue
        him = now.loc[far.idxmin()]
        frames = range(int(f) - BEFORE, int(f) + AFTER + 1)
        men = {
            i: (m.club.iloc[0], m.set_index("frameId")[["x", "y"]].reindex(frames).values * 3)
            for i, m in q[q.nflId.notna()].groupby("nflId")
        }
        out.append(
            {
                "him": men[him.nflId][1],
                "they": np.array([w for club, w in men.values() if club != him.club]),
            }
        )
    return out


def ours(file):
    none = [np.nan, np.nan]
    return [
        {
            "him": np.array([p or none for p in q["him"]], float),
            "they": np.array([[p or none for p in w] for w in q["they"]], float),
        }
        for q in json.load(open(file))
    ]


def off(q):
    return np.hypot(*np.moveaxis(q["they"] - q["him"], 2, 0))


def lines(all_):
    out = {}
    for near in (2.4, 2.8, 3.3):
        # (Without a break up to when he goes down.)
        held = []
        for q in all_:
            on = off(q)[:, : BEFORE + 1][:, ::-1] < near
            held.append(np.sort(np.cumprod(on, axis=1).sum(1) / 10)[::-1])
        for k, who in enumerate(["first", "second"]):
            out[f"{who} man on him within {near} ft, s"] = [h[k] for h in held]
    for k in (-8, -6, -4, -2, 0, 2, 4):
        out[f"his pace {k / 10:+.1f} s, ft/s"] = [
            np.hypot(*(q["him"][BEFORE + k] - q["him"][BEFORE + k - 1])) * 10 for q in all_
        ]
    out["nearest man as he goes, round from the way he goes, deg"] = around = []
    for q in all_:
        i = np.nanargmin(off(q)[:, BEFORE])
        way = q["him"][BEFORE - 4] - q["him"][BEFORE - 8]
        to = q["they"][i, BEFORE] - q["him"][BEFORE]
        cross = way[0] * to[1] - way[1] * to[0]
        around.append(abs(np.degrees(np.arctan2(cross, way @ to))))
    return out


sets = [("NFL", nfl(sys.argv[1]))]
sets.append(("ours", [q for f in sys.argv[2:] for q in ours(f)]))
found = [lines(s) for _, s in sets]
print(f"{'':58}" + "".join(f"{f'{n} ({len(s)})':>22}" for n, s in sets))
for name in found[0]:
    row = "".join(
        "".join(f"{v:7.1f}" for v in np.nanpercentile(f[name], [25, 50, 75])) + " "
        for f in found
    )
    print(f"{name:58}{row}")
