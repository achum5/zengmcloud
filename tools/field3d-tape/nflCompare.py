"""OUR PLAYS AGAINST THE NFL'S, measured the same way: the 3D field's game tape
(gameTape.football.test.ts, every man's spot ten times a second) and the NFL's
own player tracking (every man's spot ten times a second), both put in the one
form - feet, the offense going up the field, the line of scrimmage 0, time from
the snap - and every number taken from both by the same lines below.

    python nflCompare.py NFL_DIR OUT.md tape_7.json tape_23.json ...

NFL_DIR has 2022-week1.parquet, plays.csv and players.csv (see
nfl-movement-targets.md in ../court3d-football for where they are). Needs pandas
and pyarrow. The list comes out worst first: `off` is how much of the one
spread of numbers lies apart from the other's (the most their two cumulative
curves differ by: 0 the same, 1 nothing in common). The head of it has what
the NFL is off itself, one half of its plays against the other: as near as
anybody can get.

SMOOTH=0.2 in the environment smooths our men's paths over so many seconds
first (one standard deviation), as a tracker's own filter would: whether a gap
is only that the NFL's are measured and ours are not.
"""

import json
import os
import sys
from collections import defaultdict

import numpy as np
import pandas as pd

FT = 3.0
GROUPS = ["QB", "RB", "WR", "TE", "OL", "DL", "LB", "CB", "S"]
NFL_POS = {
    "QB": "QB", "RB": "RB", "FB": "RB", "WR": "WR", "TE": "TE",
    "T": "OL", "G": "OL", "C": "OL", "DE": "DL", "DT": "DL", "NT": "DL",
    "OLB": "LB", "ILB": "LB", "MLB": "LB", "LB": "LB", "CB": "CB",
    "FS": "S", "SS": "S", "DB": "S",
}
OUR_POS = {
    "QB": "QB", "RB": "RB", "FB": "RB", "X": "WR", "Z": "WR", "SL": "WR",
    "SL2": "WR", "TE": "TE", "TE2": "TE", "LT": "OL", "LG": "OL", "C": "OL",
    "RG": "OL", "RT": "OL", "DE": "DL", "DT": "DL", "NT": "DL", "BUCK": "LB",
    "SAM": "LB", "WILL": "LB", "MIKE": "LB", "CB": "CB", "NB": "CB",
    "FS": "S", "SS": "S",
}
SMOOTH = float(os.environ.get("SMOOTH", 0))
OFFENSE = {"QB", "RB", "WR", "TE", "OL"}


class Play:
    """xy: men x frames x 2 (feet), face: men x frames (radians, 0 up the
    field), group, off: men; ball: frames x 2; throw, arrive, end: frames
    (None: no throw); qb, carrier, target: rows (None: not known)."""

    def __init__(self, kind, xy, face, group, ball, throw, arrive, end, target, caught):
        self.kind = kind
        self.xy = xy
        self.face = face
        self.group = np.array(group)
        self.off = np.array([g in OFFENSE for g in group])
        self.ball = ball
        self.throw = throw
        self.arrive = arrive
        self.end = end
        self.target = target
        self.caught = caught
        qb = np.flatnonzero(self.group == "QB")
        self.qb = int(qb[0]) if len(qb) else None


END = {
    "tackle", "out_of_bounds", "touchdown", "qb_sack", "qb_strip_sack",
    "pass_outcome_incomplete", "pass_outcome_touchdown", "qb_slide", "safety",
}


def nfl_plays(folder):
    plays = pd.read_csv(f"{folder}/plays.csv")
    pos = pd.read_csv(f"{folder}/players.csv").set_index("nflId").position.to_dict()
    kinds = {}
    for r in plays.itertuples():
        if getattr(r, "qbSpike", False) is True or getattr(r, "qbKneel", 0) == 1:
            continue
        kinds[(r.gameId, r.playId)] = (r.passResult, r.possessionTeam)
    t = pd.read_parquet(f"{folder}/2022-week1.parquet")
    for (gid, pid), d in t.groupby(["gameId", "playId"], sort=False, observed=True):
        if (gid, pid) not in kinds:
            continue
        result, offense = kinds[(gid, pid)]
        isball = d.nflId.isna()
        b = d[isball].sort_values("frameId")
        ev = {}
        for f, e in zip(b.frameId, b.event):
            if isinstance(e, str):
                ev.setdefault(e, f)
        snap = ev.get("ball_snap", ev.get("snap_direct"))
        ends = [f for e, f in ev.items() if e in END and snap is not None and f > snap]
        if snap is None or not ends:
            continue
        end = min(ends)
        passed = ev.get("pass_forward")
        kind = "pass" if isinstance(result, str) else "run"
        if result == "R" or (kind == "run" and passed):
            continue
        frames = np.arange(snap, end + 1)
        if len(frames) < 12:
            continue
        way = 1.0 if d.playDirection.iloc[0] == "right" else -1.0
        b = b.set_index("frameId").reindex(frames)
        los = b.x.iloc[0]
        mid = b.y.iloc[0]
        men = d[~isball]
        P = men.pivot(index="nflId", columns="frameId", values=["x", "y", "o"])
        ids = P.index
        clubs = men.groupby("nflId").club.first()
        try:
            X = P["x"][frames].to_numpy()
            Y = P["y"][frames].to_numpy()
            O = P["o"][frames].to_numpy()
        except KeyError:
            continue
        if len(ids) != 22 or np.isnan(X).any():
            continue
        group = [NFL_POS.get(pos.get(int(i)), "?") for i in ids]
        side = np.array([clubs[i] == offense for i in ids])
        if any(g == "?" or (g in OFFENSE) != s for g, s in zip(group, side)):
            continue
        xy = np.stack([(X - los) * way * FT, (Y - mid) * way * FT], 2)
        face = np.radians(90 - O) + (0 if way > 0 else np.pi)
        ball = np.stack([(b.x - los) * way * FT, (b.y - mid) * way * FT], 1)
        throw = passed - snap if passed and passed > snap else None
        got = ev.get("pass_arrived") or ev.get("pass_outcome_caught") or ev.get("pass_outcome_incomplete")
        arrive = got - snap if throw is not None and got and got > passed else None
        yield finish("pass" if kind == "pass" else "run", xy, face, group, ball,
                     throw, arrive, len(frames) - 1, result == "C")


def our_plays(files):
    for f in files:
        for p in json.load(open(f))["plays"]:
            if p["kind"] not in ("run", "pass") or len(p["frames"]) < 12:
                continue
            fr = p["frames"]
            ids = [m[0] for m in fr[0]["p"] if str(m[0]) in p["roles"]]
            where = [{m[0]: m for m in q["p"]} for q in fr]
            ids = [i for i in ids if all(i in w for w in where)]
            group = [OUR_POS.get(p["roles"][str(i)], "?") for i in ids]
            if len(ids) != 22 or "?" in group or group.count("QB") != 1:
                continue
            way = p["dir"]
            M = np.array([[w[i][1:4] for w in where] for i in ids], dtype=float)
            ball = np.array([q["b"][:2] for q in fr], dtype=float)
            mid = ball[0, 1]
            xy = np.stack([(M[:, :, 0] - p["losX"]) * way, (M[:, :, 1] - mid) * way], 2)
            if SMOOTH > 0:
                xy = smoothed(xy)
            face = M[:, :, 2] + (0 if way > 0 else np.pi)
            b = np.stack([(ball[:, 0] - p["losX"]) * way, (ball[:, 1] - mid) * way], 1)
            holder = [q["b"][3] for q in fr]
            throw = arrive = None
            caught = False
            if p["kind"] == "pass":
                qb = ids[group.index("QB")]
                had = [k for k, h in enumerate(holder) if h == qb]
                if had:
                    k = had[-1] + 1
                    if k < len(holder) and holder[k] == -1:
                        throw = k
                        got = [j for j in range(k, len(holder)) if holder[j] != -1]
                        arrive = got[0] if got else None
                        caught = bool(got) and holder[got[0]] in ids and OUR_OFF(group[ids.index(holder[got[0]])])
                        if arrive is None:
                            # (On the ground: when it is no longer going anywhere fast.)
                            v = np.hypot(*np.diff(b, axis=0).T) * 10
                            slow = [j for j in range(k + 2, len(v)) if v[j] < 25]
                            arrive = slow[0] if slow else None
            yield finish(p["kind"], xy, face, group, b, throw, arrive, len(fr) - 1, caught)


def smoothed(xy):
    s = SMOOTH * 10
    k = np.arange(-int(np.ceil(3 * s)), int(np.ceil(3 * s)) + 1)
    w = np.exp(-(k**2) / (2 * s * s))
    # (Stood where he starts before it, and where he ends after.)
    pad = np.pad(xy, ((0, 0), (len(k) // 2,) * 2, (0, 0)), "edge")
    return np.apply_along_axis(lambda a: np.convolve(a, w / w.sum(), "valid"), 1, pad)


def OUR_OFF(g):
    return g in OFFENSE


def finish(kind, xy, face, group, ball, throw, arrive, end, caught):
    target = None
    if arrive is not None:
        off = [i for i, g in enumerate(group) if g in ("RB", "WR", "TE")]
        d = np.hypot(*(xy[off, arrive] - ball[arrive]).T)
        k = int(np.argmin(d))
        target = off[k] if d[k] < 12 else None
    return Play(kind, xy, face, group, ball, throw, arrive, end, target, caught)


def wrap(a):
    return (a + np.pi) % (2 * np.pi) - np.pi


def measure(plays):
    """Every number, by name, as a list of what each man or play had."""
    out = defaultdict(list)
    n = defaultdict(int)
    for p in plays:
        n[p.kind] += 1
        K = p.kind
        T = p.end
        xy = p.xy
        # (Over a fifth of a second: neither side's hundredths of a foot.)
        v = np.zeros(xy.shape)
        v[:, 1:-1] = (xy[:, 2:] - xy[:, :-2]) * 5
        v[:, -1] = v[:, -2]
        v[:, 0] = v[:, 1]
        speed = np.hypot(v[..., 0], v[..., 1])
        acc = (speed[:, 4:] - speed[:, :-4]) * 2.5
        add = lambda name, val: out[name].append(float(val))
        add(f"{K}: snap to the end of it, s", T / 10)
        add(f"{K}: yards won", p.ball[T, 0] / 3 if K == "run" or p.caught else np.nan)
        for i, g in enumerate(p.group):
            w = f"{K} {g}"
            s = speed[i]
            add(f"{w}: top speed, ft/s", s.max())
            add(f"{w}: speed on average, ft/s", s.mean())
            if acc.shape[1]:
                add(f"{w}: hardest start, ft/s2", acc[i].max())
                add(f"{w}: hardest stop, ft/s2", -acc[i].min())
            go = np.flatnonzero(np.hypot(*(xy[i] - xy[i, 0]).T) > 1.0)
            if len(go) and speed[i, 0] < 2:
                add(f"{w}: a foot away from his spot, s", go[0] / 10)
            for sec in (1, 2, 3):
                k = sec * 10
                if T >= k:
                    add(f"{w}: up the field after {sec} s, ft", xy[i, k, 0] - xy[i, 0, 0])
                    add(f"{w}: to the side after {sec} s, ft", abs(xy[i, k, 1] - xy[i, 0, 1]))
            fast = s > 6
            if fast.sum() >= 3:
                way = np.arctan2(v[i, :, 1], v[i, :, 0])
                off = np.abs(np.degrees(wrap(way - p.face[i])))
                add(f"{w}: of his running, back first, %", 100 * np.mean(off[fast] > 120))
                add(f"{w}: of his running, sideways on, %", 100 * np.mean((off[fast] > 50) & (off[fast] <= 120)))
            both = (s[1:] > 6) & (s[:-1] > 6)
            if both.sum() >= 5:
                way = np.arctan2(v[i, :, 1], v[i, :, 0])
                turn = np.abs(np.degrees(wrap(np.diff(way)))) * 10
                add(f"{w}: sharpest turn at speed, deg/s", turn[both].max())
                add(f"{w}: turning at speed on average, deg/s", turn[both].mean())
        # The men round each other.
        for name, k in (("at the snap", 0), ("after 1 s", 10), ("after 2 s", 20), ("after 3 s", 30), ("at the end", T)):
            if k > T:
                continue
            q = xy[:, k]
            d = np.hypot(q[:, None, 0] - q[None, :, 0], q[:, None, 1] - q[None, :, 1])
            np.fill_diagonal(d, np.inf)
            add(f"{K}: nearest man {name}, all 22, ft", d.min(1).mean())
            add(f"{K}: men within 15 ft of the ball {name}", np.sum(np.hypot(*(q - p.ball[k]).T) < 15))
        for i in np.flatnonzero((p.group == "CB") | (p.group == "S")):
            add(f"{K} {p.group[i]}: off the line at the snap, ft", xy[i, 0, 0])
        q = xy[:, T]
        d = np.hypot(*(q - p.ball[T]).T)
        add(f"{K}: defenders within 15 ft of the ball at the end", np.sum(d[~p.off] < 15))
        add(f"{K}: defenders within 30 ft of the ball at the end", np.sum(d[~p.off] < 30))
        add(f"{K}: offense within 30 ft of the ball at the end", np.sum(d[p.off] < 30))
        if K == "pass" and p.qb is not None:
            deep = -xy[p.qb, :, 0]
            if p.throw is not None:
                k = p.throw
                add("pass: snap to throw, s", k / 10)
                add("pass QB: how deep at the throw, ft", deep[k])
                add("pass QB: speed at the throw, ft/s", speed[p.qb, min(k, T)])
                rush = np.hypot(*(xy[~p.off, k] - xy[p.qb, k]).T)
                add("pass QB: nearest rusher at the throw, ft", rush.min())
                if p.arrive is not None and p.arrive <= T:
                    a = p.arrive
                    add("pass: in the air, s", (a - k) / 10)
                    add("pass: thrown past the line, ft", p.ball[a, 0])
                    if p.target is not None:
                        m = p.target
                        for name, when in (("at the throw", k), ("as it gets there", a)):
                            gap = np.hypot(*(xy[~p.off, when] - xy[m, when]).T)
                            add(f"pass target: nearest defender {name}, ft", gap.min())
                        add("pass target: speed as it gets there, ft/s", speed[m, a])
                        if p.caught:
                            add("pass target: after the catch, ft", p.ball[T, 0] - p.ball[a, 0])
            for i in np.flatnonzero(p.group == "WR"):
                for sec in (1, 2, 3):
                    k = sec * 10
                    if k <= T and (p.throw is None or k <= p.throw + 5):
                        gap = np.hypot(*(xy[~p.off, k] - xy[i, k]).T)
                        add(f"pass WR: nearest defender after {sec} s, ft", gap.min())
        if K == "run":
            # (Who has it at the end of it.)
            backs = np.flatnonzero(p.off & (p.group != "OL"))
            c = backs[np.argmin(np.hypot(*(xy[backs, T] - p.ball[T]).T))]
            if p.group[c] == "RB":
                add("run carrier: top speed, ft/s", speed[c].max())
                over = np.flatnonzero(xy[c, :, 0] > 0)
                if len(over):
                    add("run carrier: snap to over the line, s", over[0] / 10)
                    add("run carrier: speed over the line, ft/s", speed[c, over[0]])
                    gap = np.hypot(*(xy[~p.off, over[0]] - xy[c, over[0]]).T)
                    add("run carrier: nearest defender over the line, ft", gap.min())
    return {k: np.array([x for x in vals if not np.isnan(x)]) for k, vals in out.items()}, dict(n)


def apart(a, b):
    both = np.sort(np.concatenate([a, b]))
    return float(np.max(np.abs(
        np.searchsorted(np.sort(a), both, "right") / len(a)
        - np.searchsorted(np.sort(b), both, "right") / len(b))))


def main():
    folder, out, *files = sys.argv[1:]
    real = list(nfl_plays(folder))
    nfl, n_nfl = measure(real)
    one, _ = measure(real[::2])
    two, _ = measure(real[1::2])
    ours, n_ours = measure(our_plays(files))
    rows = []
    for name, a in nfl.items():
        b = ours.get(name)
        if b is None or len(a) < 40 or len(b) < 25:
            continue
        rows.append((apart(a, b), name, a, b))
    rows.sort(key=lambda r: -r[0])
    show = lambda x: " / ".join(f"{q:.1f}" for q in np.percentile(x, [10, 50, 90]))
    lines = [
        "# Our plays against the NFL's", "",
        f"NFL: {n_nfl} plays. Ours: {n_ours}. Each number: 10th / 50th / 90th percentile.", "",
        f"All {len(rows)} on average {np.mean([r[0] for r in rows]):.3f} off"
        f" (the NFL off itself: {np.mean([apart(one[r[1]], two[r[1]]) for r in rows]):.3f}).", "",
        "| off | what | NFL | ours |", "|---:|---|---|---|",
        *(f"| {k:.2f} | {name} | {show(a)} | {show(b)} |" for k, name, a, b in rows),
    ]
    open(out, "w").write("\n".join(lines) + "\n")
    print("\n".join(lines[:75]))


if __name__ == "__main__":
    main()
