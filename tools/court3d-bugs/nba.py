# OURS BESIDE THE NBA, the same way on both (see README.md here): the awkward
# moments of ../court3d-tape/scan/scan.py (men and ball from above, 10 times a
# second), and how the game flows, possession by possession, split by how it
# began - an average over all of it hides what is off.
#
#   python3 nba.py --real DIR       (21 SportVU games) -> nba.json, kept here
#
# bugs.py asks for ours() and compares; nobody needs the real games again
# unless a measure here changes.
import argparse
import glob
import json
import os
import sys
import warnings
from collections import defaultdict
from multiprocessing import Pool

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "court3d-tape", "scan"))
import scan  # noqa: E402
import loose  # noqa: E402
import sense  # noqa: E402

warnings.simplefilter("ignore", RuntimeWarning)
KEPT = os.path.join(HERE, "nba.json")
# (Measured better on the joints, in detect.py, or not fair at 10 a second.)
NOT = {"walk_with_ball", "bodies_overlap", "ball_on_rim", "too_fast", "lockstep_start"}
# How bad one of them looks when it is seen, as in detect.py.
BAD = dict(
    open_lane_then_jumper=3, dribble_into_man_pullup=2, open_pullup_trailing_d=2, wide_open_jumper=1, parked_long_board=2,
    long_board_runner=2, out_of_bounds_live=2, ft_lane_walkers=2, statue=3, team_frozen=3, holder_stands=2, out_and_back=3,
    pinball_pass=2, unguarded_holder=3, wide_open_catch=1, loose_ball_lying=3, mates_bunched=2, pass_through_man=3, pass_by_man=2,
    pass_into_lane=2, passer_crowded=1, steal_from_afar=3, board_read_early=2, slow_get_back=2, three_seconds=1, **sense.BAD, **loose.BAD,
)


def tape(G):
    """A recorded part (part.py) as scan.py has its games: ten men, 10 Hz."""
    ten = G.on.sum(1) == 10
    idx = np.nonzero(ten)[0]
    idx = idx[idx % 6 == 0]
    if len(idx) < 30:
        return None
    n = len(idx)
    slot = np.argsort(np.where(G.on[idx], G.team[None] * 100000 + G.pids[None], 10**9), 1)[:, :10]
    ar = np.arange(n)[:, None]
    F = dict(src="sim", name=G.key, R=None, fi=idx, t=G.t[idx], gc=G.clock[idx], fast=G.fast[idx], ball=G.ball[idx], rim0=G.rim0[idx])
    F["xy"] = G.xy[idx][ar, slot].astype(float)
    F["team"] = G.team[slot].astype(np.int64)
    F["pid"] = G.pids[slot]
    brk = np.cumsum(~(G.cont & ten))
    same = np.zeros(n, bool)
    same[1:] = (np.diff(idx) == 6) & (brk[idx[1:]] == brk[idx[:-1]]) & np.all(F["pid"][1:] == F["pid"][:-1], 1)
    F["seg"] = np.cumsum(~same)
    run = np.zeros(n, bool)
    run[1:] = (np.diff(F["gc"]) < -0.01) & same[1:]
    F["live"] = run
    F["win"] = np.zeros(n, bool)
    F["hold"] = scan._holder(F)
    scan._finish(F)
    ev = []
    for b in G.beats:
        ty = b.get("type") or ""
        j = int(np.searchsorted(F["t"], b["at"]))
        if j >= n or ty.startswith("fga"):
            continue
        kind = (
            "miss" if ty.startswith("blk") or (ty.startswith("miss") and ty != "missFt")
            else "ft" if ty in ("ft", "missFt")
            else "make" if ty.startswith("fg") or ty == "tp"
            else "reb" if ty in ("orb", "drb")
            else "tov" if ty in ("tov", "stl")
            else "foul" if ty.startswith("pf")
            else None
        )
        if kind:
            ev.append(dict(i=j, kind=kind))
    F["ev"] = ev
    return scan.prep(F)


# ------------------------------------------------------------------ flow


def possessions(G):
    """Every turn with the ball: whose, how it began, from when to when, and
    the shot it ended in. Ball and men only, so the same on both."""
    H = [h for h in G["holds"] if 0 <= G["xy"][h[1], h[0], 1] <= 50 and 0 <= G["xy"][h[1], h[0], 0] <= 94]
    mv = {(m["throw"], m["catch"]): m for m in G["moves"]}
    P, now = [], None
    for k, (s, a, b) in enumerate(H):
        team = int(G["team"][a, s])
        was = H[k - 1] if k else None
        how, t0 = None, a
        if was is None or G["seg"][was[2] - 1] != G["seg"][a]:
            how = "cut"
        else:
            w = was[2] - 1
            m = mv.get((w, a))
            shot = m if m and m["shot"] else None
            dead = (~G["live"][w : a + 1]).sum() > 4
            other = int(G["team"][w, was[0]]) != team
            if shot and shot.get("ft"):
                how = "dead"
            elif shot and other:
                how = "make" if shot.get("made") else "dead" if dead else "def board"
                t0 = shot["atrim"] if how == "make" else a
            elif shot:
                how = "dead" if dead else "off board"
            elif dead:
                how = "dead"
            elif other:
                how = "steal"
        if how is None:
            if now:
                now["holds"].append((s, a, b))
                now["b"] = b
            continue
        if now and was is not None:
            m = mv.get((was[2] - 1, a))
            if m and m["shot"] and not m.get("ft"):
                now["shot"] = m["throw"]
                now["rim"] = m["atrim"]
                now["by"] = m["from"]
        now = dict(team=team, how=how, a=t0, first=a, b=b, holds=[(s, a, b)], shot=None)
        if how != "cut":
            P.append(now)
    return [p for p in P if G["seg"][p["a"]] == G["seg"][p["b"] - 1]]


MEN = (
    ("with the ball", "his man"),
    ("off the ball", "off-ball defender"),
)


def pushes(G):
    """How hard each man speeds up, slows or turns (ft/s/s), 10 times a second."""
    xy, seg = G["xy"], G["seg"]
    A = np.full(xy.shape[:2], np.nan)
    if len(xy) < 9:
        return A
    q = xy.copy()
    q[1:-1] = (xy[2:] + xy[1:-1] + xy[:-2]) / 3
    v = np.zeros_like(q)
    v[1:-1] = (q[2:] - q[:-2]) / (2 * scan.DT)
    A[4:-4] = np.linalg.norm(v[5:-3] - v[3:-5], axis=-1) / (2 * scan.DT)
    A[4:-4][seg[8:] != seg[:-8]] = np.nan
    return A


def flow(G):
    """Numbers of every possession: {measure: {split: [values]}}."""
    out = defaultdict(lambda: defaultdict(list))

    def put(name, how, v):
        if v is not None and np.isfinite(v):
            out[name][how].append(float(v))

    DT = scan.DT
    sp = G["spd"]
    push = pushes(G)
    for p in possessions(G):
        how, a, e = p["how"], p["a"], p["shot"] if p["shot"] is not None else p["b"]
        if e - a < 5:
            continue
        hoop = G["hoop"][min(p["first"] + 3, e - 1)]
        bx = np.abs(G["ball"][:, 0] - hoop[0])
        back = bx[p["first"]] > 47
        if how == "dead":
            how = "throw-in, back court" if back else "throw-in, front court"
        span = np.arange(a, e)
        off = G["team"][a] == p["team"]
        if off.sum() != 5:
            continue
        o, d = np.nonzero(off)[0], np.nonzero(~off)[0]
        if how == "make":
            put("seconds from the make till somebody has it in bounds", how, (p["first"] - a) * DT)
        if back and how != "off board":
            over = np.nonzero(bx[span] < 47)[0]
            put("seconds to half court", how, over[0] * DT if len(over) else None)
            deep = np.nonzero(bx[span] < 30)[0]
            put("seconds till the ball is 30 ft from the rim", how, deep[0] * DT if len(deep) else None)
        if p["shot"] is not None:
            put("seconds to the shot", how, (p["shot"] - a) * DT)
            put("passes before the shot", how, len([1 for x, y in zip(p["holds"], p["holds"][1:]) if x[0] != y[0]]))
            i = p["shot"]
            r = G["rim"][i]
            put("shot's distance (ft)", how, r[p["by"]])
            g = np.linalg.norm(G["xy"][i, d] - G["xy"][i, p["by"]], axis=1).min()
            put("nearest defender at the shot (ft)", "under 10 ft" if r[p["by"]] < 10 else "10 to 22 ft" if r[p["by"]] < 22 else "22 ft and out", g)
            # Who goes to the glass and who gets back, a second after the rim.
            q = p["rim"]
            if q >= 0 and q + 10 < len(G["t"]) and G["seg"][q] == G["seg"][min(q + 10, len(G["t"]) - 1)]:
                put("shooting team within 8 ft of the rim as it gets there", "all", (G["rim"][q, o] < 8).sum())
                put("defense within 8 ft of the rim as it gets there", "all", (G["rim"][q, d] < 8).sum())
                v = sp[q : q + 15]
                put("how fast the shooting team moves after it hits the rim (ft/s)", "all", np.nanmean(v[:, o]))
                put("how fast the defense moves after it hits the rim (ft/s)", "all", np.nanmean(v[:, d]))
        # The men, by how far into it: only with the clock on.
        first = p["first"]
        for lo, hi, word in ((0, 3, "0-3 s"), (3, 7, "3-7 s"), (7, 12, "7-12 s"), (12, 24, "12 s+")):
            f = np.arange(first + int(lo / DT), min(first + int(hi / DT), e))
            f = f[G["live"][f]] if len(f) else f
            if len(f) < 8:
                continue
            S = f"{how}, {word}"
            h = G["hold"][f]
            has = h >= 0
            has &= np.where(has, off[np.clip(h, 0, 9)], False)
            V = sp[f]
            P_ = G["xy"][f]
            put("speed, offense off the ball (ft/s)", S, np.nanmean([np.nanmean(np.delete(V[k][o], np.nonzero(o == h[k])[0])) for k in range(0, len(f), 3)]))
            put("speed, defense (ft/s)", S, np.nanmean(V[:, d]))
            if has.sum() > 5:
                put("speed, man with the ball (ft/s)", S, np.nanmean(V[np.nonzero(has)[0], h[has]]))
            front = bx[f] < 47
            if front.sum() > 8:
                Q = P_[front]
                FF = f[front]
                D = np.linalg.norm(Q[:, o][:, :, None] - Q[:, o][:, None], axis=-1)
                put("how far apart the offense is (ft)", S, D.sum((1, 2)).mean() / 20)
                E = np.linalg.norm(Q[:, o][:, :, None] - Q[:, d][:, None], axis=-1).min(2)
                put("nearest defender to each man on offense (ft)", S, E.mean())
                put("nearest defender to the man with the ball (ft)", S, np.nanmean([E[k][o == G["hold"][FF[k]]].mean() if (o == G["hold"][FF[k]]).any() else np.nan for k in range(len(FF))]))
                lane = (np.abs(Q[..., 1] - 25) < 8) & (np.abs(Q[..., 0] - hoop[0]) < 14)
                put("men on offense in the lane", S, lane[:, o].sum(1).mean())
                put("defenders in the lane", S, lane[:, d].sum(1).mean())
                put("share of men standing (under 1.5 ft/s)", S, np.nanmean(V[front] < 1.5))
                put("share of men running (over 12 ft/s)", S, np.nanmean(V[front] > 12))
        # Touches in the front court: how long, and how hard he pushes off or
        # stops with it (.3 s smoothed; a man at a steady run or stood is 0).
        last = len(p["holds"]) - 1
        for k, (s, x, y) in enumerate(p["holds"]):
            if not (y <= e + 1 and bx[x] < 42 and bx[y - 1] < 42 and G["live"][x:y].all()):
                continue
            shoots = p["shot"] is not None and k == last and s == p["by"]
            if shoots or (0 < k < last and p["holds"][k - 1][0] != s != p["holds"][k + 1][0]):
                word = "the shooter's last" if shoots else "between two passes"
                T = (y - x) * DT
                put("seconds a man keeps the ball, front court", word, T)
                put("touches under a second (share)", word, T < 1)
                put("touches over four seconds (share)", word, T > 4)
            A = push[x:y, s]
            A = A[np.isfinite(A)]
            if len(A) > 4:
                put("man with the ball pushing over 17 ft/s/s (share of his touch)", "all", (A > 17).mean())
                put("man with the ball pushing over 25 ft/s/s (share of his touch)", "all", (A > 25).mean())
        for x, y in zip(p["holds"], p["holds"][1:]):
            if x[0] != y[0] and bx[x[2] - 1] < 42 and y[1] < e:
                T = (y[1] - x[2] + 1) * DT
                far = np.linalg.norm(G["xy"][x[2] - 1, x[0]] - G["xy"][y[1], y[0]])
                if far < 6:
                    continue
                long = "6 to 15 ft" if far < 15 else "15 to 30 ft" if far < 30 else "30 ft and out"
                put("pass, seconds in the air", long, T)
                put("pass, how far (ft)", "all", far)
                put("passes of 30 ft and out (share)", "all", far >= 30)
                fly = np.arange(x[2], y[1])
                if len(fly):
                    put("pass, its highest (ft)", long, G["ball"][fly, 2].max())
                    # (Past a defender: not the one on the passer or the catcher.)
                    B = G["ball"][fly, :2]
                    ends = np.minimum(np.linalg.norm(B - G["xy"][x[2] - 1, x[0]], axis=1), np.linalg.norm(B - G["xy"][y[1], y[0]], axis=1))
                    by = np.linalg.norm(G["xy"][fly][:, d] - B[:, None], axis=-1).min(1)
                    low = (ends > 3) & (by < 3) & (G["ball"][fly, 2] < 8)
                    put("passes within 3 ft of a defender and 8 ft of the floor (share)", long, low.any())
    loose.measured(G, put)
    # How often a half court possession swings: ball movement overall.
    hc = G["HCL"]
    if hc.sum() > 50:
        out["ball's speed across the floor in a set (ft/s)"]["all"].append(float(np.nanmean(np.linalg.norm(G["bv"][hc][:, :2], axis=1))))
    return {k: dict(v) for k, v in out.items()}


def dets(G, which):
    out = {}
    for name, D in scan.DETS.items():
        if not D["nba"] or D["sim_only"] or name in NOT:
            continue
        f, base = D["f"](G)
        out[name] = (f if which == "sim" else len(f), float(base))
    return out


def one_real(job):
    npz, pbp = job
    G = scan.prep(scan.load_real(npz, pbp))
    return os.path.basename(npz)[:-4], dets(G, "real"), flow(G), float(scan.live_min(G))


def middle(v):
    v = np.asarray(v, float)
    q = np.percentile(v, [10, 25, 50, 75, 90])
    return dict(n=len(v), mean=float(v.mean()), sd=float(v.std()), q=[round(float(x), 3) for x in q])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--real", required=True, help="folder with npz/ and pbp/")
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args()
    files = sorted(glob.glob(os.path.join(a.real, "npz", "*.npz")))
    with Pool(a.jobs) as pool:
        got = pool.map(one_real, [(f, os.path.join(a.real, "pbp")) for f in files], 1)
    D = {}
    mins = sum(g[3] for g in got)
    for name in got[0][1]:
        n, b = sum(g[1][name][0] for g in got), sum(g[1][name][1] for g in got)
        D[name] = dict(n=n, base=b, unit=scan.DETS[name]["unit"], title=scan.DETS[name]["title"], what=scan.DETS[name]["what"],
                       live_min=mins, games=[round(g[1][name][0] / max(g[1][name][1], 1e-9), 5) for g in got])
    F = defaultdict(dict)
    for name in sorted({k for g in got for k in g[2]}):
        for how in sorted({h for g in got for h in g[2].get(name, {})}):
            per = [g[2].get(name, {}).get(how, []) for g in got]
            v = [x for p in per for x in p]
            if len(v) >= 40 or how == "all":
                F[name][how] = dict(**middle(v), games=[round(float(np.mean(p)), 3) for p in per if p])
    json.dump(dict(games=len(got), live_min=mins, moments=D, flow=F), open(KEPT, "w"), indent=1)
    print(f"{len(got)} games, {mins:.0f} live minutes -> {KEPT}")


if __name__ == "__main__":
    main()
