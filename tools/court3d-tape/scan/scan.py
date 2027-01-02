# THE AWKWARD-MOMENT SCAN: every moment of a 3D game that would look wrong to
# someone watching, counted, set beside how often the same thing happens in
# real NBA tracking, and ranked by how often a viewer would see it a game.
#
#   python3 scan.py run --tapes /tmp/scan/tapes --real <dir with npz/ and pbp/> --out /tmp/scan/out
#   python3 scan.py pics --out /tmp/scan/out [--det name] [--n 6]
#
# Tapes come from scanTape.test.ts here. The real games are SportVU 2015-16
# at 10 Hz in the npz format of real2npz.py (see README.md). Everything that
# can be measured on both is measured the same way on both, at 10 Hz, from
# where the men and the ball are (no labels the real games lack); the rest
# (facing, joints, the ball against the hands) only on ours, against what a
# body can do.
#
# Writes <out>/scan.json (every detector: counts, rates, NBA rate, excess a
# game, examples), <out>/moments.tsv (every flagged moment: game, time on the
# tape, game clock, men) and <out>/table.md.
import argparse
import csv
import glob
import itertools
import json
import os
import sys
import warnings

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "nba"))
from frames import HOOPS, _attacked, _holder  # noqa: E402

DT = 0.1
SEEN_FAST = 1.5  # shown at up to this speed-up, a viewer sees it
IN_SHOT = 40.0  # ft from the ball: further, the camera likely has him out of the picture

# ---------------------------------------------------------------- loading


def _runs(mask):
    m = np.concatenate([[False], np.asarray(mask, bool), [False]]).astype(np.int8)
    d = np.diff(m)
    return list(zip(np.nonzero(d == 1)[0], np.nonzero(d == -1)[0]))


def _finish(G):
    """Offense, the rim it attacks, half court - the same for both sources."""
    hold = G["hold"]
    n = len(hold)
    off = np.full(n, -1, np.int64)
    last = -1
    for i in range(n):
        if i and G["seg"][i] != G["seg"][i - 1] and G["src"] == "real":
            pass
        h = hold[i]
        if h >= 0:
            last = G["team"][i, h]
        off[i] = last
    G["offteam"] = off
    G["off"] = G["team"] == off[:, None]
    ox = np.where(G["off"], G["xy"][..., 0], np.nan)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        mx = np.nanmean(ox, 1)
    mx = np.where(np.isnan(mx), 47.0, mx)
    # (_attacked skips team 0: shift teams to 1, 2 for it.)
    G["hoop"] = _attacked({"t": G["t"]}, np.where(off >= 0, off + 1, 0), mx)
    # (Ours say which end each team goes at, `rim0` the one team 0 does: read off
    # where its five stand, in a minute or two of a game, it came out the wrong
    # one now and then, and all ten on their way up the floor were going the
    # wrong way.)
    if "rim0" in G:
        x = np.where(off == 1, 94 - G["rim0"], G["rim0"])
        G["hoop"] = np.stack([x, np.full(n, 25.0)], 1)
    right = G["hoop"][:, 0] > 47
    x = G["xy"][..., 0]
    G["hc"] = np.where(right[:, None], x > 47, x < 47).all(1)
    G["live"] = G["live"] & (off >= 0)
    return G


def load_real(npz, pbp_dir):
    Z = np.load(npz, allow_pickle=False)
    G = {k: Z[k] for k in ("t", "seg", "q", "gc", "sc", "ball", "xy", "team", "pid")}
    G["src"] = "real"
    G["name"] = os.path.basename(npz)[:-4]
    gc = G["gc"]
    running = np.zeros(len(gc), bool)
    running[1:] = (np.diff(gc) < -0.01) & (G["seg"][1:] == G["seg"][:-1])
    running[0] = running[1]
    G["live"] = running
    G["fast"] = np.ones(len(gc))
    G["hold"] = _holder({"xy": G["xy"], "ball": G["ball"], "seg": G["seg"]})
    # (Teams as 0, 1, like ours.)
    tv = np.unique(G["team"])
    G["team"] = (G["team"] == tv.max()).astype(np.int64)
    _finish(G)
    ev = []
    gid = str(Z["gid"])
    path = os.path.join(pbp_dir, gid + ".csv")
    if os.path.exists(path):
        for r in csv.DictReader(open(path)):
            typ = int(r["EVENTMSGTYPE"])
            per = int(r["PERIOD"])
            mm, ss = r["PCTIMESTRING"].split(":")
            clk = int(mm) * 60 + int(ss)
            m = np.nonzero(G["q"] == per)[0]
            if len(m) == 0:
                continue
            j = m[np.argmin(np.abs(G["gc"][m] - (clk + 0.5)))]
            if np.abs(G["gc"][j] - clk) > 3:
                continue
            kind = {1: "make", 2: "miss", 3: "ft", 4: "reb", 5: "tov", 6: "foul"}.get(typ)
            if kind:
                ev.append({"i": int(j), "kind": kind})
    G["ev"] = ev
    return G


def load_tape(prefix):
    """Our tape (scanTape.test.ts): the 30 Hz raw frames, and 10 Hz frames in
    the shared format."""
    M = json.load(open(prefix + ".json"))
    A = np.fromfile(prefix + ".f32", np.float32).reshape(M["n"], M["W"])
    H, per = M["HEAD"], M["per"]
    S = A[:, H:].reshape(M["n"], M["SLOTS"], per)
    team_of = {p["pid"]: p["team"] for p in M["players"]}
    R = {"M": M, "A": A, "S": S}
    R["t"] = A[:, 0] / 1000.0
    R["fast"] = A[:, 1]
    R["gc"] = A[:, 3]
    R["ball"] = A[:, 4:7].astype(float)
    R["bk"] = A[:, 7].astype(int)
    R["hpid"] = A[:, 8].astype(int)
    R["ffrom"] = A[:, 9].astype(int)
    R["fto"] = A[:, 10].astype(int)
    R["dstyle"] = A[:, 11].astype(int)
    pidS = np.nan_to_num(S[:, :, 0], nan=-1).astype(int)
    shown = pidS >= 0
    ten = shown.sum(1) == 10
    # Slots in a fixed order (team, pid), as the real games have them.
    tm = np.vectorize(lambda p: team_of.get(p, 9))(pidS)
    key = np.where(shown, tm * 100000 + pidS, 10**9)
    order = np.argsort(key, 1)
    ar = np.arange(M["n"])[:, None]
    R["pid"] = pidS[ar, order]
    R["team"] = tm[ar, order]
    So = S[ar, order]
    R["xy"] = So[:, :, 1:3].astype(float)
    R["z"] = So[:, :, 3].astype(float)
    R["yaw"] = So[:, :, 4].astype(float)
    R["anim"] = np.nan_to_num(So[:, :, 5], nan=-1).astype(int)
    R["moving"] = So[:, :, 6] > 0.5
    R["blend"] = So[:, :, 7].astype(float)
    nj = len(M["joints"])
    if nj:
        R["J"] = So[:, :, 8 : 8 + nj * 3].reshape(M["n"], 10, nj, 3).astype(float)
        R["feet"] = So[:, :, 8 + nj * 3 : 8 + nj * 3 + 2]
    R["ten"] = ten
    cont = np.zeros(M["n"], bool)
    cont[1:] = ten[1:] & ten[:-1] & np.all(R["pid"][1:] == R["pid"][:-1], 1)
    for c in M["cuts"] or []:
        k = int(round(c / 1000.0 / (M["step"] / 1000.0)))
        if 0 <= k < M["n"]:
            cont[k] = False
    # (In close on a man - the interview - the court is out of the picture:
    # cut to it and back.)
    for a, b in M.get("closeUps") or []:
        ka = int(np.ceil(a / M["step"]))
        kb = int(np.ceil(b / M["step"]))
        cont[max(0, ka) : min(M["n"], kb + 1)] = False
    R["cont"] = cont
    R["seg"] = np.cumsum(~cont)
    win = np.zeros(M["n"], bool)
    for a, b in M.get("windows") or []:
        win |= (R["t"] >= a / 1000) & (R["t"] < b / 1000)
    R["win"] = win
    # ---- the 10 Hz frames
    k = max(1, int(round(100 / M["step"])))
    idx = np.nonzero(ten)[0]
    idx = idx[(idx % k) == 0]
    G = {"src": "sim", "name": M["game"], "R": R, "fi": idx}
    for key2 in ("t", "fast", "gc", "ball", "xy", "team", "pid", "win", "z", "yaw", "anim"):
        G[key2] = R[key2][idx]
    c10 = np.zeros(len(idx), bool)
    c10[1:] = (np.diff(idx) == k) & np.all(G["pid"][1:] == G["pid"][:-1], 1)
    # (A cut between two kept frames breaks the run too.)
    brk = np.concatenate([[0], np.cumsum(~cont)])
    c10[1:] &= brk[idx[1:] + 1] == brk[idx[:-1] + 1]
    G["seg"] = np.cumsum(~c10)
    hp = R["hpid"][idx]
    hold = np.full(len(idx), -1)
    for s in range(10):
        hold[(G["pid"][:, s] == hp) & (hp >= 0)] = s
    # (As the real games' holder: a ball up over 9 ft is in the air.)
    hold[G["ball"][:, 2] >= 9] = -1
    G["hold"] = hold
    gc = G["gc"]
    running = np.zeros(len(gc), bool)
    running[1:] = (np.diff(gc) < -0.01) & c10[1:]
    G["live"] = running
    _finish(G)
    ev = []
    for b in M["beats"]:
        ty = b.get("type", "")
        j = int(np.searchsorted(G["t"], b["at"] / 1000.0))
        if j >= len(G["t"]):
            continue
        if ty.startswith("fga"):
            continue
        if ty.startswith("blk"):
            kind = "miss"
        elif ty.startswith("fg") or ty == "tp":
            kind = "make"
        elif ty.startswith("miss") and ty != "missFt":
            kind = "miss"
        elif ty in ("ft", "missFt"):
            kind = "ft"
        elif ty in ("orb", "drb"):
            kind = "reb"
        elif ty in ("tov", "stl"):
            kind = "tov"
        elif ty.startswith("pf"):
            kind = "foul"
        else:
            continue
        ev.append({"i": j, "kind": kind, "type": ty})
    G["ev"] = ev
    return G


# ---------------------------------------------------------------- derived


def kin(xy, seg, dt=DT, win=3):
    """Velocities (n, m, 2), smoothed over `win` frames, within runs."""
    n = len(seg)
    v = np.full(xy.shape, np.nan)
    b = np.nonzero(np.diff(seg) != 0)[0] + 1
    ker = np.ones(win) / win
    h = win // 2
    for s, e in zip([0] + b.tolist(), b.tolist() + [n]):
        if e - s < win + 4:
            continue
        seg_xy = xy[s:e]
        sm = np.empty_like(seg_xy)
        flat = seg_xy.reshape(e - s, -1)
        smf = sm.reshape(e - s, -1)
        for c in range(flat.shape[1]):
            smf[:, c] = np.convolve(flat[:, c], ker, mode="same")
        v[s + h : e - h] = np.gradient(sm[h : e - s - h], dt, axis=0)
    return v


def prep(G):
    n = len(G["t"])
    G["v"] = kin(G["xy"], G["seg"])
    G["spd"] = np.linalg.norm(G["v"], axis=2)
    G["bv"] = kin(G["ball"][:, None, :], G["seg"])[:, 0]
    G["rim"] = np.linalg.norm(G["xy"] - G["hoop"][:, None], axis=2)
    G["L"] = G["live"]
    hcL = G["L"] & G["hc"]
    st = np.zeros(n, bool)
    for a, b in _runs(hcL):
        if b - a >= 30:
            st[a + 30 : b] = True
    G["SET"] = st
    G["HCL"] = hcL
    if G["src"] == "sim":
        G["seen"] = G["fast"] <= SEEN_FAST
    else:
        G["seen"] = np.ones(n, bool)
    # holds: runs of one slot with the ball
    H = []
    h = G["hold"]
    i = 0
    while i < n:
        if h[i] < 0:
            i += 1
            continue
        j = i
        while j + 1 < n and h[j + 1] == h[i] and G["seg"][j + 1] == G["seg"][i]:
            j += 1
        H.append((int(h[i]), i, j + 1))
        i = j + 1
    G["holds"] = H
    # ball moves between holds: passes, shots, changes of hands
    mv = []
    for (s1, a1, b1), (s2, a2, b2) in zip(H, H[1:]):
        if G["seg"][b1 - 1] != G["seg"][a2] or a2 - b1 > 60:
            continue
        thr = b1 - 1
        bb = G["ball"][thr : a2 + 1]
        hp = G["hoop"][thr]
        near = (np.linalg.norm(bb[:, :2] - hp, axis=1) < 4) & (bb[:, 2] > 8)
        same = G["team"][thr, s1] == G["team"][a2, s2]
        mv.append(
            {
                "from": s1,
                "to": s2,
                "a1": a1,
                "throw": thr,
                "catch": a2,
                "b2": b2,
                "same": bool(same),
                "shot": bool(near.any()),
                "atrim": int(thr + np.argmax(near)) if near.any() else -1,
                "live": bool(G["live"][thr] or G["live"][min(thr + 2, n - 1)]),
            }
        )
    G["moves"] = mv
    # shots made/missed from the lines nearest each
    evs = sorted(G["ev"], key=lambda e: e["i"])
    ei = np.array([e["i"] for e in evs]) if evs else np.zeros(0, int)
    for m in mv:
        if not m["shot"]:
            continue
        lo = np.searchsorted(ei, m["throw"] - 15)
        hi = np.searchsorted(ei, m["throw"] + 45)
        kinds = [evs[k]["kind"] for k in range(lo, hi)]
        m["made"] = "make" in kinds and "miss" not in kinds
        m["ft"] = "ft" in kinds and not G["live"][m["throw"]]
    return G


def match(G, i):
    """Defender slot for each offense slot at frame i (min total distance)."""
    off = G["off"][i]
    o = np.nonzero(off)[0]
    d = np.nonzero(~off)[0]
    if len(o) != 5 or len(d) != 5:
        return {}
    P = G["xy"][i]
    D = np.linalg.norm(P[o][:, None] - P[d][None], axis=2)
    best = PERMS[D[np.arange(5)[None, :], PERMS].sum(1).argmin()]
    return {int(o[k]): int(d[best[k]]) for k in range(5)}


PERMS = np.array(list(itertools.permutations(range(5))))


def seg_dist(P, A, B):
    AB = B - A
    L2 = max(1e-9, float((AB**2).sum()))
    u = np.clip(((P - A) * AB).sum(-1) / L2, 0, 1)
    Q = A + u[..., None] * AB
    return np.linalg.norm(P - Q, axis=-1), u


# ---------------------------------------------------------------- detectors
# Each takes G and returns (flags, base): flags are dicts with i (10 Hz frame),
# pids, note; base is how much of the thing the rate is over (live minutes,
# free throws, shots ...), with its unit in DETS.

DETS = {}


def det(name, unit, title, what, alex=False, nba=True, sim_only=False):
    def wrap(f):
        DETS[name] = dict(f=f, unit=unit, title=title, what=what, alex=alex, nba=nba and not sim_only, sim_only=sim_only)
        return f

    return wrap


def live_min(G):
    return G["L"].sum() * DT / 60


def flag(G, i, slots=(), note="", **kw):
    i = int(i)
    pids = [int(G["pid"][i, s]) for s in slots]
    seen = bool(G["seen"][i])
    if slots:
        seen &= bool(np.linalg.norm(G["xy"][i, list(slots)] - G["ball"][i, :2], axis=1).min() < IN_SHOT)
    d = dict(i=i, t=float(G["t"][i]), pids=pids, note=note, seen=seen)
    if G["src"] == "sim":
        d["win"] = bool(G["win"][i])
        d["gc"] = float(G["gc"][i])
    d.update(kw)
    return d


def shots(G, jumpers=False, mind=0):
    out = []
    for m in G["moves"]:
        if not m["shot"] or not m["live"] or m.get("ft"):
            continue
        i = m["throw"]
        d = G["rim"][i, m["from"]]
        if d < mind:
            continue
        if jumpers and d < 10:
            continue
        out.append(m)
    return out


@det("open_lane_then_jumper", "live10", "Open lane to the rim, then a pull-up or a pass instead",
     "Man with the ball 12-30 ft out, nobody within 3 ft of his line to the rim for 0.8 s+, then he pulls up for a jumper or gives it up without going at the rim.", alex=True)
def d_open_lane(G):
    fl = []
    for s, a, b in G["holds"]:
        if not G["SET"][a] or b - a < 8:
            continue
        team = G["team"][a, s]
        openf = np.zeros(b - a, bool)
        for k in range(a, b):
            P = G["xy"][k, s]
            if not 12 <= G["rim"][k, s] <= 30:
                continue
            hp = G["hoop"][k]
            tip = hp + (P - hp) * (4 / max(4.0, np.linalg.norm(P - hp)))
            Ds = G["xy"][k][G["team"][k] != team]
            dd, u = seg_dist(Ds, P, tip)
            openf[k - a] = not (dd < 3).any()
        rr = [(x, y) for x, y in _runs(openf) if y - x >= 8]
        if not rr:
            continue
        x, y = rr[0]
        k0 = a + x
        # what he did next: went at the rim, or not
        dmin = G["rim"][k0 : b, s].min()
        if dmin < G["rim"][k0, s] - 6:
            continue
        nxt = [m for m in G["moves"] if m["throw"] == b - 1]
        what = "jumper" if nxt and nxt[0]["shot"] else ("pass" if nxt and nxt[0]["same"] else "lost it")
        fl.append(flag(G, k0, (s,), what, end=float(G["t"][b - 1])))
    return fl, live_min(G)


@det("dribble_into_man_pullup", "live10", "Dribbles into his own man with no help, then pulls up",
     "Ball handler closes on his own defender (5+ ft to under 3 ft) with nobody else within 8 ft, and pulls up for a jumper within 1.5 s.", alex=True)
def d_into_man(G):
    fl = []
    for m in shots(G, jumpers=True):
        i, s = m["throw"], m["from"]
        a = max(m["a1"], i - 25)
        mu = match(G, i)
        dsl = mu.get(s)
        if dsl is None:
            continue
        d = np.linalg.norm(G["xy"][a : i + 1, s] - G["xy"][a : i + 1, dsl], axis=1)
        if len(d) < 6:
            continue
        k = int(np.argmin(d))
        if d[k] >= 3 or d[:max(1, k)].max() < 5:
            continue
        kk = a + k
        if i - kk > 15:
            continue
        # he went to his man (not the man to him)
        v = G["v"][kk - 2 if kk >= 2 else kk, s]
        toward = G["xy"][kk, dsl] - G["xy"][kk, s]
        tn = np.linalg.norm(toward)
        if not np.isfinite(v).all() or tn < 1e-6 or (v @ toward) / tn < 3:
            continue
        others = [j for j in range(10) if G["team"][kk, j] != G["team"][kk, s] and j != dsl]
        if (np.linalg.norm(G["xy"][kk, others] - G["xy"][kk, s], axis=1) < 8).any():
            continue
        fl.append(flag(G, kk, (s, dsl), f"{d[k]:.1f} ft, shot {(i - kk) / 10:.1f} s later"))
    return fl, live_min(G)


@det("open_pullup_trailing_d", "shots", "Wide-open pull-up with the defender trailing behind",
     "Jumper (10 ft+) with nobody within 5 ft at the release and the nearest defender behind the shooter (further from the rim).", alex=True)
def d_trailing(G):
    fl = []
    sh = shots(G, jumpers=True)
    for m in sh:
        i, s = m["throw"], m["from"]
        other = G["team"][i] != G["team"][i, s]
        d = np.linalg.norm(G["xy"][i][other] - G["xy"][i, s], axis=1)
        j = np.nonzero(other)[0][np.argmin(d)]
        if d.min() < 5 or d.min() > 12:
            continue
        if G["rim"][i, j] > G["rim"][i, s] + 1:
            fl.append(flag(G, i, (s, j), f"nearest {d.min():.1f} ft, behind him"))
    return fl, max(1, len(sh))


@det("wide_open_jumper", "shots", "Wide-open jumpers (nobody within 6 ft)",
     "Share of jumpers (10 ft+) with no defender within 6 ft at the release.")
def d_wide_open(G):
    fl = []
    sh = shots(G, jumpers=True)
    for m in sh:
        i, s = m["throw"], m["from"]
        other = G["team"][i] != G["team"][i, s]
        d = np.linalg.norm(G["xy"][i][other] - G["xy"][i, s], axis=1)
        if d.min() > 6:
            fl.append(flag(G, i, (s,), f"nearest {d.min():.1f} ft"))
    return fl, max(1, len(sh))


@det("parked_long_board", "misses", "Rebounder parked far away, then sprints to a long board",
     "Missed shot rebounded by a man who was 15 ft+ from where he got it when it went up, standing (under 2 ft/s) as it was shot, and ran there at 14 ft/s+.", alex=True)
def d_parked(G):
    fl = []
    nmiss = 0
    for m in G["moves"]:
        if not m["shot"] or not m["live"] or m.get("made") or m.get("ft"):
            continue
        nmiss += 1
        i, c, r = m["throw"], m["catch"], m["to"]
        if c - i > 60:
            continue
        gather = G["xy"][c, r]
        d0 = np.linalg.norm(G["xy"][i, r] - gather)
        if d0 < 15:
            continue
        sp0 = np.nanmean(G["spd"][max(0, i - 5) : i + 1, r])
        top = np.nanmax(G["spd"][i : c + 1, r]) if c > i else 0
        if sp0 < 2 and top >= 14:
            fl.append(flag(G, i, (r,), f"{d0:.0f} ft away, stood {sp0:.1f} ft/s, top {top:.0f} ft/s", gather=float(G["t"][c])))
    return fl, max(1, nmiss)


@det("long_board_runner", "misses", "Long run to a rebound (any start)",
     "Missed shot rebounded by a man 20 ft+ from where he gathered it at the release.")
def d_long_run(G):
    fl = []
    nmiss = 0
    for m in G["moves"]:
        if not m["shot"] or not m["live"] or m.get("made") or m.get("ft"):
            continue
        nmiss += 1
        i, c, r = m["throw"], m["catch"], m["to"]
        if c - i > 60:
            continue
        d0 = np.linalg.norm(G["xy"][i, r] - G["xy"][c, r])
        if d0 >= 20:
            fl.append(flag(G, i, (r,), f"{d0:.0f} ft"))
    return fl, max(1, nmiss)


def oob(P):
    return np.maximum.reduce([-P[..., 0], P[..., 0] - 94, -P[..., 1], P[..., 1] - 50])


@det("out_of_bounds_live", "live10", "Men out of bounds with the ball live",
     "Any man 1.5 ft+ past a line for 0.5 s+ while the clock runs (the man with the ball: 0.5 ft).", alex=True)
def d_oob(G):
    fl = []
    o = oob(G["xy"])
    hold = G["hold"]
    for s in range(10):
        thr = np.where(hold == s, 0.5, 1.5)
        bad = (o[:, s] > thr) & G["L"]
        for a, b in _runs(bad):
            if b - a >= 5:
                fl.append(flag(G, a, (s,), ("with the ball, " if (hold[a:b] == s).any() else "") + f"{o[a:b, s].max():.1f} ft out"))
    return fl, live_min(G)


def free_throws(G):
    """Free throws, from the tracking: the clock stopped, a man holding at the
    line, the ball then to the rim."""
    out = []
    for m in G["moves"]:
        if not m["shot"]:
            continue
        i, s = m["throw"], m["from"]
        if G["live"][i]:
            continue
        hp = G["hoop"][i]
        P = G["xy"][i, s]
        if not (13 <= abs(P[0] - hp[0]) <= 15.5 and abs(P[1] - 25) < 2.5):
            continue
        out.append(m)
    return out


@det("ft_lane_walkers", "fts", "Men walking around during a free throw",
     "In the 1.5 s before a free throw leaves the shooter's hand, a man in a lane space moves 2.5 ft+ (walking to his spot, not shifting his weight; men behind the arc may walk).", alex=True)
def d_ft(G):
    fl = []
    fts = free_throws(G)
    for m in fts:
        i, s = m["throw"], m["from"]
        a = i - 15
        if a < 0 or G["seg"][a] != G["seg"][i]:
            continue
        d = np.linalg.norm(G["xy"][i] - G["xy"][a], axis=1)
        d[s] = 0
        hp = G["hoop"][i]
        P = G["xy"][i]
        depth = np.abs(P[:, 0] - hp[0]) + 5.25
        d[~((np.abs(P[:, 1] - 25) > 6) & (np.abs(P[:, 1] - 25) < 12) & (depth < 21))] = 0
        if d.max() >= 2.5:
            j = int(np.argmax(d))
            fl.append(flag(G, a, (j,), f"{d.max():.1f} ft in 1.5 s"))
    return fl, max(1, len(fts))


@det("ball_on_rim", "live10", "Ball sitting on the rim",
     "The ball within 1.6 ft of the rim's middle at rim height (9.6-10.8 ft) for 1 s+ (a real roll round the rim is about half a second).", alex=True)
def d_rim(G):
    fl = []
    b = G["ball"]
    sit = np.zeros(len(b), bool)
    for hp in HOOPS:
        sit |= (np.linalg.norm(b[:, :2] - hp, axis=1) < 1.6) & (b[:, 2] > 9.6) & (b[:, 2] < 10.8)
    for a, c in _runs(sit):
        if c - a >= 10 and G["seg"][a] == G["seg"][c - 1]:
            fl.append(flag(G, a, (), f"{(c - a) / 10:.1f} s"))
    return fl, live_min(G)


@det("statue", "live10", "Man standing still a long time in a set play",
     "Anyone under 0.5 ft/s for 5 s+ while the ball is live in the half court.")
def d_statue(G):
    fl = []
    for s in range(10):
        st = (G["spd"][:, s] < 0.5) & G["SET"]
        for a, b in _runs(st):
            if b - a >= 50:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.0f} s{' with the ball' if (G['hold'][a:b] == s).all() else ''}"))
    return fl, live_min(G)


@det("team_frozen", "live10", "Whole offense standing around",
     "4+ of the 5 on offense under 1 ft/s for 2 s+ while the ball is live in the half court.")
def d_frozen(G):
    fl = []
    still = (G["spd"] < 1) & G["off"]
    m = (still.sum(1) >= 4) & G["SET"]
    for a, b in _runs(m):
        if b - a >= 20:
            fl.append(flag(G, a, (), f"{(b - a) / 10:.1f} s"))
    return fl, live_min(G)


@det("holder_stands", "live10", "Man with the ball standing still for 3 s+",
     "The man with the ball under 1 ft/s for 3 s+ in the live half court.")
def d_hold_stand(G):
    fl = []
    for s, a, b in G["holds"]:
        st = (G["spd"][a:b, s] < 1) & G["SET"][a:b]
        for x, y in _runs(st):
            if y - x >= 30:
                fl.append(flag(G, a + x, (s,), f"{(y - x) / 10:.1f} s"))
    return fl, live_min(G)


@det("bodies_overlap", "live10", "Two men inside each other",
     "Two men's middles under 1.0 ft apart for 0.3 s+ (any time on the floor).")
def d_overlap(G):
    fl = []
    xy = G["xy"]
    for a in range(10):
        for b in range(a + 1, 10):
            d = np.linalg.norm(xy[:, a] - xy[:, b], axis=1)
            for x, y in _runs(d < 1.0):
                if y - x >= 3 and G["seg"][x] == G["seg"][y - 1]:
                    fl.append(flag(G, x, (a, b), f"{d[x:y].min():.2f} ft"))
    return fl, live_min(G)


@det("too_fast", "live10", "Faster than a man can run",
     "Anyone over 23 ft/s (the fastest NBA men top out about 21-22).")
def d_fast(G):
    fl = []
    for s in range(10):
        for a, b in _runs(G["spd"][:, s] > 23):
            if b - a >= 2:
                fl.append(flag(G, a, (s,), f"{np.nanmax(G['spd'][a:b, s]):.0f} ft/s"))
    return fl, live_min(G)


@det("out_and_back", "live10", "Runs one way, then turns straight back",
     "A man at 6 ft/s+ goes 6 ft+ one way, then turns 150 degrees+ and comes back 5 ft+ within 2 s (live ball).")
def d_reverse(G):
    fl = []
    for s in range(10):
        sp = G["spd"][:, s]
        fast = (sp > 6) & G["L"]
        rr = [(a, b) for a, b in _runs(fast) if b - a >= 3]
        for (a1, b1), (a2, b2) in zip(rr, rr[1:]):
            if a2 - b1 > 8 or G["seg"][a1] != G["seg"][b2 - 1]:
                continue
            d1 = G["xy"][b1 - 1, s] - G["xy"][a1, s]
            d2 = G["xy"][b2 - 1, s] - G["xy"][a2, s]
            n1, n2 = np.linalg.norm(d1), np.linalg.norm(d2)
            if n1 < 6 or n2 < 5:
                continue
            if (d1 @ d2) / (n1 * n2) < np.cos(np.radians(150)):
                fl.append(flag(G, a1, (s,), f"{n1:.0f} ft out, {n2:.0f} ft back"))
    return fl, live_min(G)


@det("lockstep_start", "live10", "Several men setting off on the same beat",
     "3+ men of one team going from under 2 ft/s to over 6 ft/s within the same 0.2 s (live ball).")
def d_lockstep(G):
    fl = []
    sp = G["spd"]
    n = len(sp)
    go = np.zeros((n, 10), bool)
    for s in range(10):
        for a, b in _runs(sp[:, s] < 2):
            if b - a >= 5 and b + 4 < n and np.nanmax(sp[b : b + 5, s]) > 6:
                go[b, s] = True
    last = -99
    for i in range(1, n - 1):
        if not G["L"][i] or i - last < 10:
            continue
        w = go[i : i + 2].any(0)
        for tm in (0, 1):
            m = w & (G["team"][i] == tm)
            if m.sum() >= 3:
                fl.append(flag(G, i, tuple(np.nonzero(m)[0]), f"{m.sum()} together"))
                last = i
    return fl, live_min(G)


@det("pinball_pass", "live10", "Catch and throw on at once",
     "A pass caught and passed on within 0.2 s (live).")
def d_pinball(G):
    fl = []
    for m1, m2 in zip(G["moves"], G["moves"][1:]):
        if m1["shot"] or m2["shot"] or not m1["same"] or not m2["same"] or not m1["live"]:
            continue
        if m2["a1"] == m1["catch"] and m2["throw"] - m1["catch"] <= 2:
            fl.append(flag(G, m1["catch"], (m1["to"],), ""))
    return fl, live_min(G)


@det("unguarded_holder", "live10", "Ball handler left unguarded",
     "Man with the ball 15-30 ft out in the half court, nobody within 8 ft, for 1.5 s+.")
def d_unguarded(G):
    fl = []
    for s, a, b in G["holds"]:
        if not G["SET"][a:b].any():
            continue
        tm = G["team"][a, s]
        un = np.zeros(b - a, bool)
        for k in range(a, b):
            if not G["SET"][k] or not 15 <= G["rim"][k, s] <= 30:
                continue
            Ds = G["xy"][k][G["team"][k] != tm]
            un[k - a] = (np.linalg.norm(Ds - G["xy"][k, s], axis=1) >= 8).all()
        for x, y in _runs(un):
            if y - x >= 15:
                fl.append(flag(G, a + x, (s,), f"{(y - x) / 10:.1f} s"))
                break
    return fl, live_min(G)


@det("wide_open_catch", "live10", "Catch with nobody near",
     "A pass caught 25 ft or less from the rim in the half court with no defender within 10 ft.")
def d_open_catch(G):
    fl = []
    for m in G["moves"]:
        if m["shot"] or not m["same"] or not m["live"]:
            continue
        c, s = m["catch"], m["to"]
        if not G["SET"][c] or G["rim"][c, s] > 25:
            continue
        Ds = G["xy"][c][G["team"][c] != G["team"][c, s]]
        if (np.linalg.norm(Ds - G["xy"][c, s], axis=1) > 10).all():
            fl.append(flag(G, c, (s,), f"{G['rim'][c, s]:.0f} ft out"))
    return fl, live_min(G)


@det("loose_ball_lying", "live10", "Loose ball lying on the floor",
     "Live ball under 1.5 ft high, nobody holding it, for 1.5 s+.")
def d_loose(G):
    fl = []
    lie = (G["ball"][:, 2] < 1.5) & (G["hold"] < 0) & G["L"]
    for a, b in _runs(lie):
        if b - a >= 15:
            fl.append(flag(G, a, (), f"{(b - a) / 10:.1f} s"))
    return fl, live_min(G)


@det("mates_bunched", "live10", "Two teammates bunched off the ball",
     "Two off-ball men on offense within 5 ft of each other for 2 s+ in a set play.")
def d_bunch(G):
    fl = []
    for a in range(10):
        for b in range(a + 1, 10):
            same = (G["team"][:, a] == G["team"][:, b]) & G["off"][:, a]
            d = np.linalg.norm(G["xy"][:, a] - G["xy"][:, b], axis=1)
            m = same & (d < 5) & G["SET"] & (G["hold"] != a) & (G["hold"] != b)
            for x, y in _runs(m):
                if y - x >= 20:
                    fl.append(flag(G, x, (a, b), f"{(y - x) / 10:.1f} s"))
    return fl, live_min(G)


# (A pass's flight, the same on both: from its first frame out of the
# passer's hands - the real games' holder is let go a frame late, once the
# ball is 3 ft off him, so a frame before that - to the catch, every frame
# in FLIGHT_SUB steps, men and ball straight between frames; not where the
# ball is still within 2.5 ft of either man. Yields (frame, ball, men).)
FLIGHT_SUB = 5


def flight(G, m):
    a, c = m["throw"], m["catch"]
    s = a - 1 if G["src"] == "real" and a > 0 and G["seg"][a - 1] == G["seg"][a] else a
    for k in range(s, c):
        for q in range(FLIGHT_SUB):
            w = q / FLIGHT_SUB
            b = G["ball"][k] * (1 - w) + G["ball"][k + 1] * w
            P = G["xy"][k] * (1 - w) + G["xy"][k + 1] * w
            if min(np.linalg.norm(b[:2] - P[m["from"]]), np.linalg.norm(b[:2] - P[m["to"]])) < 2.5:
                continue
            yield k, b, P


@det("pass_through_man", "live10", "Pass goes through a defender",
     "A completed pass whose flight, away from the passer's and catcher's hands, goes within 1.2 ft of a defender's middle at body height (3-6.5 ft).")
def d_pass_through(G):
    fl = []
    for m in G["moves"]:
        if m["shot"] or not m["same"] or not m["live"]:
            continue
        a = m["throw"]
        tm = G["team"][a, m["from"]]
        Ds = np.nonzero(G["team"][a] != tm)[0]
        for k, b, P in flight(G, m):
            if not 3 <= b[2] <= 6.5:
                continue
            d = np.linalg.norm(P[Ds] - b[:2], axis=1)
            if d.min() < 1.2:
                fl.append(flag(G, k, (m["from"], m["to"], int(Ds[np.argmin(d)])), f"{d.min():.1f} ft"))
                break
    return fl, live_min(G)


@det("pass_by_man", "passes", "Pass goes by a defender at body height",
     "Share of completed passes 8 ft+ whose flight, away from the passer's and catcher's hands, comes within 3 ft of a defender's middle at body height (3-6.5 ft) - an NBA pass with a man that near goes up over him.")
def d_pass_by(G):
    fl = []
    n = 0
    for m in G["moves"]:
        if m["shot"] or not m["same"] or not m["live"]:
            continue
        a = m["throw"]
        if np.linalg.norm(G["xy"][m["catch"], m["to"]] - G["xy"][a, m["from"]]) < 8:
            continue
        n += 1
        tm = G["team"][a, m["from"]]
        Ds = np.nonzero(G["team"][a] != tm)[0]
        near = np.inf
        for k, b, P in flight(G, m):
            if 3 <= b[2] <= 6.5:
                near = min(near, np.linalg.norm(P[Ds] - b[:2], axis=1).min())
        if near < 3:
            fl.append(flag(G, a, (m["from"], m["to"]), f"{near:.1f} ft"))
    return fl, max(1, n)


@det("pass_into_lane", "passes", "Pass thrown through a defender's reach",
     "Share of completed passes with a defender within 3 ft of the line from passer to catcher at the throw.")
def d_lane(G):
    fl = []
    n = 0
    for m in G["moves"]:
        if m["shot"] or not m["same"] or not m["live"]:
            continue
        # (As it leaves his hands: the real games' holder is let go a frame
        # late - see flight.)
        a = m["throw"]
        if G["src"] == "real" and a > 0 and G["seg"][a - 1] == G["seg"][a]:
            a -= 1
        A, B = G["xy"][a, m["from"]], G["xy"][m["catch"], m["to"]]
        if np.linalg.norm(B - A) < 8:
            continue
        n += 1
        Ds = np.nonzero(G["team"][a] != G["team"][a, m["from"]])[0]
        d, u = seg_dist(G["xy"][a, Ds], A, B)
        mid = (u > 0.15) & (u < 0.85)
        if (d[mid] < 3).any():
            fl.append(flag(G, a, (m["from"], m["to"]), f"{d[mid].min():.1f} ft"))
    return fl, max(1, n)


@det("passer_crowded", "passes", "Defender on top of the passer as he throws",
     "Share of completed passes 8 ft+ with a defender's middle within 3 ft of the passer's at the throw.")
def d_passer_crowded(G):
    fl = []
    n = 0
    for m in G["moves"]:
        if m["shot"] or not m["same"] or not m["live"]:
            continue
        a = m["throw"]
        if G["src"] == "real" and a > 0 and G["seg"][a - 1] == G["seg"][a]:
            a -= 1
        A, B = G["xy"][a, m["from"]], G["xy"][m["catch"], m["to"]]
        if np.linalg.norm(B - A) < 8:
            continue
        n += 1
        Ds = np.nonzero(G["team"][a] != G["team"][a, m["from"]])[0]
        d = np.linalg.norm(G["xy"][a, Ds] - A, axis=1)
        if d.min() < 3:
            fl.append(flag(G, a, (m["from"], int(Ds[np.argmin(d)])), f"{d.min():.1f} ft"))
    return fl, max(1, n)


@det("steal_from_afar", "steals", "Steal by a man who was nowhere near",
     "A pass picked off by a defender who was 8 ft+ from its line when it was thrown.")
def d_steal_far(G):
    fl = []
    n = 0
    for m in G["moves"]:
        if m["shot"] or m["same"] or not m["live"]:
            continue
        a, c = m["throw"], m["catch"]
        if c - a < 2:
            continue
        n += 1
        A, B = G["xy"][a, m["from"]], G["ball"][c, :2]
        d, u = seg_dist(G["xy"][a, m["to"]][None], A, B)
        if d[0] >= 8:
            fl.append(flag(G, a, (m["from"], m["to"]), f"{d[0]:.0f} ft from the line"))
    return fl, max(1, n)


@det("board_read_early", "misses", "Rebounder heads for the landing spot before the shot is up",
     "On long misses (gathered 12 ft+ from the rim), the rebounder already running 4 ft/s+ within 30 degrees of where he will get it at the release.")
def d_precog(G):
    fl = []
    n = 0
    for m in G["moves"]:
        if not m["shot"] or not m["live"] or m.get("made") or m.get("ft"):
            continue
        i, c, r = m["throw"], m["catch"], m["to"]
        if c - i > 60 or G["rim"][c, r] < 12:
            continue
        n += 1
        to = G["xy"][c, r] - G["xy"][i, r]
        L = np.linalg.norm(to)
        v = G["v"][i, r]
        if L < 6 or not np.isfinite(v).all():
            continue
        sp = np.linalg.norm(v)
        if sp >= 4 and (v @ to) / (sp * L) > np.cos(np.radians(30)):
            fl.append(flag(G, i, (r,), f"{sp:.0f} ft/s toward it, {L:.0f} ft away"))
    return fl, max(1, n)


@det("slow_get_back", "live10", "Defense jogging back on a fast break",
     "Ball pushed up the floor at 12 ft/s+ and a defender behind the ball going back at under 8 ft/s, for 1 s+.")
def d_getback(G):
    fl = []
    bsp = np.linalg.norm(G["bv"][:, :2], axis=1)
    for s in range(10):
        dfn = ~G["off"][:, s]
        hp = G["hoop"]
        dirx = np.sign(hp[:, 0] - 47)
        # behind the ball: further from the rim the ball goes at
        behind = (np.abs(G["xy"][:, s, 0] - hp[:, 0]) > np.abs(G["ball"][:, 0] - hp[:, 0]) + 2)
        back_v = G["v"][:, s, 0] * dirx
        m = G["L"] & ~G["hc"] & dfn & behind & (bsp > 12) & (back_v < 8)
        for a, b in _runs(m):
            if b - a >= 10:
                fl.append(flag(G, a, (s,), f"{np.nanmean(back_v[a:b]):.0f} ft/s back"))
    return fl, live_min(G)


@det("three_seconds", "live10", "Camped in the lane",
     "A man on offense in the lane for 3.5 s+ in a row (live) - a three-second call in a real game.")
def d_3s(G):
    fl = []
    hp = G["hoop"]
    depth = np.where(hp[:, None, 0] > 47, 94 - G["xy"][..., 0], G["xy"][..., 0])
    lane = (np.abs(G["xy"][..., 1] - 25) < 8) & (depth < 19)
    for s in range(10):
        m = lane[:, s] & G["off"][:, s] & G["L"]
        for a, b in _runs(m):
            if b - a >= 35:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.1f} s"))
    return fl, live_min(G)


@det("walk_with_ball", "live10", "Walks with the ball without dribbling",
     "Man with the ball (live) moves 8 ft+ while the ball never goes below 3.5 ft - no dribble.")
def d_travel(G):
    fl = []
    for s, a, b in G["holds"]:
        if not G["L"][a:b].any():
            continue
        P = G["xy"][a:b, s]
        if len(P) < 3:
            continue
        span = np.linalg.norm(P - P[0], axis=1).max()
        if span >= 8 and G["ball"][a:b, 2].min() > 3.5:
            fl.append(flag(G, a, (s,), f"{span:.0f} ft"))
    return fl, live_min(G)


# ---- ours only (30 Hz, facing, joints, ball against the hands)


def flag30(R, f, slots=(), note="", G=None):
    f = int(f)
    seen = bool(R["fast"][f] <= SEEN_FAST)
    if slots:
        seen &= bool(np.linalg.norm(R["xy"][f, list(slots)] - R["ball"][f, :2], axis=1).min() < IN_SHOT)
    return dict(
        i=-1,
        f=f,
        t=float(R["t"][f]),
        gc=float(R["gc"][f]),
        pids=[int(R["pid"][f, s]) for s in slots],
        note=note,
        seen=seen,
        win=bool(R["win"][f]),
    )


def shown_min30(R):
    return (R["ten"] & (R["fast"] <= SEEN_FAST)).sum() * R["M"]["step"] / 1000 / 60


def wrap(a):
    return (a + np.pi) % (2 * np.pi) - np.pi


@det("facing_whip", "shown10", "Snaps round to face another way",
     "A man's body turns 90 degrees+ in 0.15 s or less without a spin or a jump (ours only: real tracking has no facing).", alex=True, sim_only=True)
def d_whip(G):
    R = G["R"]
    fl = []
    yaw = R["yaw"]
    n = len(yaw)
    k = 4  # 0.133 s at 30 Hz
    names = R["M"]["anims"]
    spin = np.array([("spin" in a.lower() or "360" in a or "dunk" in a.lower()) for a in names] + [False])
    for s in range(10):
        same = np.zeros(n, bool)
        same[k:] = np.all(R["pid"][k:, s : s + 1] == R["pid"][:-k, s : s + 1], 1)
        for j in range(1, k + 1):
            same[k:] &= R["cont"][k - j + 1 : n - j + 1]
        dy = np.abs(wrap(yaw[k:, s] - yaw[:-k, s]))
        whip = np.zeros(n, bool)
        whip[k:] = (dy > np.radians(90)) & same[k:]
        whip &= ~spin[R["anim"][:, s]]
        whip &= R["z"][:, s] < 0.3
        last = -99
        for a, b in _runs(whip):
            if a - last < 15:
                continue
            last = a
            fl.append(flag30(R, a, (s,), f"{np.degrees(dy[max(0, a - k):b].max()):.0f} deg in {k / 30:.2f} s, {names[R['anim'][a, s]]}"))
    return fl, shown_min30(R)


@det("facing_flip_back", "shown10", "Turns to look, then straight back",
     "Body turns 60 degrees+ one way and 50 degrees+ back within 0.6 s, standing or walking (the 'turn to the ball at a catch, then back').", alex=True, sim_only=True)
def d_flip(G):
    R = G["R"]
    fl = []
    yaw = R["yaw"]
    for s in range(10):
        y = np.unwrap(np.nan_to_num(yaw[:, s]))
        # turning points of the facing
        dy = np.diff(y)
        sgn = np.sign(np.where(np.abs(dy) < np.radians(1.5), 0, dy))
        # runs of one direction
        k = 0
        segs = []
        while k < len(sgn):
            if sgn[k] == 0:
                k += 1
                continue
            j = k
            while j + 1 < len(sgn) and sgn[j + 1] == sgn[k]:
                j += 1
            segs.append((k, j + 1, y[j + 1] - y[k]))
            k = j + 1
        for (a1, b1, t1), (a2, b2, t2) in zip(segs, segs[1:]):
            if a2 - b1 > 4 or b2 - a1 > 18:
                continue
            if abs(t1) > np.radians(60) and abs(t2) > np.radians(50) and np.sign(t1) != np.sign(t2):
                if not (R["cont"][a1 + 1 : b2 + 1].all() and R["z"][a1, s] < 0.3):
                    continue
                fl.append(flag30(R, a1, (s,), f"{np.degrees(abs(t1)):.0f} then {np.degrees(abs(t2)):.0f} deg in {(b2 - a1) / 30:.1f} s"))
    return fl, shown_min30(R)


def _yaw10(G, i, s):
    """His facing at 10 Hz frame i (from the 30 Hz tape)."""
    return float(G["R"]["yaw"][G["fi"][i], s])


def _off_angle(yaw, vec):
    return abs(np.degrees(wrap(np.arctan2(vec[1], vec[0]) - yaw)))


@det("shoots_facing_away", "shots", "Shoots without facing the rim",
     "A jumper released with his body turned 45 degrees+ away from the rim (ours only; fadeaways turn about 20-30).", sim_only=True)
def d_shoot_face(G):
    fl = []
    # (A lob up to a man at the rim reads as a shot from where the ball goes:
    # not one - ours know where it was thrown to.)
    R = G["R"]
    fi = G["fi"]
    sh = [m for m in shots(G, jumpers=True) if not (R["fto"][fi[m["throw"]] : fi[m["throw"]] + 7] >= 0).any()]
    for m in sh:
        i, s = m["throw"], m["from"]
        ang = _off_angle(_yaw10(G, i, s), G["hoop"][i] - G["xy"][i, s])
        if ang > 45:
            fl.append(flag(G, i, (s,), f"{ang:.0f} deg off"))
    return fl, max(1, len(sh))


@det("pass_catch_facing_away", "passes", "Passes or catches facing away",
     "A pass thrown with the passer turned 110 degrees+ from the catcher, or caught with the catcher turned 120 degrees+ from where it came (ours only).", sim_only=True)
def d_pass_face(G):
    fl = []
    n = 0
    for m in G["moves"]:
        if m["shot"] or not m["same"] or not m["live"]:
            continue
        a, c = m["throw"], m["catch"]
        A, B = G["xy"][a, m["from"]], G["xy"][c, m["to"]]
        if np.linalg.norm(B - A) < 8:
            continue
        n += 1
        t_ang = _off_angle(_yaw10(G, a, m["from"]), B - A)
        c_ang = _off_angle(_yaw10(G, c, m["to"]), G["ball"][max(a, c - 2), :2] - B)
        if t_ang > 110:
            fl.append(flag(G, a, (m["from"],), f"thrown {t_ang:.0f} deg away"))
        elif c_ang > 120:
            fl.append(flag(G, c, (m["to"],), f"caught {c_ang:.0f} deg away"))
    return fl, max(1, n)


@det("runs_backward_fast", "shown10", "Runs backward or sideways at full speed",
     "Moving 12 ft/s+ for 0.3 s+ with his body facing 100 degrees+ away from where he goes (a backpedal or slide tops out near 10) (ours only).", sim_only=True)
def d_backrun(G):
    R = G["R"]
    fl = []
    xy = R["xy"]
    v = np.zeros(xy.shape)
    v[1:] = np.diff(xy, axis=0) * 30
    v[1:][~R["cont"][1:]] = 0
    sp = np.linalg.norm(v, axis=2)
    ang = np.abs(np.degrees(wrap(np.arctan2(v[..., 1], v[..., 0]) - R["yaw"])))
    names = R["M"]["anims"]
    for s in range(10):
        m = (sp[:, s] > 12) & (ang[:, s] > 100) & (R["z"][:, s] < 0.3)
        for a, b in _runs(m):
            if b - a >= 9:
                fl.append(flag30(R, a, (s,), f"{sp[a:b, s].mean():.0f} ft/s, {ang[a:b, s].mean():.0f} deg off, {names[R['anim'][a, s]]}"))
    return fl, shown_min30(R)


GAITS = {"walk", "jog", "run", "sprint"}
FEET = GAITS | {"sideStep", "shuffle", "slide", "back", "backWalk", "backpedal", "dribble", "dribbleWalk", "dribbleRun"}


@det("gait_flicker", "shown10", "Steps flicker between two ways of moving",
     "His animation goes A to B and back to A within 0.4 s, B drawn more than half way, both ways of stepping (e.g. sidestep-walk-sidestep; walk/jog/run surges and passes on the way left out).", sim_only=True)
def d_flicker(G):
    R = G["R"]
    fl = []
    an = R["anim"]
    names = R["M"]["anims"]
    for s in range(10):
        a = an[:, s]
        ch = np.nonzero((a[1:] != a[:-1]) & R["cont"][1:])[0] + 1
        last = -99
        for c1, c2 in zip(ch, ch[1:]):
            if c2 - c1 > 12 or a[c1 - 1] != a[c2] or c1 - last <= 15:
                continue
            # (Walk, jog, run and sprint blend into each other by speed:
            # a surge through one is not a flicker.)
            if names[a[c1]] in GAITS and names[a[c2]] in GAITS:
                continue
            # (Feet only: a pass or a catch on the way is not a change of step.)
            if names[a[c1]] not in FEET or names[a[c2]] not in FEET:
                continue
            # (Only if the middle one is drawn more than half: the blend from
            # the last animation, from.w, under 0.5 at some point.)
            if np.nanmin(R["blend"][c1:c2, s]) >= 0.5:
                continue
            last = c1
            fl.append(flag30(R, c1, (s,), f"{names[a[c1 - 1]]} > {names[a[c1]]} > {names[a[c2]]}"))
    return fl, shown_min30(R)


@det("torsos_overlap", "shown10", "Two bodies inside each other",
     "Two men's chests or hips under 0.8 ft apart for 0.2 s+ (ours only, from the drawn joints).", sim_only=True)
def d_torso(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    names = R["M"]["joints"]
    pe, ch = names.index("pelvis"), names.index("chest")
    J = R["J"]
    for a in range(10):
        for b in range(a + 1, 10):
            d = np.minimum(
                np.linalg.norm(J[:, a, pe] - J[:, b, pe], axis=1),
                np.linalg.norm(J[:, a, ch] - J[:, b, ch], axis=1),
            )
            for x, y in _runs((d < 0.8) & R["cont"]):
                if y - x >= 6:
                    fl.append(flag30(R, x, (a, b), f"{d[x:y].min():.2f} ft for {(y - x) / 30:.1f} s"))
    return fl, shown_min30(R)


@det("teleport", "shown10", "Jumps from one spot to another",
     "A man's middle moves 1.5 ft+ between two frames 1/30 s apart (45 ft/s), or the ball 4 ft+ (120 ft/s), not across a camera cut.", sim_only=True)
def d_tele(G):
    R = G["R"]
    fl = []
    xy = R["xy"]
    d = np.zeros(xy.shape[:2])
    d[1:] = np.linalg.norm(np.diff(xy, axis=0), axis=2)
    ok = R["cont"]
    for s in range(10):
        for f in np.nonzero((d[:, s] > 1.5) & ok)[0]:
            fl.append(flag30(R, f, (s,), f"{d[f, s]:.1f} ft in a frame"))
    b = R["ball"]
    db = np.zeros(len(b))
    db[1:] = np.linalg.norm(np.diff(b, axis=0), axis=1)
    for f in np.nonzero((db > 4) & ok)[0]:
        fl.append(flag30(R, f, (), f"ball {db[f]:.1f} ft in a frame"))
    return fl, shown_min30(R)


@det("ball_off_hands", "shown10", "Ball floating away from the hands",
     "The man has the ball (held, not dribbling) but it is 1.5 ft+ from both hands for 0.15 s+ (ours only).", sim_only=True)
def d_ball_hands(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    names = R["M"]["joints"]
    hr, hl = names.index("handR"), names.index("handL")
    hp = R["hpid"]
    held = (R["bk"] == 1) & (R["dstyle"] == 1)
    for s in range(10):
        m = held & (R["pid"][:, s] == hp)
        if not m.any():
            continue
        dr = np.linalg.norm(R["J"][:, s, hr] - R["ball"], axis=1)
        dl = np.linalg.norm(R["J"][:, s, hl] - R["ball"], axis=1)
        far = m & (np.minimum(dr, dl) > 1.5)
        for a, b in _runs(far):
            if b - a >= 5:
                fl.append(flag30(R, a, (s,), f"{np.minimum(dr, dl)[a:b].max():.1f} ft off"))
    return fl, shown_min30(R)


@det("ball_snaps_to_hand", "shown10", "Ball pops into a man's hands",
     "At a catch or pick-up the ball jumps 1.5 ft+ in one frame to reach him (ours only).", sim_only=True)
def d_snap(G):
    R = G["R"]
    fl = []
    b = R["ball"]
    db = np.zeros(len(b))
    db[1:] = np.linalg.norm(np.diff(b, axis=0), axis=1)
    start = np.zeros(len(b), bool)
    start[1:] = (R["hpid"][1:] >= 0) & (R["hpid"][1:] != R["hpid"][:-1])
    for f in np.nonzero(start & (db > 1.5) & R["cont"])[0]:
        s = np.nonzero(R["pid"][f] == R["hpid"][f])[0]
        fl.append(flag30(R, f, tuple(s[:1]), f"{db[f]:.1f} ft jump"))
    return fl, shown_min30(R)


@det("hand_pop", "shown10", "A hand jumps",
     "A hand moves 2 ft+ relative to the chest between two frames 1/30 s apart (60 ft/s) (ours only).", sim_only=True)
def d_hand(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    names = R["M"]["joints"]
    ch = names.index("chest")
    for h in ("handR", "handL"):
        hi = names.index(h)
        rel = R["J"][:, :, hi] - R["J"][:, :, ch]
        d = np.zeros(rel.shape[:2])
        d[1:] = np.linalg.norm(np.diff(rel, axis=0), axis=2)
        for s in range(10):
            for f in np.nonzero((d[:, s] > 2) & R["cont"])[0]:
                fl.append(flag30(R, f, (s,), f"{h} {d[f, s]:.1f} ft in a frame"))
    return fl, shown_min30(R)


@det("limb_in_body", "shown10", "Arm or leg through another man's body",
     "A hand, knee or foot of one man deep inside another's torso (within 0.3 ft of his spine, the line pelvis-chest) for 0.2 s+ (ours only).", sim_only=True)
def d_limb(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    names = R["M"]["joints"]
    pe, ch = names.index("pelvis"), names.index("chest")
    parts = [names.index(x) for x in ("handR", "handL", "kneeR", "kneeL", "ankleR", "ankleL")]
    J = R["J"]
    n = len(J)
    for a in range(10):
        for b in range(10):
            if a == b:
                continue
            near = np.linalg.norm(R["xy"][:, a] - R["xy"][:, b], axis=1) < 4
            if not near.any():
                continue
            idx = np.nonzero(near)[0]
            A = J[idx, b, pe]
            B = J[idx, b, ch]
            AB = B - A
            L2 = np.maximum(1e-9, (AB**2).sum(1))
            hit = np.zeros(len(idx), bool)
            for p in parts:
                P = J[idx, a, p]
                u = np.clip(((P - A) * AB).sum(1) / L2, 0, 1)
                Q = A + u[:, None] * AB
                hit |= np.linalg.norm(P - Q, axis=1) < 0.3
            m = np.zeros(n, bool)
            m[idx] = hit
            for x, y in _runs(m):
                if y - x >= 6:
                    fl.append(flag30(R, x, (a, b), f"{(y - x) / 30:.1f} s"))
    return fl, shown_min30(R)


@det("long_float", "shown10", "Hangs in the air too long",
     "Off the floor (0.4 ft+) for 1.1 s+, not hanging on the rim - the best NBA leapers stay up about 0.9 s (ours only).", sim_only=True)
def d_float(G):
    R = G["R"]
    fl = []
    for s in range(10):
        for a, b in _runs(R["z"][:, s] > 0.4):
            # (Hanging on the rim after a dunk is fine.)
            if np.min(np.linalg.norm(R["xy"][a:b, s][:, None] - HOOPS[None], axis=2)) < 3:
                continue
            if b - a >= 33:
                fl.append(flag30(R, a, (s,), f"{(b - a) / 30:.1f} s, {R['M']['anims'][R['anim'][a, s]]}"))
    return fl, shown_min30(R)


@det("idle_jump", "shown10", "Jumps for no reason",
     "A man leaves the floor (1 ft+) with no shot, rebound, tip or block within 1.5 s (ours only).", sim_only=True)
def d_idle_jump(G):
    R = G["R"]
    fl = []
    n = len(R["t"])
    busy = np.zeros(n, bool)
    # ball near a rim, or the ball in the air, or a whistle/jump ball around
    b = R["ball"]
    for hp in HOOPS:
        busy |= (np.linalg.norm(b[:, :2] - hp, axis=1) < 12) & (b[:, 2] > 7)
    busy |= R["bk"] == 2
    for x in R["M"]["fx"]:
        if x["kind"] in ("toss", "block"):
            f = int(x["t"] / R["M"]["step"])
            busy[max(0, f - 45) : f + 45] = True
    wide = np.convolve(busy.astype(float), np.ones(91), mode="same") > 0
    for s in range(10):
        for a, c in _runs(R["z"][:, s] > 1.0):
            if not wide[a]:
                fl.append(flag30(R, a, (s,), R["M"]["anims"][R["anim"][a, s]]))
    return fl, shown_min30(R)


@det("ball_in_floor", "shown10", "Ball sinks into the floor or through the backboard",
     "Ball's middle under 0.3 ft (a ball is 0.39 ft round), or passing through the backboard (ours only).", sim_only=True)
def d_floor(G):
    R = G["R"]
    fl = []
    b = R["ball"]
    for a, c in _runs((b[:, 2] < 0.3) & R["ten"]):
        fl.append(flag30(R, a, (), f"{b[a:c, 2].min():.2f} ft"))
    # backboard: 4 ft in from the baseline, 6 ft wide, 9-12.5 ft up
    for bx in (4.0, 90.0):
        side = np.sign(b[:, 0] - bx)
        cross = np.nonzero((side[1:] != side[:-1]) & R["cont"][1:])[0] + 1
        for f in cross:
            p = b[f]
            if abs(p[1] - 25) < 3 and 9 < p[2] < 12.5:
                fl.append(flag30(R, f, (), "through the backboard"))
    return fl, shown_min30(R)


# A lurch: the picture's speed changing faster than this on screen (the
# rate its log changes, a second of the viewer's time) - half again as quick
# as it gets up to speed (6.1, see evaluate.ts QUICKEN), about 15% a frame
# at 60 fps.
LURCH_RATE = 9.0


@det("ff_ramp", "game", "Fast-forward lurches",
     "The picture braking from fast-forward (4x+) back to real speed with its speed changing over 9 a second on screen (log rate; up to speed is 6.1) - counted a game (ours only).", sim_only=True)
def d_ff(G):
    R = G["R"]
    fl = []
    f = R["fast"]
    t = R["t"]
    # (Each fast stretch's end: from 4x+ down to real speed.)
    hi = f > 4
    for a, b in _runs(hi):
        lo = np.nonzero(f[b : b + 300] <= 1.05)[0]
        if not len(lo):
            continue
        z = b + lo[0]
        # (From the last moment at its fastest: the brake.)
        top = b - 1 - int(np.argmax(f[a:b][::-1]))
        seg = f[top : z + 1]
        dt = np.diff(t[top : z + 1])
        mid = (seg[1:] + seg[:-1]) / 2
        screen = dt / mid
        rate = np.abs(np.diff(np.log(seg))) / np.maximum(screen, 1e-9)
        if rate.max() > LURCH_RATE:
            fl.append(flag30(R, z, (), f"from {seg[0]:.0f}x in {screen.sum():.2f} s on screen, {rate.max():.0f}/s at most"))
    return fl, 1.0


# ---------------------------------------------------------------- body shape
# (12-11 odd-moments loop: a body doing what a body can't, from the drawn
# joints - ours only. "Left" is (sin yaw, -cos yaw): see evaluate.ts
# bodyPoint.)


def _jidx(R, *names):
    nm = R["M"]["joints"]
    return [nm.index(x) for x in names]


def _left(R):
    return np.stack([np.sin(R["yaw"]), -np.cos(R["yaw"])], -1)


def _fwd(R):
    return np.stack([np.cos(R["yaw"]), np.sin(R["yaw"])], -1)


def _anim_note(R, f, s):
    return R["M"]["anims"][R["anim"][f, s]]


def _body_runs(R, m, least, note, s, fl, gap=15):
    last = -99
    for a, b in _runs(m & R["cont"]):
        if b - a < least or a - last < gap:
            continue
        last = b
        fl.append(flag30(R, a, (s,), note(a, b)))


@det("knee_backward", "shown10", "Knee bends the wrong way",
     "A knee 0.2 ft+ behind the line from his middle to his ankle, along his foot, for 0.15 s+ (ours only).", sim_only=True)
def d_knee_back(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    pe, kr, ar, tr, kl, al, tl = _jidx(R, "pelvis", "kneeR", "ankleR", "toeR", "kneeL", "ankleL", "toeL")
    J = R["J"]
    for s in range(10):
        for k, a, t, side in ((kr, ar, tr, "right"), (kl, al, tl, "left")):
            P, K, A, T = J[:, s, pe], J[:, s, k], J[:, s, a], J[:, s, t]
            fdir = (T - A)[:, :2]
            fdir /= np.maximum(1e-6, np.linalg.norm(fdir, axis=1))[:, None]
            # the knee against the pelvis-ankle line, forward along the foot
            PA = A - P
            u = np.clip(((K - P) * PA).sum(1) / np.maximum(1e-9, (PA**2).sum(1)), 0, 1)
            Q = P + u[:, None] * PA
            ahead = ((K - Q)[:, :2] * fdir).sum(1)
            m = ahead < -0.2
            _body_runs(R, m, 5, lambda x, y: f"{side} {ahead[x:y].min():.2f} ft, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("shin_stretch", "shown10", "A leg stretches or shrinks",
     "Knee to ankle 8%+ off his own usual length for 0.1 s+ (each man's shin is one length: his own height's - ours only).", sim_only=True)
def d_shin(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    kr, ar, kl, al = _jidx(R, "kneeR", "ankleR", "kneeL", "ankleL")
    J = R["J"]
    L = np.stack([np.linalg.norm(J[:, :, kr] - J[:, :, ar], axis=2), np.linalg.norm(J[:, :, kl] - J[:, :, al], axis=2)], -1)
    # (Each man's own: tapes since 12-12 draw every man at his own height -
    # one median for all of them had every tall and short man "stretched".)
    med = np.full(L.shape[:2], np.nan)
    for p in np.unique(R["pid"]):
        if p < 0:
            continue
        m = R["pid"] == p
        med[m] = np.nanmedian(L[m])
    for s in range(10):
        for leg, side in ((0, "right"), (1, "left")):
            off = np.abs(L[:, s, leg] / med[:, s] - 1)
            _body_runs(R, off > 0.08, 3, lambda x, y: f"{side} {L[x:y, s, leg].min():.2f}-{L[x:y, s, leg].max():.2f} ft (usual {med[x, s]:.2f}), {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("legs_crossed", "shown10", "Stands with his legs crossed",
     "Both feet down with the left ankle 0.15 ft+ to the right of the right one (or ankles within 0.3 ft: feet through each other), 0.25 s+ (ours only).", sim_only=True)
def d_crossed(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    ar, al = _jidx(R, "ankleR", "ankleL")
    J = R["J"]
    left = _left(R)
    lat = ((J[:, :, al, :2] - J[:, :, ar, :2]) * left).sum(-1)
    gap = np.linalg.norm(J[:, :, al] - J[:, :, ar], axis=2)
    down = (R["feet"][:, :, 0] > 0.5) & (R["feet"][:, :, 1] > 0.5)
    for s in range(10):
        m = down[:, s] & ((lat[:, s] < -0.15) | (gap[:, s] < 0.3)) & (R["z"][:, s] < 0.1)
        _body_runs(R, m, 8, lambda x, y: f"lat {lat[x:y, s].min():.2f} gap {gap[x:y, s].min():.2f}, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("knees_knock", "shown10", "Knees through each other",
     "His two knees within 0.3 ft (they're 0.45 ft thick) for 0.2 s+ (ours only).", sim_only=True)
def d_knees(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    kr, kl = _jidx(R, "kneeR", "kneeL")
    J = R["J"]
    d = np.linalg.norm(J[:, :, kr] - J[:, :, kl], axis=2)
    for s in range(10):
        _body_runs(R, d[:, s] < 0.3, 6, lambda x, y: f"{d[x:y, s].min():.2f} ft, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("foot_skate", "shown10", "Planted foot slides",
     "A foot drawn down on the floor while its heel and toe both move 1.5 ft/s+, 0.2 s+ (ours only).", sim_only=True)
def d_skate(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    ar, tr, al, tl = _jidx(R, "ankleR", "toeR", "ankleL", "toeL")
    J = R["J"]
    v = np.zeros(J.shape[:3])
    v[2:] = np.linalg.norm(J[2:, :, :, :2] - J[:-2, :, :, :2], axis=3) * 15
    ok = R["cont"].copy()
    ok[1:] &= R["cont"][:-1]
    for s in range(10):
        for (a, t, fi, side) in ((ar, tr, 0, "right"), (al, tl, 1, "left")):
            spd = np.minimum(v[:, s, a], v[:, s, t])
            m = (R["feet"][:, s, fi] > 0.5) & (spd > 1.5) & ok & (R["z"][:, s] < 0.1)
            _body_runs(R, m, 6, lambda x, y: f"{side} {np.median(spd[x:y]):.1f} ft/s, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("foot_off_floor", "shown10", "Foot sunk in the floor or hovering while 'planted'",
     "A foot drawn down with its toe under -0.1 ft or its ankle over 0.7 ft up, 0.15 s+ (ours only).", sim_only=True)
def d_foot_floor(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    ar, tr, al, tl = _jidx(R, "ankleR", "toeR", "ankleL", "toeL")
    J = R["J"]
    for s in range(10):
        for (a, t, fi, side) in ((ar, tr, 0, "right"), (al, tl, 1, "left")):
            down = R["feet"][:, s, fi] > 0.5
            sunk = down & (np.minimum(J[:, s, t, 2], J[:, s, a, 2]) < -0.1)
            hover = down & (J[:, s, a, 2] > 0.7) & (J[:, s, t, 2] > 0.5)
            _body_runs(R, sunk, 5, lambda x, y: f"{side} sunk {np.minimum(J[x:y, s, t, 2], J[x:y, s, a, 2]).min():.2f}, {_anim_note(R, x, s)}", s, fl)
            _body_runs(R, hover, 5, lambda x, y: f"{side} hover {J[x:y, s, a, 2].max():.2f}, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("feet_backward", "shown10", "Feet pointing away from his body",
     "A planted foot turned 100 degrees+ from where his body faces, 0.3 s+ (feet turn out about 15-30) (ours only).", sim_only=True)
def d_feet_back(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    ar, tr, al, tl = _jidx(R, "ankleR", "toeR", "ankleL", "toeL")
    J = R["J"]
    for s in range(10):
        for (a, t, fi, side) in ((ar, tr, 0, "right"), (al, tl, 1, "left")):
            d = J[:, s, t, :2] - J[:, s, a, :2]
            ang = np.abs(np.degrees(wrap(np.arctan2(d[:, 1], d[:, 0]) - R["yaw"][:, s])))
            m = (R["feet"][:, s, fi] > 0.5) & (ang > 100)
            _body_runs(R, m, 9, lambda x, y: f"{side} {np.median(ang[x:y]):.0f} deg, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("stance_too_wide", "shown10", "Feet spread too wide",
     "Both feet down 3.8 ft+ apart, 0.3 s+ (a deep stance is about 3) (ours only).", sim_only=True)
def d_wide(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    ar, al = _jidx(R, "ankleR", "ankleL")
    J = R["J"]
    gap = np.linalg.norm(J[:, :, al, :2] - J[:, :, ar, :2], axis=2)
    down = (R["feet"][:, :, 0] > 0.5) & (R["feet"][:, :, 1] > 0.5)
    for s in range(10):
        _body_runs(R, down[:, s] & (gap[:, s] > 3.8), 9, lambda x, y: f"{gap[x:y, s].max():.1f} ft, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("hand_in_own_body", "shown10", "Hand inside his own body",
     "A hand within 0.25 ft of his own spine (pelvis to chest) for 0.2 s+ (ours only).", sim_only=True)
def d_own_hand(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    pe, ch, hr, hl = _jidx(R, "pelvis", "chest", "handR", "handL")
    J = R["J"]
    A, B = J[:, :, pe], J[:, :, ch]
    AB = B - A
    L2 = np.maximum(1e-9, (AB**2).sum(-1))
    for h, side in ((hr, "right"), (hl, "left")):
        P = J[:, :, h]
        u = np.clip(((P - A) * AB).sum(-1) / L2, 0, 1)
        d = np.linalg.norm(P - (A + u[..., None] * AB), axis=-1)
        for s in range(10):
            _body_runs(R, d[:, s] < 0.25, 6, lambda x, y: f"{side} {d[x:y, s].min():.2f} ft, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


@det("lean_extreme", "shown10", "Leans over like he's falling",
     "Chest over 55 degrees off upright from his middle, on his feet, 0.3 s+, no dive or fall, the clock running: hands on his knees in a dead ball - 48-62 degrees on film, lined up on the lane for a free throw - is a man resting (ours only).", sim_only=True)
def d_lean(G):
    R = G["R"]
    fl = []
    if "J" not in R:
        return fl, shown_min30(R)
    pe, ch = _jidx(R, "pelvis", "chest")
    J = R["J"]
    d = J[:, :, ch] - J[:, :, pe]
    ang = np.degrees(np.arctan2(np.linalg.norm(d[..., :2], axis=-1), d[..., 2]))
    names = R["M"]["anims"]
    skip = np.array([any(w in a.lower() for w in ("dive", "fall", "floor", "loose", "sit", "kneel", "lie", "down")) for a in names] + [False])
    # (The clock running, at 30 Hz: down since half a second back, or by
    # half a second on.)
    gc = R["gc"]
    h = 15
    run = np.zeros(len(gc), bool)
    run[h:-h] = (gc[h:-h] - gc[2 * h :] > 0.01) | (gc[: -2 * h] - gc[h:-h] > 0.01)
    for s in range(10):
        m = (ang[:, s] > 55) & ~skip[R["anim"][:, s]] & (R["z"][:, s] < 0.3) & run
        _body_runs(R, m, 9, lambda x, y: f"{ang[x:y, s].max():.0f} deg, {_anim_note(R, x, s)}", s, fl)
    return fl, shown_min30(R)


# ---------------------------------------------------------------- odd choices


@det("back_to_play_d", "live10", "Defender with his back to the ball and his man",
     "Off-ball defender within 30 ft of the ball, in the half court, turned 120 degrees+ from the ball AND from the man nearest him, standing or walking, 1.5 s+ (ours only).", sim_only=True)
def d_back_to_play(G):
    fl = []
    n = len(G["t"])
    off = G["off"]
    for s in range(10):
        bad = np.zeros(n, bool)
        for i in np.nonzero(G["HCL"] & ~off[:, s] & (G["hold"] >= 0))[0]:
            if G["hold"][i] == s:
                continue
            P = G["xy"][i, s]
            if np.linalg.norm(G["ball"][i, :2] - P) > 30 or G["spd"][i, s] > 7:
                continue
            o = np.nonzero(off[i])[0]
            mo = o[np.argmin(np.linalg.norm(G["xy"][i, o] - P, axis=1))]
            y = _yaw10(G, i, s)
            a1 = _off_angle(y, G["ball"][i, :2] - P)
            a2 = _off_angle(y, G["xy"][i, mo] - P)
            bad[i] = a1 > 120 and a2 > 120
        for a, b in _runs(bad):
            if b - a >= 15:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.1f} s"))
    return fl, live_min(G)


@det("holder_back_to_rim", "live10", "Ball handler turned away from his basket",
     "The man with the ball 18 ft+ from the rim, in the half court, turned 120 degrees+ from it, 1.5 s+ (ours only).", sim_only=True)
def d_holder_back(G):
    fl = []
    for s, a, b in G["holds"]:
        bad = np.zeros(b - a, bool)
        for k, i in enumerate(range(a, b)):
            if not G["HCL"][i] or G["rim"][i, s] < 18:
                continue
            bad[k] = _off_angle(_yaw10(G, i, s), G["hoop"][i] - G["xy"][i, s]) > 120
        for x, y in _runs(bad):
            if y - x >= 15:
                fl.append(flag(G, a + x, (s,), f"{(y - x) / 10:.1f} s, {G['rim'][a + x, s]:.0f} ft out"))
    return fl, live_min(G)


@det("wrong_way_after_change", "live10", "Keeps running the old way after the ball changes hands",
     "1.5 s after his team gets the ball (or loses it) for good in live play (each team had it 1.5 s), a man still going 6 ft/s+ toward the end he just left behind, 10 ft+ from both rims.")
def d_wrong_way(G):
    fl = []
    n = len(G["t"])
    ot = G["offteam"]
    ch = np.nonzero((ot[1:] != ot[:-1]) & (ot[:-1] >= 0) & (ot[1:] >= 0))[0] + 1
    for c in ch:
        i = c + 15
        if i >= n or not G["live"][i] or G["seg"][i] != G["seg"][c]:
            continue
        # (Nobody has turned round for a defender who was nearer the ball than
        # the man dribbling it for three frames: two in three of the changes, and
        # nine in ten of the men this flagged.)
        if c < 15 or (ot[c - 15 : c] != ot[c - 1]).any() or (ot[c : i + 1] != ot[c]).any():
            continue
        hx = G["hoop"][i, 0]
        for s in range(10):
            vx = G["v"][i, s, 0]
            if not np.isfinite(vx) or G["spd"][i, s] < 6:
                continue
            on = G["team"][i, s] == ot[i]
            # offense should go toward hx, defense toward hx too (to guard it)
            toward = np.sign(hx - 47)
            if vx * toward < -6 * 0.7 and min(np.linalg.norm(G["xy"][i, s] - HOOPS, axis=1)) > 10:
                fl.append(flag(G, i, (s,), f"{'offense' if on else 'defense'} {abs(vx):.0f} ft/s the old way"))
    return fl, live_min(G)


@det("under_backboard", "live10", "Stands behind the basket",
     "An offensive man in bounds behind the backboard (within 4 ft of the baseline, 7 ft of the middle) for 2 s+ in a set play.")
def d_under_board(G):
    fl = []
    for s in range(10):
        hx = G["hoop"][:, 0]
        x = G["xy"][:, s, 0]
        y = G["xy"][:, s, 1]
        behind = np.where(hx > 47, (x > 90) & (x <= 94), (x < 4) & (x >= 0)) & (np.abs(y - 25) < 7)
        m = behind & G["off"][:, s] & G["SET"]
        for a, b in _runs(m):
            if b - a >= 20:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.1f} s"))
    return fl, live_min(G)


# ---------------------------------------------------------------- running

UNITS = {
    "live10": ("per 10 live min", 10.0),
    "shown10": ("per 10 min on screen", 10.0),
    "shots": ("% of jumpers", 100.0),
    "misses": ("% of missed shots", 100.0),
    "fts": ("% of free throws", 100.0),
    "passes": ("% of passes 8 ft+", 100.0),
    "steals": ("% of picked-off passes", 100.0),
    "game": ("a game", 1.0),
}


def run_all(Gs, which):
    out = {}
    for name, D in DETS.items():
        if which == "real" and D["sim_only"]:
            continue
        flags, base = [], 0.0
        per_game = []
        for G in Gs:
            try:
                f, b = D["f"](G)
            except Exception as e:  # noqa: BLE001
                print(f"  {name} on {G['name']}: {e!r}", file=sys.stderr)
                raise
            for x in f:
                x["game"] = G["name"]
            flags += f
            base += b
            per_game.append((G["name"], len(f), sum(1 for x in f if x["seen"]), b))
        out[name] = dict(flags=flags, base=base, per_game=per_game)
    return out


def summarize(sim, real, Gs):
    rows = []
    ng = len(Gs)
    for name, D in DETS.items():
        s = sim[name]
        unit, mul = UNITS[D["unit"]]
        seen = [x for x in s["flags"] if x["seen"]]
        rate = len(s["flags"]) / max(1e-9, s["base"]) * mul
        r = real.get(name) if real else None
        nba = (len(r["flags"]) / max(1e-9, r["base"]) * mul) if r else None
        # How many a game a viewer sees, and how many of those an NBA game
        # would have had anyway (the same rate over the same base).
        seen_g = len(seen) / ng
        base_g = s["base"] / ng
        nba_g = (nba / mul * base_g) if nba is not None else 0.0
        seen_share = len(seen) / max(1, len(s["flags"]))
        excess = max(0.0, seen_g - nba_g * seen_share)
        rows.append(
            dict(
                name=name,
                title=D["title"],
                what=D["what"],
                alex=D["alex"],
                sim_only=D["sim_only"],
                unit=unit,
                rate=round(rate, 3),
                nba=None if nba is None else round(nba, 3),
                x_nba=None if not nba else round(rate / nba, 2),
                per_game=round(len(s["flags"]) / ng, 2),
                seen_per_game=round(seen_g, 2),
                nba_per_game=round(nba_g, 2),
                excess_per_game=round(excess, 2),
                in_learned=round(np.mean([x.get("win", False) for x in s["flags"]]), 2) if s["flags"] else None,
                games=[(g, c, cs) for g, c, cs, _ in s["per_game"]],
            )
        )
    rows.sort(key=lambda r: -r["excess_per_game"])
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "pics"])
    ap.add_argument("--tapes", default="/tmp/scan/tapes")
    ap.add_argument("--real", default=None, help="folder with npz/ and pbp/")
    ap.add_argument("--real-n", type=int, default=21)
    ap.add_argument("--out", default="/tmp/scan/out")
    ap.add_argument("--only", default=None, help="comma list of detectors")
    ap.add_argument("--det", default=None)
    ap.add_argument("--n", type=int, default=6)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    if a.cmd == "pics":
        import pics

        pics.draw(a)
        return
    if a.only:
        keep = set(a.only.split(","))
        for k in list(DETS):
            if k not in keep:
                del DETS[k]
    Gs = []
    for p in sorted(glob.glob(os.path.join(a.tapes, "*.f32"))):
        print("tape", p, file=sys.stderr)
        Gs.append(prep(load_tape(p[:-4])))
    sim = run_all(Gs, "sim")
    real = {}
    if a.real:
        Rs = []
        for p in sorted(glob.glob(os.path.join(a.real, "npz", "*.npz")))[: a.real_n]:
            print("real", p, file=sys.stderr)
            Rs.append(prep(load_real(p, os.path.join(a.real, "pbp"))))
        real = run_all(Rs, "real")
    rows = summarize(sim, real, Gs)
    info = dict(
        games=[G["name"] for G in Gs],
        live_min=[round(live_min(G), 1) for G in Gs],
        shown_min=[round(shown_min30(G["R"]), 1) for G in Gs],
        real_games=len(real and next(iter(real.values()))["per_game"]) if real else 0,
        real_live_min=round(sum(b for _, _, _, b in next(iter(real.values()))["per_game"]), 1) if real else 0,
    )
    json.dump(dict(info=info, rows=rows), open(os.path.join(a.out, "scan.json"), "w"), indent=1)
    with open(os.path.join(a.out, "moments.tsv"), "w") as f:
        f.write("detector\tgame\tt\tgame_clock\tseen\tlearned\tpids\tnote\n")
        for name in sim:
            for x in sim[name]["flags"]:
                f.write(f"{name}\t{x['game']}\t{x['t']:.2f}\t{x.get('gc', float('nan')):.1f}\t{int(x['seen'])}\t{int(x.get('win', 0))}\t{','.join(map(str, x['pids']))}\t{x['note']}\n")
    if real:
        with open(os.path.join(a.out, "moments_real.tsv"), "w") as f:
            f.write("detector\tgame\tt\tpids\tnote\n")
            for name in real:
                for x in real[name]["flags"]:
                    f.write(f"{name}\t{x['game']}\t{x['t']:.2f}\t{','.join(map(str, x['pids']))}\t{x['note']}\n")
    with open(os.path.join(a.out, "table.md"), "w") as f:
        f.write("| # | What | Ours | NBA | x NBA | Seen a game | Extra a game | In learned plays |\n|---|---|---|---|---|---|---|---|\n")
        for k, r in enumerate(rows, 1):
            nba = "-" if r["nba"] is None else f"{r['nba']:.2f}"
            f.write(f"| {k} | {r['title']}{' (Alex)' if r['alex'] else ''} | {r['rate']:.2f} {r['unit']} | {nba} | {r['x_nba'] or '-'} | {r['seen_per_game']} | {r['excess_per_game']} | {r['in_learned']} |\n")
    print(open(os.path.join(a.out, "table.md")).read())


if __name__ == "__main__":
    main()
