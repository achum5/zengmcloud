# THE BODY SCORECARD: how the 3D men's bodies move, as numbers, from the
# drawn joints of a scan tape (scanTape.test.ts, joints on). A yardstick for
# the body the way the awkward scan (scan.py) is one for where the men go:
#
#   python3 body.py run --tapes /tmp/scan/tapes --out /tmp/scan/body
#
# Real tracking has no joints, so each number is held against what a body
# can do (the line in each section says how): a man may not walk with the
# ball, a planted foot does not slide, his weight stays over his feet
# (the zero-moment point - where his weight and his speeding up or slowing
# down push on the floor - inside the feet he has down), a limb does not
# change its swing faster than muscles can, the ball is in a hand while he
# has it, and a man in the air falls as fast as anything falls.
#
# Writes <out>/body.json (every number, by game and in all), <out>/body.md
# (the scorecard), <out>/worst.json (the worst moments of each kind, for
# bodyPics.test.ts to draw) and <out>/moments.tsv (every flagged moment).
import argparse
import re
import glob
import json
import math
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from scan import IN_SHOT, SEEN_FAST, _runs, load_tape  # noqa: E402

G_FT = 32.174  # ft/s^2
BALL_R = 0.39
# A ball kind on the tape (scanTape.test.ts KIND) and dribble style.
HOLD, FLY = 1, 2
STYLE_HOLD = 1

# Where a body's weight is: each part's share (Dempster / Winter) at the
# middle of the joints it runs between.
PARTS = [
    (0.497, ("pelvis", "chest")),
    (0.081, ("head",)),
    (0.028, ("shoulderR", "elbowR")),
    (0.028, ("shoulderL", "elbowL")),
    (0.022, ("elbowR", "handR")),
    (0.022, ("elbowL", "handL")),
    (0.100, ("hipR", "kneeR")),
    (0.100, ("hipL", "kneeL")),
    (0.0465, ("kneeR", "ankleR")),
    (0.0465, ("kneeL", "ankleL")),
    (0.0145, ("ankleR", "toeR")),
    (0.0145, ("ankleL", "toeL")),
]

# Thresholds, each from what a body does.
TRAVEL_NEW = 0.3  # ft: a foot down "somewhere new"
SLIDE_IN = (2.0, 4.0, 8.0)  # inches a planted foot slides
PLANT_LEAST = 4  # frames (0.13 s) down to count as a plant
FOOT_HALF_W = 0.17  # ft: half a foot's width
HEEL_BACK = 0.3  # ft: heel behind the ankle joint
ZMP_OUT = (0.25, 0.5, 1.0)  # ft outside the feet
# Degrees a bend or swing may leave its smooth path in one 1/30 s frame. A
# running knee whips straight at toe-off (about 20 in a frame, as fast as
# real knees go), so knees get more room than arms.
SNAP_DEG = {"knee": 25.0, "elbow": 20.0, "arm": 15.0, "thigh": 15.0}
HAND_KINK = 0.3  # ft a hand leaves its smooth path (vs his chest) in one frame
BALL_GAP = (0.6, 0.8, 1.2)  # ft from the ball's middle to his nearer hand while he holds it
DRIBBLE_TOP_GAP = 0.75  # ft: ball at the top of its bounce this far from both hands
FLIGHT_LEAST = 8  # frames (0.27 s) in the air to judge a fall
SEAM_WIN = 0.25  # s each side of a seam


def tri_angle(a, b, c):
    """Angle at b (degrees)."""
    u = a - b
    v = c - b
    cu = np.einsum("...i,...i", u, v) / (np.linalg.norm(u, axis=-1) * np.linalg.norm(v, axis=-1) + 1e-9)
    return np.degrees(np.arccos(np.clip(cu, -1, 1)))


def sg_deriv(x, dt, half=4, order=2, deriv=2):
    """Savitzky-Golay derivative along axis 0 (NaN at the ends)."""
    w = np.arange(-half, half + 1)
    A = np.vander(w, order + 1, increasing=True)
    c = np.linalg.pinv(A)[deriv] * math.factorial(deriv) / dt**deriv
    out = np.full(x.shape, np.nan)
    n = len(x)
    if n < 2 * half + 1:
        return out
    acc = np.zeros((n - 2 * half,) + x.shape[1:])
    for k, ck in enumerate(c):
        acc += ck * x[k : n - 2 * half + k]
    out[half : n - half] = acc
    return out


def hull(pts):
    pts = sorted(set(map(tuple, np.round(pts, 4))))
    if len(pts) <= 2:
        return np.array(pts)

    def cross(o, a, b):
        return (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0])

    lo, up = [], []
    for p in pts:
        while len(lo) >= 2 and cross(lo[-2], lo[-1], p) <= 0:
            lo.pop()
        lo.append(p)
    for p in reversed(pts):
        while len(up) >= 2 and cross(up[-2], up[-1], p) <= 0:
            up.pop()
        up.append(p)
    return np.array(lo[:-1] + up[:-1])


def outside(p, poly):
    """How far point p is outside convex polygon poly (0 inside)."""
    if len(poly) == 0:
        return np.nan
    if len(poly) == 1:
        return float(np.linalg.norm(p - poly[0]))
    inside = True
    best = np.inf
    m = len(poly)
    for k in range(m):
        a = poly[k]
        b = poly[(k + 1) % m]
        ab = b - a
        if m > 2 and ab[0] * (p[1] - a[1]) - ab[1] * (p[0] - a[0]) < 0:
            inside = False
        u = np.clip(np.dot(p - a, ab) / max(1e-9, np.dot(ab, ab)), 0, 1)
        best = min(best, float(np.linalg.norm(p - (a + u * ab))))
    if m > 2 and inside:
        return 0.0
    return best


class Man:
    """One man's frames on a tape, his joints by name."""

    def __init__(self, R, pid):
        self.R = R
        self.pid = pid
        P = R["pid"]
        hit = P == pid
        self.on = hit.any(1)
        slot = np.argmax(hit, 1)
        n = len(P)
        ar = np.arange(n)
        self.slot = np.where(self.on, slot, -1)
        names = R["M"]["joints"]
        self.ix = {nm: k for k, nm in enumerate(names)}
        J = R["J"][ar, slot]
        J[~self.on] = np.nan
        self.J = J
        self.feet = np.where(self.on[:, None], R["feet"][ar, slot], np.nan)
        self.xy = np.where(self.on[:, None], R["xy"][ar, slot], np.nan)
        self.z = np.where(self.on, R["z"][ar, slot], np.nan)
        self.anim = np.where(self.on, R["anim"][ar, slot], -1)
        ok = self.on & R["cont"]
        ok[1:] &= self.on[:-1]
        self.ok = ok  # this frame follows on from the one before
        # Seen: shown at up to 1.5x, near enough to the ball to be in the picture.
        near = np.linalg.norm(self.xy - R["ball"][:, :2], axis=1) < IN_SHOT
        self.seen = self.on & (R["fast"] <= SEEN_FAST) & near

    def j(self, name):
        return self.J[:, self.ix[name]]

    def runs(self):
        """Runs of frames that follow on from each other."""
        return [(a - 1 if a > 0 and self.on[a - 1] else a, b) for a, b in _runs(self.ok)]


def com_of(m):
    c = np.zeros(m.J.shape[:1] + (3,))
    for w, nms in PARTS:
        c += w * np.mean([m.j(n) for n in nms], axis=0)
    return c


def foot_poly(m, f, side):
    a = m.j("ankle" + side)[f, :2]
    t = m.j("toe" + side)[f, :2]
    u = t - a
    L = np.linalg.norm(u)
    if not np.isfinite(L) or L < 1e-6:
        return []
    u /= L
    nrm = np.array([-u[1], u[0]])
    heel = a - u * HEEL_BACK
    return [heel + nrm * FOOT_HALF_W, heel - nrm * FOOT_HALF_W, t + nrm * FOOT_HALF_W, t - nrm * FOOT_HALF_W]


# ---------------------------------------------------------------- the ball in his hands


def holds_of(R):
    """Each stretch the ball is live in one man's hands (not on his dribble):
    (pid, first frame, last frame, how he got it, how it left)."""
    bk, hp, ds, gc = R["bk"], R["hpid"], R["dstyle"], R["gc"]
    n = len(bk)
    live = np.zeros(n, bool)
    live[1:] = gc[1:] < gc[:-1] - 1e-4
    lv = live.copy()
    for k in range(1, 10):
        lv[k:] |= live[:-k]
    held = (bk == HOLD) & (ds == STYLE_HOLD) & (hp >= 0)
    out = []
    for a, b in _runs(held):
        pid = int(hp[a])
        # (one man the whole stretch)
        cut = np.nonzero(hp[a:b] != pid)[0]
        if len(cut):
            b = a + int(cut[0])
        if b - a < 3 or not lv[a:b].all():
            continue
        p = a - 1
        start = "other"
        if p >= 0:
            if bk[p] == FLY and R["fto"][p] == pid:
                start = "catch"
            elif bk[p] == HOLD and hp[p] == pid and ds[p] != STYLE_HOLD:
                start = "pickup"
        end = "other"
        if b < n:
            if bk[b] == FLY:
                end = "throw"
            elif bk[b] == HOLD and hp[b] == pid and ds[b] != STYLE_HOLD:
                end = "dribble"
        out.append((pid, a, b - 1, start, end))
    return out


# A whistle, or the ball through the net: dead till it is put back in play
# (see noCarry.ts) - the first throw, or a dribble begun, after it. Walking
# with a dead ball (the inbounder taking it out) is no travel.
DEAD = re.compile(r"^(pf|ft|missFt|sub|timeout|endOfPeriod|outOfBounds|tov|gameOver|fg[A-Z]|tp$)")


def dead_from(R):
    """For each 30 Hz frame, whether the ball is dead (a whistle or a make
    before it, not yet put back in play)."""
    M = R["M"]
    n = len(R["t"])
    ms = R["t"] * 1000
    segs = [s for s in M.get("ball", []) if s.get("t0") is not None]
    restarts = []
    for j in range(1, len(segs)):
        s, p = segs[j], segs[j - 1]
        if (s["k"] == "fly" and s.get("from") is not None) or (
            s["k"] == "hold" and s.get("style") != "hold" and not (p["k"] == "hold" and p.get("pid") == s.get("pid") and p.get("style") != "hold")
        ):
            restarts.append(s["t0"])
    restarts = np.array(sorted(restarts))
    dead = np.zeros(n, bool)
    beats = M.get("beats", [])
    for i, b in enumerate(beats):
        if not DEAD.match(b["type"]):
            continue
        a = b["at"]
        nxt = beats[i + 1]["at"] if i + 1 < len(beats) else np.inf
        k = np.searchsorted(restarts, a, side="right")
        live = min(restarts[k] if k < len(restarts) else np.inf, nxt)
        dead |= (ms >= a) & (ms < live)
    return dead


def travels(R, men, fl):
    """Steps with the ball as drawn: after what the rule gives him (caught
    on the move or off his dribble: two steps; caught stood: none, or the
    foot that was up as he got it), his pivot foot may not come up and down
    somewhere new - both feet down somewhere new is a travel."""
    rows = []
    step = R["M"]["step"] / 1000
    dead = dead_from(R)
    for (pid, a, b, start, end) in holds_of(R):
        m = men.get(pid)
        if m is None or not m.on[a : b + 1].all() or dead[a]:
            continue
        # (an inbounder - picking it up out of the net and taking it out of
        # bounds, the clock running after a make, is no travel - or the man
        # out of bounds handing it in)
        x, y = m.xy[a]
        ex, ey = m.xy[min(b + 2, len(m.xy) - 1)]
        if not (0 < x < 94 and 0 < y < 50) or not (0 < ex < 94 and 0 < ey < 50):
            continue
        fd = m.feet[a : b + 1]
        if np.isnan(fd).any() or (fd < 0).any():
            continue
        # (On his dribble the ball is his till it's down off his hand: the
        # steps he takes before it is are with the ball.)
        rel = b
        if end == "dribble":
            z0 = R["ball"][b, 2]
            while rel + 1 < len(R["t"]) and R["ball"][rel + 1, 2] > z0 - 0.7 and rel - b < 12:
                rel += 1
            fd = m.feet[a : rel + 1]
            if np.isnan(fd).any():
                continue
        an = m.j("ankleR")[a : rel + 1, :2], m.j("ankleL")[a : rel + 1, :2]
        v0 = np.linalg.norm(m.xy[min(a + 2, b)] - m.xy[a]) / (max(1, min(2, b - a)) * step)
        moving = v0 >= 3.0
        lands = []
        for q in range(1, len(fd)):
            for ft in (0, 1):
                if fd[q, ft] > 0.5 and fd[q - 1, ft] < 0.5:
                    lands.append((q, ft))
        up0 = int(fd[0, 0] < 0.5) + int(fd[0, 1] < 0.5)
        allow = 2 if (moving or start == "pickup" or up0 == 2) else up0
        q0 = lands[allow - 1][0] if allow and len(lands) >= allow else 0
        spot = [an[0][q0].copy(), an[1][q0].copy()]
        moved = [False, False]
        at = None
        for (q, ft) in lands[allow:]:
            if np.linalg.norm(an[ft][q] - spot[ft]) > TRAVEL_NEW:
                moved[ft] = True
            if moved[0] and moved[1] and at is None:
                at = q
        extra = len(lands[allow:])
        row = dict(pid=pid, f=a, start=start, end=end, moving=bool(moving), dur=(rel - a) * step, lands=len(lands), extra=extra, travel=at is not None)
        rows.append(row)
        if at is not None:
            hips = float(np.nansum(np.linalg.norm(np.diff(m.xy[a + q0 : rel + 1], axis=0), axis=1)))
            fl.append(dict(kind="travel", pid=pid, f=int(a + at), f0=int(a), f1=int(rel), sev=extra + hips,
                           seen=bool(m.seen[a + at]), note=f"{start} -> {end}, {len(lands)} steps ({allow} allowed), hips {hips:.1f} ft"))
    return rows


# ---------------------------------------------------------------- feet


def plants(m, fl):
    """Each time a foot is planted (down, on the floor, 0.13 s+): how far it
    slides. A foot turning on its ball keeps the toe where it is; on its heel,
    the heel: the slide is the point that moves least, from where it landed."""
    out = []
    for side, fi in (("R", 0), ("L", 1)):
        an = m.j("ankle" + side)
        to = m.j("toe" + side)
        down = (m.feet[:, fi] > 0.5) & (np.minimum(an[:, 2], to[:, 2]) < 0.35) & (m.z < 0.1)
        down &= m.on
        for a, b in _runs(down):
            # (split where the picture cuts)
            if not m.ok[a + 1 : b].all() or b - a < PLANT_LEAST:
                continue
            u = an[a:b, :2] - an[a, :2]
            v = to[a:b, :2] - to[a, :2]
            # (the heel: behind the ankle along the foot)
            dirv = to[a:b, :2] - an[a:b, :2]
            dirv /= np.linalg.norm(dirv, axis=1, keepdims=True) + 1e-9
            heel = an[a:b, :2] - dirv * HEEL_BACK
            h = heel - heel[0]
            d = np.minimum(np.minimum(np.linalg.norm(u, axis=1), np.linalg.norm(v, axis=1)), np.linalg.norm(h, axis=1))
            s = float(np.nanmax(d)) * 12
            k = int(np.nanargmax(d))
            seen = bool(m.seen[a:b].any())
            out.append(dict(pid=m.pid, f=a, len=b - a, slide=s, seen=seen, anim=int(m.anim[a + k])))
            if s >= SLIDE_IN[1]:
                fl.append(dict(kind="foot_slide", pid=m.pid, f=int(a + k), f0=int(a), f1=int(b - 1), sev=s / SLIDE_IN[1], seen=seen,
                               note=f"{'right' if fi == 0 else 'left'} foot slides {s:.1f} in over {(b - a) / 30:.2f} s"))
    return out


# ---------------------------------------------------------------- balance


def touching(men, gap=2.4):
    """Each man's frames with another man's middle (chest or hips) within
    `gap` ft of his: bodies in contact push each other, so his feet are not
    all that holds him up."""
    ids = list(men)
    n = len(next(iter(men.values())).on)
    mids = {pid: np.stack([men[pid].j("chest")[:, :2], men[pid].j("pelvis")[:, :2]], 1) for pid in ids}
    out = {pid: np.zeros(n, bool) for pid in ids}
    for i, a in enumerate(ids):
        for b in ids[i + 1 :]:
            d = np.linalg.norm(mids[a][:, :, None] - mids[b][:, None], axis=3).reshape(n, -1)
            with np.errstate(invalid="ignore"):
                t = np.nanmin(np.where(np.isnan(d), np.inf, d), 1) < gap
            out[a] |= t
            out[b] |= t
    return out


def balance(m, fl, dt, touch=None):
    """Where his weight presses on the floor (the zero-moment point: his
    middle of weight, less his speeding up or slowing down times its height
    over g) against the feet he has down. Inside them, he can stand or run
    like that; out past them, a real man would fall that way (or be pushed)."""
    com = com_of(m)
    res = dict(on_floor=0, out=[0, 0, 0], air=[], seen_on=0, seen_out=[0, 0, 0], lead=[], need=[])
    zmp_out = np.full(len(com), np.nan)
    for a, b in m.runs():
        if b - a < 12:
            continue
        c = com[a:b]
        acc = sg_deriv(c, dt, half=4, order=2, deriv=2)
        upq = (m.feet[a:b, 0] < 0.5) & (m.feet[a:b, 1] < 0.5) | (m.z[a:b] > 0.1)
        near_air = upq.copy()
        for k in range(1, 6):
            near_air[k:] |= upq[:-k]
            near_air[:-k] |= upq[k:]
        for q in range(4, b - a - 4):
            f = a + q
            dn = [fi for fi in (0, 1) if m.feet[f, fi] > 0.5 and min(m.j("ankle" + "RL"[fi])[f, 2], m.j("toe" + "RL"[fi])[f, 2]) < 0.35]
            if not dn or m.z[f] > 0.1 or (touch is not None and touch[f]):
                continue
            # (near a jump or a landing the floor pushes far harder than his
            # weight: smoothed over 0.3 s the push is smeared, so leave those out)
            if near_air[q]:
                continue
            ax, ay, az = acc[q]
            # (the floor pushing under half or over twice his weight, or him
            # speeding up past 1.5 g: a jump, a landing, a man put somewhere -
            # not a body on its feet)
            if not np.isfinite(ax) or not (0.5 * G_FT < G_FT + az < 2 * G_FT) or np.hypot(ax, ay) > 1.5 * G_FT:
                continue
            h = c[q, 2]
            zx = c[q, 0] - h * ax / (G_FT + az)
            zy = c[q, 1] - h * ay / (G_FT + az)
            pts = []
            for fi in dn:
                pts += foot_poly(m, f, "RL"[fi])
            if not pts:
                continue
            d = outside(np.array([zx, zy]), hull(np.array(pts)))
            zmp_out[f] = d
            res["on_floor"] += 1
            for k, th in enumerate(ZMP_OUT):
                res["out"][k] += d > th
            if m.seen[f]:
                res["seen_on"] += 1
                for k, th in enumerate(ZMP_OUT):
                    res["seen_out"][k] += d > th
        # Lean against momentum, over a stride (0.5 s): how far his weight
        # is ahead of where his feet press the floor, over its height, along
        # the way he speeds up or slows down - a steady body needs that to be
        # the speeding up over g (a sprinter's start, a hard stop leaning back).
        K = 7
        acs = sg_deriv(c, dt, half=K, order=2, deriv=2)
        foot = np.full((b - a, 2), np.nan)
        for q in range(b - a):
            f = a + q
            pts = [0.5 * (m.j("ankle" + "RL"[fi])[f, :2] + m.j("toe" + "RL"[fi])[f, :2]) for fi in (0, 1) if m.feet[f, fi] > 0.5]
            if pts and m.z[f] < 0.1:
                foot[q] = np.mean(pts, 0)
        for q in range(K, b - a - K):
            f = a + q
            if not m.seen[f]:
                continue
            ax, ay, az = acs[q]
            hs = np.hypot(ax, ay)
            fw = foot[q - K : q + K + 1]
            fw = fw[np.isfinite(fw[:, 0])]
            if hs < 4 or len(fw) < K or not np.isfinite(hs):
                continue
            u = np.array([ax, ay]) / hs
            cm = np.mean(c[q - K : q + K + 1], 0)
            res["lead"].append(float(np.dot(cm[:2] - fw.mean(0), u) / cm[2]))
            res["need"].append(float(hs / (G_FT + az)))
        # in the air: does he fall like a body falls?
        air = (m.feet[a:b, 0] < 0.5) & (m.feet[a:b, 1] < 0.5)
        lowest = np.nanmin(np.stack([m.j(k)[a:b, 2] for k in ("ankleR", "ankleL", "toeR", "toeL")]), 0)
        air &= lowest > 0.25
        for x, y in _runs(air):
            if y - x < FLIGHT_LEAST:
                continue
            zc = c[x:y, 2]
            tt = np.arange(y - x) * dt
            g = -2 * np.polyfit(tt, zc, 2)[0]
            # (hanging on the rim, or by his hands up at it: not falling)
            top = np.nanmax(np.stack([m.j("handR")[a + x : a + y, 2], m.j("handL")[a + x : a + y, 2]]))
            if top > 9.3:
                continue
            res["air"].append(dict(f=a + x, len=y - x, g=float(g), seen=bool(m.seen[a + x])))
            if g < 0.6 * G_FT and (y - x) >= 12:
                fl.append(dict(kind="floats", pid=m.pid, f=int(a + x + (y - x) // 2), f0=int(a + x), f1=int(a + y - 1), sev=G_FT / max(g, 1.0),
                               seen=bool(m.seen[a + x]), note=f"in the air {(y - x) * dt:.2f} s falling at {g / G_FT:.2f} g"))
    # flag runs of being well off balance
    bad = np.nan_to_num(zmp_out) > ZMP_OUT[1]
    for a, b in _runs(bad):
        if b - a < 5 or np.nanmax(zmp_out[a:b]) > 3.0:
            continue
        k = a + int(np.nanargmax(zmp_out[a:b]))
        fl.append(dict(kind="off_balance", pid=m.pid, f=int(k), f0=int(a), f1=int(b - 1), sev=float(np.nanmedian(zmp_out[a:b])) * (b - a) / 30 / ZMP_OUT[1],
                       seen=bool(m.seen[a:b].any()), note=f"weight {np.nanmax(zmp_out[a:b]):.2f} ft outside his feet for {(b - a) * dt:.2f} s, {anim_name(m, k)}"))
    return res, zmp_out


# ---------------------------------------------------------------- limbs


def limb_angles(m):
    """Knee and elbow bends, and each upper arm's and thigh's swing (degrees)."""
    out = {}
    for s in "RL":
        out["knee" + s] = tri_angle(m.j("hip" + s), m.j("knee" + s), m.j("ankle" + s))
        out["elbow" + s] = tri_angle(m.j("shoulder" + s), m.j("elbow" + s), m.j("hand" + s))
        # (a segment's swing: its direction against his trunk)
        trunk = m.j("chest") - m.j("pelvis")
        for nm, a, b in (("arm", "shoulder", "elbow"), ("thigh", "hip", "knee")):
            out[nm + s] = tri_angle(m.j(b + s), m.j(a + s), m.j(a + s) + trunk)
    return out


def pop_of(x, ok):
    """How far each frame sits off a smooth path through the two frames
    either side of it (a quadratic through t-2, t-1, t+1, t+2, read at t):
    any real motion, however quick, follows such a path within a few
    degrees (a 1,000 deg/s swing at 3 a second: about 3); a one-frame pop or
    a sudden change of speed does not."""
    n = len(x)
    r = np.zeros(n)
    if n < 5:
        return r
    # (the quadratic through -2, -1, 1, 2 read at 0: (-x-2 + 4x-1 + 4x1 - x2) / 6)
    pred = (-x[:-4] + 4 * x[1:-3] + 4 * x[3:-1] - x[4:]) / 6
    d = x[2:-2] - pred
    d = np.linalg.norm(d, axis=-1) if d.ndim > 1 else np.abs(d)
    good = ok[:-4] & ok[1:-3] & ok[2:-2] & ok[3:-1] & ok[4:]
    r[2:-2] = np.where(good, np.nan_to_num(d), 0)
    return r


def snaps(m, fl, events):
    """A limb whose bend or swing leaves a smooth path by SNAP_DEG+ for one
    frame (pop_of), or a hand that leaves its smooth path (against his chest)
    by HAND_KINK+. Each is put down to a seam (within SEAM_WIN of a catch,
    pick-up, dribble start, let-go or a change of his moving picture) or to
    the middle of a move. Returns the snaps, each frame's seam, and the seen
    frames of each kind (the base for a rate)."""
    ang = limb_angles(m)
    n = len(m.ok)
    # (frames that follow on from the one before: pop_of wants five in a row)
    ok = m.ok
    sev = np.zeros(n)
    what = np.full(n, "", object)
    for nm, th in ang.items():
        r = pop_of(th, ok) / SNAP_DEG[nm[:-1]]
        better = r > sev
        sev = np.where(better, r, sev)
        what[better] = nm
    ch = m.j("chest")
    for s in "RL":
        r = pop_of(m.j("hand" + s) - ch, ok) / HAND_KINK
        better = r > sev
        sev = np.where(better, r, sev)
        what[better] = "hand" + s
    hit = sev >= 1
    seam = np.full(n, "mid-move", object)
    win = int(round(SEAM_WIN * 30))
    ach = np.zeros(n, bool)
    ach[1:] = (m.anim[1:] != m.anim[:-1]) & m.ok[1:]
    for f in np.nonzero(ach)[0]:
        seam[max(0, f - win) : min(n, f + win + 1)] = "picture change"
    for (f, kind) in events:
        seam[max(0, f - win) : min(n, f + win + 1)] = kind
    base = {}
    for k in set(seam[m.seen]):
        base[k] = int(((seam == k) & m.seen).sum())
    rows = []
    last = -99
    for f in np.nonzero(hit)[0]:
        rows.append(dict(f=int(f), sev=float(sev[f]), what=what[f], seam=seam[f], seen=bool(m.seen[f])))
        if f - last > 15:
            fl.append(dict(kind="limb_snap", pid=m.pid, f=int(f), f0=int(f - 6), f1=int(f + 6), sev=float(sev[f]), seen=bool(m.seen[f]),
                           note=f"{what[f]} pops ({seam[f]}), {anim_name(m, f)}"))
            last = f
    return rows, base


def anim_name(m, f):
    a = int(m.anim[f])
    return m.R["M"]["anims"][a] if a >= 0 else "?"


# ---------------------------------------------------------------- the ball against his hands


def ball_hands(R, men, fl):
    """While he holds it, the ball's middle from his nearer hand (a hand on
    it: about 0.4-0.5 ft); on his dribble, the ball at the top of each bounce
    from his hands (it comes back up into a hand)."""
    bk, hp, ds, ball = R["bk"], R["hpid"], R["dstyle"], R["ball"]
    held_gap = []
    top_gap = []
    n = len(bk)
    for pid, m in men.items():
        hr, hl = m.j("handR"), m.j("handL")
        gap = np.minimum(np.linalg.norm(hr - ball, axis=1), np.linalg.norm(hl - ball, axis=1))
        mine = (hp == pid) & (bk == HOLD) & m.on & R["cont"]
        held = mine & (ds == STYLE_HOLD)
        for f in np.nonzero(held)[0]:
            held_gap.append((gap[f], bool(m.seen[f])))
        for a, b in _runs(held & (gap > BALL_GAP[1])):
            if b - a < 4:
                continue
            k = a + int(np.argmax(gap[a:b]))
            fl.append(dict(kind="ball_off_hand", pid=pid, f=int(k), f0=int(a), f1=int(b - 1), sev=float(gap[k]) / BALL_GAP[1], seen=bool(m.seen[a:b].any()),
                           note=f"ball {gap[k]:.2f} ft from his hands for {(b - a) / 30:.2f} s, {anim_name(m, k)}"))
        drb = mine & (ds != STYLE_HOLD)
        z = ball[:, 2]
        for f in np.nonzero(drb)[0]:
            if 0 < f < n - 1 and drb[f - 1] and drb[f + 1] and z[f] >= z[f - 1] and z[f] > z[f + 1] and z[f] > 1.5:
                top_gap.append((gap[f], bool(m.seen[f])))
                if gap[f] > DRIBBLE_TOP_GAP * 1.4:
                    fl.append(dict(kind="dribble_misses_hand", pid=pid, f=int(f), f0=int(f - 8), f1=int(f + 8), sev=float(gap[f]) / DRIBBLE_TOP_GAP,
                                   seen=bool(m.seen[f]), note=f"ball tops out {gap[f]:.2f} ft from his hands, {anim_name(m, f)}"))
    return held_gap, top_gap


def his_events(R, pid):
    """His catches, pick-ups, dribble starts and let-goes (30 Hz frames)."""
    bk, hp, ds = R["bk"], R["hpid"], R["dstyle"]
    ev = []
    for f in range(1, len(bk)):
        a, b = f - 1, f
        if bk[b] == HOLD and hp[b] == pid:
            if bk[a] == FLY and R["fto"][a] == pid:
                ev.append((f, "catch"))
            elif bk[a] == HOLD and hp[a] == pid and ds[a] != ds[b]:
                ev.append((f, "pick-up" if ds[b] == STYLE_HOLD else "dribble start"))
        if bk[a] == HOLD and hp[a] == pid and bk[b] == FLY:
            ev.append((f, "let go"))
    return ev


# ---------------------------------------------------------------- run


def score_tape(prefix):
    T = load_tape(prefix)
    R = T["R"]
    if "J" not in R or "elbowR" not in R["M"]["joints"]:
        raise SystemExit(f"{prefix}: tape has no limb joints (re-tape with scanTape.test.ts joints on)")
    dt = R["M"]["step"] / 1000
    pids = sorted({int(p) for p in np.unique(R["pid"]) if p >= 0})
    men = {pid: Man(R, pid) for pid in pids}
    fl = []
    out = dict(game=R["M"]["game"], shown_min=float((R["ten"] & (R["fast"] <= SEEN_FAST)).sum() * dt / 60))
    out["holds"] = travels(R, men, fl)
    pl, bal, sn = [], [], []
    touch = touching(men)
    seams = {}
    for pid, m in men.items():
        pl += plants(m, fl)
        b, _ = balance(m, fl, dt, touch[pid])
        bal.append(b)
        ev = his_events(R, pid)
        rows, base = snaps(m, fl, ev)
        sn += rows
        for kind, v in base.items():
            seams[kind] = seams.get(kind, 0) + v
        for f, kind in ev:
            if m.seen[f]:
                seams["n " + kind] = seams.get("n " + kind, 0) + 1
    out["plants"] = pl
    out["balance"] = bal
    out["snaps"] = sn
    out["seam_frames"] = seams
    hg, tg = ball_hands(R, men, fl)
    out["held_gap"] = hg
    out["top_gap"] = tg
    for x in fl:
        x["game"] = out["game"]
        x["t"] = float(R["t"][x["f"]])
        x["gc"] = float(R["gc"][x["f"]])
    out["flags"] = fl
    return out


# ---------------------------------------------------------------- speeding up and slowing down (against NBA tracking)


def accels(G):
    """Each man's speeding up / slowing down on the floor, live, at 10 Hz,
    smoothed over half a second (as SportVU's dots allow): g's, one a man-frame."""
    out = []
    xy, seg = G["xy"], G["seg"]
    live = G["live"]
    n = len(seg)
    b = np.nonzero(np.diff(seg) != 0)[0] + 1
    for s0, e in zip([0] + b.tolist(), b.tolist() + [n]):
        if e - s0 < 12:
            continue
        a = sg_deriv(xy[s0:e], 0.1, half=2, order=2, deriv=2)
        hs = np.linalg.norm(a, axis=2) / G_FT
        ok = live[s0:e][:, None] & np.isfinite(hs)
        out.append(hs[ok])
    return np.concatenate(out) if out else np.zeros(0)


def accel_table(tapes, real):
    from scan import load_real

    ours = np.concatenate([accels(load_tape(p)) for p in tapes])
    nba = []
    for f in sorted(glob.glob(os.path.join(real, "npz", "*.npz"))):
        nba.append(accels(load_real(f, os.path.join(real, "pbp"))))
    nba = np.concatenate(nba)
    row = {}
    for th in (0.3, 0.45, 0.6, 0.8):
        row[f"accel_over_{th:g}g_pct"] = (pct((ours > th).sum(), len(ours)), pct((nba > th).sum(), len(nba)))
    row["accel_p99_g"] = (float(np.percentile(ours, 99)), float(np.percentile(nba, 99)))
    return row


def pct(a, b):
    return 100.0 * a / max(1, b)


def summarize(games):
    S = {}
    H = [h for g in games for h in g["holds"]]
    S["holds"] = len(H)
    S["travel_pct"] = pct(sum(h["travel"] for h in H), len(H))
    for k in ("catch", "pickup", "other"):
        hh = [h for h in H if h["start"] == k]
        S[f"travel_pct_{k}"] = pct(sum(h["travel"] for h in hh), len(hh))
        S[f"holds_{k}"] = len(hh)
    hh = [h for h in H if h["start"] == "catch" and not h["moving"]]
    S["travel_pct_caught_stood"] = pct(sum(h["travel"] for h in hh), len(hh))
    S["extra_steps_per_hold"] = float(np.mean([h["extra"] for h in H])) if H else 0
    P = [p for g in games for p in g["plants"] if p["seen"]]
    S["plants"] = len(P)
    sl = np.array([p["slide"] for p in P])
    for th in SLIDE_IN:
        S[f"plants_slide_{th:g}in_pct"] = pct((sl >= th).sum(), len(sl))
    S["plant_slide_median_in"] = float(np.median(sl)) if len(sl) else 0
    mins = sum(g["shown_min"] for g in games)
    S["shown_min"] = mins
    S["slides_4in_per10"] = (sl >= 4).sum() / max(mins, 1e-9) * 10
    on = sum(b["seen_on"] for g in games for b in g["balance"])
    for k, th in enumerate(ZMP_OUT):
        S[f"zmp_out_{th:g}ft_pct"] = pct(sum(b["seen_out"][k] for g in games for b in g["balance"]), on)
    lead = np.array([x for g in games for b in g["balance"] for x in b["lead"]])
    need = np.array([x for g in games for b in g["balance"] for x in b["need"]])
    if len(lead) > 10:
        S["lean_vs_need_slope"] = float(np.polyfit(need, lead, 1)[0])
        S["lean_vs_need_corr"] = float(np.corrcoef(need, lead)[0, 1])
    if len(lead) > 10:
        bins = []
        for lo, hi in ((0.12, 0.25), (0.25, 0.4), (0.4, 0.6), (0.6, 1.0)):
            k = (need >= lo) & (need < hi)
            if k.sum() > 20:
                bins.append(dict(need=float(np.degrees(np.arctan(np.median(need[k])))), drawn=float(np.degrees(np.arctan(np.median(lead[k])))), n=int(k.sum())))
        S["lean_bins"] = bins
    air = [a for g in games for b in g["balance"] for a in b["air"] if a["seen"]]
    gs = np.array([a["g"] for a in air]) / G_FT
    S["jumps"] = len(air)
    S["fall_g_median"] = float(np.median(gs)) if len(gs) else 0
    S["fall_under_0.7g_pct"] = pct((gs < 0.7).sum(), len(gs))
    sn = [s for g in games for s in g["snaps"] if s["seen"]]
    S["snaps_per10"] = len(sn) / max(mins, 1e-9) * 10
    sf = {}
    for g in games:
        for k, v in g["seam_frames"].items():
            sf[k] = sf.get(k, 0) + v
    by = {}
    for s in sn:
        by[s["seam"]] = by.get(s["seam"], 0) + 1
    # snaps per 1,000 frames of each kind of moment (a seam's window or the middle of moves)
    S["snaps_per_1000_frames"] = {k: 1000.0 * by.get(k, 0) / max(1, sf.get(k, 0)) for k in sorted(set(by) | {k for k in sf if not k.startswith("n ")})}
    S["seam_counts"] = {k[2:]: v for k, v in sf.items() if k.startswith("n ")}
    bywhat = {}
    for s in sn:
        bywhat[s["what"]] = bywhat.get(s["what"], 0) + 1
    S["snaps_by_limb"] = dict(sorted(bywhat.items(), key=lambda x: -x[1]))
    hg = np.array([x for g in games for x, s in g["held_gap"] if s])
    for th in BALL_GAP:
        S[f"held_ball_gap_{th:g}ft_pct"] = pct((hg > th).sum(), len(hg))
    tg = np.array([x for g in games for x, s in g["top_gap"] if s])
    S["dribble_tops"] = len(tg)
    S["dribble_top_gap_median"] = float(np.median(tg)) if len(tg) else 0
    S[f"dribble_top_off_hand_pct"] = pct((tg > DRIBBLE_TOP_GAP).sum(), len(tg))
    return S


ROWS = [
    ("Steps with the ball", [
        ("travel_pct", "% of holds with a travel (both feet down somewhere new after the steps allowed)", "0"),
        ("travel_pct_caught_stood", "  caught standing", "0"),
        ("travel_pct_catch", "  any catch", "0"),
        ("travel_pct_pickup", "  off his dribble (gather)", "0"),
        ("extra_steps_per_hold", "steps past what's allowed, a hold (free foot steps count too)", "small"),
    ]),
    ("Planted feet", [
        ("plants_slide_2in_pct", "% of plants that slide 2 in+", "~0 (shoes grip)"),
        ("plants_slide_4in_pct", "% of plants that slide 4 in+", "0"),
        ("plants_slide_8in_pct", "% of plants that slide 8 in+", "0"),
        ("slides_4in_per10", "4 in+ slides a 10 min on screen", "0"),
    ]),
    ("Weight over the feet", [
        ("zmp_out_0.25ft_pct", "% of time on his feet with his weight 3 in+ outside his feet", "~0"),
        ("zmp_out_0.5ft_pct", "  6 in+", "0"),
        ("zmp_out_1ft_pct", "  1 ft+", "0"),
        ("fall_g_median", "jumps: how fast he falls, in g (median)", "1.0"),
        ("fall_under_0.7g_pct", "  % of jumps falling slower than 0.7 g (floaty)", "0"),
    ]),
    ("Limb snaps", [
        ("snaps_per10", "snaps a 10 min on screen (all men)", "0"),
    ]),
    ("The ball in his hands", [
        ("held_ball_gap_0.6ft_pct", "% of held frames with the ball 0.6 ft+ from his nearer hand", "~0"),
        ("held_ball_gap_0.8ft_pct", "  0.8 ft+", "0"),
        ("held_ball_gap_1.2ft_pct", "  1.2 ft+", "0"),
        ("dribble_top_gap_median", "dribble: ball's middle at the top of the bounce from his hand (ft, median)", "~0.4"),
        ("dribble_top_off_hand_pct", "  % of bounces topping out 0.75 ft+ from his hands", "~0"),
    ]),
]


def fmt(v):
    if isinstance(v, float):
        return f"{v:.2f}" if abs(v) < 10 else f"{v:.1f}"
    return str(v)


def table(S, per_game):
    L = ["# Body scorecard", "", f"{len(per_game)} games, {S['shown_min']:.0f} min on screen; {S['holds']} holds, {S['plants']} plants seen, {S['jumps']} jumps seen.", ""]
    names = [g for g, _ in per_game]
    for sec, rows in ROWS:
        L += [f"## {sec}", "", "| | all | " + " | ".join(names) + " | a body |", "|---|---|" + "---|" * len(names) + "---|"]
        for key, lbl, target in rows:
            L.append(f"| {lbl} | **{fmt(S.get(key, '-'))}** | " + " | ".join(fmt(s.get(key, "-")) for _, s in per_game) + f" | {target} |")
        L.append("")
    if S.get("lean_bins"):
        L += ["## Lean into a speed-up or slow-down", "", "| how hard (lean a body needs) | lean drawn | man-frames |", "|---|---|---|"]
        for b in S["lean_bins"]:
            L.append(f"| {b['need']:.0f} deg | {b['drawn']:.1f} deg | {b['n']} |")
        L.append("")
    L += ["## Snaps by where they happen", "", "| moment | snaps per 1,000 man-frames | count |", "|---|---|---|"]
    for k, v in sorted(S["snaps_per_1000_frames"].items(), key=lambda x: -x[1]):
        L.append(f"| {k} | {v:.2f} | {S['seam_counts'].get(k, '')} |")
    L += ["", "## Snaps by limb", "", "| limb | snaps |", "|---|---|"]
    for k, v in S["snaps_by_limb"].items():
        L.append(f"| {k} | {v} |")
    return "\n".join(L) + "\n"


def worst(flags, n=20):
    """The worst seen moments, a kind at a time in turn (each kind's worst
    first), never two of one man within 2 s."""
    by = {}
    for f in sorted((f for f in flags if f["seen"]), key=lambda x: -x["sev"]):
        by.setdefault(f["kind"], []).append(f)
    out = []
    while len(out) < n and any(by.values()):
        for k in list(by):
            while by[k]:
                f = by[k].pop(0)
                if not any(o["game"] == f["game"] and o["pid"] == f["pid"] and abs(o["f"] - f["f"]) < 60 for o in out):
                    out.append(f)
                    break
            if len(out) >= n:
                break
    return out


TITLES = {
    "travel": "Walks with the ball",
    "foot_slide": "Planted foot slides",
    "off_balance": "Weight off his feet",
    "floats": "Floats in the air",
    "limb_snap": "Limb pops",
    "ball_off_hand": "Ball off his hands",
    "dribble_misses_hand": "Dribble misses his hand",
}


def sheet(pics_dir, out, per=10):
    """The pictures bodyPics.test.ts drew, a strip a moment with its note,
    `per` strips a sheet (JPEG)."""
    from PIL import Image, ImageDraw, ImageFont

    P = json.load(open(os.path.join(pics_dir, "pics.json")))
    W, H, N = P["W"], P["H"], P["N"]
    try:
        font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 20)
        small = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 15)
    except OSError:
        font = small = ImageFont.load_default()
    band = 56
    strips = []
    for k, m in enumerate(P["moments"]):
        raw = np.fromfile(os.path.join(pics_dir, m["file"] + ".rgba"), np.uint8).reshape(N, H, W, 4)[..., :3]
        img = Image.new("RGB", (N * W, H + band), (20, 22, 28))
        for i in range(N):
            img.paste(Image.fromarray(raw[i]), (i * W, band))
        d = ImageDraw.Draw(img)
        d.text((10, 6), f"{k + 1}. {TITLES.get(m['kind'], m['kind'])}  -  {m['note']}", fill=(240, 240, 240), font=font)
        d.text((10, 32), f"{m['game']} at {m['t']:.1f} s, man {m['pid']}; frames {', '.join(f'{x:+d}' for x in m['times'])} ms", fill=(170, 170, 180), font=small)
        strips.append(img)
    files = []
    for s0 in range(0, len(strips), per):
        part = strips[s0 : s0 + per]
        sh = Image.new("RGB", (part[0].width, sum(p.height for p in part) + 6 * len(part)), (0, 0, 0))
        y = 0
        for p in part:
            sh.paste(p, (0, y))
            y += p.height + 6
        f = f"{out}-{s0 // per + 1}.jpg"
        sh.save(f, quality=88)
        files.append(f)
    return files


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "sheet"])
    ap.add_argument("--tapes")
    ap.add_argument("--out", required=True)
    ap.add_argument("--pics")
    ap.add_argument("--worst", type=int, default=20)
    ap.add_argument("--real", help="folder with npz/ and pbp/ (SportVU), for the speeding-up table")
    a = ap.parse_args()
    if a.cmd == "sheet":
        print(sheet(a.pics, a.out))
        return
    os.makedirs(a.out, exist_ok=True)
    games = []
    for js in sorted(glob.glob(os.path.join(a.tapes, "*.json"))):
        prefix = js[:-5]
        if not os.path.exists(prefix + ".f32"):
            continue
        print("scoring", prefix, flush=True)
        games.append(score_tape(prefix))
    S = summarize(games)
    per = [(g["game"], summarize([g])) for g in games]
    flags = [f for g in games for f in g["flags"]]
    json.dump(dict(all=S, games={k: v for k, v in per}), open(os.path.join(a.out, "body.json"), "w"), indent=1, default=float)
    open(os.path.join(a.out, "body.md"), "w").write(table(S, per))
    W = worst(flags, a.worst)
    json.dump(W, open(os.path.join(a.out, "worst.json"), "w"), indent=1, default=float)
    with open(os.path.join(a.out, "moments.tsv"), "w") as fo:
        fo.write("kind\tgame\tt\tgc\tpid\tseen\tsev\tnote\n")
        for f in sorted(flags, key=lambda x: (x["kind"], -x["sev"])):
            fo.write(f"{f['kind']}\t{f['game']}\t{f['t']:.2f}\t{f['gc']:.1f}\t{f['pid']}\t{int(f['seen'])}\t{f['sev']:.2f}\t{f['note']}\n")
    md = table(S, per)
    if a.real:
        prefixes = [js[:-5] for js in sorted(glob.glob(os.path.join(a.tapes, "*.json"))) if os.path.exists(js[:-5] + ".f32")]
        AT = accel_table(prefixes, a.real)
        S["accel"] = AT
        md += "\n## Speeding up and slowing down (hips on the floor, live, over 0.5 s)\n\n| | ours | NBA tracking |\n|---|---|---|\n"
        for k, (o, r) in AT.items():
            md += f"| {k} | {o:.2f} | {r:.2f} |\n"
        json.dump(dict(all=S, games={k: v for k, v in per}), open(os.path.join(a.out, "body.json"), "w"), indent=1, default=float)
        open(os.path.join(a.out, "body.md"), "w").write(md)
    print(md)
    kinds = {}
    for f in flags:
        if f["seen"]:
            kinds[f["kind"]] = kinds.get(f["kind"], 0) + 1
    print("flagged (seen):", kinds)


if __name__ == "__main__":
    main()
