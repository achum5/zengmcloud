# THE DETECTORS: every moment of a recorded part that could not, or would not,
# happen in a real game - as drawn. Each takes a Part and yields (frame, men,
# note, how bad this one is); what it is called and how bad it looks is in the
# line over it. Add one with @bug(...).
#
# `bad`: how bad it looks when it is seen, 1 to 5 - 1 only in slow motion, 2 if
# you look for it, 3 most people notice, 4 everybody does, 5 it breaks the game
# (see bugs.py WEIGHT). `cause`: where in the engine to look first.
import re

import numpy as np

from part import BALL_R, DT, GRAVITY, HOOPS, HZ, RIM_Z, joined, runs, seg_seg

BUGS = {}


def bug(name, title, what, bad, cause="", group=""):
    def wrap(f):
        BUGS[name] = dict(f=f, title=title, what=what, bad=bad, cause=cause, group=group)
        return f

    return wrap


def smooth(x, w):
    k = np.ones(w) / w
    return np.apply_along_axis(lambda v: np.convolve(v, k, mode="same"), 0, x)


def worst(sev, a, b):
    return a + int(np.nanargmax(sev[a:b]))


def spells(mask, sev, least, gap=12):
    """Stretches of a fault, and the worst frame of each."""
    for a, b in joined(runs(mask), gap):
        if mask[a:b].sum() >= least:
            yield a, b, worst(np.where(mask[a:b], sev[a:b], -np.inf), 0, b - a) + a


def grounded(G, c):
    """How high his hips are stood up (feet), from his own frames."""
    z = G.J[:, c, 0, 2]
    ok = G.on[:, c] & (G.low[:, c] < 0.15)
    return float(np.nanpercentile(z[ok], 80)) if ok.sum() > 30 else 3.3


# ------------------------------------------------------------------ jumps


def jumps(G):
    """Every jump: both feet well off the floor, his hips up with them (a
    stride's both-feet-off is a tenth of a foot and a tenth of a second)."""
    if hasattr(G, "_jumps"):
        return G._jumps
    out = []
    for c in range(len(G.pids)):
        stood = grounded(G, c)
        for a, b in G.runs_of(c, 30):
            low = G.low[a:b, c]
            z = G.J[a:b, c, 0, 2]
            for s, e in runs(low > 0.12):
                top = low[s:e].max()
                # (Sat in a chair, or held up by the rim after a dunk.)
                if e - s < 13 or top < 0.3:
                    continue
                q = s + int(low[s:e].argmax())
                # (Up with all of him - a stride's or a fall's feet are not a
                # jump.)
                if z[q] - stood < 0.2 or z[s:e].max() - min(z[max(0, s - 6) : s + 1].min(), stood) < 0.35:
                    continue
                # (Down again once his hips are and one foot has been near the
                # floor: what comes after is his next step.)
                back = np.nonzero((z[q:e] < stood + 0.1) & (low[q:e] < 0.35))[0]
                if len(back):
                    e = q + int(back[0]) + 1
                out.append(
                    dict(c=c, a=a + s, b=a + e, q=a + q, top=float(top), up=float(z[q] - stood), secs=(e - s) * DT)
                )
    G._jumps = out
    return out


def why_up(G, j):
    """What a jump is for: (kind, feet from what he jumps for)."""
    c, a, b = j["c"], j["a"], j["b"]
    pid = int(G.pids[c])
    t0, t1 = G.t[a], G.t[b - 1]
    lo, hi = max(0, a - 6), min(G.n, b + 6)
    near = float(np.nanmin(G.to_ball[lo:hi, c]))
    hand = float(np.nanmin(G.hand_ball[lo:hi, c]))
    for s in G.pieces:
        if s["t0"] > t1 + 0.3 or s["next"] < t0 - 0.6:
            continue
        # His own shot, pass or dunk; the ball to him; in his hands.
        if s["k"] == "hold" and s["pid"] == pid and s["next"] > t0 - 0.25:
            return "his", near, hand
        if s["k"] == "fly" and (s.get("from") == pid or s.get("to") == pid):
            return "his", near, hand
    if any(x["kind"] == "toss" and t0 - 2 < x["t"] < t1 + 1 for x in G.fx):
        return "tip", near, hand
    # A shot of theirs, or a pass, let go about then.
    best = None
    for s in G.shots:
        if s["ft"] and not (s["rim"] - 0.1 < t1):
            continue
        sc = G.col.get(s["pid"])
        if sc is None:
            continue
        if t0 - 0.45 < s["t"] < t1 + 0.35 and G.team[sc] != G.team[c]:
            f = G.f(s["t"])
            d = float(np.linalg.norm(G.xy[f, c] - G.xy[f, sc]))
            best = ("contest", d, hand)
    if best:
        return best
    # (At a shot that was blocked: it never got to a rim.)
    for x in G.fx:
        if x["kind"] == "block" and t0 - 0.5 < x["t"] < t1 + 0.35:
            return "contest", float(G.to_ball[G.f(x["t"]), c]), hand
    live = G.live[max(0, a - 30) : b].any()
    for s in G.shots:
        if s["rim"] - 0.4 < t1 and t0 < (s["got"] or 1e9) + 0.9 and t0 < s["rim"] + 4:
            had = s["got"] is not None and t0 > s["got"] + 0.12
            return ("late" if had else "board"), near, hand
    h = G.holder[a : max(a + 1, b)]
    h = h[h >= 0]
    if len(h) and (G.team[h] != G.team[c]).any() and near < 12:
        return "at the ball", near, hand
    return ("nothing" if live else "dead"), near, hand


@bug("board_jump_far", "Jumps for a rebound he is nowhere near",
     "Up off the floor for a board, and from .2 s before till .2 s after neither hand within 2 ft of the ball (on film, 50 boards taken in the air: every man who goes up has a hand within 1.5 ft of it).", 4,
     "boardJumps.ts (who goes up), director.ts boards, mover/plays.ts kind board", "jumps")
def _(G):
    for j in jumps(G):
        kind, near, _hand = why_up(G, j)
        if kind != "board":
            continue
        a, b = max(0, j["a"] - 12), min(G.n, j["b"] + 12)
        hand = float(np.nanmin(G.hand_ball[a:b, j["c"]]))
        if hand > 2:
            yield j["q"], [j["c"]], f"ball {hand:.1f} ft from his hands at the nearest, {near:.0f} ft off across the floor, feet {j['top']:.1f} ft up", hand / 2


@bug("board_jump_late", "Jumps for a rebound somebody already has",
     "Leaves the floor .12 s or more after another man has the board in his hands.", 3,
     "upForIt.ts, when he goes", "jumps")
def _(G):
    for j in jumps(G):
        kind, near, hand = why_up(G, j)
        if kind == "late" and G.live[max(0, j["a"] - 20) : j["b"]].any():
            yield j["a"], [j["c"]], f"ball {near:.0f} ft off, feet {j['top']:.1f} ft up"


@bug("jump_for_nothing", "Jumps for nothing",
     "Up off the floor in live play with no shot, pass, board or man with the ball near him.", 4,
     "the act at that moment (see the note): who gives it", "jumps")
def _(G):
    for j in jumps(G):
        kind, near, hand = why_up(G, j)
        if kind == "nothing":
            yield j["a"], [j["c"]], f"{G.act(j['c'], j['q'])}, ball {near:.0f} ft off, feet {j['top']:.1f} ft up, {j['secs']:.2f} s"


@bug("contest_jump_far", "Jumps at a shot he is nowhere near",
     "A defender up off the floor at a shot let go 9 ft or more from him.", 3,
     "contests: closeouts.ts, farContests.ts", "jumps")
def _(G):
    for j in jumps(G):
        kind, near, hand = why_up(G, j)
        if kind == "contest" and near > 9:
            yield j["a"], [j["c"]], f"{near:.0f} ft from the shooter, feet {j['top']:.1f} ft up"


@bug("hang", "Hangs in the air",
     "In the air .95 s or longer and not on the rim (the best leapers: about .9).", 4, "director.ts jump heights; evaluate.ts heightAt", "jumps")
def _(G):
    for j in jumps(G):
        if j["secs"] < 0.95:
            continue
        rim = np.linalg.norm(G.J[j["a"] : j["b"], j["c"]][:, [G.j["handL"], G.j["handR"]]] - np.array([0, 25, 10.0]) * 1, axis=-1)
        near = min(np.nanmin(np.linalg.norm(G.xy[j["a"] : j["b"], j["c"]] - h, axis=-1)) for h in HOOPS)
        if near < 3.5 and j["up"] > 2:
            continue
        yield j["a"], [j["c"]], f"{j['secs']:.2f} s, feet {j['top']:.1f} ft up, {G.act(j['c'], j['q'])}", j["secs"]


@bug("falls_wrong", "Comes down faster or slower than gravity",
     "In the middle of a jump his hips' fall is off gravity by half or more for .1 s.", 2, "mover.ts in the air; heightAt", "jumps")
def _(G):
    for j in jumps(G):
        a, b, c = j["a"] + 4, j["b"] - 4, j["c"]
        if b - a < 14:
            continue
        # (His middle: hips and chest, arms and legs move the rest.)
        z = G.J[a:b, c][:, [0, 1], 2].mean(1)
        near = min(np.nanmin(np.linalg.norm(G.xy[a:b, c] - h, axis=-1)) for h in HOOPS)
        if near < 3.5:
            continue
        w = 6
        acc = (z[2 * w :] - 2 * z[w:-w] + z[: -2 * w]) / (w * DT) ** 2
        off = np.abs(acc + GRAVITY)
        for s, e, q in spells(off > 0.55 * GRAVITY, off, 6):
            yield a + w + q, [c], f"{-acc[q] / GRAVITY:.1f} g, {G.act(c, a + w + q)}", off[q]
            break


# ------------------------------------------------------------------ the ball


def in_flight(G):
    """Frames the ball is in nobody's hands and off every surface: a ball's
    width and a bit from every hand and head, the floor, a rim and a board."""
    b = G.ball
    free = np.nanmin(G.hand_ball, 1) > 1.3
    hd = np.linalg.norm(G.J[:, :, G.j["head"]] - b[:, None], axis=-1)
    free &= np.nanmin(np.where(np.isnan(hd), 9, hd), 1) > 1.2
    free &= b[:, 2] > 0.9
    for h in HOOPS:
        at = np.linalg.norm(b - np.array([h[0], h[1], RIM_Z]), axis=1)
        free &= at > 2.2
        bx = h[0] - 1.25 if h[0] < 47 else h[0] + 1.25
        free &= ~((np.abs(b[:, 0] - bx) < 0.9) & (np.abs(b[:, 1] - 25) < 3.9) & (b[:, 2] > 8.4) & (b[:, 2] < 14))
    free &= np.isin([G.pieces[i]["k"] if G.pieces else "" for i in G.piece], ["fly", "bounce", "path"])
    # (In a referee's hands: thrown to a spot at a chest's height, and from it.)
    for p in G.pieces:
        if p["k"] != "fly":
            continue
        for at, a, e in ((p.get("to"), (p["t1"] or p["t0"]) - 0.2, p["next"] + 0.2), (p.get("from"), p["t0"] - 0.3, p["t0"] + 0.2)):
            if isinstance(at, list) and 2.5 < at[2] < 5:
                free[(G.t > a) & (G.t < e)] = False
    return free


# How near the middle of the ball is to the middle of the nearest leg (ft).
OFF_LEG = 0.95


def off_leg(G, f):
    near = np.inf
    for S in "LR":
        for a, b in (("hip", "knee"), ("knee", "ankle")):
            p, u = G.J[f, :, G.j[a + S]], G.J[f, :, G.j[b + S]] - G.J[f, :, G.j[a + S]]
            d = G.ball[f] - p
            x = np.clip((d * u).sum(-1) / ((u * u).sum(-1) + 1e-9), 0, 1)[:, None]
            near = min(near, np.nanmin(np.linalg.norm(d - u * x, axis=-1)))
    return near


@bug("ball_bends", "Ball changes its way in mid air",
     "Off everything (1.3 ft from any hand, off the floor, rim, glass and legs), the ball's way turns or jumps in a frame by more than a fifth of a foot, gravity aside.", 3,
     "ballTrue.ts, where two pieces of its path meet", "ball")
def _(G):
    b = G.ball
    k = np.zeros(G.n)
    g = np.array([0, 0, -GRAVITY * DT * DT])
    k[1:-1] = np.linalg.norm(b[2:] - 2 * b[1:-1] + b[:-2] - g, axis=1)
    ok = G.cont.copy()
    ok[:-1] &= G.cont[1:]
    fr = in_flight(G)
    ok &= fr
    ok[1:] &= fr[:-1]
    ok[:-1] &= fr[1:]
    for a, e, q in spells(ok & (k > 0.2), k, 1, 20):
        # (Off somebody's leg: a ball and a leg thick, and a bit.)
        if min(off_leg(G, f) for f in (q - 1, q, q + 1)) < OFF_LEG:
            continue
        yield q, [], f"{k[q]:.2f} ft off its way in a frame, {G.pieces[G.piece[q]]['k']}", k[q]


@bug("ball_pulled_in", "Ball is pulled into the hands of the man who gets it",
     "Loose off the rim, the floor or a hand, the ball speeds up by more than 8 ft/s in the air on its last way into a man's hands.", 3,
     "the last piece of its way to him: how soon he is to have it (director.ts, ballTrue.ts)", "ball")
def _(G):
    v = np.zeros(G.n)
    v[1:] = np.linalg.norm(G.ball[1:] - G.ball[:-1], axis=1) / DT
    for was, p in zip(G.pieces, G.pieces[1:]):
        if p["k"] != "fly" or p["t1"] - p["t0"] > 0.7 or not isinstance(p["to"], int) or isinstance(p["from"], int) or was["k"] not in ("path", "bounce", "fly"):
            continue
        a, e = np.searchsorted(G.t, [p["t0"], p["t1"]])
        # (Not the tip.)
        if a < 5 or e - a < 2 or e >= G.n or not G.cont[a - 4 : e + 1].all():
            continue
        # (The frame he gets it in is half his hands': not counted.)
        x, y = v[a - 4 : a].mean(), v[a + 1 : e].mean()
        if y - x > 8 and p["to"] in G.col:
            yield a, [G.col[p["to"]]], f"{x:.0f} to {y:.0f} ft/s in the last {p['t1'] - p['t0']:.2f} s, {G.ball[a, 2]:.1f} ft up", y - x


@bug("ball_floats", "Ball does not fall like a ball",
     "In the air off everything for .15 s or more with its fall off gravity by half or more.", 3, "ballTrue.ts; the flight's own arc", "ball")
def _(G):
    z = G.ball[:, 2]
    w = 5
    acc = np.full(G.n, -GRAVITY)
    acc[w:-w] = (z[2 * w :] - 2 * z[w:-w] + z[: -2 * w]) / (w * DT) ** 2
    fr = in_flight(G) & G.cont
    ok = np.array(fr)
    for i in range(1, w + 1):
        ok[i:] &= fr[:-i]
        ok[:-i] &= fr[i:]
    off = np.abs(acc + GRAVITY)
    for a, e, q in spells(ok & (off > 0.5 * GRAVITY), off, 9):
        yield q, [], f"{-acc[q] / GRAVITY:.1f} g for {(e - a) * DT:.2f} s, {G.pieces[G.piece[q]]['k']}", off[q]


@bug("ball_too_fast", "Ball flies faster than a man can throw it",
     "Over 62 ft/s across the floor for .08 s or more (a hard NBA pass is 50-55).", 3, "the flight's time: passes, tips and pokes in director.ts", "ball")
def _(G):
    v = np.zeros(G.n)
    v[3:] = np.linalg.norm(G.ball[3:, :2] - G.ball[:-3, :2], axis=1) / (3 * DT)
    ok = G.cont.copy()
    ok[2:] &= G.cont[1:-1]
    ok[3:] &= G.cont[1:-2]
    for a, e, q in spells(ok & (v > 62), v, 5):
        p = G.pieces[G.piece[q]]
        yield q, [], f"{v[q]:.0f} ft/s, {p['k']} {p.get('from')}->{p.get('to') if isinstance(p.get('to'), int) else 'floor'}", v[q]


@bug("ball_through_man", "Ball goes through a man",
     "In flight, the ball inside a man's chest, hips or head (not the thrower's or the catcher's as it leaves and gets there).", 4,
     "keepBodiesSolid in solid.ts; passes: passWay", "ball")
def _(G):
    b = G.ball[:, None]
    fr = np.nanmin(G.hand_ball, 1) > 0.7
    body = seg_seg(b, b + 1e-4, G.J[:, :, 0], G.J[:, :, 1])
    head = np.linalg.norm(G.J[:, :, G.j["head"]] - b, axis=-1)
    for c in range(len(G.pids)):
        pid = int(G.pids[c])
        d = np.minimum(body[:, c] - 0.55, head[:, c] - 0.42) - BALL_R * 0.6
        d = np.where(np.isnan(d), 9, d)
        m = fr & (d < -0.15) & G.cont
        for a, e, q in spells(m, -d, 2):
            p = G.pieces[G.piece[q]]
            if p["k"] == "hold" or (p.get("from") == pid and G.t[q] < p["t0"] + 0.15) or (p.get("to") == pid and G.t[q] > (p["t1"] or 0) - 0.15):
                continue
            yield q, [c], f"{'head' if head[q, c] - 0.42 < body[q, c] - 0.55 else 'body'}, {-d[q]:.2f} ft in, {p['k']}", -d[q]


@bug("ball_through_rim", "Ball through the iron, the glass or up through the net",
     "The ball's middle inside the iron, crossing the glass, or going up through the ring.", 4, "physics.ts; long passes and throw-ins by the basket", "ball")
def _(G):
    b = G.ball
    for h in HOOPS:
        r = np.hypot(b[:, 0] - h[0], b[:, 1] - h[1])
        iron = np.hypot(r - 0.77, b[:, 2] - RIM_Z)
        m = (iron < BALL_R * 0.55) & G.cont & (np.nanmin(G.hand_ball, 1) > 0.9)
        for a, e, q in spells(m, -iron, 2):
            yield q, [], f"{BALL_R - iron[q]:.2f} ft into the iron", BALL_R - iron[q]
        up = (b[1:, 2] > RIM_Z) & (b[:-1, 2] <= RIM_Z) & (r[1:] < 0.6) & G.cont[1:]
        for i in np.nonzero(up)[0]:
            yield int(i) + 1, [], "up through the ring", 1
        bx = h[0] - 1.25 if h[0] < 47 else h[0] + 1.25
        s = np.sign(b[:, 0] - bx)
        x = (s[1:] != s[:-1]) & G.cont[1:] & (np.abs(b[1:, 1] - 25) < 2.8) & (b[1:, 2] > 9.2) & (b[1:, 2] < 12.3)
        for i in np.nonzero(x)[0]:
            yield int(i) + 1, [], "through the glass", 1


@bug("ball_in_floor", "Ball sinks into the floor", "The ball's middle under .25 ft (it is .39 ft round).", 2, "ballTrue.ts bounces", "ball")
def _(G):
    z = G.ball[:, 2]
    for a, e, q in spells((z < 0.25) & G.cont, -z, 2):
        yield q, [], f"{z[q]:.2f} ft", -z[q]


@bug("ball_skips", "Ball jumps to another spot",
     "The ball 1.6 ft or more further on than it was going, in one frame.", 5, "ballTrue.ts spells, hand-overs, joins of two parts", "ball")
def _(G):
    b = G.ball
    s = np.zeros(G.n)
    s[1:] = np.linalg.norm(np.diff(b, axis=0), axis=1)
    was = np.maximum(np.r_[0, s[:-1]], np.r_[s[1:], 0])
    x = np.where(G.cont, s - was, 0)
    for a, e, q in spells(x > 1.0, x, 1, 20):
        yield q, [], f"{s[q]:.1f} ft in a frame", x[q]


@bug("ball_off_hand", "Holds the ball without touching it",
     "The ball is his, held, .8 ft or more from both hands for .1 s, and not falling or bouncing by itself.", 3, "handsRide.ts, ballTrue.ts giveAt", "ball")
def _(G):
    z = G.ball[:, 2]
    acc = np.zeros(G.n)
    acc[3:-3] = (z[6:] - 2 * z[3:-3] + z[:-6]) / (3 * DT) ** 2
    free = np.abs(acc + GRAVITY) < 0.35 * GRAVITY
    for c in range(len(G.pids)):
        m = (G.holder == c) & G.holding[:, c] & (G.hand_ball[:, c] > 0.8) & ~free & (z > 0.9)
        for a, e, q in spells(m, G.hand_ball[:, c], 6):
            yield q, [c], f"{G.hand_ball[q, c]:.1f} ft off for {(e - a) * DT:.2f} s, {G.act(c, q)}", G.hand_ball[q, c]


@bug("caught_from_afar", "Ball sticks to him before he touches it",
     "As the ball becomes his (a catch, a board, a steal, a pick-up) it is 1 ft or more from both his hands.", 3,
     "catches: aheadCatch.ts, passHands.ts; boards: upForIt.ts", "ball")
def _(G):
    for i, s in enumerate(G.pieces):
        if s["k"] != "hold" or i == 0 or (G.pieces[i - 1]["k"] == "hold" and G.pieces[i - 1]["pid"] == s["pid"]):
            continue
        if not G.here(s["t0"], 0.03) or s["pid"] not in G.col:
            continue
        c = G.col[s["pid"]]
        f = G.f(s["t0"])
        if f + 3 >= G.n or not G.cont[f : f + 3].all():
            continue
        # (At its nearest about then.)
        d = float(np.nanmin(G.hand_ball[max(0, f - 2) : f + 3, c]))
        if d > 1.0:
            p = G.pieces[i - 1]
            yield f, [c], f"{d:.1f} ft from his hands, {p['k']}{' dead' if p.get('dead') else ''}, {G.act(c, f)}", d


@bug("dribble_no_hand", "Ball bounces with no hand on it",
     "At the top of a bounce of his dribble, the ball .9 ft or more from both his hands.", 3, "dribbleClock.ts, handsRide.ts", "ball")
def _(G):
    z = G.ball[:, 2]
    top = np.zeros(G.n, bool)
    top[3:-3] = (z[3:-3] >= z[2:-4]) & (z[3:-3] >= z[4:-2]) & (z[3:-3] > z[:-6]) & (z[3:-3] > z[6:])
    last = -99
    for f in np.nonzero(top & G.cont)[0]:
        p = G.pieces[G.piece[f]]
        if p["k"] != "hold" or p.get("style") == "hold" or p["pid"] not in G.col or p.get("dead"):
            continue
        c = G.col[p["pid"]]
        d = float(np.nanmin(G.hand_ball[max(0, f - 3) : f + 4, c]))
        if d > 0.9 and f - last > 15:
            last = f
            yield int(f), [c], f"{d:.1f} ft, {G.act(c, f)}", d


@bug("ball_goes_by_him", "Lets a loose ball go by within reach",
     "A missed shot or loose ball comes down past a man within 2 ft of it, under 7.5 ft, for .2 s, and neither hand goes within 1.5 ft of it; somebody farther off gets it.", 3,
     "rebounds: who the sim says gets it, and how the others are kept off it", "sense")
def _(G):
    loose = np.array([G.pieces[i]["k"] in ("bounce", "path") for i in G.piece]) & G.live
    b = G.ball
    low = loose & (b[:, 2] < 7.5) & (b[:, 2] > 0.3) & G.cont
    for c in range(len(G.pids)):
        m = low & (G.to_ball[:, c] < 2.0) & G.on[:, c]
        for a, e, q in spells(m, -G.to_ball[:, c], 12):
            if np.nanmin(G.hand_ball[max(0, a - 6) : e + 30, c]) < 1.5:
                continue
            yield q, [c], f"{G.to_ball[q, c]:.1f} ft from him, {b[q, 2]:.0f} ft up, for {(e - a) * DT:.2f} s"


# ------------------------------------------------------------------ bodies


def each_run(G, least=40):
    for c in range(len(G.pids)):
        for a, b in G.runs_of(c, least):
            yield c, a, b


def hips_level(X, G):
    """Whether his hips are side by side: on his side one is over the other, and
    they say nothing of his facing."""
    h = X[:, G.j["hipL"]] - X[:, G.j["hipR"]]
    return np.hypot(h[:, 0], h[:, 1]) > 0.75 * np.linalg.norm(h, axis=1)


def hips_yaw(X, G):
    h = X[:, G.j["hipL"], :2] - X[:, G.j["hipR"], :2]
    y = np.unwrap(np.arctan2(h[:, 1], h[:, 0]))
    ok = hips_level(X, G)
    if ok.any() and not ok.all():
        i = np.arange(len(y))
        y = np.interp(i, i[ok], np.unwrap(y[ok]))
    return y


def vel(xy, w=1):
    v = np.zeros((len(xy), 2))
    v[w:-w] = (xy[2 * w :] - xy[: -2 * w]) * HZ / (2 * w)
    v[:w] = v[w]
    v[-w:] = v[-w - 1]
    return v


@bug("man_skips", "Man jumps to another spot",
     "His hips .6 ft or more further on in one frame than either side of it.", 5, "joins of two stretches of his path; learned movement taking over", "bodies")
def _(G):
    for c, a, b in each_run(G):
        x = G.J[a:b, c, 0]
        s = np.zeros(b - a)
        s[1:] = np.linalg.norm(np.diff(x, axis=0), axis=1)
        for p, e, q in spells(s > 0.58, s, 1):
            yield a + q, [c], f"{s[q]:.1f} ft in a frame, {G.act(c, a + q)}", s[q]


@bug("jolt", "Changes pace in no time",
     "His pace or way changes by 11 ft/s or more in .13 s, on his feet.", 3, "motion joins; who pushes him", "bodies")
def _(G):
    for c, a, b in each_run(G):
        v = vel(G.J[a:b, c, 0, :2].astype(float))
        dv = np.zeros(b - a)
        dv[4:-4] = np.linalg.norm(v[8:] - v[:-8], axis=1)
        sp = np.linalg.norm(v, axis=1)
        for p, e, q in spells(dv > 11, dv, 1):
            yield a + q, [c], f"{sp[max(q - 4, 0)]:.0f} to {sp[min(q + 4, b - a - 1)]:.0f} ft/s, {G.act(c, a + q)}", dv[q]


@bug("hips_pop", "Hips jerk up or down in one frame", "His hips go .1 ft or more further up or down in one frame than in the one before, on his feet (11 times gravity: legs push off, and give on landing, over a tenth of a second and more).", 2,
     "evaluate.ts: the push into a jump missing under a man who comes out of moving by himself; his knees' give on landing let go in a frame", "bodies")
def _(G):
    for c, a, b in each_run(G):
        z = G.J[a:b, c, 0, 2].astype(float)
        d = np.zeros(b - a)
        d[1:-1] = z[2:] - 2 * z[1:-1] + z[:-2]
        # (Down on the floor, he meets it: that does stop him dead.)
        for p, e, q in spells((np.abs(d) > 0.1) & (z > 1.5), np.abs(d), 1):
            was, now = (z[q] - z[q - 1]) / DT, (z[q + 1] - z[q]) / DT
            how = "goes up off the floor" if now > 4 and was > -2 else "lands with no give" if was < -4 and d[q] > 0 else "jerks"
            yield a + q, [c], f"{how}, {was:.0f} to {now:.0f} ft/s, {G.act(c, a + q)}", abs(d[q]) * 10


@bug("falls_too_fast", "Goes down faster than anybody falls", "His head comes down at over 20 ft/s (let go from standing it meets the floor at 19).", 3, "moves/falls.ts: how long he is given for the way down; balance.ts", "bodies")
def _(G):
    for c, a, b in each_run(G):
        z = G.J[a:b, c, G.j["head"], 2].astype(float)
        v = np.zeros(b - a)
        v[3:-3] = (z[:-6] - z[6:]) / (6 * DT)
        for p, e, q in spells(v > 20, v, 1, 30):
            yield a + q, [c], f"{v[q]:.0f} ft/s, {G.act(c, a + q)}", v[q] / 20


@bug("too_fast_man", "Runs faster than any man can", "He covers the floor at over 32 ft/s for .3 s (the quickest in the NBA touch 30).", 5,
     "his planned way jumps and the smoothing spreads the jump out: motion joins, learned movement handed back", "bodies")
def _(G):
    for c, a, b in each_run(G):
        x = G.J[a:b, c, 0, :2].astype(float)
        sp = np.zeros(b - a)
        sp[9:-9] = np.linalg.norm(x[18:] - x[:-18], axis=1) / (18 * DT)
        for p, e, q in spells(sp > 32, sp, 1):
            yield a + q, [c], f"{sp[q]:.0f} ft/s, {G.act(c, a + q)}", sp[q] / 32


@bug("snap_arm", "Arm snaps in one frame", "A hand or elbow goes .45 ft or more further in one frame than in those round it, off his own hips.", 2,
     "evaluate.ts where one act hands over to the next; handsOff.ts", "bodies")
def _(G):
    yield from _snaps(G, ["elbowL", "elbowR", "wristL", "wristR"], 0.45)


@bug("snap_leg", "Leg snaps in one frame", "A knee or foot goes .35 ft or more further in one frame than in those round it, off his own hips.", 2,
     "legsOnClock, feet planned or learned taking over", "bodies")
def _(G):
    yield from _snaps(G, ["kneeL", "kneeR", "ankleL", "ankleR"], 0.35)


@bug("snap_trunk", "Body snaps in one frame", "His chest or head goes .12 ft or more further in one frame than in those round it, off his own hips.", 3,
     "leans put on and taken off whole: evaluate.ts", "bodies")
def _(G):
    yield from _snaps(G, ["chest", "head"], 0.12)


def _snaps(G, names, bar):
    js = [G.j[k] for k in names]
    for c, a, b in each_run(G):
        X = G.J[a:b, c].astype(float)
        h = hips_yaw(X, G)
        R = X - X[:, [0]]
        cs, sn = np.cos(h)[:, None], np.sin(h)[:, None]
        Q = np.stack([R[..., 0] * cs + R[..., 1] * sn, -R[..., 0] * sn + R[..., 1] * cs, R[..., 2]], -1)
        d = np.zeros((b - a, len(js)))
        d[1:] = np.linalg.norm(np.diff(Q[:, js], axis=0), axis=-1)
        z = d.max(1)
        ref = np.zeros(b - a)
        ref[2:-2] = np.maximum(z[:-4], z[4:])
        ex = z - ref
        ex[:3] = ex[-3:] = 0
        over = ~hips_level(X, G)
        ex[np.convolve(over, np.ones(9), "same") > 0] = 0
        for p, e, q in spells(ex > bar, ex, 1):
            yield a + q, [c], f"{names[int(d[q].argmax())]} {z[q]:.1f} ft in a frame, {G.act(c, a + max(q - 1, 0))} > {G.act(c, a + min(q + 1, b - a - 1))}", ex[q]


def both_turn(G, c, a, b):
    """Which way his hips and his shoulders face, degrees: he has turned as far
    as both have (one without the other is a twist, or the film's reader)."""
    out = []
    for l, r in (("hipL", "hipR"), ("shoulderL", "shoulderR")):
        h = (G.J[a:b, c, G.j[l], :2] - G.J[a:b, c, G.j[r], :2]).astype(float)
        out.append(np.degrees(np.unwrap(np.arctan2(h[:, 1], h[:, 0]))))
    return out


@bug("spins_round", "Whips round on the spot", "He turns, hips and shoulders, 150 degrees or more in .2 s on his feet (nobody does on film).", 3, "facing.ts, yawEased; learned movement's own turn", "bodies")
def _(G):
    for c, a, b in each_run(G):
        w = 12
        x, y = (h[w:] - h[:-w] for h in both_turn(G, c, a, b))
        t = np.zeros(b - a)
        t[6:-6] = np.where(x * y > 0, np.minimum(np.abs(x), np.abs(y)), 0)
        for p, e, q in spells((t > 150) & (G.low[a:b, c] < 0.5), t, 1):
            yield a + q, [c], f"{t[q]:.0f} degrees, {G.act(c, a + q)}", t[q] / 150


def _back(h, w=24):
    """How far he turned off one way and back again, inside .8 s round each
    frame: to the left over nought, to the right under it."""
    W = np.lib.stride_tricks.sliding_window_view(np.pad(h, w, mode="edge"), 2 * w + 1)
    A, B = W[:, :w], W[:, w + 1 :]
    up = np.minimum(h - A.min(1), h - B.min(1))
    dn = np.minimum(A.max(1) - h, B.max(1) - h)
    return np.where(up > dn, up, -dn)


@bug("turns_and_back", "Turns one way, then straight back", "He turns, hips and shoulders, 70 degrees or more one way and as much back inside .8 s (real men do too: only beyond them it counts).", 3, "facing.ts: what he looks at changes and changes back", "bodies")
def _(G):
    for c, a, b in each_run(G, 60):
        x, y = (_back(h) for h in both_turn(G, c, a, b))
        m = np.where(x * y > 0, np.minimum(np.abs(x), np.abs(y)), 0)
        for p, e, q in spells(m > 70, m, 1, 20):
            yield a + q, [c], f"{m[q]:.0f} degrees and back, {G.act(c, a + q)}", m[q] / 70


@bug("feet_slide", "Planted foot slides", "A foot stood on goes .6 ft or more across the floor: from where it came to rest on, or down for .25 s and more without ever coming to rest (one swinging low over the floor is not stood on).", 2, "footsteps.ts, mover feet; hips carried off the feet", "bodies")
def _(G):
    for c, a, b in each_run(G):
        for f, q in (("ankleL", "toeL"), ("ankleR", "toeR")):
            F, T = G.J[a:b, c, G.j[f]], G.J[a:b, c, G.j[q]]
            dn = (T[:, 2] < G.toe_up[c] - 0.012) & (F[:, 2] < G.ankle_up[c] + 0.185)
            mv = np.zeros(b - a)
            mv[1:] = np.minimum(
                np.linalg.norm(np.diff(F[:, :2], axis=0), axis=1), np.linalg.norm(np.diff(T[:, :2], axis=0), axis=1)
            )
            for s, e in runs(dn):
                if e - s < 3:
                    continue
                rest = np.flatnonzero(mv[s + 1 : e] < 0.03)
                if len(rest) > 2:
                    far = float(mv[s + 1 + rest[0] : s + 2 + rest[-1]].sum())
                elif (e - s) * DT >= 0.25:
                    far = float(mv[s + 1 : e].sum())
                else:
                    continue
                if far > 0.6:
                    yield a + s, [c], f"{far:.1f} ft in {(e - s) * DT:.2f} s, {G.act(c, a + s)}", far


@bug("not_drawn", "A man vanishes", "On the floor, and his place or a joint of his is no number: nothing of him is drawn.", 5, "whatever gave him no place or no way to face: evaluate.ts", "bodies")
def _(G):
    gone = G.on & np.isnan(G.J).any((-1, -2))
    for c in range(len(G.pids)):
        for a, e, q in spells(gone[:, c], np.ones(G.n), 1):
            yield q, [c], f"{(e - a) * DT:.2f} s, {G.act(c, a)}", e - a


@bug("glides", "Glides along with his feet off the floor", "Moving at 4 ft/s or more, neither foot down for .3 s, and not in a jump.", 3, "the lesson and men.ts (learned steps)", "bodies")
def _(G):
    air = np.zeros((G.n, len(G.pids)), bool)
    for j in jumps(G):
        air[max(0, j["a"] - 6) : j["b"] + 6, j["c"]] = True
    for c, a, b in each_run(G):
        sp = np.linalg.norm(vel(G.J[a:b, c, 0, :2].astype(float), 3), axis=1)
        # (A runner is up on the ball of his foot at .11, in the film too.)
        # (A man diving or slid along the floor is no glide.)
        down = np.array([G.act(c, f) == "offFeet" for f in range(a, b)])
        m = (G.low[a:b, c] > 0.16) & (sp > 4) & ~air[a:b, c] & ~down
        for p, e, q in spells(m, G.low[a:b, c], 18, 1):
            yield a + q, [c], f"{(e - p) * DT:.2f} s at {sp[q]:.0f} ft/s, {G.act(c, a + q)}", e - p


@bug("backward_sprint", "Runs backward or sideways at a sprint", "Over 13 ft/s for .25 s with his hips facing more than 75 degrees off the way he goes.", 3, "facing.ts; learned movement's hips", "bodies")
def _(G):
    for c, a, b in each_run(G):
        X = G.J[a:b, c].astype(float)
        v = vel(X[:, 0, :2], 4)
        sp = np.linalg.norm(v, axis=1)
        hl = X[:, G.j["hipL"], :2] - X[:, G.j["hipR"], :2]
        fw = np.stack([-hl[:, 1], hl[:, 0]], 1)
        fw /= np.linalg.norm(fw, axis=1, keepdims=True) + 1e-9
        cs = (v * fw).sum(1) / (sp + 1e-9)
        for p, e, q in spells((sp > 13) & (cs < 0.25) & (G.low[a:b, c] < 0.6), sp, 15):
            yield a + q, [c], f"{sp[q]:.0f} ft/s, {np.degrees(np.arccos(np.clip(cs[q], -1, 1))):.0f} degrees off, {G.act(c, a + q)}", sp[q]


@bug("steps_in_place", "Steps in place", "Four or more steps in 1.2 s without getting anywhere.", 2, "walk/jog picture under a man who is stood", "bodies")
def _(G):
    for c, a, b in each_run(G, 90):
        z = G.J[a:b, c][:, [G.j["ankleL"], G.j["ankleR"]], 2]
        xy = G.J[a:b, c, 0, :2]
        lifts = np.zeros(b - a)
        for k in (0, 1):
            for s, e in runs(z[:, k] > G.ankle_up[c] + 0.285):
                lifts[s] += 1
        cs = np.cumsum(lifts)
        w = 72
        if b - a <= w + 1:
            continue
        L = cs[w:] - cs[:-w]
        W = np.lib.stride_tricks.sliding_window_view(xy, w + 1, axis=0)[:, :, ::6]
        ext = np.ptp(W, axis=2).max(1)
        k = min(len(L), len(ext))
        m = (ext[:k] < 1.2) & (L[:k] >= 4)
        for p, e, q in spells(m, L[:k], 1, 60):
            yield a + q, [c], f"{int(L[q])} steps, {G.act(c, a + q)}", L[q]


@bug("mannequin", "Frozen like a statue", "No joint moving (under .1 ft/s off his hips) for 1.5 s, in play.", 3, "idle life on a held pose", "bodies")
def _(G):
    for c, a, b in each_run(G, 90):
        X = G.J[a:b, c].astype(float)
        R = X - X[:, [0]]
        w = 6
        s = np.zeros(b - a)
        s[w:] = np.linalg.norm(R[w:] - R[:-w], axis=-1).max(1) / (w * DT) + np.linalg.norm(X[w:, 0] - X[:-w, 0], axis=-1) / (w * DT)
        m = (s < 0.12) & G.live[a:b]
        for p, e, q in spells(m, -s, 90, 2):
            yield a + p, [c], f"{(e - p) * DT:.1f} s, {G.act(c, a + p)}", e - p


@bug("bodies_in_bodies", "Two men inside each other", "Two men's trunks (.62 ft), or heads (.6 ft) nearer than they can be, for .05 s or more.", 4, "solid.ts, leanApart.ts, apart.ts", "contact")
def _(G):
    P = len(G.pids)
    for i in range(P):
        for k in range(i + 1, P):
            near = np.linalg.norm(G.xy[:, i] - G.xy[:, k], axis=1) < 3.5
            if near.sum() < 3:
                continue
            f = np.nonzero(near)[0]
            d = np.full(G.n, 9.0)
            hd = np.full(G.n, 9.0)
            d[f] = seg_seg(G.J[f, i, 0], G.J[f, i, 1], G.J[f, k, 0], G.J[f, k, 1])
            hd[f] = np.linalg.norm(G.J[f, i, G.j["head"]] - G.J[f, k, G.j["head"]], axis=1)
            x = np.maximum(0.62 - d, 0.6 - hd)
            for a, e, q in spells(x > 0, x, 3):
                yield q, [i, k], f"{'trunks' if 0.62 - d[q] > 0.6 - hd[q] else 'heads'} {min(d[q], hd[q]):.2f} ft apart, {(e - a) * DT:.2f} s", x[q]


@bug("arm_in_man", "Arm through another man's body", "A forearm within .3 ft of the middle of another man's trunk for .05 s or more.", 3, "handsOff.ts, armsApart.ts", "contact")
def _(G):
    P = len(G.pids)
    for i in range(P):
        for k in range(P):
            if i == k:
                continue
            near = np.linalg.norm(G.xy[:, i] - G.xy[:, k], axis=1) < 4
            if near.sum() < 3:
                continue
            f = np.nonzero(near)[0]
            d = np.full(G.n, 9.0)
            for e_, w_ in (("elbowL", "wristL"), ("elbowR", "wristR")):
                d[f] = np.fmin(d[f], seg_seg(G.J[f, i, G.j[e_]], G.J[f, i, G.j[w_]], G.J[f, k, 0], G.J[f, k, 1]))
            for a, e, q in spells(d < 0.3, -d, 3):
                yield q, [i, k], f"{d[q]:.2f} ft from his spine, {(e - a) * DT:.2f} s, {G.act(i, q)}", 0.3 - d[q]


@bug("leg_in_leg", "Leg through another man's leg", "Two men's shins within .13 ft for .05 s or more.", 2, "legsApart.ts, roundOthers.ts; where they are sent", "contact")
def _(G):
    P = len(G.pids)
    L = [("kneeL", "ankleL"), ("kneeR", "ankleR")]
    for i in range(P):
        for k in range(i + 1, P):
            near = np.linalg.norm(G.xy[:, i] - G.xy[:, k], axis=1) < 4
            if near.sum() < 3:
                continue
            f = np.nonzero(near)[0]
            d = np.full(G.n, 9.0)
            for a1, b1 in L:
                for a2, b2 in L:
                    d[f] = np.fmin(d[f], seg_seg(G.J[f, i, G.j[a1]], G.J[f, i, G.j[b1]], G.J[f, k, G.j[a2]], G.J[f, k, G.j[b2]]))
            for a, e, q in spells(d < 0.13, -d, 3):
                yield q, [i, k], f"{(e - a) * DT:.2f} s", 0.13 - d[q]


@bug("legs_cross", "His own legs through each other", "His shins within .12 ft of each other for .05 s or more.", 2, "mover lesson; legsApart.ts", "bodies")
def _(G):
    for c, a, b in each_run(G):
        X = G.J[a:b, c]
        d = seg_seg(X[:, G.j["kneeL"]], X[:, G.j["ankleL"]], X[:, G.j["kneeR"]], X[:, G.j["ankleR"]])
        for p, e, q in spells(d < 0.12, -d, 3):
            yield a + q, [c], f"{(e - p) * DT:.2f} s, {G.act(c, a + q)}", 0.12 - d[q]


def _ang(a, b, c):
    u, v = a - b, c - b
    return np.degrees(np.arccos(np.clip((u * v).sum(-1) / (np.linalg.norm(u, axis=-1) * np.linalg.norm(v, axis=-1) + 1e-9), -1, 1)))


@bug("bent_wrong", "A joint bent the way it can't", "A knee bent backward, hips and shoulders twisted 70 degrees apart, or a trunk over 62 degrees with him on his feet.", 3, "poses.ts withinJoints", "bodies")
def _(G):
    for c, a, b in each_run(G):
        X = G.J[a:b, c].astype(float)
        hl = X[:, G.j["hipL"]] - X[:, G.j["hipR"]]
        fw = np.stack([-hl[:, 1], hl[:, 0], 0 * hl[:, 0]], 1)
        fw /= np.linalg.norm(fw, axis=1, keepdims=True) + 1e-9
        for S in "LR":
            h, k, f = X[:, G.j["hip" + S]], X[:, G.j["knee" + S]], X[:, G.j["ankle" + S]]
            ka = _ang(h, k, f)
            d = k - (h + f) / 2
            cs = (d * fw).sum(1) / (np.linalg.norm(d, axis=1) + 1e-9)
            # (Lying down, one leg over the other, "in front" is not along the floor.)
            for p, e, q in spells((ka < 145) & (cs < -0.35) & (X[:, 0, 2] > 1.5), -cs, 5):
                yield a + q, [c], f"knee bent {180 - ka[q]:.0f} degrees back, {G.act(c, a + q)}", 180 - ka[q]
        up = X[:, 1] - X[:, 0]
        lean = np.degrees(np.arctan2(np.hypot(up[:, 0], up[:, 1]), up[:, 2]))
        sv = X[:, G.j["shoulderL"]] - X[:, G.j["shoulderR"]]
        tw = np.degrees(np.arctan2(sv[:, 1], sv[:, 0]) - np.arctan2(hl[:, 1], hl[:, 0]))
        tw = np.abs((tw + 180) % 360 - 180)
        for p, e, q in spells((tw > 70) & (lean < 45), tw, 6):
            yield a + q, [c], f"twisted {tw[q]:.0f} degrees, {G.act(c, a + q)}", tw[q]
        # (Hands on his knees in a stop is a real man's.)
        # (So is going down onto his hands, or coming up off them.)
        ok = (G.J[a:b, c, 0, 2] > 2.0) & (G.low[a:b, c] < 0.3) & G.live[a:b]
        for p, e, q in spells(G.J[a:b, c, 0, 2] < 1.5, np.ones(b - a), 1):
            ok[max(0, p - 60) : e + 60] = False
        ok &= np.array([G.act(c, f) != "offFeet" for f in range(a, b)])
        for p, e, q in spells((lean > 62) & ok, lean, 8):
            yield a + q, [c], f"bent over {lean[q]:.0f} degrees, {G.act(c, a + q)}", lean[q]


@bug("in_unison", "Two men move as one", "Two mates within 16 ft of each other go through the same movement, limb for limb (within .13 ft), for 1.5 s and more.", 3,
     "the same clip or the same die for two men: seeds by man", "bodies")
def _(G):
    P = len(G.pids)
    step = 4
    f = np.arange(0, G.n, step)
    Q = np.full((len(f), P, len(G.M["joints"]), 3), np.nan)
    for c in range(P):
        X = G.J[f, c].astype(float)
        h = X[:, G.j["hipL"], :2] - X[:, G.j["hipR"], :2]
        y = np.arctan2(h[:, 1], h[:, 0])
        R = X - X[:, [0]]
        cs, sn = np.cos(y)[:, None], np.sin(y)[:, None]
        Q[:, c] = np.stack([R[..., 0] * cs + R[..., 1] * sn, -R[..., 0] * sn + R[..., 1] * cs, R[..., 2]], -1)
    mv = np.zeros((len(f), P))
    mv[2:] = np.linalg.norm(Q[2:] - Q[:-2], axis=-1).mean(-1) / (2 * step * DT)
    for i in range(P):
        for k in range(i + 1, P):
            if G.team[i] != G.team[k]:
                continue
            d = np.linalg.norm(Q[:, i] - Q[:, k], axis=-1).mean(-1)
            near = np.linalg.norm(G.xy[f, i] - G.xy[f, k], axis=1) < 16
            m = (d < 0.13) & near & (mv[:, i] > 0.7) & (mv[:, k] > 0.7)
            for a, e in runs(m):
                if (e - a) * step * DT >= 1.0:
                    yield int(f[a]), [i, k], f"{(e - a) * step * DT:.1f} s, {G.act(i, f[a])}", e - a


@bug("arms_up_idle", "Arms up for nothing", "Both hands over his head for 1 s in live play with the ball 18 ft or more away.", 3, "the act given him: ready/help hands", "sense")
def _(G):
    hz = G.J[:, :, G.j["head"], 2]
    up = (G.tip_hands[..., 2].min(-1) > hz + 0.3) & (G.to_ball > 18) & G.live[:, None]
    for c in range(len(G.pids)):
        for a, e, q in spells(up[:, c], G.to_ball[:, c], 60):
            yield a, [c], f"{(e - a) * DT:.1f} s, ball {G.to_ball[a, c]:.0f} ft off, {G.act(c, a)}", e - a


@bug("back_to_ball", "Stands with his back to the play", "On defense or off the ball, stood (under 3 ft/s) with his hips and head over 130 degrees off the ball for 1.5 s, in play within 40 ft of it.", 3, "facing.ts", "sense")
def _(G):
    for c, a, b in each_run(G, 90):
        X = G.J[a:b, c].astype(float)
        sp = np.linalg.norm(vel(X[:, 0, :2], 4), axis=1)
        hl = X[:, G.j["hipL"], :2] - X[:, G.j["hipR"], :2]
        fw = np.stack([-hl[:, 1], hl[:, 0]], 1)
        fw /= np.linalg.norm(fw, axis=1, keepdims=True) + 1e-9
        to = G.ball[a:b, :2] - X[:, 0, :2]
        d = np.linalg.norm(to, axis=1)
        cs = (to * fw).sum(1) / (d + 1e-9)
        m = (cs < np.cos(np.radians(130))) & (sp < 3) & (d > 5) & (d < 40) & G.live[a:b] & (G.holder[a:b] != c)
        for p, e, q in spells(m, -cs, 90, 6):
            yield a + p, [c], f"{(e - p) * DT:.1f} s, {np.degrees(np.arccos(np.clip(cs[q], -1, 1))):.0f} degrees off, ball {d[q]:.0f} ft, {G.act(c, a + q)}", e - p


# ------------------------------------------------------------------ whistles, calls, the clock


@bug("whistle_no_contact", "Foul called with nobody touched", "A foul is whistled and in the 1.2 s before it no hand, arm or trunk of the man who did it came within .6 ft of the man it was on.", 4, "the foul's own act (hack, bump): director.ts fouls", "whistles")
def _(G):
    for x in G.fx:
        if x["kind"] != "whistle" or x.get("call") not in ("foul", "shootingFoul", "andOne", "offensive") or x.get("pid") not in G.col:
            continue
        if not G.here(x["t"], 0.05):
            continue
        c = G.col[x["pid"]]
        e = G.f(x["t"]) + 1
        a = max(0, e - 72)
        best = 9.0
        who = None
        for k in range(len(G.pids)):
            if G.team[k] == G.team[c] or (x.get("on") in G.col and G.col[x["on"]] != k):
                continue
            o = G.J[a:e, k]
            m = G.J[a:e, c]
            trunk = (o[:, 0], o[:, 1])
            d = np.nanmin(
                [
                    np.nanmin(seg_seg(m[:, 0], m[:, 1], *trunk)) - 1.1,
                    *(
                        np.nanmin(seg_seg(m[:, G.j["elbow" + S]], m[:, G.j["hand" + S]], *q)) - r
                        for S in "LR"
                        for q, r in (
                            (trunk, 0.7),
                            ((o[:, G.j["elbowL"]], o[:, G.j["wristL"]]), 0.3),
                            ((o[:, G.j["elbowR"]], o[:, G.j["wristR"]]), 0.3),
                            ((o[:, G.j["shoulderL"]], o[:, G.j["elbowL"]]), 0.35),
                            ((o[:, G.j["shoulderR"]], o[:, G.j["elbowR"]]), 0.35),
                        )
                    ),
                ]
            )
            if d < best:
                best, who = float(d), k
        if best > 0.6:
            yield G.f(x["t"]), [c] + ([who] if who is not None else []), f"{x['call']}, {best:.1f} ft of air", best


@bug("whistle_early", "Whistle before the ball is out", "Out of bounds is called with the ball still loose inside the lines, and it goes over one in the second after that, more than .05 s later.", 3, "floorRoll.ts hopsWhen; director.ts knockOut, lastTouch.ts", "whistles")
def _(G):
    for x in G.fx:
        if x["kind"] != "whistle" or x.get("call") != "out" or not G.here(x["t"], 0.05):
            continue
        f = G.f(x["t"])
        if G.holder[f] >= 0:
            continue
        b = G.ball[f : f + 60]
        over = np.maximum.reduce([-b[:, 0], b[:, 0] - 94, -b[:, 1], b[:, 1] - 50]) > 0
        late = int(np.argmax(over)) / 60
        if over.any() and late > 0.05:
            yield f, [], f"{late:.2f} s too soon", late * 3


@bug("block_no_hand", "Shot blocked by nobody's hand", "A block with the blocker's hands .8 ft or more from the ball all through it.", 4, "blocks.ts", "whistles")
def _(G):
    for x in G.fx:
        if x["kind"] != "block" or x.get("pid") not in G.col or not G.here(x["t"], 0.05):
            continue
        c = G.col[x["pid"]]
        f = G.f(x["t"])
        d = float(np.nanmin(G.hand_ball[max(0, f - 5) : f + 6, c]))
        if d > 0.8:
            yield f, [c], f"{d:.1f} ft off", d


@bug("dead_stop", "Everybody stops dead at the whistle", "Men going 8 ft/s or more as the whistle goes, stood (under 2 ft/s) .35 s later.", 3, "calmStops; letUp.ts", "whistles")
def _(G):
    for x in G.fx:
        if x["kind"] != "whistle" or not G.here(x["t"], 0.05):
            continue
        f = G.f(x["t"])
        g = f + 21
        if g + 4 >= G.n or not G.cont[f - 3 : g + 4].all() or f < 5:
            continue
        v0 = np.linalg.norm(G.xy[f + 2] - G.xy[f - 2], axis=1) * HZ / 4
        v1 = np.linalg.norm(G.xy[g + 2] - G.xy[g - 2], axis=1) * HZ / 4
        for c in np.nonzero((v0 > 8) & (v1 < 2))[0]:
            yield f, [int(c)], f"{v0[c]:.0f} to {v1[c]:.0f} ft/s, {x.get('call')}"


@bug("clock_runs_wrong", "Game clock runs fast or slow", "Over a second of play the clock takes off under .75 or over 1.3 s - or creeps while a man dribbles or drives.", 2, "clock.ts buildClocks; beats too near each other", "pace")
def _(G):
    w = 60
    d = np.zeros(G.n)
    d[w:] = G.clock[:-w] - G.clock[w:]
    same = np.zeros(G.n, bool)
    same[w:] = G.run[w:] == G.run[:-w]
    # (Going at all the whole second long: a clock that stands is stopped.)
    step = np.zeros(G.n, bool)
    step[6:] = G.clock[:-6] - G.clock[6:] > 0.004
    cs = np.cumsum(step)
    lv = np.zeros(G.n, bool)
    lv[w:] = cs[w:] - cs[:-w] >= w
    m = same & lv & ((d > 1.3) | (d < 0.75)) & (d < 5)
    sev = np.abs(np.log(np.clip(d, 0.02, 5)))
    for a, e, q in spells(m, sev, 6, 60):
        yield q, [], f"{d[q]:.2f} s a second, for {(e - a) * DT + 1:.1f} s", sev[q]


REF_BAD = dict(travel=3, doubleDribble=4, backcourt=4, outOfBounds=3, threeSeconds=2, defensiveThree=1, goaltending=3, horn=4, shotClock=3, ownPass=3, throwInTime=2, throwInSpot=2, laneEarly=2, laneBehind=2, fiveMen=5)
REF_UNSEEN = dict(threeSeconds=0.5, defensiveThree=1, outOfBounds=0.35, offTheFloor=0.35, throwInLine=0.35, goaltending=0.4, shotClock=0.15)


@bug("rule_broken", "Breaks a rule the referee lets go", "What referee.ts would call and the game does not: lines, the lane, counts (travels: see walks_with_ball, by the feet as they are drawn).", 3, "rules.ts and the engine that chose it", "whistles")
def _(G):
    for x in G.M["calls"]:
        # (referee.ts looks at the planned feet; a learned man's are his own.)
        if x["rule"] == "travel" or x["by"] <= REF_UNSEEN.get(x["rule"], 0):
            continue
        t = G.ms(x["t"])
        if G.here(t, 0.3):
            c = G.col.get(x.get("pid"))
            yield G.f(t), [c] if c is not None else [], f"{x['rule']} by {x['by']:.1f} {x.get('say') or ''}", x["by"]


def in_hands(G):
    """Every stretch of one man with the ball in his hands, no bounce in it:
    (man, first frame, last frame, straight off his dribble)."""
    if hasattr(G, "_in_hands"):
        return G._in_hands
    out = []
    for c in range(len(G.pids)):
        for a, e in runs((G.holder == c) & G.on[:, c]):
            low = np.nonzero(G.ball[a:e, 2] < 0.9)[0].tolist()
            for s, t in zip([0] + low, low + [e - a]):
                if t - s < 12:
                    continue
                near = G.hand_ball[a + s : a + t, c] < 0.75
                for p, q in joined(runs(near), 8):
                    if q - p >= 6 and G.cont[a + s + p + 1 : a + s + q].all():
                        out.append((c, a + s + p, a + s + q, s > 0))
    G._in_hands = out
    return out


def landings(G, c, a, b):
    """Frames each foot comes down, as drawn."""
    out = []
    for k in (0, 1):
        up, L = False, []
        for i, z in enumerate(G.foot_z[max(0, a - 3) : b, c, k]):
            if z > 0.3:
                up = True
            elif z < 0.16 and up:
                up = False
                L.append(max(0, a - 3) + i)
        out.append(L)
    return out


MADE = re.compile(r"^(fg|tp|ft)(?!a)")


def out_of_net(G, c, a):
    """The man who takes it out of the net to throw it in, the clock running on: he
    may walk with it."""
    made = [b["at"] for b in G.beats if MADE.match(b["type"]) and b["at"] <= G.t[a]]
    first = made and next((p for p in G.pieces if p["k"] == "hold" and p["t0"] > made[-1] + 0.05), None)
    return bool(first) and first["pid"] == G.pids[c] and abs(first["t0"] - G.t[a]) < 0.5


@bug("walks_with_ball", "Runs with the ball in his hands",
     "With the ball in his hands and no bounce, both his feet come down twice or more (the gather's step and two more are three in all).", 3,
     "the gather: how long he is given it before the finish or the next dribble (drives, plays.ts), and the learned man's quicker steps", "whistles")
def _(G):
    for c, a, b, off in in_hands(G):
        if not G.live[a:b].mean() > 0.5 or out_of_net(G, c, a):
            continue
        L, R = landings(G, c, a, b)
        if min(len(L), len(R)) < 2:
            continue
        far = float(np.linalg.norm(G.xy[b - 1, c] - G.xy[a, c]))
        if far < 2:
            continue
        yield sorted(L + R)[3], [c], f"{len(L) + len(R)} steps, {far:.0f} ft in {(b - a) * DT:.1f} s{' off his dribble' if off else ''}, {G.act(c, b - 1)}", len(L) + len(R)
