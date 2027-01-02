# MORE DETECTORS (as in detect.py), of what is round the play: the officials, the
# broadcast's camera, free throws and throw-ins, and whether what is seen is what
# the play-by-play says.
import numpy as np

from detect import bug, smooth, spells
from part import DT, HOOPS

REFS = "officials.ts, officialsPlan.ts"
CAMERA = "tvCamera.ts tvShot, camera.ts operate"
# The score bug, shares of a wide picture (tvCamera.ts callers).
BUG_BOX = (0.27, 0.73, 0.88)
# And of a phone's, 390px wide (record.ts).
PHONE_BUG_BOX = (0.165, 0.835, 0.88)


# ------------------------------------------------------------- the officials


AIR = ("fly", "bounce", "path")


@bug("man_through_ref", "Man runs through a referee", "A man's trunk within .8 ft of an official's for .05 s or more, one of them on the move.", 3, REFS, "officials")
def _(G):
    if G.refs is None:
        return
    for k in range(3):
        d = np.linalg.norm(G.xy - G.refs[:, None, k], axis=-1)
        d[~G.on] = np.nan
        for c in range(len(G.pids)):
            x = np.nan_to_num(d[:, c], nan=9)
            for a, b, q in spells(x < 0.8, 1 - x, 3, 30):
                yield q, [c], f"{x[q]:.1f} ft from official {k + 1}", 1 + 0.8 - x[q]


@bug("ref_skips", "Referee jumps or slides", "An official over 21 ft/s, or .8 ft further on in one frame than either side of it.", 2, REFS, "officials")
def _(G):
    if G.refs is None:
        return
    for k in range(3):
        p = G.refs[:, k]
        v = np.zeros(G.n)
        v[1:] = np.linalg.norm(np.diff(p, axis=0), axis=1)
        v[~G.cont] = 0
        side = np.maximum(np.concatenate([[0], v[:-1]]), np.concatenate([v[1:], [0]]))
        for f in np.nonzero(v - side > 0.8)[0]:
            if G.cont[min(f + 1, G.n - 1)]:
                yield int(f), [], f"official {k + 1} goes {v[f]:.1f} ft in a frame", v[f]
        pace = smooth(v[:, None], 12)[:, 0] / DT
        for a, b, q in spells((pace > 21) & (v - side < 0.8), pace, 15, 30):
            yield q, [], f"official {k + 1} at {pace[q]:.0f} ft/s", pace[q] / 21


@bug("ref_in_the_way", "Referee stands in the play", "An official stood inside the lines and within 18 ft of the rim the ball is at, for 1 s or more.", 2, REFS, "officials")
def _(G):
    if G.refs is None:
        return
    hoop = np.where(G.ball[:, 0] < 47, 5.25, 88.75)
    for k in range(3):
        p = G.refs[:, k]
        inside = np.minimum(np.minimum(p[:, 0], 94 - p[:, 0]), np.minimum(p[:, 1], 50 - p[:, 1]))
        d = np.hypot(p[:, 0] - hoop, p[:, 1] - 25)
        pace = np.zeros(G.n)
        pace[30:] = np.linalg.norm(p[30:] - p[:-30], axis=1) * 2
        m = G.live & (inside > 1) & (d < 18) & (np.abs(G.ball[:, 0] - hoop) < 32) & (pace < 5)
        for a, b, q in spells(m, 18 - d, 60, 20):
            yield q, [], f"official {k + 1}, {d[q]:.0f} ft from the rim for {(b - a) * DT:.1f} s", 1


@bug("refs_far", "No referee near the play", "In live play no official within 34 ft of the ball for 1.5 s or more.", 2, REFS, "officials")
def _(G):
    if G.refs is None:
        return
    d = np.linalg.norm(G.refs - G.ball[:, None, :2], axis=-1).min(1)
    for a, b, q in spells(G.live & (d > 34), d, 90, 20):
        yield q, [], f"the nearest {d[q]:.0f} ft off for {(b - a) * DT:.1f} s", d[q] / 34


# ---------------------------------------------------------------- the camera


def ball_lost(G, uv):
    if uv is None:
        return
    u, v = uv.T
    off = np.maximum(np.maximum(-u, u - 1), np.maximum(-v, v - 1))
    # (From a second before the clock goes to three after it stops.)
    near = np.convolve(G.live, np.ones(240), mode="same") > 0
    for a, b, q in spells((off > 0) & near, off, 12, 20):
        yield q, [], f"{off[q] * 100:.0f}% of the picture outside it for {(b - a) * DT:.1f} s", 1 + 5 * off[q]


def ball_behind(G, uv, box):
    if uv is None:
        return
    u, v = uv.T
    m = G.live & (u > box[0]) & (u < box[1]) & (v > box[2]) & (v < 1)
    for a, b, q in spells(m, v, 15, 20):
        yield q, [], f"for {(b - a) * DT:.1f} s", 1


def men_cut_off(G, man_uv):
    if man_uv is None:
        return
    for c in range(len(G.pids)):
        u, v = man_uv[:, c].T
        off = np.maximum(np.maximum(-u, u - 1), np.maximum(-v, v - 1))
        m = G.live & (np.nan_to_num(off, nan=-1) > 0) & (np.nan_to_num(G.to_ball[:, c], nan=99) < 14)
        for a, b, q in spells(m, np.nan_to_num(off, nan=-1), 18, 20):
            yield q, [c], f"{G.act(c, q)}, {(b - a) * DT:.1f} s", 1


@bug("ball_out_of_picture", "Camera loses the ball", "On the broadcast's camera (wide screen) the ball is out of the picture for .2 s or more.", 4, CAMERA, "camera")
def _(G):
    yield from ball_lost(G, G.uv)


@bug("phone_loses_ball", "Camera loses the ball on a phone", "The same in a phone's picture (4:3).", 4, CAMERA, "camera")
def _(G):
    yield from ball_lost(G, G.phone_uv)


@bug("ball_under_score", "Ball behind the score bug", "The ball in play behind the score for .25 s or more.", 2, CAMERA + "; courtFrames.ts dodgeFor (its dodge is not in here)", "camera")
def _(G):
    yield from ball_behind(G, G.uv, BUG_BOX)


@bug("phone_ball_under_score", "Ball behind the score bug on a phone", "The same in a phone's picture (4:3), its score half as big again.", 2, CAMERA + "; courtFrames.ts dodgeFor (its dodge is not in here)", "camera")
def _(G):
    yield from ball_behind(G, G.phone_uv, PHONE_BUG_BOX)


@bug("man_cut_off", "Man in the play cut off by the picture's edge", "A man within 14 ft of the ball in live play with his middle outside the picture for .3 s or more.", 3, CAMERA, "camera")
def _(G):
    yield from men_cut_off(G, G.man_uv)


@bug("phone_cuts_man_off", "Man in the play cut off by a phone picture's edge", "The same in a phone's picture (4:3).", 3, CAMERA, "camera")
def _(G):
    yield from men_cut_off(G, G.phone_man_uv)


@bug("camera_lurches", "Camera lurches", "The ball's place in the picture is thrown about by the camera itself: the picture goes over at more than .7 of its widths a second.", 3, CAMERA, "camera")
def _(G):
    if G.uv is None:
        return
    # How the floor's middle goes across the picture is the camera's own move:
    # taken off two men who hardly move - so, the men's median.
    u = G.man_uv[:, :, 0]
    du = np.full(u.shape, np.nan)
    du[1:] = np.diff(u, axis=0)
    dx = np.full(u.shape, np.nan)
    dx[1:] = np.diff(G.xy[:, :, 0], axis=0) / G.wide[1:, None]
    with np.errstate(all="ignore"):
        pan = np.nan_to_num(np.nanmedian(du - dx, axis=1))
    pan[~G.cont] = 0
    rate = smooth(pan[:, None], 6)[:, 0] / DT
    for a, b, q in spells(np.abs(rate) > 0.7, np.abs(rate), 4, 30):
        yield q, [], f"{abs(rate[q]):.1f} picture widths a second", abs(rate[q])


# ------------------------------------------------------ free throws, throw-ins


def line_shots(G):
    for s in G.shots:
        c = G.col.get(s["pid"])
        if s["ft"] and c is not None and G.here(s["t"]):
            yield s, c, G.f(s["t"])


@bug("ft_off_the_line", "Free throw from the wrong spot", "At the free throw his feet over the line, or 2 ft or more behind it or to its side, as it leaves his hand.", 3, "freeThrows / laneSpot in geometry.ts", "free throws")
def _(G):
    for s, c, f in line_shots(G):
        hoop = HOOPS[int(abs(G.xy[f, c, 0] - HOOPS[0, 0]) > 47)]
        # (Before he comes up on his toes and over.)
        g = max(0, f - 12)
        toes = np.abs(G.J[g, c, [G.j["toeL"], G.j["toeR"]], 0] - hoop[0]).min()
        side = abs(float(G.xy[g, c, 1]) - 25)
        over = 13.75 - float(toes)
        if over > 0.2 or over < -2 or side > 1.5:
            yield f, [c], f"toes {abs(over):.1f} ft {'over' if over > 0 else 'behind'} the line, {side:.1f} ft to the side", 1 + abs(over)


@bug("ft_rushed", "Free throw with no routine, or an endless one", "The ball in his hands at the line under 1.5 s, or over 10, before he shoots.", 2, "free throw beats: director.ts ft", "free throws")
def _(G):
    for s, c, f in line_shots(G):
        a = f - 2
        while a > 0 and G.cont[a] and G.holder[a - 1] == c:
            a -= 1
        if a < 2 or not G.cont[a]:
            continue
        secs = (f - a) * DT
        if secs < 1.5 or secs > 10:
            yield f, [c], f"{secs:.1f} s with the ball", 1


@bug("ft_line_restless", "Men wander during a free throw", "A man over 6 ft/s in the second before a free throw leaves the shooter's hand.", 2, "lane places at a free throw: director.ts", "free throws")
def _(G):
    for s, c, f in line_shots(G):
        a = max(0, f - 60)
        if not G.cont[a + 1 : f + 1].all() or f - a < 30:
            continue
        v = np.linalg.norm(G.xy[f] - G.xy[a], axis=-1) / ((f - a) * DT)
        for k in np.nonzero(np.nan_to_num(v) > 6)[0]:
            if k != c:
                yield f, [int(k)], f"{v[k]:.0f} ft/s, {G.act(int(k), f)}", v[k] / 6


@bug("throw_in_inside", "Throws it in from inside the court", "The pass that starts the clock leaves a man with both feet inside the lines.", 3, "throwIns in director.ts; geometry.ts throwInSpot", "free throws")
def _(G):
    for s in G.pieces:
        if s["k"] != "fly" or not isinstance(s.get("from"), int) or not isinstance(s.get("to"), int) or not G.here(s["t0"]) or not G.here(s["t1"] + 0.5):
            continue
        f, e = G.f(s["t0"]), G.f(s["t1"] + 0.5)
        c, to = G.col.get(s["from"]), G.col.get(s["to"])
        if c is None or to is None or G.team[c] != G.team[to] or G.shot_clock[f] < 0:
            continue
        # Stopped for the second before it, running right after it is caught.
        a = f - 45
        if a < 0 or not G.cont[a + 1 : e + 1].all() or G.live[a + 6 : f - 6].any() or not G.live[e - 12 : e].any():
            continue
        feet = G.J[f, c, [G.j["ankleL"], G.j["ankleR"]], :2]
        inside = np.minimum(np.minimum(feet[:, 0], 94 - feet[:, 0]), np.minimum(feet[:, 1], 50 - feet[:, 1])).min()
        if inside > 0.6:
            yield f, [c], f"{inside:.1f} ft inside, {G.act(c, f)}", 1


# -------------------------------------------- what is seen, and what is said


def reach(G, c, f):
    """How far from the rim his toes were as he last had a foot down before f."""
    a = f
    while a > max(0, f - 60) and G.cont[a] and G.low[a, c] > 0.15:
        a -= 1
    hoop = G.rim_of(G.team[c], f)
    toes = G.J[a, c, [G.j["toeL"], G.j["toeR"]], :2]
    k = G.foot_z[a, c] < 0.3
    toes = toes[k] if k.any() else toes
    d = np.linalg.norm(toes - hoop, axis=1)
    i = int(d.argmin())
    return float(d[i]), toes[i], hoop


def past_arc(G, toe, hoop):
    """Feet behind the three point line (under 0: on it or inside)."""
    arc, side = (22.146, 21.656) if G.M.get("college") else (23.75, 22)
    d = float(np.linalg.norm(toe - hoop)) - arc
    if abs(abs(toe[0] - hoop[0]) + 5.25) < 14:
        return max(d, abs(toe[1] - 25) - side) if abs(toe[1] - 25) > side - 3 else d
    return d


@bug("out_to_wrong_team", "Ball goes out off the team that gets it", "Out of bounds: the last hand the ball was in, or was turned by (within 10 inches of it, nobody of the others' as near), is not of the side the play-by-play has it go out off. (By the line, not the whistle: a coach's challenge has it called wrong at first on purpose.)", 3, "the man sent to knock it out (director.ts missOut) is not the one up at it in the end (boardJumps.ts)", "told")
def _(G):
    for b in G.beats:
        if b["type"] != "outOfBounds" or b.get("t") not in (0, 1):
            continue
        last = None
        for was, p in zip([None] + G.pieces, G.pieces):
            if p["t0"] > b["at"]:
                break
            if p["k"] == "hold":
                last = None
            elif was and p["k"] in AIR and was["k"] in AIR and not isinstance(p.get("from"), int):
                q = int(np.searchsorted(G.t, p["t0"]))
                if not 0 < q < G.n or G.ball[q, 2] < 1:
                    continue
                d = np.where(G.on[q], G.hand_ball[q], 99)
                c = int(d.argmin())
                if d[c] < 0.85 and d[G.team != G.team[c]].min() > d[c] + 0.5:
                    last = c, q
        # (The line has the sides the other way round from the players' list.)
        if last and G.team[last[0]] == b["t"]:
            yield last[1], [last[0]], f"off his hand, out {b['at'] - G.t[last[1]]:.1f} s later, and his team's ball", 1


@bug("ball_turns_alone", "Loose ball turns in the air with nobody at it", "In the air, off the iron, the glass and the floor, the ball's speed changes by 8 ft/s or more with no hand within 1.5 ft, no body within 1.5 ft and no official within 4.", 4, "a touch planned for a man who is drawn elsewhere (director.ts, out of bounds and loose balls)", "near")
def _(G):
    for was, p in zip(G.pieces, G.pieces[1:]):
        if was["k"] not in AIR or p["k"] not in AIR or isinstance(p.get("from"), int):
            continue
        q = int(np.searchsorted(G.t, p["t0"]))
        if not 4 < q < G.n - 5 or not G.cont[q - 3:q + 4].all():
            continue
        x, y, z = G.ball[q]
        if z < 1.5 or (min(x, 94 - x) < 6.2 and abs(y - 25) < 3.6 and z > 9):
            continue
        # (Over four frames gravity alone takes 2 ft/s off it.)
        on, off = (G.ball[q + 3] - G.ball[q + 1]) * 30, (G.ball[q - 1] - G.ball[q - 3]) * 30
        turn = float(np.linalg.norm(on - off + np.array([0, 0, 32.2 * 4 / 60])))
        w = slice(q - 2, q + 3)
        hand = np.where(G.on[w], G.hand_ball[w], 99).min()
        body = np.where(G.on[w], G.to_ball[w], 99).min()
        ref = 99 if G.refs is None else np.linalg.norm(G.refs[q] - G.ball[q, :2], axis=1).min()
        if turn > 8 and min(hand, body) > 1.5 and ref > 4:
            yield q, [], f"{turn:.0f} ft/s, {z:.0f} ft up, nearest hand {hand:.1f} ft", min(1, (hand - 1) / 4)


@bug("shot_not_as_said", "Shot isn't the one the play-by-play says", "A three with a foot on or inside the line, a two from behind it, or a shot \"at the rim\" let go 9 ft or more out.", 3, "shotSpots.ts picks, and how he gets to his spot (director.ts)", "told")
def _(G):
    for s in G.shots:
        c = G.col.get(s["pid"])
        if s["ft"] or c is None or not G.here(s["t"]):
            continue
        f = G.f(s["t"])
        d, toe, hoop = reach(G, c, f)
        out = past_arc(G, toe, hoop)
        k = s["line"]
        if k in ("tp", "missTp") and out < -0.1:
            yield f, [c], f"a three with his foot {-out:.1f} ft inside the line", 1 - out
        elif k in ("fgMidRange", "missMidRange") and out > 0.1:
            yield f, [c], f"a two from {out:.1f} ft behind the line", 1 + out
        elif k in ("fgAtRim", "missAtRim"):
            b = float(np.linalg.norm(G.ball[f, :2] - hoop))
            if b > 9:
                yield f, [c], f"at the rim, let go {b:.0f} ft out", b / 9


@bug("assist_no_pass", "Assist with no pass", "The line gives an assist, and the last man of theirs to have it before the scorer was somebody else, or he has held it 6 s.", 2, "director.ts: who passes to the scorer", "told")
def _(G):
    for b in G.beats:
        if not b["type"].startswith(("fg", "tp")) or b.get("pidAst") is None or b["type"].startswith("fga"):
            continue
        shot = [s for s in G.shots if s["pid"] == b["pid"] and s["t"] < b["at"] + 0.5 and s["t"] > b["at"] - 4]
        t = shot[-1]["t"] if shot else b["at"]
        if not G.here(t):
            continue
        held = [p for p in G.pieces if p["k"] == "hold" and p["t0"] < t - 0.01]
        i = len(held) - 1
        while i >= 0 and held[i]["pid"] == b["pid"]:
            i -= 1
        if i < 0 or i + 1 >= len(held) or not G.here(held[i]["t0"]):
            continue
        since = t - held[i + 1]["t0"]
        if held[i]["pid"] != b["pidAst"]:
            yield G.f(t), [G.col[b["pid"]]] if b["pid"] in G.col else [], "the ball came from another man", 2
        elif since > 6:
            yield G.f(t), [G.col[b["pid"]]] if b["pid"] in G.col else [], f"he had it {since:.1f} s", since / 6


@bug("board_other_man", "Rebound goes to another man than it says", "The line gives one man the board; another has it in his hands.", 3, "director.ts boards: who ends up with it", "told")
def _(G):
    for b in G.beats:
        if b["type"] not in ("orb", "drb") or b.get("pid") is None or not G.here(b["at"]):
            continue
        # (Who first holds it after the rim.)
        shot = [s for s in G.shots if s["t"] < b["at"] - 0.05]
        if not shot or shot[-1]["who"] is None or b["at"] - shot[-1]["t"] > 6 or not shot[-1]["line"].startswith(("miss", "blk")):
            continue
        who = shot[-1]["who"]
        if who != b["pid"] and who in G.col:
            yield G.f(shot[-1]["got"]), [G.col[who]], "another man has it first", 1


@bug("score_before_in", "Score changes before the ball is in", "The line that gives the points comes .15 s or more before the ball is through the rim, or 1.2 s or more after.", 3, "liveScore / beats: director.ts", "told")
def _(G):
    for s in G.shots:
        if not s["made"] or not G.here(s["t"]) or not G.here(s["rim"]):
            continue
        b = [b for b in G.beats if b["at"] > s["t"] - 0.3 and not b["type"].startswith("fga") and b.get("pid") == s["pid"]]
        if not b:
            continue
        late = b[0]["at"] - s["rim"]
        if late < -0.15 or late > 1.2:
            yield G.f(s["rim"]), [], f"{abs(late):.1f} s {'before' if late < 0 else 'after'}", 1 + abs(late)


# ------------------------------------------------- seen by others, and rare


def way_off(G, c, f, a="hipL", b="hipR"):
    """Degrees his hips are turned off the rim the ball is going to."""
    v = G.J[f, c, G.j[a], :2] - G.J[f, c, G.j[b], :2]
    hoop = G.rim_of(G.team[c], f)
    r = hoop - G.xy[f, c]
    d = np.degrees(np.arctan2(v[0], -v[1]) - np.arctan2(r[1], r[0]))
    return abs(float((d + 180) % 360 - 180))


@bug("shoots_turned", "Shoots with his body turned away", "A jump shot from 9 ft or more with his hips 60 degrees or more off the rim .2 s before he lets it go.", 2, "where he turns to the rim on a pull-up: director.ts squareUp, jumpShot.ts", "shots")
def _(G):
    for s in G.shots:
        c = G.col.get(s["pid"])
        if s["ft"] or c is None or not G.here(s["t"]):
            continue
        f = G.f(s["t"]) - 12
        if f < 0 or not np.isfinite(G.xy[f, c]).all():
            continue
        hoop = G.rim_of(G.team[c], f)
        far = float(np.linalg.norm(G.xy[f, c] - hoop))
        d = way_off(G, c, f)
        if far > 9 and d > 60:
            yield f, [c], f"{d:.0f} degrees off from {far:.0f} ft, {G.act(c, f)}", d / 60


@bug("putback_waits", "Stands under the rim before he puts it back", "From his offensive board to letting go of the putback 1.9 s or more, with no pass between.", 3, "putbacks in director.ts: when he goes back up", "sense")
def _(G):
    last = None
    for b in G.beats:
        if b["type"] == "orb":
            last = b
        elif b["type"] == "fgaPutBack" and last is not None and last.get("pid") == b.get("pid"):
            s = [s for s in G.shots if s["pid"] == b.get("pid") and last["at"] < s["t"] < last["at"] + 6]
            c = G.col.get(b.get("pid"))
            if s and c is not None and G.here(last["at"]) and s[0]["t"] - last["at"] > 1.9:
                yield G.f(s[0]["t"]), [c], f"{s[0]['t'] - last['at']:.1f} s after the board", (s[0]["t"] - last["at"]) / 1.9
            last = None
        elif not b["type"].startswith("fga"):
            last = None


@bug("offense_backpedals", "Man on offense jogs backward", "His side has the ball, and he goes 9 ft/s or more with his hips 130 degrees or more off his way for .8 s (a roller or a man up the floor does it for a few steps).", 1, "facing.ts: which way a man without the ball faces as he moves", "bodies")
def _(G):
    h = G.holder
    for c in range(len(G.pids)):
        mine = (h >= 0) & (G.team[np.clip(h, 0, None)] == G.team[c]) & (h != c)
        v = np.zeros((G.n, 2))
        v[6:-6] = (G.xy[12:, c] - G.xy[:-12, c]) / (12 * DT)
        pace = np.nan_to_num(np.linalg.norm(v, axis=1))
        L = G.J[:, c, G.j["hipL"], :2] - G.J[:, c, G.j["hipR"], :2]
        face = np.stack([-L[:, 1], L[:, 0]], 1)
        cs = np.nan_to_num((face * v).sum(1) / (np.linalg.norm(face, axis=1) * pace + 1e-9))
        m = mine & G.live & G.on[:, c] & (pace > 9) & (pace < 40) & (cs < -0.64)
        for a, b, q in spells(m, pace, 48, 10):
            yield q, [c], f"{pace[q]:.0f} ft/s for {(b - a) * DT:.1f} s, {G.act(c, q)}", pace[q] / 9


FIVES = {"dap", "dapPat", "dapHug", "lowFive", "highFive"}


@bug("hands_miss", "Two men slap hands that never meet", "A low or high five or a greeting, both on the floor, and their palms never within .4 ft of each other (middle of the hand to middle: touching they are .03 to .15).", 1, "where the two hands are to meet and how far apart the two stand for it: embrace.ts fived and dapped, mingle.ts standsFor; or one of them isn't where he was sent", "bodies")
def _(G):
    A = [(G.col[p], *a) for p, aa in G.acts.items() if p in G.col for a in aa if a[0] in FIVES]
    hands = [G.j["handL"], G.j["handR"]]
    wrists = [G.j["wristL"], G.j["wristR"]]
    for i, (a, anim, _, t0, t1, _) in enumerate(A):
        for b, other, _, t2, _, _ in A[i + 1 :]:
            if other != anim or abs(t2 - t0) > 0.005 or a == b:
                continue
            q = np.flatnonzero((G.t > t0) & (G.t < t1) & G.on[:, a] & G.on[:, b])
            if len(q) < 10 or np.linalg.norm(G.xy[q, a] - G.xy[q, b], axis=-1).min() > 6:
                continue
            # (The joint called his hand is his fingertips: his palm is halfway there from his wrist.)
            A_, B_ = ((G.J[q][:, m][:, hands] + G.J[q][:, m][:, wrists]) / 2 for m in (a, b))
            d = np.linalg.norm(A_[:, :, None] - B_[:, None], axis=-1).min((1, 2))
            k = int(d.argmin())
            if d[k] > 0.4:
                yield q[k], [a, b], f"{anim}, {d[k]:.1f} ft apart", d[k] / 0.4
