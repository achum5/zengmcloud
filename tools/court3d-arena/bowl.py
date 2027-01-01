# A TOOL, not part of the game (a pilot): the whole bowl of an NBA arena
# built in Blender - the lower bowl's rows with their aisles and tunnels,
# two levels of suites with a ribbon board along the front of each, the
# upper deck, the catwalk ring of court lights and the roof trusses - lit
# the way a building is on a game night, the fans in their seats, and
# rendered from the game's own cameras.
#
#   blender -b --factory-startup --python tools/court3d-arena/bowl.py -- \
#     <assets dir> <out dir> [cams,...] [scale] [samples]
#
# (The assets: the game's cameras, the stands' boards, the court and an
# atlas of the fans, pulled from a game in the browser. Lights from the
# environment: COURT_POWER, HOUSE_POWER, EXPOSURE, CONCOURSE, TUNNEL,
# STEP, TWALL.)
#
# Feet. Built in the game's frame (x along the court from the left
# baseline, y across it from the far sideline, z up) and written into
# Blender's with y turned round (the game's frame is left-handed).
import json
import math
import os
import random
import sys

import bpy
import numpy as np
from mathutils import Matrix, Vector

argv = sys.argv[sys.argv.index("--") + 1 :]
ASSETS = argv[0]
OUT = argv[1]
CAMS = argv[2].split(",") if len(argv) > 2 and argv[2] else []
SCALE = float(argv[3]) if len(argv) > 3 else 2
SAMPLES = int(argv[4]) if len(argv) > 4 else 64
# EXPORT=<file>: no pictures - the bowl's shell, its light baked into it
# and the seats, written for the game (see export_bowl and bowlGl.ts).
EXPORT = os.environ.get("EXPORT")
os.makedirs(OUT, exist_ok=True)
_info = os.path.join(ASSETS, "info.json")
INFO = json.load(open(_info)) if os.path.exists(_info) else {"apron": "#1d2a44"}
rng = random.Random(7)
# ARENA=<key>: one of the real buildings (see arenas.py) rather than the
# made-up one - whatever its entry there says it does differently.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from arenas import arena_spec  # noqa: E402

ARENA = os.environ.get("ARENA", "")
SPEC = arena_spec(ARENA)

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

COURT_W = 94.0
# The front of the stands all the way round: the LED wall behind the far
# sideline (y -12), the near one (62), and behind each baseline (13 back -
# or, in a real building with floor seats behind the baskets, ENDS["back"]:
# see FLOOR SEATS below), round at the corners (RC).
ENDS = SPEC.get("ENDS")
END_BACK = ENDS["back"] if ENDS else SPEC.get("END_BACK", 13.0)
# (SIDE_BACK - Mackey's: the stands' front on each side so far back from
# the sideline, the floor seats between - see SIDES. The Maravich Center's
# too, with none.)
_SB = SPEC.get("SIDE_BACK", 12.0)
# (NEAR_Y - the JMA Wireless Dome's, whose near side is a stand of its own
# across the field: where the near side's stands start, if not as far back as
# the far side's - what is past there is what a camera up in them looks over.)
X0, X1, Y0, Y1 = -END_BACK, COURT_W + END_BACK, -_SB, SPEC.get("NEAR_Y", 50.0 + _SB)
RC = SPEC.get("RC", 8.0)
# The middle of the floor: what a round building's aisles are laid round.
# (MIDDLE_Y - the JMA Wireless Dome's: a football stadium with the court at
# one end of the field, the building's own middle so far toward the near side
# of the court's. Its path, its decks and its roof are laid round that.)
CX, CY = COURT_W / 2, 25.0 + SPEC.get("MIDDLE_Y", 0.0)
# (OCTAGON - the Pan American Center's: each corner of the stands cut
# straight across at 45 degrees, so far along each side from where they
# would meet (ft), not round - each row behind, out to the back of the
# upper deck, cut the same way: a long straight section across each corner,
# as its chart has them. See base and P.)
OCTAGON = SPEC.get("OCTAGON")
if OCTAGON:
    RC = OCTAGON


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    # sRGB to linear.
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


# THE PATH round the front of the stands: straight along each side and
# end, round each corner. u is the distance along it (from the far left
# corner's end, along the far side); every point has its way out from the
# floor.
# (CHAMFER - Cameron Indoor's: each corner cut off square across, so many
# feet back along each side - an octagon, round by RC at each of its eight
# bends.)
CHAMFER = SPEC.get("CHAMFER", 0.0)
# (FACETS - Spectrum Center's: each corner in flats, a bend between each two,
# every row behind keeping them - no arc anywhere. The bends of the front row
# at one corner, in feet from the middle of the floor, from the side's end to
# the end's. RC is only how far along the path a bend's share of it runs.)
FACETS = SPEC.get("FACETS")
# (OVAL - Madison Square Garden's: no straight anywhere - each side a slow
# arc, each end with its two corners one quicker one, every row behind the
# same distance out from the one in front. How round the front row is: "side"
# and "end", the two radii in feet; the rest of it is where they meet. RC is
# the end's, the game's own floor's corners.)
OVAL = SPEC.get("OVAL")
if OVAL:
    RC = OVAL["end"]
    # (From the middle of the floor: each end's middle along it, each side's
    # back across it; the way out from the floor where they meet.)
    OVAL_X, OVAL_Y = X1 - RC - CX, OVAL["side"] - (CY - Y0)
    OVAL_T = math.atan2(OVAL_X, OVAL_Y)
    assert abs(math.hypot(OVAL_X, OVAL_Y) - (OVAL["side"] - RC)) < 0.05, "OVAL: its arcs don't meet"
SEGS = []  # (kind, length, data; an OVAL's arc: its own radius)
# Each side's straight: its u at its start, its start (x, y).
SIDE_U, SIDE_AT = {}, {}
# Each corner's run of u: far right, near right, near left, far left.
CORNERS = []


def _path(verts, r):
    # Round the polygon (its corners in order, the way the path goes),
    # each bend round by r: its straights and the arcs between them.
    n = len(verts)
    dirs = []
    for i in range(n):
        (ax, ay), (bx, by) = verts[i], verts[(i + 1) % n]
        ln = math.hypot(bx - ax, by - ay)
        dirs.append(((bx - ax) / ln, (by - ay) / ln))
    trims = []
    for i in range(n):
        d0, d1 = dirs[i - 1], dirs[i]
        th = math.atan2(d0[0] * d1[1] - d0[1] * d1[0], d0[0] * d1[0] + d0[1] * d1[1])
        trims.append((th, r * math.tan(abs(th) / 2)))
    out = []
    for i in range(n):
        (ax, ay), (bx, by) = verts[i], verts[(i + 1) % n]
        dx, dy = dirs[i]
        t0, t1 = trims[i][1], trims[(i + 1) % n][1]
        p0 = (ax + dx * t0, ay + dy * t0)
        out.append(("line", math.hypot(bx - ax, by - ay) - t0 - t1, (p0, (dx, dy)), i))
        th = trims[(i + 1) % n][0]
        if abs(th) > 1e-9:
            # (The arc's middle: in from the line's end, its way out back.)
            ex, ey = bx - dx * t1, by - dy * t1
            nx, ny = dy, -dx
            cx, cy = ex - nx * r, ey - ny * r
            out.append(("arc", r * th, ((cx, cy), math.atan2(ny, nx)), i))
    return out



if OVAL:
    _s, _q = OVAL["side"], math.pi / 2
    SEGS.append(("arc", 2 * OVAL_T * _s, ((CX, CY + OVAL_Y), -_q - OVAL_T), _s))
    SEGS.append(("arc", (math.pi - 2 * OVAL_T) * RC, ((CX + OVAL_X, CY), -_q + OVAL_T), RC))
    SEGS.append(("arc", 2 * OVAL_T * _s, ((CX, CY - OVAL_Y), _q - OVAL_T), _s))
    SEGS.append(("arc", (math.pi - 2 * OVAL_T) * RC, ((CX - OVAL_X, CY), _q + OVAL_T), RC))
    _EDGE, _SIDES = [], {}
elif CHAMFER or FACETS:
    if FACETS:
        _q = FACETS
        _V = [(CX - _q[0][0], CY - _q[0][1])]
        _V += [(CX + x, CY - y) for x, y in _q] + [(CX + x, CY + y) for x, y in reversed(_q)]
        _V += [(CX - x, CY + y) for x, y in _q] + [(CX - x, CY - y) for x, y in reversed(_q[1:])]
        _n = len(_q)
    else:
        _c = CHAMFER
        _V = [(X0 + _c, Y0), (X1 - _c, Y0), (X1, Y0 + _c), (X1, Y1 - _c), (X1 - _c, Y1), (X0 + _c, Y1), (X0, Y1 - _c), (X0, Y0 + _c)]
        _n = 2
    _SIDES = {0: "far", _n: "right", 2 * _n: "near", 3 * _n: "left"}
    SEGS = [(k, ln, d) for k, ln, d, _ in _path(_V, RC)]
    _EDGE = [e for *_, e in _path(_V, RC)]
else:
    _CA = RC * math.sqrt(2) if OCTAGON else RC * math.pi / 2  # a corner's length
    SEGS.append(("line", X1 - X0 - 2 * RC, ((X0 + RC, Y0), (1, 0))))
    SEGS.append(("arc", _CA, ((X1 - RC, Y0 + RC), -math.pi / 2)))
    SEGS.append(("line", Y1 - Y0 - 2 * RC, ((X1, Y0 + RC), (0, 1))))
    SEGS.append(("arc", _CA, ((X1 - RC, Y1 - RC), 0.0)))
    SEGS.append(("line", X1 - X0 - 2 * RC, ((X1 - RC, Y1), (-1, 0))))
    SEGS.append(("arc", _CA, ((X0 + RC, Y1 - RC), math.pi / 2)))
    SEGS.append(("line", Y1 - Y0 - 2 * RC, ((X0, Y1 - RC), (0, -1))))
    SEGS.append(("arc", _CA, ((X0 + RC, Y0 + RC), math.pi)))
    _EDGE = [0, 0, 1, 1, 2, 2, 3, 3]
    _SIDES = {0: "far", 1: "right", 2: "near", 3: "left"}
SEG_U = []
_u = 0.0
for s in SEGS:
    SEG_U.append(_u)
    _u += s[1]
L = _u
for i, s in enumerate(SEGS):
    if s[0] == "line" and _EDGE[i] in _SIDES:
        SIDE_U[_SIDES[_EDGE[i]]] = SEG_U[i]
        SIDE_AT[_SIDES[_EDGE[i]]] = s[2][0]
# (The corners: from the end of one side's straight to the start of the next.)
for a, b in () if OVAL else (("far", "right"), ("right", "near"), ("near", "left"), ("left", "far")):
    i = SEG_U.index(SIDE_U[a])
    u0 = SIDE_U[a] + SEGS[i][1]
    u1 = SIDE_U[b] if b != "far" else L
    CORNERS.append((u0, u1 - u0))
if OVAL:
    # (A corner: from where a side's arc ends to the middle of the end.)
    for i in (1, 3):
        h = SEGS[i][1] / 2
        CORNERS += [(SEG_U[i], h), (SEG_U[i] + h, h)]


def base(u):
    u = u % L
    for i, s in enumerate(SEGS):
        u0 = SEG_U[i]
        if u < u0 + s[1] or i == len(SEGS) - 1:
            t = u - u0
            if s[0] == "line":
                (px, py), (dx, dy) = s[2]
                return (px + dx * t, py + dy * t), (dy, -dx), False
            if OCTAGON:
                return octagon_at(i, t, 0.0)[1:]
            if FACETS:
                return facet_at(i, t, 0.0)
            (cx, cy), a0 = s[2]
            r = s[3] if OVAL else RC
            a = a0 + t / r
            n = (math.cos(a), math.sin(a))
            return (cx + r * n[0], cy + r * n[1]), n, True


# A bend between two flats (FACETS), so far out (d): on the nearer of the two,
# each run on to where they meet.
def facet_at(i, t, d):
    (cx, cy), a0 = SEGS[i][2]
    a, th = t / RC, SEGS[i][1] / RC
    f = a0 if a < th / 2 else a0 + th
    r = (RC + d) / math.cos(a0 + a - f)
    return (cx + r * math.cos(a0 + a), cy + r * math.sin(a0 + a)), (math.cos(f), math.sin(f)), True


# A chamfered corner (OCTAGON), so far out (d): the side before it run on
# out to where it meets the cut across (its miter), the cut across, and on
# along the next side to where that starts - each a piece of the corner's u
# (OCT_K of it, the rest, OCT_K), so every row's bends are at the same u (the
# samples have them) and the sides' rows stay square to the sides.
OCT_K = 0.15


def octagon_at(i, t, d):
    (cx, cy), a0 = SEGS[i][2]
    n_in = (math.cos(a0), math.sin(a0))
    n_out = (math.cos(a0 + math.pi / 2), math.sin(a0 + math.pi / 2))
    n_dg = ((n_in[0] + n_out[0]) / math.sqrt(2), (n_in[1] + n_out[1]) / math.sqrt(2))
    v1 = (cx + RC * n_in[0], cy + RC * n_in[1])
    v2 = (cx + RC * n_out[0], cy + RC * n_out[1])
    m = 1 / (1 + (n_in[0] * n_dg[0] + n_in[1] * n_dg[1]))
    m1 = (v1[0] + (n_in[0] + n_dg[0]) * m * d, v1[1] + (n_in[1] + n_dg[1]) * m * d)
    m2 = (v2[0] + (n_out[0] + n_dg[0]) * m * d, v2[1] + (n_out[1] + n_dg[1]) * m * d)
    a1 = (v1[0] + n_in[0] * d, v1[1] + n_in[1] * d)
    c1 = (v2[0] + n_out[0] * d, v2[1] + n_out[1] * d)
    f = t / SEGS[i][1]
    lerp = lambda p, q, k: (p[0] + (q[0] - p[0]) * k, p[1] + (q[1] - p[1]) * k)
    if f < OCT_K:
        q, n = lerp(a1, m1, f / OCT_K), n_in
        b = v1
    elif f <= 1 - OCT_K:
        k = (f - OCT_K) / (1 - 2 * OCT_K)
        q, n = lerp(m1, m2, k), n_dg
        b = lerp(v1, v2, k)
    else:
        q, n = lerp(m2, c1, (f - 1 + OCT_K) / OCT_K), n_out
        b = v2
    return q, b, n, True


# (A part of a deck plan may stand further out at some stations than at
# others: decks.py's "bow", how much at u, while it is built.)
BOW = [None]


def P(u, d, z):
    if BOW[0]:
        d += BOW[0](u, d)
    if OCTAGON:
        u = u % L
        for i, s in enumerate(SEGS):
            if s[0] == "arc" and SEG_U[i] <= u <= SEG_U[i] + s[1]:
                q = octagon_at(i, u - SEG_U[i], d)[0]
                return (q[0], q[1], z)
    if FACETS:
        u = u % L
        for i, s in enumerate(SEGS):
            if s[0] == "arc" and SEG_U[i] <= u <= SEG_U[i] + s[1]:
                q = facet_at(i, u - SEG_U[i], d)[0]
                return (q[0], q[1], z)
    (px, py), (nx, ny), _ = base(u)
    return (px + nx * d, py + ny * d, z)


def corner_us():
    out = []
    for i, s in enumerate(SEGS):
        if OVAL:
            # (As round as a row far back looks round: each piece of the end
            # 7.5 degrees, of a side 5.5.)
            # ("pieces": its own, a side's and an end's; "half": its bends
            # half a piece on, so a flat piece is at each one's middle.)
            n = OVAL.get("pieces", (8, 18))[i % 2]
            h = 0.5 if OVAL.get("half") else 0.0
            out += [SEG_U[i] + s[1] * (k - h) / n for k in range(1, n + 1 if h else n)]
            continue
        if s[0] == "arc":
            if OCTAGON:
                # (Its bends, and the cut across in pieces.)
                out += [SEG_U[i] + s[1] * OCT_K, SEG_U[i] + s[1] * (1 - OCT_K)]
                out += [SEG_U[i] + s[1] * (OCT_K + (1 - 2 * OCT_K) * k / 6) for k in range(1, 6)]
                continue
            # (Between two flats only the bend itself, FACETS.)
            for k in (6,) if FACETS else range(1, 12):
                out.append(SEG_U[i] + s[1] * k / 12)
    return out


def oval_u(i, v, d=0.0):
    # The u on arc i so many feet along the floor (a side's x, an end's y)
    # from its middle, as far out as d - the way the path goes.
    r = SEGS[i][3]
    return SEG_U[i] + SEGS[i][1] / 2 + math.asin(min(1.0, max(-1.0, v / (r + d)))) * r


def u_of_x_far(x):
    if OVAL:
        return oval_u(0, x - CX)
    return SIDE_U["far"] + (x - SIDE_AT["far"][0])


def u_of_x_near(x):
    if OVAL:
        return oval_u(2, CX - x)
    return SIDE_U["near"] + (SIDE_AT["near"][0] - x)


def u_of_y_left(y):
    if OVAL:
        return oval_u(3, CY - y)
    return SIDE_U["left"] + (SIDE_AT["left"][1] - y)


def u_of_y_right(y):
    if OVAL:
        return oval_u(1, y - CY)
    return SIDE_U["right"] + (y - SIDE_AT["right"][1])


# Aisles: round the floor every section (26 ft or so along the sides,
# either side of the middle), and one down the middle of each corner.
AISLES = []
for x in (8, 34, 60, 86):
    AISLES += [u_of_x_far(x), u_of_x_near(x)]
# (Ends moved out: the sides' straights longer, a section more at each.)
if X0 + RC < -22:
    for x in (-18, COURT_W + 18):
        AISLES += [u_of_x_far(x), u_of_x_near(x)]
for y in (0, 25, 50):
    AISLES += [u_of_y_left(y), u_of_y_right(y)]
for c0, cl in CORNERS:
    AISLES.append(c0 + cl / 2)
AISLES.sort()
# (AISLES - a real building's own, deck by deck: "lower", "mid" (a seated
# tier over the first suites - see TIER2) and "upper", each with x (along
# both sides), yl / yr (across the left / right end) and corner (down the
# middle of each corner). Left out: the made-up one's, the same on each.)
_AS = SPEC.get("AISLES")


def u_of_angle(th, d=0.0):
    # The u whose point, d out, is at th degrees round the middle of the
    # floor (0 along the court to the right, 90 toward the near side).
    us = np.arange(0.0, L, 0.05)
    best, bu = 9.0, 0.0
    t = math.radians(th)
    for u in us:
        x, y, _ = P(u, d, 0)
        a = math.atan2(y - CY, x - CX)
        e = abs((a - t + math.pi) % (2 * math.pi) - math.pi)
        if e < best:
            best, bu = e, u
    return bu


def aisle_set(k):
    if not _AS or k not in _AS:
        return None
    a = _AS[k]
    # ("angles": round a round building, its aisles each at so many
    # degrees round the middle of the floor, measured `at` ft out.)
    if "angles" in a:
        return sorted(u_of_angle(th, a.get("at", 20.0)) for th in a["angles"])
    out = [f(x) for x in a.get("x", ()) for f in (u_of_x_far, u_of_x_near)]
    out += [u_of_y_left(y) for y in a.get("yl", ())] + [u_of_y_right(y) for y in a.get("yr", ())]
    k = a.get("corner", 0)
    if CHAMFER or FACETS:
        out += [c0 + cl * j / (k + 1) for c0, cl in CORNERS for j in range(1, k + 1)]
    else:
        out += [SEG_U[i] + s[1] * j / (k + 1) for i, s in enumerate(SEGS) if s[0] == "arc" for j in range(1, k + 1)]
        # (corner_at: at these shares of each corner's u - with OCTAGON its
        # bends are at OCT_K and 1 - OCT_K.)
        out += [SEG_U[i] + s[1] * f for i, s in enumerate(SEGS) if s[0] == "arc" for f in a.get("corner_at", ())]
    return sorted(out)


AISLES = aisle_set("lower") or AISLES
MID_AISLES = aisle_set("mid") or AISLES
AW = 3.4
# Round a corner the rows are long (a row at the back of the upper deck
# goes 190 ft round one): more aisles there - in the upper deck a sixth of
# the way round from each end, in the lower bowl a quarter of the way from
# row CORNER_ROW0 up.
UPPER_EXTRA, LOWER_EXTRA = [], []
for c0, cl in CORNERS:
    if not _AS:
        UPPER_EXTRA += [c0 + cl / 6, c0 + cl * 5 / 6]
        LOWER_EXTRA += [c0 + cl / 4, c0 + cl * 3 / 4]
# (UPPER_WRAP - a college building's: the upper deck along the sides only,
# round so much of each corner (0 to 1), none behind the baskets; left out,
# all the way round.)
UPPER_WRAP = SPEC.get("UPPER_WRAP")
UPPER_HOLES = []  # (u, half width) where the upper deck isn't
if UPPER_WRAP is not None:
    _w = CORNERS[0][1] * UPPER_WRAP
    _a, _b = CORNERS[0][0], SIDE_U["near"]
    _c = CORNERS[2][0]
    UPPER_HOLES = [
        ((_a + _b) / 2, (_b - _a) / 2 - _w),
        ((_c + L) / 2, (L - _c) / 2 - _w),
    ]


def in_upper_hole(u, pad=0.0):
    return any(abs(((u - c + L / 2) % L) - L / 2) < hw + pad for c, hw in UPPER_HOLES)


UPPER_AISLES = sorted(a for a in (aisle_set("upper") or AISLES) + UPPER_EXTRA if not in_upper_hole(a, AW))
CORNER_ROW0 = 5
# Tunnels into the lower bowl, each on an aisle.
TUNNELS = [u_of_x_far(8), u_of_x_far(86), u_of_x_near(8), u_of_x_near(86), u_of_y_left(25), u_of_y_right(25)]
# (TUNNELS False - a real building whose lower bowl has none: its ways in
# are at the corners, see CORNER_VOIDS.)
# (LOWER False - Cameron Indoor's: no bowl of rows round the floor - its
# stands on the floor are built on their own, see GYM below.)
LOWER = SPEC.get("LOWER", True)
# DECKS (Cleveland's, and any building's whose sides and ends aren't alike):
# its rows, suites, ribbon boards and walls each laid where its plan has them
# - see decks.py. None of the bowl, the suites and the upper deck below.
DECKS = SPEC.get("DECKS")
if DECKS:
    LOWER = False
    UPPER_AISLES = []
if SPEC.get("TUNNELS") is False or not LOWER:
    TUNNELS = []
# (TUNNEL_X - the Pan American Center's: one at center court on each side,
# from the floor - through the pulled-out stands and on in under the fixed
# rows - TUNNEL_ROWS the rows it goes through, TUNNEL_W wide.)
if SPEC.get("TUNNEL_X"):
    TUNNELS = [f(x) for x in SPEC["TUNNEL_X"] for f in (u_of_x_far, u_of_x_near)]
TW = SPEC.get("TUNNEL_W", 9.0)

# THE LOWER BOWL: the LED wall, then the rows.
# (WALL_H, Z0: a real building's front wall, and its first row's tread, lower.)
WALL_H = SPEC.get("WALL_H", 3.6)
CAP = 0.9
LR = SPEC.get("LR", 20)
RD = SPEC.get("RD", 2.85)
LRISE = SPEC.get("LRISE", (1.12, 0.034))
D = [CAP + r * RD for r in range(LR + 1)]
Z = [SPEC.get("Z0", 1.9)]
# (FLOOR_ROWS - the Kohl Center's: its first rows (AA-EE) on the floor's
# own low risers, each so much higher than the one in front; the rest as
# LRISE has them, from there.)
_FR = SPEC.get("FLOOR_ROWS", (0, 0.0))
# (WALK - the Pan American Center's: behind the pulled-out stands (the
# FLOOR_ROWS) a walkway along the front of the fixed rows - row `row`, no
# seats in it, `w` ft deeper than a row and `z` higher than the last one in
# front - the fixed rows' front `up` over it.)
WALK = SPEC.get("WALK")
WALK_ROW = WALK["row"] if WALK else -1
# (FLOOR_RD - the Pan American Center's: the FLOOR_ROWS' own depth.)
if SPEC.get("FLOOR_RD"):
    D = [d - min(r, _FR[0]) * (RD - SPEC["FLOOR_RD"]) for r, d in enumerate(D)]
if WALK:
    D = [d + (WALK["w"] if r > WALK_ROW else 0.0) for r, d in enumerate(D)]
for r in range(1, LR):
    if r == WALK_ROW:
        Z.append(Z[-1] + WALK["z"])
    elif r == WALK_ROW + 1:
        Z.append(Z[-1] + WALK["up"])
    elif r < _FR[0]:
        Z.append(Z[-1] + _FR[1])
    elif WALK and r > WALK_ROW:
        Z.append(Z[-1] + LRISE[0] + LRISE[1] * (r - WALK_ROW - 1))
    else:
        Z.append(Z[-1] + LRISE[0] + LRISE[1] * (r - _FR[0] if _FR[0] else r))
ZW = Z[-1] + SPEC.get("WALK_UP", 1.4)  # the walkway round the top of it
T_ROW0, T_ROW1 = SPEC.get("TUNNEL_ROWS", (8, 13))  # a tunnel comes up through these rows
# THE SUITES: two levels, each a ribbon board along the slab over it.
DB = SPEC.get("DB", D[LR] + 5.0)  # the front of the balconies
if DECKS:
    # (Where the first ribbon board is.)
    DB = DECKS["at"]["ribbon"] - _SB
# (UPPER_FRONT - Mackey's: no suites, no ribbon; the walkway round the top
# of the lower bowl the cross aisle itself, `walk` ft across, the upper
# deck's first row `wall` ft over it behind a dark wall, a rail on it.)
UF = SPEC.get("UPPER_FRONT")
if UF:
    DB = D[LR]
SUITE_DEPTH = 14.0
SUITE_W = 15.5
# BOXES (TD Garden): the suite levels as open boxes - square columns between
# them along the front, the first level's front a solid wall.
BOXES = SPEC.get("BOXES", False)


# (SUITE_STEPS - the Kohl Center's: its front row's floor so high over the
# walkway, its rooms' floor so high over that, its ceiling over that.)
SUITE_STEPS = SPEC.get("SUITE_STEPS", (1.0, 1.4, 9.5))


def suite_level(zb):
    za = zb + SUITE_STEPS[0]
    zb2 = za + SUITE_STEPS[1]
    return {"zb": zb, "za": za, "zb2": zb2, "dg": DB + 6.5, "zc": zb2 + SUITE_STEPS[2]}


# (SUITES - a college building's: how many levels of them, 2 to none. With
# none the upper deck rises from just behind the walkway round the top of
# the lower bowl - CROSS ft over it, a ribbon board along the face between
# - one bowl with a cross aisle.)
SUITES = 0 if DECKS else SPEC.get("SUITES", 2)
# (SLAB_H, RIB_H - the Kohl Center's: the floor over a level of suites, or over
# TIER2's boxes, so high over their ceiling, the ribbon board on the slab's
# face so tall: where it stands up over that floor it is its parapet.)
SLAB = SPEC.get("SLAB_H", 4.2)
RIB_H = SPEC.get("RIB_H", 3.4)
SL1 = suite_level(ZW)
SL2 = suite_level(SL1["zc"] + SLAB)
SLS = [SL1, SL2][:SUITES]
# (LEVELS - a real building's box levels where they really are, one close over
# the other: each level's `za` its front row's floor, `zb2` its second row's
# and the rooms', `zc` its ceiling; the first one's `zb` and `front`, its
# front wall's foot and top. The ribbon board over a level is the parapet of
# what's over it: the next level's front row right behind it, the upper deck
# behind the last - ZU.)
LEVELS = SPEC.get("LEVELS")
if LEVELS:
    SLS = [{"zb": lv["za"] - 1.0, "dg": DB + 6.5, **lv} for lv in LEVELS]
    SL1, SL2 = SLS[0], SLS[-1]
CROSS = 0.0 if UF else SPEC.get("CROSS", 4.6)
ZU = SLS[-1]["zc"] + SLAB if SLS else ZW + CROSS
# (ZU - a real building's upper deck's walkway, so high.)
ZU = SPEC.get("ZU", ZU)
# TIER2 (the Kohl Center's): over the first suites' slab - its ribbon board
# the front of it - a tier of seats (`rows`, each `rd` deep and `rise`
# higher), a walkway behind them under a second slab, boxes behind glass
# along the walkway (a column at each aisle), the second ribbon board on
# that slab's face; the upper deck over it, set back that far (DBU).
T2 = SPEC.get("TIER2")
DBU = DB  # the upper deck's front: its ribbon board's face
# (With no suites - the Maravich Center's 200s: the tier rises from the
# walkway round the top of the lower bowl, behind a wall `wall` ft high.
# And `boxes` False: no boxes behind it - the walkway behind its top row is
# the upper deck's own, along its front.)
T2_BOXES = bool(T2) and T2.get("boxes", True)
if T2:
    T2_ZB = SL1["zc"] + SLAB if SUITES else ZW + T2.get("wall", 3.5)
    TR, TRD, TRISE = T2["rows"], T2["rd"], T2["rise"]
    TD = [DB + T2.get("front", 1.5) + r * TRD for r in range(TR + 1)]
    TZ = [T2_ZB + 1.0 + r * TRISE for r in range(TR)]
    T2_ZW = TZ[-1] + 1.3
    DBU = TD[TR] + T2.get("over", 1.0)
    T2_DG = DBU + T2.get("walk", 6.5)
    T2_ZC = T2_ZW + T2.get("glass", 9.0)
    ZU = T2_ZC + SLAB
    if not T2_BOXES:
        DBU = TD[TR] + T2.get("over", 0.0)
        T2_ZC = ZU = T2_ZW
# THE UPPER DECK.
UR = 0 if DECKS else SPEC.get("UR", 18)
URD = SPEC.get("URD", 2.75)
URISE = SPEC.get("URISE", (1.75, 0.02))
# (A walkway across the front of it, behind the rail: the way along to the
# tunnels at the foot of its sections.)
# (UFRONT, UZ0 - the Maravich Center's 300s: a wide walkway, the portals
# off it, and the first row up behind a wall over it.)
UFRONT = UF["walk"] if UF else SPEC.get("UFRONT", 4.0)
UD = [DBU + UFRONT + r * URD for r in range(UR + 1)]
UZ = [ZU + (UF["wall"] if UF else SPEC.get("UZ0", 1.0))]
for r in range(1, UR):
    UZ.append(UZ[-1] + URISE[0] + URISE[1] * r)
if DECKS:
    # (The upper deck's front, its walkway, its top row: (D, z) each.)
    DBU, ZU = DECKS["at"]["upper"][0] - _SB, DECKS["at"]["upper"][1]
    UD, UZ = [DECKS["at"]["top"][0] - _SB], [DECKS["at"]["top"][1]]
# (ROOF_MIN: a smaller building's roof no lower than this - the catwalk,
# and the board hung from it, are where they are in every building.)
ZROOF = max(UZ[-1] + SPEC.get("ROOF_GAP", 36.0), SPEC.get("ROOF_MIN", 0.0))
# (ROOF_Z, CATWALK_Z - a building with no board over center court, whose
# roof is lower: the roof's deck, and the catwalk under its trusses.)
ZROOF = SPEC.get("ROOF_Z", ZROOF)
# RIBDOME (Mackey's - its seat views): no flat roof on trusses but a shallow
# dome, ribbed, from the top of a wall behind the upper deck's walkway
# (`walk` ft across, the wall `wall` ft) up `rise` ft to its middle; a
# ring of court lights hung under it (`ring` ft round, at the catwalk's
# height), a long light truss each side of it along the court.
RIBDOME = SPEC.get("RIBDOME")
if RIBDOME:
    DS_ = UD[UR] + RIBDOME["walk"]
    ZS_ = UZ[-1] + RIBDOME["wall"]
    ZROOF = max(ZS_ + RIBDOME["rise"], SPEC.get("ROOF_MIN", 0.0))
ROOF_ANCHOR = None
ROOF_GABLE = SPEC.get("ROOF_GABLE", 0.0)
# (FAN - Madison Square Garden's: no steel to see - a round ceiling hung over
# all of the building, its middle center court: panels of wood like a fan's
# blades, `n` of them, a dark gap between each two and round it at `joints`
# (feet out), every other one a floodlight's box between the two `lit`; from
# their edge on out a plain ceiling, `lights` in rings in it. `wood` and
# `plain`: [(feet out, how high), ...]. The court's light comes from the
# boxes; a black drum in its middle, down to `hub`; the banners hang from it, `banners` how high, `bannersBack` behind the stands' front.)
FAN = SPEC.get("FAN")
# (BANNERS_BACK: how far behind the stands' front the banners hang, where that
# is not over the upper deck's front rows.)
BANNERS_BACK = FAN["bannersBack"] if FAN else SPEC.get("BANNERS_BACK", 0.0)
# (BANNERS_END: they hang over an end instead - the right one, or the left -
# their pipe across it at this x, BANNERS_LONG of it.)
BANNERS_END = SPEC.get("BANNERS_END", 0.0)
BANNERS_LONG = SPEC.get("BANNERS_LONG", 120.0)
# (BANNERS_END_Z: that pipe's own height, where it hangs lower than the far
# side's - the ones there isn't room for on it over that side.)
BANNERS_END_Z = SPEC.get("BANNERS_END_Z", 0.0)
# (BANNERS_NEXT: a second pipe across at this x, as long as the first, for the
# retired numbers, the titles on the first.)
BANNERS_NEXT = SPEC.get("BANNERS_NEXT", 0.0)
# (BANNERS_NEXT_Z: its height, where it isn't the first's.)
BANNERS_NEXT_Z = SPEC.get("BANNERS_NEXT_Z", 0.0)
# (BANNERS_ROUND: that pipe curves round the end of the building, this its
# radius, and one like it round the other end - Ball Arena's.)
BANNERS_ROUND = SPEC.get("BANNERS_ROUND", 0.0)
# (BANNERS_Z: the far side's own pipe's height, where it isn't up by the
# catwalk: with BANNERS_END too, the titles over the end, the retired numbers
# on this one.)
BANNERS_Z = SPEC.get("BANNERS_Z", 0.0)
# (BANNERS_NEAR: a pipe over the near side too, as far back and as high, for
# the retired numbers, the titles over the far one - Gainbridge Fieldhouse's.)
BANNERS_NEAR = bool(SPEC.get("BANNERS_NEAR"))
# (BANNERS_FAR: how much of the far side its pipe is along, where a small hall's
# walls are nearer than the 150 ft of one.)
BANNERS_FAR = SPEC.get("BANNERS_FAR", 0.0)
# (BANNERS_ASIDE: how far toward the near side the middle of the titles' pipe over an
# end is, and of the retired numbers' (BANNERS_NEXT) toward the far one: either side of
# a board there.)
BANNERS_ASIDE = SPEC.get("BANNERS_ASIDE", 0.0)


def fan_z(x, y):
    _p = FAN["wood"] + FAN["plain"][1:]
    return float(np.interp(math.hypot(x - CX, y - CY), [q[0] for q in _p], [q[1] for q in _p]))


# (ROOF_WHEEL - FedExForum's: a low dome on trusses like a wheel's spokes, `n`
# of them round the middle of the floor. `deck`, `foot`: [(feet out, how high),
# ...], the deck's underside and the trusses' lower chords; a ring of steel
# between them at each of `foot`'s. Round its edge a dark band hung down
# (`skirt`: feet out, foot, top), from there out to the walls a pale ceiling
# (`soffit`, as deck), and just inside it a ring of lamps (`lamps`: feet out,
# how high, how many).)
WHEEL = SPEC.get("ROOF_WHEEL")
# (TIMBER, ROOF "timber" - the Spanos Center's: a roof on glued timber trusses
# that spread like a star from a square over center court, its corners `hub`
# feet out toward the sides' and the ends' middles. From each corner three
# trusses: one straight on out, one along each of the square's two sides, to
# the walls. `top`: [(feet out from the square, how high), ...], their upper
# chords, the deck on them; `foot`: how high their lower chords' middles are,
# level all over; `chord`, `web`: how wide and deep a chord and a web member
# is; `panel`: a post so far apart, two diagonals up between each two; round it
# a beam from truss to truss at every post, `purlins` thin ones on out between
# them. `edge`: the deck's outline, a quarter of it, from a side's middle to an
# end's; `arms`: how far out the three go, a side's, a diagonal, an end's. `lamps`: [(x, y), ...] from the middle of the floor, a quarter of
# them, each hung with its mouth at `lampZ`; `cases`: speakers in cases,
# [(x, y, z, the way it faces in degrees, w, h, d), ...]; `rim`: [((x, y),
# (x, y)), ...] a shallow truss along each of its walls; `duct`: (its middle's
# height, how thick, [(x, y), ...]) a round one all the way round, up between
# the trusses' chords.)
TIMBER = SPEC.get("TIMBER")
# (GRID, ROOF "grid" - the Reilly Center's: a flat steel roof, trusses both ways
# across it in squares. `x`, `y`: how far either way from center court those
# across the court and those along it are, `out` how far out they and the deck
# go; `foot`, `top`: how high their lower and upper chords' middles are,
# `chord`, `web` how wide and deep (`piece`: with a `plan`, in how long pieces, if
# not 31 and from post to post); between each two that cross them a post in
# the middle, a diagonal up to it from either side (dark: `webMat`); the deck at
# ROOF_Z on purlins along the court, `purlins` (how far apart, how wide, how
# deep; in pieces so long, if not 31). `lamps` (at `lampZ`) and `cases` as TIMBER's; `ducts`: square ones,
# [((x, y), (x, y), z, w, h), ...] from the middle of the floor, both sides of
# it alike; `lit`: areas of light under its edges, over the rows under a lower
# ceiling there, [(x, y, z, w, d), ...], both sides alike.)
#   A building whose middle isn't the court's (the Gersten Pavilion's): `mid`,
# how far from center court its own is - `x`, `y`, `out`, `lamps` and `ducts`
# are from there. Trusses all one way (`x` empty) of bars bent up and down all
# along them, `bars` ft a bend. `tubes`: round ducts, [((x, y), (x, y), z, r),
# ...]; `lampsAt`: lamps, each where it is; `arrays`: speakers in a row down a
# curve, [(x, y, its top, its foot, how far in its foot swings, how wide),
# ...] - all from center court, as `cases`.
#   `banks`: long floodlights in place of `lamps`, each tipped at the court and lit
# as a catwalk's are: {"at": [(x, y), ...], a quarter of them, "z", "size": (how
# wide, how high), "court": how much light they give the court, 1 a catwalk's}
# (Thompson-Boling's).
#   `short`: the lower chords end so
# far short of the upper ones' ends, a last bar up to them (steel joists, on
# the walls by their upper chords). `strips`: long flat lamps along the court,
# {"at": [(x, y), ...] from center court, "z": how high their light is, "size":
# (along, across, how thick), "power", "up": so much of that again out of its
# top}, each hung by a wire at either end.
#   `vee`: its diagonals the other way up (Kirby Sports Center's): from the
# trusses' crossings down to the foot of the post in the middle, a post at each
# crossing too. `cross`: (height, w, h) of the two bars from corner to corner of
# every square they make. `drums`: round mouths of the air's under the roof,
# [(x, y, foot, top, r), ...] from center court.
#   `plan`: the walls' outline (the Breslin Center's, eight sides and more), a
# quarter of it from center court, a side's middle to an end's: each truss and
# each square of the deck goes only as far. `slope`: ((x, y), (x, y), z): out
# from the first of the two (from the grid's own middle) the lower chords climb,
# to that high at the second. `beams`: more steel, each where it is, [(from, to,
# w, h), ...] or with its material after. `boards`: pale panels hung under a dark
# deck (ROOF_MAT), {"at": [(x, y), ...] their middles from center court, "size",
# "z", "mat"}. `floods`: the court's own lights in rows out over the stands,
# {"at": [(x, y, z, how many, how far apart along the court), ...] a quarter of
# them, "size": half how wide and high each is, "power": how much of a catwalk's
# light they give in all}. `glow`: (z, w,
# d, how much): light from under it on all of the roof's steel, a sheet of it
# that high (a white one, seen on a game night as light as the floor).
#   `skew`: trusses cornerwise, both ways across the court at 45 degrees (Arco
# Arena's): {"every": how far apart their crossings are along the court, "post":
# (w, h)}, center court in the middle between two, each from wall to wall of `plan`; a post at
# each crossing, a diagonal between each two, up from the one nearer the middle.
# `walks`: catwalks that are trusses of their own, [((x, y), (x, y), foot, top,
# w, how far apart their posts), ...] from center court.
#   `arc`: an arched roof (Chicago Stadium's): [(how far across the court from
# the middle, how high the lower chords' middles are there, the upper ones'),
# ...] - the trusses all across the court (`y` empty), bent at every one of
# `panels` places along them, the deck and its purlins along with them, ROOF_Z
# as high as it is over the middle.
#   `steps` (with an `arc`, the middle's): an arched roof that comes down in steps
# toward the ends, one arch drawn in under the other (the Milwaukee Arena's): from
# the middle out, [{"to": how far along the court from the middle it reaches,
# "arc": its own, a point at each of its trusses' posts, "at": where along the
# court its trusses are}, ...], a `riser` (its material) up to the one before it.
# `fan`: {"to", "z", "half"}: from the last arch down to a wall's level head so far
# out, that high, so wide each way; a beam under each post's line.
#   `pods`: no trusses along or across the court but a square of squares turned
# `turn` degrees (the Omni's): "n" each way (odd), "cell" ft each, the middle one
# over center court, inside `plan`'s walls. Every other one, as on a chessboard, is a
# pyramid up through the roof, "head" ft across at its top; between them flat deck.
# "z": the beams' middle between the squares, the flat deck, the pyramids' tops.
# "ribs": how thick the pipes are up a pyramid's sides - its corners', and from the
# middle of each edge to both corners of its top over it. Under a flat square a frame
# from middle to middle of its edges and one bar across. "lamps": rows of round lamps under
# the beams, {"at": [((x, y), (x, y)), ...] a quarter of them, "z", "n" to a row, "r",
# "court": as `banks`', "in": how far in from their line toward the court}. ("mat": its pyramids' sides; "rows" (to see): how many
# lengths each side is cut in, for the light on it.)
GRID = SPEC.get("GRID")


def grid_arc(x):
    # The arch over there along the court (GRID "steps": each its own).
    for st in GRID.get("steps", ()):
        if abs(x - CX) <= st["to"]:
            return st["arc"]
    return GRID["steps"][-1]["arc"] if GRID.get("steps") else GRID.get("arc")


def grid_low(x, y):
    # How high GRID's lower chords are over a point: level, or an arch's.
    if not GRID.get("arc"):
        return GRID["foot"]
    arc = grid_arc(x)
    return float(np.interp(abs(y - CY), [q[0] for q in arc], [q[1] for q in arc]))


def grid_deck(y, x=CX):
    # And how high its deck is.
    arc = grid_arc(x)
    if not arc:
        return ZROOF
    return ZROOF - GRID["arc"][0][2] + float(np.interp(abs(y - CY), [q[0] for q in arc], [q[2] for q in arc]))


# (HIP, ROOF "hip" - the Dean Dome's: a hipped roof of eight planes down from a
# diamond of white fabric over center court to an eight-sided wall. `sky`: the
# diamond's corners, how far out along the court and across it, how high its
# edges are and its crown; `eave`: the wall's corners in a quarter (a side's end,
# an end's) and how high the deck comes down to there. From each of the
# diamond's corners two great trusses run out to the wall's: `foot`: how high
# their lower chords are at the diamond, at the wall, how far along they land (a
# share of the way, on a post from `post` up); `web`: how far apart their
# panels. Along the diamond's edges a truss each, `lamps` floodlights under it.
# `joists`: how many lighter ones down each corner's plane, how deep; `cluster`:
# how far along each great truss its four lamps are. `duct`: a round one along
# the wall ((x, y) of its corners in a quarter, its middle's height, how thick,
# its outlets how far apart). `frame`: a light steel grid hung over part of the
# floor (x from, to, y from, to, z, how far apart its bars); `cases` as
# TIMBER's; `arrays`: speakers in a row, hung [(x, y, their top, the way they
# face, how many boxes), ...]; `heart`: columns of them back to back, (x, y,
# foot, top, how wide). All from the middle of the floor.)
HIP = SPEC.get("HIP") if SPEC.get("ROOF") == "hip" else None

# (CROWN, ROOF "crown" - the JMA Wireless Dome's: a low dome on arches that run
# side by side across each corner of an eight-sided wall, the way the wall
# there does. The innermost four meet at a point over the middle of each side
# and each end, white fabric between them up to the crown; dark ribbed deck on
# light trusses from there down to the wall. All from the building's own
# middle. `tips`: how far out along the court, across it, those points are,
# how high; `top`: how high the fabric is in the middle; `arches`: across a
# corner, from the innermost out, each its two feet in a quarter (over the
# end's wall, over the side's), how high they are, how far it rises between
# them; the last one the wall's own top. `cells`: how many squares of fabric
# along each side of it, a truss between each two; `ribs`: how many light
# trusses between two arches; `rows`: rows of lamps on box trusses, [((x, y),
# (x, y), z, how many, in both halves of the building), ...]; `arrays` as HIP's,
# in every quarter; `court`: as HIP's.)
CROWN = SPEC.get("CROWN") if SPEC.get("ROOF") == "crown" else None

# (HUNG, ROOF "hung" - the Forum's in Inglewood: a round roof on cables, from its
# rim down to a ring of steel over the middle of the floor. All of it in feet out
# from there. `ring`: (its inside, its outside, its foot, its top); `n` cables,
# each `cable` (how thick) round (or a `rib` under the deck in its place: its
# material, how wide, how deep), a fin across the ring at each; `dip`: [(feet
# out, how high), ...], how they hang; the deck on them, `deck` ft over them
# (ROOF_MAT); a pale ceiling round its rim, `cove`: [(feet out, how high), ...]
# from its edge out to the wall, small lamps in it in rings (`downlights`: [feet
# out, ...], so many to a ring); down from there a curtain in folds, `curtain`:
# (feet out, its top, how many folds, how deep), its foot by where it is: [(degrees from
# an end's middle, how high), ...] in `hem`. `lamps`: [(feet out, how high their
# mouths are, how many, turned so many degrees), ...] in rings, each hung from
# the cables; `banks`: [(feet out, how high, how many, turned so many
# degrees, floodlights in each, how far one from the next, half how wide each
# is), ...], rows of them tipped at the court.
#   Turned over, a dome of steel (Market Square Arena's): `dip` highest in the
# middle, `crown`: [(feet out, how high), ...] its deck in over the ring, no
# `cove` and no `curtain` (the building's own wall comes up to its rim), `hoops`:
# [(feet out, material, how wide, how deep), ...], rings of steel under the deck
# from rib to rib; `every`: only one rib in so many, the deck round as before.
# `rails`: [(feet out, how high, material, how thick, how many pieces, how much
# of each is open), ...], thin rings hung in it.)
HUNG = SPEC.get("HUNG") if SPEC.get("ROOF") == "hung" else None


# (SADDLE, ROOF "saddle" - the Seattle Center Coliseum's, KeyArena's after it: a
# roof of cables in four quarters, each of them straight along the court and
# straight across it, so that it hangs down between its corners. All of it from
# the middle of the floor. `half`: how far out it goes, `z`: how high it is in
# the middle, at the middle of a side or an end, at a corner. `cables`: (how far
# apart, how wide, their material), thin dark lines under the deck (ROOF_MAT)
# both ways. `purlins`: (how far apart, w, h), bars under it straight out to the
# wall they are nearest, from the cornerwise trusses on. `mat`: its steel's.
# `ridge`: along each of the four lines from the middle to a side's or an end's,
# "r": (from, to), "foot", "top": how high its chords are at each, two trusses
# "w" apart, "panel" ft to a bend, "chord", "web"; "lamps": (how many, from r, to
# r) between the two, tipped at the court; or "cloth": (material, how wide
# at each end), a dark cloth hung round it. `hips`: the four cornerwise
# ones, "to": how far out along the court and across it, "deep", "panel", "chord",
# "web", "foot": the post's under their far end; "floods": (how far out, how many each
# side of it, how far apart). `walk`: a catwalk round under it, [(x, y), ...] a
# quarter's bends, "under" the deck, "deep", "w", "gap" between its posts.
# `frame`: a light steel grid hung over the floor (half its length, half its
# width, z, how deep, how far apart its bars along the court). `ring`: a frame of
# lamps hung over the middle (r, foot, top, how many sides). `heads`: what stands
# at the middle of each side and end under the ridge's foot: "mat", "boxes": [(from,
# to, foot, top, half how wide), ...], "legs": [((ft along, out, z), (the same),
# how thick), ...] both ways of its middle. `arrays`: speakers as HIP's, in every
# quarter; `drums`: round ones, [(x, y, foot, top, r), ...] in every quarter; `cases` as TIMBER's; `court` as HIP's.
#   `round`: another shape, the Arizona Veterans Memorial Coliseum's - over a round
# wall, that far out all the way, bent one way along the court and the other across it:
# `hypar`: how high in the middle, up by so much for each foot out across the court
# squared, down by so much for each along it. `square`: how big the pieces of its deck
# are. `pale`: ((x from, to, y from, to), material), a part of it another color; `vents`:
# dark openings in it, [(x, y, half along the court, half across), ...]; `slots`: along
# each side a run of its panels left out (from and to across the court, along it), a lit
# joist each `every` ft, `lamps`: how far out the row of floodlights beside it hangs,
# how far apart; `cross`: a dark slot across each end, x out, `half` as long, small spots
# in it. `trusses`: level ones hung under it, [(x, y, x, y, foot, top), ...], all of `truss`
# (panel, chord, web); `rows` of floodlights, [(x, y, x, y, how high, how many), ...];
# `ducts`, round, [(x, y, x, y, how high, r), ...]; `strips` of light, [(x, y, x, y, how
# high, how many to the line, how wide), ...]. A `walk` with a "z" is level.
#   `dome`: one more, HemisFair Arena's - over a round wall too, a low dome on trusses like
# a wheel's spokes, one over each of the wall's posts: `n` of them, the first `turn`
# degrees on from the long axis; `deck`, `foot`: as ROOF_WHEEL's; `chord`, `web`, how thick
# their bars; `rings`: so far out, bars from one to the next along their feet; `floods`:
# (feet out, how high, how many round it, [(from, to), ...] degrees where there are some),
# each tipped at the court; `dots`: [(feet out, how many), ...] small bare lamps hung
# under the trusses; `dotSpokes`: [(how many spokes, from, to, how many along one, how wide a
# pair), ...] more of them in pairs along lines out from the middle. Or a ceiling with its
# lamps let into it (the Salt Palace's): `bare`: no trusses; `drum`: (feet out, its foot,
# its side's material, its foot's) hung round the middle; `strips`: [(how many round it, the first's degrees, from,
# to, how wide), ...] lamps lengthwise out from the middle; `pairs`: [(feet out, how many,
# the first's degrees), ...]; `ring`: (feet out, how high, how many, the first's degrees,
# half how wide) in the flat ceiling outside it.)
SADDLE = SPEC.get("SADDLE") if SPEC.get("ROOF") == "saddle" else None


def saddle_z(x, y):
    # How high its deck is over (x, y).
    if SADDLE.get("dome"):
        return float(np.interp(math.hypot(x - CX, y - CY), *zip(*SADDLE["dome"]["deck"])))
    if SADDLE.get("round"):
        z0, up, down = SADDLE["hypar"]
        return z0 + up * (y - CY) ** 2 - down * (x - CX) ** 2
    (z0, zm, zc), h = SADDLE["z"], SADDLE["half"]
    u, v = min(1.0, abs(x - CX) / h), min(1.0, abs(y - CY) / h)
    return z0 * (1 - u) * (1 - v) + zm * (u * (1 - v) + v * (1 - u)) + zc * u * v


def hung_z(x, y):
    # How high its cables are over (x, y).
    r = math.hypot(x - CX, y - CY)
    return float(np.interp(r, *zip(*HUNG["dip"])))


def wheel_z(x, y, part="deck"):
    return float(np.interp(math.hypot(x - CX, y - CY), *zip(*WHEEL[part])))


# (TOP "shell" - the Maravich Center's: no roof deck, trusses or catwalk; a
# dome over it all, its crown the roof - see SHELL below.)
SHELL = SPEC.get("SHELL") if SPEC.get("TOP") == "shell" else None
if SHELL:
    ZROOF = SHELL["crown"]
# (FINE: how many steps a foot the game's file keeps a corner to - more in a
# hall small enough, whose thin rods and painted lines are seen from near: 64
# goes as far as 500 ft out.)
FINE = SPEC.get("FINE", 16)
RAIL_H = 2.9  # a handrail's height over the step it is on

print("lower top", round(Z[-1], 1), "suites", [round(sl["zb"], 1) for sl in SLS], "upper", round(ZU, 1), round(UZ[-1], 1), "path", round(L, 1))


# MESHES, gathered by material.
class Acc:
    def __init__(self):
        self.v = []
        self.f = []
        self.uv = []

    def poly(self, pts, uvs=None):
        i = len(self.v)
        self.v += pts
        self.f.append(list(range(i, i + len(pts))))
        self.uv += uvs or [(0, 0)] * len(pts)


ACC = {}


def acc(name):
    if name not in ACC:
        ACC[name] = Acc()
    return ACC[name]


def to_blender(name, a, mat):
    me = bpy.data.meshes.new(name)
    verts = [(x, -y, z) for (x, y, z) in a.v]
    faces = [list(reversed(f)) for f in a.f]
    me.from_pydata(verts, [], faces)
    uvl = me.uv_layers.new(name="uv")
    # Corners in the reversed order.
    flat = []
    for f in a.f:
        for vi in reversed(f):
            flat += a.uv[vi]
    uvl.data.foreach_set("uv", flat)
    me.materials.append(mat)
    ob = bpy.data.objects.new(name, me)
    scene.collection.objects.link(ob)
    return ob


# MATERIALS.
def mat_diffuse(name, color, rough=1.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = color
    b.inputs["Roughness"].default_value = rough
    b.inputs["Specular IOR Level"].default_value = 0.0
    return m


def mat_emit(name, color, strength):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    e = nt.nodes.new("ShaderNodeEmission")
    e.inputs["Color"].default_value = color
    e.inputs["Strength"].default_value = strength
    nt.links.new(e.outputs[0], o.inputs[0])
    return m


def mat_image_emit(name, path, strength, closest=True):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    e = nt.nodes.new("ShaderNodeEmission")
    t = nt.nodes.new("ShaderNodeTexImage")
    t.image = bpy.data.images.load(path)
    t.interpolation = "Closest" if closest else "Linear"
    t.extension = "EXTEND"
    e.inputs["Strength"].default_value = strength
    nt.links.new(t.outputs["Color"], e.inputs["Color"])
    nt.links.new(e.outputs[0], o.inputs[0])
    return m


def mat_image_diffuse(name, path, closest=True, alpha=False):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    d = nt.nodes.new("ShaderNodeBsdfDiffuse")
    t = nt.nodes.new("ShaderNodeTexImage")
    t.image = bpy.data.images.load(path)
    t.interpolation = "Closest" if closest else "Linear"
    t.extension = "EXTEND"
    nt.links.new(t.outputs["Color"], d.inputs["Color"])
    if alpha:
        tr = nt.nodes.new("ShaderNodeBsdfTransparent")
        mx = nt.nodes.new("ShaderNodeMixShader")
        nt.links.new(t.outputs["Alpha"], mx.inputs["Fac"])
        nt.links.new(tr.outputs[0], mx.inputs[1])
        nt.links.new(d.outputs[0], mx.inputs[2])
        nt.links.new(mx.outputs[0], o.inputs[0])
    else:
        nt.links.new(d.outputs[0], o.inputs[0])
    return m


def mat_glass(name, color=(0.6, 0.7, 0.75, 1), strength=0.12):
    # A pane: mostly see-through, a little of the room's light in it.
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    tr = nt.nodes.new("ShaderNodeBsdfTransparent")
    tr.inputs["Color"].default_value = (0.82, 0.86, 0.88, 1)
    d = nt.nodes.new("ShaderNodeBsdfDiffuse")
    d.inputs["Color"].default_value = color
    mx = nt.nodes.new("ShaderNodeMixShader")
    mx.inputs["Fac"].default_value = strength
    nt.links.new(tr.outputs[0], mx.inputs[1])
    nt.links.new(d.outputs[0], mx.inputs[2])
    nt.links.new(mx.outputs[0], o.inputs[0])
    return m


APRON = INFO["apron"]
MATS = {
    "concrete": mat_diffuse("concrete", hexrgb("#3a3b40")),
    "tread": mat_diffuse("tread", hexrgb(SPEC.get("TREAD", "#2b2c31"))),
    "riser": mat_diffuse("riser", hexrgb("#1c1d21")),
    "black": mat_diffuse("black", hexrgb("#0d0e11")),
    "fascia": mat_diffuse("fascia", hexrgb("#15161a")),
    "seat": mat_diffuse("seat", hexrgb(SPEC.get("SEAT", "#24262c")), 0.7),
    "suiteWall": mat_diffuse("suiteWall", hexrgb(SPEC.get("SUITE_WALL", "#b89a74"))),
    "suiteFloor": mat_diffuse("suiteFloor", hexrgb("#6a5847")),
    "suiteCeil": mat_diffuse("suiteCeil", hexrgb("#d8d0c4")),
    "suiteLight": mat_emit("suiteLight", (1.0, 0.72, 0.45, 1), float(os.environ.get("SUITE_POWER", SPEC.get("SUITE_POWER", 2.0)))),
    "suiteAccent": mat_diffuse("suiteAccent", hexrgb(SPEC.get("SUITE_ACCENT", "#7a2b25"))),
    "counter": mat_diffuse("counter", hexrgb(SPEC.get("COUNTER", "#3b2a20"))),
    "counterTop": mat_diffuse("counterTop", hexrgb("#cfc8bb")),
    "tv": mat_emit("tv", (0.45, 0.58, 0.8, 1), float(os.environ.get("TV", "0.4"))),
    "mullion": mat_diffuse("mullion", hexrgb("#1a1b1f")),
    "glass": mat_glass("glass"),
    "rail": mat_glass("rail", strength=0.2),
    "floor": mat_diffuse("floor", hexrgb("#241e18")),
    "apron": mat_diffuse("apron", hexrgb(APRON)),
    "stepLight": mat_emit("stepLight", (1.0, 0.78, 0.5, 1), float(os.environ.get("STEP", "1.0"))),
    "tunnelLight": mat_emit("tunnelLight", (1.0, 0.8, 0.6, 1), float(os.environ.get("TUNNEL", "0.6"))),
    "concourse": mat_emit("concourse", (1.0, 0.8, 0.58, 1), float(os.environ.get("CONCOURSE", "0.35"))),
    "tunnelWall": mat_diffuse("tunnelWall", hexrgb(os.environ.get("TWALL", SPEC.get("TUNNEL_WALL", "#24221f")))),
    "roof": mat_diffuse("roof", hexrgb("#141519")),
    "steel": mat_diffuse("steel", hexrgb(SPEC.get("STEEL", "#3e4148"))),
    "fixture": mat_emit("fixture", (1.0, 0.97, 0.92, 1), 60.0),
    "portal": mat_emit("portal", (1.0, 0.82, 0.62, 1), float(os.environ.get("PORTAL", "0.8"))),
    "banner0": mat_diffuse("banner0", hexrgb("#1f2a44")),
    "banner1": mat_diffuse("banner1", hexrgb("#1aa39a")),
    "exitSign": mat_emit("exitSign", (1.0, 0.06, 0.04, 1), float(os.environ.get("EXIT", "4.0"))),
    "ceiling": mat_diffuse("ceiling", hexrgb(SPEC.get("CEIL", "#6e727a"))),
    # (A real building's own - see arenas.py BOXES and TOP: the box seats'
    # fronts and columns, a band of the team's green, the Rafters' tan
    # canopy, its posts' pilasters, its leather benches.)
    "boxFront": mat_diffuse("boxFront", hexrgb(SPEC.get("BOX_FRONT", "#8a4a34"))),
    "column": mat_diffuse("column", hexrgb(SPEC.get("COLUMN", "#7d776c"))),
    "green": mat_diffuse("green", hexrgb(SPEC.get("GREEN", "#1f4a2e"))),
    "pilaster": mat_diffuse("pilaster", hexrgb(SPEC.get("PILASTER", "#b08a5c"))),
    "slats": mat_diffuse("slats", hexrgb(SPEC.get("SLATS", "#b9a27a"))),
    "tanEdge": mat_diffuse("tanEdge", hexrgb(SPEC.get("TAN_EDGE", "#cdb98f"))),
    "leather": mat_diffuse("leather", hexrgb(SPEC.get("LEATHER", "#6e3b22")), 0.6),
    # (The Kohl Center's: its grey block walls, the white panels along the
    # boxes' fronts and the school's color in them - the game's is the home
    # school's - and the aluminium rails behind the baskets.)
    "brick": mat_diffuse("brick", hexrgb(SPEC.get("BRICK", "#56524c"))),
    "panel": mat_diffuse("panel", hexrgb(SPEC.get("PANEL", "#d8d5cf"))),
    "trim": mat_diffuse("trim", hexrgb(SPEC.get("TRIM", "#b0101e"))),
    "alum": mat_diffuse("alum", hexrgb("#a9adb2"), 0.5),
    # (Mackey's: the floor round the court out to the stands.)
    "slab": mat_diffuse("slab", hexrgb(SPEC.get("SLAB", "#6e6d69"))),
    # (And its steps light concrete - see LIGHT_STEPS.)
    "treadL": mat_diffuse("treadL", hexrgb("#8e8b85")),
    "riserL": mat_diffuse("riserL", hexrgb(SPEC.get("RISER_L", "#77746e"))),
    "concreteL": mat_diffuse("concreteL", hexrgb(SPEC.get("STEPS", "#85827c"))),
    # (For the pictures only - the game colors the seats itself: a
    # building's black sections, see DARK_X.)
    "seatDark": mat_diffuse("seatDark", hexrgb(SPEC.get("SEAT_DARK", "#141518")), 0.7),
    "seatUpper": mat_diffuse("seatUpper", hexrgb(SPEC.get("SEAT_UPPER", "#33414c")), 0.7),
    "seatThird": mat_diffuse("seatThird", hexrgb(SPEC.get("SEAT_THIRD", "#c4610f")), 0.7),
    "seatBench": mat_diffuse("seatBench", hexrgb(SPEC.get("BENCH", "#4a4d55")), 0.7),
    "seatFourth": mat_diffuse("seatFourth", hexrgb(SPEC.get("SEAT_FOURTH", "#75716c")), 0.7),
    "seatFifth": mat_diffuse("seatFifth", hexrgb(SPEC.get("SEAT_FIFTH", "#9fb0a0")), 0.7),
    "seatShell": mat_diffuse("seatShell", hexrgb(SPEC.get("SEAT_SHELL", "#17181b")), 0.7),
    # (Cleveland's: the gold walls of its ways in.)
    "gold": mat_diffuse("gold", hexrgb(SPEC.get("GOLD", "#c08a1c"))),
    # (Madison Square Garden's: the bars of colored light between its suites.)
    "glowWarm": mat_emit("glowWarm", (1.0, 0.27, 0.05, 1), 3.0),
    "glowCool": mat_emit("glowCool", (0.05, 0.2, 1.0, 1), 3.0),
    # (Crypto.com Arena's: the lit branches round its lounge.)
    "glowGold": mat_emit("glowGold", (1.0, 0.47, 0.07, 1), 2.4),
    # (Little Caesars Arena's: the ceiling's meshes where they are lit blue
    # from over them.)
    "louvre": mat_emit("louvre", (0.04, 0.18, 1.0, 1), 0.25),
    # (Barclays Center's: the white light along its terraces' steps and round
    # its bridge.)
    "glowWhite": mat_emit("glowWhite", (0.86, 0.93, 1.0, 1), SPEC.get("GLOW_WHITE", 1.6)),
    # (Cameron Indoor's: its oak - the parapets, the wall under them, the
    # student bleachers and the floor round the court - its plastered walls
    # and the cream of its roof's steel.)
    "wood": mat_diffuse("wood", hexrgb(SPEC.get("WOOD", "#9a6a3a")), 0.6),
    "woodDark": mat_diffuse("woodDark", hexrgb(SPEC.get("WOOD_DARK", "#4a3424"))),
    "woodLight": mat_diffuse("woodLight", hexrgb(SPEC.get("WOOD_LIGHT", "#c1915a")), 0.6),
    "plaster": mat_diffuse("plaster", hexrgb(SPEC.get("PLASTER", "#a8946f"))),
    "cream": mat_diffuse("cream", hexrgb(SPEC.get("CREAM", "#c4ab82"))),
}
for k in ("ribbon", "wall", "end", "court"):
    p = os.path.join(ASSETS, k + ".png")
    if os.path.exists(p):
        if k == "court":
            MATS[k] = mat_image_diffuse(k, p, closest=True)
        else:
            MATS[k] = mat_image_emit(k, p, 2.2)
MATS["seatm"] = MATS["seat"]
if EXPORT:
    # (The boards lit, for the light they throw on what is round them.)
    MATS["ribbon"] = mat_emit("ribbon", (0.55, 0.6, 0.75, 1), 1.0)
    MATS["wall"] = mat_emit("wall", (0.55, 0.6, 0.75, 1), 1.0)
else:
    MATS["fans"] = mat_image_diffuse("fans", os.path.join(ASSETS, "atlas.png"), closest=True, alpha=True)


def band(name, us, d0, z0, d1, z1, period=None):
    # A strip along the path: from (d0, z0) to (d1, z1) in section, at
    # each of the us - a picture laid along it once every `period` feet,
    # its middle at the middle of the far side and its ends meeting out
    # of sight, behind the near side (see board_u).
    a = acc(name)
    for i in range(len(us) - 1):
        ua, ub = us[i], us[i + 1]
        pts = [P(ua, d0, z0), P(ub, d0, z0), P(ub, d1, z1), P(ua, d1, z1)]
        uvs = None
        if name == "ribbon":
            # (By the feet round it out here, not the path's: a corner is
            # longer the further out it is, and the picture would be drawn
            # out along it.)
            s0, s1 = (f / RIBBON_ROUND for f in ribbon_ft(ua, ub, d0))
            uvs = [(s0, 0), (s1, 0), (s1, 1), (s0, 1)]
        elif period:
            ta = board_u(ua)
            tb = ta + (ub - ua)
            k = math.floor(ta / period + 1e-9)
            s0, s1 = ta / period - k, tb / period - k
            uvs = [(s0, 0), (s1, 0), (s1, 1), (s0, 1)]
        a.poly(pts, uvs)


def samples(u0, u1, step=4.0, extra=()):
    pts = {u0, u1}
    n = max(1, int(math.ceil((u1 - u0) / step)))
    for k in range(n + 1):
        pts.add(u0 + (u1 - u0) * k / n)
    for c in corner_us() + [s for s in SEG_U] + list(extra):
        if u0 < c < u1:
            pts.add(c)
    return sorted(pts)


# The boards' pictures (the game's LED wall and ribbon, each 174 ft of it -
# see arena.ts LED_WALL), laid round from behind the middle of the near
# side, so the middle of each is at the middle of the far side.
BOARD_P = 174.0
BOARD_SEAM = u_of_x_near(COURT_W / 2)
BOARD_PHASE = BOARD_P / 2 - ((u_of_x_far(COURT_W / 2) - BOARD_SEAM) % L)


def board_u(u):
    # (A strip's quads each start at one of the samples - the seam among
    # them - so none runs over it.)
    return (u - BOARD_SEAM) % L + BOARD_PHASE


# The ribbons' u: the feet round them of RIBBON_ROUND, the middle of the far
# side at the middle of a picture (the game goes round as many pictures as
# that is: see bowlGl.ts RIBBON).
RIBBON_ROUND = 1200.0
RIBBON_MID = 3.5 * BOARD_P


def ribbon_ft(ua, ub, d):
    # (Measured at the bends themselves too: between two points either side
    # of one, a row far back comes out a quarter foot short or long.)
    us = np.union1d(_US[_US < L], [*SEG_U, *corner_us(), L])
    run = run_at(d, us)
    at = lambda u: float(np.interp(u % L, us, run))
    along = lambda u: (at(u) - at(BOARD_SEAM)) % run[-1]
    fa = RIBBON_MID + along(ua) - along(u_of_x_far(COURT_W / 2))
    return fa, fa + (at(ub) - at(ua)) % run[-1]


BOARD_CUTS = [BOARD_SEAM] + [
    (BOARD_SEAM + k * BOARD_P - BOARD_PHASE) % L for k in range(-3, 4) if 0 < k * BOARD_P - BOARD_PHASE < L
]
ALL = samples(0, L, 4.0)
WALL_ALL = samples(0, L, 4.0, extra=BOARD_CUTS)
RIB_ALL = WALL_ALL


def cut(us, holes):
    # The us split round holes (u, half width): the runs between them.
    pts = set(us)
    for c, hw in holes:
        pts.add(c - hw)
        pts.add(c + hw)
    pts = sorted(p for p in pts if us[0] <= p <= us[-1])
    inside = lambda m: any(c - hw < m < c + hw for c, hw in holes)
    runs, run = [], [pts[0]]
    for a, b in zip(pts, pts[1:]):
        if inside((a + b) / 2):
            if len(run) > 1:
                runs.append(run)
            run = [b]
        else:
            run.append(b)
    if len(run) > 1:
        runs.append(run)
    return runs


# ---- The lower bowl ----
# The LED wall and its cap.
# (WALL "plain" - TD Garden: no screens round the floor, a plain dark wall
# under the front row.)
def wrapped_early(holes):
    # (A hole across the path's start cut at both its ends.)
    return [(c + k, hw) for c, hw in holes for k in (-L, 0.0, L)]


def side_poly(name, u, pts_dz):
    acc(name).poly([P(u, d, z) for d, z in pts_dz])


# CORNER_VOIDS (a real building's - the Kohl Center's, its chart and seat
# views): at each corner no seats in the first `rows` rows - the floor runs
# on in under the rows behind, a way in and out at floor level - the gap
# `front` ft across at the front, `back` at its back (the sections either
# side of it end in steps down to the floor).
# SLOTS (Redbird Arena's): the same at an end - "end" (l / r), across it
# at "y" - but up through every row ("rows", all left out) to the walkway,
# its back a dark way on in under it.
CV = SPEC.get("CORNER_VOIDS")
VOIDS = []  # each: u, rows, front, back, slot
if CV:
    VOIDS += [{"u": SEG_U[i] + s[1] / 2, "rows": CV["rows"], "front": CV["front"], "back": CV["back"], "slot": False} for i, s in enumerate(SEGS) if s[0] == "arc"]
for _sl in SPEC.get("SLOTS", ()):
    VOIDS.append({
        "u": (u_of_y_left if _sl["end"] == "l" else u_of_y_right)(_sl["y"]),
        "rows": _sl.get("rows", LR), "front": _sl["front"], "back": _sl["back"], "slot": True,
    })
# (ENDS["under"] - Rupp Arena's: the floor rows behind each basket go on up
# where the stands' own first `under` rows would be, `block` ft across at the
# front and at the back, the way round them left open.)
if ENDS and ENDS.get("under"):
    VOIDS += [{"u": f(25.0), "rows": ENDS["under"], "front": ENDS["block"][0] + 8.0, "back": ENDS["block"][1] + 8.0, "slot": True} for f in (u_of_y_left, u_of_y_right)]
CV_ROWS = max((v["rows"] for v in VOIDS), default=0)


def void_hw(v, r):
    # Half the gap's width (ft) at row r (its last: its back).
    t = min(1.0, r / max(1, v["rows"] - 1))
    return (v["front"] * (1 - t) + v["back"] * t) / 2


def cv_holes(r, d):
    # Row r's gaps, in u, as far out as d.
    return [(v["u"], feet_to_u(v["u"], d, void_hw(v, r))) for v in VOIDS if r < v["rows"]]


# RAMP (Mackey's - its chart's section 14 and seat views): a ramp up
# through the middle of one end's lower bowl, from the floor to the walkway
# round its top, `w` ft across, a dark wall each side standing `wall` ft
# over the rows beside it. At `angle` degrees round the middle of the floor.
RAMP = SPEC.get("RAMP")
RAMP_U = u_of_angle(RAMP["angle"], 10.0) if RAMP else None


def rp_holes(r, d):
    if not RAMP:
        return []
    return [(RAMP_U, feet_to_u(RAMP_U, d, RAMP["w"] / 2))]


def gaps(r, d):
    return cv_holes(r, d) + rp_holes(r, d)


def feet_to_u(u, d, ft):
    # So many feet along a row as far out as d, at u, in u.
    a, b = P(u - 0.05, d, 0), P(u + 0.05, d, 0)
    return ft * 0.1 / max(1e-6, math.hypot(b[0] - a[0], b[1] - a[1]))


# (WALL_X - Rupp: the screens only along each side, between these x; the
# corners and the ends a plain dark wall.)
# PIPE_RAILS: black pipe railings (Mackey's), made with the steel once
# pipe() is - (from, to, radius) each.
PIPE_RAILS = []


def pipe_rail(us, d, z, h=3.0, post=6.0):
    # A rail along the path as far out as d over a floor at z: a top rail
    # and a mid rail along the run us, a post every `post` ft or so.
    pts = [P(u, d, 0) for u in us]
    for zz in (z + h, z + h * 0.5):
        for a, b in zip(pts, pts[1:]):
            PIPE_RAILS.append(((a[0], a[1], zz), (b[0], b[1], zz), 0.07))
    gone = post
    for i, p in enumerate(pts):
        if i:
            gone += math.hypot(p[0] - pts[i - 1][0], p[1] - pts[i - 1][1])
        if gone >= post or i == len(pts) - 1:
            PIPE_RAILS.append(((p[0], p[1], z), (p[0], p[1], z + h), 0.06))
            gone = 0.0


if LOWER:
    if SPEC.get("WALL") == "plain":
        # (WALL_MAT - the Maravich Center's: the risers' skirt in the school's
        # color.)
        for run in cut(ALL, gaps(0, 0.0)):
            band(SPEC.get("WALL_MAT", "fascia"), run, 0, 0.0, 0, WALL_H)
    elif SPEC.get("WALL_H_ENDS") is not None:
        # (WALL_H_ENDS - the Pan American Center's: along each side, between
        # WALL_X, the boards; round the corners and the ends the pulled-out
        # stands' own low front, so high. None across a gap at a corner or a
        # tunnel's mouth at the floor.)
        _wx0, _wx1 = SPEC["WALL_X"]
        _sides = [(u_of_x_far(_wx0), u_of_x_far(_wx1)), (u_of_x_near(_wx1), u_of_x_near(_wx0))]
        _gaps = cv_holes(0, 0.0) + ([(t, feet_to_u(t, 0.0, TW / 2)) for t in TUNNELS] if T_ROW0 == 0 else [])
        _side_holes = [((_a + _b) / 2, (_b - _a) / 2) for _a, _b in _sides]
        for _a, _b in _sides:
            for run in cut([_a] + [u for u in WALL_ALL if _a < u < _b] + [_b], _gaps):
                band("wall", run, 0, 0.0, 0, WALL_H, period=BOARD_P)
                band("black", run, 0, WALL_H, CAP, WALL_H)
                band("riser", run, CAP, WALL_H, CAP, Z[0])
                for e in (run[0], run[-1]):
                    side_poly("black", e, [(0, 0.0), (CAP, 0.0), (CAP, WALL_H), (0, WALL_H)])
        _HE = SPEC["WALL_H_ENDS"]
        for run in cut(ALL, _side_holes + _gaps):
            band("fascia", run, 0, 0.0, 0, _HE)
            band("black", run, 0, _HE, CAP, _HE)
            band("riser", run, CAP, _HE, CAP, Z[0])
    elif SPEC.get("WALL_X"):
        _wx0, _wx1 = SPEC["WALL_X"]
        _sides = [(u_of_x_far(_wx0), u_of_x_far(_wx1)), (u_of_x_near(_wx1), u_of_x_near(_wx0))]
        for _a, _b in _sides:
            band("wall", [_a] + [u for u in WALL_ALL if _a < u < _b] + [_b], 0, 0.0, 0, WALL_H, period=BOARD_P)
        for run in cut(ALL, [((_a + _b) / 2, (_b - _a) / 2) for _a, _b in _sides]):
            band("fascia", run, 0, 0.0, 0, WALL_H)
    else:
        band("wall", WALL_ALL, 0, 0.0, 0, WALL_H, period=BOARD_P)
    if SPEC.get("WALL_H_ENDS") is None:
        for run in cut(ALL, gaps(0, 0.0)):
            band("black", run, 0, WALL_H, CAP, WALL_H)
            band("riser", run, CAP, WALL_H, CAP, Z[0])
    # END_SCREENS (Mackey's): LED screens stood against the wall behind each
    # baseline, each (y of its middle, width, bottom, top) - showing the
    # game's LED wall.
    for yc, w, z0, z1 in SPEC.get("END_SCREENS", ()):
        for xe in (X0, X1):
            uc = min(np.arange(0.0, L, 0.05), key=lambda u: math.hypot(P(u, 0, 0)[0] - xe, P(u, 0, 0)[1] - yc))
            h = feet_to_u(uc, 0.0, w / 2)
            us = samples(uc - h, uc + h, 2.0)
            band("wall", us, -0.4, z0, -0.4, z1, period=BOARD_P)
            band("black", us, -0.4, z1, 0.0, z1)
            band("black", us, -0.4, z0, 0.0, z0)
            for e in (us[0], us[-1]):
                side_poly("black", e, [(-0.4, z0), (0.0, z0), (0.0, z1), (-0.4, z1)])
    tunnel_holes = [(t, TW / 2) for t in TUNNELS]
    for r in range(LR):
        dm = (D[r] + D[r + 1]) / 2
        holes = (tunnel_holes if T_ROW0 <= r < T_ROW1 else []) + gaps(r, dm)
        runs = cut(ALL, holes) if holes else [ALL]
        for run in runs:
            band("tread", run, D[r], Z[r], D[r + 1], Z[r])
        if r + 1 < LR:
            dn = (D[r + 1] + D[r + 2]) / 2
            nholes = (tunnel_holes if T_ROW0 <= r < T_ROW1 else []) + gaps(r + 1, dn)
            for run in cut(ALL, nholes) if nholes else [ALL]:
                band("riser", run, D[r + 1], Z[r], D[r + 1], Z[r + 1])
        if VOIDS and r < CV_ROWS:
            # The gap: its floor, the steps' ends either side of it, and - where
            # the row behind runs on over it - that row's front down to the floor.
            for c, hu in cv_holes(r, dm):
                band("tunnelFloor", samples(c - hu, c + hu, 2.0), D[r], 0.0, D[r + 1], 0.0)
                if r == 0:
                    band("tunnelFloor", samples(c - hu, c + hu, 2.0), 0.0, 0.0, D[0], 0.0)
                for e in (c - hu, c + hu):
                    side_poly("riser", e, [(D[r], 0.0), (D[r + 1], 0.0), (D[r + 1], Z[r]), (D[r], Z[r])])
                if r == 0:
                    for e in (c - hu, c + hu):
                        side_poly("riser", e, [(0.0, 0.0), (D[0], 0.0), (D[0], Z[0]), (0.0, Z[0])])
                nh = cv_holes(r + 1, (D[r + 1] + D[min(LR, r + 2)]) / 2) if r + 1 < CV_ROWS else []
                nh = [h for h in nh if abs(h[0] - c) < 1e-6]
                if nh:
                    c2, hu2 = nh[0]
                    for a, b in ((c - hu, c2 - hu2), (c2 + hu2, c + hu)):
                        if b - a > 1e-4:
                            band("riser", samples(a, b, 2.0), D[r + 1], 0.0, D[r + 1], Z[r])
                elif any(v["slot"] and abs(v["u"] - c) < 1e-6 for v in VOIDS):
                    # (A slot's back: dark, the way on in under the walkway.)
                    band("black", samples(c - hu, c + hu, 2.0), D[r + 1], 0.0, D[r + 1], Z[r])
                else:
                    # (Its back: the row behind's front, floor to tread.)
                    band("riser", samples(c - hu, c + hu, 2.0), D[r + 1], 0.0, D[r + 1], Z[r])
    if RAMP:
        # The ramp: its floor up from the floor to the walkway, in pieces a row
        # deep; each side a dark wall from the floor up past the rows.
        def _rp(d):
            return feet_to_u(RAMP_U, d, RAMP["w"] / 2)

        prof = [(d, ZW * d / D[LR]) for d in [0.0] + [D[r + 1] for r in range(LR)]]
        for (da, za), (db, zb) in zip(prof, prof[1:]):
            acc("tunnelFloor").poly([P(RAMP_U - _rp(da), da, za), P(RAMP_U + _rp(da), da, za), P(RAMP_U + _rp(db), db, zb), P(RAMP_U - _rp(db), db, zb)])
        wtop = RAMP.get("wall", 3.5)
        for sg in (-1, 1):
            for r in range(-1, LR):
                da = 0.0 if r < 0 else D[r]
                db = D[0] if r < 0 else D[r + 1]
                ztop = (WALL_H if r < 0 else Z[r]) + wtop
                za, zb = ZW * da / D[LR], ZW * db / D[LR]
                ua, ub = RAMP_U + sg * _rp(da), RAMP_U + sg * _rp(db)
                acc("fascia").poly([P(ua, da, za), P(ub, db, zb), P(ub, db, ztop), P(ua, da, ztop)])
                # (Its top, and its back toward the rows.)
                ua2, ub2 = RAMP_U + sg * feet_to_u(RAMP_U, da, RAMP["w"] / 2 + 0.6), RAMP_U + sg * feet_to_u(RAMP_U, db, RAMP["w"] / 2 + 0.6)
                acc("black").poly([P(ua, da, ztop), P(ub, db, ztop), P(ub2, db, ztop), P(ua2, da, ztop)])
                zr = 0.0 if r < 0 else Z[r]
                acc("fascia").poly([P(ua2, da, zr), P(ub2, db, zr), P(ub2, db, ztop), P(ua2, da, ztop)])
            # (Its end at the walkway, closed over the last row.)


    # (WALK: a rail along the fixed rows' front, over the walkway - none at
    # an aisle's steps.)
    if WALK:
        _wa = [(a, feet_to_u(a, D[WALK_ROW + 1], AW / 2)) for a in AISLES]
        _wh = [(c, hu) for c, hu in cv_holes(WALK_ROW, D[WALK_ROW + 1])] + ([(t, feet_to_u(t, D[WALK_ROW + 1], TW / 2)) for t in TUNNELS] if T_ROW0 <= WALK_ROW < T_ROW1 else [])
        for run in cut(ALL, [(c + k, hw) for c, hw in _wa + _wh for k in (-L, 0.0, L)]):
            band("rail", run, D[WALK_ROW + 1], Z[WALK_ROW + 1], D[WALK_ROW + 1], Z[WALK_ROW + 1] + 2.6)
    # The riser up to the walkway, its glass rail, the walkway.
    for run in cut(ALL, rp_holes(LR, D[LR])):
        band("riser", run, D[LR], Z[-1], D[LR], ZW)
    # (TOP_RAIL "pipe" - Mackey's: a black pipe rail along the top of the lower
    # bowl, not glass; made with the steel, once pipe() is.)
    if SPEC.get("TOP_RAIL") != "pipe":
        band("rail", ALL, D[LR], ZW, D[LR], ZW + 3.0)
    else:
        # (Open at the top of each aisle.)
        for run in cut(ALL, wrapped_early([(a, feet_to_u(a, D[LR], AW / 2 + 0.3)) for a in AISLES] + rp_holes(LR, D[LR]))):
            pipe_rail(run, D[LR] + 0.3, ZW)
    if DB > D[LR]:
        band("concrete", ALL, D[LR], ZW, DB, ZW)


# The tunnels: a trench up through rows 8-12, under the rows over it to
# the lit concourse.
EXITS = []  # (x, y, z of its middle, the way it faces (fx, fy)): see exit_sign
ZT = Z[T_ROW0 - 1] if T_ROW0 else 0.0
DT0 = D[T_ROW0]
DT1 = D[T_ROW1]
DBACK = DT1 + 14
ZCEIL = Z[min(T_ROW1, LR - 1)] - 0.5  # (a short lower bowl has none)
for t in TUNNELS:
    us = [t - TW / 2, t + TW / 2]
    band("tunnelFloor", us, DT0, ZT, DBACK, ZT)
    if T_ROW0 == 0:
        # (From the floor: on out to the stands' front.)
        band("tunnelFloor", us, 0.0, 0.0, DT0, 0.0)
    band("tunnelWall", us, DT1, ZCEIL, DBACK, ZCEIL)
    band("concourse", us, DBACK, ZT, DBACK, ZCEIL)
    for s in us:
        for r in range(T_ROW0, T_ROW1):
            side_poly("tunnelWall", s, [(D[r], ZT), (D[r + 1], ZT), (D[r + 1], Z[r]), (D[r], Z[r])])
            # (A dark handrail along its side - glass here, stacked row on
            # row and lit side-on, went white.)
            side_poly("riser", s, [(D[r], Z[r] + 2.9), (D[r + 1], Z[r] + 2.9), (D[r + 1], Z[r] + 3.2), (D[r], Z[r] + 3.2)])
        side_poly("tunnelWall", s, [(DT1, ZT), (DBACK, ZT), (DBACK, ZCEIL), (DT1, ZCEIL)])
    # Its face over the mouth: the riser of row 13 down to the ceiling.
    band("riser", us, DT1, ZCEIL, DT1, Z[T_ROW1])
    # A light strip down its ceiling, an EXIT sign hung just inside it.
    band("tunnelLight", [t - 0.6, t + 0.6], DT1 + 4, ZCEIL - 0.05, DBACK - 1, ZCEIL - 0.05)
    (_, _), (nx, ny), _ = base(t)
    x, y, _ = P(t, DT1 + 0.45, 0)
    EXITS.append((x, y, ZCEIL - 0.55, -nx, -ny))
acc("tunnelFloor")
# (TUNNEL_FLOOR: the floor in the ways in and round the game's own, where it
# is as pale as Detroit's.)
MATS["tunnelFloor"] = mat_diffuse("tunnelFloor", hexrgb(SPEC["TUNNEL_FLOOR"])) if "TUNNEL_FLOOR" in SPEC else MATS["concrete"]


# Aisles: a step halfway up each row, and a light on each step.


def arc_us(u, hw, d):
    # hw feet each side of u, along a row as far out as d (round a corner
    # a foot of u is many feet of a row far back).
    h = feet_to_u(u, d, hw)
    return [u - h, u + h]


for a in AISLES + LOWER_EXTRA if LOWER else []:
    for r in range(LR - 1):
        if T_ROW0 <= r < T_ROW1 and any(abs(a - t) < TW for t in TUNNELS):
            continue
        if a in LOWER_EXTRA and r < CORNER_ROW0:
            continue
        if any(abs(((a - c + L / 2) % L) - L / 2) < hu + feet_to_u(a, D[r], AW) for c, hu in gaps(r, D[r + 1]) + gaps(r + 1, D[r + 1])):
            continue
        rise = Z[r + 1] - Z[r]
        if r == WALK_ROW:
            # (Up from the walkway to the fixed rows: steps of a foot or
            # so, each a foot deep, at its back.)
            n = max(1, int(round(rise / 0.6)))
            for k in range(1, n):
                d0 = D[r + 1] - (n - k) * 1.0
                zk = Z[r] + rise * k / n
                us = arc_us(a, AW / 2, D[r + 1])
                band("concrete", us, d0, zk, D[r + 1], zk)
                band("riser", us, d0, zk - rise / n, d0, zk)
                band("stepLight", arc_us(a, 0.2, d0), d0 - 0.02, zk - rise / n + 0.05, d0 - 0.02, zk - rise / n + 0.25)
            continue
        dm = D[r] + min(RD, D[r + 1] - D[r]) * 0.5 + 0.2
        us = arc_us(a, AW / 2, (dm + D[r + 1]) / 2)
        lit = arc_us(a, 0.2, dm)
        band("concrete", us, dm, Z[r] + rise / 2, D[r + 1], Z[r] + rise / 2)
        band("riser", us, dm, Z[r], dm, Z[r] + rise / 2)
        band("stepLight", lit, dm - 0.02, Z[r] + 0.05, dm - 0.02, Z[r] + 0.25)
        band("stepLight", lit, D[r + 1] - 0.02, Z[r] + rise / 2 + 0.05, D[r + 1] - 0.02, Z[r] + rise / 2 + 0.25)

# END_RAILS (the Kohl Center's: the rows behind each basket are pulled out
# on risers, a bright aluminium rail each side of each aisle, a loop at the
# end of every row - two posts and a bar - from the floor up the whole
# section): made with the steel, once pipe() is.
END_RAIL_LOOPS = []  # (from, to): each a pipe
if SPEC.get("END_RAILS"):
    for a in AISLES:
        _, (nx, ny), _ = base(a)
        if abs(nx) < 0.99 and SPEC.get("END_RAILS") != "all":
            continue  # (along the ends only - "all": the Maravich Center's
            # risers, every aisle)
        for r in range(LR - 1):
            for sd in (-1, 1):
                for d0, d1 in ((D[r] + 0.25, D[r + 1] - 0.25),):
                    e = a + sd * feet_to_u(a, d0, AW / 2 + 0.12)
                    p0, p1 = P(e, d0 + 0.2, Z[r]), P(e, d1, Z[r])
                    t0, t1 = (p0[0], p0[1], Z[r] + 2.7), (p1[0], p1[1], Z[r] + 2.7)
                    END_RAIL_LOOPS += [(p0, t0), (p1, t1), (t0, t1)]


# ---- FLOOR SEATS behind the baskets (ENDS - TD Garden) ----
# A hockey building's floor runs far past the court's ends, and for
# basketball the floor behind each basket is filled: behind the courtside
# rows a low dark wall (the sign on its back, toward the stands), then rows
# of black chairs on low risers - three blocks, an aisle either side of the
# middle one - then a row of tables with their chairs, and only then the
# Loge's front wall. All on the floor's own level, inside the stands' front.
#   back: baseline to the Loge's front (ft); wall: (how far back, how
#   high) the low wall; first: where the first riser starts; rows, pitch,
#   rise: the chairs' rows, each so deep and so much higher than the one in
#   front; aisles: across the floor (y); tables: a row of them at the back.
SEAT_W_FLOOR = 1.75
FLOOR_SEATS = []  # as SEATS (see row_seats): x, y, z, fx, fy, kind


def end_off(b):
    # How far in from each sideline's stands the stands' front is, b feet
    # behind the baseline (round the corners, more).
    dx = b - (END_BACK - RC)
    if dx <= 0:
        return 0.0
    return RC - math.sqrt(max(0.0, RC * RC - dx * dx))


def end_xy(side, b, y):
    # b feet behind the left (side -1) or right (1) baseline.
    return (-b if side < 0 else COURT_W + b, y)


def end_quad(name, side, b0, b1, y0, y1, z0, z1, face):
    # A flat (z0 == z1), an upright across (b0 == b1) or along (y0 == y1)
    # piece, wound to look `face` - "up", "court", "stands", "lo", "hi"
    # (toward low y or high y).
    if face == "up":
        pts = [(b0, y0, z0), (b1, y0, z0), (b1, y1, z0), (b0, y1, z0)]
    elif face in ("court", "stands"):
        pts = [(b0, y0, z0), (b0, y1, z0), (b0, y1, z1), (b0, y0, z1)]
    else:
        pts = [(b0, y0, z0), (b1, y0, z0), (b1, y0, z1), (b0, y0, z1)]
    out = [(*end_xy(side, b, y), z) for b, y, z in pts]
    # (Wound so the face's normal is the way it looks.)
    want = {
        "up": (0, 0, 1),
        "court": (-side, 0, 0),
        "stands": (side, 0, 0),
        "lo": (0, -1, 0),
        "hi": (0, 1, 0),
    }[face]
    a, b_, c = (np.array(q) for q in out[:3])
    n = np.cross(b_ - a, c - a)
    if n.dot(want) < 0:
        out = list(reversed(out))
    acc(name).poly(out)


def end_split(y0, y1, holes):
    # [y0, y1] cut round the aisles: (y0, y1, in an aisle) runs.
    cuts = sorted({y0, y1} | {c for h in holes for c in (h[0] - h[1], h[0] + h[1]) if y0 < c < y1})
    return [(a, b, any(abs((a + b) / 2 - h[0]) < h[1] for h in holes)) for a, b in zip(cuts, cuts[1:])]


if ENDS:
    MARGIN = 1.6  # the walkway along the Loge's front, beside the blocks
    AISLE_HW = ENDS.get("aisleW", 3.6) / 2
    holes = [(y, AISLE_HW) for y in ENDS["aisles"]]
    wb, wh = ENDS["wall"]
    wy0, wy1 = ENDS["wallY"]
    rows, pitch, rise, first = ENDS["rows"], ENDS["pitch"], ENDS["rise"], ENDS["first"]
    for side in (-1, 1):
        # The floor itself, round to the stands' front: the court's floor
        # (the game's) stops at the low wall.
        ring = [P(u, 0, 0.0) for u in samples(0, L, 2.0)[:-1]]
        ring = [q for q in ring if (q[0] < -wb if side < 0 else q[0] > COURT_W + wb)]
        xw = -wb if side < 0 else COURT_W + wb
        # (Round a point inside it, in order: it is convex.)
        cx, cy = (xw + (X0 if side < 0 else X1)) / 2, (Y0 + Y1) / 2
        poly = sorted(ring + [(xw, Y0, 0.0), (xw, Y1, 0.0)], key=lambda q: math.atan2(q[1] - cy, q[0] - cx))
        for i in range(len(poly)):
            a, b = poly[i], poly[(i + 1) % len(poly)]
            tri = [(cx, cy, 0.0), a, b]
            n = (a[0] - cx) * (b[1] - cy) - (a[1] - cy) * (b[0] - cx)
            acc("tread").poly(tri if n > 0 else [tri[0], b, a])
        # The low wall behind the courtside rows (dark; its sign's text is
        # left off).
        wt = 0.55
        end_quad("fascia", side, wb, wb, wy0, wy1, 0.0, wh, "court")
        end_quad("fascia", side, wb + wt, wb + wt, wy0, wy1, 0.0, wh, "stands")
        end_quad("black", side, wb, wb + wt, wy0, wy1, wh, wh, "up")
        end_quad("fascia", side, wb, wb + wt, wy0, wy0, 0.0, wh, "lo")
        end_quad("fascia", side, wb, wb + wt, wy1, wy1, 0.0, wh, "hi")
        # The risers, each a row of chairs; the last a row of tables.
        prev = None  # the row in front: (y0, y1, its height)
        n_all = rows + (1 if ENDS.get("tables") else 0)
        for r in range(n_all):
            b0 = first + r * pitch
            b1 = END_BACK if r == rows else first + (r + 1) * pitch
            if ENDS.get("under") and r == rows - 1:
                b1 = END_BACK + D[ENDS["under"]]
            h = rise * (r + 1)
            off = end_off(b1) if b1 <= END_BACK else 0.0
            y0, y1 = Y0 + off + MARGIN, Y1 - off - MARGIN
            if ENDS.get("block"):
                _bw = ENDS["block"][0] + (ENDS["block"][1] - ENDS["block"][0]) * r / max(1, rows - 1)
                y0, y1 = 25.0 - _bw / 2, 25.0 + _bw / 2
            for ya, yb, aisle in end_split(y0, y1, holes):
                end_quad("concrete" if aisle else "tread", side, b0, b1, ya, yb, h, h, "up")
            end_quad("riser", side, b0, b0, y0, y1, prev[2] if prev else 0.0, h, "court")
            if prev and prev[0] < y0:
                # (The row in front's back where this one is narrower.)
                for ya, yb in ((prev[0], y0), (y1, prev[1])):
                    if yb - ya > 0.05:
                        end_quad("riser", side, b0, b0, ya, yb, 0.0, prev[2], "stands")
            end_quad("riser", side, b0, b1, y0, y0, 0.0, h, "lo")
            end_quad("riser", side, b0, b1, y1, y1, 0.0, h, "hi")
            prev = (y0, y1, h)
            # Its chairs (black, as the Loge's), facing the court; at the
            # tables, behind them.
            bs = b1 - 1.1
            for ya, yb, aisle in end_split(y0, y1, holes):
                if aisle:
                    continue
                n = int((yb - ya) / SEAT_W_FLOOR)
                for k in range(n):
                    y = ya + (yb - ya) * (k + 0.5) / n
                    x, _ = end_xy(side, bs, y)
                    FLOOR_SEATS.append((x, y, h + 1.45, -side, 0.0, "lower"))
                if r == rows:
                    # The tables: 6 ft each, in front of the chairs, black
                    # tops on a dark skirt.
                    tb0, tb1, tz = b0 + 0.4, b0 + 2.2, h + 2.45
                    nt = max(1, int(round((yb - ya) / 6.2)))
                    for k in range(nt):
                        ta = ya + (yb - ya) * k / nt + 0.25
                        tbb = ya + (yb - ya) * (k + 1) / nt - 0.25
                        end_quad("fascia", side, tb0, tb1, ta, tbb, tz, tz, "up")
                        end_quad("black", side, tb0, tb0, ta, tbb, tz - 0.12, tz, "court")
                        end_quad("black", side, tb1, tb1, ta, tbb, tz - 0.12, tz, "stands")
                        end_quad("riser", side, tb0 + 0.15, tb0 + 0.15, ta + 0.1, tbb - 0.1, h, tz - 0.12, "court")
                        end_quad("black", side, tb0, tb1, ta, ta, tz - 0.12, tz, "lo")
                        end_quad("black", side, tb0, tb1, tbb, tbb, tz - 0.12, tz, "hi")
    print("floor seats", len(FLOOR_SEATS))


# ---- FLOOR SEATS along the sides (SIDES - Mackey's) ----
# Its stands' front is back from each sideline (SIDE_BACK), and the floor
# between filled: on the scorer's table's side (far) blocks of black
# folding chairs on the floor itself behind the courtside row, aisles
# between them; on the other (near) the first rows of the stands' black
# chairs come on down to the floor on low risers (the chart's "Floor").
#   first: sideline to the first row's front (ft); rows, pitch, rise: the
#   rows, each so deep and so much higher than the one in front; aisles:
#   along the court (x), each aisleW across.
SIDES = SPEC.get("SIDES")


def side_off(b):
    # How far in from each end's stands the stands' front is, b feet past
    # the sideline (round the corners, more).
    dy = b - (_SB - RC)
    if dy <= 0:
        return 0.0
    return RC - math.sqrt(max(0.0, RC * RC - dy * dy))


def side_quad(name, side, b0, b1, x0, x1, z0, z1, face):
    # As end_quad, along a side: b feet past the far (side -1) or near (1)
    # sideline; faces "up", "court", "stands", "lo" / "hi" (low / high x).
    yb = lambda b: -b if side < 0 else 50.0 + b
    if face == "up":
        pts = [(x0, yb(b0), z0), (x1, yb(b0), z0), (x1, yb(b1), z0), (x0, yb(b1), z0)]
        want = (0, 0, 1)
    elif face in ("court", "stands"):
        pts = [(x0, yb(b0), z0), (x1, yb(b0), z0), (x1, yb(b0), z1), (x0, yb(b0), z1)]
        want = (0, -side if face == "court" else side, 0)
    else:
        xx = x0 if face == "lo" else x1
        pts = [(xx, yb(b0), z0), (xx, yb(b1), z0), (xx, yb(b1), z1), (xx, yb(b0), z1)]
        want = (-1 if face == "lo" else 1, 0, 0)
    a, b_, c = (np.array(q) for q in pts[:3])
    if np.cross(b_ - a, c - a).dot(want) < 0:
        pts = list(reversed(pts))
    acc(name).poly(pts)


if SIDES:
    # The floor out to the stands' front, under the game's own (a little
    # lower, out of its way).
    ring = [P(u, 0, -0.04) for u in samples(0, L, 2.0)[:-1]]
    for i in range(len(ring)):
        acc("slab").poly([(CX, CY, -0.04), ring[(i + 1) % len(ring)], ring[i]])
    for key, side in (("far", -1), ("near", 1)):
        sd = SIDES.get(key)
        if not sd:
            continue
        rows, pitch, rise, first = sd["rows"], sd["pitch"], sd["rise"], sd["first"]
        holes = [(x, sd.get("aisleW", 3.6) / 2) for x in sd.get("aisles", ())]
        margin = sd.get("margin", 2.0)
        prev = None
        for r in range(rows):
            b0, b1 = first + r * pitch, first + (r + 1) * pitch
            h = rise * (r + 1)
            off = side_off(b1)
            x0, x1 = X0 + off + margin, X1 - off - margin
            if h > 0:
                for xa, xb, aisle in end_split(x0, x1, holes):
                    side_quad("concrete" if aisle else "tread", side, b0, b1, xa, xb, h, h, "up")
                side_quad("riser", side, b0, b1, x0, x1, prev[2] if prev else 0.0, h, "court")
                side_quad("riser", side, b0, b1, x0, x0, 0.0, h, "lo")
                side_quad("riser", side, b0, b1, x1, x1, 0.0, h, "hi")
            prev = (x0, x1, h)
            # Its chairs, facing the court.
            bs = b1 - 1.1
            y = -bs if side < 0 else 50.0 + bs
            for xa, xb, aisle in end_split(x0, x1, holes):
                if aisle:
                    continue
                n = int((xb - xa) / SEAT_W_FLOOR)
                for k in range(n):
                    x = xa + (xb - xa) * (k + 0.5) / n
                    FLOOR_SEATS.append((x, y, h + 1.45, 0.0, -side, "dark"))
        if prev and prev[2] > 0:
            # (The last riser's back, down to the floor, where the stands'
            # front is further back.)
            pass
    print("side floor seats", len(FLOOR_SEATS))


# ---- The suites ----
# Along a row as far out as `d`: each u, how far along it is there (feet) -
# round the corners a foot of u is many feet of a row far back.
_US = np.arange(0.0, L + 0.25, 0.25)


def run_at(d, us=None):
    pts = np.array([P(u, d, 0)[:2] for u in (_US if us is None else us)])
    s = np.concatenate([[0.0], np.cumsum(np.hypot(*(pts[1:] - pts[:-1]).T))])
    return s


def u_at(run, s):
    return float(np.interp(s, run, _US))


def strip(name, run, s0, s1, d0, z0, d1, z1):
    # A band from s0 to s1 feet along a row (`run` at its depth): its
    # points every 4 feet and at the corners' samples.
    u0, u1 = u_at(run, s0), u_at(run, s1)
    band(name, samples(u0, u1, 4.0), d0, z0, d1, z1)


def bands(name, us, d0, z0, d1, z1, n):
    # A band in n strips across it (its light baked at each, not only at
    # its edges).
    for k in range(n):
        a, b = k / n, (k + 1) / n
        band(name, us, d0 + (d1 - d0) * a, z0 + (z1 - z0) * a, d0 + (d1 - d0) * b, z0 + (z1 - z0) * b)


SUITE_ROOMS = []  # (upper level, s0, s1 along the glass, accent, lights)
SRNG = random.Random(11)
SUITE_LAMPS = []  # (x, y, z, how much of it is on)


def parapet(d, zc):
    # The back of a ribbon board that stands up over the floor behind it.
    band("fascia", ALL, d, zc + 0.4 + RIB_H, d + 0.3, zc + 0.4 + RIB_H)
    band("fascia", ALL, d + 0.3, zc + 0.4 + RIB_H, d + 0.3, zc + SLAB)


def suites(sl, ribbon_mat):
    zb, za, zb2, dg, zc = sl["zb"], sl["za"], sl["zb2"], sl["dg"], sl["zc"]
    db = dg + SUITE_DEPTH
    # The balcony's front, its two rows of seats, the glass of the rooms.
    # (BOXES: the first level's front a solid wall, the boxes' panels.)
    if BOXES and sl is SL1:
        band("boxFront", ALL, DB, zb, DB, sl.get("front", za + 2.6))
    elif SPEC.get("BOX_PANELS") and sl is SL1:
        # (BOX_PANELS - the Kohl Center's: the boxes along the top of the
        # lower bowl fronted in white panels, a row of the school's color
        # in each, a thin rail on top.)
        band("panel", ALL, DB, zb, DB, za + 2.4)
        band("panel", ALL, DB, za + 2.4, DB + 0.5, za + 2.4)
        _run = run_at(DB - 0.06)
        for sft in np.arange(1.4, _run[-1] - 1.0, 3.6):
            strip("trim", _run, sft, sft + 2.4, DB - 0.06, za + 0.4, DB - 0.06, za + 1.6)
        band("rail", ALL, DB + 0.25, za + 2.4, DB + 0.25, za + 3.4)
    elif not LEVELS:
        band("fascia", ALL, DB, zb, DB, za + 1.3)
        band("rail", ALL, DB, za + 1.3, DB, za + 3.6)
    band("tread", ALL, DB, za, DB + 3.0, za)
    band("riser", ALL, DB + 3.0, za, DB + 3.0, zb2)
    band("tread", ALL, DB + 3.0, zb2, dg, zb2)
    band("glass", ALL, dg, zb2, dg, zc)
    # Inside: the floor, the ceiling (each in strips, so the pools of the
    # lights over them show).
    # (A band out from the floor faces down, one up a wall faces away from
    # the floor: the room's floor, counter and walls are laid the other way,
    # to face into it, lit from in it.)
    bands("suiteFloor", ALL, db, zb2, dg, zb2, 4)
    bands("suiteCeil", ALL, dg, zc, db, zc, 4)
    # The slab over them, its soffit out over the balcony, and its face -
    # the ribbon board.
    band("fascia", ALL, DB, zc, dg, zc)
    band(ribbon_mat, RIB_ALL, DB, zc + 0.4, DB, zc + 0.4 + RIB_H, period=BOARD_P)
    # (BOXES: the second level's slab is the Balcony's front - in green.)
    trim = "green" if BOXES and sl is SL2 else "fascia"
    band(trim, ALL, DB, zc, DB, zc + 0.4)
    if LEVELS:
        # (The parapet's cap, and its back down to the floor behind it.)
        band(trim, ALL, DB, zc + 3.8, DB, zc + 3.95)
        band(trim, ALL, DB, zc + 3.95, DB + 0.4, zc + 3.95)
        band("fascia", ALL, DB + 0.4, zc + 3.95, DB + 0.4, ZU if sl is SL2 else SL2["za"])
    elif SLAB > RIB_H + 0.4:
        band(trim, ALL, DB, zc + 0.4 + RIB_H, DB, zc + SLAB)
    else:
        parapet(DB, zc)
    rooms(dg, zb2, zc, sl is SL2, cols=BOXES)
    # Seats for both balcony rows (fans placed with the rest).
    return [(DB + 3.0, za, "balA"), (dg, zb2, "balB")]


COLUMNS = []  # (u, from, to)
BRACES = []  # (TOP suites_ribbon) ("col", u, -, from, to) / ("diag", u from, u to, from, to)


def rooms(dg, zb2, zc, upper, depth=SUITE_DEPTH, cols=False, span=None, count=None, width=SUITE_W, open_front=False):
    # Each room as wide as a real one at the glass (round the corners
    # too): the walls between, frames up the glass, its back wall (a color
    # of its own in some), the counter along it and a TV over that, the
    # lights in its ceiling (a few rooms with only half of them on).
    # (span: only so far along the glass - from, to, in u - its last wall
    # too.)
    db = dg + depth
    glass = run_at(dg)
    back = run_at(db)
    # (span: from u to u only - a run of them along one side; with
    # open_front - the Pan American Center's end boxes - its last wall too.)
    g0, g1 = (float(np.interp(span[0], _US, glass)), float(np.interp(span[1], _US, glass))) if span else (0.0, glass[-1])
    n = count or max(1, int(round((g1 - g0) / width)))
    w = (g1 - g0) / n
    if span is not None and open_front:
        side_poly("suiteWall", span[1], [(dg, zb2), (db, zb2), (db, zc), (dg, zc)])
    for k in range(n):
        s0, s1 = g0 + k * w, g0 + (k + 1) * w
        u0, u1 = u_at(glass, s0), u_at(glass, s1)
        side_poly("suiteWall", u0, [(dg, zb2), (db, zb2), (db, zc), (dg, zc)])
        if cols:
            # A square column at the front between each box and the next,
            # from the front row's floor up to the slab (made with the
            # steel, once box() is).
            COLUMNS.append((u0, zb2 - 1.4, zc))
        if not open_front:
            strip("mullion", glass, s0 - 0.25, s0 + 0.25, dg - 0.05, zb2, dg - 0.05, zc)
            strip("mullion", glass, (s0 + s1) / 2 - 0.12, (s0 + s1) / 2 + 0.12, dg - 0.05, zb2, dg - 0.05, zc)
            # (The rail across the glass at the height of a hand.)
            strip("mullion", glass, s0, s1, dg - 0.06, zb2 + 3.4, dg - 0.06, zb2 + 3.6)
        accent = SRNG.random() < 0.22
        bands("suiteAccent" if accent else "suiteWall", samples(u0, u1, 4.0), db, zc, db, zb2, 3)
        # The counter along the back wall, 3.2 ft high, 2 deep; its top.
        b0, b1 = back[0] + (s0 / glass[-1]) * back[-1], back[0] + (s1 / glass[-1]) * back[-1]
        strip("counter", back, b0 + 1.0, b1 - 1.0, db - 2.0, zb2 + 3.2, db - 2.0, zb2)
        strip("counterTop", back, b0 + 1.0, b1 - 1.0, db, zb2 + 3.2, db - 2.0, zb2 + 3.2)
        # The TV over it.
        bm = (b0 + b1) / 2
        strip("tv", back, bm - 1.9, bm + 1.9, db - 0.06, min(zb2 + 7.0, zc - 0.4), db - 0.06, min(zb2 + 4.9, zc - 2.5))
        # Its lights: two rows of downlights.
        half = SRNG.random() < 0.12
        lit = 0
        for row, dd in enumerate((dg + 3.5, dg + 8.5)):
            for j in range(4):
                if half and (j + row) % 2:
                    continue
                uc = u_at(glass, s0 + w * (j + 0.5) / 4)
                du = feet_to_u(uc, dd, 0.35)
                band("suiteLight", [uc - du, uc + du], dd - 0.35, zc - 0.05, dd + 0.35, zc - 0.05)
                lit += 1
        SUITE_ROOMS.append((upper, s0, s1, accent, lit))
        # (For the bake: the light of its downlights, a panel under its
        # ceiling shining down.)
        um = u_at(glass, (s0 + s1) / 2)
        x, y, _ = P(um, dg + depth / 2, 0)
        SUITE_LAMPS.append((x, y, zc - 0.3, lit / 8, None))
        # And the lights washing its back wall, from over the glass.
        x, y, _ = P(um, dg + 1.5, 0)
        SUITE_LAMPS.append((x, y, zc - 0.4, lit / 8, P(um, db, zb2 + 4.0)))


for sl in SLS:
    suites(sl, "ribbon")
RIBBON = SPEC.get("RIBBON", True)
PA = SPEC.get("PARAPET")
TVS = []  # (x, y, z, the way it faces): see the concourse's TVs
# (END_TOPS - the Pan American Center's: no upper deck behind the baskets
# (UPPER_WRAP), the wall over the lower bowl's top there each end's own:
# "suites" - a row of boxes over the walkway, a white front, two rows of
# seats out in front of the glass, the ribbon board along the slab over
# them, a white band over it - or "pictures"; over either a wall of framed
# pictures up to PICTURES["high"] over the walkway, the dark over it.
# CROSS_DOORS: round the rest the wall behind the cross aisle up to the
# upper deck in the school's color (trim), the concourse's doors in it -
# at these x along each side, and in the middle of each corner - door_w
# wide, door_h high.)
END_TOPS = SPEC.get("END_TOPS", {})
CW = SPEC.get("CROSS_DOORS")
END_SIDES = []  # (u, d, z): the wall's end there, its top
END_SUITE_SEATS = []  # (d, z, the run): one row of seats along it
ZEND_PIC = None
if not SLS and CW:
    PIC = SPEC.get("PICTURES", {})
    ZEND_PIC = True
    _ends = {"right": UPPER_HOLES[0], "left": UPPER_HOLES[1]} if UPPER_HOLES else {}
    _suite_holes = [_ends[k] for k, v in END_TOPS.items() if v == "suites"]
    _dw, _dh = CW.get("door_w", 7.0), CW.get("door_h", 8.0)
    _doors = [f(x) for x in CW.get("x", ()) for f in (u_of_x_far, u_of_x_near)]
    if CW.get("corner"):
        _doors += [SEG_U[i] + sg[1] / 2 for i, sg in enumerate(SEGS) if sg[0] == "arc"]
    _door_holes = [(u, feet_to_u(u, DB, _dw / 2)) for u in _doors]
    for run in cut(ALL, [(c + k, hw) for c, hw in _suite_holes for k in (-L, 0.0, L)]):
        if ZU - ZW < 0.5:
            continue  # (UPPER_FRONT: the upper deck's own front the wall.)
        for r2 in cut(run, _door_holes):
            band("trim", r2, DB, ZW, DB, ZU)
        band("fascia", run, DB, ZU - 0.4, DB, ZU)
    for u, hu in _door_holes:
        # The door: in 3 ft to the concourse's lit wall, its sides, the
        # wall over it.
        us = [u - hu, u + hu]
        band("trim", us, DB, ZW + _dh, DB, ZU)
        band("concrete", us, DB, ZW, DB + 3.0, ZW)
        band("tunnelWall", us, DB + 3.0, ZW + _dh, DB, ZW + _dh)
        band("concourse", us, DB + 3.0, ZW, DB + 3.0, ZW + _dh)
        for e in us:
            side_poly("tunnelWall", e, [(DB, ZW), (DB + 3.0, ZW), (DB + 3.0, ZW + _dh), (DB, ZW + _dh)])
        (_, _), (nx, ny), _ = base(u)
        x, y, _ = P(u, DB - 0.3, 0)
        EXITS.append((x, y, ZW + _dh + 0.9, -nx, -ny))
    for c, hw in _suite_holes:
        # (The boxes, open to the floor as Alex's photo has them: a white
        # front, three rows of seats stepping up inside each, the room
        # behind level with the last - its counter and TV - walls of the
        # school's color between them; the slab over them, its face the
        # ribbon board, a white band over that.)
        a, b = c - hw, c + hw
        run = samples(a, b, 4.0)
        zb = ZW
        za = zb + 1.0
        BX = [DB + 0.6 + k * 2.9 for k in range(4)]  # the box rows' backs
        BZ = [za + k * 1.7 for k in range(3)]
        zb2 = BZ[-1] + 1.7
        dg = BX[-1]
        zc = zb2 + 9.0
        db = dg + SUITE_DEPTH
        band("panel", run, DB, zb, DB, za + 3.0)
        band("panel", run, DB, za + 3.0, DB + 0.6, za + 3.0)
        band("trim", run, DB + 0.3, za + 3.0, DB + 0.3, za + 3.3)
        band("tread", run, DB + 0.6, za, BX[1], za)
        for k in range(1, 3):
            band("riser", run, BX[k], BZ[k - 1], BX[k], BZ[k])
            band("tread", run, BX[k], BZ[k], BX[k + 1], BZ[k])
            END_SUITE_SEATS.append((BX[k] - 1.1, BZ[k - 1], (a, b)))
        END_SUITE_SEATS.append((BX[3] - 1.1, BZ[2], (a, b)))
        band("riser", run, BX[3], BZ[2], BX[3], zb2)
        bands("suiteFloor", run, db, zb2, dg, zb2, 4)
        bands("suiteCeil", run, DB, zc, db, zc, 5)
        band("fascia", run, DB, zc, DB, zc + 0.4)
        band("ribbon", [a] + [u for u in RIB_ALL if a < u < b] + [b], DB, zc + 0.4, DB, zc + 3.8, period=BOARD_P)
        band("panel", run, DB, zc + 3.8, DB, zc + 8.0)
        rooms(dg, zb2, zc, False, span=(a, b), width=(b - a) / 6.0, open_front=True)
        # The walls between the boxes, from the front to the rooms.
        for j in range(7):
            e = a + (b - a) * j / 6
            side_poly("trim" if 0 < j < 6 else "panel", e, [(DB, zb), (dg, zb), (dg, zc), (DB, zc)])
        RIBBON_END = (zc + 0.4, zc + 3.8)
        END_Z0 = zc + 8.0
    for k, v in END_TOPS.items():
        c, hw = _ends[k]
        run = samples(c - hw, c + hw, 4.0)
        z0 = END_Z0 if v == "suites" else ZU
        dp = DB
        z1 = z0 + PIC.get("high", 11.0)
        band("panel", run, dp, z0, dp, z1)
        # The pictures: tall frames in a row, a gap between.
        _run = run_at(dp - 0.06)
        s_a, s_b = float(np.interp(c - hw, _US, _run)), float(np.interp(c + hw, _US, _run))
        n = int((s_b - s_a) / PIC.get("every", 5.5))
        w = (s_b - s_a) / max(1, n)
        for j in range(n):
            s0 = s_a + j * w + 0.75
            strip("concrete", _run, s0, s0 + w - 1.5, dp - 0.06, z0 + 1.5, dp - 0.06, z1 - 1.5)
        band("fascia", run, dp, z1, dp, z1 + 1.0)
        band("black", run, dp, z1 + 1.0, dp + 30, ZROOF)
        # (Round behind it at each end, past the end of the upper deck.)
        for e in (run[0] + feet_to_u(run[0], dp, 0.05), run[-1] - feet_to_u(run[-1], dp, 0.05)):
            END_SIDES.append((e, dp, z1 + 1.0))
if DECKS:
    pass  # (All of it in decks.py.)
elif not SLS and PA:
    # (PARAPET - Redbird Arena's: behind the walkway a white parapet, `h`
    # high, a gap `gap` ft across at each aisle - its steps on up through
    # it - and a tan column at the middle of each section; behind it the
    # concourse, `deep`, open to the bowl `open` ft over the parapet, under
    # the upper deck. Its face the ribbon board, the upper deck's front -
    # its band of FRONT_MAT - over that.)
    ZPT = ZW + PA["h"]
    ZCC = ZPT + PA["open"]  # the concourse's ceiling
    DCC = DB + PA["deep"]
    _pgaps = [(a + k, feet_to_u(a, DB, PA["gap"] / 2)) for a in AISLES for k in (-L, 0.0, L)]
    for run in cut(ALL, _pgaps):
        band("panel", run, DB, ZW, DB, ZPT)
        band("panel", run, DB, ZPT, DB + 0.7, ZPT)
        band("panel", run, DB + 0.7, ZPT, DB + 0.7, ZW)
    for i, a in enumerate(AISLES):
        b = AISLES[(i + 1) % len(AISLES)] + (L if i + 1 == len(AISLES) else 0)
        m = ((a + b) / 2) % L
        COLUMNS.append((m, ZW, ZCC, DB + 0.9, 1.1))
    bands("concrete", ALL, DB, ZW, DCC, ZW, 3)
    band("concourse", ALL, DCC, ZW, DCC, ZCC)
    bands("black", ALL, DCC, ZCC, DB, ZCC, 3)
    band("black", ALL, DB, ZCC, DB, ZCC + 0.3)
    band("ribbon", RIB_ALL, DB, ZCC + 0.3, DB, ZCC + 3.5, period=BOARD_P)
    band("black", ALL, DB, ZCC + 3.5, DB, ZCC + 3.7)
    band(SPEC.get("FRONT_MAT", "fascia"), ALL, DB, ZCC + 3.7, DB, ZU)
    # The TVs hung along its ceiling, one a section, facing the bowl.
    _run = run_at(DB + 2.0)
    for sft in np.arange(20.0, _run[-1], 40.0):
        u = u_at(_run, sft)
        (_, _), (nx, ny), _ = base(u)
        x, y, _ = P(u, DB + 2.0, 0)
        TVS.append((x, y, ZCC - 1.4, -nx, -ny))
elif SPEC.get("BALCONY"):
    pass  # (Cameron Indoor's: the upper deck's front is its face - see BALCONY.)
elif not SLS and SPEC.get("CROSS_WALL") == "plain":
    # (CROSS_WALL "plain" - Chaifetz Arena's: no ribbon along the cross
    # aisle, only the upper deck's grey front over it.)
    band("alum", ALL, DB, ZW, DB, ZU)
elif not SLS and not RIBBON:
    # (RIBBON False - the Maravich Center's: no ribbon board round the
    # bowl. The wall at the back of the walkway dark, a stripe of the
    # school's color along its foot (WALL_STRIPE: from, to over the
    # walkway); a small board on it over each corner (CORNER_BOARDS: its
    # width and height, how far round the corner its middle is - 0 to 1).)
    _top = T2_ZB if T2 else ZU
    _st = SPEC.get("WALL_STRIPE")
    if _st:
        band("fascia", ALL, DB, ZW, DB, ZW + _st[0])
        band("trim", ALL, DB, ZW + _st[0], DB, ZW + _st[1])
        band("fascia", ALL, DB, ZW + _st[1], DB, _top)
    else:
        band("fascia", ALL, DB, ZW, DB, _top)
    _cb = SPEC.get("CORNER_BOARDS")
    if _cb:
        _w, _h, _f = _cb
        _run = run_at(DB - 0.15)
        for i, sg in enumerate(SEGS):
            if sg[0] != "arc":
                continue
            for f in (_f, 1 - _f):
                uc = SEG_U[i] + sg[1] * f
                sc = float(np.interp(uc, _US, _run))
                us = samples(u_at(_run, sc - _w / 2), u_at(_run, sc + _w / 2), 1.0)
                z0 = ZW + (_top - ZW - _h) / 2
                band("black", us, DB - 0.05, z0 - 0.2, DB - 0.05, z0 + _h + 0.2)
                band("ribbon", us, DB - 0.15, z0, DB - 0.15, z0 + _h, period=BOARD_P)
elif not SLS and not CW and not UF:
    # (No suites: the cross aisle's back wall up to the upper deck's front,
    # a ribbon board along it.)
    band("fascia", ALL, DB, ZW, DB, ZW + 0.4)
    band("ribbon", RIB_ALL, DB, ZW + 0.4, DB, ZW + 3.8, period=BOARD_P)
    band("fascia", ALL, DB, ZW + 3.8, DB, T2_ZB if T2 else ZU)
T2_STEPS = []  # (aisle u, row): see the aisles' steps
if T2:
    # The tier: its front rail over the ribbon, the treads and risers.
    band("rail", ALL, DB + 0.3, max(T2_ZB, SL1["zc"] + 0.4 + RIB_H) if SUITES else T2_ZB, DB + 0.3, T2_ZB + 2.8)
    band("tread", ALL, DB, T2_ZB, TD[0], T2_ZB)
    band("riser", ALL, TD[0], T2_ZB, TD[0], TZ[0])
    for r in range(TR):
        band("tread", ALL, TD[r], TZ[r], TD[r + 1], TZ[r])
        band("riser", ALL, TD[r + 1], TZ[r], TD[r + 1], TZ[r + 1] if r + 1 < TR else T2_ZW)
    for a in MID_AISLES:
        for r in range(TR - 1):
            dm = TD[r] + TRD * 0.5 + 0.2
            us = arc_us(a, AW / 2, (dm + TD[r + 1]) / 2)
            band("concrete", us, dm, TZ[r] + TRISE / 2, TD[r + 1], TZ[r] + TRISE / 2)
            band("riser", us, dm, TZ[r], dm, TZ[r] + TRISE / 2)
            band("stepLight", arc_us(a, 0.2, dm), dm - 0.02, TZ[r] + 0.05, dm - 0.02, TZ[r] + 0.25)
    # The walkway behind it, the boxes' glass, the slab over them and its
    # face - the second ribbon board.
    # (Without boxes: the walkway is the upper deck's - see UFRONT.)
if T2 and T2_BOXES:
    band("tread", ALL, TD[TR], T2_ZW, T2_DG, T2_ZW)
    band("glass", ALL, T2_DG, T2_ZW, T2_DG, T2_ZC)
    bands("suiteFloor", ALL, T2_DG + SUITE_DEPTH, T2_ZW, T2_DG, T2_ZW, 4)
    bands("suiteCeil", ALL, T2_DG, T2_ZC, T2_DG + SUITE_DEPTH, T2_ZC, 4)
    rooms(T2_DG, T2_ZW, T2_ZC, True)
    band("fascia", ALL, DBU, T2_ZC, T2_DG, T2_ZC)
    band("fascia", ALL, DBU, T2_ZC, DBU, T2_ZC + 0.4)
    band("ribbon", RIB_ALL, DBU, T2_ZC + 0.4, DBU, T2_ZC + 0.4 + RIB_H, period=BOARD_P)
    if SLAB > RIB_H + 0.4:
        band("fascia", ALL, DBU, T2_ZC + 0.4 + RIB_H, DBU, ZU)
    else:
        parapet(DBU, T2_ZC)
    for a in MID_AISLES:
        COLUMNS.append((a, T2_ZW, T2_ZC, T2_DG - 0.9))
    # (Downlights in the slab over the walkway.)
    _run = run_at(TD[TR] + 3.0)
    for sft in np.arange(6.0, _run[-1], 12.0):
        uc = u_at(_run, sft)
        du = feet_to_u(uc, TD[TR] + 3.0, 0.3)
        band("suiteLight", [uc - du, uc + du], TD[TR] + 2.7, T2_ZC - 0.05, TD[TR] + 3.3, T2_ZC - 0.05)
    for sft in np.arange(12.0, _run[-1], 24.0):
        x, y, _ = P(u_at(_run, sft), TD[TR] + 3.0, 0)
        SUITE_LAMPS.append((x, y, T2_ZC - 0.3, 0.6, None))
# The ribbon boards' heights (the game's score goes on the first): the
# suites' slabs, or the cross aisle's.
RIBBONS = [(sl["zc"] + 0.4, sl["zc"] + 0.4 + RIB_H) for sl in SLS] or ([(ZCC + 0.3, ZCC + 3.5)] if PA else [RIBBON_END] if END_SUITE_SEATS else [(ZW + 0.4, ZW + 3.8)])
if T2 and T2_BOXES:
    RIBBONS = [RIBBONS[0], (T2_ZC + 0.4, T2_ZC + 0.4 + RIB_H)]
if not SLS and not RIBBON:
    # (None: the game puts no score on it - see bowlGl.ts scoreCorners.)
    RIBBONS = [(ZW + 0.4, ZW + 0.4)]
RIBBONS = (RIBBONS * 2)[:2]
if DECKS:
    # (A building with one ribbon: that one twice, as above.)
    RIBBONS = (DECKS["at"]["ribbons"] * 2)[:2]
if UF:
    # (None: the game puts no score on one - see bowlGl.ts scoreCorners.)
    RIBBONS = [(ZW, ZW), (ZW, ZW)]

# ---- The upper deck ----
# Its tunnels: one at the foot of each section, halfway between its
# aisles - a trench in through its first rows from the walkway along its
# front, under the rows over it out to the lit concourse behind (as the
# lower bowl's). From the top row a fan goes down the aisle's steps to the
# walkway, along it and out.
# (VOM_ROW - Cameron Indoor's: each tunnel comes out at that row, the rows
# in front of it whole; its floor that row's tread. VOM_BESIDE: each beside
# an aisle, its near edge so far along from the aisle's middle, rather than
# halfway between two.)
V0 = SPEC.get("VOM_ROW", 0)
U_T1 = V0 + SPEC.get("VOM_ROWS", 4)  # rows V0 to U_T1 - 1 cut for it
VW = SPEC.get("VOM_W", 8.0)
ZVF = UZ[V0 - 1] if V0 else ZU  # its floor
VOM_BESIDE = SPEC.get("VOM_BESIDE")
# (The upper deck's aisles' steps start over a tunnel's mouth if each is
# at the foot of one - see VOMS "aisles".)
U_STEP0 = U_T1 if SPEC.get("VOMS") == "aisles" else 0
# (VOM_FACE - Mackey's: the mouth's sides and the face over it light.)
VOM_FACE = SPEC.get("VOM_FACE", "tunnelWall")
VOMS = []  # (u of its middle, half its width in u)
VOM_SEATS = []  # (the same, with a little room either side for the seats)


def u_walk(u, d, ft):
    # The u so many feet on along a row as far out as d (back, if ft is
    # less than 0) - round the end of a straight into a corner too, where
    # a step of u is a foot of the straight but many of the corner.
    step = 0.01 if ft >= 0 else -0.01
    gone, last = 0.0, P(u, d, 0)
    while gone < abs(ft):
        u += step
        p = P(u, d, 0)
        gone += math.hypot(p[0] - last[0], p[1] - last[1])
        last = p
    return u


for i, a in enumerate(UPPER_AISLES):
    if VOM_BESIDE is not None:
        lo = u_walk(a, UD[V0 + 2], VOM_BESIDE)
        hi = u_walk(lo, UD[V0 + 2], VW)
        VOMS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
        lo, hi = u_walk(lo, UD[V0 + 2], -0.8), u_walk(hi, UD[V0 + 2], 0.8)
        VOM_SEATS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
        continue
    b = UPPER_AISLES[(i + 1) % len(UPPER_AISLES)] + (L if i + 1 == len(UPPER_AISLES) else 0)
    # (Halfway between them in feet along the row, not in u: a section
    # half on a straight, half round a corner, is most of its length
    # round the corner.)
    n = 200
    run = [P(a + (b - a) * k / n, UD[2], 0) for k in range(n + 1)]
    lens = np.cumsum([0.0] + [math.hypot(q[0] - p[0], q[1] - p[1]) for p, q in zip(run, run[1:])])
    k = int(np.searchsorted(lens, lens[-1] / 2))
    mid = a + (b - a) * k / n
    # (VOMS "aisles" - Mackey's: each tunnel at the foot of an aisle, the
    # aisle's steps on up from over its mouth.)
    if SPEC.get("VOMS") == "aisles":
        mid = a
    lo, hi = u_walk(mid, UD[2], -VW / 2), u_walk(mid, UD[2], VW / 2)
    VOMS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
    lo, hi = u_walk(lo, UD[2], -0.8), u_walk(hi, UD[2], 0.8)
    VOM_SEATS.append((((lo + hi) / 2) % L, (hi - lo) / 2))


def wrapped(holes):
    # (A hole across the path's start cut at both its ends.)
    return [(c + k, hw) for c, hw in holes for k in (-L, 0.0, L)]


# (PORTALS - the Maravich Center's portals, off the walkway along the upper
# deck's front, where its chart's letters are: x along both sides, yl / yr
# across the ends, `corner` (how far round each corner, 0 to 1).)
_VA = SPEC.get("PORTALS")
if _VA:
    VOMS, VOM_SEATS = [], []
    _vu = [f(x) for x in _VA.get("x", ()) for f in (u_of_x_far, u_of_x_near)]
    _vu += [u_of_y_left(y) for y in _VA.get("yl", ())] + [u_of_y_right(y) for y in _VA.get("yr", ())]
    _vu += [SEG_U[i] + sg[1] * f for i, sg in enumerate(SEGS) if sg[0] == "arc" for f in _VA.get("corner", ())]
    for mid in _vu:
        lo, hi = u_walk(mid, UD[2], -VW / 2), u_walk(mid, UD[2], VW / 2)
        VOMS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
        lo, hi = u_walk(lo, UD[2], -0.8), u_walk(hi, UD[2], 0.8)
        VOM_SEATS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
# (VOMS False - a real building whose upper deck has no tunnels at its
# front: the way in is the concourse behind its top row.)
if SPEC.get("VOMS") is False or DECKS:
    VOMS, VOM_SEATS = [], []
# (VOM_AT "lower" - Chaifetz Arena's: its upper deck's ways in at the head
# of each of the lower bowl's aisles, not halfway along its own sections.)
if SPEC.get("VOM_AT") == "lower":
    VOMS, VOM_SEATS = [], []
    for a in AISLES:
        lo, hi = u_walk(a, UD[2], -VW / 2), u_walk(a, UD[2], VW / 2)
        VOMS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
        lo, hi = u_walk(lo, UD[2], -0.8), u_walk(hi, UD[2], 0.8)
        VOM_SEATS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
VOMS = [v for v in VOMS if not in_upper_hole(v[0], VW)]
VOM_SEATS = [v for v in VOM_SEATS if not in_upper_hole(v[0], VW)]
vom_cut = wrapped(VOMS)
UPPER = [] if DECKS else cut(ALL, UPPER_HOLES) if UPPER_HOLES else [ALL]
BAL = SPEC.get("BALCONY")
BAL_PILASTERS = []  # (u): a wood pilaster up the face (made with the steel)
BAL_DOORS = []  # (u, half width ft): a door in the wall under the face
# (UR_SIDES - Chaifetz Arena's: along each side, between these x, only so
# many rows - the suites behind them - all of UR round the corners and the
# ends.)
_URS = SPEC.get("UR_SIDES")
UR_S = _URS["rows"] if _URS else UR
SIDE_HOLES = []
if _URS:
    _xa, _xb = _URS["x"]
    SIDE_HOLES = [
        ((u_of_x_far(_xa) + u_of_x_far(_xb)) / 2, (u_of_x_far(_xb) - u_of_x_far(_xa)) / 2),
        ((u_of_x_near(_xa) + u_of_x_near(_xb)) / 2, (u_of_x_near(_xa) - u_of_x_near(_xb)) / 2),
    ]


def in_sides(u):
    return any(abs(((u - c + L / 2) % L) - L / 2) < hw for c, hw in SIDE_HOLES)


def upper_runs(r, voms):
    # Where the upper deck's row r is.
    holes = (vom_cut if voms else []) + UPPER_HOLES + (SIDE_HOLES if r >= UR_S else [])
    return cut(ALL, holes) if holes else [ALL]

for run in UPPER:
    if BAL:
        # BALCONY (Cameron Indoor's): the upper deck's front a wall down to
        # the floor - under its band of the school's color (trim) a dark
        # wood wall, over it a wood parapet panelled between pilasters, a
        # wood cap on top; the walkway behind it.
        zb0, zb1 = BAL["band"]
        ztop = BAL["top"]
        bands("woodDark", run, DBU, 0.0, DBU, zb0, 2)
        band("trim", run, DBU, zb0, DBU, zb1)
        band("wood", run, DBU, zb1, DBU, ztop)
        band("wood", run, DBU - 0.15, ztop, DBU + 0.9, ztop)
        band("wood", run, DBU - 0.15, ztop - 0.35, DBU - 0.15, ztop)
        band("wood", run, DBU + 0.9, ztop, DBU + 0.9, ZU)
        band("tread", run, DBU + 0.9, ZU, UD[0], ZU)
        continue
    if LEVELS:
        # (The ribbon board its parapet; a rail on that.)
        band("rail", run, DBU + 0.2, SLS[-1]["zc"] + 3.95, DBU + 0.2, ZU + 4.2)
    elif not UF:
        _z = max(ZU + 1.6, RIBBONS[1][1] if SLAB < 4.2 else 0.0)
        if SLAB >= 4.2:
            band("green" if BOXES else SPEC.get("FRONT_MAT", "fascia"), run, DBU, ZU, DBU, _z)
        band("rail", run, DBU, _z, DBU, ZU + SPEC.get("FRONT_RAIL", 4.2))
    band("tread", run, DBU, ZU, UD[0], ZU)
if BAL:
    _run = run_at(DBU)
    BAL_PILASTERS = [u_at(_run, sft) for sft in np.arange(BAL["pilaster"] / 2, _run[-1], BAL["pilaster"])]
    # (Its doors: a dark opening at the foot of the wall, so wide, at each
    # of these - along the ends, y.)
    for y in BAL.get("doors", ()):
        for f in (u_of_y_left, u_of_y_right):
            BAL_DOORS.append((f(y), BAL.get("doorW", 6.0) / 2))
    for u, hw in BAL_DOORS:
        us = arc_us(u, hw, DBU)
        band("black", us, DBU - 0.06, 0.0, DBU - 0.06, BAL.get("doorH", 8.0))
for run in [] if DECKS else cut(ALL, (vom_cut if not V0 else []) + UPPER_HOLES):
    band("fascia" if UF else "riser", run, UD[0], ZU, UD[0], UZ[0])
    if UF:
        pipe_rail(run, UD[0] + 0.3, UZ[0], 2.6)
    elif UZ[0] - ZU > 2.0:
        # (A first row well up over the walkway - UZ0: a rail along its
        # front.)
        band("rail", run, UD[0] + 0.25, UZ[0], UD[0] + 0.25, UZ[0] + 2.6)
for r in range(UR):
    for run in upper_runs(r, V0 <= r < U_T1):
        band("tread", run, UD[r], UZ[r], UD[r + 1], UZ[r])
    if r + 1 < UR:
        for run in upper_runs(r + 1, r < U_T1):
            band("riser", run, UD[r + 1], UZ[r], UD[r + 1], UZ[r + 1])
# (Where the sides' rows stop, the rows round the end over them closed off
# at their side, row by row, down to the sides' last tread.)
for c, hw in SIDE_HOLES:
    for e in (c - hw, c + hw):
        for r in range(UR_S, UR):
            side_poly("concrete", e, [(UD[r], UZ[UR_S - 1]), (UD[r + 1], UZ[UR_S - 1]), (UD[r + 1], UZ[r]), (UD[r], UZ[r])])
UDT1 = UD[min(U_T1, len(UD) - 1)]
UDBACK = UDT1 + 12.0
UZCEIL = UZ[min(U_T1, len(UZ) - 1)] - 0.5
PORTAL_LAMPS = []  # (where, what it lights, size, kind)
VOM_RAILS = []  # (from, to, radius): made with the rest of the steel
for v, hu in VOMS:
    us = [v - hu, v + hu]
    # Its floor (the walkway's, on in under the rows), ceiling, the
    # concourse's lit wall across its end, its sides - in pieces, each lit
    # at its own corners.
    bands("tunnelFloor", us, UD[V0], ZVF, UDBACK, ZVF, 4)
    bands("tunnelWall", us, UDT1, UZCEIL, UDBACK, UZCEIL, 3)
    band("concourse", us, UDBACK, ZVF, UDBACK, UZCEIL)
    for e in us:
        for r in range(V0, U_T1):
            side_poly(VOM_FACE, e, [(UD[r], ZVF), (UD[r + 1], ZVF), (UD[r + 1], UZ[r]), (UD[r], UZ[r])])
        for k in range(3):
            d0, d1 = UDT1 + (UDBACK - UDT1) * k / 3, UDT1 + (UDBACK - UDT1) * (k + 1) / 3
            side_poly("tunnelWall", e, [(d0, ZVF), (d1, ZVF), (d1, UZCEIL), (d0, UZCEIL)])
    # The face over its mouth: the riser of the row over it down to its
    # ceiling. A light strip down its ceiling, an EXIT sign hung just inside.
    band(VOM_FACE if VOM_FACE != "tunnelWall" else "riser", us, UDT1, UZCEIL, UDT1, UZ[U_T1])
    band("tunnelLight", arc_us(v, 0.5, UDT1 + 4), UDT1 + 3, UZCEIL - 0.05, UDBACK - 1, UZCEIL - 0.05)
    (_, _), (nx, ny), _ = base(v)
    x, y, _ = P(v, UDT1 + 0.45, 0)
    EXITS.append((x, y, UZCEIL - 0.55, -nx, -ny))
    # Railings: along each side of the trench, a foot in from its edge on
    # the rows beside it, and across the top of its mouth in front of the
    # row over it.
    for e in (u_walk(v - hu, UD[2], -0.35), u_walk(v + hu, UD[2], 0.35)):
        pts = [P(e, UD[r] + URD * 0.5, UZ[r] + RAIL_H) for r in range(V0, U_T1)]
        pts.append(P(e, UDT1 + 0.35, UZ[U_T1] + RAIL_H))
        for p, q in zip(pts, pts[1:]):
            VOM_RAILS.append((p, q, 0.07))
        for r, p in zip(list(range(V0, U_T1)) + [U_T1], pts):
            if r in (V0, V0 + 2, U_T1):
                VOM_RAILS.append(((p[0], p[1], UZ[r]), p, 0.06))
    a, b = P(v - hu, UDT1 + 0.35, UZ[U_T1] + RAIL_H), P(v + hu, UDT1 + 0.35, UZ[U_T1] + RAIL_H)
    VOM_RAILS.append((a, b, 0.07))
    m = P(v, UDT1 + 0.35, UZ[U_T1] + RAIL_H)
    VOM_RAILS.append(((m[0], m[1], UZ[U_T1]), m, 0.06))
    # (Its light: down the passage, on the concourse's wall, out of its
    # mouth over the walkway.)
    PORTAL_LAMPS.append((P(v, (UD[V0] + UDBACK) / 2, UZCEIL - 0.3), P(v, (UD[V0] + UDBACK) / 2, ZVF), (2.0, 6.0), "down"))
    PORTAL_LAMPS.append((P(v, UDBACK - 1.5, UZCEIL - 0.8), P(v, UDBACK, ZVF + 2.0), (4.0, 1.0), "wall"))
    PORTAL_LAMPS.append((P(v, UD[V0 + 1], UZCEIL - 0.5), P(v, DBU - 6, ZVF - 4), (4.0, 2.0), "out"))
# The back wall behind the top row, up to the roof.
DTOP = UD[UR]
ZP = UZ[-1]
RAFTER_SEATS = []  # (how far out, the tread's height) of each row up there
RAFTER_POSTS = []  # (TOP rafters) the u of each post along its front
if DECKS:
    ZCOVE = None
elif SPEC.get("TOP") == "rafters":
    # TOP "rafters" (TD Garden's Level 9, as Alex's photos have it): behind
    # the last row a step up to a bar along a rail (stools along it), the
    # dark back wall behind it with a tan pilaster at each aisle. Over it,
    # cantilevered out over the Balcony's last rows, the Rafters' floor - a
    # dark underside with downlights, a dark green front - and on it a row
    # of leather benches behind a glass rail between dark square posts, the
    # glass studios behind them. Over that a tan slatted canopy, out past
    # its front, washed green from the posts' tops; its edge a lighter tan
    # band, stepping up to the open roof.
    ZBAR = ZP + 1.2
    DBAR = DTOP + 9.0
    ZR = ZP + 10.5  # the Rafters' floor
    ZUND = ZR - 1.5  # the underside of its slab
    DRF = DTOP - 5 * URD  # its front, out over the last five rows
    DRG = DRF + 9.0  # the studios' glass
    ZCAN = ZR + 10.5  # the canopy's underside
    DCF = DRF - 6.0  # the canopy's front
    band("riser", ALL, DTOP, ZP, DTOP, ZBAR)
    band("tread", ALL, DTOP, ZBAR, DBAR, ZBAR)
    band("counter", ALL, DTOP + 0.9, ZBAR, DTOP + 0.9, ZBAR + 3.4)
    band("counterTop", ALL, DTOP + 0.3, ZBAR + 3.4, DTOP + 1.6, ZBAR + 3.4)
    band("fascia", ALL, DBAR, ZBAR, DBAR, ZUND)
    # The slab's underside, from the back wall out to its front.
    bands("fascia", ALL, DRF, ZUND, DBAR, ZUND, 6)
    # Its front, the curb over the floor, the glass rail.
    band("green", ALL, DRF, ZUND, DRF, ZR + 1.0)
    band("green", ALL, DRF, ZR + 1.0, DRF + 0.6, ZR + 1.0)
    band("rail", ALL, DRF + 0.3, ZR + 1.0, DRF + 0.3, ZR + 3.6)
    band("tread", ALL, DRF, ZR, DRG, ZR)
    # The benches along the front: the cushion's top and front, the back.
    band("leather", ALL, DRF + 0.9, ZR + 1.25, DRF + 3.1, ZR + 1.25)
    band("leather", ALL, DRF + 0.9, ZR, DRF + 0.9, ZR + 1.25)
    band("leather", ALL, DRF + 3.1, ZR + 1.25, DRF + 3.1, ZR + 3.3)
    band("leather", ALL, DRF + 3.1, ZR + 3.3, DRF + 3.6, ZR + 3.3)
    band("glass", ALL, DRG, ZR, DRG, ZR + 9.5)
    bands("suiteFloor", ALL, DRG + 14.0, ZR, DRG, ZR, 4)
    bands("suiteCeil", ALL, DRG, ZR + 9.5, DRG + 14.0, ZR + 9.5, 4)
    rooms(DRG, ZR, ZR + 9.5, True)
    band("fascia", ALL, DRG, ZR + 9.5, DRG, ZCAN)
    # The canopy: slats from over the studios out past the front; its edge.
    bands("slats", ALL, DCF, ZCAN, DRG, ZCAN, 6)
    band("tanEdge", ALL, DCF, ZCAN, DCF, ZCAN + 2.2)
    band("tanEdge", ALL, DCF, ZCAN + 2.2, DCF + 5.0, ZCAN + 6.0)
    band("black", ALL, DCF + 5.0, ZCAN + 6.0, DTOP + 35, ZROOF)
    # (The downlights under the slab, two rows; the posts are made with the
    # steel, once box() is.)
    for dd in (DRF + 3.0, DRF + 9.0):
        _run = run_at(dd)
        for sft in np.arange(5.0, _run[-1], 10.0):
            uc = u_at(_run, sft)
            du = feet_to_u(uc, dd, 0.3)
            band("suiteLight", [uc - du, uc + du], dd - 0.3, ZUND - 0.05, dd + 0.3, ZUND - 0.05)
    _bar = run_at(DTOP + 5.0)
    for sft in np.arange(12.0, _bar[-1], 24.0):
        x, y, _ = P(u_at(_bar, sft), DTOP + 5.0, 0)
        SUITE_LAMPS.append((x, y, ZUND - 0.3, 0.6, None))
    _front = run_at(DRF + 0.6)
    RAFTER_POSTS = [u_at(_front, sft) for sft in np.arange(7.0, _front[-1], 14.0)]
    RAFTER_SEATS += [(DTOP + 3.2, ZBAR), (DRF + 2.3, ZR - 0.2)]
    ZCOVE = None
elif SPEC.get("TOP") == "soffit":
    # TOP "soffit" (the Kohl Center's): the top rows end at a wall of grey
    # block (BRICK), the concourse's doors in it at each aisle; over the
    # last few rows a dark soffit, downlights in it, its front a dark band;
    # over that the dark up to the roof.
    SOF = SPEC.get("SOFFIT", {})
    DSF = DTOP - SOF.get("over", 3) * URD
    ZSF = ZP + SOF.get("high", 10.5)
    for run in UPPER:
        band("brick", run, DTOP, ZP, DTOP, ZSF)
    bands("fascia", ALL, DSF, ZSF, DTOP, ZSF, 3)
    band("fascia", ALL, DSF, ZSF, DSF, ZSF + 2.5)
    band("black", ALL, DSF, ZSF + 2.5, DTOP + 30, ZROOF)
    # The doors: a dark opening at each aisle's top, an EXIT over it.
    for a in UPPER_AISLES:
        us = arc_us(a, 2.6, DTOP)
        band("black", us, DTOP - 0.04, ZP, DTOP - 0.04, ZP + 7.2)
        (_, _), (nx, ny), _ = base(a)
        x, y, _ = P(a, DTOP - 0.3, 0)
        EXITS.append((x, y, ZP + 8.0, -nx, -ny))
    _run = run_at((DSF + DTOP) / 2)
    for sft in np.arange(5.0, _run[-1], 10.0):
        uc = u_at(_run, sft)
        du = feet_to_u(uc, (DSF + DTOP) / 2, 0.3)
        band("suiteLight", [uc - du, uc + du], (DSF + DTOP) / 2 - 0.3, ZSF - 0.05, (DSF + DTOP) / 2 + 0.3, ZSF - 0.05)
    for sft in np.arange(10.0, _run[-1], 20.0):
        x, y, _ = P(u_at(_run, sft), (DSF + DTOP) / 2, 0)
        SUITE_LAMPS.append((x, y, ZSF - 0.3, 0.6, None))
    ZCOVE = None
elif SPEC.get("TOP") == "gym":
    # TOP "gym" (Cameron Indoor's): behind the top row the building's own
    # wall, plastered, straight up to the ceiling (the roof's frames come
    # down it - see ROOF "frames"); a step up behind the last row.
    for run in UPPER:
        band("riser", run, DTOP, ZP, DTOP, ZP + 0.6)
        band("tread", run, DTOP, ZP + 0.6, DTOP + 2.0, ZP + 0.6)
        bands("plaster", run, DTOP + 2.0, ZP + 0.6, DTOP + 2.0, ZROOF, 4)
    ZCOVE = None
elif SHELL:
    # (The top row's back wall, dark, up to where the dome springs from it.)
    for run in UPPER:
        bands("fascia", run, DTOP, ZP, DTOP, ZP + SHELL["wall"], 2)
    ZCOVE = None
elif RIBDOME:
    # Behind the last row a walkway, a black rail along the row's back;
    # then the dark wall up to the dome's foot.
    band("tread", ALL, DTOP, ZP, DS_, ZP)
    pipe_rail(ALL, DTOP + 0.3, ZP, 2.8)
    bands("fascia", ALL, DS_, ZP, DS_, ZS_, 3)
    ZCOVE = None
elif SPEC.get("TOP") == "dome":
    # TOP "dome" (Redbird Arena's): behind the top row a walkway, then a
    # wall in the school's color (`wall` high) behind tan columns, up to the
    # grey ring beam (`beam` deep) the roof's fabric springs from - air
    # drums hung under it, aimed in at the floor (see DOME for the roof).
    DM = SPEC["DOME"]
    DWALL = DTOP + 4.0
    ZRB = ZP + DM["wall"]  # the ring beam's underside
    ZEDGE = ZRB + DM["beam"]  # the fabric's edge
    DEDGE = DTOP + 1.0
    band("tread", ALL, DTOP, ZP, DWALL, ZP)
    bands("trim", ALL, DWALL, ZP, DWALL, ZRB, 3)
    bands("column", ALL, DWALL, ZRB, DEDGE, ZRB, 2)
    band("column", ALL, DEDGE, ZRB, DEDGE, ZEDGE)
    band("column", ALL, DEDGE, ZEDGE, DWALL + 2.0, ZEDGE)
    _run = run_at(DTOP + 1.5)
    for sft in np.arange(12.0, _run[-1], 24.0):
        COLUMNS.append((u_at(_run, sft), ZP, ZRB, DTOP + 1.5, 1.0))
    DRUMS = [u_at(_run, sft) for sft in np.arange(24.0, _run[-1], 48.0)]
    ZCOVE = None
elif SPEC.get("TOP") == "suites_ribbon":
    # TOP "suites_ribbon" (Chaifetz Arena's, Alex's photos 03, 04, 06, 10):
    # along each side (UR_SIDES) behind the last row a step up to the
    # suites - open at the front over a white parapet, a row of seats in
    # each, the rooms behind glass; round the corners and the ends the rows
    # go on to a grey wall. Over it all, out as far as the suites' front,
    # one slab right round - its face the building's only ribbon board,
    # over the ends' last rows a soffit - and over that the pale wall, its
    # steel braces before it, up to the roof.
    _ST = SPEC.get("SUITE_TOP", {})
    DS = UD[UR_S]
    ZS = UZ[UR_S - 1]
    ZSF = ZS + _ST.get("step", 1.3)  # the suites' floor
    ZSC = ZSF + _ST.get("high", 10.0)  # the slab's underside
    DSG = DS + 6.0  # the rooms' glass
    RIB0, RIB1 = ZSC + 0.2, ZSC + 0.2 + _ST.get("ribbon", 3.4)
    for c, hw in SIDE_HOLES:
        us = samples(c - hw, c + hw, 4.0)
        band("riser", us, DS, ZS, DS, ZSF)
        # The parapet: its face, its top, its back.
        band("panel", us, DS - 0.02, ZSF, DS - 0.02, ZSF + 3.4)
        band("panel", us, DS - 0.02, ZSF + 3.4, DS + 0.6, ZSF + 3.4)
        band("tread", us, DS + 0.6, ZSF, DSG, ZSF)
        band("glass", us, DSG, ZSF, DSG, ZSC)
        bands("suiteFloor", us, DSG + SUITE_DEPTH, ZSF, DSG, ZSF, 4)
        bands("suiteCeil", us, DSG, ZSC, DSG + SUITE_DEPTH, ZSC, 4)
        bands("fascia", us, DS, ZSC, DSG, ZSC, 2)
        for e in (c - hw, c + hw):
            side_poly("alum", e, [(DS, ZS), (DSG + SUITE_DEPTH, ZS), (DSG + SUITE_DEPTH, ZSC), (DS, ZSC)])
        # (A post between each suite and the next, at the parapet.)
        _gr = run_at(DS + 0.3)
        _s0, _s1 = np.interp(c - hw, _US, _gr), np.interp(c + hw, _US, _gr)
        _n = SPEC.get("SIDE_SUITES", 8)
        for k in range(_n + 1):
            COLUMNS.append((u_at(_gr, _s0 + (_s1 - _s0) * k / _n), ZSF + 3.4, ZSC, DS + 0.3))
        # The rooms, along this side only.
        rooms(DSG, ZSF, ZSC, True, span=(c - hw, c + hw), count=SPEC.get("SIDE_SUITES", 8))
    # The ends' and corners' wall, up to the slab; the slab's soffit over
    # their last rows.
    for run in cut(ALL, SIDE_HOLES):
        bands("alum", run, DTOP, ZP, DTOP, ZSC, 3)
        bands("fascia", run, DS, ZSC, DTOP, ZSC, 2)
    # The slab's face: the ribbon, a dark band over and under it.
    band("fascia", ALL, DS, ZSC, DS, RIB0)
    band("ribbon", RIB_ALL, DS, RIB0, DS, RIB1, period=BOARD_P)
    _ZF = RIB1 + _ST.get("over", 0.5)
    band("fascia", ALL, DS, RIB1, DS, _ZF)
    # Over it the pale wall up to the roof (in strips, its light baked
    # down it), its top in the dark under the deck.
    bands("alum", ALL, DS, _ZF, DS, ZROOF - 14.0, 4)
    band("black", ALL, DS, ZROOF - 14.0, DS + 30.0, ZROOF)
    RIBBONS = [(RIB0, RIB1), (RIB0, RIB1)]
    # Its braces: a column every 30 ft along it, a diagonal across each bay
    # (one way, then the other), in the steel.
    _br = run_at(DS - 0.5)
    _nb = int(_br[-1] / 30.0)
    _bu = [u_at(_br, _br[-1] * k / _nb) for k in range(_nb)]
    for k, u in enumerate(_bu):
        BRACES.append(("col", u, None, _ZF, ZROOF - 14.0))
        u2 = _bu[(k + 1) % _nb]
        BRACES.append(("diag", u, u2, _ZF, ZROOF - 14.0) if k % 2 else ("diag", u2, u, _ZF, ZROOF - 14.0))
    ZCOVE = None
else:
    # (TOP_MAT - the Pan American Center's light concrete.)
    for run in UPPER:
        band(SPEC.get("TOP_MAT", "concrete"), run, DTOP, ZP, DTOP, ZP + 14)
        band("black", run, DTOP, ZP + 14, DTOP + 30, ZROOF)
    ZCOVE = ZP + 13.5
# Where there's no upper deck (UPPER_WRAP): over the walkway's back wall a
# plain wall up to the roof, and each end of the upper deck closed - a
# wall down its side, row by row.
# END_DECK (Rupp Arena's: a stand of its own behind each basket - benches,
# straight across, far lower than the sides' upper deck - and the corners
# between open, a big screen on a post in each): `rows` of them, each `rd`
# deep and `rise` higher, the first `front` ft behind the ribbon board, the
# front row `half` ft to each side of the basket; the dark wall behind it all
# straight across too. `screen`: (feet behind the baseline, feet from the
# basket's line, wide, tall, its foot).
ED = SPEC.get("END_DECK")
END_DECK_SEATS = []
for c, hw in UPPER_HOLES:
    run = samples(c - hw, c + hw, 4.0)
    if ZEND_PIC is None and not ED:
        band("concrete", run, DBU, ZU, DBU, ZU + 14)
        band("black", run, DBU, ZU + 14, DBU + 30, ZROOF)
    for e in (c - hw, c + hw):
        side_poly("concrete", e, [(DBU, ZU), (UD[0], ZU), (UD[0], ZU + 1.6), (DBU, ZU + 1.6)])
        for r in range(UR):
            side_poly("concrete", e, [(UD[r], ZU), (UD[r + 1], ZU), (UD[r + 1], UZ[r]), (UD[r], UZ[r])])
        side_poly("concrete", e, [(DTOP, ZU), (DTOP + 30, ZU), (DTOP + 30, ZROOF), (DTOP, ZP + 14)])
for a in UPPER_AISLES:
    for r in range(U_STEP0, UR - 1):
        if r + 1 >= UR_S and in_sides(a):
            continue
        rise = UZ[r + 1] - UZ[r]
        dm = UD[r] + URD * 0.5 + 0.2
        us = arc_us(a, AW / 2, (dm + UD[r + 1]) / 2)
        band("concrete", us, dm, UZ[r] + rise / 2, UD[r + 1], UZ[r] + rise / 2)
        band("riser", us, dm, UZ[r], dm, UZ[r] + rise / 2)
        band("stepLight", arc_us(a, 0.2, dm), dm - 0.02, UZ[r] + 0.05, dm - 0.02, UZ[r] + 0.25)

# ---- The floor ----
# (Not for the game, which has its own.)
F = acc("floor" if not EXPORT else "_floor")
F.poly([(-300, -300, -0.02), (400, -300, -0.02), (400, 400, -0.02), (-300, 400, -0.02)])
# The apron: the court's color out to the stands, round at the corners.
AP = acc("apron" if not EXPORT else "_apron")
ring = [P(u, 0, -0.005) for u in samples(0, L, 2.0)[:-1]]
cxy = ((X0 + X1) / 2, (Y0 + Y1) / 2, -0.005)
for i in range(len(ring)):
    AP.poly([cxy, ring[i], ring[(i + 1) % len(ring)]])
# FLOOR_RING (the Maravich Center's: its stands further back than the
# game's own floor goes - arena.ts FLOOR_EDGE): the floor from the game's
# floor's edge out to the foot of the stands, dark, for the game.
# (Or a dict, where the stands' foot is no one line round - the State Farm
# Center's: `mat` its material, `r` the circle round the middle of the floor it
# goes out to, under them all; `under`: feet in under the game's floor's edge,
# past how round that is at its corners.)
_ring = SPEC.get("FLOOR_RING")
if isinstance(_ring, dict):
    FR = acc(_ring["mat"])
    _hx, _hy = COURT_W / 2 + 13.0 - _ring["under"], 37.0 - _ring["under"]
    # (Its bends at the rectangle's corners too, or it cuts them off.)
    # (And none so near one of those that the wedge between is a sliver: too thin
    # for its light, a dark line across the floor and the wrong light either side.)
    _cs = [math.atan2(sy * _hy, sx * _hx) % (2 * math.pi) for sx in (1, -1) for sy in (1, -1)]
    _ts = sorted({t for t in (math.radians(7.5 * k) for k in range(48)) if all(abs(t - c) > math.radians(2.0) for c in _cs)} | set(_cs))

    def _fr(t, k):
        # That way round from the middle, `k` of the way from the rectangle out.
        c, s = math.cos(t), math.sin(t)
        r = min(_hx / max(abs(c), 1e-6), _hy / max(abs(s), 1e-6))
        r += (_ring["r"] - r) * k
        return (COURT_W / 2 + r * c, 25.0 + r * s, 0.0)

    # (`steps`: where along the way out it is cut, for one whose light changes a
    # lot from the open floor to under the stands.)
    _ks = _ring.get("steps", (0.0, 0.5, 1.0))
    for a, b in zip(_ts, _ts[1:] + [_ts[0] + 2 * math.pi]):
        for k0, k1 in zip(_ks, _ks[1:]):
            FR.poly([_fr(a, k0), _fr(a, k1), _fr(b, k1), _fr(b, k0)])
elif _ring:
    _fe = (-13.0, -12.0, COURT_W + 13.0, 62.0)
    # (FLOOR_RING: its material, where it isn't the dark one.)
    FR = acc(SPEC["FLOOR_RING"] if isinstance(SPEC["FLOOR_RING"], str) else "tread")
    # (FLOOR_OUT: so many feet on past that front, under a hall's own rows.)
    _ps = [P(u, SPEC.get("FLOOR_OUT", 0.0), 0.0) for u in samples(0, L, 2.0)]
    _q = lambda p: (min(max(p[0], _fe[0]), _fe[2]), min(max(p[1], _fe[1]), _fe[3]), 0.0)
    i = 0
    while i < len(_ps) - 1:
        # (Round a corner of the game's floor, all of it from that one point:
        # as few wedges as keep to the foot of the stands. A wedge a couple
        # of feet wide is a sliver, too thin for the light baked on it to
        # come out - black cracks across the floor. FLOOR_SAG: how far one may
        # cut across the corner, more where the floor ends well under a hall's
        # rows.)
        j = i + 1
        while j < len(_ps) - 1 and _q(_ps[j + 1]) == _q(_ps[i]):
            a, b = Vector(_ps[i]), Vector(_ps[j + 1])
            if any((Vector(p) - a).cross(b - a).length > SPEC.get("FLOOR_SAG", 0.15) * (b - a).length for p in _ps[i + 1 : j + 1]):
                break
            j += 1
        FR.poly([_q(_ps[i]), _q(_ps[j]), _ps[j], _ps[i]])
        i = j
# The court picture, where the game lays it (it draws it over this too).
C = acc("court" if not EXPORT else "_court")
C.poly(
    [(-5, -2.5, 0.0), (99, -2.5, 0.0), (99, 52.5, 0.0), (-5, 52.5, 0.0)],
    [(0, 1), (1, 1), (1, 0), (0, 0)],
)

# ---- The roof: its deck on trusses across the building, purlins between
# them, the catwalk ring of court lights hung from them, speakers round it,
# the banners' pipe, the EXIT signs ----
for e, d, z in END_SIDES:
    side_poly("panel", e, [(d, ZU), (DTOP + 2, ZU), (DTOP + 2, z), (d, z)])
    side_poly("black", e, [(d, z), (DTOP + 2, z), (DTOP + 2, ZROOF), (d + 30, ZROOF)])
BX0, BX1 = X0 - DTOP - 30, X1 + DTOP + 30
BY0, BY1 = Y0 - DTOP - 30, Y1 + DTOP + 30


def face(name, pts, out):
    # A face wound to look out the way `out` points.
    a, b, c = (Vector(p) for p in pts[:3])
    if (b - a).cross(c - a).dot(Vector(out)) < 0:
        pts = list(reversed(pts))
    acc(name).poly([tuple(p) for p in pts])


def box(name, c, axes, half):
    # A closed box: its middle, its three axes (each way at right angles)
    # and how far it goes along each from the middle.
    c = Vector(c)
    A = [Vector(a).normalized() * h for a, h in zip(axes, half)]
    for k in range(3):
        i, j = (k + 1) % 3, (k + 2) % 3
        for sg in (-1, 1):
            m = c + A[k] * sg
            face(name, [m - A[i] - A[j], m + A[i] - A[j], m + A[i] + A[j], m - A[i] + A[j]], A[k] * sg)


# (END_DECK: see its comment above.)
if ED:
    _b0 = END_BACK + DBU + ED.get("front", 4.0)
    _bw = _b0 + ED["rows"] * ED["rd"] + ED.get("walk", 4.0)
    _yw = ED["half"] + 6.0
    _zt = ZU + ED.get("up", 1.0) + (ED["rows"] - 1) * ED["rise"]
    for side, (c, hw) in ((1, UPPER_HOLES[0]), (-1, UPPER_HOLES[1])):
        # The walkway from the ribbon board's parapet back to the wall, the
        # wall up to the roof: from the back of one side's upper deck to the
        # end's own, straight across, and back.
        _p = [P(c - hw, DTOP, 0)[:2], end_xy(side, _bw, 25.0 - side * _yw), end_xy(side, _bw, 25.0 + side * _yw), P(c + hw, DTOP, 0)[:2]]
        if math.hypot(_p[0][0] - _p[1][0], _p[0][1] - _p[1][1]) > math.hypot(_p[0][0] - _p[2][0], _p[0][1] - _p[2][1]):
            _p[1], _p[2] = _p[2], _p[1]

        def _out(u):
            # Where the way out from the floor at u meets that wall.
            (x, y, _), (x2, y2, _) = P(u, DBU, 0), P(u, DBU + 1.0, 0)
            best = None
            for (ax, ay), (bx, by) in zip(_p, _p[1:]):
                ex, ey, dx, dy = bx - ax, by - ay, x2 - x, y2 - y
                det = ex * dy - ey * dx
                if abs(det) < 1e-9:
                    continue
                k = ((x - ax) * dy - (y - ay) * dx) / det
                t = ((x - ax) * ey - (y - ay) * ex) / -(dx * ey - dy * ex)
                if -1e-6 <= k <= 1 + 1e-6 and t > 0 and (best is None or t < best):
                    best = t
            return P(u, DBU + (best if best is not None else DTOP - DBU), 0)

        us = samples(c - hw, c + hw, 1.0)
        # (And its two corners, each where the way out meets it.)
        for q in _p[1:3]:
            us = sorted({*us, min((c - hw + 2 * hw * i / 6000 for i in range(6001)), key=lambda u: abs((_o := P(u, DBU, 0), _n := P(u, DBU + 1.0, 0)) and (_n[0] - _o[0]) * (q[1] - _o[1]) - (_n[1] - _o[1]) * (q[0] - _o[0])) + (1e6 if (_n[0] - _o[0]) * (q[0] - _o[0]) + (_n[1] - _o[1]) * (q[1] - _o[1]) < 0 else 0))})
        pts = [(P(u, DBU, 0), _out(u)) for u in us]
        for (a0, a1), (b0, b1) in zip(pts, pts[1:]):
            for k in range(3):
                f0, f1 = k / 3, (k + 1) / 3
                q = [tuple(m[j] + (n[j] - m[j]) * f for j in (0, 1)) + (ZU,) for m, n, f in ((a0, a1, f0), (b0, b1, f0), (b0, b1, f1), (a0, a1, f1))]
                face("tread", [Vector(v) for v in q], Vector((0, 0, 1)))
            mid = Vector(((a0[0] + b0[0]) / 2 - (a1[0] + b1[0]) / 2, (a0[1] + b0[1]) / 2 - (a1[1] + b1[1]) / 2, 0))
            for z0, z1, m in ((ZU, ZU + 10.0, "concrete"), (ZU + 10.0, _zt + 10.0, "concrete"), (_zt + 10.0, ZROOF, "black")):
                face(m, [Vector((a1[0], a1[1], z0)), Vector((b1[0], b1[1], z0)), Vector((b1[0], b1[1], z1)), Vector((a1[0], a1[1], z1))], mid)
        # The benches' rows.
        _hl = [(25.0 + y, 1.9) for y in ED.get("aisles", ())]
        for r in range(ED["rows"]):
            b0, b1 = _b0 + r * ED["rd"], _b0 + (r + 1) * ED["rd"]
            z = ZU + ED.get("up", 1.0) + r * ED["rise"]
            y0, y1 = 25.0 - ED["half"], 25.0 + ED["half"]
            for ya, yb, aisle in end_split(y0, y1, _hl):
                n = max(1, int(round((yb - ya) / 12.0)))
                for k in range(n):
                    p0, p1 = ya + (yb - ya) * k / n, ya + (yb - ya) * (k + 1) / n
                    end_quad("concrete" if aisle else "tread", side, b0, b1, p0, p1, z, z, "up")
                    end_quad("riser", side, b0, b0, p0, p1, z - ED["rise"] if r else ZU, z, "court")
                if not aisle:
                    n = int((yb - ya) / SEAT_W_FLOOR)
                    for k in range(n):
                        x, y = end_xy(side, b1 - 1.0, ya + (yb - ya) * (k + 0.5) / n)
                        END_DECK_SEATS.append((x, y, z + 1.45, -side, 0.0, "bench"))
            end_quad("concrete", side, b0, b1, y0, y0, ZU, z, "lo")
            end_quad("concrete", side, b0, b1, y1, y1, ZU, z, "hi")
        end_quad("concrete", side, _bw - ED.get("walk", 4.0), _bw, 25.0 - ED["half"], 25.0 + ED["half"], _zt, _zt, "up")
        for sg in (-1, 1) if ED.get("screen") else ():
            sb, sy, sw, sh, sz = ED["screen"]
            x, y = end_xy(side, sb, 25.0 + sg * sy)
            f = Vector((CX - x, CY - y, 0)).normalized()
            a = Vector((-f.y, f.x, 0))
            box("black", (x, y, sz + sh / 2), (a, f, (0, 0, 1)), (sw / 2, 0.5, sh / 2))
            box("fascia", (x - f.x, y - f.y, (ZU + sz + sh) / 2), (a, f, (0, 0, 1)), (0.8, 0.4, (sz + sh - ZU) / 2))


def pieces(a, b, step):
    # a to b in pieces no longer than step (each its own light at its ends).
    a, b = Vector(a), Vector(b)
    n = max(1, int(math.ceil((b - a).length / step))) if step else 1
    return [(a + (b - a) * (k / n), a + (b - a) * ((k + 1) / n)) for k in range(n)]


def beam(name, a, b, w, h, step=None):
    for p, q in pieces(a, b, step):
        ax = (q - p).normalized()
        up = Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))
        s = ax.cross(up).normalized() * (w / 2)
        t = s.cross(ax).normalized() * (h / 2)
        c = [p - s - t, p + s - t, p + s + t, p - s + t]
        e = [q - s - t, q + s - t, q + s + t, q - s + t]
        for i in range(4):
            j = (i + 1) % 4
            face(name, [c[i], c[j], e[j], e[i]], (c[i] + c[j]) / 2 - p)


def pipe(name, a, b, r, n=6, step=None):
    for p, q in pieces(a, b, step):
        ax = (q - p).normalized()
        u = ax.cross(Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))).normalized()
        v = ax.cross(u)
        for i in range(n):
            a0, a1 = 2 * math.pi * i / n, 2 * math.pi * (i + 1) / n
            o0 = u * math.cos(a0) + v * math.sin(a0)
            o1 = u * math.cos(a1) + v * math.sin(a1)
            face(name, [p + o0 * r, p + o1 * r, q + o1 * r, q + o0 * r], o0 + o1)


# ---- GYM (Cameron Indoor's): what stands on its floor ----
# A gym's: no bowl round the floor (LOWER False) - its floor runs out to the
# walls under the upper deck's front (BALCONY), and on it, pulled out from
# under that front along each side, telescopic bleachers - bench rows, a
# plank seat at the back of each, their ends cut back toward the corners;
# along the far sideline in front of them the press row (its tables' fronts
# a strip of screens - the game's wall); behind each basket what stands
# there on a game night (see GYM["ends"]). Its seats each a fan's, those on
# benches drawn with no chair (kind "plank").
GYM = SPEC.get("GYM")
GYM_SEATS = []  # as SEATS


def clip_convex(poly, ring):
    # The polygon (x, y) cut to inside the convex ring (counterclockwise in
    # the game's frame, as the path runs).
    out = list(poly)
    for i in range(len(ring)):
        (ax, ay), (bx, by) = ring[i], ring[(i + 1) % len(ring)]
        side = lambda q: (bx - ax) * (q[1] - ay) - (by - ay) * (q[0] - ax)
        src, out = out, []
        for j in range(len(src)):
            p, q = src[j], src[(j + 1) % len(src)]
            sp, sq = side(p), side(q)
            if sp >= 0:
                out.append(p)
            if (sp >= 0) != (sq >= 0):
                t = sp / (sp - sq)
                out.append((p[0] + (q[0] - p[0]) * t, p[1] + (q[1] - p[1]) * t))
        if not out:
            return []
    return out


def runs_x(x0, x1, holes, step=8.0):
    # x0 to x1 in pieces no longer than step, cut round the holes (x, half
    # width): (from, to, in a hole).
    cuts = {x0, x1}
    for c, hw in holes:
        for e in (c - hw, c + hw):
            if x0 < e < x1:
                cuts.add(e)
    pts = sorted(cuts)
    out = []
    for a, b in zip(pts, pts[1:]):
        hole = any(abs((a + b) / 2 - c) < hw for c, hw in holes)
        n = max(1, int(math.ceil((b - a) / step)))
        for k in range(n):
            out.append((a + (b - a) * k / n, a + (b - a) * (k + 1) / n, hole))
    return out


if GYM:
    # The floor, out to the walls: in squares (its light baked at each
    # corner), cut to the walls' ring.
    _ring = [P(u, DBU, 0.0)[:2] for u in samples(0, L, 4.0)[:-1]]
    if sum((b[0] - a[0]) * (b[1] + a[1]) for a, b in zip(_ring, _ring[1:] + _ring[:1])) > 0:
        _ring = _ring[::-1]
    _xs = [min(q[0] for q in _ring), max(q[0] for q in _ring)]
    _ys = [min(q[1] for q in _ring), max(q[1] for q in _ring)]
    for gx0 in np.arange(_xs[0], _xs[1], 8.0):
        for gy0 in np.arange(_ys[0], _ys[1], 8.0):
            sq = [(gx0, gy0), (gx0 + 8.0, gy0), (gx0 + 8.0, gy0 + 8.0), (gx0, gy0 + 8.0)]
            cp = clip_convex(sq, _ring)
            if len(cp) >= 3:
                face("woodLight", [(x, y, 0.0) for x, y in cp], (0, 0, 1))

    # The bleachers along each side.
    B = GYM["bleachers"]
    R, RD_B, RISE_B = B["rows"], B["rd"], B["rise"]
    DT_B = R * RD_B
    XF, XB = B["x_front"], B["x_back"]
    Z0_B = B.get("z0", 0.15)
    AW_B = B.get("aisleW", 3.4)
    for side, sg in (("far", -1), ("near", 1)):
        cfg = B[side]
        yf = Y0 if side == "far" else Y1
        Yd = lambda d: yf + sg * d
        lo = lambda d: -XF + (XF - XB) * d / DT_B
        hi = lambda d: COURT_W + XF - (XF - XB) * d / DT_B
        out = (0, -sg, 0)  # toward the court
        holes = [(a, AW_B / 2) for a in B["aisles"]]
        for r in range(R):
            d0, d1 = r * RD_B, (r + 1) * RD_B
            zr = Z0_B + r * RISE_B
            zp = zr - RISE_B if r else 0.0
            # The deck, its front (the riser up from the row in front).
            for xa, xb, _ in runs_x(lo(d0), hi(d0), []):
                ta = lo(d1) + (hi(d1) - lo(d1)) * (xa - lo(d0)) / (hi(d0) - lo(d0))
                tb = lo(d1) + (hi(d1) - lo(d1)) * (xb - lo(d0)) / (hi(d0) - lo(d0))
                face(cfg["deck"], [(xa, Yd(d0), zr), (xb, Yd(d0), zr), (tb, Yd(d1), zr), (ta, Yd(d1), zr)], (0, 0, 1))
                face(cfg["riser"], [(xa, Yd(d0), zp), (xb, Yd(d0), zp), (xb, Yd(d0), zr), (xa, Yd(d0), zr)], out)
            # Its ends, cut back.
            for e, a, b in ((-1, lo(d0), lo(d1)), (1, hi(d0), hi(d1))):
                face(cfg["riser"], [(a, Yd(d0), 0.0), (b, Yd(d1), 0.0), (b, Yd(d1), zr), (a, Yd(d0), zr)], (e, 0, 0))
            # The bench: its plank and the board down its front.
            db0, db1 = d1 - 0.95, d1 - 0.1
            zs = zr + 1.42
            for xa, xb, hole in runs_x(lo(d1) + 0.4, hi(d1) - 0.4, holes):
                if hole:
                    continue
                face(cfg["bench"], [(xa, Yd(db0), zs), (xb, Yd(db0), zs), (xb, Yd(db1), zs), (xa, Yd(db1), zs)], (0, 0, 1))
                face(cfg["bench"], [(xa, Yd(db0), zs - 0.3), (xb, Yd(db0), zs - 0.3), (xb, Yd(db0), zs), (xa, Yd(db0), zs)], out)
                face("black", [(xa, Yd(db0 + 0.1), zr), (xb, Yd(db0 + 0.1), zr), (xb, Yd(db0 + 0.1), zs - 0.3), (xa, Yd(db0 + 0.1), zs - 0.3)], out)
                n = int((xb - xa) / SEAT_W_FLOOR)
                for k in range(n):
                    GYM_SEATS.append((xa + (xb - xa) * (k + 0.5) / n, Yd(d1 - 0.55), zs + 0.03, 0.0, -sg, "plank"))
            # The aisles' half steps.
            if r + 1 < R:
                for a in B["aisles"]:
                    xa, xb = a - AW_B / 2, a + AW_B / 2
                    if xa < lo(d1) or xb > hi(d1):
                        continue
                    dm = d0 + RD_B * 0.5
                    face(cfg["deck"], [(xa, Yd(dm), zr + RISE_B / 2), (xb, Yd(dm), zr + RISE_B / 2), (xb, Yd(d1), zr + RISE_B / 2), (xa, Yd(d1), zr + RISE_B / 2)], (0, 0, 1))
                    face(cfg["riser"], [(xa, Yd(dm), zr), (xb, Yd(dm), zr), (xb, Yd(dm), zr + RISE_B / 2), (xa, Yd(dm), zr + RISE_B / 2)], out)
        # Behind the last row up to the wall's band: its back.
        zl = Z0_B + (R - 1) * RISE_B
        for xa, xb, _ in runs_x(lo(DT_B), hi(DT_B), []):
            face(cfg["riser"], [(xa, Yd(DT_B), zl), (xb, Yd(DT_B), zl), (xb, Yd(DT_B), BAL["band"][0]), (xa, Yd(DT_B), BAL["band"][0])], out)
    print("bleacher seats", len(GYM_SEATS))

    # The press row along the far sideline: its tables' fronts the game's
    # strip of screens, their black tops, the chairs behind.
    PR = GYM.get("press")
    if PR:
        px0, px1 = PR["x"]
        yfr, yb = -PR["front"], -PR["front"] - PR["deep"]
        h = PR["h"]
        for xa, xb, _ in runs_x(px0, px1, [], 6.0):
            ua, ub = (xa - px0) / BOARD_P, (xb - px0) / BOARD_P
            acc("wall").poly([(xa, yfr, 0.0), (xb, yfr, 0.0), (xb, yfr, h), (xa, yfr, h)], [(ua, 0), (ub, 0), (ub, 1), (ua, 1)])
            face("black", [(xa, yfr, h), (xb, yfr, h), (xb, yb, h), (xa, yb, h)], (0, 0, 1))
            face("black", [(xa, yb, 0.0), (xb, yb, 0.0), (xb, yb, h), (xa, yb, h)], (0, -1, 0))
        for e, x in ((-1, px0), (1, px1)):
            face("black", [(x, yfr, 0.0), (x, yb, 0.0), (x, yb, h), (x, yfr, h)], (e, 0, 0))
        n = int((px1 - px0) / PR.get("every", 2.4))
        for k in range(n):
            GYM_SEATS.append((px0 + (px1 - px0) * (k + 0.5) / n, yb - PR.get("chairs", 1.4), 1.45, 0.0, 1.0, "lower"))

    # Behind each basket: b feet back from the baseline, y across.
    def exy(sd, b, y):
        return (-b if sd < 0 else COURT_W + b, y)

    def eface(name, sd, pts, out):
        # (out: "court" - toward the floor, "back", "up", "lo" / "hi" in y.)
        o = {"court": (-sd, 0, 0), "back": (sd, 0, 0), "up": (0, 0, 1), "lo": (0, -1, 0), "hi": (0, 1, 0)}[out]
        face(name, [(*exy(sd, b, y), z) for b, y, z in pts], o)

    def ebox(name, sd, b0, b1, y0, y1, z0, z1, front=None):
        eface(name, sd, [(b0, y0, z1), (b1, y0, z1), (b1, y1, z1), (b0, y1, z1)], "up")
        eface(front or name, sd, [(b0, y0, z0), (b0, y1, z0), (b0, y1, z1), (b0, y0, z1)], "court")
        eface(front or name, sd, [(b0, y0, z0), (b1, y0, z0), (b1, y0, z1), (b0, y0, z1)], "lo")
        eface(front or name, sd, [(b0, y1, z0), (b1, y1, z0), (b1, y1, z1), (b0, y1, z1)], "hi")

    GYM_FENCES = []  # (from, to): a barrier's run, made once pipe() is

    for sd, key in ((-1, "left"), (1, "right")):
        for it in GYM["ends"][key]:
            k = it["kind"]
            if k == "chairs":
                y0, y1 = it["y"]
                holes = [(a, it.get("aisleW", 3.6) / 2) for a in it.get("aisles", ())]
                for r in range(it["rows"]):
                    b = it["b"] + r * it.get("pitch", 2.6)
                    for ya, yb, hole in runs_x(y0, y1, holes, 1e9):
                        if hole:
                            continue
                        n = int((yb - ya) / SEAT_W_FLOOR)
                        for j in range(n):
                            x, y = exy(sd, b, ya + (yb - ya) * (j + 0.5) / n)
                            GYM_SEATS.append((x, y, it.get("z", 0.0) + 1.45, -float(sd), 0.0, "lower"))
            elif k == "platform":
                b0, b1 = it["b"]
                y0, y1 = it["y"]
                for ya, yb, _ in runs_x(y0, y1, [], 8.0):
                    for ba, bb, _ in runs_x(b0, b1, [], 8.0):
                        eface(it.get("mat", "alum"), sd, [(ba, ya, it["h"]), (bb, ya, it["h"]), (bb, yb, it["h"]), (ba, yb, it["h"])], "up")
                eface(it.get("front", "riser"), sd, [(b0, y0, 0.0), (b0, y1, 0.0), (b0, y1, it["h"]), (b0, y0, it["h"])], "court")
                eface(it.get("front", "riser"), sd, [(b0, y0, 0.0), (b1, y0, 0.0), (b1, y0, it["h"]), (b0, y0, it["h"])], "lo")
                eface(it.get("front", "riser"), sd, [(b0, y1, 0.0), (b1, y1, 0.0), (b1, y1, it["h"]), (b0, y1, it["h"])], "hi")
            elif k == "risers":
                y0, y1 = it["y"]
                rr, rdd, rs = it["rows"], it["rd"], it["rise"]
                holes = [(a, AW_B / 2) for a in it.get("aisles", ())]
                for r in range(rr):
                    b0, b1 = it["b"] + r * rdd, it["b"] + (r + 1) * rdd
                    zr = it.get("z0", 0.15) + r * rs
                    zp = zr - rs if r else 0.0
                    for ya, yb, _ in runs_x(y0, y1, [], 8.0):
                        eface(it["deck"], sd, [(b0, ya, zr), (b1, ya, zr), (b1, yb, zr), (b0, yb, zr)], "up")
                        eface(it["riser"], sd, [(b0, ya, zp), (b0, yb, zp), (b0, yb, zr), (b0, ya, zr)], "court")
                    eface(it["riser"], sd, [(b0, y0, 0.0), (b1, y0, 0.0), (b1, y0, zr), (b0, y0, zr)], "lo")
                    eface(it["riser"], sd, [(b0, y1, 0.0), (b1, y1, 0.0), (b1, y1, zr), (b0, y1, zr)], "hi")
                    if it.get("bench"):
                        zs = zr + 1.42
                        for ya, yb, hole in runs_x(y0 + 0.3, y1 - 0.3, holes):
                            if hole:
                                continue
                            eface(it["bench"], sd, [(b1 - 0.95, ya, zs), (b1 - 0.1, ya, zs), (b1 - 0.1, yb, zs), (b1 - 0.95, yb, zs)], "up")
                            eface(it["bench"], sd, [(b1 - 0.95, ya, zs - 0.3), (b1 - 0.95, yb, zs - 0.3), (b1 - 0.95, yb, zs), (b1 - 0.95, ya, zs)], "court")
                            n = int((yb - ya) / SEAT_W_FLOOR)
                            for j in range(n):
                                x, y = exy(sd, b1 - 0.55, ya + (yb - ya) * (j + 0.5) / n)
                                GYM_SEATS.append((x, y, zs + 0.03, -float(sd), 0.0, "plank"))
                zl = it.get("z0", 0.15) + (rr - 1) * rs
                bl = it["b"] + rr * rdd
                eface(it["riser"], sd, [(bl, y0, 0.0), (bl, y1, 0.0), (bl, y1, zl), (bl, y0, zl)], "back")
            elif k == "fence":
                # A barrier of steel railings, a gap where people come through.
                for (b0, y0), (b1, y1) in it["runs"]:
                    GYM_FENCES.append((exy(sd, b0, y0), exy(sd, b1, y1), it.get("h", 3.5)))
            elif k == "people":
                # (Stood on a platform - the band: so many to a square foot.)
                b0, b1 = it["b"]
                y0, y1 = it["y"]
                for ba in np.arange(b0 + 1.0, b1 - 0.5, it.get("pitch", 2.2)):
                    for ya in np.arange(y0 + 1.0, y1 - 0.5, SEAT_W_FLOOR):
                        x, y = exy(sd, ba, ya)
                        GYM_SEATS.append((x, y, it["z"] + 1.45, -float(sd), 0.0, "plank"))
    for (xa, ya), (xb, yb), h in GYM_FENCES:
        pipe("black", (xa, ya, h), (xb, yb, h), 0.06, 4, step=8.0)
        pipe("black", (xa, ya, 0.4), (xb, yb, 0.4), 0.05, 4, step=8.0)
        ln = math.hypot(xb - xa, yb - ya)
        n = int(ln / 0.45)
        for k in range(n + 1):
            x, y = xa + (xb - xa) * k / n, ya + (yb - ya) * k / n
            pipe("black", (x, y, 0.4), (x, y, h), 0.025, 4)
    print("gym seats", len(GYM_SEATS))
    # The wood pilasters up the upper deck's front.
    for u in BAL_PILASTERS:
        (_, _), (nx, ny), _ = base(u)
        zb1, ztop = BAL["band"][1], BAL["top"]
        box("wood", P(u, DBU - 0.12, (zb1 + ztop - 0.35) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.14, 0.4, (ztop - 0.35 - zb1) / 2))
    # The media gondola hung over the near side's top rows: a wood front with
    # a lit strip along its foot, dark inside, posts down into the rows, and
    # the stair box up to it in the middle.
    GB = GYM.get("booth")
    if GB:
        bx0, bx1 = GB["x"]
        gy0, gy1 = GB["y"]
        gz0, gz1 = GB["z"]
        for xa, xb, _ in runs_x(bx0, bx1, [], 8.0):
            face("woodDark", [(xa, gy0, gz0 + 0.6), (xb, gy0, gz0 + 0.6), (xb, gy0, gz1), (xa, gy0, gz1)], (0, -1, 0))
            face("stepLight", [(xa, gy0 - 0.05, gz0 + 0.3), (xb, gy0 - 0.05, gz0 + 0.3), (xb, gy0 - 0.05, gz0 + 0.6), (xa, gy0 - 0.05, gz0 + 0.6)], (0, -1, 0))
            face("cream", [(xa, gy0 - 0.4, gz0 - 0.9), (xb, gy0 - 0.4, gz0 - 0.9), (xb, gy0 - 0.4, gz0 + 0.3), (xa, gy0 - 0.4, gz0 + 0.3)], (0, -1, 0))
            face("cream", [(xa, gy0 - 0.4, gz0 - 0.9), (xb, gy0 - 0.4, gz0 - 0.9), (xb, gy1, gz0 - 0.9), (xa, gy1, gz0 - 0.9)], (0, 0, -1))
            face("cream", [(xa, gy0, gz1), (xb, gy0, gz1), (xb, gy0 + 0.8, gz1), (xa, gy0 + 0.8, gz1)], (0, 0, 1))
            face("black", [(xa, gy0 + 0.8, gz1), (xb, gy0 + 0.8, gz1), (xb, gy1, gz1 + 6.0), (xa, gy1, gz1 + 6.0)], (0, -1, 0))
            face("black", [(xa, gy0 + 0.8, gz0 + 0.3), (xb, gy0 + 0.8, gz0 + 0.3), (xb, gy1, gz0 + 0.3), (xa, gy1, gz0 + 0.3)], (0, 0, 1))
        for e, x in ((-1, bx0), (1, bx1)):
            face("woodDark", [(x, gy0, gz0 - 0.9), (x, gy1, gz0 - 0.9), (x, gy1, gz1), (x, gy0, gz1)], (e, 0, 0))
        for x in GB.get("posts", ()):
            box("cream", (x, gy0 + 0.6, (GB["post_z"] + gz0 - 0.9) / 2), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (0.6, 0.6, (gz0 - 0.9 - GB["post_z"]) / 2))
        st = GB.get("stair")
        if st:
            sx0, sx1 = st["x"]
            sy0 = st["y"]
            sz0 = st["z"]
            ztop = gz0 - 0.9
            face("cream", [(sx0, sy0, sz0), (sx1, sy0, sz0), (sx1, sy0, ztop), (sx0, sy0, ztop)], (0, -1, 0))
            for e, x in ((-1, sx0), (1, sx1)):
                face("cream", [(x, sy0, sz0), (x, gy1, sz0), (x, gy1, ztop), (x, sy0, ztop)], (e, 0, 0))
            dw = st.get("door", 3.0)
            face("black", [(47 - dw / 2, sy0 - 0.05, sz0), (47 + dw / 2, sy0 - 0.05, sz0), (47 + dw / 2, sy0 - 0.05, sz0 + 7.0), (47 - dw / 2, sy0 - 0.05, sz0 + 7.0)], (0, -1, 0))

DECK_SEATS = []  # as SEATS
if DECKS:
    from decks import build as build_decks  # noqa: E402

    SEAT_W = 1.75
    _dk = build_decks(globals(), DECKS)
    DECK_SEATS = _dk["seats"]
    EXITS += _dk["exits"]
    SUITE_LAMPS += _dk["lamps"]
    PORTAL_LAMPS += _dk["portal_lamps"]

# A handrail up the middle of each of the upper deck's aisles (it is
# steep): in runs of five rows a row apart, a post at each end of a run and
# in its middle.
for a in UPPER_AISLES:
    for r0 in range(U_STEP0, UR - 1, 6):
        rows = list(range(r0, min(r0 + 5, (UR_S if in_sides(a) else UR) - 1)))
        if len(rows) < 2:
            continue
        pts = [P(a, UD[r] + URD * 0.5, UZ[r] + RAIL_H) for r in rows]
        for p, q in zip(pts, pts[1:]):
            pipe("steel", p, q, 0.07, 4)
        for k in sorted({0, len(rows) // 2, len(rows) - 1}):
            p = pts[k]
            pipe("steel", (p[0], p[1], UZ[rows[k]]), p, 0.06, 4)
for a, b, r in VOM_RAILS:
    pipe("steel", a, b, r, 4)
for a, b in END_RAIL_LOOPS:
    pipe("alum", a, b, 0.06, 4)
for a, b, r in PIPE_RAILS:
    pipe("black", a, b, r, 4)
for u, z0, z1, *dc in COLUMNS:
    (_, _), (nx, ny), _ = base(u)
    hw = dc[1] if len(dc) > 1 else 0.65
    box(SPEC.get("COLUMN_MAT", "column"), P(u, dc[0] if dc else DB + 1.0, (z0 + z1) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (hw, hw, (z1 - z0) / 2))
for kind, ua, ub, z0, z1 in BRACES:
    if kind == "col":
        (_, _), (nx, ny), _ = base(ua)
        box("steel", P(ua, DS - 0.7, (z0 + z1) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.6, 0.8, (z1 - z0) / 2))
    else:
        beam("steel", P(ua, DS - 0.6, z0 + 0.5), P(ub, DS - 0.6, z1 - 0.5), 0.6, 0.6, step=10.0)
GREEN_UPS = []  # (x, y, z) of each post's top: a green light up at the canopy
for u in RAFTER_POSTS:
    (_, _), (nx, ny), _ = base(u)
    box("black", P(u, DRF + 0.6, (ZR + 1.0 + ZCAN) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.5, 0.5, (ZCAN - ZR - 1.0) / 2))
    x, y, _ = P(u, DRF - 0.2, 0)
    GREEN_UPS.append((x, y, ZCAN - 2.0))
if SPEC.get("TOP") == "rafters":
    # The back wall's pilasters, one at each aisle.
    for a in UPPER_AISLES:
        (_, _), (nx, ny), _ = base(a)
        box("pilaster", P(a, DBAR - 0.3, (ZBAR + ZUND) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.3, 1.1, (ZUND - ZBAR) / 2))


if RIBDOME:
    _drun = run_at(DS_)
    RIB_N = 144
    RIB_US = [u_at(_drun, _drun[-1] * k / RIB_N) for k in range(RIB_N)]
    RIB_RIM = [P(u, DS_, ZS_) for u in RIB_US]
    _rim_a = np.array([math.atan2(q[1] - CY, q[0] - CX) for q in RIB_RIM])
    _rim_r = np.array([math.hypot(q[0] - CX, q[1] - CY) for q in RIB_RIM])
    _ord = np.argsort(_rim_a)
    _rim_a, _rim_r = _rim_a[_ord], _rim_r[_ord]


def rib_t_z(t):
    return ZS_ + (ZROOF - ZS_) * (1 - t * t)


def rib_z(x, y):
    # The dome's underside over (x, y).
    a = math.atan2(y - CY, x - CX)
    r = float(np.interp(a, _rim_a, _rim_r, period=2 * math.pi))
    t = min(1.0, math.hypot(x - CX, y - CY) / r)
    return rib_t_z(t)


RIB_LAMPS = []  # (x, y, z, aim): the trusses' lights, at the stands


def build_ribdome():
    global LIGHTS, CW_LEGS
    D_ = RIBDOME
    T = [1.0, 0.93, 0.86, 0.78, 0.7, 0.61, 0.52, 0.43, 0.34, 0.25, 0.17, 0.1]

    def q(k, t):
        x, y, _ = RIB_RIM[k % RIB_N]
        return (CX + (x - CX) * t, CY + (y - CY) * t, rib_t_z(t))

    # Its underside, in panels (each its own light at its corners).
    for k in range(RIB_N):
        for ta, tb in zip(T, T[1:]):
            face("ceiling", [q(k, ta), q(k + 1, ta), q(k + 1, tb), q(k, tb)], (0, 0, -1))
        face("ceiling", [q(k, T[-1]), q(k + 1, T[-1]), (CX, CY, ZROOF)], (0, 0, -1))
    # The ribs, out from the hub to the foot; the rings round it.
    for k in range(0, RIB_N, D_.get("rib_every", 2)):
        for ta, tb in zip(T, T[1:]):
            a, b = q(k, ta), q(k, tb)
            beam("tanEdge", (a[0], a[1], a[2] - 0.6), (b[0], b[1], b[2] - 0.6), 0.45, 1.2)
    for t in D_.get("rings", (0.1, 0.34, 0.61, 0.86)):
        for k in range(RIB_N):
            a, b = q(k, t), q(k + 1, t)
            beam("tanEdge", (a[0], a[1], a[2] - 0.8), (b[0], b[1], b[2] - 0.8), 1.0, 1.6)
    # The ring of court lights: a box beam round, a lamp every so far
    # under it, hung on rods from the dome.
    RZ = D_.get("ring_z", CZ)
    R = D_["ring"]
    n = D_.get("lamps", 44)
    ring = [(CX + R * math.cos(2 * math.pi * k / n), CY + R * math.sin(2 * math.pi * k / n)) for k in range(n)]
    LIGHTS = []
    for k, (x, y) in enumerate(ring):
        x2, y2 = ring[(k + 1) % n]
        beam("steel", (x, y, RZ + 0.5), (x2, y2, RZ + 0.5), 1.6, 1.4)
        mx, my = (x + x2) / 2, (y + y2) / 2
        LIGHTS.append((mx, my, RZ - 1.2))
        box("steel", (mx, my, RZ - 0.6), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (0.9, 0.9, 0.6))
        acc("fixture").poly([(mx - 0.7, my - 0.7, RZ - 1.25), (mx + 0.7, my - 0.7, RZ - 1.25), (mx + 0.7, my + 0.7, RZ - 1.25), (mx - 0.7, my + 0.7, RZ - 1.25)])
        if k % 4 == 0:
            pipe("steel", (x, y, RZ + 1.2), (x, y, rib_z(x, y)), 0.05, 4)
    CW_LEGS = [(ring[k], ring[(k + n // 8) % n]) for k in range(0, n, n // 8)]
    # The two light trusses along the court, each side of the ring: top and
    # bottom chords, the web, lamps under it facing out over the stands.
    TL = D_.get("truss", 110.0)
    for sd in (-1, 1):
        y = CY + sd * R
        xa, xb = CX - TL, CX + TL
        for dy in (-1.2, 1.2):
            for z in (RZ - 0.2, RZ + 2.6):
                beam("steel", (xa, y + dy, z), (xb, y + dy, z), 0.35, 0.35, step=10)
        xs = np.arange(xa, xb + 0.1, 5.0)
        for i, x in enumerate(xs):
            for dy in (-1.2, 1.2):
                beam("steel", (x, y + dy, RZ - 0.2), (x, y + dy, RZ + 2.6), 0.2, 0.2)
                if i + 1 < len(xs):
                    z0, z1 = (RZ - 0.2, RZ + 2.6) if i % 2 else (RZ + 2.6, RZ - 0.2)
                    beam("steel", (x, y + dy, z0), (xs[i + 1], y + dy, z1), 0.15, 0.15)
        for x in np.arange(xa + 6, xb, 12.0):
            acc("fixture").poly([(x - 0.6, y - 0.6, RZ - 0.9), (x + 0.6, y - 0.6, RZ - 0.9), (x + 0.6, y + 0.6, RZ - 0.9), (x - 0.6, y + 0.6, RZ - 0.9)])
            box("steel", (x, y, RZ - 0.5), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (0.8, 0.8, 0.4))
            RIB_LAMPS.append((x, y, RZ - 1.0, (x, y + sd * 60.0, 40.0)))
        for x in np.arange(xa + 10, xb, 40.0):
            pipe("steel", (x, y, RZ + 2.6), (x, y, rib_z(x, y)), 0.05, 4)
    # The video boards round the dome's foot (dark, a frame in the
    # school's color - "trim" - round each).
    for ang in D_.get("boards", ()):
        a = math.radians(ang)
        r = float(np.interp(a, _rim_a, _rim_r, period=2 * math.pi)) - 2.0
        cx, cy = CX + r * math.cos(a), CY + r * math.sin(a)
        f = (-math.cos(a), -math.sin(a), 0.0)
        side = (-math.sin(a), math.cos(a), 0.0)
        w, h = D_.get("board_size", (24.0, 13.0))
        zc = ZS_ + 1.5 + h / 2
        box("trim", (cx, cy, zc), (f, side, (0, 0, 1)), (0.6, w / 2 + 0.5, h / 2 + 0.5))
        box("black", (cx + f[0] * 0.15, cy + f[1] * 0.15, zc), (f, side, (0, 0, 1)), (0.6, w / 2, h / 2))


# (TOP "dome" - Redbird Arena's - DOME: the fabric roof. From the ring
# beam's top all round, a low dome of white fabric up to its crown over
# center court (ZROOF), pleated between `cables` steel cables - each panel
# bowed up between its two, `pleat` ft at most - to a red hub (in the
# school's color) at its crown; the court lights on a red ring truss hung
# under it at CZ, over the walkway (`ring` ft back from its front); the
# air drums round its foot.)
DOME = SPEC.get("TOP") == "dome"
CZ = SPEC.get("CATWALK_Z", 98.0)
DOME_C = (COURT_W / 2, 25.0)


def dome_at(u, t, s=0.0):
    # The fabric at u round its foot, t of the way in to the crown (0-1), s
    # across from the cable at u to the next (the pleat's bow).
    ex, ey, _ = P(u, DEDGE, 0)
    x = ex + (DOME_C[0] - ex) * t
    y = ey + (DOME_C[1] - ey) * t
    f = 1 - (1 - t) ** 1.35
    # (Folded sharp, a ridge between each two cables - deepest in over the
    # ring, where the panels narrow.)
    z = ZEDGE + (ZROOF - ZEDGE) * f + DM["pleat"] * (1 - abs(2 * s - 1)) * (0.35 + 0.65 * min(1.0, t / 0.45)) * (1 - t) ** 0.5
    return (x, y, z)


def dome_z(x, y):
    # How high the fabric is over (x, y) (at a cable).
    best = None
    for u in np.arange(0.0, L, 1.0):
        ex, ey, _ = P(u, DEDGE, 0)
        vx, vy = DOME_C[0] - ex, DOME_C[1] - ey
        n2 = vx * vx + vy * vy
        t = ((x - ex) * vx + (y - ey) * vy) / n2
        off = abs((x - ex) * vy - (y - ey) * vx) / math.sqrt(n2)
        if 0 <= t <= 1 and (best is None or off < best[0]):
            best = (off, dome_at(u, t)[2])
    return best[1] if best else ZEDGE


def speaker(x, y, top, fx, fy, boxes=5, w=2.8, h=1.0, d=1.7, hang=None, mat="black", curl=None):
    # A line array hung under the catwalk at (x, y), aimed out at the upper
    # deck: its frame, the boxes each hinged at its back top on the one
    # over it, a little more down each (curl: how far the last one is tipped
    # in all, degrees).
    ax, ay = (fx, fy, 0.0), (-fy, fx, 0.0)
    box("steel", (x, y, top - 0.12), (ax, ay, (0, 0, 1)), (d * 0.55, w * 0.55, 0.12))
    for sd in (-1, 1):
        px, py = x + ay[0] * sd * w * 0.4, y + ay[1] * sd * w * 0.4
        pipe("steel", (px, py, top), (px, py, hang or CZ - 0.17), 0.04, 4)
    tilt = math.radians(4)
    hinge = Vector((x - fx * d * 0.5, y - fy * d * 0.5, top - 0.25))
    for k in range(boxes):
        # (A longer one bends as far over more boxes.)
        tilt += math.radians(curl) * 2 * (k + 1) / (boxes * (boxes + 1)) if curl else math.radians(2.0 + 2.5 * k) * min(1.0, 5.0 / boxes)
        down = Vector((fx * math.sin(tilt), fy * math.sin(tilt), -math.cos(tilt)))
        fwd = Vector((fx * math.cos(tilt), fy * math.cos(tilt), math.sin(tilt)))
        box(mat, tuple(hinge + fwd * (d / 2) + down * (h / 2)), (fwd, ay, -down), (d / 2, w / 2, h / 2 * 0.96))
        hinge = hinge + down * h


ROOF = SPEC.get("ROOF")
PENDANTS = []  # (x, y, z of the lamp's mouth): see ROOF "frames" and "timber"
FLOODS = []  # (GRID "floods": they light the court beside PENDANTS too.)


def hang_banners(up_at):
    # What the banners hang from, up to the roof's steel (up_at: how high that
    # is over a point).
    global BAN_Y, BATTEN_Z
    hangers = TRUSS_X or list(np.linspace(COURT_W / 2 - 72, COURT_W / 2 + 72, 7))
    # The banners' pipe (see bannerData.ts: the banners hang from it over the
    # far side's upper deck), clamped under the bottom chords it crosses.
    BAN_Y = Y0 - (BANNERS_BACK or DBU + 18)
    BATTEN_Z = min(ZROOF - 15.8, CZ + 10.0)
    if BANNERS_ROUND:
        _half = (BANNERS_LONG / 2 + 1) / BANNERS_ROUND
        for sd in (-1, 1):
            _mid = COURT_W / 2 + sd * (abs(BANNERS_END - COURT_W / 2) - BANNERS_ROUND)
            _pts = [(_mid + sd * BANNERS_ROUND * math.cos(t), (Y0 + Y1) / 2 + BANNERS_ROUND * math.sin(t)) for t in np.linspace(-_half, _half, 19)]
            for i, (a, b) in enumerate(zip(_pts, _pts[1:])):
                pipe("steel", (*a, BANNERS_END_Z), (*b, BANNERS_END_Z), 0.2, 6)
                if i % 3 == 1:
                    pipe("steel", (*a, BANNERS_END_Z), (*a, up_at(*a)), 0.06, 4)
    for end_x, end_z, aside in ((BANNERS_END, BANNERS_END_Z or BATTEN_Z, BANNERS_ASIDE), (BANNERS_NEXT, BANNERS_NEXT_Z or BANNERS_END_Z or BATTEN_Z, -BANNERS_ASIDE)):
        if not end_x or BANNERS_ROUND:
            continue
        y0, y1 = (Y0 + Y1 - BANNERS_LONG) / 2 - 1 + aside, (Y0 + Y1 + BANNERS_LONG) / 2 + 1 + aside
        pipe("steel", (end_x, y0, end_z), (end_x, y1, end_z), 0.2, 8, step=12)
        for y in np.linspace(y0 + 1, y1 - 1, 7):
            pipe("steel", (end_x, y, end_z), (end_x, y, up_at(end_x, y)), 0.06, 4)
    if (not BANNERS_END or BANNERS_END_Z) and not BANNERS_ROUND:
        far_z = BANNERS_Z or BATTEN_Z
        # (And one like it over the near side: BANNERS_NEAR.)
        for by in (BAN_Y, Y0 + Y1 - BAN_Y)[: 2 if BANNERS_NEAR else 1]:
            half = BANNERS_FAR / 2 + 1 if BANNERS_FAR else 76
            pipe("steel", (COURT_W / 2 - half, by, far_z), (COURT_W / 2 + half, by, far_z), 0.2, 8, step=12)
            for x in hangers:
                if COURT_W / 2 - half < x < COURT_W / 2 + half:
                    pipe("steel", (x, by, far_z), (x, by, up_at(x, by)), 0.06, 4)


def hang_lamps(top, mat):
    # The PENDANTS: each a dome (of mat) on a stem down from `top` there.
    for x, y, z in PENDANTS:
        pipe("steel", (x, y, z + 1.3), (x, y, top(x, y)), 0.05, 4)
        for k in range(8):
            a0, a1 = 2 * math.pi * k / 8, 2 * math.pi * (k + 1) / 8
            o0, o1 = (math.cos(a0), math.sin(a0)), (math.cos(a1), math.sin(a1))
            # The dome: wide at its mouth, to the stem; its mouth lit.
            face(mat, [(x + o0[0] * 1.1, y + o0[1] * 1.1, z), (x + o1[0] * 1.1, y + o1[1] * 1.1, z), (x + o1[0] * 0.35, y + o1[1] * 0.35, z + 1.3), (x + o0[0] * 0.35, y + o0[1] * 0.35, z + 1.3)], ((o0[0] + o1[0]), (o0[1] + o1[1]), 0.6))
        face("fixture", [(x + math.cos(2 * math.pi * k / 8) * 0.9, y + math.sin(2 * math.pi * k / 8) * 0.9, z + 0.05) for k in range(8)], (0, 0, -1))
        if -30 < x < COURT_W + 30 and -25 < y < 75:
            LIGHTS.append((x, y, z))


def hang_cases(cases, mat, top):
    # Speakers in their cases, hung from `top` there, alike all round.
    for x, y, z, way_, w, hh, d in cases:
        t = math.radians(way_)
        ax = (math.cos(t), math.sin(t), 0)
        for sx in {1, -1} if x else {1}:
            for sy in {1, -1} if y else {1}:
                f = (ax[0] * sx, ax[1] * sy, 0)
                c = (CX + sx * x, CY + sy * y, z)
                box(mat, c, (f, (-f[1], f[0], 0), (0, 0, 1)), (d / 2, w / 2, hh / 2))
                m = (c[0] + f[0] * (d / 2 + 0.02), c[1] + f[1] * (d / 2 + 0.02))
                face("black", [(m[0] - f[1] * u, m[1] + f[0] * u, z + v) for u, v in ((-w * 0.42, -hh * 0.42), (w * 0.42, -hh * 0.42), (w * 0.42, hh * 0.42), (-w * 0.42, hh * 0.42))], f)
                pipe("steel", (c[0], c[1], z + hh / 2), (c[0], c[1], top(c[0], c[1])), 0.06, 4)


def timber_out(x, y):
    # How far out from the square, along the trusses either side, (x, y) is
    # (TIMBER).
    a, b, h = abs(x - CX), abs(y - CY), TIMBER["hub"]
    a, b = max(a, b), min(a, b)
    if a - h >= b:
        return a - h + (math.sqrt(2) - 1) * b
    return max(0.0, (a + b - h) / math.sqrt(2))


def timber_z(x, y):
    t = TIMBER["top"]
    return float(np.interp(timber_out(x, y), [q[0] for q in t], [q[1] for q in t]))


def build_timber():
    T, W, CL = TIMBER, "woodDark", SPEC.get("ROOF_MAT", "ceiling")
    h, foot, pan = T["hub"], T["foot"], T["panel"]
    (cw, ch), (ww, wh) = T["chord"], T["web"]
    top = lambda s: float(np.interp(s, [q[0] for q in T["top"]], [q[1] for q in T["top"]]))
    r2 = math.sqrt(0.5)
    # The trusses round the middle in turn: where each starts, the way it goes,
    # how far. (The square's four corners, a corner's three one after another.)
    side, diag, end = T["arms"]
    arms = []
    for k in range(4):
        c, s_ = (1, 0, -1, 0)[k], (0, 1, 0, -1)[k]
        for t, ln in ((-1, diag), (0, side if k % 2 else end), (1, diag)):
            d = (c, s_) if not t else ((c - t * s_) * r2, (s_ + t * c) * r2)
            arms.append(((CX + h * c, CY + h * s_), d, ln))
    at_ = lambda a, s, z: (a[0][0] + a[1][0] * s, a[0][1] + a[1][1] * s, z)
    under = ch * 0.4 + 0.1  # (an upper chord's middle, under the deck)
    # The square: its two chords along each side, a post at each corner.
    for k in range(4):
        a, b = arms[3 * k][0], arms[(3 * k + 3) % 12][0]
        beam(W, (*a, foot), (*b, foot), cw, ch)
        beam(W, (*a, top(0) - under), (*b, top(0) - under), cw, ch)
        beam(W, (*a, foot), (*a, top(0) - under), cw, cw)
    for a in arms:
        ln = a[2]
        beam(W, at_(a, 0, foot), at_(a, ln, foot), cw, ch, step=pan)
        ks = [q[0] for q in T["top"] if 0 < q[0] < ln]
        cuts = sorted({0.0, ln, *ks})
        for s0, s1 in zip(cuts, cuts[1:]):
            beam(W, at_(a, s0, top(s0) - under), at_(a, s1, top(s1) - under), cw, ch * 0.8, step=pan)
        # Its web: a post at each panel's end, two diagonals up from the posts'
        # feet to the middle between them.
        n = int(ln / pan)
        for k in range(1, n + 1):
            beam(W, at_(a, pan * k, foot), at_(a, pan * k, top(pan * k) - under), ww, wh)
        for k in range(n + 1):
            m = pan * (k + 0.5)
            for s0 in (pan * k, pan * (k + 1)):
                if m < ln and s0 < ln and top(m) - foot > ch * 1.6:
                    beam(W, at_(a, s0, foot + ch * 0.3), at_(a, m, top(m) - under), ww, wh)
    # The beams round it, from post to post; the thin ones out between them
    # under the deck; the deck, a piece to each stretch of them.
    rings = [0.0, *(pan * k for k in range(1, int(max(a[2] for a in arms) / pan) + 1))]
    outline = [(CX + sx * x, CY + sy * y) for sx, sy, o in ((1, 1, 1), (-1, 1, -1), (-1, -1, 1), (1, -1, -1)) for x, y in (T["edge"][::-1] if o > 0 else T["edge"])]
    ang = lambda p: math.atan2(p[1] - CY, p[0] - CX) % (2 * math.pi)
    # (The ends' arm is the first by its angle: the outline round from there.)
    outline = sorted({(round(x, 4), round(y, 4)) for x, y in outline}, key=ang)
    np_ = T["purlins"]
    for i, a in enumerate(arms):
        b = arms[(i + 1) % 12]
        for s in rings[1:]:
            if s < min(a[2], b[2]) - 1.0:
                beam(W, at_(a, s, top(s) - under * 0.8), at_(b, s, top(s) - under * 0.8), ww * 1.1, wh * 1.1, step=22.0)
        last = max(s for s in rings if s < min(a[2], b[2]))
        mix = lambda s, f: tuple(p + (q - p) * f for p, q in zip(at_(a, s, top(s)), at_(b, s, top(s))))
        same = a[0] == b[0]
        for s0, s1 in zip(rings, rings[1:]):
            if s1 > last:
                break
            for f0, f1 in zip(range(np_), range(1, np_ + 1)):
                q = [mix(s0, f0 / np_), mix(s0, f1 / np_), mix(s1, f1 / np_), mix(s1, f0 / np_)]
                if same and s0 == 0.0:
                    q = q[1:]
                face(CL, q, (0, 0, -1))
            for f in range(1, np_):
                p, q = mix(s0, f / np_), mix(s1, f / np_)
                beam(W, (*p[:2], p[2] - 0.3), (*q[:2], q[2] - 0.3), 0.35, 0.6)
        # (Out to the walls.)
        ta, tb = ang(at_(a, a[2], 0)), ang(at_(b, b[2], 0))
        turn = (tb - ta) % (2 * math.pi)
        # (Whose arm ends short of its walls' corner goes on to the outline.)
        mids = [p for p in outline if 1e-3 < (ang(p) - ta) % (2 * math.pi) < turn - 1e-3]
        e = [at_(a, a[2], 0)[:2], *mids, at_(b, b[2], 0)[:2]]
        rim = [(*p, timber_z(*p)) for p in e]
        n = len(rim) - 1
        for j in range(n):
            # (Not flat, these: in two, or its middle is off it - see
            # face_the_floor.)
            q = [mix(last, j / n), mix(last, (j + 1) / n), rim[j + 1], rim[j]]
            face(CL, q[:3], (0, 0, -1))
            face(CL, [q[0], *q[2:]], (0, 0, -1))
    # The square's own deck, flat.
    q = [(*arms[3 * k][0], top(0)) for k in range(4)]
    for k in range(4):
        face(CL, [q[k], q[(k + 1) % 4], (CX, CY, top(0))], (0, 0, -1))
    turned = [(sx, sy) for sx in (1, -1) for sy in (1, -1)]
    # The shallow trusses along the walls, up to the deck.
    for (xa, ya), (xb, yb) in T.get("rim", ()):
        for sx, sy in turned:
            p, q = (CX + sx * xa, CY + sy * ya), (CX + sx * xb, CY + sy * yb)
            n = max(1, int(round(math.dist(p, q) / 7.0)))
            pt = lambda i: (p[0] + (q[0] - p[0]) * i / n, p[1] + (q[1] - p[1]) * i / n)
            beam(W, (*p, foot - 0.6), (*q, foot - 0.6), 0.7, 1.2, step=pan)
            for i in range(n):
                a, b = pt(i), pt(i + 1)
                za, zb = (foot - 0.4, timber_z(*b) - 0.3) if i % 2 else (timber_z(*a) - 0.3, foot - 0.4)
                beam(W, (*a, za), (*b, zb), 0.5, 0.7)
    if T.get("duct"):
        z, r, pts = T["duct"]
        run = [*pts, *((x, -y) for x, y in pts[::-1])]
        run += [(-x, y) for x, y in run[::-1]]
        for a, b in zip(run, run[1:] + run[:1]):
            if a != b:
                # (On a little past each bend, or it gapes there.)
                k = 0.42 * r / math.dist(a, b)
                (ax, ay), (bx, by) = ((p[0] + (p[0] - q[0]) * k, p[1] + (p[1] - q[1]) * k) for p, q in ((a, b), (b, a)))
                pipe("pilaster", (CX + ax, CY + ay, z), (CX + bx, CY + by, z), r, 8, step=pan)
    hang_cases(T.get("cases", ()), "pilaster", timber_z)
    # The lamps.
    for x, y in T["lamps"]:
        for sx in {1, -1} if x else {1}:
            for sy in {1, -1} if y else {1}:
                PENDANTS.append((CX + sx * x, CY + sy * y, T["lampZ"]))
    hang_lamps(timber_z, "steel")
    print("timber: trusses", len(arms), "lamps", len(PENDANTS))


def light_trusses(top_at):
    # (LIGHT_TRUSS: [((x, y), (x, y), z), ...] box trusses hung low over the
    # floor's corners, a row of moving lights under each - the Kia Center's. A
    # fourth entry, how many feet apart its lights: 0 or False, none under it.)
    for a, b, z, *apart in SPEC.get("LIGHT_TRUSS", ()):
        ln = math.hypot(b[0] - a[0], b[1] - a[1])
        dx, dy = (b[0] - a[0]) / ln, (b[1] - a[1]) / ln
        at_ = lambda t, s_, h: (a[0] + dx * t - dy * s_, a[1] + dy * t + dx * s_, z + h)
        for s_ in (-1.1, 1.1):
            for h in (0.0, 2.2):
                beam("alum", at_(0, s_, h), at_(ln, s_, h), 0.2, 0.2, step=10)
        n = int(round(ln / 3.2))
        for i in range(n):
            t0, t1 = ln * i / n, ln * (i + 1) / n
            for s_ in (-1.1, 1.1):
                beam("alum", at_(t0, s_, 2.2 * (i % 2)), at_(t1, s_, 2.2 * ((i + 1) % 2)), 0.12, 0.12)
        gap = apart[0] if apart else 4.2
        for i in range(int(ln / gap) if gap else 0):
            t = 2.4 + gap * i
            box("black", at_(t, 0.0, -1.5), ((dx, dy, 0), (-dy, dx, 0), (0, 0, 1)), (0.45, 0.45, 1.3))
        for t in (ln * 0.2, ln * 0.8) if ln < 100 else (ln * f for f in (0.08, 0.36, 0.64, 0.92)):
            pipe("steel", at_(t, 0.0, 2.2), (*at_(t, 0.0, 0.0)[:2], top_at(*at_(t, 0.0, 0.0)[:2])), 0.06, 4)


STRIP_LAMPS = []  # (GRID "strips": x, y, z, how long, how wide.)


def build_steps(web):
    # GRID's `steps` and `fan`.
    T, roof = GRID, SPEC.get("ROOF_MAT", "ceiling")
    (cw, ch), (_, pw, ph) = T["chord"], T["purlins"][:3]
    lift = ZROOF - T["arc"][0][2]
    both = lambda arc: [(-y, a, b) for y, a, b in arc[:0:-1]] + list(arc)
    x0, last = 0.0, None
    for st in T["steps"]:
        x1, pts = st["to"], both(st["arc"])
        # (The middle's one piece, from one side of it to the other.)
        spans = [(-x1, x1)] if not x0 else [(x0, x1), (-x1, -x0)]
        for xa, xb in spans:
            cuts_ = np.linspace(xa, xb, int(math.ceil((xb - xa) / 33.0)) + 1)
            for (ya, _, za), (yb, _, zb) in zip(pts, pts[1:]):
                for a, b in zip(cuts_, cuts_[1:]):
                    face(roof, [(CX + a, CY + ya, za + lift), (CX + b, CY + ya, za + lift), (CX + b, CY + yb, zb + lift), (CX + a, CY + yb, zb + lift)], (0, 0, -1))
            for y, _, z in pts[1:-1]:
                beam("steel", (CX + xa, CY + y, z + lift - ph / 2), (CX + xb, CY + y, z + lift - ph / 2), pw, ph)
        if last:
            # (Up from this one's edge to the one it is drawn in under.)
            high = lambda y, arc: float(np.interp(abs(y), [q[0] for q in arc], [q[2] for q in arc])) + lift
            for s in (-1, 1):
                for (ya, _, za), (yb, _, zb) in zip(pts, pts[1:]):
                    q = [(ya, za + lift), (yb, zb + lift), (yb, max(zb + lift, high(yb, last))), (ya, max(za + lift, high(ya, last)))]
                    if q[2][1] > q[1][1] + 0.1 or q[3][1] > q[0][1] + 0.1:
                        face(T["riser"], [(CX + s * x0, CY + y, z) for y, z in q], (-s, 0, 0))
        for v in sorted({s * v for v in st["at"] for s in (-1, 1)}):
            for i, ((ya, fa, ta), (yb, fb, tb)) in enumerate(zip(pts, pts[1:])):
                p = lambda y, z: (CX + v, CY + y, z)  # noqa: B023
                beam("steel", p(ya, fa), p(yb, fb), cw, ch)
                beam("steel", p(ya, ta), p(yb, tb), cw, ch)
                web(*((p(ya, fa), p(yb, tb)) if ya + yb < 0 else (p(yb, fb), p(ya, ta))))
                if i:
                    web(p(ya, fa), p(ya, ta))
        x0, last = x1, st["arc"]
    f = T.get("fan")
    if f:
        # (Its lines come together toward the wall's head.)
        wide = f.get("from", last[-1][0])
        pts = [(y, z) for y, _, z in both(last)]
        if wide > last[-1][0]:
            pts = [(-wide, f["z"]), *pts, (wide, f["z"])]
        k = f["half"] / wide
        for s in (-1, 1):
            a = [(CX + s * x0, CY + y, max(z, f["z"]) + lift) for y, z in pts]
            b = [(CX + s * f["to"], CY + y * k, f["z"]) for y, _ in pts]
            for i in range(len(pts) - 1):
                face(roof, [a[i], a[i + 1], b[i + 1], b[i]], (0, 0, -1))
            for p, q in zip(a[1:-1], b[1:-1]):
                beam("steel", (p[0], p[1], p[2] - ph), (q[0], q[1], q[2] - ph), pw * 1.6, ph * 2)
            # (`cross`: thinner ones from each to the next, so far along them.)
            for t in f.get("cross", ()):
                on = [tuple(u + (v - u) * t for u, v in zip(p, q)) for p, q in zip(a[1:-1], b[1:-1])]
                for p, q in zip(on, on[1:]):
                    beam("steel", (p[0], p[1], p[2] - ph), (q[0], q[1], q[2] - ph), pw, ph)


def build_pods(T):
    # GRID "pods": see its comment.
    D, n = T["pods"], T["pods"]["n"]
    (cw, ch), (ww, wh) = T["chord"], T["web"]
    zb, zd, zt = D["z"]
    c, h = D["cell"], D["head"] / 2
    t = math.radians(D["turn"])
    ux, uy = math.cos(t), math.sin(t)
    at = lambda a, b, z: (CX + a * ux - b * uy, CY + a * uy + b * ux, z)
    full = [(0.0, T["plan"][0][1]), *T["plan"], (T["plan"][-1][0], 0.0)]
    # (The walls, a hair out, all round, counterclockwise in the game's frame.)
    quarter = [(x, y) for x, y in full if x > 0.01 and y > 0.01]
    ring = [*((x, -y) for x, y in quarter), *((x, y) for x, y in quarter[::-1]), *((-x, y) for x, y in quarter), *((-x, -y) for x, y in quarter[::-1])]
    ring = [(CX + x, CY + y) for x, y in ring]
    if sum((q[0] - p[0]) * (q[1] + p[1]) for p, q in zip(ring, ring[1:] + ring[:1])) > 0:
        ring = ring[::-1]

    def flat(mat, pts, z):
        q = clip_convex([at(a, b, 0)[:2] for a, b in pts], ring)
        if len(q) >= 3:
            face(mat, [(x, y, z) for x, y in q], (0, 0, -1))

    def bar(a, b, z, w, hh):
        # (As much of it as is inside the walls.)
        p, q = Vector(at(*a, z)), Vector(at(*b, z))
        lo, hi = 0.0, 1.0
        for (x0, y0), (x1, y1) in zip(ring, ring[1:] + ring[:1]):
            side = lambda v: (x1 - x0) * (v.y - y0) - (y1 - y0) * (v.x - x0)  # noqa: B023
            s0, s1 = side(p), side(q)
            if s0 < 0 and s1 < 0:
                return
            if s0 * s1 < 0:
                f = s0 / (s0 - s1)
                lo, hi = (max(lo, f), hi) if s0 < 0 else (lo, min(hi, f))
        if (hi - lo) * (q - p).length > 1.0:
            beam("steel", tuple(p + (q - p) * lo), tuple(p + (q - p) * hi), w, hh, step=T.get("piece", 31.0))

    k = n // 2
    mat, r = D.get("mat", "plaster"), D["ribs"]
    m = D.get("rows", 2)
    for i in range(-k, k + 1):
        for j in range(-k, k + 1):
            a0, a1, b0, b1 = ((v + o) * c for v in (i, j) for o in (-0.5, 0.5))
            ca, cb = i * c, j * c
            inside = clip_convex([at(a, b, 0)[:2] for a, b in ((a0, b0), (a1, b0), (a1, b1), (a0, b1))], ring)
            if len(inside) < 3:
                continue
            if (i + j) % 2:
                flat(SPEC.get("ROOF_MAT", "ceiling"), [(a0, b0), (ca, b0), (ca, cb), (a0, cb)], zd)
                flat(SPEC.get("ROOF_MAT", "ceiling"), [(ca, b0), (a1, b0), (a1, cb), (ca, cb)], zd)
                flat(SPEC.get("ROOF_MAT", "ceiling"), [(a0, cb), (ca, cb), (ca, b1), (a0, b1)], zd)
                flat(SPEC.get("ROOF_MAT", "ceiling"), [(ca, cb), (a1, cb), (a1, b1), (ca, b1)], zd)
                mids = [(ca, b0), (a1, cb), (ca, b1), (a0, cb)]
                for p, q in zip(mids, mids[1:] + mids[:1]):
                    bar(p, q, zb, ww, wh)
                bar((a0, cb), (a1, cb), zb + 0.05, ww, wh)
                continue
            # A pyramid: up from the deck round it, its four sides, its top.
            foot = [(a0, b0), (a1, b0), (a1, b1), (a0, b1)]
            head = [(ca - h, cb - h), (ca + h, cb - h), (ca + h, cb + h), (ca - h, cb + h)]
            whole = all(all((q[0] - p[0]) * (at(*v, 0)[1] - p[1]) - (q[1] - p[1]) * (at(*v, 0)[0] - p[0]) > -1.0 for p, q in zip(ring, ring[1:] + ring[:1])) for v in foot)
            for e in range(4):
                p, q, hp, hq = foot[e], foot[(e + 1) % 4], head[e], head[(e + 1) % 4]
                o = at(ca - (p[0] + q[0]) / 2, cb - (p[1] + q[1]) / 2, 0)
                o = (o[0] - CX, o[1] - CY, -10.0)
                if not whole:
                    # (One the walls cut through: what is up in it isn't seen.)
                    continue
                on = lambda u, v, p=p, q=q, hp=hp, hq=hq: at(*((p[x] + (q[x] - p[x]) * u) * (1 - v) + (hp[x] + (hq[x] - hp[x]) * u) * v for x in (0, 1)), zb + (zt - zb) * v)
                for u in range(2):
                    for v in range(m):
                        face(mat, [on(u / 2, v / m), on((u + 1) / 2, v / m), on((u + 1) / 2, (v + 1) / m), on(u / 2, (v + 1) / m)], o)
                inn = lambda v3, d=0.45, o=Vector(o).normalized(): tuple(Vector(v3) + o * d)
                pipe("steel", inn(on(0.0, 0.0)), inn(on(0.0, 1.0)), r, 4)
                pipe("steel", inn(on(0.5, 0.0)), inn(on(0.0, 1.0)), r, 4)
                pipe("steel", inn(on(0.5, 0.0)), inn(on(1.0, 1.0)), r, 4)
            if whole:
                face(mat, [at(*v, zt) for v in head], (0, 0, -1))
            else:
                flat(SPEC.get("ROOF_MAT", "ceiling"), foot, zd)
    for i in range(n + 1):
        v = (i - n / 2) * c
        for j in range(n):
            w0, w1 = (j - n / 2) * c, (j + 1 - n / 2) * c
            bar((v, w0), (v, w1), zb, cw, ch)
            bar((w0, v), (w1, v), zb + 0.06, cw, ch)
    lp = D.get("lamps")
    for (x0, y0), (x1, y1) in lp["at"] if lp else ():
        for sx in (1, -1):
            for sy in (1, -1):
                for i in range(lp["n"]):
                    f = (i + 0.5) / lp["n"]
                    p = Vector((CX + sx * (x0 + (x1 - x0) * f), CY + sy * (y0 + (y1 - y0) * f), lp["z"]))
                    p += Vector((CX - p.x, CY - p.y, 0)).normalized() * lp.get("in", 0.0)
                    aim = Vector((CX + (p.x - CX) * 0.35, CY + (p.y - CY) * 0.1, 0.0)) - p
                    aim.normalize()
                    u = aim.cross(Vector((0, 0, 1))).normalized()
                    v = u.cross(aim)
                    rim = lambda q, d: [tuple(p + aim * d + (u * math.cos(math.pi * g / 3) + v * math.sin(math.pi * g / 3)) * q) for g in range(6)]  # noqa: B023
                    face("fixture", rim(lp["r"], 0.8), tuple(aim))
                    neck, lip = rim(lp["r"] * 0.45, -0.9), rim(lp["r"], 0.78)
                    for g in range(6):
                        e = (g + 1) % 6
                        face("black", [lip[g], lip[e], neck[e], neck[g]], Vector(lip[g]) + Vector(lip[e]) - 2 * p)
                    if i % 3 == 1:
                        LIGHTS.append(tuple(p + aim * 1.0))


def build_grid():
    T, W = GRID, GRID.get("webMat", "black")
    (hx, hy), foot, top = T["out"], T["foot"], T["top"]
    (mx, my), bars = T.get("mid", (0.0, 0.0)), T.get("bars")
    MX, MY = CX + mx, CY + my
    (cw, ch), (ww, wh) = T["chord"], T["web"]
    both = lambda vs: sorted({s_ * v for v in vs for s_ in (-1, 1)})
    xs, ys = both(T["x"]), both(T["y"])
    # The deck, in squares; the purlins under it.
    gx = MX + np.linspace(-hx, hx, int(math.ceil(2 * hx / 16.0)) + 1)
    gy = MY + np.linspace(-hy, hy, int(math.ceil(2 * hy / 16.0)) + 1)
    plan = [(0.0, T["plan"][0][1]), *T["plan"], (T["plan"][-1][0], 0.0)] if T.get("plan") else None
    # (How far out along a line the walls are, that far off the middle.)
    out_x = lambda y: float(np.interp(abs(y - CY), [q[1] for q in plan[::-1]], [q[0] for q in plan[::-1]])) if plan else 1e6
    out_y = lambda x: float(np.interp(abs(x - CX), [q[0] for q in plan], [q[1] for q in plan])) if plan else 1e6
    inside = lambda x, y: abs(x - CX) < out_x(y) and abs(y - CY) < out_y(x)

    def low(x, y):
        # How high the lower chords are over a point.
        if not T.get("slope"):
            return foot
        (ax, ay), (bx, by), z = T["slope"]
        return foot + (z - foot) * min(1.0, max(0.0, (abs(x - MX) - ax) / (bx - ax), (abs(y - MY) - ay) / (by - ay)))

    if T.get("pods"):
        build_pods(T)
    for x0, x1 in zip(gx, gx[1:]) if not (T.get("steps") or T.get("pods")) else ():
        for y0, y1 in zip(gy, gy[1:]):
            if plan and not any(inside(x, y) for x in (x0, x1) for y in (y0, y1)):
                continue
            z0, z1 = grid_deck(y0), grid_deck(y1)
            face(SPEC.get("ROOF_MAT", "ceiling"), [(x0, y0, z0), (x1, y0, z0), (x1, y1, z1), (x0, y1, z1)], (0, 0, -1))
    piece = T.get("piece", 31.0)
    every, pw, ph, *long = T.get("purlins", (1e3, 0.0, 0.0))
    n = int(2 * hy / every)
    for i in range(1, n) if not (T.get("steps") or T.get("pods")) else ():
        y = MY - hy + 2 * hy * i / n
        beam("steel", (max(MX - hx, CX - out_x(y)), y, grid_deck(y) - ph / 2), (min(MX + hx, CX + out_x(y)), y, grid_deck(y) - ph / 2), pw, ph, step=long[0] if long else 31.0)
    # The trusses. (A web is cut off level at the chords' faces: with its ends
    # inside them, where it is dark, all of it was.)
    def web(a, b, w=ww, h=wh):
        if a[2] > b[2]:
            a, b = b, a
        a, b = Vector(a), Vector(b)
        ax = (b - a).normalized()
        s = ax.cross(Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))).normalized() * (w / 2)
        t = s.cross(ax).normalized() * (h / 2)
        z0, z1 = a.z + ch / 2 + 0.02, b.z - ch / 2 - 0.02
        c = [-s - t, s - t, s + t, t - s]
        lo = [a + o + ax * ((z0 - a.z - o.z) / ax.z) for o in c]
        hi = [b + o + ax * ((z1 - b.z - o.z) / ax.z) for o in c]
        for i in range(4):
            k = (i + 1) % 4
            face(W, [lo[i], lo[k], hi[k], hi[i]], c[i] + c[k])

    if T.get("steps"):
        build_steps(web)
        xs, ys = [], []
    elif T.get("arc"):
        # (Arches side by side: both chords in straight pieces from post to
        # post, a diagonal up toward the middle in each.)
        high = lambda y: float(np.interp(abs(y), [q[0] for q in T["arc"]], [q[2] for q in T["arc"]]))
        stops = np.linspace(-hy, hy, T["panels"] + 1)
        for v in xs:
            at_ = lambda s, z: (MX + v, MY + s, z)  # noqa: B023
            fz = [grid_low(0.0, MY + s) for s in stops]
            for i, (a, b) in enumerate(zip(stops, stops[1:])):
                if min(abs(a), abs(b)) > out_y(MX + v):
                    continue  # (All of it past the walls.)
                beam("steel", at_(a, fz[i]), at_(b, fz[i + 1]), cw, ch)
                beam("steel", at_(a, high(a)), at_(b, high(b)), cw, ch)
                lo, hi, z = (a, b, fz[i]) if (a + b) / 2 < 0 else (b, a, fz[i + 1])
                web(at_(lo, z), at_(hi, high(hi)))
                if i:
                    web(at_(a, fz[i]), at_(a, high(a)))
        xs, ys = [], []
    for rows_, crossing, end, at_ in ((ys, xs, hx, lambda v, s, z: (MX + s, MY + v, z)), (xs, ys, hy, lambda v, s, z: (MX + v, MY + s, z))):
        for v in rows_:
            # (Along the court over the ones across it, a hair, or the two
            # chords' undersides are one plane.)
            up = 0.06 if rows_ is ys else 0.0
            if plan:
                # (From wall to wall, its lower chord bent where it starts to
                # climb.)
                along = rows_ is ys
                far = out_x(MY + v) if along else out_y(MX + v)
                e0, e1 = ((CX - far - MX, CX + far - MX) if along else (CY - far - MY, CY + far - MY))
                if e1 - e0 < 30.0:
                    continue
                fz = lambda s: low(*at_(v, s, 0.0)[:2])
                stops = [e0, *(s for s in crossing if e0 + 6.0 < s < e1 - 6.0), e1]
                mids = [(a + b) / 2 for a, b in zip(stops, stops[1:])]
                beam("steel", at_(v, e0, top + up), at_(v, e1, top + up), cw, ch, step=piece)
                bent = T["slope"][0][0 if along else 1] if T.get("slope") else 0.0
                line_ = sorted({e0, e1, *(s for s in (-bent, bent) if e0 < s < e1), *(s for s in (*stops, *mids) if abs(s) > bent and not (T.get("piece") and not bent))})
                for a, b in zip(line_, line_[1:]):
                    beam("steel", at_(v, a, fz(a) + up), at_(v, b, fz(b) + up), cw, ch, step=piece)
                for a, m, b in zip(stops, mids, stops[1:]):
                    for s, t in ((m, m), (a, m), (b, m)):
                        if top - fz(s) > 2.5 * ch:
                            web(at_(v, s, fz(s)), at_(v, t, top))
                    if not along and b != e1 and top - fz(b) > 2.5 * ch:
                        web(at_(v, b, fz(b)), at_(v, b, top), ww * 1.4, wh * 1.2)
                continue
            reach = end - T.get("short", 0.0)
            for z, e in ((foot + up, reach), (top + up, end)):
                beam("steel", at_(v, -e, z), at_(v, e, z), cw, ch, step=31.0)
            if bars:
                if reach < end:
                    for s in (-1, 1):
                        web(at_(v, s * reach, foot), at_(v, s * (end - cw), top))
                n_ = 2 * int(round(reach / bars))
                for i in range(n_):
                    a, b = (-reach + 2 * reach * j / n_ for j in (i, i + 1))
                    web(at_(v, a, (foot, top)[i % 2]), at_(v, b, (top, foot)[i % 2]))
                continue
            stops = [-end, *crossing, end]
            for a, b in zip(stops, stops[1:]):
                m = (a + b) / 2
                if T.get("vee"):
                    web(at_(v, m, foot), at_(v, m, top))
                    web(at_(v, m, foot), at_(v, a, top))
                    web(at_(v, m, foot), at_(v, b, top))
                elif b - a > 20.0:
                    web(at_(v, m, foot), at_(v, m, top))
                    web(at_(v, a, foot), at_(v, m, top))
                    web(at_(v, b, foot), at_(v, m, top))
                else:
                    web(*((at_(v, a, top), at_(v, b, foot)) if a == -end else (at_(v, a, foot), at_(v, b, top))))
            if rows_ is xs:
                for s in crossing:
                    web(at_(v, s, foot), at_(v, s, top), ww * 1.4, wh * 1.2)
    if T.get("skew"):
        # (Cornerwise: along x - y = c and x + y = c, each cut off where the
        # walls' outline is.)
        gap, (pw, ph) = T["skew"]["every"], T["skew"]["post"]
        full = [(a_, b_) for a_, b_ in plan]
        ring_ = [*full, *((x, -y) for x, y in full[-2::-1]), *((-x, -y) for x, y in full[1:]), *((-x, y) for x, y in full[-2:0:-1])]
        for way in (1, -1):
            for k in range(-40, 40):
                c = (k + 0.5) * gap
                # (Where it leaves the outline: t along it, x = (t + c) / 2.)
                ts = []
                for (x0, y0), (x1, y1) in zip(ring_, ring_[1:] + ring_[:1]):
                    d0, d1 = x0 - way * y0 - c, x1 - way * y1 - c
                    if d0 * d1 < 0:
                        f = d0 / (d0 - d1)
                        x, y = x0 + f * (x1 - x0), y0 + f * (y1 - y0)
                        ts.append(x + way * y)
                if len(ts) < 2 or max(ts) - min(ts) < 80.0:
                    continue
                e0, e1 = min(ts), max(ts)
                at_ = lambda t, z: (MX + (t + c) / 2, MY + way * (t - c) / 2, z)  # noqa: B023
                up = 0.06 if way > 0 else 0.0
                # (The other way's trusses cross it at every t = gap * (j + 1/2).)
                stops = [(j + 0.5) * gap for j in range(int(e0 / gap) - 2, int(e1 / gap) + 2) if e0 + 8.0 < (j + 0.5) * gap < e1 - 8.0]
                for z in (foot, top):
                    beam("steel", at_(e0, z + up), at_(e1, z + up), cw, ch, step=T.get("piece", 62.0))
                for a_, b_ in zip([e0, *stops], [*stops, e1]):
                    lo, hi = (a_, b_) if abs(a_) < abs(b_) else (b_, a_)
                    web(at_(lo, foot), at_(hi, top))
                if way > 0:
                    for t in stops:
                        web(at_(t, foot), at_(t, top), pw, ph)
    for (xa, ya), (xb, yb), z0, z1, w, gap in T.get("walks", ()):
        a_, b_ = Vector((CX + xa, CY + ya, 0)), Vector((CX + xb, CY + yb, 0))
        ln = (b_ - a_).length
        ax = (b_ - a_) / ln
        side = Vector((-ax.y, ax.x, 0)) * (w / 2)
        n_ = max(1, round(ln / gap))
        beam("steel", tuple(a_ + Vector((0, 0, z0))), tuple(b_ + Vector((0, 0, z0))), w, 0.35, step=31.0)
        for s in (-1, 1):
            beam("steel", tuple(a_ + side * s + Vector((0, 0, z1))), tuple(b_ + side * s + Vector((0, 0, z1))), 0.45, 0.45, step=31.0)
            for i in range(n_):
                p, q = a_ + side * s + ax * (ln * i / n_), a_ + side * s + ax * (ln * (i + 1) / n_)
                for u_, v_ in (((p, z0), (p, z1)), ((p, z0), (q, z1)) if i % 2 else ((q, z0), (p, z1))):
                    web((u_[0].x, u_[0].y, u_[1]), (v_[0].x, v_[0].y, v_[1]), 0.3, 0.3)
    if T.get("cross"):
        z, w, h = T["cross"]
        for xa, xb in zip(xs, xs[1:]):
            for ya, yb in zip(ys, ys[1:]):
                # (One a hair over the other where they meet.)
                beam("steel", (MX + xa, MY + ya, z), (MX + xb, MY + yb, z), w, h)
                beam("steel", (MX + xa, MY + yb, z + 0.06), (MX + xb, MY + ya, z + 0.06), w, h)
    for a, b, w, h, *mat in T.get("beams", ()):
        beam(mat[0] if mat else "steel", a, b, w, h, step=31.0)
    bd = T.get("boards")
    for x, y in bd["at"] if bd else ():
        (w, d), x, y, z = bd["size"], CX + x, CY + y, bd["z"]
        # (None whose middle is past the walls.)
        if not inside(x, y):
            continue
        face(bd["mat"], [(x + a * w / 2, y + b * d / 2, z) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))], (0, 0, -1))
    for x, y, z, n, gap in T["floods"]["at"] if T.get("floods") else ():
        # (Each a box tipped in at the court, a yoke up to the walk over it.)
        for sx in {1, -1} if x else {1}:
            for sy in (1, -1):
                for i in range(n):
                    px, py = CX + sx * (x + (i - (n - 1) / 2) * gap), CY + sy * y
                    aim = Vector((min(COURT_W - 10, max(10, px)) * 0.6 + CX * 0.4 - px, CY + sy * 8.0 - py, -z)).normalized()
                    u_ = aim.cross(Vector((0, 0, 1))).normalized()
                    v_ = u_.cross(aim)
                    c = Vector((px, py, z))
                    fw, fh = T["floods"].get("size", (0.95, 0.75))
                    box("steel", tuple(c - aim * 0.55), (aim, u_, v_), (0.5, fw, fh))
                    face("fixture", [tuple(c + u_ * ((fw - 0.15) * a) + v_ * ((fh - 0.15) * b)) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))], aim)
                    pipe("steel", (px, py, z + 0.6), (px, py, z + 2.2), 0.08, 4)
                    LIGHTS.append(tuple(c + aim * 0.4))
                    FLOODS.append(LIGHTS[-1])
    for x, y, z0, z1, r in T.get("drums", ()):
        pipe("column", (CX + x, CY + y, z0 + 0.5), (CX + x, CY + y, z1), r * 0.72, 10)
        ring = lambda q, z: [(CX + x + q * math.cos(k * math.pi / 5), CY + y + q * math.sin(k * math.pi / 5), z) for k in range(10)]
        lip, neck = ring(r, z0), ring(r * 0.72, z0 + 0.5)
        for k in range(10):
            j = (k + 1) % 10
            face("column", [lip[k], lip[j], neck[j], neck[k]], (lip[k][0] + lip[j][0] - 2 * (CX + x), lip[k][1] + lip[j][1] - 2 * (CY + y), 1.0))
        # (Its plates, one in another.)
        for q, z, m in ((r, z0, "column"), (r * 0.74, z0 - 0.06, "black"), (r * 0.6, z0 - 0.12, "column"), (r * 0.36, z0 - 0.18, "black"), (r * 0.24, z0 - 0.24, "column")):
            face(m, ring(q, z), (0, 0, -1))
    for (xa, ya), (xb, yb), z, w, h in T.get("ducts", ()):
        for s in (-1, 1):
            beam("column", (MX + xa, MY + s * ya, z), (MX + xb, MY + s * yb, z), w, h, step=16.0)
    for (xa, ya), (xb, yb), z, r in T.get("tubes", ()):
        a, b = (CX + xa, CY + ya, z), (CX + xb, CY + yb, z)
        pipe("column", a, b, r, 10, step=16.0)
        t = (Vector(b) - Vector(a)).normalized()
        u = Vector((-t.y, t.x, 0))
        for c, o in ((a, -t), (b, t)):
            face("column", [Vector(c) + u * (r * math.cos(k * math.pi / 5)) + Vector((0, 0, r * math.sin(k * math.pi / 5))) for k in range(10)], o)
    for x, y, zt, zf, swing, w in T.get("arrays", ()):
        way, n_ = (-1 if y > 0 else 1), 7
        at = lambda t, d: (y + CY + way * (swing * t * t + d), zt + (zf - zt) * t)
        for i in range(n_):
            t0, t1 = i / n_, (i + 0.94) / n_
            (y0, z0), (y1, z1), (y2, z2), (y3, z3) = at(t0, 0.0), at(t0, 2.0), at(t1, 2.0), at(t1, 0.0)
            for (ya, za), (yb, zb), o in (((y0, z0), (y3, z3), -way), ((y1, z1), (y2, z2), way)):
                face("black", [(CX + x - w / 2, ya, za), (CX + x + w / 2, ya, za), (CX + x + w / 2, yb, zb), (CX + x - w / 2, yb, zb)], (0, o, 0))
            for s in (-1, 1):
                face("black", [(CX + x + s * w / 2, yy, zz) for yy, zz in ((y0, z0), (y1, z1), (y2, z2), (y3, z3))], (s, 0, 0))
        for s in (-1, 1):
            pipe("steel", (CX + x + s * w * 0.4, y + CY + way, zt), (CX + x + s * w * 0.4, y + CY + way, ZROOF), 0.06, 4)
    flat = lambda x, y: grid_deck(y, x)
    hang_cases(T.get("cases", ()), "black", flat)
    for x, y in T["lamps"]:
        PENDANTS.extend((MX + sx * x, MY + sy * y, T["lampZ"]) for sx in ((1, -1) if x else (1,)) for sy in ((1, -1) if y else (1,)))
    PENDANTS.extend((CX + x, CY + y, T["lampZ"]) for x, y in T.get("lampsAt", ()))
    fl = T.get("banks")
    for x, y in fl["at"] if fl else ():
        w, h = fl["size"]
        for sx in (1, -1) if x else (1,):
            for sy in (1, -1) if y else (1,):
                p = Vector((CX + sx * x, CY + sy * y, fl["z"]))
                aim = Vector((-sx * x * 0.4, -sy * y, -fl["z"])).normalized()
                ax = aim.cross(Vector((0, 0, 1))).normalized()
                up = ax.cross(aim)
                box("black", p, (ax, up, aim), (w / 2, h / 2, 0.35))
                face("fixture", [p + aim * 0.38 + ax * (a * w * 0.46) + up * (b * h * 0.44) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))], aim)
                q = p + aim * 0.6
                LIGHTS.append((q.x, q.y, q.z))
    st = T.get("strips")
    for x, y in st["at"] if st else ():
        (w, d, h), x, y, z = st["size"], CX + x, CY + y, st["z"]
        box("plaster", (x, y, z + h / 2 + 0.03), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (w / 2, d / 2, h / 2))
        face("fixture", [(x + a * (w / 2 - 0.06), y + b * (d / 2 - 0.06), z) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))], (0, 0, -1))
        for s in (-1, 1):
            pipe("steel", (x + s * w * 0.42, y, z + h), (x + s * w * 0.42, y, foot - ch / 2), 0.03, 3)
        STRIP_LAMPS.append((x, y, z - 0.05, w, d))
    hang_lamps(flat, "steel")
    if T.get("bells"):
        # (Each lamp's other ones, dark: a cluster at the end of an arm.)
        n_, r_, out_, mat_ = T["bells"]
        for x, y, z in PENDANTS:
            cx = x + (out_ if x < CX else -out_)
            beam("steel", (x, y, z + 2.2), (cx, y, z + 2.2), 0.12, 0.12)
            for i in range(n_):
                a = 2 * math.pi * i / n_
                bx, by = cx + 1.1 * r_ * math.cos(a), y + 1.1 * r_ * math.sin(a)
                rim = [(bx + r_ * math.cos(math.pi * k / 3), by + r_ * math.sin(math.pi * k / 3), z + 0.3) for k in range(6)]
                for k in range(6):
                    b, c = rim[k], rim[(k + 1) % 6]
                    face(mat_, [b, c, (bx, by, z + 2.0)], (b[0] + c[0] - 2 * bx, b[1] + c[1] - 2 * by, 0.6))
                face("black", rim, (0, 0, -1))
    print("grid: lamps", len(PENDANTS), "floodlights", len(LIGHTS) if fl else 0)


def hip_z(x, y):
    # How high the deck is over (x, y); over the diamond, its fabric.
    px, py = abs(x - CX), abs(y - CY)
    (sx, sy, zs, crown), ((ax, ay), (bx, by), ze) = HIP["sky"], HIP["eave"]
    m = px / sx + py / sy
    if m <= 1.0:
        return zs + (crown - zs) * (1 - m * m)
    # (Over a side's plane, an end's; or between its two trusses, a corner's:
    # how far down it, the line across it there the one through the point.)
    side, end = (py - sy) / (ay - sy), (px - sx) / (bx - sx)
    if side > 0 and px <= ax * side:
        return zs + (ze - zs) * min(1.0, side)
    if end > 0 and py <= by * end:
        return zs + (ze - zs) * min(1.0, end)
    lo, hi = 0.0, 1.0
    for _ in range(24):
        t = (lo + hi) / 2
        (x0, y0), (x1, y1) = (ax * t, sy + (ay - sy) * t), (sx + (bx - sx) * t, by * t)
        lo, hi = (t, hi) if (px - x0) * (y0 - y1) + (py - y0) * (x1 - x0) > 0 else (lo, t)
    return zs + (ze - zs) * lo


def build_hip():
    T, W = HIP, "steel"
    (sx, sy, zs, crown), ((ax, ay), (bx, by), ze) = T["sky"], T["eave"]
    CL = SPEC.get("ROOF_MAT", "ceiling")
    turned = [(1, 1), (-1, 1), (-1, -1), (1, -1)]
    at = lambda q, x, y, z: (CX + q[0] * x, CY + q[1] * y, z)
    down = (0, 0, -1)
    mix = lambda p, q, t: tuple(a + (b - a) * t for a, b in zip(p, q))
    # The fabric, in rings from its edges to its crown.
    rings = [1.0, 0.8, 0.6, 0.4, 0.2, 0.0]
    n = 4
    for q in turned:
        for m0, m1 in zip(rings, rings[1:]):
            for i in range(n):
                p = [at(q, sx * m * (1 - f), sy * m * f, zs + (crown - zs) * (1 - m * m)) for m, f in ((m0, i / n), (m0, (i + 1) / n), (m1, (i + 1) / n), (m1, i / n))]
                face("suiteCeil", p if m1 else p[:3], down)
    # The deck: a corner's plane between its two great trusses, half a side's
    # and half an end's either side of it.
    NT, NS = 6, 5
    ts = [i / NT for i in range(NT + 1)]
    D0, D1, E0, E1 = (0.0, sy, zs), (sx, 0.0, zs), (ax, ay, ze), (bx, by, ze)
    on = lambda s, t: mix(mix(D0, D1, s), mix(E0, E1, s), t)
    for q in turned:
        for t0, t1 in zip(ts, ts[1:]):
            for i in range(NS):
                p = [at(q, *on(s, t)) for s, t in ((i / NS, t0), ((i + 1) / NS, t0), ((i + 1) / NS, t1), (i / NS, t1))]
                # (Not flat, these: in two.)
                face(CL, p[:3], down)
                face(CL, [p[0], *p[2:]], down)
            for a, b in ((D0, E0), (D1, E1)):
                p, r = mix(a, b, t0), mix(a, b, t1)
                o = (lambda v: (0.0, v[1], v[2])) if a is D0 else (lambda v: (v[0], 0.0, v[2]))
                f = [at(q, *v) for v in (o(p), p, r, o(r))]
                face(CL, f if t0 else f[1:], down)

    def truss(a, b, top, depth, panel, chord, web, posts=True):
        # From a to b (x, y): its upper chord at top(share of the way), its
        # lower one depth(share) down.
        ln = math.dist(a, b)
        k = max(2, int(round(ln / panel)))
        p = lambda i, d: (*mix(a, b, i / k), top(i / k) - d * depth(i / k))
        for d in (0.0, 1.0):
            beam(W, p(0, d), p(k, d), chord[d > 0], chord[d > 0] * 0.9, step=24.0)
        for i in range(k):
            beam(W, p(i, i % 2), p(i + 1, (i + 1) % 2), web, web)
            if posts and i:
                beam(W, p(i, 0.0), p(i, 1.0), web, web)

    # The great trusses, each on a post where it lands.
    f0, f1, land = T["foot"]
    for q in turned:
        for a, b in ((D0, E0), (D1, E1)):
            p, r = at(q, *a), mix(at(q, *a), at(q, *b), land)
            top = lambda t: zs + (ze - zs) * land * t - 1.0
            truss(p[:2], r[:2], top, lambda t: top(t) - f0 - (f1 - f0) * t, T["web"], (1.0, 2.2), 0.7)
            beam(W, (*r[:2], T["post"]), (*r[:2], f1), 1.6, 1.6)
            # Its lamps, along its side toward the floor.
            v = Vector((r[0] - p[0], r[1] - p[1], f1 - f0))
            c = Vector((*p[:2], f0)) + v * (T["cluster"] / land)
            v.normalize()
            for i in range(4):
                floodlight(c + v * (2.2 * (i - 1.5)) - Vector((0, 0, 1.6)))
    # Along the diamond's edges, its floodlights in a row under each.
    for k, q in enumerate(turned):
        a, b = at(q, sx, 0.0, 0.0)[:2], at(q, 0.0, sy, 0.0)[:2]
        truss(a, b, lambda t: zs - 0.6, lambda t: zs - 0.6 - f0, 9.5, (1.3, 1.5), 0.6)
        for i in range(T["lamps"]):
            x, y = mix(a, b, (i + 0.7) / (T["lamps"] + 0.4))
            floodlight(Vector((x, y, f0 - 1.6)))
            LIGHTS.append((x, y, f0 - 2.2))
    # The joists down the corners' planes; the purlins across the others'.
    nj, deep = T["joists"]
    for q in turned:
        for i in range(1, nj + 1):
            a, b = at(q, *on(i / (nj + 1), 0.0)), at(q, *on(i / (nj + 1), 0.97))
            truss(a[:2], b[:2], lambda t: zs + (ze - zs) * 0.97 * t - 0.5, lambda t: deep, T["web"], (0.5, 0.7), 0.4, posts=False)
    for t in (0.3, 0.5, 0.7, 0.88):
        for s in (-1, 1):
            z = zs + (ze - zs) * t - 0.8
            x, y = ax * t, sy + (ay - sy) * t
            beam(W, (CX - x, CY + s * y, z), (CX + x, CY + s * y, z), 0.7, 1.3, step=24.0)
            x, y = sx + (bx - sx) * t, by * t
            beam(W, (CX + s * x, CY - y, z), (CX + s * x, CY + y, z), 0.7, 1.3, step=24.0)
    # The duct along the wall, its dark outlets toward the floor.
    corners, z, r, every = T["duct"]
    ring = [(CX + u * x, CY + v * y) for u, v, o in ((1, 1, 1), (-1, 1, -1), (-1, -1, 1), (1, -1, -1)) for x, y in (corners[::-1] if o > 0 else corners)]
    for a, b in zip(ring, ring[1:] + ring[:1]):
        k = 0.42 * r / math.dist(a, b)
        pipe("column", (*mix(a, b, -k), z), (*mix(b, a, -k), z), r, 8, step=24.0)
        v = Vector((b[0] - a[0], b[1] - a[1], 0)).normalized()
        o = Vector((-v.y, v.x, 0))
        if o.dot(Vector((CX - a[0], CY - a[1], 0))) < 0:
            o = -o
        n = int(math.dist(a, b) / every)
        for i in range(n):
            c = Vector((*mix(a, b, (i + 0.5) / n), z)) + o * (r + 0.06)
            face("black", [c + v * (0.75 * math.cos(j * math.pi / 4)) + Vector((0, 0, 0.75 * math.sin(j * math.pi / 4))) for j in range(8)], o)
    # What hangs over the floor: the steel grid, the speakers.
    if T.get("frame"):
        x0, x1, y0, y1, z, every = T["frame"]
        nx, ny = (int(round((b - a) / every)) for a, b in ((x0, x1), (y0, y1)))
        X, Y = (lambda i: CX + x0 + (x1 - x0) * i / nx), (lambda j: CY + y0 + (y1 - y0) * j / ny)
        for h in (0.0, 3.0):
            for i in range(nx + 1):
                beam(W, (X(i), Y(0), z + h), (X(i), Y(ny), z + h), 0.3, 0.3)
            for j in range(ny + 1):
                beam(W, (X(0), Y(j), z + h), (X(nx), Y(j), z + h), 0.3, 0.3)
        for i in range(nx + 1):
            for j in range(ny):
                beam(W, (X(i), Y(j), z + 3.0 * (j % 2)), (X(i), Y(j + 1), z + 3.0 * ((j + 1) % 2)), 0.2, 0.2)
        for i in (0, nx // 2, nx):
            for j in (0, ny):
                pipe(W, (X(i), Y(j), z + 3.0), (X(i), Y(j), hip_z(X(i), Y(j)) - 1.0), 0.06, 4)
    hang_cases(T.get("cases", ()), "column", hip_z)
    for x, y, z, way_, boxes in T.get("arrays", ()):
        t = math.radians(way_)
        speaker(CX + x, CY + y, z, math.cos(t), math.sin(t), boxes=boxes, w=4.2, h=1.35, d=2.6, hang=hip_z(CX + x, CY + y) - 2.0, mat="column", curl=-32.0)
    if T.get("heart"):
        x, y, z0, z1, w = T["heart"]
        for k in range(4):
            t = math.pi * k / 2
            speaker(CX + x + math.cos(t) * w * 0.32, CY + y + math.sin(t) * w * 0.32, z1, math.cos(t), math.sin(t), boxes=9, w=w * 0.3, h=(z1 - z0) / 9.0, d=1.8, hang=z1 + 1.2, mat="column", curl=-52.0)
        box("column", (CX + x, CY + y, z1 + 0.9), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (w / 2, w / 2, 0.45))
        for u, v in turned:
            box("column", (CX + x + u * w * 0.33, CY + y + v * w * 0.33, z1 + 2.3), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (1.0, 1.0, 1.1))
            pipe(W, (CX + x + u * w * 0.2, CY + y + v * w * 0.2, z1 + 1.3), (CX + x + u * w * 0.2, CY + y + v * w * 0.2, hip_z(CX + x, CY + y) - 1.0), 0.06, 4)
    print("hip: court lamps", len(LIGHTS))


def crown_z(x, y):
    # How high the deck is over (x, y), or the fabric.
    px, py = abs(x - CX), abs(y - CY)
    (tx, ty, z0), top = CROWN["tips"], CROWN["top"]
    u = px / tx + py / ty
    if u <= 1.0:
        return crown_sail((1 - px / tx + py / ty) / 2, (1 - px / tx - py / ty) / 2, True)
    # (Between two arches: how far across from the one to the other.)
    n = (ty / math.hypot(tx, ty), tx / math.hypot(tx, ty))
    d = px * n[0] + py * n[1]
    last = None
    for (ax, ay), (bx, by), z, rise in CROWN["arches"]:
        da = ax * n[0] + ay * n[1]
        t = min(1.0, max(0.0, ((px - ax) * (bx - ax) + (py - ay) * (by - ay)) / ((bx - ax) ** 2 + (by - ay) ** 2)))
        za = z + 4 * rise * t * (1 - t)
        if last and d <= da:
            return last[1] + (za - last[1]) * max(0.0, d - last[0]) / (da - last[0])
        last = (da, za)
    return last[1]


def crown_sail(u, v, flat=False):
    # The fabric's height, u and v (0-1) along its sides from the point over
    # the left end: up from the arches at its edges to its middle.
    (_, _, z0), top, rise = CROWN["tips"], CROWN["top"], CROWN["arches"][0][3]
    f, g = 4 * u * (1 - u), 4 * v * (1 - v)
    return z0 + rise * (f + g) + (top - z0 - 2 * rise) * f * g


def build_crown():
    T, W = CROWN, "steel"
    CL = SPEC.get("ROOF_MAT", "ceiling")
    (tx, ty, z0), arches = T["tips"], T["arches"]
    turned = [(1, 1), (-1, 1), (-1, -1), (1, -1)]
    down = (0, 0, -1)

    def on(q, i, t, dz=0.0):
        (ax, ay), (bx, by), z, rise = arches[i]
        return (CX + q[0] * (ax + (bx - ax) * t), CY + q[1] * (ay + (by - ay) * t), z + 4 * rise * t * (1 - t) + dz)

    mix = lambda p, r, t: tuple(a + (b - a) * t for a, b in zip(p, r))
    NT, last = 10, len(arches) - 1
    for q in turned:
        for i in range(last):
            for k in range(NT):
                p, r = [on(q, i, k / NT), on(q, i, (k + 1) / NT)], [on(q, i + 1, k / NT), on(q, i + 1, (k + 1) / NT)]
                m = [mix(a, b, 0.5) for a, b in zip(p, r)]
                for a, b in ((p, m), (m, r)):
                    face(CL, [a[0], a[1], b[1]], down)
                    face(CL, [a[0], b[1], b[0]], down)
            # The light trusses from the one arch down to the next.
            n = T["ribs"]
            for k in range(1, n):
                a, b = on(q, i, k / n, -0.9), on(q, i + 1, k / n, -0.9)
                beam(W, a, b, 0.45, 0.6)
                if k % 3 == 0:
                    beam(W, mix(a, b, 0.04)[:2] + (mix(a, b, 0.04)[2] - 2.6,), mix(a, b, 0.96)[:2] + (mix(a, b, 0.96)[2] - 2.6,), 0.7, 0.7)
            # The arch itself, a big round tube.
            pts = [on(q, i, k / 12, -1.6) for k in range(13)]
            for a, b in zip(pts, pts[1:]):
                pipe("column", a, b, 1.25, 6)
        # Behind its foot at each end: down from the fabric's point to the wall.
        for k, (foot, tip) in enumerate((((arches[1][0]), (tx, 0.0)), ((arches[1][1]), (0.0, ty)))):
            w = (foot[0], 0.0) if k == 0 else (0.0, foot[1])
            z1 = arches[1][2]
            face(CL, [(CX + q[0] * x, CY + q[1] * y, z) for x, y, z in ((*tip, z0), (*foot, z1), (*w, z1))], down)

    # The fabric: its squares, each a little fuller in its middle; the trusses
    # between them, a white tube bowed across each.
    C = T["cells"]
    plan = lambda u, v: (CX + tx * (u + v - 1), CY + ty * (u - v))
    full = lambda u, v: 2.6 * abs(math.sin(math.pi * u * C) * math.sin(math.pi * v * C))
    sail = lambda u, v, dz=0.0: (*plan(u, v), crown_sail(u, v) + full(u, v) + dz)
    for i in range(2 * C):
        for j in range(2 * C):
            u0, u1, v0, v1 = i / (2 * C), (i + 1) / (2 * C), j / (2 * C), (j + 1) / (2 * C)
            # (In flat halves: a bent one is looked at from beside itself.)
            face("suiteCeil", [sail(u0, v0), sail(u1, v0), sail(u1, v1)], down)
            face("suiteCeil", [sail(u0, v0), sail(u1, v1), sail(u0, v1)], down)
    for i in range(1, C):
        for f in (lambda t, c=i / C: (c, t), lambda t, c=i / C: (t, c)):
            pts = [(*plan(*f(k / C)), crown_sail(*f(k / C)) - 1.0) for k in range(C + 1)]
            for a, b in zip(pts, pts[1:]):
                beam("fascia", a, b, 0.5, 1.5)
    for i in range(C):
        for j in range(1, C):
            for f in (lambda t: ((i + t) / C, j / C), lambda t: (j / C, (i + t) / C)):
                pts = [(*plan(*f(t)), crown_sail(*f(t)) - 0.9 + 4.0 * t * (1 - t)) for t in (0.0, 0.33, 0.67, 1.0)]
                for a, b in zip(pts, pts[1:]):
                    pipe("column", a, b, 0.35, 4)
    # Its cables under it, and the white masts that stand on them.
    low = lambda i, j: (*plan(i / C, j / C), crown_sail(i / C, j / C) - 16.0 * (0.35 if 1 in (i, j) or C - 1 in (i, j) else 1.0))
    for i in range(1, C):
        for j in range(1, C):
            x, y, z = low(i, j)
            pipe("column", (x, y, z), (x, y, crown_sail(i / C, j / C) - 1.0), 0.35, 4)
        for f in (lambda k, i=i: low(i, k), lambda k, i=i: low(k, i)):
            pts = [f(k) for k in range(1, C)]
            for a, b in zip(pts, pts[1:]):
                beam("black", a, b, 0.14, 0.14)

    # The rows of lamps, each on its box truss hung from the roof.
    for (x0, y0), (x1, y1), z, n in T["rows"]:
        for sx, sy in turned if y0 and x0 else ((1, 1), (-1, 1)) if x0 else ((1, 1), (1, -1)):
            a, b = (CX + sx * x0, CY + sy * y0, z), (CX + sx * x1, CY + sy * y1, z)
            for h in (0.6, 2.6):
                beam("alum", (a[0], a[1], z + h), (b[0], b[1], z + h), 0.35, 0.35, step=30.0)
            for i in range(n):
                p = mix(a, b, (i + 0.5) / n)
                floodlight(Vector(p))
                LIGHTS.append((p[0], p[1], z - 0.6))
            m = max(2, int(math.dist(a, b) / 24.0))
            for i in range(m + 1):
                p = mix(a, b, i / m)
                pipe(W, (p[0], p[1], z + 2.6), (p[0], p[1], crown_z(p[0], p[1]) - 0.5), 0.07, 3)
    for x, y, z, way_, boxes in T.get("arrays", ()):
        for q in turned:
            t = math.radians(way_)
            speaker(CX + q[0] * x, CY + q[1] * y, z, q[0] * math.cos(t), q[1] * math.sin(t), boxes=boxes, w=4.2, h=1.35, d=2.6, hang=crown_z(CX + x, CY + y) - 2.0, mat="column", curl=-32.0)
    print("crown: lamps", len(LIGHTS))


def round_saddle(T, CL, spots):
    # A saddle's deck over a round wall, all that is let into it, its lamps.
    R, down = T["round"], (0, 0, -1)
    at = lambda x, y, d=0.0: (CX + x, CY + y, saddle_z(CX + x, CY + y) - d)
    half = lambda v: math.sqrt(max(0.0, R * R - v * v))

    def marks(a, b, step, extra=()):
        # From a to b by the steps counted from 0, and where another part starts: no step
        # so near one of those, or an end, that only a sliver would be between them.
        k0, k1 = math.ceil(a / step - 1e-6), math.floor(b / step + 1e-6)
        kept = sorted({a, b, *(e for e in extra if a + 0.05 < e < b - 0.05)})
        return sorted({*kept, *(k * step for k in range(k0, k1 + 1) if min(abs(k * step - v) for v in kept) > step / 5)})

    (px0, px1, py0, py1), pale = T.get("pale", ((0, 0, 0, 0), None))
    sl = T.get("slots")
    # (Closer together at both ends, where the round cuts long pieces off them.)
    ys = marks(-R, R, T["square"], (py0, py1, *(s * f * R for s in (-1, 1) for f in (0.93, 0.97)), *((s * y for s in (-1, 1) for y in sl["y"]) if sl else ())))
    for ya, yb in zip(ys, ys[1:]):
        ym = (ya + yb) / 2
        slot = sl and sl["y"][0] < abs(ym) < sl["y"][1]
        ha, hb = half(ya), half(yb)
        h = min(ha, hb)
        xs = marks(-h, h, T["square"], (px0, px1, *(sl["x"] if slot else ())))
        cells = [((x0, x0), (x1, x1)) for x0, x1 in zip(xs, xs[1:])]
        # (Out past those: up to the wall, as it bends.)
        if abs(ha - hb) > 0.05:
            cells = [((-ha, -hb), (-h, -h)), *cells, ((h, h), (ha, hb))]
        for (a0, b0), (a1, b1) in cells:
            xm = (a0 + b0 + a1 + b1) / 4
            gone = slot and sl["x"][0] < xm < sl["x"][1]
            mat = "black" if gone else pale if pale and px0 < xm < px1 and py0 < ym < py1 else CL
            d = -3.0 if gone else 0.0
            p = [at(a0, ya, d), at(a1, ya, d), at(b1, yb, d), at(b0, yb, d)]
            for t in ((p[0], p[1], p[2]), (p[0], p[2], p[3])):
                if min(math.dist(t[i], t[i - 1]) for i in range(3)) > 0.02:
                    face(mat, list(t), down)
    every, w, mat = T["cables"]
    for k in range(-int(R / every), int(R / every) + 1):
        c = k * every
        h = half(c)
        if h < 4.0:
            continue
        for turn in (lambda s, t: (s, t), lambda s, t: (t, s)):
            along = turn(1, 0)[0] == 1
            if along and sl and sl["y"][0] - 0.1 < abs(c) < sl["y"][1] + 0.1:
                continue
            # (Bent where the deck's pieces are: anywhere else it would sink in between.)
            cut = [v for v in (marks(-h, h, T["square"]) if along else ys) if abs(v) < h - 0.5]
            for a, b in zip([-h, *cut], [*cut, h]):
                face(mat, [at(*turn(*v), 0.12) for v in ((a, c - w / 2), (b, c - w / 2), (b, c + w / 2), (a, c + w / 2))], down)
    for x, y, a, b in T.get("vents", ()):
        face("black", [at(x + i * a, y + j * b, 0.2) for i, j in ((-1, -1), (1, -1), (1, 1), (-1, 1))], down)
    if sl:
        (y0, y1), (x0, x1), gap = sl["y"], sl["x"], sl["every"]
        yl, by = sl["lamps"]
        for s in (-1, 1):
            for i in range(int(round((x1 - x0) / gap))):
                x = x0 + (i + 0.5) * gap
                face("glowWhite", [at(x + a, s * y, 0.05) for a, y in ((-0.45, y0), (0.45, y0), (0.45, y1), (-0.45, y1))], down)
            n = int(round((x1 - x0) / by))
            for i in range(n):
                spots(at(x0 + (i + 0.5) * by, s * yl, 1.6), (0.0, 0.0, 0.0), 0)
    c = T.get("cross")
    if c:
        for s in (-1, 1):
            face("black", [at(s * c["x"] + a, b, 0.2) for a, b in ((-0.8, -c["half"]), (0.8, -c["half"]), (0.8, c["half"]), (-0.8, c["half"]))], down)
            for y in c["lamps"]:
                x, y_, z = at(s * c["x"], y, 0.9)
                face("fixture", [(x + 0.55 * i, y_ + 0.55 * j, z) for i, j in ((-1, -1), (1, -1), (1, 1), (-1, 1))], down)


def dome_saddle(T, CL, W, spots):
    # A dome on spokes over a round wall: its deck, its trusses, its lamps.
    n, turn = T["n"], math.radians(T.get("turn", 0.0))
    at = lambda i, r, z: (CX + r * math.cos(turn + 2 * math.pi * i / n), CY + r * math.sin(turn + 2 * math.pi * i / n), z)
    zs = {k: (lambda r, k=k: float(np.interp(r, *zip(*T[k])))) for k in ("deck", "foot")}
    chord, web = T.get("chord", 0.7), T.get("web", 0.45)
    for i in range(n):
        for (r0, z0), (r1, z1) in zip(T["deck"], T["deck"][1:]):
            q = [at(i, r0, z0), at(i + 1, r0, z0), at(i + 1, r1, z1), at(i, r1, z1)]
            face(CL, q if r0 else [q[0], *q[2:]], (0, 0, -1))
        if T.get("bare"):
            continue
        rs = [r for r, _ in T["foot"]]
        ro = sorted({*rs, *((a + b) / 2 for a, b in zip(rs, rs[1:]))})
        lo = [at(i, r, zs["foot"](r)) for r in ro]
        hi = [at(i, r, zs["deck"](r) - 0.7) for r in ro]
        for p, q in zip(lo[::2], lo[2::2]):
            beam(W, p, q, chord, chord, step=60.0)
        # (A bar from foot to top and back down again.)
        for j in range(len(ro) - 1):
            beam(W, *((lo[j], hi[j + 1]) if j % 2 == 0 else (hi[j], lo[j + 1])), web, web, step=60.0)
        for r in T.get("rings", ()):
            beam(W, at(i, r, zs["foot"](r)), at(i + 1, r, zs["foot"](r)), chord, chord, step=60.0)
        for r in T.get("hoops", ()):
            beam(W, at(i, r, zs["deck"](r) - 0.7), at(i + 1, r, zs["deck"](r) - 0.7), web, web, step=60.0)
    under = lambda r: zs["foot"](r) - 0.15
    if T.get("drum"):
        # (Its side, its foot: that one lit only off the floor, its own material.)
        r, z, mat, foot = T["drum"]
        for i in range(n):
            face(mat, [at(i, r, z), at(i + 1, r, z), at(i + 1, r, zs["deck"](r)), at(i, r, zs["deck"](r))], (math.cos(turn + 2 * math.pi * (i + 0.5) / n), math.sin(turn + 2 * math.pi * (i + 0.5) / n), 0))
            face(foot, [(CX, CY, z), at(i, r, z), at(i + 1, r, z)], (0, 0, -1))

    def lamp(a, r0, r1, w, z0, z1):
        # (One let into the ceiling, along a line out from the middle.)
        c, t = math.cos(a), math.sin(a)
        face("glowWhite", [(CX + r * c - u * t, CY + r * t + u * c, z) for r, u, z in ((r0, -w / 2, z0), (r1, -w / 2, z1), (r1, w / 2, z1), (r0, w / 2, z0))], (0, 0, -1))

    for k, a0, r0, r1, w in T.get("strips", ()):
        for i in range(k):
            lamp(math.radians(a0) + 2 * math.pi * i / k, r0, r1, w, under(r0), under(r1))
            r, b = (r0 + r1) / 2, math.radians(a0) + 2 * math.pi * i / k
            LIGHTS.append((CX + r * math.cos(b), CY + r * math.sin(b), under(r) - 0.5))
    for r, k, a0 in T.get("pairs", ()):
        for i in range(k):
            lamp(math.radians(a0) + 2 * math.pi * i / k, r - 0.5, r + 0.5, 2.6, under(r), under(r))
    if T.get("ring"):
        r, z, k, a0, h = T["ring"]
        for i in range(k):
            lamp(math.radians(a0) + 2 * math.pi * i / k, r - h, r + h, 2 * h, z, z)
    if T.get("floods"):
        r, z, k, runs_ = T["floods"]
        for i in range(k):
            a = 360.0 * (i + 0.5) / k
            if any((a - a0) % 360.0 <= (a1 - a0) % 360.0 for a0, a1 in runs_):
                spots((CX + r * math.cos(math.radians(a)), CY + r * math.sin(math.radians(a)), z), (0.0, 0.0, 0.0), 0)
    for r, k in T.get("dots", ()):
        for i in range(k):
            a = 2 * math.pi * (i + 0.5) / k
            x, y, z = CX + r * math.cos(a), CY + r * math.sin(a), zs["foot"](r) - 2.5
            face("glowWhite", [(x + 0.45 * u, y + 0.45 * v, z) for u, v in ((-1, -1), (1, -1), (1, 1), (-1, 1))], (0, 0, -1))
    # (And in pairs along so many of its spokes.)
    for count, r0, r1, k, apart in T.get("dotSpokes", ()):
        for i in range(count):
            a = 2 * math.pi * (i + 0.5) / count
            c, t = math.cos(a), math.sin(a)
            for j in range(k):
                r = r0 + (r1 - r0) * j / (k - 1)
                for w in (-apart / 2, apart / 2):
                    x, y, z = CX + r * c - w * t, CY + r * t + w * c, zs["foot"](r) - 2.5
                    face("glowWhite", [(x + 0.45 * u, y + 0.45 * v, z) for u, v in ((-1, -1), (1, -1), (1, 1), (-1, 1))], (0, 0, -1))


def build_saddle():
    T, CL, W = SADDLE, SPEC.get("ROOF_MAT", "ceiling"), SADDLE.get("mat", "steel")
    h, turned, down = T.get("half", 0.0), [(1, 1), (-1, 1), (-1, -1), (1, -1)], (0, 0, -1)
    under = lambda q, x, y, d=0.0: (CX + q[0] * x, CY + q[1] * y, saddle_z(CX + x, CY + y) - d)
    mix = lambda a, b, t: tuple(p + (q - p) * t for p, q in zip(a, b))

    def spots(at, every, half):
        # So many floodlights in a row, each a box tipped at the court.
        for i in range(-half, half + 1):
            p = Vector(at) + Vector(every) * i
            a = (Vector((CX + (p.x - CX) * 0.35, CY + (p.y - CY) * 0.2, 0.0)) - p).normalized()
            u = a.cross(Vector((0, 0, 1))).normalized()
            v = u.cross(a)
            box("black", p - a * 0.55, (a, u, v), (0.5, 0.95, 0.75))
            face("fixture", [p + u * (0.8 * b) + v * (0.6 * c) for b, c in ((-1, -1), (1, -1), (1, 1), (-1, 1))], a)
            LIGHTS.append(tuple(p + a * 0.4))

    def truss(a, b, za, zb, panel, chord, web):
        # One from a to b (x, y), its lower and upper chords' heights at each.
        n = max(2, int(round(math.dist(a, b) / panel)))
        p = lambda i, k: (*mix(a, b, i / n), za[k] + (zb[k] - za[k]) * i / n)
        for k in (0, 1):
            beam(W, p(0, k), p(n, k), chord, chord, step=36.0)
        for i in range(n):
            beam(W, p(i, i % 2), p(i + 1, (i + 1) % 2), web, web)

    if T.get("dome"):
        dome_saddle(T["dome"], CL, W, spots)
    if T.get("round"):
        round_saddle(T, CL, spots)
    # The deck, bent no more than a square of it can say; its cables.
    n = 10
    for q in () if T.get("round") or T.get("dome") else turned:
        for i in range(n):
            for j in range(n):
                p = [under(q, h * a / n, h * b / n) for a, b in ((i, j), (i + 1, j), (i + 1, j + 1), (i, j + 1))]
                # (Not flat: in two, along the way it sags.)
                face(CL, [p[0], p[1], p[2]], down)
                face(CL, [p[0], p[2], p[3]], down)
        every, w, mat = T["cables"]
        for k in range(1, int(h / every) + 1):
            c = k * every
            for i in range(4):
                a, b = h * i / 4, h * (i + 1) / 4
                for turn in (lambda s, t: (s, t), lambda s, t: (t, s)):
                    face(mat, [under(q, *turn(*v), 0.3) for v in ((a, c - w / 2), (b, c - w / 2), (b, c + w / 2), (a, c + w / 2))], down)
    if T.get("purlins"):
        every, w, deep = T["purlins"]
        for q in turned:
            for k in range(1, int(h / every)):
                c = k * every
                for turn in (lambda s, t: (s, t), lambda s, t: (t, s)):
                    m = max(2, int(math.ceil((h - c) / 45.0)))
                    for i in range(m):
                        beam(W, under(q, *turn(c, c + (h - c) * i / m), 0.9), under(q, *turn(c, c + (h - c) * (i + 1) / m), 0.9), w, deep)
    # Down each of its four ridges.
    R = T.get("ridge")
    for (ux, uy) in ((1, 0), (-1, 0), (0, 1), (0, -1)) if R else ():
        r0, r1 = R["r"]
        at = lambda r, s, z: (CX + ux * r - uy * s, CY + uy * r + ux * s, z)
        fz, tz = (lambda t, v=v: v[0] + (v[1] - v[0]) * t for v in (R["foot"], R["top"]))
        if R.get("cloth"):
            mat, (w0, w1) = R["cloth"]
            m = 5
            for i in range(m):
                a, b = i / m, (i + 1) / m
                sec = lambda t: [at(r0 + (r1 - r0) * t, s * (w0 + (w1 - w0) * t) / 2, z(t)) for s, z in ((-1, tz), (-1, fz), (1, fz), (1, tz))]
                p, r = sec(a), sec(b)
                for k, o in enumerate(((uy, -ux, 0), (0, 0, -1), (-uy, ux, 0))):
                    face(mat, [p[k], p[k + 1], r[k + 1], r[k]], o)
            face(mat, sec(0.0), (-ux, -uy, 0))
        else:
            for s in (-1, 1):
                a, b = at(r0, s * R["w"] / 2, 0)[:2], at(r1, s * R["w"] / 2, 0)[:2]
                truss(a, b, (R["foot"][0], R["top"][0]), (R["foot"][1], R["top"][1]), R["panel"], R["chord"], R["web"])
            k = max(2, int(round((r1 - r0) / R["panel"] / 2)))
            for i in range(k + 1):
                t = i / k
                r = r0 + (r1 - r0) * t
                for z in (fz, tz):
                    beam(W, at(r, -R["w"] / 2, z(t)), at(r, R["w"] / 2, z(t)), R["web"], R["web"])
        if R.get("lamps"):
            k, a, b = R["lamps"]
            for i in range(k):
                r = a + (b - a) * i / (k - 1)
                t = (r - r0) / (r1 - r0)
                spots(at(r, 0.0, fz(t) + 1.0), (0.0, 0.0, 0.0), 0)
    # Its cornerwise trusses, each from the middle to its post.
    H = T.get("hips")
    for q in turned if H else ():
        (x, y), m = H["to"], H.get("bend", 3)
        for i in range(m):
            t0, t1 = 0.06 + 0.94 * i / m, 0.06 + 0.94 * (i + 1) / m
            a, b = under(q, x * t0, y * t0, 1.6), under(q, x * t1, y * t1, 1.6)
            truss(a[:2], b[:2], (a[2] - H["deep"], a[2]), (b[2] - H["deep"], b[2]), H["panel"], H["chord"], H["web"])
        e = under(q, x, y, 1.6)
        if H.get("foot"):
            beam(W, (e[0], e[1], H["foot"]), (e[0], e[1], e[2]), H["chord"] * 1.3, H["chord"] * 1.3)
        for r, k, gap in H.get("floods", ()):
            t = r / math.hypot(x, y)
            c = under(q, x * t, y * t, 2.6 + H["deep"])
            v = Vector((-q[1] * y, q[0] * x, 0)).normalized() * gap
            beam(W, Vector(c) - v * (k + 0.5) + Vector((0, 0, 1.0)), Vector(c) + v * (k + 0.5) + Vector((0, 0, 1.0)), 0.4, 0.4)
            spots(c, v, k)
    # The catwalk round under it: its floor, a rail each side, posts between.
    K = T.get("walk")
    if K:
        bends, half = K["at"], K["w"] / 2
        ring = [(q[0] * x, q[1] * y) for q, o in ((turned[0], 1), (turned[3], -1), (turned[2], 1), (turned[1], -1)) for x, y in bends[::o]]
        ring = [p for i, p in enumerate(ring) if p != ring[i - 1]]
        for (xa, ya), (xb, yb) in zip(ring, ring[1:] + ring[:1]):
            za, zb = (K["z"] if "z" in K else saddle_z(CX + x, CY + y) - K["under"] for x, y in ((xa, ya), (xb, yb)))
            a, b = Vector((CX + xa, CY + ya, za)), Vector((CX + xb, CY + yb, zb))
            side = Vector((ya - yb, xb - xa, 0)).normalized() * half
            up = Vector((0, 0, K["deep"]))
            beam(W, a, b, K["w"], 0.4, step=36.0)
            k = max(1, int(round((b - a).length / K["gap"])))
            for s in (-1, 1):
                beam(W, a + side * s + up, b + side * s + up, 0.4, 0.4, step=36.0)
                for i in range(k):
                    p, r = a + (b - a) * (i / k) + side * s, a + (b - a) * ((i + 1) / k) + side * s
                    beam(W, p, p + up, 0.25, 0.25)
                    beam(W, *((p, r + up) if i % 2 else (p + up, r)), 0.22, 0.22)
    # Level trusses hung under it, a post up to the deck every other bend; rows of
    # floodlights; round ducts; long strips of light, so many to a line.
    for xa, ya, xb, yb, z0, z1 in T.get("trusses", ()):
        a, b = (CX + xa, CY + ya), (CX + xb, CY + yb)
        truss(a, b, (z0, z1), (z0, z1), *T["truss"])
        n = max(1, int(round(math.dist(a, b) / T["truss"][0] / 3)))
        for i in range(n + 1):
            p = mix(a, b, i / n)
            beam(W, (*p, z1), (*p, max(z1 + 0.5, saddle_z(*p))), T["truss"][2], T["truss"][2])
    for xa, ya, xb, yb, z, n in T.get("rows", ()):
        for i in range(n):
            spots((CX + xa + (xb - xa) * i / (n - 1), CY + ya + (yb - ya) * i / (n - 1), z), (0.0, 0.0, 0.0), 0)
    for xa, ya, xb, yb, z, r in T.get("ducts", ()):
        pipe(T.get("ductMat", "column"), (CX + xa, CY + ya, z), (CX + xb, CY + yb, z), r, 10, step=30.0)
    for xa, ya, xb, yb, z, n, w in T.get("strips", ()):
        ln = math.dist((xa, ya), (xb, yb))
        ux, uy = (xb - xa) / ln, (yb - ya) / ln
        for i in range(n):
            p, q = ((CX + xa + (xb - xa) * t, CY + ya + (yb - ya) * t) for t in ((i + 0.06) / n, (i + 0.94) / n))
            face("glowWhite", [(p[0] - uy * w / 2, p[1] + ux * w / 2, z), (q[0] - uy * w / 2, q[1] + ux * w / 2, z), (q[0] + uy * w / 2, q[1] - ux * w / 2, z), (p[0] + uy * w / 2, p[1] - ux * w / 2, z)], down)
    # What hangs over the floor: the steel grid, the frame of lamps, speakers.
    if T.get("frame"):
        fx, fy, z, deep, every = T["frame"]
        k = int(round(2 * fx / every))
        xs = [CX - fx + 2 * fx * i / k for i in range(k + 1)]
        for x in xs:
            beam(W, (x, CY - fy, z), (x, CY + fy, z), 0.55, 0.9, step=36.0)
        ys = [CY - fy + 2 * fy * i / 4 for i in range(5)]
        for y in ys:
            beam(W, (xs[0], y, z + deep), (xs[-1], y, z + deep), 0.8, 0.8, step=36.0)
        # (Its two long edges, bent up and down between the bars' ends.)
        for y in (ys[0], ys[-1]):
            for i in range(k):
                beam(W, (xs[i], y, z if i % 2 else z + deep), (xs[i + 1], y, z + deep if i % 2 else z), 0.45, 0.45)
        for x in (xs[0], xs[k // 2], xs[-1]):
            for y in (ys[0], ys[-1]):
                pipe("steel", (x, y, z + deep), (x, y, saddle_z(x, y) - 0.5), 0.07, 4)
    if T.get("ring"):
        r, z0, z1, k = T["ring"]
        p = [(CX + r * math.cos(2 * math.pi * i / k), CY + r * math.sin(2 * math.pi * i / k)) for i in range(k)]
        for i in range(k):
            a, b = p[i], p[(i + 1) % k]
            truss(a, b, (z0, z1), (z0, z1), 5.0, 0.4, 0.25)
            beam(W, (*a, z0), (*a, z1), 0.4, 0.4)
            beam(W, (*a, z0), (CX, CY, z0), 0.35, 0.35)
            for t in (0.25, 0.75):
                x, y = mix(a, b, t)
                floodlight(Vector((CX + (x - CX) * 0.8, CY + (y - CY) * 0.8, z0 - 0.4)))
                LIGHTS.append((CX + (x - CX) * 0.8, CY + (y - CY) * 0.8, z0 - 0.9))
            if i % 2 == 0:
                pipe("steel", (*a, z1), (*a, saddle_z(*a) - 0.5), 0.06, 4)
    D = T.get("heads")
    for (ux, uy) in ((1, 0), (-1, 0), (0, 1), (0, -1)) if D else ():
        at = lambda s, r, z: Vector((CX + ux * r - uy * s, CY + uy * r + ux * s, z))
        for r0, r1, z0, z1, half in D["boxes"]:
            box(D["mat"], at(0.0, (r0 + r1) / 2, (z0 + z1) / 2), ((ux, uy, 0), (-uy, ux, 0), (0, 0, 1)), ((r1 - r0) / 2, half, (z1 - z0) / 2))
        for a, b, w in D["legs"]:
            for s in (-1, 1):
                beam(D["mat"], at(s * a[0], *a[1:]), at(s * b[0], *b[1:]), w, w, step=16.0)
    for x, y, z0, z1, r in T.get("drums", ()):
        for u, v in turned:
            p = (CX + u * x, CY + v * y)
            pipe("black", (*p, z0), (*p, z1), r, 10)
            face("black", [(p[0] + r * math.cos(i * math.pi / 5), p[1] + r * math.sin(i * math.pi / 5), z0) for i in range(10)], down)
    hang_cases(T.get("cases", ()), T.get("caseMat", "column"), saddle_z)
    for x, y, z, way_, boxes in T.get("arrays", ()):
        for q in turned:
            t = math.radians(way_)
            speaker(CX + q[0] * x, CY + q[1] * y, z, q[0] * math.cos(t), q[1] * math.sin(t), boxes=boxes, w=4.0, h=1.6, d=2.6, hang=saddle_z(CX + x, CY + y) - 0.5, mat="black", curl=-40.0)
    print("saddle: court lamps", len(LIGHTS))


def build_hung():
    H, CL = HUNG, SPEC.get("ROOF_MAT", "ceiling")
    n, (ri, ro, rf, rt) = H["n"], H["ring"]
    way = lambda i, m=n: (math.cos(2 * math.pi * i / m), math.sin(2 * math.pi * i / m))
    at = lambda i, r, z, m=n: (CX + r * way(i, m)[0], CY + r * way(i, m)[1], z)
    down = (0, 0, -1)
    dip = [q for q in H["dip"] if q[0] >= ro - 0.01]
    far = H["cove"][0][0] if H.get("cove") else dip[-1][0]
    line = [(ro, hung_z(CX + ro, CY)), *(q for q in dip if ro < q[0] < far), (far, hung_z(CX + far, CY))]
    for i in range(n):
        a, b = i, i + 1
        # The deck, and the cable under it.
        for (r0, z0), (r1, z1) in zip(line, line[1:]):
            up = H["deck"]
            face(CL, [at(a, r0, z0 + up), at(b, r0, z0 + up), at(b, r1, z1 + up), at(a, r1, z1 + up)], down)
            if H.get("rib"):
                if a % H.get("every", 1) == 0:
                    beam(H["rib"][0], at(a, r0, z0 + up - H["rib"][2] / 2), at(a, r1, z1 + up - H["rib"][2] / 2), *H["rib"][1:])
            else:
                pipe("steel", at(a, r0, z0), at(a, r1, z1), H["cable"], 4)
        # The ring: its two rims, the plate over it, the fins across.
        o = way(i + 0.5)
        for r, s_ in ((ri, -1), (ro, 1)):
            face("tanEdge", [at(a, r, rf), at(b, r, rf), at(b, r, rt), at(a, r, rt)], (o[0] * s_, o[1] * s_, 0))
        face("tanEdge", [at(a, ri, rf), at(b, ri, rf), at(b, ri + 0.7, rf), at(a, ri + 0.7, rf)], down)
        face("tanEdge", [at(a, ro - 0.7, rf), at(b, ro - 0.7, rf), at(b, ro, rf), at(a, ro, rf)], down)
        face("woodDark", [at(a, ri, rt), at(b, ri, rt), at(b, ro, rt), at(a, ro, rt)], down)
        for r, mat, w_, h_ in H.get("hoops", ()):
            z = hung_z(CX + r, CY) + H["deck"] - h_ / 2
            beam(mat, at(a, r, z), at(b, r, z), w_, h_)
        if H.get("crown"):
            for (r0, z0), (r1, z1) in zip(H["crown"], H["crown"][1:]):
                face(CL, [at(a, r0, z0), at(b, r0, z0), at(b, r1, z1), at(a, r1, z1)][0 if r0 > 0 else 1:], down)
            continue
        beam("tanEdge", at(a, ri + 0.7, (rf + rt) / 2 + 0.15), at(a, ro + 1.1, (rf + rt) / 2 + 0.15), 0.35, (rt - rf) * 0.8)
        # What is up through the middle of it: dark.
        face("black", [at(a, ri, rt), at(b, ri, rt), at(b, ri, rt + 6.0), at(a, ri, rt + 6.0)], (-o[0], -o[1], 0))
    if not H.get("crown"):
        face("black", [at(i, ri, rt + 6.0) for i in range(n)], down)
    for r, z, mat, w_, k, gone in H.get("rails", ()):
        for i in range(k):
            for j in range(4):
                f0, f1 = ((q / 4 - 0.5) * (1 - gone) for q in (j, j + 1))
                pipe(mat, at(i + f0, r, z, k), at(i + f1, r, z, k), w_, 4)
    # The pale ceiling round the rim: its edge up to the deck, then out.
    cove = H.get("cove")
    for i in range(n * 2 if cove else 0):
        a, b, o = i, i + 1, way(i + 0.5, n * 2)
        p = lambda c, r, z: at(c, r, z, n * 2)
        r, z = cove[0]
        face("cream", [p(a, r, z), p(b, r, z), p(b, r, z + 1.2), p(a, r, z + 1.2)], (-o[0], -o[1], 0))
        face("black", [p(a, r, z + 1.2), p(b, r, z + 1.2), p(b, r, line[-1][1] + H["deck"]), p(a, r, line[-1][1] + H["deck"])], (-o[0], -o[1], 0))
        for (r0, z0), (r1, z1) in zip(cove, cove[1:]):
            face("cream", [p(a, r0, z0), p(b, r0, z0), p(b, r1, z1), p(a, r1, z1)], down)
    rings, k = H["downlights"]
    for r in rings:
        z = float(np.interp(r, *zip(*cove))) - 0.06
        for i in range(k):
            x, y, _ = at(i + 0.25, r, z, k)
            face("suiteLight", [(x + 0.45 * u, y + 0.45 * v, z) for u, v in ((-1, -1), (1, -1), (1, 1), (-1, 1))], down)
    # The curtain, in folds.
    r, top, folds, deep = H.get("curtain") or (0.0, 0.0, 0, 0.0)
    m = folds * 2
    hem = lambda i: float(np.interp(90.0 - abs(90.0 - (360.0 * i / m) % 180.0), *zip(*H["hem"])))
    for i in range(m):
        ra, rb = r + deep * (i % 2 - 0.5), r + deep * ((i + 1) % 2 - 0.5)
        o = way(i + 0.5, m)
        face("plaster", [at(i, ra, hem(i), m), at(i + 1, rb, hem(i + 1), m), at(i + 1, rb, top, m), at(i, ra, top, m)], (-o[0], -o[1], 0))
    # Its lamps.
    for r, z, k, turn in H["lamps"]:
        for i in range(k):
            a = 2 * math.pi * i / k + math.radians(turn)
            PENDANTS.append((CX + r * math.cos(a), CY + r * math.sin(a), z))
    hang_lamps(hung_z, "column")
    # Its banks of floodlights: so many in a row on a bar, each tipped at the
    # middle of the floor.
    for r, z, k, turn, many, gap, big in H.get("banks", ()):
        for i in range(k):
            t = 2 * math.pi * i / k + math.radians(turn)
            spot = lambda j, t=t: Vector((CX + r * math.cos(t + (j - (many - 1) / 2) * gap / r), CY + r * math.sin(t + (j - (many - 1) / 2) * gap / r), z))
            if many > 1:
                beam("steel", tuple(spot(-0.3) + Vector((0, 0, 1.1))), tuple(spot(many - 0.7) + Vector((0, 0, 1.1))), 0.25, 0.25)
            for j in range(many):
                c = spot(j)
                d = (Vector((CX, CY, 5.0)) - c).normalized()
                u = d.cross(Vector((0, 0, 1))).normalized()
                v = u.cross(d)
                ring = lambda b, out: [tuple(c + d * out + (u * math.cos(math.pi * q / 3) + v * math.sin(math.pi * q / 3)) * b) for q in range(6)]
                face("fixture", ring(big, 0.35), tuple(d))
                if many > 1:
                    face("black", ring(big + 0.15, 0.33), tuple(-d))


def floodlight(c):
    # One hung there, its lit face down.
    box("black", (c.x, c.y, c.z + 0.35), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (0.8, 0.8, 0.35))
    face("fixture", [(c.x + 0.65 * i, c.y + 0.65 * j, c.z - 0.03) for i, j in ((-1, -1), (1, -1), (1, 1), (-1, 1))], (0, 0, -1))


if DOME:
    _edge = run_at(DEDGE)
    NCAB = DM["cables"]
    CAB_U = [u_at(_edge, _edge[-1] * k / NCAB) for k in range(NCAB)]
    TS = [0.0, 0.04, 0.09, 0.15, 0.22, 0.3, 0.38, 0.47, 0.56, 0.65, 0.74, 0.82, 0.89, 0.95]
    SS = [0.0, 0.25, 0.5, 0.75, 1.0]
    for k in range(NCAB):
        ua = CAB_U[k]
        ub = CAB_U[(k + 1) % NCAB] + (L if k + 1 == NCAB else 0.0)
        for ta, tb in zip(TS, TS[1:]):
            for sa, sb in zip(SS, SS[1:]):
                pa, pb = ua + (ub - ua) * sa, ua + (ub - ua) * sb
                face("suiteCeil", [dome_at(pa, ta, sa), dome_at(pb, ta, sb), dome_at(pb, tb, sb), dome_at(pa, tb, sa)], (0, 0, -1))
        # Its cable, down the valley to the crown.
        for ta, tb in zip(TS, TS[1:]):
            pipe("steel", dome_at(ua, ta), dome_at(ua, tb), 0.18, 4)
    # The crown: a disc over the last ring of panels.
    crown = [dome_at(u, TS[-1]) for u in CAB_U]
    for k in range(NCAB):
        face("suiteCeil", [(DOME_C[0], DOME_C[1], ZROOF), crown[k], crown[(k + 1) % NCAB]], (0, 0, -1))
    # The hub under it: a red box truss, square, turned to the court's
    # diagonals, hung from the crown - the board's cables come up to it.
    HZ0, HZ1, HH = 98.0, 103.0, 8.0
    hub = [(DOME_C[0] + HH * math.cos(a), DOME_C[1] + HH * math.sin(a)) for a in (0, math.pi / 2, math.pi, 3 * math.pi / 2)]
    for i in range(4):
        (xa, ya), (xb, yb) = hub[i], hub[(i + 1) % 4]
        for z in (HZ0, HZ1):
            beam("trim", (xa, ya, z), (xb, yb, z), 0.9, 0.9)
        beam("trim", (xa, ya, HZ0), (xa, ya, HZ1), 0.7, 0.7)
        beam("trim", (xa, ya, HZ0), (xb, yb, HZ1), 0.5, 0.5)
        pipe("steel", (xa, ya, HZ1), (DOME_C[0] + (xa - DOME_C[0]) * 0.4, DOME_C[1] + (ya - DOME_C[1]) * 0.4, ZROOF - 0.5), 0.12, 4)
    beam("trim", (hub[0][0], hub[0][1], HZ0), (hub[2][0], hub[2][1], HZ0), 0.6, 0.6)
    beam("trim", (hub[1][0], hub[1][1], HZ0), (hub[3][0], hub[3][1], HZ0), 0.6, 0.6)
    # The ring truss: two chords a side, posts and diagonals between them,
    # the catwalk's grating on its top, a rail each side; hung from the
    # fabric's cables; the court lights under it.
    DRING = DB + DM["ring"]
    _ring = run_at(DRING)
    RW, RH = 4.0, 6.0
    RING_U = [u_at(_ring, sft) for sft in np.arange(0.0, _ring[-1], 8.0)]
    def ring_pt(u, side, z):
        (_, _), (nx, ny), _ = base(u)
        x, y, _ = P(u, DRING + side * RW / 2, 0)
        return (x, y, z)
    for i, ua in enumerate(RING_U):
        ub = RING_U[(i + 1) % len(RING_U)]
        for sd in (-1, 1):
            for z in (CZ, CZ + RH):
                beam("trim", ring_pt(ua, sd, z), ring_pt(ub, sd, z), 0.55, 0.55)
            beam("trim", ring_pt(ua, sd, CZ), ring_pt(ua, sd, CZ + RH), 0.4, 0.4)
            beam("trim", ring_pt(ua, sd, CZ) if i % 2 else ring_pt(ua, sd, CZ + RH), ring_pt(ub, sd, CZ + RH) if i % 2 else ring_pt(ub, sd, CZ), 0.3, 0.3)
            pipe("steel", ring_pt(ua, sd * 1.05, CZ + RH + 3.4), ring_pt(ub, sd * 1.05, CZ + RH + 3.4), 0.07, 4)
        beam("trim", ring_pt(ua, -1, CZ), ring_pt(ua, 1, CZ), 0.4, 0.4)
        a, b = ring_pt(ua, -1, CZ + RH + 0.1), ring_pt(ua, 1, CZ + RH + 0.1)
        c, d = ring_pt(ub, 1, CZ + RH + 0.1), ring_pt(ub, -1, CZ + RH + 0.1)
        face("steel", [a, b, c, d], (0, 0, -1))
    # (Its hangers: red posts up to the cables.)
    for k in range(0, NCAB, 4):
        x, y, _ = P(CAB_U[k], DRING, 0)
        beam("trim", (x, y, CZ + RH), (x, y, dome_z(x, y) - 0.2), 0.45, 0.45, step=10)
    LIGHTS = []
    for sft in np.arange(4.5, _ring[-1], 9.0):
        u = u_at(_ring, sft)
        (_, _), (nx, ny), _ = base(u)
        x, y, _ = P(u, DRING - RW / 2 - 0.9, 0)
        LIGHTS.append((x, y, CZ - 1.2))
        box("fixture", (x, y, CZ - 1.4), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (0.7, 0.7, 0.2))
        beam("steel", (x, y, CZ - 1.2), (x - nx * 0.9, y - ny * 0.9, CZ), 0.25, 0.25)
    CW_LEGS = []
    # The air drums round the foot of the roof: each a fat round barrel
    # out from the ring beam, aimed in and a little down.
    for u in DRUMS:
        (_, _), (nx, ny), _ = base(u)
        x, y, _ = P(u, DTOP - 1.0, 0)
        z = ZRB - 2.6
        a = (x + nx * 3.0, y + ny * 3.0, z + 0.5)
        b = (x - nx * 3.5, y - ny * 3.5, z - 0.4)
        pipe("alum", a, b, 2.1, 10)
        face("black", [(b[0] + ny * 1.6 * c, b[1] - nx * 1.6 * c, b[2] + 1.6 * s_) for c, s_ in ((math.cos(q), math.sin(q)) for q in np.linspace(0, 2 * math.pi, 10)[:-1])], (-nx, -ny, 0))
        pipe("steel", (x, y, z + 2.0), (x, y, ZRB), 0.15, 4)
elif RIBDOME:
    TRUSS_X = []
    build_ribdome()
    # The banners' pipe (see bannerData.ts: the banners hang from it over
    # the far side's upper deck): under a dome, a little under it where it
    # is over the pipe - its ends, the lowest of it - on cables up to it;
    # the game's "roof" so far over the pipe as a flat roof's is.
    BAN_Y = Y0 - DBU - 18
    BATTEN_Z = min(rib_z(x, BAN_Y) for x in (COURT_W / 2 - 76, COURT_W / 2 + 76)) - 2.5
    ROOF_ANCHOR = BATTEN_Z + 15.8
    if BATTEN_Z < CZ + 10:
        BANNERS_Z = BATTEN_Z
    for x in np.arange(COURT_W / 2 - 72, COURT_W / 2 + 76, 24.0):
        pipe("steel", (x, BAN_Y, BATTEN_Z), (x, BAN_Y, rib_z(x, BAN_Y)), 0.05, 4)
    pipe("steel", (COURT_W / 2 - 76, BAN_Y, BATTEN_Z), (COURT_W / 2 + 76, BAN_Y, BATTEN_Z), 0.2, 8, step=12)
elif FAN:
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    _at = lambda rr, a, up=0.0: (CX + rr * math.cos(a), CY + rr * math.sin(a), fan_z(CX + rr, CY) + up)
    _n, (_l0, _l1) = FAN["n"], FAN["lit"]
    _gap = FAN.get("gap", 0.9) / 2
    for k in range(_n):
        a0, a1 = 2 * math.pi * k / _n, 2 * math.pi * (k + 1) / _n
        am = (a0 + a1) / 2
        for (r0, _), (r1, _) in zip(FAN["wood"], FAN["wood"][1:]):
            if k % 2 or not (_l0 - 0.1 < r0 and r1 < _l1 + 0.1):
                face("woodLight", [_at(r0, a0), _at(r0, a1), _at(r1, a1), _at(r1, a0)], (0, 0, -1))
            # (The gap on its one side.)
            w0, w1 = _gap / r0, _gap / r1
            face("black", [_at(r0, a0 - w0, -0.12), _at(r0, a0 + w0, -0.12), _at(r1, a0 + w1, -0.12), _at(r1, a0 - w1, -0.12)], (0, 0, -1))
        for r0 in FAN["joints"]:
            face("black", [_at(r0 - 0.4, a0, -0.15), _at(r0 - 0.4, a1, -0.15), _at(r0 + 0.4, a1, -0.15), _at(r0 + 0.4, a0, -0.15)], (0, 0, -1))
        if k % 2 == 0:
            # A box: up in from the panels either side, its back lit, the
            # floodlights along its front.
            up = 2.5
            q = [_at(_l0, a0), _at(_l0, a1), _at(_l1, a1), _at(_l1, a0)]
            t = [(x, y, z + up) for x, y, z in q]
            face("tunnelLight", t, (0, 0, -1))
            for i in range(4):
                face("cream", [q[i], q[(i + 1) % 4], t[(i + 1) % 4], t[i]], (CX - q[0][0], CY - q[0][1], 0))
            for sd in (-1, 0, 1):
                a = am + sd * (a1 - a0) * 0.27
                x, y, z = _at(_l0 + 3.0, a)
                nx, ny = math.cos(a), math.sin(a)
                c = (x, y, z + 0.6)
                aim = Vector((-nx, -ny, -1.0)).normalized()
                ax = Vector((-ny, nx, 0.0))
                uy = aim.cross(ax)
                face("fixture", [tuple(Vector(c) + ax * (0.9 * i) + uy * (0.7 * j)) for i, j in ((-1, -1), (1, -1), (1, 1), (-1, 1))], aim)
                if sd:
                    LIGHTS.append((x, y, z - 0.6))
            # (And a row of dark lamps hung over each of its joints.)
            for rr in FAN["joints"][1:]:
                box("black", _at(rr, am, -1.3), ((math.cos(am), math.sin(am), 0), (-math.sin(am), math.cos(am), 0), (0, 0, 1)), (0.6, 2.2, 0.6))
    # (Its middle, over the board: a black drum it hangs from.)
    _hz = FAN["hub"]
    _hub = [_at(FAN["wood"][0][0], 2 * math.pi * k / 24) for k in range(24)]
    face("black", [(x, y, _hz) for x, y, _ in _hub], (0, 0, -1))
    for (x0, y0, z), (x1, y1, _) in zip(_hub, _hub[1:] + _hub[:1]):
        face("black", [(x0, y0, _hz), (x1, y1, _hz), (x1, y1, z), (x0, y0, z)], (x0 + x1 - 2 * CX, y0 + y1 - 2 * CY, 0))
    # The plain ceiling round it.
    for k in range(48):
        a0, a1 = 2 * math.pi * k / 48, 2 * math.pi * (k + 1) / 48
        for (r0, _), (r1, _) in zip(FAN["plain"], FAN["plain"][1:]):
            face("ceiling", [_at(r0, a0), _at(r0, a1), _at(r1, a1), _at(r1, a0)], (0, 0, -1))
    for rr in FAN.get("lights", ()):
        n = int(2 * math.pi * rr / 10.0)
        for k in range(n):
            a = 2 * math.pi * (k + 0.5) / n
            x, y, z = _at(rr, a, -0.05)
            face("stepLight", [(x + 0.45 * i, y + 0.45 * j, z) for i, j in ((-1, -1), (1, -1), (1, 1), (-1, 1))], (0, 0, -1))
    # The banners' pipe.
    BAN_Y = Y0 - BANNERS_BACK
    BATTEN_Z = FAN["banners"]
    ROOF_ANCHOR = BATTEN_Z + 15.8
    pipe("steel", (COURT_W / 2 - 76, BAN_Y, BATTEN_Z), (COURT_W / 2 + 76, BAN_Y, BATTEN_Z), 0.2, 8, step=12)
elif ROOF == "timber":
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    build_timber()
    hang_banners(lambda x, y: TIMBER["foot"])
elif ROOF == "grid":
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    build_grid()
    # (Its speakers: hung from its lower chords.)
    for x, y, fx, fy, top, n in SPEC.get("SPEAKERS") or ():
        ln = math.hypot(fx, fy)
        speaker(x, y, top, fx / ln, fy / ln, boxes=n, hang=grid_low(x, y), **SPEC.get("SPEAKER", {}))
    light_trusses(grid_low)
    hang_banners(grid_low)
elif HIP:
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    build_hip()
    hang_banners(hip_z)
elif CROWN:
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    build_crown()
    hang_banners(crown_z)
elif HUNG:
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    build_hung()
    hang_banners(hung_z)
elif SADDLE:
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    build_saddle()
    hang_banners(saddle_z)
elif ROOF == "frames":
    # The deck: the ceiling's boards (ROOF_MAT), in squares.
    RG = 20.0
    gx = np.linspace(BX0, BX1, int(math.ceil((BX1 - BX0) / RG)) + 1)
    gy = np.linspace(BY0, BY1, int(math.ceil((BY1 - BY0) / RG)) + 1)
    for i in range(len(gx) - 1):
        for j in range(len(gy) - 1):
            face(SPEC.get("ROOF_MAT", "ceiling"), [(gx[i], gy[j], ZROOF), (gx[i + 1], gy[j], ZROOF), (gx[i + 1], gy[j + 1], ZROOF), (gx[i], gy[j + 1], ZROOF)], (0, 0, -1))
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    # ROOF "frames" (Cameron Indoor's): no catwalk, no trusses - the steel
    # frames across the building (FRAMES: so many, so far apart, either side of
    # center court), each a deep member up the side walls from over the top
    # row, round a big curve at the knee into the rafter across, cream; purlins
    # from frame to frame under the ceiling's boards; and over everything rows
    # of hanging lamps (a dome on a stem), two between each pair of frames -
    # the court's light theirs.
    FR = SPEC["FRAMES"]
    _fd, _fw = FR.get("depth", 4.0), FR.get("width", 1.6)
    _zb = FR["bottom"]
    _zs = ZP + FR.get("spring", 4.0)
    _yw0, _yw1 = Y0 - (DTOP + 2.0), Y1 + (DTOP + 2.0)
    _R = _zb + _fd / 2 - _zs
    FRAME_X = [COURT_W / 2 + FR["every"] * (k - (FR["n"] - 1) / 2) for k in range(FR["n"])]
    for x in FRAME_X:
        for sd, yw in ((1, _yw0), (-1, _yw1)):
            y0 = yw + sd * _fd / 2
            # Up the wall, round the knee.
            beam("cream", (x, y0, ZP + 0.6), (x, y0, _zs), _fw, _fd, step=6.0)
            for k in range(12):
                a0, a1 = math.pi * k / 24, math.pi * (k + 1) / 24
                p0 = (x, y0 + sd * _R * (1 - math.cos(a0)), _zs + _R * math.sin(a0))
                p1 = (x, y0 + sd * _R * (1 - math.cos(a1)), _zs + _R * math.sin(a1))
                beam("cream", p0, p1, _fw, _fd)
        # The rafter across.
        beam("cream", (x, _yw0 + _fd / 2 + _R, _zb + _fd / 2), (x, _yw1 - _fd / 2 - _R, _zb + _fd / 2), _fw, _fd, step=8.0)
    # The purlins, frame to frame (and on to the end walls).
    _xs = [X0 - DTOP - 2.0] + FRAME_X + [X1 + DTOP + 2.0]
    for xa, xb in zip(_xs, _xs[1:]):
        for y in np.arange(_yw0 + 10.0, _yw1 - 5.0, 13.0):
            beam("cream", (xa + _fw / 2, y, ZROOF - 0.9), (xb - _fw / 2, y, ZROOF - 0.9), 0.6, 1.6, step=8.0)
    # The lamps.
    _zl = ZROOF - FR.get("drop", 7.0)
    for xa, xb in zip(_xs, _xs[1:]):
        n = max(1, int(round((xb - xa) / 13.0)))
        for k in range(n):
            x = xa + (xb - xa) * (k + 0.5) / n
            for y in np.arange(_yw0 + 8.0, _yw1 - 4.0, 13.0):
                PENDANTS.append((x, float(y), _zl))
    hang_lamps(lambda x, y: ZROOF - 0.05, "cream")
    print("frames", len(FRAME_X), "lamps", len(PENDANTS), "over the court", len(LIGHTS))
    # The banners' pipe (see bannerData.ts), ten feet over CATWALK_Z - the
    # game hangs them from there.
    BAN_Y = Y0 - DBU - 18
    BATTEN_Z = CZ + 10
    pipe("cream", (COURT_W / 2 - 76, BAN_Y, BATTEN_Z), (COURT_W / 2 + 76, BAN_Y, BATTEN_Z), 0.2, 8, step=12)
elif ROOF == "closed":
    # ROOF "closed" (the Robins Center's): a low ceiling with nothing hung
    # under it - no trusses, no catwalk. CLOSED: "across" its section, how high
    # it is so far either side of the middle of the floor [(feet, z), ...],
    # the same all along; "to" how far out it goes (along, across: the walls);
    # "slots": dark ones cut up into it along the court, each side the same
    # [{"y", "w", "long" (half of it), "up", "lamps": [feet from the middle,
    # ...]}] - the court's light theirs; "wells": lamps let into it one by
    # one [(x, y), ...], alike in every quarter; "lamps": round floodlights
    # just under it that light the court, as wells ("lampZ": how high, where they
    # hang down among its trusses). Two heights at the same
    # distance across: a step, an upright face of "step" between them.
    # "lit": the house's lamps under it, [(x, y, z, along, across, share), ...]
    # from the middle, alike in every quarter; "up": what washes it from below,
    # the same way.
    #   And a barrel vault that springs from the ends, not the sides (Coleman
    # Coliseum's): "along" in place of "across", how high it is so far either way
    # along from the middle [(feet, z), ...], the same all the way across.
    # "mats": what each piece of it between two of those is of; None, nothing there (a
    # step's upright face, where the building has its own: Hinkle Fieldhouse's
    # clerestories).
    # "battens": flat strips hung under it, across the building: {"at": [(feet
    # along, half as long), ...] each alike both ways, "w", "drop": how far under
    # it, "mat", "thick"}.
    #   And a hall's whose ceiling is its bare concrete (the Smith Center's):
    # "stems": the ribs across the building under it, {"every", "w", "deep"},
    # "mat" where they aren't the ceiling's own;
    # "downs": round lamps let into it (the Levien Gymnasium's), {"at": [((x, y),
    # ...), ...] in groups, each where it is on the plan, "r": how big round};
    # "ductMat": what the "ducts" are of ("pilaster").
    # "ducts": round ones [(radius, z, [(x, y), ...]), ...] from the middle of
    # the floor; "pendants": lamps hung from it, (z, [(x, y), ...]), alike in
    # every quarter.
    #   And one under a dome of triangles (Gampel Pavilion's) in place of
    # "across" and "to": "dome", a piece of a ball, {"r": how far out its foot is,
    # "z": how high, "rise": the crown over that, "rows": how many rings of
    # triangles, "round": how many round each ring from where they are all as
    # many (six times as many rings in from the crown each has six more than
    # the last), "turn": where one of the foot's corners is, in degrees round
    # from the right end's way, "seam": how wide the joint along each edge
    # is, "puff": how far each triangle's middle hangs in under its corners}.
    #   Or one of folded plates (the State Farm Center's in Champaign): "dome"
    # with a "line" in place of r, z and rise, its section from its foot in
    # [(feet from the middle, z), ...], a ring of plates between each two and
    # the last one closed flat; "folds": how many round; from the foot of each
    # ("turn": where the first is) a flat rib runs up along the line, "rib":
    # [(feet from the middle, half as wide), ...]; halfway between two the
    # plates meet in a crease so far over the line, "crease": [(feet from the
    # middle, up), ...].
    #   Or one in flat slopes of any plan, held up by its steel (the O'Connell
    # Center's): "dome" with "rings", each its outline that far up, [(x, y, z),
    # ...] from the middle all the way round, as many corners in every one, the
    # foot's first, the last closed; under it a second layer of nodes "deep" feet
    # down, one to each of its cells, struts from each to its cell's corners and
    # the next ones ("r": how thick, "mat"), "bay": about how long a cell is at the
    # foot (a ring, a row of them). Without "deep" only its slopes (Carver-Hawkeye
    # Arena's: its trusses are cables of its own); "open": nothing across its last
    # outline, the building has its own there.
    #   And one of four peaks (the Finneran Pavilion's): "peaks", a square roof
    # turned 45 degrees to the floor, in four pieces of twisted plane that meet
    # over center court. {"pier": (x, y, z), the low corners, on the diagonals;
    # "crown": how high over center court, "tip": over the stands' outer corners;
    # "beam": (w, deep) of the timber from the crown down to each pier, "edge": of
    # the one along each wall; "girders": (how many a piece, w, deep), from one
    # beam across, "cross": (w, deep) of the one across them in the middle;
    # "ribs": (how many, w, deep) in the ceiling between those; "strips": long
    # lamps under it, {"every": a share of the piece, "w", "drop"};
    # "mats": what the "girder"s, the "rib"s and the "timber" are of.}
    #   "lit": the house lights' own places, [(x, y, z, w, d, share), ...] from
    # the middle of the floor, alike both ways.
    # A lamp's third number: how high it is, where that isn't just under it.
    TRUSS_X, CW_LEGS, LIGHTS = [], [], []
    CL = SPEC["CLOSED"]
    DM_ = CL.get("dome")
    PK_ = CL.get("peaks")
    if PK_:

        def closed_at(x, y):
            a, b = sorted((abs(x) / PK_["pier"][0], abs(y) / PK_["pier"][1]), reverse=True)
            m, t = min(1.0, (a + b) / 2), min(1.0, (a - b) / 2)
            return PK_["crown"] * (1 - m) * (1 - t) + PK_["pier"][2] * (m * (1 - t) + t * (1 - m)) + PK_["tip"] * m * t

    elif DM_ and "rings" in DM_:

        def closed_at(x, y):
            # (Under which of its pieces.)
            for out, inn in zip(DM_["rings"], DM_["rings"][1:]):
                for i in range(len(out)):
                    j = (i + 1) % len(out)
                    for a, b, c in ((out[i], out[j], inn[j]), (out[i], inn[j], inn[i])):
                        d = (b[1] - c[1]) * (a[0] - c[0]) + (c[0] - b[0]) * (a[1] - c[1])
                        if abs(d) < 1e-9:
                            continue
                        u = ((b[1] - c[1]) * (x - c[0]) + (c[0] - b[0]) * (y - c[1])) / d
                        v = ((c[1] - a[1]) * (x - c[0]) + (a[0] - c[0]) * (y - c[1])) / d
                        if min(u, v, 1 - u - v) > -1e-6:
                            return u * a[2] + v * b[2] + (1 - u - v) * c[2]
            return DM_["rings"][0][0][2] if math.hypot(x, y) > 60 else DM_["rings"][-1][0][2]

    elif DM_ and "line" in DM_:
        closed_at = lambda x, y: float(np.interp(-math.hypot(x, y), [-r for r, _ in DM_["line"]], [z for _, z in DM_["line"]]))
    elif DM_:
        _ball = (DM_["r"] ** 2 + DM_["rise"] ** 2) / (2 * DM_["rise"])
        closed_at = lambda x, y: DM_["z"] + DM_["rise"] - _ball + math.sqrt(max(0.0, _ball**2 - min(x * x + y * y, DM_["r"] ** 2)))
    elif "along" in CL:
        closed_at = lambda x, y: float(np.interp(abs(x), *zip(*CL["along"])))
    else:
        closed_at = lambda x, y: float(np.interp(abs(y), *zip(*CL["across"])))
    closed_z = lambda y: closed_at(0.0, y)
    _tx, _ty = CL.get("to", (0.0, 0.0))

    def floodlight(x, y, z):
        # A round one, tipped in at the court.
        at = Vector((CX + x, CY + y, z))
        aim = Vector((-x * 0.4, -y, -46.0)).normalized()
        ax = Vector((1.0, 0.0, 0.0))
        uy = aim.cross(ax).normalized()
        face("fixture", [tuple(at + ax * (0.85 * math.cos(t)) + uy * (0.85 * math.sin(t))) for t in np.linspace(0, 2 * math.pi, 9)[:-1]], tuple(aim))
        LIGHTS.append((at.x, at.y, at.z - 0.4))

    def triangle_dome(d):
        # (Each ring's corners: six more to a ring from the crown out until
        # they are "round" of them, from there on as many, every other ring
        # half a step on.)
        n, most = d["rows"], d["round"]
        grow = most // 6
        tip, turn = math.asin(d["r"] / _ball), math.radians(d["turn"])
        mid = d["z"] + d["rise"] - _ball
        rings = [[(CX, CY, d["z"] + d["rise"])]]
        for k in range(1, n + 1):
            t, m = tip * k / n, 6 * min(k, grow)
            half = 0.5 * ((n - k) % 2) if k > grow else 0.5 * ((n - grow) % 2)
            rings.append([(CX + _ball * math.sin(t) * math.cos(a), CY - _ball * math.sin(t) * math.sin(a), mid + _ball * math.cos(t)) for a in (turn + 2 * math.pi * (i + half) / m for i in range(m))])
        joints = []

        def panel(*tri):
            if not d.get("puff"):
                return face("ceiling", list(tri), (0, 0, -1))
            m = Vector([sum(p[i] for p in tri) / 3 for i in range(3)])
            m = tuple(m - (m - Vector((CX, CY, mid))).normalized() * d["puff"])
            for a, b in zip(tri, tri[1:] + tri[:1]):
                face("ceiling", [a, b, m], (0, 0, -1))

        for k in range(1, n + 1):
            out, inn = rings[k], rings[k - 1]
            m, w = len(out), len(inn)
            for i in range(m):
                a, b = out[i], out[(i + 1) % m]
                if k <= grow:
                    s6, j = divmod(i, k)
                    c = inn[(s6 * (k - 1) + j) % w]
                    panel(a, b, c)
                    if j:
                        panel(a, c, inn[(s6 * (k - 1) + j - 1) % w])
                        joints.append((a, inn[(s6 * (k - 1) + j - 1) % w]))
                    joints += [(a, b), (a, c)]
                else:
                    # (Where this ring is the one half a step on, the corner
                    # over an edge is the next one's; else the same one's.)
                    o = 1 if (n - k) % 2 else 0
                    c, e = inn[(i + o) % w], inn[(i + o - 1) % w]
                    panel(a, b, c)
                    panel(a, c, e)
                    joints += [(a, b), (a, c), (a, e)]
        # The joint along each edge: a strip just under it.
        for a, b in joints if d.get("seam") else ():
            m = Vector([(p + q) / 2 for p, q in zip(a, b)])
            up_ = (m - Vector((CX, CY, mid))).normalized()
            side = (Vector(b) - Vector(a)).cross(up_).normalized() * (d["seam"] / 2)
            low = up_ * -0.1
            face("slats", [tuple(Vector(p) + side * o + low) for p, o in ((a, -1), (b, -1), (b, 1), (a, 1))], (0, 0, -1))

    def folded_dome(d):
        n = d["folds"]
        turn, step = math.radians(d["turn"]), 2 * math.pi / n
        inward = lambda pts, r, i: float(np.interp(-r, [-p[0] for p in pts], [p[i] for p in pts]))
        rings = []
        for r, z in d["line"]:
            # (Each fold's three corners there: its rib's two sides, the crease
            # on the way to the next.)
            half, up = min(inward(d["rib"], r, 1) / r, step * 0.38), inward(d["crease"], r, 1)
            at = lambda a, h, r=r: (CX + r * math.cos(a), CY + r * math.sin(a), h)
            rings.append([at(turn + step * i + a, h) for i in range(n) for a, h in ((-half, z), (half, z), (step / 2, z + up))])
        for out, inn in zip(rings, rings[1:]):
            m = len(out)
            for i in range(m):
                j = (i + 1) % m
                # (In two, cut alike on either side of a fold: no four of its
                # corners are in one plane.)
                cut_ = ((out[i], out[j], inn[j]), (out[i], inn[j], inn[i])) if i % 3 == 1 else ((out[i], out[j], inn[i]), (out[j], inn[j], inn[i]))
                for tri in cut_:
                    face("ceiling", list(tri), (0, 0, -1))
        z = min(p[2] for p in rings[-1])
        face("ceiling", [(x, y, z) for x, y, _ in rings[-1]], (0, 0, -1))

    def trussed_dome(d):
        # (Its foot cut into cells about as long as each other, alike on every
        # one of its rings.)
        foot, bay = d["rings"][0], d.get("bay", 20.0)
        cuts = []
        for k, a in enumerate(foot):
            m = max(1, round(math.dist(a[:2], foot[(k + 1) % len(foot)][:2]) / bay))
            m += m % 2 if m > 2 else 0
            cuts += [(k, i / m) for i in range(m)]
        n = len(cuts)
        rings = [[tuple(o + a + (b - a) * f for o, a, b in zip((CX, CY, 0.0), r[k], r[(k + 1) % len(r)])) for k, f in cuts] for r in d["rings"]]
        for out, inn in zip(rings, rings[1:]):
            for i in range(n):
                j = (i + 1) % n
                # (In two: its corners are in no one plane.)
                face("ceiling", [out[i], out[j], inn[j]], (0, 0, -1))
                face("ceiling", [out[i], inn[j], inn[i]], (0, 0, -1))
        if not d.get("open") and max(p[1] for p in rings[-1]) - min(p[1] for p in rings[-1]) > 0.5:
            face("ceiling", list(rings[-1]), (0, 0, -1))
        if "deep" not in d:
            return
        mat, r, sides = d.get("mat", "steel"), d.get("r", 0.2), d.get("sides", 3)
        rod = lambda a, b, k=1.0: pipe(mat, a, b, r * k, sides)
        # (Fewer cells toward the crown: two to one along a side where they get
        # narrow. A row: [(its first corner, its last)], and which each corner is in.)
        rows = []
        for out, inn in zip(rings, rings[1:]):
            cells, k = [], 0
            while k < n:
                m = sum(e == cuts[k][0] for e, _ in cuts)
                step = 1
                while m % (step * 2) == 0 and math.dist(inn[k], inn[(k + m) % n]) / m * step < bay * 0.45:
                    step *= 2
                cells += [(i, (i + step) % n) for i in range(k, k + m, step)]
                k += m
            nodes = []
            for i, j in cells:
                cell = (out[i], out[j], inn[j], inn[i])
                nodes.append(tuple(sum(p[c] for p in cell) / 4 - (d["deep"] if c == 2 else 0.0) for c in range(3)))
                for p in dict.fromkeys(cell):
                    rod(nodes[-1], (p[0], p[1], p[2] - 0.2), 0.7)
            for a, b in zip(nodes, [*nodes[1:], nodes[0]]):
                rod(a, b)
            of = [max(c for c, (i, _) in enumerate(cells) if i <= q) for q in range(n)]
            rows.append((cells, nodes, of))
        for (cells, a, _), (_, b, of) in zip(rows, rows[1:]):
            for (i, _), p in zip(cells, a):
                rod(p, b[of[i]])

    def four_peaks(p):
        # (Each piece between two piers, a and b, the crown and the wall's
        # corner; m along the crown's beam to a, t along the one to b: a line
        # across it either way is straight.)
        px, py, pz = p["pier"]
        piers = [(-px, -py), (px, -py), (px, py), (-px, py)]
        n = p["girders"][0] + 1
        mats = {"girder": "column", "rib": "slats", "timber": "wood", **p.get("mats", {})}

        def at_(i, m, t, down=0.0):
            (ax, ay), (bx, by) = piers[i], piers[(i + 1) % 4]
            z = p["crown"] * (1 - m) * (1 - t) + pz * (m * (1 - t) + t * (1 - m)) + p["tip"] * m * t
            return (CX + ax * m + bx * t, CY + ay * m + by * t, z - down)

        def bar(mat, a, b, w, deep, faces="lrb"):
            # A straight one, hung from a to b (their tops), its sides upright.
            dx, dy = b[0] - a[0], b[1] - a[1]
            ln = math.hypot(dx, dy)
            ox, oy = -dy / ln * w / 2, dx / ln * w / 2
            q = lambda e, o, d: (e[0] + ox * o, e[1] + oy * o, e[2] - d)
            for o in ((1,) if "l" in faces else ()) + ((-1,) if "r" in faces else ()):
                face(mat, [q(a, o, 0.0), q(b, o, 0.0), q(b, o, deep), q(a, o, deep)], (ox * o, oy * o, 0))
            if "b" in faces:
                face(mat, [q(a, -1, deep), q(b, -1, deep), q(b, 1, deep), q(a, 1, deep)], (0, 0, -1))

        def twisted(mat, q, out):
            # (In two: no one flat face goes through all four, and what lies
            # a little off its own face is seen by nobody.)
            face(mat, [q[0], q[1], q[2]], out)
            face(mat, [q[0], q[2], q[3]], out)

        _, gw, gd = p["girders"]
        rn, rw, rd_ = p["ribs"]
        cw, cd_ = p["cross"]
        st = p["strips"]
        for i in range(4):
            for j in range(n):
                for k in range(6):
                    twisted("ceiling", [at_(i, m, t) for m, t in ((j / n, k / 6), ((j + 1) / n, k / 6), ((j + 1) / n, (k + 1) / 6), (j / n, (k + 1) / 6))], (0, 0, -1))
            for r in range(rn):
                t = (r + 0.5) / rn
                w = rw / 2 / math.dist(at_(i, 0, 0)[:2], at_(i, 0, 1)[:2])
                for o in (-w, w):
                    a, b = at_(i, 0.0, t, rd_), at_(i, 1.0, t, rd_)
                    e = at_(i, 0.0, t + o)
                    twisted(mats["rib"], [at_(i, 0.0, t + o), at_(i, 1.0, t + o), b, a], (e[0] - a[0], e[1] - a[1], -rw / rd_))
            for j in range(1, n):
                bar(mats["girder"], at_(i, j / n, 0.0), at_(i, j / n, 1.0), gw, gd)
            bar(mats["girder"], at_(i, 0.0, 0.5), at_(i, 1.0, 0.5), cw, cd_)
            for j in range(n):
                # (Staggered: each bay's half a step on from the one before.)
                t = st["every"] * (0.45 if j % 2 == 0 else 0.95)
                while t < 0.99:
                    a, b = at_(i, (j + 0.18) / n, t, st["drop"]), at_(i, (j + 0.92) / n, t, st["drop"])
                    bar("steel", a, b, st["w"], 0.3, "lr")
                    bar("glowWhite", a, b, st["w"], 0.3, "b")
                    t += st["every"]
            # The timber: from the crown, along both walls.
            bar(mats["timber"], at_(i, 0.0, 0.0), at_(i, 1.0, 0.0), *p["beam"])
            for a, b in ((at_(i, 1.0, 0.0), at_(i, 1.0, 1.0)), (at_(i, 0.0, 1.0), at_(i, 1.0, 1.0))):
                bar(mats["timber"], a, b, *p["edge"])

    if PK_:
        four_peaks(PK_)
    if DM_:
        (trussed_dome if "rings" in DM_ else folded_dome if "line" in DM_ else triangle_dome)(DM_)
    if "along" in CL:
        _n = math.ceil(_ty / 24.0)
        _rows = [_ty * (2 * i / (2 * _n) - 1) for i in range(2 * _n + 1)]
        for i, ((xa, za), (xb, zb)) in enumerate(zip(CL["along"], CL["along"][1:])):
            mat = CL["mats"][i] if "mats" in CL else "ceiling"
            if not mat:
                continue
            for ya, yb in zip(_rows, _rows[1:]):
                for sd in (-1, 1):
                    face(mat, [(CX + sd * xa, CY + ya, za), (CX + sd * xb, CY + ya, zb), (CX + sd * xb, CY + yb, zb), (CX + sd * xa, CY + yb, za)], (0, 0, -1))
    if CL.get("battens"):
        bt = CL["battens"]
        for x, half in bt["at"]:
            # (Each flat along the slope it hangs under.)
            n = math.ceil(2 * half / 24.0)
            ends_ = [(x + o * bt["w"] / 2, closed_at(x + o * bt["w"] / 2, 0.0) - bt["drop"]) for o in (-1, 1)]
            for sd in (-1, 1) if x else (1,):
                for i in range(n):
                    ya, yb = (half * (2 * j / n - 1) for j in (i, i + 1))
                    (x0, z0), (x1, z1) = ends_
                    face(bt["mat"], [(CX + sd * x0, CY + ya, z0), (CX + sd * x1, CY + ya, z1), (CX + sd * x1, CY + yb, z1), (CX + sd * x0, CY + yb, z0)], (0, 0, -1))
                for i in range(0, n, 3):
                    ya, yb = (half * (2 * j / n - 1) for j in (i, min(n, i + 3)))
                    for (xe, ze), o in zip(ends_, (-sd, sd)):
                        t = bt.get("thick", 0.8)
                        face(bt["mat"], [(CX + sd * xe, CY + ya, ze), (CX + sd * xe, CY + yb, ze), (CX + sd * xe, CY + yb, ze + t), (CX + sd * xe, CY + ya, ze + t)], (o, 0, 0))
    _slots = CL.get("slots", ())
    _ys = {0.0, _ty} | {y for y, _ in CL.get("across", ()) if y < _ty} | {s["y"] + o * s["w"] / 2 for s in _slots for o in (-1, 1)}
    for a, b in zip(sorted(_ys), sorted(_ys)[1:]):
        n = math.ceil((b - a) / 18.0)
        _ys |= {a + (b - a) * i / n for i in range(n)}
    _ys = sorted(_ys)
    _xs = sorted({*np.linspace(-_tx, _tx, int(math.ceil(2 * _tx / 18.0)) + 1), *(o * s["long"] for s in _slots for o in (-1, 1))})
    # (Beside a step each piece is as high as its own side of it.)
    _steps = [(a[0], a[1], b[1]) for a, b in zip(CL.get("across", ()), CL.get("across", ())[1:]) if a[0] == b[0]]
    _in = 1e-6 if _steps else 0.0
    for ya, yb in zip(_ys, _ys[1:]) if "along" not in CL else ():
        za, zb = closed_z(ya + _in), closed_z(yb - _in)
        for xa, xb in zip(_xs, _xs[1:]):
            if any(abs((ya + yb) / 2 - s["y"]) < s["w"] / 2 and abs(xa + xb) / 2 < s["long"] for s in _slots):
                continue
            for sd in (-1, 1):
                face("ceiling", [(CX + xa, CY + sd * ya, za), (CX + xb, CY + sd * ya, za), (CX + xb, CY + sd * yb, zb), (CX + xa, CY + sd * yb, zb)], (0, 0, -1))
    for y, z0, z1 in _steps:
        for xa, xb in zip(_xs, _xs[1:]):
            for sd in (-1, 1):
                face(CL.get("step", "ceiling"), [(CX + xa, CY + sd * y, z0), (CX + xb, CY + sd * y, z0), (CX + xb, CY + sd * y, z1), (CX + xa, CY + sd * y, z1)], (0, -sd if z1 < z0 else sd, 0))
    for s in _slots:
        y0, y1, x1 = s["y"] - s["w"] / 2, s["y"] + s["w"] / 2, s["long"]
        top = closed_z(s["y"]) + s["up"]
        for sd in (-1, 1):
            for xa, xb in zip(np.linspace(-x1, x1, 9), np.linspace(-x1, x1, 9)[1:]):
                q = lambda y, z: [(CX + xa, CY + sd * y, z), (CX + xb, CY + sd * y, z)]
                face("black", q(y0, top) + q(y1, top)[::-1], (0, 0, -1))
                face("black", q(y0, closed_z(y0)) + q(y0, top)[::-1], (0, sd, 0))
                face("black", q(y1, closed_z(y1)) + q(y1, top)[::-1], (0, -sd, 0))
            for x in s["lamps"]:
                floodlight(x, sd * s["y"], closed_z(s["y"]) + 0.35)
    for x, y, *own in CL.get("lamps", ()):
        for sx in (-1, 1) if x else (1,):
            for sy in (-1, 1) if y else (1,):
                if own:
                    floodlight(sx * x, sy * y, own[0])
                    continue
                z = CL.get("lampZ", closed_z(y) - 1.5)
                pipe("steel", (CX + sx * x, CY + sy * y, z), (CX + sx * x, CY + sy * y, closed_z(y)), 0.35 if closed_z(y) - z < 2.0 else 0.12, 6)
                floodlight(sx * x, sy * y, z - 0.05)
    for x, y in CL.get("wells", ()):
        for sx in (-1, 1):
            for sy in (-1, 1):
                z = closed_z(y) - 0.04
                face("suiteLight", [(CX + sx * x + 0.6 * i, CY + sy * y + 0.6 * j, z) for i, j in ((-1, -1), (1, -1), (1, 1), (-1, 1))], (0, 0, -1))
    if CL.get("stems"):
        st = CL["stems"]
        n = int(_tx / st["every"])
        for k in range(-n, n + 1):
            x = CX + k * st["every"]
            for ya, yb in zip(_ys, _ys[1:]):
                for sd in (-1, 1):
                    a, b = ((CY + sd * y, closed_z(y)) for y in (ya, yb))
                    for o in (-st["w"] / 2, st["w"] / 2):
                        face(st.get("mat", "ceiling"), [(x + o, a[0], a[1]), (x + o, b[0], b[1]), (x + o, b[0], b[1] - st["deep"]), (x + o, a[0], a[1] - st["deep"])], (o, 0, 0))
                    face(st.get("mat", "ceiling"), [(x + i * st["w"] / 2, p[0], p[1] - st["deep"]) for p, i in ((a, -1), (a, 1), (b, 1), (b, -1))], (0, 0, -1))
    for r, z, pts in CL.get("ducts", ()):
        for a, b in zip(pts, pts[1:]):
            # (On a little past each bend, or it gapes there.)
            t = 0.42 * r / math.dist(a, b)
            ends_ = ((p[0] + (p[0] - q[0]) * (t if p not in (pts[0], pts[-1]) else 0.0), p[1] + (p[1] - q[1]) * (t if p not in (pts[0], pts[-1]) else 0.0)) for p, q in ((a, b), (b, a)))
            pipe(CL.get("ductMat", "pilaster"), *((CX + x, CY + y, z) for x, y in ends_), r, 10, step=24.0)
    if CL.get("pendants"):
        z, at = CL["pendants"]
        PENDANTS += sorted({(CX + sx * x, CY + sy * y, z) for x, y in at for sx in (-1, 1) for sy in (-1, 1)})
        hang_lamps(lambda x, y: closed_at(x - CX, y - CY), "steel")
    if CL.get("downs"):
        # (Each group of them one light, straight down.)
        dn = CL["downs"]
        for group in dn["at"]:
            for x, y in group:
                z = closed_z(y - CY) - 0.06
                face("fixture", [(x + dn["r"] * math.cos(t), y + dn["r"] * math.sin(t), z) for t in np.linspace(0, 2 * math.pi, 13)[:-1]], (0, 0, -1))
            x, y = (sum(p[i] for p in group) / len(group) for i in (0, 1))
            PENDANTS.append((x, y, closed_z(y - CY) - 0.3))
    # (Its speakers, where it says it has some.)
    for x, y, fx, fy, top, n in SPEC.get("SPEAKERS") or ():
        ln = math.hypot(fx, fy)
        speaker(x, y, top, fx / ln, fy / ln, boxes=n, **{"hang": closed_at(x - CX, y - CY), **SPEC.get("SPEAKER", {})})
    # The banners' pipe, under the ceiling (or before its end walls).
    if BANNERS_END:
        hang_banners(lambda x, y: closed_at(x - CX, y - CY))
    else:
        BAN_Y = Y0 - BANNERS_BACK
        BATTEN_Z = CZ + 10.0
        _bw = BANNERS_FAR / 2 if PK_ else 72.0
        pipe("steel", (CX - _bw - 4, BAN_Y, BATTEN_Z), (CX + _bw + 4, BAN_Y, BATTEN_Z), 0.12, 6, step=12)
        for x in np.linspace(-_bw, _bw, 2 * int(_bw // 24) + 1):
            pipe("steel", (CX + x, BAN_Y, BATTEN_Z), (CX + x, BAN_Y, closed_at(x, BAN_Y - CY)), 0.05, 4)
elif not SHELL:
    # The deck, in squares (its light baked at each corner: brighter over the
    # court than out over the stands).
    # (ROOF_ARCH, American Airlines Center's: how far the roof and its trusses
    # come down from the middle to 190 ft along the court, 160 across it.)
    ROOF_ARCH = SPEC.get("ROOF_ARCH")
    sag = (lambda x, y: ROOF_ARCH[0] * ((x - COURT_W / 2) / 190.0) ** 2 + ROOF_ARCH[1] * ((y - 25.0) / 160.0) ** 2) if ROOF_ARCH else (lambda x, y: 0.0)
    # (ROOF_GABLE - Foster Pavilion's: a pitched roof, its ridge along the
    # court over the middle of the floor, the deck and its trusses so many feet
    # down for each one out from it.)
    if ROOF_GABLE:
        sag = lambda x, y: ROOF_GABLE * abs(y - CY)
    # (VAULT - Gainbridge Fieldhouse's: a barrel roof, its trusses along the
    # court - see below. The deck no further out than its walls: it comes down
    # lower than the stands behind them.)
    VAULT = SPEC.get("VAULT")
    RG = 20.0
    gx = np.linspace(BX0, BX1, int(math.ceil((BX1 - BX0) / RG)) + 1)
    gy = np.linspace(BY0, BY1, int(math.ceil((BY1 - BY0) / RG)) + 1)
    if ROOF_GABLE:
        # (A line of it along the ridge; no further out than its walls.)
        _hx, _hy = SPEC["ROOF_EDGE"]
        gx = np.linspace(CX - _hx, CX + _hx, int(math.ceil(2 * _hx / RG)) + 1)
        gy = CY + np.linspace(-_hy, _hy, 2 * int(math.ceil(_hy / RG)) + 1)
    if VAULT:
        gx = CX + np.linspace(-VAULT["end"], VAULT["end"], 21)
        gy = CY + np.linspace(-VAULT["window"][1], VAULT["window"][1], 21)
    for i in () if WHEEL else range(len(gx) - 1):
        for j in range(len(gy) - 1):
            face(SPEC.get("DECK_MAT", "roof"), [(x, y, ZROOF - sag(x, y)) for x, y in ((gx[i], gy[j]), (gx[i + 1], gy[j]), (gx[i + 1], gy[j + 1]), (gx[i], gy[j + 1]))], (0, 0, -1))
    # The trusses across it: top and bottom chords, the web between them
    # (verticals and diagonals); the purlins along it from truss to truss under
    # the deck.
    # (TRUSS_RUN: from where to where along the court, if not that far.)
    # (TRUSS_HUBS - Ball Arena's: they run straight across only between two
    # hubs over the middle of the floor, "x" ft either way from center court and
    # "pitch" apart; from each hub on, "spokes" more fan out round its end of the
    # building like a wheel's, rings at "rings" (feet out) from one to the next.
    # (TRUSS_AT, TRUSS_GRID_AT: where each is, in feet either way from center
    # court, where they aren't evenly apart.)
    # Under each hub a low beam across the whole building, a shallow V: how
    # high in the middle and at its ends ("tie"), its posts fanned up to the
    # trusses.)
    HUBS = SPEC.get("TRUSS_HUBS")
    if SPEC.get("TRUSS_AT"):
        TRUSS_X = [CX + x for x in SPEC["TRUSS_AT"]]
    elif HUBS:
        _n = int(round(2 * HUBS["x"] / HUBS["pitch"]))
        TRUSS_X = [CX - HUBS["x"] + 2 * HUBS["x"] * i / _n for i in range(_n + 1)]
    else:
        TRUSS_RUN = SPEC.get("TRUSS_RUN")
        TRUSS_X = [float(x) for x in (np.linspace(*TRUSS_RUN, int(round((TRUSS_RUN[1] - TRUSS_RUN[0]) / 34)) + 1) if TRUSS_RUN else np.arange(-110, 210, 34))]
    TOP, BOT = ZROOF - 2, ZROOF - 2 - SPEC.get("TRUSS_DEEP", 12.0)
    # (TRUSS_PANEL: its web that long a panel.)
    PANEL = SPEC.get("TRUSS_PANEL", 12.0)

    # (TRUSS_BELLY - the Kia Center's: how far down they come. Over the floor
    # ("x" ft either way from center court along it, "y" across) their feet are
    # all at "z", from there on out they slope up to "edge" where they land on
    # the walls, "r" ft round the ends' middles and none past it.)
    BELLY = SPEC.get("TRUSS_BELLY")

    def foot(x, y):
        if not BELLY:
            return BOT
        ex, ey = abs(x - CX), abs(y - CY)
        fx = (ex - BELLY["x"]) / (COURT_W / 2 + BELLY["r"] - BELLY["x"])
        fy = (ey - BELLY["y"]) / (BELLY["r"] - BELLY["y"])
        return BELLY["z"] + (BELLY["edge"] - BELLY["z"]) * min(1.0, max(0.0, fx, fy))

    def reach_y(x):
        # How far each side of the middle a truss across runs, at x.
        if ROOF_GABLE:
            return CY - SPEC["ROOF_EDGE"][1], CY + SPEC["ROOF_EDGE"][1]
        if not BELLY:
            return BY0 + 10, BY1 - 10
        h = math.sqrt(max(1.0, BELLY["r"] ** 2 - max(0.0, abs(x - CX) - COURT_W / 2) ** 2))
        return CY - h, CY + h

    def low_chord(a, b, w, h, step):
        # A bottom chord: bent where the belly's edge is.
        if not BELLY:
            chord((*a, BOT), (*b, BOT), w, h, step)
            return
        ts = [0.0, 1.0]
        for i, c, e in ((0, CX, BELLY["x"]), (1, CY, BELLY["y"])):
            if abs(b[i] - a[i]) > 1e-6:
                ts += [t for s_ in (-1, 1) if 0.0 < (t := (c + s_ * e - a[i]) / (b[i] - a[i])) < 1.0]
        pts = [(a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t) for t in sorted(ts)]
        for p, q in zip(pts, pts[1:]):
            beam("steel", (*p, foot(*p)), (*q, foot(*q)), w, h, step=step)

    def chord(a, b, w, h, step):
        # A chord, bent along the roof's own arch in pieces of a step.
        if ROOF_GABLE:
            # (Straight to the ridge and straight down again.)
            pts = [a, *([((a[0] + b[0]) / 2, CY, a[2])] if (a[1] - CY) * (b[1] - CY) < 0 else []), b]
            pts = [(x, y, z - sag(x, y)) for x, y, z in pts]
            for p, q in zip(pts, pts[1:]):
                beam("steel", p, q, w, h, step=step)
            return
        if not ROOF_ARCH:
            beam("steel", a, b, w, h, step=step)
            return
        n = max(1, int(math.ceil(math.hypot(b[0] - a[0], b[1] - a[1]) / 24.0)))
        pts = [tuple(p + (q - p) * i / n for p, q in zip(a, b)) for i in range(n + 1)]
        pts = [(x, y, z - sag(x, y)) for x, y, z in pts]
        for p, q in zip(pts, pts[1:]):
            beam("steel", p, q, w, h)

    # (Where what hangs from it is fixed to it.)
    HANG = lambda x, y: foot(x, y) - 0.7 - sag(x, y)
    if WHEEL:
        HANG = lambda x, y: wheel_z(x, y, "foot") - 0.4
        TRUSS_X = [CX + 30.0 * i for i in range(-4, 5)]
        n = WHEEL["n"]
        at_ = lambda i, r, z: (CX + r * math.cos(2 * math.pi * i / n), CY + r * math.sin(2 * math.pi * i / n), z)
        # The deck, three pieces from spoke to spoke, the middle one darker.
        for i in range(n):
            for k, m in enumerate(("roof", "ceiling", "roof")):
                a, b = i + k / 3, i + (k + 1) / 3
                for (r0, z0), (r1, z1) in zip(WHEEL["deck"], WHEEL["deck"][1:]):
                    q = [at_(a, r0, z0), at_(b, r0, z0), at_(b, r1, z1), at_(a, r1, z1)]
                    face(m, q if r0 else [q[0], *q[2:]], (0, 0, -1))
        # The spokes: both chords, posts and diagonals between them.
        rs = [r for r, _ in WHEEL["foot"]]
        for i in range(n):
            ro = sorted({*rs, *((a + b) / 2 for a, b in zip(rs, rs[1:]))})
            lo = [at_(i, r, float(np.interp(r, *zip(*WHEEL["foot"])))) for r in ro]
            hi = [at_(i, r, float(np.interp(r, *zip(*WHEEL["deck"]))) - 1.2) for r in ro]
            for p, q in zip(lo[::2], lo[2::2]):
                beam("steel", p, q, 0.9, 0.9)
            for p, q in zip(hi, hi[1:]):
                beam("steel", p, q, 0.8, 0.8)
            for j in range(len(ro)):
                beam("steel", lo[j], hi[j], 0.5, 0.5)
                if j + 1 < len(ro):
                    beam("steel", *((lo[j], hi[j + 1]) if j % 2 else (hi[j], lo[j + 1])), 0.5, 0.5)
        # The rings: at the lower chords, and under the deck.
        for r, z in WHEEL["foot"][:-1]:
            for i in range(n):
                beam("steel", at_(i, r, z), at_(i + 1, r, z), 0.8, 0.8)
                beam("steel", at_(i, r, wheel_z(CX + r, CY) - 1.2), at_(i + 1, r, wheel_z(CX + r, CY) - 1.2), 0.6, 0.6)
        r, z0, z1 = WHEEL["skirt"]
        for i in range(n * 2):
            a, b = i / 2, (i + 1) / 2
            o = at_((a + b) / 2, 1.0, 0.0)
            o = (o[0] - CX, o[1] - CY, 0.0)
            for d, sg in ((-0.5, -1), (0.5, 1)):
                face("fascia", [at_(a, r + d, z0), at_(b, r + d, z0), at_(b, r + d, z1), at_(a, r + d, z1)], (o[0] * sg, o[1] * sg, 0.0))
            face("fascia", [at_(a, r - 0.5, z0), at_(b, r - 0.5, z0), at_(b, r + 0.5, z0), at_(a, r + 0.5, z0)], (0, 0, -1))
            for (r0, za), (r1, zb) in zip(WHEEL["soffit"], WHEEL["soffit"][1:]):
                for t0, t1 in ((0.0, 0.5), (0.5, 1.0)):
                    e = lambda c, t: at_(c, r0 + (r1 - r0) * t, za + (zb - za) * t)
                    face("plaster", [e(a, t0), e(b, t0), e(b, t1), e(a, t1)], (0, 0, -1))
        r, z, k = WHEEL["lamps"]
        for i in range(k):
            x, y = CX + r * math.cos(2 * math.pi * (i + 0.5) / k), CY + r * math.sin(2 * math.pi * (i + 0.5) / k)
            box("steel", (x, y, z + 0.6), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (0.8, 0.8, 0.55))
            face("fixture", [(x - 0.65, y - 0.65, z), (x + 0.65, y - 0.65, z), (x + 0.65, y + 0.65, z), (x - 0.65, y + 0.65, z)], (0, 0, -1))
    if VAULT:
        # Trusses along the court, each `at` so far either side of its middle,
        # their web a purlin's bay a panel, both chords along the arch down to
        # the piers at the ends (`feet`); purlins across from wall to wall,
        # rafters between the trusses. Between the purlins sails of pale cloth,
        # strips hung slack from one to the next, none over the board (`open`:
        # half as long, half as wide) nor out past `sails`. Along each side,
        # over the last rows, a window (half as wide, how far out, its sill) up
        # to the arch.
        BAY, BOT = VAULT["bay"], TOP - VAULT["depth"]
        TRUSS_X = [CX + BAY * 3 * k for k in range(-3, 4)]
        HANG = lambda x, y: TOP - 1.0 - sag(x, y)
        at_ = lambda x, y, z: (CX + x, CY + y, z - sag(CX + x, CY + y))
        rows_y = [s * y for y in VAULT["at"] for s in (-1, 1)]
        feet, end, (win, far, sill) = VAULT["feet"], VAULT["end"], VAULT["window"]
        nb = int(feet / BAY)
        xs = [BAY * k for k in range(-nb, nb + 1)]
        for y in rows_y:
            for z, w, ends in ((TOP, 1.0, [-end, *xs, end]), (BOT, 1.2, [-feet, *xs, feet])):
                for a, b in zip(ends, ends[1:]):
                    beam("green", at_(a, y, z), at_(b, y, z), w, w)
            for k, x in enumerate(xs):
                beam("green", at_(x, y, BOT + 0.6), at_(x, y, TOP - 0.5), 0.7, 0.7)
                if k and k < len(xs) - 1:
                    # (Down toward the middle.)
                    o = x - BAY if x > 0 else x + BAY
                    if x:
                        beam("green", at_(x, y, TOP), at_(o, y, BOT), 0.6, 0.6)

        def plank(a, b, w, h):
            # A beam under the deck: its foot and its two sides.
            a, b = Vector(a), Vector(b)
            ax = (b - a).normalized()
            s = ax.cross(Vector((0, 0, 1))).normalized() * (w / 2)
            d = Vector((0, 0, h))
            face("steel", [a - s - d, b - s - d, b + s - d, a + s - d], (0, 0, -1))
            for o in (-s, s):
                face("steel", [a + o - d, b + o - d, b + o, a + o], o)

        lines = sorted(rows_y)
        ys = [-far, *lines, far]
        for k in range(-int(end / BAY), int(end / BAY) + 1):
            for a, b in zip(ys, ys[1:]):
                plank(at_(BAY * k, a, TOP), at_(BAY * k, b, TOP), 0.8, 1.0)
        step = 2
        for a, b in zip(ys, ys[1:]):
            for f in (1 / 3, 2 / 3):
                y = a + (b - a) * f
                for k in range(-int(end / BAY), int(end / BAY), step):
                    plank(at_(BAY * k, y, TOP + 0.4), at_(BAY * (k + step), y, TOP + 0.4), 0.6, 0.8)
        # (The sails: strips about 3 ft wide, a gap between.)
        ns, SEGS_ = int(VAULT["sails"] / BAY), 3
        ox, oy = VAULT["open"]
        for a, b in zip(ys, ys[1:]):
            n = int((b - a - 2.0) / 4.1)
            for i in range(n):
                y0 = a + (b - a) / 2 + (i - n / 2) * 4.1 + 0.45
                y1 = y0 + 3.2
                for k in range(-ns, ns):
                    x0, x1 = BAY * k, BAY * (k + 1)
                    if -oy < (y0 + y1) / 2 < oy and x0 >= -ox - 0.1 and x1 <= ox + 0.1:
                        continue
                    hung_ = [(x0 + (x1 - x0) * t / SEGS_, TOP - 0.6 - 2.4 * math.sin(math.pi * t / SEGS_)) for t in range(SEGS_ + 1)]
                    for (xa, za), (xb, zb) in zip(hung_, hung_[1:]):
                        face("ceiling", [at_(xa, y0, za), at_(xb, y0, zb), at_(xb, y1, zb), at_(xa, y1, za)], (0, 0, -1))
        # What ties the trusses at the ends: beams across at both chords, a
        # brace up between them, a duct each side of the middle.
        for sd in (-1, 1):
            inner = [y for y in lines if abs(y) < 70.0]
            for x, z in ((feet - 2.0, BOT), (feet - 2.0, TOP - 1.4), (feet - 21.0, BOT), (feet - 34.0, BOT)):
                beam("steel", at_(sd * x, inner[0], z), at_(sd * x, inner[-1], z), 0.9, 1.1, step=23.0)
            for a, b in zip(inner, inner[1:]):
                m = (a + b) / 2
                for y in (a, b):
                    beam("steel", at_(sd * (feet - 2.0), y, BOT), at_(sd * (feet - 14.0), m, TOP - 1.0), 0.7, 0.7)
            for s2 in (-1, 1):
                pipe("steel", (CX + sd * 152.0, CY + s2 * 10.0, 105.0), (CX + sd * 152.0, CY + s2 * 112.0, 105.0), 1.6, 8, step=26.0)
                pipe("steel", at_(sd * 78.0, s2 * 65.0, BOT + 3.4), at_(sd * 128.0, s2 * 65.0, BOT + 3.4), 1.7, 8, step=17.0)
        # The windows: night outside, a frame of white steel, the wall beside
        # them up to the roof.
        top = lambda x: ZROOF - 0.5 - sag(CX + x, CY)
        for sd in (-1, 1):
            y, out = sd * far, (0, -sd, 0)
            wx = np.linspace(-win, win, 13)
            for a, b in zip(wx, wx[1:]):
                face("black", [(CX + a, CY + y, sill), (CX + b, CY + y, sill), (CX + b, CY + y, top(b)), (CX + a, CY + y, top(a))], out)
            yf = CY + y - sd * 0.8
            for x in wx:
                beam("steel", (CX + x, yf, sill), (CX + x, yf, top(x)), 0.8, 0.8, step=18.0)
            for drop in (1.2, 11.0):
                p = [(CX + x, yf, max(sill, top(x) - drop)) for x in wx]
                for a, b in zip(p, p[1:]):
                    beam("steel", a, b, 0.7, 0.7)
            for i, (a, b) in enumerate(zip(wx, wx[1:])):
                za, zb = top(a) - (1.2 if i % 2 else 11.0), top(b) - (11.0 if i % 2 else 1.2)
                beam("steel", (CX + a, yf, za), (CX + b, yf, zb), 0.45, 0.45)
            for z in (sill + 9.0, sill + 18.0, sill + 27.0):
                r = [x for x in wx if top(x) - 11.0 > z]
                for a, b in zip(r, r[1:]):
                    beam("steel", (CX + a, yf, z), (CX + b, yf, z), 0.35, 0.35)
            for s2 in (-1, 1):
                a, b = s2 * win, s2 * (win + 12.0)
                face("plaster", [(CX + a, CY + y, sill - 4.0), (CX + b, CY + y, sill - 4.0), (CX + b, CY + y, top(b)), (CX + a, CY + y, top(a))], out)
    # (TRUSS_PLATE - Allen Fieldhouse's: no trusses but frames of steel plate, as
    # deep as TRUSS_DEEP and 2 ft under a pitched roof, each down a leg at its two
    # ends: "leg" [(feet from the ridge, z), ...] from where its foot leaves the
    # roof's slope to the leg's, "wall" how far out the leg's back is; "flange"
    # how wide the plate along its foot; "purlins" the feet between the beams from
    # frame to frame; "arches" [(feet from the ridge, drop, run), ...] the ones
    # with a round haunch of plate down to the frames at both ends.)
    PLATE = SPEC.get("TRUSS_PLATE")
    if PLATE:
        under = lambda y: ZROOF - 0.15 - sag(CX, y)
        leg, back, fl = PLATE["leg"], PLATE["wall"], PLATE["flange"] / 2
        foot_ = [(y, BOT - ROOF_GABLE * y) for y in np.linspace(0.0, leg[0][0], 6)[:-1]] + list(leg)
        k_ = len(foot_) - len(leg) + 1  # (the last that is the rafter's)
        for x in TRUSS_X:
            for s_ in (-1, 1):
                at_ = lambda dx, y, z: (x + dx, CY + s_ * y, z)
                for i, ((y0, z0), (y1, z1)) in enumerate(zip(foot_, foot_[1:])):
                    for o in (-1, 1):
                        w = 0.14 * o
                        if i < k_:
                            face("steel", [at_(w, y0, z0), at_(w, y1, z1), at_(w, y1, under(CY + y1)), at_(w, y0, under(CY + y0))], (o, 0, 0))
                        else:
                            face("steel", [at_(w, y0, z0), at_(w, y1, z1), at_(w, back, z1), at_(w, back, z0)], (o, 0, 0))
                        if i == k_:
                            face("steel", [at_(w, y0, z0), at_(w, back, z0), at_(w, back, under(CY + back)), at_(w, y0, under(CY + y0))], (o, 0, 0))
                    face("steel", [at_(-fl, y0, z0), at_(fl, y0, z0), at_(fl, y1, z1), at_(-fl, y1, z1)], (0, -s_ * (z0 - z1), -(y1 - y0)))
        ends_ = [CX - SPEC["ROOF_EDGE"][0], *TRUSS_X, CX + SPEC["ROOF_EDGE"][0]]
        n = int(back / PLATE["purlins"])
        for xa, xb in zip(ends_, ends_[1:]):
            for j in range(-n, n + 1):
                y = CY + PLATE["purlins"] * j
                z1, z0 = under(y), under(y) - 1.1
                for o in (-1, 1):
                    face("steel", [(xa, y + 0.22 * o, z0), (xb, y + 0.22 * o, z0), (xb, y + 0.22 * o, z1), (xa, y + 0.22 * o, z1)], (0, o, 0))
                face("steel", [(xa, y - 0.22, z0), (xb, y - 0.22, z0), (xb, y + 0.22, z0), (xa, y + 0.22, z0)], (0, 0, -1))
            for v, drop, run in PLATE["arches"]:
                for y in (CY - v, CY + v):
                    zp = under(y) - 1.1
                    arc = [(run * t, zp - drop * (1.0 - math.sqrt(1.0 - (1.0 - t) ** 2))) for t in (0.0, 0.12, 0.45, 1.0)]
                    for x0, o in ((xa, 1), (xb, -1)):
                        if x0 in (ends_[0], ends_[-1]):
                            continue
                        for (t0, z0), (t1, z1) in zip(arc, arc[1:]):
                            for q in (-1, 1):
                                face("steel", [(x0 + o * t0, y + 0.12 * q, z0), (x0 + o * t1, y + 0.12 * q, z1), (x0 + o * t1, y + 0.12 * q, zp), (x0 + o * t0, y + 0.12 * q, zp)], (0, q, 0))
                            face("steel", [(x0 + o * t0, y - 0.32, z0), (x0 + o * t1, y - 0.32, z1), (x0 + o * t1, y + 0.32, z1), (x0 + o * t0, y + 0.32, z0)], (o * (z1 - z0), 0, -abs(t1 - t0)))
    for x in () if VAULT or WHEEL or PLATE else TRUSS_X:
        ya, yb = reach_y(x)
        chord((x, ya, TOP), (x, yb, TOP), 1.4, 1.4, PANEL)
        low_chord((x, ya), (x, yb), 1.4, 1.4, PANEL)
        ys = np.arange(ya, yb, PANEL)
        if ROOF_GABLE:
            # (Its web even from the ridge out both ways.)
            _hp = int(round((yb - CY) / PANEL))
            ys = CY + (yb - CY) * np.arange(-_hp, _hp + 1) / _hp
        for i, y in enumerate(ys[:-1]):
            z0, z1 = (TOP, foot(x, ys[i + 1])) if i % 2 else (foot(x, y), TOP)
            sa, sb = sag(x, y), sag(x, ys[i + 1])
            beam("steel", (x, y, z0 - sa), (x, ys[i + 1], z1 - sb), 0.6, 0.6)
            beam("steel", (x, y, foot(x, y) + 0.7 - sa), (x, y, TOP - 0.7 - sa), 0.5, 0.5)
    for xa, xb in () if VAULT or WHEEL or PLATE else zip(TRUSS_X, TRUSS_X[1:]):
        for y in CY + PANEL * np.arange(1 - _hp, _hp) if ROOF_GABLE else np.arange(BY0 + 16, BY1 - 10, 24):
            beam("steel", (xa + 0.7, y, TOP - 1.2 - sag(xa, y)), (xb - 0.7, y, TOP - 1.2 - sag(xb, y)), 0.5, 1.0, step=PANEL)
    # (TRUSS_TIES - Foster Pavilion's: lines of steel along the court at the
    # trusses' feet, so far either side of the ridge, and the middle two trusses
    # braced to each other, corner to corner, from one of those to the next.)
    TIES = [CY + s_ * y for y in SPEC.get("TRUSS_TIES", ()) for s_ in ((-1, 1) if y else (1,))]
    for y in sorted(TIES):
        for xa, xb in zip(TRUSS_X, TRUSS_X[1:]):
            beam("steel", (xa + 0.7, y, BOT - sag(xa, y)), (xb - 0.7, y, BOT - sag(xb, y)), 0.5, 0.7, step=18.0)
    if TIES:
        xa, xb = (x for x in TRUSS_X if abs(x - CX) == min(abs(t - CX) for t in TRUSS_X))
        for ya, yb in zip(sorted(TIES), sorted(TIES)[1:]):
            for a, b in ((ya, yb), (yb, ya)):
                beam("steel", (xa, a, BOT - sag(xa, a)), (xb, b, BOT - sag(xb, b)), 0.4, 0.4, step=20.0)
    # (TRUSS_GRID - Cleveland's: trusses the other way too, along the court,
    # as deep - a space frame of steel, not ribs; TRUSS_GRID_Y ft apart.)
    if SPEC.get("TRUSS_GRID"):
        GRID_Y = SPEC.get("TRUSS_GRID_Y", 42.0)
        GRID_AT = [25.0 + y for y in SPEC.get("TRUSS_GRID_AT", [GRID_Y * j for j in range(-4, 5)])]
        for y, y_next in zip(GRID_AT, [*GRID_AT[1:], BY1]):
            if not BY0 + 12 < y < BY1 - 12:
                continue
            chord((TRUSS_X[0], y, TOP), (TRUSS_X[-1], y, TOP), 0.9, 0.9, 17.0)
            low_chord((TRUSS_X[0], y), (TRUSS_X[-1], y), 0.9, 0.9, 17.0)
            for xa, xb in zip(TRUSS_X, TRUSS_X[1:]):
                xm = (xa + xb) / 2
                sa, sm, sb = sag(xa, y), sag(xm, y), sag(xb, y)
                beam("steel", (xa, y, foot(xa, y) - sa), (xm, y, TOP - sm), 0.6, 0.6)
                beam("steel", (xm, y, TOP - sm), (xb, y, foot(xb, y) - sb), 0.6, 0.6)
                beam("steel", (xm, y, foot(xm, y) - sm), (xm, y, TOP - sm), 0.5, 0.5)
                # (Across the bay's foot, corner to corner.)
                if y_next < BY1 - 12 and not BELLY:
                    beam("steel", (xa, y, BOT - sa), (xb, y_next, BOT - sag(xb, y_next)), 0.4, 0.4)
    if HUBS:
        for sd in (-1, 1):
            hx, r0 = CX + sd * HUBS["x"], HUBS["r"]
            n = HUBS["spokes"]
            way = lambda i: (sd * math.sin(math.pi * i / n), -math.cos(math.pi * i / n))

            def reach(c, s_):
                # (To where the building ends, that way.)
                tx = ((BX1 - 12 - hx) if sd > 0 else (hx - BX0 - 12)) / max(1e-6, abs(c))
                ty = ((BY1 - 12 - CY) if s_ > 0 else (CY - BY0 - 12)) / max(1e-6, abs(s_))
                return min(tx, ty)

            at = lambda i, r, z: (hx + way(i)[0] * r, CY + way(i)[1] * r, z)
            for i in range(1, n):
                r1 = reach(*way(i))
                m = max(1, int(round((r1 - r0) / PANEL)))
                rs = [r0 + (r1 - r0) * j / m for j in range(m + 1)]
                for z, w in ((TOP, 1.0), (BOT, 1.2)):
                    beam("steel", at(i, r0, z), at(i, r1, z), w, w, step=PANEL * 1.5)
                for j, (a, b) in enumerate(zip(rs, rs[1:])):
                    z0, z1 = (TOP, BOT) if j % 2 else (BOT, TOP)
                    beam("steel", at(i, a, z0), at(i, b, z1), 0.6, 0.6)
                    beam("steel", at(i, a, BOT + 0.6), at(i, a, TOP - 0.6), 0.5, 0.5)
            for r in (r0, *HUBS["rings"]):
                for i in range(n):
                    if r < min(reach(*way(i)), reach(*way(i + 1))) + 1:
                        for z in (BOT, TOP) if r == r0 else (BOT,):
                            beam("steel", at(i, r, z), at(i + 1, r, z), 0.9 if r == r0 else 0.6, 0.9 if r == r0 else 0.6)
            # The low beam under it, its three plates side by side.
            zm, ze = HUBS["tie"]
            for ya, za, yb, zb in ((BY0 + 12, ze, CY, zm), (CY, zm, BY1 - 12, ze)):
                for o in (-1.7, 0.0, 1.7):
                    beam("steel", (hx + o, ya, za), (hx + o, yb, zb), 0.9, 2.2, step=PANEL * 1.5)
            box("steel", (hx, CY, zm - 0.2), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (3.0, 3.0, 1.6))
            for x, y in ((-26.0 * sd, -30.0), (-26.0 * sd, 30.0), (0.0, -44.0), (0.0, 44.0), (24.0 * sd, -26.0), (24.0 * sd, 26.0)):
                pipe("steel", (hx, CY, zm + 1.0), (hx + x, CY + y, BOT - 0.5), 0.75, 6, step=20)
    # CEILING "vaults": the roof's underside in grey vaults between the
    # trusses, VAULTS a bay, each from under the top chords up to the deck -
    # in pieces 10 ft along, so its light is baked down each.
    if SPEC.get("CEILING") == "vaults":
        VZ0, VZ1 = ZROOF - SPEC.get("VAULT_RISE", 5.5), ZROOF - 0.4
        # (VAULT_CUT: how many pieces round, how many feet each along.)
        VSEG, VLONG = SPEC.get("VAULT_CUT", (8, 10))
        NV = SPEC.get("VAULTS", 3)
        vy = np.linspace(BY0 + 10, BY1 - 10, int(math.ceil((BY1 - BY0 - 20) / VLONG)) + 1)
        for xa, xb in zip(TRUSS_X, TRUSS_X[1:]):
            for h in range(NV):
                x0 = xa + (xb - xa) * h / NV
                x1 = xa + (xb - xa) * (h + 1) / NV
                prof = [(x0 + (x1 - x0) * k / VSEG, VZ0 + (VZ1 - VZ0) * math.sin(math.pi * k / VSEG)) for k in range(VSEG + 1)]
                for (pa, za), (pb, zb) in zip(prof, prof[1:]):
                    for ya, yb in zip(vy, vy[1:]):
                        face("ceiling", [(x, y, z - sag(x, y)) for x, y, z in ((pa, ya, za), (pb, ya, zb), (pb, yb, zb), (pa, yb, za))], (0, 0, -1))
    # The catwalk: a ring of grating over the floor (a toe board and two rails
    # each side, posts every 6 ft), hung from the trusses' bottom chords - and
    # where it runs along a truss's bay, from struts across the bay - the court
    # lights under it. (CATWALK, Kaseya Center's: where it is, x0, x1, y0, y1 -
    # or a list of them, one round the other, Xfinity Mobile Arena's;
    # CATWALK_SIDES: a run along each side only, out over the stands;
    # CATWALK_MAT: what it is made of, if not the roof's steel; CATWALK_STEP:
    # how long its pieces are, and its posts that far apart, where it is a long
    # one far up - Delta Center's, a third of a mile of it.)
    CWM = SPEC.get("CATWALK_MAT", "steel")
    CATWALKS = SPEC.get("CATWALK", (-22.0, COURT_W + 22.0, -26.0, 76.0))
    if isinstance(CATWALKS, tuple):
        CATWALKS = [CATWALKS]
    CWW = 4.0
    CW_STEP, CW_POST = (SPEC["CATWALK_STEP"],) * 2 if SPEC.get("CATWALK_STEP") else (9, 6)
    CW_LEGS = []
    for CW_X0, CW_X1, CW_Y0, CW_Y1 in CATWALKS:
        legs = [
            ((CW_X0, CW_Y0), (CW_X1, CW_Y0)),
            ((CW_X1, CW_Y0), (CW_X1, CW_Y1)),
            ((CW_X1, CW_Y1), (CW_X0, CW_Y1)),
            ((CW_X0, CW_Y1), (CW_X0, CW_Y0)),
        ]
        CW_LEGS += legs[::2] if SPEC.get("CATWALK_SIDES") else legs
    for (xa, ya), (xb, yb) in CW_LEGS:
        ln = math.hypot(xb - xa, yb - ya)
        dx, dy = (xb - xa) / ln, (yb - ya) / ln
        ox, oy = -dy, dx
        # (Past the corners by half its width, so the legs meet.)
        a0 = (xa - dx * CWW / 2, ya - dy * CWW / 2)
        b0 = (xb + dx * CWW / 2, yb + dy * CWW / 2)
        if SPEC.get("CATWALK_TRUSS"):
            # (CATWALK_TRUSS - Foster Pavilion's: nobody walks along it, a light
            # box truss, its web up and down it, the lamps clamped under.)
            n = max(1, int(round(ln / 5.0)))
            at_ = lambda t, s_, h: (xa + dx * t + ox * s_, ya + dy * t + oy * s_, CZ + h)
            for s_ in (-1.2, 1.2):
                for h in (0.0, 2.4):
                    beam(CWM, at_(0, s_, h), at_(ln, s_, h), 0.25, 0.25, step=20)
                for i in range(n):
                    beam(CWM, at_(ln * i / n, s_, 2.4 * (i % 2)), at_(ln * (i + 1) / n, s_, 2.4 * ((i + 1) % 2)), 0.14, 0.14)
            for x in (x for x in TRUSS_X if min(xa, xb) < x < max(xa, xb)):
                pipe("steel", (x, ya, CZ + 2.4), (x, ya, HANG(x, ya)), 0.09, 4)
            continue
        beam(CWM, (a0[0], a0[1], CZ), (b0[0], b0[1], CZ), CWW, 0.35, step=CW_STEP)
        for sd in (-1, 1):
            ex, ey = ox * sd * (CWW / 2 - 0.05), oy * sd * (CWW / 2 - 0.05)
            beam(CWM, (a0[0] + ex, a0[1] + ey, CZ + 0.42), (b0[0] + ex, b0[1] + ey, CZ + 0.42), 0.08, 0.5, step=CW_STEP)
            for hz in (1.9, 3.5):
                pipe(CWM, (a0[0] + ex, a0[1] + ey, CZ + hz), (b0[0] + ex, b0[1] + ey, CZ + hz), 0.08, 4, step=CW_STEP)
            n = max(1, int(round(ln / CW_POST)))
            for k in range(n + 1):
                px, py = xa + (xb - xa) * k / n + ex, ya + (yb - ya) * k / n + ey
                pipe(CWM, (px, py, CZ + 0.17), (px, py, CZ + 3.5), 0.07, 4)
        # Its hangers, each side, up to a bottom chord.
        if abs(dx) > 0.5:
            hang = [(x, ya) for x in TRUSS_X if min(xa, xb) < x < max(xa, xb)]
        else:
            xl = max(x for x in TRUSS_X if x < xa)
            xr = min(x for x in TRUSS_X if x > xa)
            hang = []
            for k in range(1, 6):
                y = ya + (yb - ya) * k / 6
                beam("steel", (xl + 0.7, y, foot(xl, y) - 0.4), (xr - 0.7, y, foot(xr, y) - 0.4), 0.6, 0.8, step=PANEL)
                hang.append((xa, y))
        for hx, hy in hang:
            for sd in (-1, 1):
                px, py = hx + ox * sd * (CWW / 2 + 0.15), hy + oy * sd * (CWW / 2 + 0.15)
                pipe(CWM, (px, py, CZ - 0.1), (px, py, HANG(px, py)), 0.06, 4, step=7)
                beam("steel", (px - ox * sd * 0.4, py - oy * sd * 0.4, CZ - 0.25), (px + ox * sd * 0.2, py + oy * sd * 0.2, CZ - 0.25), 0.3, 0.2)
    LIGHTS = []
    # (LAMP_GROUPS: not one every 9 ft but in clusters, along the sides and
    # along the ends: {"side": [(feet from the middle, how many, how far
    # apart), ...], "end": [...]} - Smoothie King Center's.)
    LAMPS_IN = SPEC.get("LAMP_GROUPS")
    even = 0
    for (xa, ya), (xb, yb) in CW_LEGS:
        ln = math.hypot(xb - xa, yb - ya)
        n = int(ln / 9)
        even += n
        at_ts = [(k + 0.5) / n for k in range(n)]
        if LAMPS_IN:
            at_ts = [0.5 + (m + (i - (c - 1) / 2) * gap) / ln for m, c, gap in LAMPS_IN["side" if ya == yb else "end"] for i in range(c)]
        for t in at_ts:
            x, y = xa + (xb - xa) * t, ya + (yb - ya) * t
            # (Of several, the innermost light the court.)
            if CATWALKS[0][2] - 1 < y < CATWALKS[0][3] + 1:
                LIGHTS.append((x, y, CZ - 1.2))
            A = acc("fixture")
            # (LAMP_LONG: how long each is along the catwalk.)
            lx = SPEC.get("LAMP_LONG", 1.4) / 2
            lx, ly = (lx, 0.7) if ya == yb else (0.7, lx)
            A.poly([(x - lx, y - ly, CZ - 1.6), (x + lx, y - ly, CZ - 1.6), (x + lx, y + ly, CZ - 1.6), (x - lx, y + ly, CZ - 1.6)])
            if lx == ly:
                beam("steel", (x, y, CZ - 1.4), (x, y, CZ), 1.6, 1.6)
            else:
                box("steel", (x, y, CZ - 0.8), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (lx + 0.1, ly + 0.1, 0.75))
    if SPEC.get("TOP") == "rafters":
        # TD Garden's ring of house lights just inside the canopy's edge: rows
        # of three boxes, each out across the ring, hung from the bottom chords.
        for dd, gap in ((DCF - 6.0, 18.0), (DCF - 16.0, 22.0)):
            _run = run_at(dd)
            for sft in np.arange(gap / 2, _run[-1], gap):
                u = u_at(_run, sft)
                (_, _), (nx, ny), _ = base(u)
                for k in (-1, 0, 1):
                    x, y, _ = P(u, dd + k * 2.4, 0)
                    z = BOT - 1.5
                    tx, ty = -ny * 1.0, nx * 1.0
                    ox, oy = nx * 0.8, ny * 0.8
                    face("fixture", [(x - tx - ox, y - ty - oy, z), (x + tx - ox, y + ty - oy, z), (x + tx + ox, y + ty + oy, z), (x - tx + ox, y - ty + oy, z)], (0, 0, -1))
                    box("steel", (x, y, z + 0.4), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.9, 1.1, 0.38))


    SPEAKER_TOP = CZ - 1.0
    # (SPEAKERS: where they are, each (x, y), the way it faces, its top and how
    # many boxes long; SPEAKER: the boxes', w, h, d, mat, curl.)
    for x, y, fx, fy, top, n in SPEC.get("SPEAKERS") or ():
        ln = math.hypot(fx, fy)
        speaker(x, y, top, fx / ln, fy / ln, boxes=n, **SPEC.get("SPEAKER", {}))
    for x, y, fx, fy in [] if SPEC.get("SPEAKERS") is not None else [
        (COURT_W / 2 - 26, -26.0, 0, -1), (COURT_W / 2 + 26, -26.0, 0, -1),
        (COURT_W / 2 - 26, 76.0, 0, 1), (COURT_W / 2 + 26, 76.0, 0, 1),
        (-22.0, 25.0, -1, 0), (COURT_W + 22.0, 25.0, 1, 0),
    ]:
        speaker(x + fx * 0.3, y + fy * 0.3, SPEAKER_TOP, fx, fy)
    light_trusses(HANG)
    hang_banners(HANG)


if SHELL:
    LIGHTS = []
SHELL_LAMPS = []  # (at, aim): lights washing the dome from the rim
if SHELL:
    DCX, DCY = COURT_W / 2, (Y0 + Y1) / 2
    ZS = ZP + SHELL["wall"]
    RDM, ZDISC, RIM = SHELL["drum_r"], SHELL["disc"], SHELL["rim"]
    _ru = np.linspace(0, L, 3000, endpoint=False)
    _rp = np.array([P(u, DTOP, 0)[:2] for u in _ru])
    _ra = np.unwrap(np.arctan2(_rp[:, 1] - DCY, _rp[:, 0] - DCX))
    if _ra[-1] < _ra[0]:
        _ra, _rp = _ra[::-1], _rp[::-1]
    _ra = np.concatenate([_ra, [_ra[0] + 2 * math.pi]])
    _rp = np.concatenate([_rp, _rp[:1]])

    def ring_r(th):
        # The back wall's top, th round from the middle: how far out.
        t = (th - _ra[0]) % (2 * math.pi) + _ra[0]
        x = np.interp(t, _ra, _rp[:, 0]) - DCX
        y = np.interp(t, _ra, _rp[:, 1]) - DCY
        return math.hypot(x, y)

    def shell_at(th, s):
        # The dome's underside, th round, s of the way up (0 the wall's top,
        # 1 the crown).
        r = ring_r(th) * (1 - s)
        return (DCX + r * math.cos(th), DCY + r * math.sin(th), ZS + (ZROOF - ZS) * math.sin(s * math.pi / 2) ** SHELL.get("power", 1.0))

    def shell_z(x, y):
        th = math.atan2(y - DCY, x - DCX)
        s = 1 - math.hypot(x - DCX, y - DCY) / ring_r(th)
        return shell_at(th, max(0.0, s))[2]

    # (The game hangs its banners - bowlGl.ts bannerRuns - 10 ft over the
    # catwalk anchor, 18 ft behind the balconies' front, along the far side
    # and the ends: under a dome that anchor goes where their tops clear
    # the dome by 4 ft all along those runs.)
    _bx, _by = X0 - DB - 18, Y0 - DB - 18
    _along = max(30.0, (Y1 - Y0) * 0.7) / 2
    BANNER_TOP = min(
        [shell_z(COURT_W / 2 + t, _by) for t in np.linspace(-75, 75, 31)]
        + [shell_z(x, DCY + t) for x in (_bx, COURT_W - _bx) for t in np.linspace(-_along, _along, 11)]
    ) - 4.0
    print("dome banners' top", round(BANNER_TOP, 1), "balcony", round(DB, 1))

    NS = 2 * SHELL["stripes"]
    SS = [k / 16 for k in range(17)]
    for k in range(NS):
        mat = "counterTop" if k % 2 == 0 else "column"
        ths = [2 * math.pi * (k + j / 2) / NS for j in range(3)]
        for ta, tb in zip(ths, ths[1:]):
            for sa, sb in zip(SS, SS[1:]):
                face(mat, [shell_at(ta, sa), shell_at(tb, sa), shell_at(tb, sb), shell_at(ta, sb)], (0, 0, -1))
    # The pale line round it.
    _ln = SHELL.get("line")
    if _ln:
        for k in range(NS * 2):
            ta, tb = 2 * math.pi * k / (NS * 2), 2 * math.pi * (k + 1) / (NS * 2)
            pts = [shell_at(ta, _ln - 0.004), shell_at(tb, _ln - 0.004), shell_at(tb, _ln + 0.004), shell_at(ta, _ln + 0.004)]
            face("suiteCeil", [(x, y, z - 0.25) for x, y, z in pts], (0, 0, -1))
    # The round ceiling: in rings, its holes and lights on it.
    NA = 96
    rr = [RDM * k / 8 for k in range(9)]
    for k in range(NA):
        ta, tb = 2 * math.pi * k / NA, 2 * math.pi * (k + 1) / NA
        for ra, rb in zip(rr, rr[1:]):
            pts = [(DCX + ra * math.cos(ta), DCY + ra * math.sin(ta), ZDISC), (DCX + ra * math.cos(tb), DCY + ra * math.sin(tb), ZDISC),
                   (DCX + rb * math.cos(tb), DCY + rb * math.sin(tb), ZDISC), (DCX + rb * math.cos(ta), DCY + rb * math.sin(ta), ZDISC)]
            face("suiteCeil", pts, (0, 0, -1))
        # Its rim: the band down from it, outside and in, and its foot.
        for r, out in ((RDM, 1), (RDM - 0.5, -1)):
            pa = (DCX + r * math.cos(ta), DCY + r * math.sin(ta))
            pb = (DCX + r * math.cos(tb), DCY + r * math.sin(tb))
            face("counterTop", [(*pa, ZDISC - RIM), (*pb, ZDISC - RIM), (*pb, ZDISC + 1.0), (*pa, ZDISC + 1.0)], (math.cos(ta) * out, math.sin(ta) * out, 0))
        pts = [(DCX + r * math.cos(t), DCY + r * math.sin(t), ZDISC - RIM) for r, t in ((RDM - 0.5, ta), (RDM, ta), (RDM, tb), (RDM - 0.5, tb))]
        face("counterTop", pts, (0, 0, -1))

    def disc_dot(name, x, y, rad, n=8, dz=0.06):
        pts = [(x + rad * math.cos(2 * math.pi * j / n), y + rad * math.sin(2 * math.pi * j / n), ZDISC - dz) for j in range(n)]
        face(name, pts, (0, 0, -1))

    hs = SHELL.get("hole", 7.0)
    face("black", [(DCX - hs, DCY - hs, ZDISC - 0.06), (DCX + hs, DCY - hs, ZDISC - 0.06), (DCX + hs, DCY + hs, ZDISC - 0.06), (DCX - hs, DCY + hs, ZDISC - 0.06)], (0, 0, -1))
    for r in np.arange(16.0, RDM - 4, 11.0):
        n = int(2 * math.pi * r / 9.0)
        for j in range(n):
            t = 2 * math.pi * (j + 0.5 * (int(r) % 2)) / n
            disc_dot("black", DCX + r * math.cos(t), DCY + r * math.sin(t), 1.1)
        n = int(2 * math.pi * (r + 5.5) / 11.0)
        for j in range(n):
            t = 2 * math.pi * j / n
            disc_dot("suiteLight", DCX + (r + 5.5) * math.cos(t), DCY + (r + 5.5) * math.sin(t), 0.45, 6, 0.08)
    # The floodlights under the rim's edge, each aimed at the court.
    NFL = SHELL.get("floods", 48)
    for j in range(NFL):
        t = 2 * math.pi * (j + 0.5) / NFL
        x, y = DCX + (RDM + 0.9) * math.cos(t), DCY + (RDM + 0.9) * math.sin(t)
        z = ZDISC - RIM - 0.9
        LIGHTS.append((x, y, z + 0.2))
        box("steel", (x, y, z + 0.45), ((math.cos(t), math.sin(t), 0), (-math.sin(t), math.cos(t), 0), (0, 0, 1)), (0.6, 0.6, 0.45))
        face("fixture", [(x - 0.55, y - 0.55, z - 0.02), (x + 0.55, y - 0.55, z - 0.02), (x + 0.55, y + 0.55, z - 0.02), (x - 0.55, y + 0.55, z - 0.02)], (0, 0, -1))
    # (For the bake: lights up off the rim onto the dome.)
    for j in range(12):
        t = 2 * math.pi * (j + 0.5) / 12
        at = (DCX + (RDM + 3) * math.cos(t), DCY + (RDM + 3) * math.sin(t), ZDISC - 1.0)
        SHELL_LAMPS.append((at, shell_at(t, 0.35)))
    # BOOTH: on the far side's top, its middle at x; a white truss up from
    # it to the rim.
    _bo = SHELL.get("BOOTH")
    if _bo:
        _run = run_at(DTOP)
        uc = u_of_x_far(_bo["x"])
        sc = float(np.interp(uc, _US, _run))
        us = samples(u_at(_run, sc - _bo["w"] / 2), u_at(_run, sc + _bo["w"] / 2), 2.0)
        df, zb, zt = DTOP - _bo["over"], ZP - 1.0, ZS + _bo["h"]
        band("fascia", us, df, zb, df, zb + 1.0)
        band("trim", us, df - 0.05, zb + 1.0, df - 0.05, zb + 4.5)
        band("fascia", us, df, zb + 4.5, df, zb + 5.5)
        band("glass", us, df, zb + 5.5, df, zt - 1.0)
        band("fascia", us, df, zt - 1.0, df, zt)
        band("fascia", us, df, zb, DTOP + 2, zb)
        band("fascia", us, df, zt, DTOP + 2, zt)
        for e in (us[0], us[-1]):
            side_poly("fascia", e, [(df, zb), (DTOP + 2, zb), (DTOP + 2, zt), (df, zt)])
        band("suiteCeil", us, df + 0.4, zt - 1.05, DTOP + 2, zt - 1.05)
        x0, y0, _ = P(uc, df + 4, 0)
        a = Vector((x0, y0, zt))
        d = Vector((DCX - x0, DCY - y0, 0)).normalized()
        b = Vector((DCX, DCY, 0)) + d * -(RDM + 1.0)
        b = Vector((b.x, b.y, ZDISC - RIM))
        ax = (b - a).normalized()
        sd = ax.cross(Vector((0, 0, 1))).normalized() * 1.3
        up = sd.cross(ax).normalized() * 1.3
        corners = [sd + up, -sd + up, -sd - up, sd - up]
        for c in corners:
            pipe("alum", a + c, b + c, 0.12, 4, step=8)
        n = max(2, int((b - a).length / 3.0))
        for k in range(n):
            p = a + (b - a) * (k / n)
            q = a + (b - a) * ((k + 1) / n)
            for i in range(4):
                c0, c1 = corners[i], corners[(i + 1) % 4]
                pipe("alum", p + c0, q + c1, 0.06, 4)
    # Its speakers: line arrays hung from the round ceiling round the board.
    # (SPEAKERS False: none here, only the scoreboard's own.)
    for x, y, fx, fy in [] if SPEC.get("SPEAKERS") is False else [
        (COURT_W / 2 - 26, -26.0, 0, -1), (COURT_W / 2 + 26, -26.0, 0, -1),
        (COURT_W / 2 - 26, 76.0, 0, 1), (COURT_W / 2 + 26, 76.0, 0, 1),
        (-22.0, 25.0, -1, 0), (COURT_W + 22.0, 25.0, 1, 0),
    ]:
        speaker(x + fx * 0.3, y + fy * 0.3, CZ - 1.0, fx, fy, hang=SHELL["disc"])

def text_polys(body, size, bold=0.0, lean=0.0, fine=None):
    """`body` set in Blender's own font: its letters as triangles (x, y),
    the middle of it at 0. (bold: each letter's edge so far out; lean: how
    far over it leans; fine: how many pieces a curve is in.)"""
    import bmesh

    cu = bpy.data.curves.new("t", "FONT")
    cu.body = body
    cu.size = size
    cu.align_x = "CENTER"
    cu.align_y = "CENTER"
    cu.offset, cu.shear = bold, lean
    if fine:
        cu.resolution_u = fine
    ob = bpy.data.objects.new("t", cu)
    scene.collection.objects.link(ob)
    dg = bpy.context.evaluated_depsgraph_get()
    me = bpy.data.meshes.new_from_object(ob.evaluated_get(dg))
    bm = bmesh.new()
    bm.from_mesh(me)
    bmesh.ops.triangulate(bm, faces=bm.faces[:])
    out = [[(v.co.x, v.co.y) for v in f.verts] for f in bm.faces]
    bm.free()
    bpy.data.objects.remove(ob)
    bpy.data.curves.remove(cu)
    bpy.data.meshes.remove(me)
    # (Gone from the view layer's list of objects as well.)
    bpy.context.view_layer.update()
    return out


# EXIT over each way out: a dark box, the word lit red on its face.
EXIT_W, EXIT_H, EXIT_D = 1.5, 0.72, 0.3
EXIT_TEXT = text_polys("EXIT", 1.0)
_tx = [p[0] for t in EXIT_TEXT for p in t]
_ty = [p[1] for t in EXIT_TEXT for p in t]
_k = min((EXIT_W - 0.5) / (max(_tx) - min(_tx)), (EXIT_H - 0.34) / (max(_ty) - min(_ty)))
_mx, _my = (max(_tx) + min(_tx)) / 2, (max(_ty) + min(_ty)) / 2


def exit_sign(x, y, z, fx, fy):
    f = Vector((fx, fy, 0)).normalized()
    r = Vector((f.y, -f.x, 0))  # its right, as one facing it sees it
    up = Vector((0, 0, 1))
    c = Vector((x, y, z))
    box("black", c, (f, r, up), (EXIT_D / 2, EXIT_W / 2, EXIT_H / 2))
    # (Its letters stood a little off the face: the game keeps a point to
    # a hundredth of a foot.)
    o = c + f * (EXIT_D / 2 + 0.05)
    for t in EXIT_TEXT:
        face("exitSign", [o + r * ((px - _mx) * _k) + up * ((py - _my) * _k) for px, py in t], f)


for e in EXITS:
    exit_sign(*e)
# (LETTERS: words standing on a wall - Pacific's, a school's own copy only:
# text, at (its middle), facing (the way it is read from), w, h, mat, bold,
# lean; edge: (material, how much bolder), another behind them that shows round
# them.)
for lt in SPEC.get("LETTERS", ()):
    f = Vector((*lt["facing"], 0)).normalized()
    r = Vector((f.y, -f.x, 0))
    c, b0 = Vector(lt["at"]), lt.get("bold", 0.03)
    size = None
    for mat, b, off in ((lt["mat"], b0, 0.28), *([(lt["edge"][0], b0 + lt["edge"][1], 0.16)] if lt.get("edge") else [])):
        tr = text_polys(lt["text"], 1.0, b, lt.get("lean", 0.0), 2)
        if not size:
            xs, ys = [p[0] for t in tr for p in t], [p[1] for t in tr for p in t]
            size = lt["w"] / (max(xs) - min(xs)), lt["h"] / (max(ys) - min(ys)), (max(xs) + min(xs)) / 2, (max(ys) + min(ys)) / 2
        kx, ky, mx, my = size
        for t in tr:
            face(mat, [c + f * off + r * ((px - mx) * kx) + Vector((0, 0, (py - my) * ky)) for px, py in t], f)
for x, y, z, fx, fy in TVS:
    # A TV under the concourse's ceiling: its dark case, its lit face.
    f = Vector((fx, fy, 0)).normalized()
    r = Vector((f.y, -f.x, 0))
    c = Vector((x, y, z))
    box("black", c, (f, r, (0, 0, 1)), (0.2, 1.7, 1.0))
    o = c + f * 0.22
    face("tv", [o - r * 1.55 - Vector((0, 0, 0.88)), o + r * 1.55 - Vector((0, 0, 0.88)), o + r * 1.55 + Vector((0, 0, 0.88)), o - r * 1.55 + Vector((0, 0, 0.88))], f)
    pipe("steel", (x, y, z + 1.0), (x, y, ZCC), 0.06, 4)
print("exit signs", len(EXITS), "letters", len(EXIT_TEXT), "triangles each")

# ---- Seats and fans ----
CELL = INFO.get("cell") or {"P": 16, "CW": 42, "CH": 54, "COLS": 1, "n": 1, "ybFromBottom": 0.3}
ATW = CELL["CW"] * CELL["COLS"]
ATH = CELL["CH"] * math.ceil(CELL["n"] / CELL["COLS"])
CELL_W = CELL["CW"] / CELL["P"]
CELL_H = CELL["CH"] / CELL["P"]
# (SEAT_W: how wide a building's own are, armrests and wheelchair places counted
# in, so that as many fit as it holds.)
SEAT_W = SPEC.get("SEAT_W", 1.75)
SEATS = []  # (x, y, z of the seat pan, facing (nx, ny))


# SEAT_STYLES (Mackey's): what each deck's seats are - its own (None) or
# "dark" (the game's second seat color) or "bench" (a plank, no back - see
# KINDS) - by deck: "default" and, for "dark"/"bench", the angles round the
# middle of the floor (degrees, see u_of_angle) they're in.
STYLES = SPEC.get("SEAT_STYLES", {})


def seat_style(deck, x, y):
    st = STYLES.get(deck)
    if not st:
        return None
    a = math.degrees(math.atan2(y - CY, x - CX)) % 360
    for k in ("dark", "bench"):
        for a0, a1 in st.get(k, ()):
            if (a - a0) % 360 <= (a1 - a0) % 360:
                return k
    return st.get("default")


def row_seats(d_back, z_tread, holes, kind, holes_u=()):
    # Seats along the path at this offset, every SEAT_W along the row
    # (measured on the row itself, round the corners too), none in the
    # aisles or over a tunnel (holes: (u, half its width in feet); holes_u:
    # in u).
    holes_u = [(c, feet_to_u(c, d_back, hw)) for c, hw in holes] + list(holes_u)
    # (Each seat where its share of the row's length falls between two of
    # the points measured - not at the nearer: round a corner far back a
    # step of u is several feet of the row, and seats snapped to them sat
    # on each other.)
    # (And at the ends of the straights and the corners: a step across one
    # of them is a foot of the straight and many of the corner.)
    step = 0.1
    us = np.unique(np.concatenate([np.arange(0, L, step), SEG_U, corner_us() if OCTAGON else [], [L]]))
    us = us[us <= L]
    pts = [P(u, d_back, 0) for u in us]
    s = 0.0
    last = None
    acc_len = []
    for p in pts:
        if last is not None:
            s += math.hypot(p[0] - last[0], p[1] - last[1])
        acc_len.append(s)
        last = p
    total = acc_len[-1]
    n = int(total / SEAT_W)
    j = 0
    for k in range(n):
        target = (k + 0.5) * total / n
        while j < len(acc_len) - 2 and acc_len[j + 1] < target:
            j += 1
        f = (target - acc_len[j]) / max(1e-9, acc_len[j + 1] - acc_len[j])
        u = us[j] + (us[j + 1] - us[j]) * min(1.0, max(0.0, f))
        if any(abs(((u - c + L / 2) % L) - L / 2) < hw for c, hw in holes_u):
            continue
        (_, _), (nx, ny), _ = base(u)
        px, py, _ = P(u, d_back, 0)
        SEATS.append((px, py, z_tread + 1.45, -nx, -ny, seat_style(kind, px, py) or kind))


aisle_holes = [(a, AW / 2 + 0.6) for a in AISLES]
for r in range(LR if LOWER else 0):
    holes = list(aisle_holes)
    if r >= CORNER_ROW0:
        holes += [(a, AW / 2 + 0.6) for a in LOWER_EXTRA]
    if T_ROW0 <= r < T_ROW1:
        holes += [(t, TW / 2 + 0.8) for t in TUNNELS]
    holes += [(v["u"], void_hw(v, r) + 0.9) for v in VOIDS if r < v["rows"]]
    if RAMP:
        holes += [(RAMP_U, RAMP["w"] / 2 + 0.9)]
    if r == WALK_ROW:
        continue
    row_seats(D[r + 1] - 1.1, Z[r], holes, "lower")
for sl in SLS:
    # (None where a box's column stands.)
    col_holes = [(u, 1.3) for u, z0, *_ in COLUMNS if abs(z0 - sl["za"]) < 0.01]
    for d, z, kind in ((DB + 3.0 - 1.1, sl["za"], "bal"), (sl["dg"] - 1.1, sl["zb2"], "bal")):
        if SPEC.get("BOX_PANELS") and z == sl["zb2"]:
            continue  # (one row in each box, at its front)
        row_seats(d, z, aisle_holes + (col_holes if z == sl["za"] else []), kind)
if T2:
    mid_holes = [(a, AW / 2 + 0.6) for a in MID_AISLES]
    for r in range(TR):
        row_seats(TD[r + 1] - 1.1, TZ[r], mid_holes, "bal")
for r in range(UR):
    holes = [(a, AW / 2 + 0.6) for a in UPPER_AISLES] + [(c + k, hw + 0.6) for c, hw in UPPER_HOLES for k in (-L, 0.0, L)]
    if r >= UR_S:
        holes += [(c + k, hw) for c, hw in SIDE_HOLES for k in (-L, 0.0, L)]
    row_seats(UD[r + 1] - 1.1, UZ[r], holes, "upper", VOM_SEATS if V0 <= r < U_T1 else ())
for d, z in RAFTER_SEATS:
    row_seats(d, z, [], "upper")
for d, z, (a, b) in END_SUITE_SEATS:
    # (Along the boxes only - everywhere else a hole - none at their walls.)
    row_seats(d, z, [(a + (b - a) * j / 6, 1.0) for j in range(7)], "bal", [(((a + b) / 2 + L / 2) % L, (L - (b - a)) / 2)])
SEATS += FLOOR_SEATS + GYM_SEATS + DECK_SEATS + END_DECK_SEATS
# (DARK_X - Chaifetz Arena's: the lower bowl's sections along each side
# between these x black chairs, "dark" - the game's second seat color;
# BENCH_END: the lower bowl across the right end (1) or left (-1) bench
# bleachers, "bench" - the game draws the pan alone, end to end.)
if SPEC.get("DARK_X") or SPEC.get("BENCH_END"):
    _dx = SPEC.get("DARK_X")
    _be = SPEC.get("BENCH_END")
    for i, (x, y, z, fx, fy, kind) in enumerate(SEATS):
        if kind != "lower":
            continue
        if _dx and abs(fy) > 0.99 and _dx[0] < x < _dx[1]:
            SEATS[i] = (x, y, z, fx, fy, "dark")
        elif _be and abs(fx) > 0.99 and fx * _be < 0 and Y0 + RC <= y <= Y1 - RC:
            SEATS[i] = (x, y, z, fx, fy, "bench")
print("seats", len(SEATS), {k: sum(1 for st in SEATS if st[5] == k) for k in ("lower", "bal", "upper", "dark", "bench", "bench2", "plank", "third", "fourth", "fifth", "stood")})

# THE SEAT, modeled (an arena's plastic seat, as the real refs have it):
# its shell's back leant back, its back behind it and its top; the pan, its front rolled down; at its right the standard down
# to the tread with the arm on top of it (each seat's right one its
# neighbour's left). Each face: its corners in feet along the row, out
# toward the floor and up from the pan, and the way it looks out. In the
# game each is drawn at every seat with its own light - as the bake left it
# on the seats here, over the light at their fans' chests (see
# export_bowl).
def seat_faces():
    YB, ZB, YT, ZT, TH, W = -0.42, 0.12, -0.62, 1.42, 0.07, 0.74
    out = [
        ([(-W, YB, ZB), (W, YB, ZB), (W, YT, ZT), (-W, YT, ZT)], (0, 1, 0.15)),
        ([(-W, YB - TH, ZB), (W, YB - TH, ZB), (W, YT - TH, ZT), (-W, YT - TH, ZT)], (0, -1, -0.15)),
        ([(-W, YT, ZT), (W, YT, ZT), (W, YT - TH, ZT), (-W, YT - TH, ZT)], (0, 0, 1)),
        ([(-0.72, YB, 0.0), (0.72, YB, 0.0), (0.72, 0.52, 0.04), (-0.72, 0.52, 0.04)], (0, 0, 1)),
        ([(-0.72, 0.52, 0.04), (0.72, 0.52, 0.04), (0.72, 0.58, -0.1), (-0.72, 0.58, -0.1)], (0, 1, 0.3)),
        ([(0.875, -0.5, -1.45), (0.875, 0.15, -1.45), (0.875, 0.15, 0.5), (0.875, -0.5, 0.5)], (1, 0, 0)),
        ([(0.82, -0.55, 0.56), (0.93, -0.55, 0.56), (0.93, 0.42, 0.56), (0.82, 0.42, 0.56)], (0, 0, 1)),
    ]
    # (Each wound to look out as it says, in the game's frame as to_blender
    # takes it: a seat facing along x, along the row y.)
    wound = []
    for pts, (oa, ob, oc) in out:
        w = [np.array((b, a, c)) for a, b, c in pts]
        n = np.cross(w[1] - w[0], w[2] - w[0])
        wound.append(pts if n.dot((ob, oa, oc)) > 0 else list(reversed(pts)))
    return wound


SEAT_FACES = seat_faces()
# (For the export: the seats, those past the near sideline's stands' front
# last - the game leaves them off for a camera up in them looking away.)
EXPORT_SEATS = [st for st in SEATS if st[1] <= Y1 + 0.5] + [st for st in SEATS if st[1] > Y1 + 0.5]
NEAR_SEATS = len(SEATS) - sum(1 for st in SEATS if st[1] <= Y1 + 0.5)
S = acc("seatm" if EXPORT else "seat")
for x, y, z, fx, fy, kind in EXPORT_SEATS if EXPORT else SEATS:
    if kind in ("plank", "stood"):
        continue  # (a place on a bleacher's bench, built with it, or one to stand: no chair)
    # (fx, fy): the way he faces, toward the floor; (rx, ry) along the row.
    rx, ry = -fy, fx
    # (In the pictures: the black ones black, a bench the pan alone end to
    # end - as the game draws them; in the bake every seat the same.)
    if not EXPORT and kind in ("dark", "bench", "bench2", "third", "fourth", "fifth", *(("upper",) if "SEAT_UPPER" in SPEC else ())):
        for k, pts in enumerate(SEAT_FACES):
            if kind in ("bench", "bench2"):
                pts = [(a * 1.19, b, min(c, 0.04)) for a, b, c in pts]
            acc({"dark": "seatDark", "bench": "seatBench" if "BENCH" in SPEC else "seat", "third": "seatThird", "fourth": "seatFourth", "fifth": "seatFifth", **({"upper": "seatUpper"} if "SEAT_UPPER" in SPEC else {})}.get(kind, "seat") if not k or kind in ("dark", "third", "bench", "bench2") or "SEAT_SHELL" not in SPEC else "seatShell").poly([(x + rx * a + fx * b, y + ry * a + fy * b, z + c) for a, b, c in pts])
        continue
    for pts in SEAT_FACES:
        S.poly([(x + rx * a + fx * b, y + ry * a + fy * b, z + c) for a, b, c in pts])

FILL = {"lower": 0.94, "bal": 0.7, "upper": 0.88, "dark": 0.94, "bench": 0.97, "bench2": 0.97, "plank": 0.94, "third": 0.94, "fourth": 0.94, "fifth": 0.94, "stood": 0.94}
FANS = []
if EXPORT:
    FILL = {k: 0.0 for k in FILL}
for i, (x, y, z, fx, fy, kind) in enumerate(SEATS):
    if rng.random() < FILL[kind]:
        FANS.append((x + fx * 0.15 + (rng.random() - 0.5) * 0.3, y + fy * 0.15, z, rng.randrange(CELL["n"])))
# A few up in the suites, stood about behind the glass.
for sl in SLS:
    u = 0.0
    while u < L and not EXPORT:
        if rng.random() < 0.6:
            for _ in range(rng.randrange(1, 4)):
                uu = u + rng.random() * SUITE_W
                d = sl["dg"] + 2 + rng.random() * 8
                x, y, _ = P(uu, d, 0)
                FANS.append((x, y, sl["zb2"] + 2.3, rng.randrange(CELL["n"])))
        u += SUITE_W
print("fans", len(FANS))
print("shell triangles", sum(len(f) - 2 for k_, a in ACC.items() if k_ not in ("seat", "seatm") and not k_.startswith("_") for f in a.f), sorted(((sum(len(f) - 2 for f in a.f), k_) for k_, a in ACC.items() if k_ not in ("seat", "seatm")), reverse=True)[:14])

# LIGHT_STEPS (Mackey's): its treads, risers and walkways light concrete,
# not the dark of the others'.
if SPEC.get("LIGHT_STEPS"):
    for _a in ("tread", "riser", "concrete"):
        if _a in ACC:
            ACC[_a + "L"] = ACC.pop(_a)

# ---- Build it ----
def split_near(a):
    """The faces past the near sideline's stands' front, and the rest. (A
    grid's flat end walls are in no camera's way: seen from over the near side
    too.)"""
    far, near = Acc(), Acc()
    for f in a.f:
        cx, cy = (sum(a.v[i][k] for i in f) / len(f) for k in range(2))
        end = GRID and abs(cx - CX - GRID.get("mid", (0, 0))[0]) > GRID["out"][0] - 0.5
        (near if cy > Y1 + 0.5 and not end else far).poly([a.v[i] for i in f], [a.uv[i] for i in f])
    return far, near


OBJ = {}
# (STEEL_MAT - a building whose steel is another color: all of it so.)
if SPEC.get("STEEL_MAT") and "steel" in ACC:
    _st = ACC.pop("steel")
    _to = acc(SPEC["STEEL_MAT"])
    for f in _st.f:
        _to.poly([_st.v[i] for i in f], [_st.uv[i] for i in f])
for name, a in ACC.items():
    if EXPORT and name.startswith("_"):
        continue
    m = MATS.get(name) or MATS.get("concrete")
    if EXPORT and name != "seatm":
        # (All the way round; the near side's its own, written last.)
        far, near = split_near(a)
        OBJ[name] = to_blender(name, far, m)
        if near.f:
            OBJ[name + ".near"] = to_blender(name + ".near", near, m)
    else:
        OBJ[name] = to_blender(name, a, m)

# The fans: one quad each, turned to face the camera (see aim_fans).
if not EXPORT:
    fan_me = bpy.data.meshes.new("fans")
    nF = len(FANS)
    fan_me.vertices.add(nF * 4)
    fan_me.loops.add(nF * 4)
    fan_me.polygons.add(nF)
    fan_me.polygons.foreach_set("loop_start", np.arange(0, nF * 4, 4, dtype=np.int32))
    fan_me.polygons.foreach_set("loop_total", np.full(nF, 4, dtype=np.int32))
    fan_me.loops.foreach_set("vertex_index", np.arange(nF * 4, dtype=np.int32))
    uv = np.zeros((nF, 4, 2), dtype=np.float32)
    for i, (_, _, _, c) in enumerate(FANS):
        col, row = c % CELL["COLS"], c // CELL["COLS"]
        u0, u1 = col * CELL["CW"] / ATW, (col + 1) * CELL["CW"] / ATW
        v1 = 1 - row * CELL["CH"] / ATH
        v0 = 1 - (row + 1) * CELL["CH"] / ATH
        uv[i] = [(u0, v0), (u1, v0), (u1, v1), (u0, v1)]
    fan_me.uv_layers.new(name="uv").data.foreach_set("uv", uv.ravel())
    fan_me.materials.append(MATS["fans"])
    fan_ob = bpy.data.objects.new("fans", fan_me)
    scene.collection.objects.link(fan_ob)
    FAN_ARR = np.array([(x, y, z) for x, y, z, _ in FANS], dtype=np.float64)


def aim_fans(cam_pos):
    # Each a picture stood up in his seat, turned to the camera.
    dx = cam_pos[0] - FAN_ARR[:, 0]
    dy = cam_pos[1] - FAN_ARR[:, 1]
    ln = np.maximum(1e-6, np.hypot(dx, dy))
    fx, fy = dx / ln, dy / ln
    rx, ry = fy, -fx  # his right, as the camera sees it (game frame)
    hw = CELL_W / 2
    zb = FAN_ARR[:, 2] - CELL["ybFromBottom"]
    zt = zb + CELL_H
    v = np.zeros((nF, 4, 3))
    for k, (s, zz) in enumerate(((-1, zb), (1, zb), (1, zt), (-1, zt))):
        v[:, k, 0] = FAN_ARR[:, 0] + rx * hw * s
        v[:, k, 1] = -(FAN_ARR[:, 1] + ry * hw * s)
        v[:, k, 2] = zz
    fan_me.vertices.foreach_set("co", v.ravel())
    fan_me.update()


# ---- Lights ----
def add_spot(name, at, aim, power, size_deg, blend, color=(1, 0.97, 0.93), radius=0.6):
    ld = bpy.data.lights.new(name, "SPOT")
    ld.energy = power
    ld.spot_size = math.radians(size_deg)
    ld.spot_blend = blend
    ld.color = color
    ld.shadow_soft_size = radius
    ob = bpy.data.objects.new(name, ld)
    loc = Vector((at[0], -at[1], at[2]))
    ob.location = loc
    d = Vector((aim[0], -aim[1], aim[2])) - loc
    ob.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(ob)


def add_area(name, at, size, power, color=(1, 0.95, 0.88), aim=None):
    ld = bpy.data.lights.new(name, "AREA")
    ld.energy = power
    ld.shape = "RECTANGLE"
    ld.size, ld.size_y = size
    ld.color = color
    ob = bpy.data.objects.new(name, ld)
    ob.location = Vector((at[0], -at[1], at[2]))
    if aim:
        d = Vector((aim[0], -aim[1], aim[2])) - ob.location
        ob.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(ob)


COURT_POWER = float(os.environ.get("COURT_POWER", "90000"))
if PENDANTS:
    # (Each lamp straight down, a wide cone; the ones out over the stands
    # dimmer - their light is the house's.)
    LAMP = float(os.environ.get("LAMP_POWER", str(SPEC.get("LAMP_POWER", 20000))))
    for i, (x, y, z) in enumerate(PENDANTS):
        over = -30 < x < COURT_W + 30 and -25 < y < 75
        add_spot(f"lamp{i}", (x, y, z - 0.2), (x, y, 0.0), LAMP * (1.0 if over else 0.35), 100, 0.7, color=tuple(SPEC.get("LAMP_COLOR", (1.0, 0.93, 0.82))))
    LIGHTS = list(FLOODS)
for i, (x, y, z, w, d) in enumerate(STRIP_LAMPS):
    # (Straight down, all round under it.)
    # (`up`: so much of that again out of its top, onto the roof.)
    _st, _lamp = GRID["strips"], tuple(SPEC.get("LAMP_COLOR", (1.0, 0.97, 0.93)))
    add_area(f"strip{i}", (x, y, z), (w, d), _st["power"], color=_lamp)
    if _st.get("up"):
        top = z + 0.15 + _st["size"][2]
        add_area(f"stripUp{i}", (x, y, top), (w, d), _st["power"] * _st["up"], color=_lamp, aim=(x, y, top + 1.0))
if STRIP_LAMPS:
    LIGHTS = []
# (In clusters: as much light in all as the even ones give.)
LAMP_SHARE = even / len(LIGHTS) if SPEC.get("LAMP_GROUPS") else 1.0
if GRID and GRID.get("floods"):
    LAMP_SHARE = GRID["floods"].get("power", 1.0) * 52 / len(LIGHTS)
if HIP or CROWN or SADDLE:
    # (As much in all from the diamond's lamps as from a catwalk's.)
    LAMP_SHARE = (HIP or CROWN or SADDLE).get("court", 1.0) * 52 / len(LIGHTS)
if ROOF == "grid" and GRID.get("banks"):
    LAMP_SHARE = GRID["banks"]["court"] * 52 / len(LIGHTS)
if ROOF == "grid" and (GRID.get("pods") or {}).get("lamps"):
    LAMP_SHARE = GRID["pods"]["lamps"]["court"] * 52 / len(LIGHTS)
if ROOF == "closed":
    # (As much in all from its slots as a catwalk's lamps give, twice as near.)
    LAMP_SHARE = CL.get("court", 0.3) * 52 / max(1, len(LIGHTS))
for i, (x, y, z) in enumerate(LIGHTS):
    # Each at the court, a little past the middle of it from where it hangs.
    ax = min(COURT_W - 6, max(6, x)) * 0.6 + COURT_W / 2 * 0.4
    ay = min(44, max(6, y)) * 0.6 + 25 * 0.4
    # (FAN: from further off, each narrower, and so many more of them.)
    add_spot(f"court{i}", (x, y, z), (ax, ay, 0), COURT_POWER * (FAN.get("power", 1.0) if FAN else LAMP_SHARE), 34 if FAN else 62, 0.55)
HOUSE = float(os.environ.get("HOUSE_POWER", str(SPEC.get("HOUSE", 0.3))))
# House lights over the seats, turned down for the game: brighter over the
# lower bowl, dim up top.
for (cx, cy, sx, sy) in [
    ((X0 + X1) / 2, Y0 - 32, X1 - X0 + 40, 40),
    ((X0 + X1) / 2, Y1 + 32, X1 - X0 + 40, 40),
    (X0 - 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
    (X1 + 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
]:
    if ROOF == "closed" and CL.get("lit"):
        break
    z = CZ + 10
    if RIBDOME:
        # (Never up over a low dome: under it at their corners.)
        z = min(z, rib_z(abs(cx - CX) + sx / 2 + CX, abs(cy - CY) + sy / 2 + CY) - 3)
        print("house lights at", round(z, 1))
    add_area("house", (cx, cy, z), (sx, sy), 260000 * HOUSE)
if ROOF == "closed":
    for x, y, z, w, d, share in CL.get("lit", ()):
        for sx in (-1, 1) if x else (1,):
            for sy in (-1, 1) if y else (1,):
                add_area("house", (CX + sx * x, CY + sy * y, z), (w, d), 260000 * HOUSE * share)
    # (What washes its underside, from down over the stands.)
    for x, y, z, w, d, share in CL.get("up", ()):
        for sx in (-1, 1) if x else (1,):
            for sy in (-1, 1) if y else (1,):
                at = (CX + sx * x, CY + sy * y, z)
                add_area("ceilingUp", at, (w, d), 260000 * HOUSE * share, aim=(at[0], at[1], z + 1.0))
HOUSE_OUT = SPEC.get("HOUSE_OUT", (100.0, 78.0))
for (cx, cy, sx, sy) in [
    ((X0 + X1) / 2, Y0 - 95, X1 - X0 + 150, 40),
    ((X0 + X1) / 2, Y1 + 95, X1 - X0 + 150, 40),
    (X0 - 95, (Y0 + Y1) / 2, 40, Y1 - Y0 + 150),
    (X1 + 95, (Y0 + Y1) / 2, 40, Y1 - Y0 + 150),
]:
    if ROOF_GABLE:
        # (Under the roof's low edges, over the upper deck's front.)
        cy = min(max(cy, CY - HOUSE_OUT[1]), CY + HOUSE_OUT[1])
        cx = min(max(cx, CX - HOUSE_OUT[0]), CX + HOUSE_OUT[0])
        across = abs(cy - CY) > 1
        add_area("houseUp", (cx, cy, ZROOF - ROOF_GABLE * abs(cy - CY) - 8), (2 * HOUSE_OUT[0], 30) if across else (30, 2 * HOUSE_OUT[1] - 40), 160000 * HOUSE)
        continue
    if ROOF == "closed" and CL.get("lit"):
        break
    if ROOF == "closed":
        # (A low ceiling's: over the top rows, right under it.)
        cx, cy = CX + (cx - CX) * 0.68, CY + (cy - CY) * 0.68
        add_area("houseUp", (cx, cy, closed_at(cx - CX, cy - CY) - 1.0), (sx * 0.7, sy * 0.7), 160000 * HOUSE * CL.get("houseUp", 0.2))
        continue
    if GRID:
        break  # (Its own: GRID "lit".)
    if DOME:
        # (Under the fabric, over the upper deck.)
        cx, cy = DOME_C[0] + (cx - DOME_C[0]) * 0.72, DOME_C[1] + (cy - DOME_C[1]) * 0.72
        add_area("houseUp", (cx, cy, dome_z(cx, cy) - 5), (sx * 0.8, sy * 0.8), 160000 * HOUSE)
        continue
    add_area("houseUp", (cx, cy, (shell_z(cx, cy) - 8) if SHELL else (rib_z(cx, cy) - 8) if RIBDOME else (fan_z(cx, cy) - 5) if FAN else (wheel_z(cx, cy, "foot") - 4) if WHEEL else (timber_z(cx, cy) - 5) if TIMBER else (hip_z(cx, cy) - 14) if HIP else (crown_z(cx, cy) - 14) if CROWN else (hung_z(cx, cy) - 5) if HUNG else (saddle_z(cx, cy) - 14) if SADDLE else ZROOF - 8), (sx, sy), 160000 * HOUSE)
for x, y, z, w, d in GRID.get("lit", ()) if GRID else ():
    for s_ in (-1, 1):
        add_area("houseUp", (CX + x, CY + s_ * y, z), (w, d), 160000 * HOUSE)
if GRID and GRID.get("glow"):
    # (What the floor and the haze give the roof's steel, from under it.)
    z, w, d, _much = GRID["glow"]
    add_area("glow", (CX, CY, z), (w, d), _much * w * d, aim=(CX, CY, z + 1.0))
# (Under a dome, the light trusses' lamps out over the stands.)
TRUSS_LAMP = float(os.environ.get("TRUSS_LAMP", "9000"))
for i, (x, y, z, aim) in enumerate(RIB_LAMPS):
    add_spot(f"truss{i}", (x, y, z), aim, TRUSS_LAMP, 70, 0.6)

# The suites' downlights (warm, as a room's are), in the rooms the game
# draws.
SUITE_LAMP = float(os.environ.get("SUITE_LAMP", "250"))
SUITE_WASH = float(os.environ.get("SUITE_WASH", "300"))
for i, (x, y, z, on, aim) in enumerate(SUITE_LAMPS):
    if True:
        if aim:
            add_area(f"wash{i}", (x, y, z), (6.0, 1.0), SUITE_WASH * on, color=(1.0, 0.78, 0.56), aim=aim)
        else:
            add_area(f"suite{i}", (x, y, z), (8.0, 8.0), SUITE_LAMP * on, color=(1.0, 0.8, 0.6), aim=(x, y, z - 10))

# The light in each of the upper deck's tunnels (the concourse's, warm),
# and out of its mouth over the walkway.
PORTAL_POWER = {
    "out": float(os.environ.get("PORTAL_LAMP", "120")),
    "down": float(os.environ.get("PASSAGE_LAMP", "200")),
    "wall": float(os.environ.get("CONCOURSE_LAMP", "150")),
}
for i, (at, aim, size, kind, *own) in enumerate(PORTAL_LAMPS):
    # (own: its color and power, a way's "wash".)
    color, power = own[0] if own else ((1.0, 0.82, 0.62), PORTAL_POWER[kind])
    add_area(f"portal{i}", at, size, power, color=color, aim=aim)
# A cove of light along the top of the upper deck's back wall, washing
# down it; and lights on top of the catwalk washing up over the roof's
# steel and deck (dim: there to be seen, not to light the game).
# (TOP rafters: the green lights up from the Rafters' posts onto the canopy.)
# (And a warm wash up it from along the front, between them: the canopy is
# lit, not dark, in the photos.)
GREEN_UP = float(os.environ.get("GREEN_UP", "1500"))
CANOPY_WASH = float(os.environ.get("CANOPY_WASH", "500"))
for i, (x, y, z) in enumerate(GREEN_UPS):
    add_spot(f"greenUp{i}", (x, y, z - 4.0), (x, y, z + 10.0), GREEN_UP, 45, 0.6, color=(0.2, 1.0, 0.35), radius=0.3)
if GREEN_UPS:
    _run = run_at(DRF - 1.0)
    for i, sft in enumerate(np.arange(7.0, _run[-1], 14.0)):
        u = u_at(_run, sft + 7.0)
        x, y, _ = P(u, DRF - 1.0, 0)
        add_area(f"canopyWash{i}", (x, y, ZR + 3.5), (10.0, 1.0), CANOPY_WASH, color=(1.0, 0.86, 0.66), aim=P(u, DRF + 2.0, ZCAN))
COVE = float(os.environ.get("COVE", "400"))
_run = run_at(DTOP)
for i, sft in enumerate(np.arange(15.0, _run[-1], 30.0) if ZCOVE else []):
    u = u_at(_run, sft)
    if in_upper_hole(u, 10.0):
        continue
    add_area(f"cove{i}", P(u, DTOP - 1.5, ZCOVE), (28.0, 0.6), COVE, color=(1.0, 0.86, 0.7), aim=P(u, DTOP + 0.5, ZP + 2))
ROOF_WASH = float(os.environ.get("ROOF_WASH", "40000")) * (RIBDOME.get("wash", 0.15) if RIBDOME else SPEC.get("ROOF_WASH", 1.0))
# (WASHES: a building's own, each where it is, at what, how big, how strong -
# and of what color, where that isn't a warm white.)
for i, (at, aim, size, power, *own) in enumerate(SPEC.get("WASHES", ())):
    add_area(f"ownWash{i}", at, size, power, color=own[0] if own else (1.0, 0.95, 0.88), aim=aim)
if DOME:
    # (The fabric washed from on top of the ring truss, all round.)
    _ring = run_at(DRING)
    for i, sft in enumerate(np.arange(0.0, _ring[-1], 40.0)):
        u = u_at(_ring, sft)
        x, y, _ = P(u, DRING, 0)
        add_area(f"roofWash{i}", (x, y, CZ + 5.0), (30.0, 3.0), ROOF_WASH * 40.0 / 140.0, color=(0.9, 0.94, 1.0), aim=(x, y, CZ + 40))
SHELL_WASH = float(os.environ.get("SHELL_WASH", "30000"))
for i, (at, aim) in enumerate(SHELL_LAMPS):
    add_area(f"domeWash{i}", at, (14.0, 3.0), SHELL_WASH, color=(1.0, 0.95, 0.86), aim=aim)
# (And the round ceiling lit from under it, as the photos have it - pale,
# not dark.)
DISC_WASH = float(os.environ.get("DISC_WASH", "20000"))
if SHELL:
    for j in range(6):
        t = 2 * math.pi * j / 6
        at = (DCX + 30 * math.cos(t), DCY + 30 * math.sin(t), SHELL["disc"] - 14.0)
        add_area(f"discWash{j}", at, (10.0, 10.0), DISC_WASH, color=(1.0, 0.96, 0.9), aim=(at[0], at[1], SHELL["disc"]))
for i, ((xa, ya), (xb, yb)) in enumerate([] if SHELL else CW_LEGS):
    ln = math.hypot(xb - xa, yb - ya)
    mx, my = (xa + xb) / 2, (ya + yb) / 2
    ox, oy = -(yb - ya) / ln, (xb - xa) / ln
    add_area(f"roofWash{i}", (mx, my, CZ + 4.0), (ln, 3.0) if abs(xb - xa) > 1 else (3.0, ln), ROOF_WASH, color=(0.9, 0.94, 1.0), aim=(mx, my, ZROOF))

if FAN:
    # (The panels washed from under them, warm, in two rings.)
    for rr, n in ((45.0, 6), (84.0, 12)):
        for k in range(n):
            a = 2 * math.pi * (k + 0.5) / n
            x, y = CX + rr * math.cos(a), CY + rr * math.sin(a)
            z = fan_z(x, y)
            add_area(f"fanWash{rr}{k}", (x, y, z - 26.0), (32.0, 32.0), ROOF_WASH * FAN.get("wash", 0.16), color=(1.0, 0.88, 0.72), aim=(x, y, z))

world = bpy.data.worlds.new("world")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.004, 0.004, 0.005, 1)
scene.world = world

# ---- Render settings ----
scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
scene.cycles.samples = SAMPLES
scene.cycles.use_denoising = True
scene.cycles.max_bounces = 4
scene.cycles.transparent_max_bounces = 16
scene.view_settings.view_transform = "AgX"
scene.view_settings.look = os.environ.get("LOOK", "AgX - Medium High Contrast")
scene.view_settings.exposure = float(os.environ.get("EXPOSURE", "-0.3"))
scene.render.image_settings.file_format = "PNG"
scene.render.film_transparent = False

# ---- For the game ----
# The materials the game knows, by number (see bowlGl.ts MATERIALS - in
# the same order); glass and rails drawn last, see-through.
GAME_MATS = [
    "concrete", "tread", "riser", "black", "fascia", "seat", "suiteWall",
    "suiteFloor", "suiteCeil", "suiteLight", "mullion", "glass", "rail",
    "floor", "apron", "stepLight", "tunnelLight", "concourse", "tunnelWall",
    "roof", "steel", "fixture", "portal", "banner0", "banner1", "ribbon",
    "wall", "tunnelFloor", "suiteAccent", "counter", "counterTop", "tv",
    "exitSign", "ceiling", "boxFront", "column", "green", "pilaster",
    "slats", "tanEdge", "leather", "brick", "panel", "trim", "alum",
    "slab", "treadL", "riserL", "concreteL",
    "wood", "woodDark", "woodLight", "plaster", "cream", "gold", "glowWarm", "glowCool", "glowGold",
    "louvre", "glowWhite",
]
SEE_THROUGH = {"glass", "rail"}
KINDS = {"lower": 0, "bal": 1, "upper": 2, "dark": 3, "bench": 4, "plank": 5, "third": 6, "fourth": 7, "fifth": 8, "bench2": 9, "stood": 10}


# FACE_FIX=1: every face of the shell turned to the side it is seen from
# (bands are laid facing down, or away from the floor, so the bake lit
# their backs). The side that sees more of a few points over the floor -
# where the cameras are - and from the seats, through what is solid (the
# glass seen through) is its front.
FACE_FIX = os.environ.get("FACE_FIX") == "1"
SEEN_FROM = [(47, 25, 10), (47, 25, 35), (12, 25, 20), (82, 25, 20), (47, 2, 22), (47, 48, 22), (22, 40, 50), (72, 10, 50), (47, 25, 70)]
# (Under a low roof, no higher than under it.)
SEEN_FROM = [(x, y, min(z, ZROOF - 8.0)) for x, y, z in SEEN_FROM]
# (Over the floor seats behind the baskets too, if there are: the backs
# of what stands on them look at the stands.)
if ENDS:
    SEEN_FROM += [(-END_BACK + 8, 25, 18), (COURT_W + END_BACK - 8, 25, 18)]
if SIDES:
    SEEN_FROM += [(47, -_SB + 6, 12), (47, 50 + _SB - 6, 12)]
# (A building of DECKS: over the seats down there all the way round, and from
# out over its stands - the ways in at its corners have a wall each that nobody
# over the court sees.)
if DECKS:
    _e, _s, _h = END_BACK - 8, _SB - 6, min(62.0, ZROOF - 8.0)
    SEEN_FROM += [(x, y, z) for x in (-_e, COURT_W + _e) for y, z in ((25, 18), (-_s, 16), (50 + _s, 16), (-_s, 40), (50 + _s, 40))]
    SEEN_FROM += [(47, -_s, 12), (47, 50 + _s, 12), (47, -50, _h), (47, 100, _h), (-55, 25, _h), (149, 25, _h)]
    # (And from up under the roof: the top decks' steps, higher than all those.)
    _r = max(_h, ZROOF - 16.0)
    # (Under a barrel's, no nearer it out where it comes down.)
    _fall = SPEC.get("ROOF_ARCH", (0.0, 0.0))[0] * (92.0 / 190.0) ** 2 if SPEC.get("VAULT") else 0.0
    SEEN_FROM += [(47, -45, _r), (47, 95, _r), (-45, 25, _r - _fall), (139, 25, _r - _fall)]


# (Under a pitched roof, none over it out where it comes down: that one would
# have the roof face the sky.)
if ROOF_GABLE:
    SEEN_FROM = [(x, y, min(z, ZROOF - ROOF_GABLE * abs(y - CY) - 6.0)) for x, y, z in SEEN_FROM]

# (Flat walls at its ends: none from behind them. Nor from over an arched
# roof, out where it comes down.)
if GRID:
    SEEN_FROM = [(x, y, min(z, grid_deck(y) - 6.0)) for x, y, z in SEEN_FROM]
    SEEN_FROM = [p for p in SEEN_FROM if abs(p[0] - CX - GRID.get("mid", (0, 0))[0]) < GRID["out"][0] - 1.0]

# (Nor from over one of four peaks, low at its sides.)
if ROOF == "closed" and CL.get("peaks"):
    SEEN_FROM = [(x, y, min(z, closed_at(x - CX, y - CY) - 6.0)) for x, y, z in SEEN_FROM]

# (WALLED, where a hall's two end walls stand, right across it: none from behind
# them, nor from over its ceiling.)
if SPEC.get("WALLED"):
    SEEN_FROM = [p for p in SEEN_FROM if SPEC["WALLED"][0] < p[0] < SPEC["WALLED"][1] and p[2] < ZROOF]

# How many of the seats a face is looked at from.
SEAT_EYES = 60
NEAR_EYES = 60
FEW_LOOKS = 8
# From how big (square feet) a face is always looked at all over: its middle
# alone, seen by a few, doesn't speak for it.
ALL_OVER = 8.0
# (And so far in from its edges, feet.)
EDGE_IN = 0.1
# A sheet seen from both sides (a wall between a way in and the stands) has a
# light on each of them: where its back too is open to this many of the looks
# at it, it gets a back of its own, this far behind it (feet: two of the file's
# steps) - if that is worth its triangles, each of them this many square feet
# times the share of the looks that are at the back.
BACK_LOOKS = 12
BACK_WORTH = 7.0
BACK_OFF = 0.125


def cut_up(me):
    """Each polygon of a mesh in triangles, by its corners' places in it: a fan
    from its first, and where that would lie outside of it (a wall cut to the
    stands' steps, hollow on one side) cut along inside it, as many either way."""
    inside = {}
    me.calc_loop_triangles()
    for t in me.loop_triangles:
        inside.setdefault(t.polygon_index, []).append(t)
    out = []
    for poly in me.polygons:
        q = [me.vertices[i].co for i in poly.vertices]
        fan = [(0, k, k + 1) for k in range(1, len(q) - 1)]
        if any((q[b] - q[a]).cross(q[c] - q[a]).dot(poly.normal) < -0.01 for a, b, c in fan):
            fan = [tuple(li - poly.loop_start for li in t.loops) for t in inside[poly.index]]
        out.append(fan)
    return out


# Two sheets in one plane, one over the other (a deck's top and the floor laid
# on it), are each other's shade in the bake - black - and flicker through each
# other in the game; so do two nearer each other than one step of the file they
# are written in. The one in front stays; the other goes this far behind it
# (feet: more than a step), or out, if there is none of it to see beside the
# first.
APART = 0.07
# As good as level with each other: which is in front is for what they are to
# say. And of two alike (an arch's pieces, overlapping at their joints) neither
# has to be: only not in one plane - or each piece of a row goes further back
# than the one before it, a ring of them up a stair.
LEVEL = 0.02
UPWARD = {"suiteFloor", "tread", "treadL", "floor", "tunnelFloor", "counterTop"}
DOWNWARD = {"suiteCeil", "ceiling"}


def pull_apart(faces):
    """`faces`: [mesh name, center, normal, corners, area, seen from behind too],
    turned the way they are seen. What becomes of those too near behind another,
    by place in the list: "out", "back" (it is what is seen from behind: turned
    round, a sheet's back) or how far they go; and those given a back so."""
    from mathutils.bvhtree import BVHTree

    verts, polys = [], []
    for f in faces:
        k = len(verts)
        verts += f[3]
        polys.append([k + i for i in range(len(f[3]))])
    tree = BVHTree.FromPolygons(verts, polys)

    def role(i):
        name, _, n, _, _, _ = faces[i]
        name = name.split(".")[0]
        return (1 if name in UPWARD else -1 if name in DOWNWARD else 0) * (1 if n.z > 0.7 else -1 if n.z < -0.7 else 0)

    def order(i):
        # (Of two of a kind the smaller is the one laid on the other.)
        return (-role(i), round(faces[i][4], 2), i)

    def ahead(i, j, gap):
        """Whether j goes in front of i, it being `gap` in front of it now: 1,
        -1 (behind it), or 0 (either way will do)."""
        if abs(gap) > LEVEL:
            return 1 if gap > 0 else -1
        a, b = role(i), role(j)
        if a != b:
            return 1 if b > a else -1
        a, b = faces[i][4], faces[j][4]
        if max(a, b) < 1.5 * min(a, b):
            return 0
        return 1 if b < a else -1

    # Who is in front of whom (or may be), and by how much, at each point looked at.
    # (Of a big one none may be where the small one lies on it: the small one's
    # own points tell - `under`.)
    over, under = {}, {}
    for i, (name, c, n, co, area, _) in enumerate(faces):
        if area < 0.5:
            continue
        at = []
        for p in (c, *(c.lerp(v, 0.9) for v in co)):
            here = {}
            for q, m, j, _ in tree.find_nearest_range(p, 0.3):
                to = q - p
                gap = to.dot(n)
                if j == i or faces[j][2].dot(n) < 0.999 or (to - n * gap).length > 0.01:
                    continue
                if ahead(i, j, gap) >= 0:
                    here[j] = gap
                if ahead(j, i, -gap) >= 0:
                    under.setdefault(j, {})[i] = -gap
            at.append(here)
        if any(at):
            over[i] = at

    done, backed = {}, set()

    def settle(i):
        if i in done:
            return
        done[i] = 0.0
        spots = [*over.get(i, [{}]), under.get(i, {})]
        for h in spots:
            for j, g in h.items():
                if ahead(i, j, g) == 1:
                    settle(j)
        # (Those of its like not settled yet will go by where it is.)
        near = [{j: g for j, g in h.items() if done.get(j, "out") not in ("out", "back")} for h in spots]
        # The least it can go back: behind all that go in front of it, and in
        # one plane with none.
        least, taken = 0.0, []
        for h in near:
            for j, g in h.items():
                at = done[j] - g
                if ahead(i, j, g) == 1:
                    least = max(least, at + APART)
                else:
                    taken.append(at)
        by = least
        for at in sorted(taken):
            if abs(by - at) < APART - 0.004:
                by = at + APART
        if by < 0.004:
            return
        close = [{j for j, g in h.items() if g < APART} for h in near[:-1]]
        if all(close):
            front = set().union(*close)
            if faces[i][5] and front - backed:
                backed.update(front)
                done[i] = "back"
            else:
                done[i] = "out"
        else:
            done[i] = by

    for i in sorted({**over, **under}, key=order):
        settle(i)
    return {i: v for i, v in done.items() if v}, backed


def face_the_floor(objs, seats=()):
    import bmesh
    from mathutils.bvhtree import BVHTree
    from mathutils.kdtree import KDTree

    solid = [o for o in objs if o.name.split(".")[0] not in SEE_THROUGH]
    verts, polys = [], []
    for o in solid:
        k = len(verts)
        verts += [v.co.copy() for v in o.data.vertices]
        polys += [[k + i for i in p.vertices] for p in o.data.polygons]
    tree = BVHTree.FromPolygons(verts, polys)
    eyes = [Vector((x, -y, z)) for x, y, z in SEEN_FROM]
    # (And from the seats themselves, some all over the building, at a sitting
    # fan's eyes: what lies up in the stands is seen from there first of all.)
    eyes += [Vector((st[0], -st[1], st[2] + 2.2)) for st in list(seats)[:: max(1, len(seats) // SEAT_EYES)]]
    # (Many more of them, asked only about what none of these sees.)
    more = [Vector((st[0], -st[1], st[2] + 2.2)) for st in list(seats)[3 :: max(1, len(seats) // (SEAT_EYES * 6))]]
    # (And what none of those sees, the seats nearest to it: a ledge's back is
    # only seen by the few rows right behind it.)
    all_eyes = [Vector((st[0], -st[1], st[2] + 2.2)) for st in seats]
    close_by = KDTree(max(1, len(all_eyes)))
    for i, e in enumerate(all_eyes):
        close_by.insert(e, i)
    close_by.balance()
    flipped = total = unseen = backs = hidden = 0
    meshes, sheets = [], []
    for o in objs:
        if o.name.split(".")[0] in SEE_THROUGH:
            continue
        bm = bmesh.new()
        bm.from_mesh(o.data)
        bm.faces.ensure_lookup_table()
        turn, both, inside = [], [], []
        for f in bm.faces:
            big = f.calc_area() >= ALL_OVER
            c = f.calc_center_median()
            n = f.normal
            front = back = 0
            buried = True
            covers = [0, 0]
            slits = []
            # (Its middle first - and, where that alone doesn't settle it (a long
            # tread's lies under an aisle's steps) or it is a big one, out toward
            # its corners.)
            pts = [c, *(c.lerp(v.co, 0.85) for v in f.verts)]
            sides = [0.0, 0.0]
            looks = (0, 0)
            for p in pts:
                was = (front, back)
                # (What is covered close up is looked at from that side only
                # through the slit: that is no look at it.)
                shut = [tree.ray_cast(p + m * 0.005, m, 0.15)[0] is not None for m in (n, -n)]
                slits.append(shut)
                covers = [covers[0] + shut[0], covers[1] + shut[1]]
                buried = buried and (all(shut) if p is c else any(shut))
                for e in eyes:
                    d = e - p
                    dist = d.length
                    d.normalize()
                    side = n.dot(d)
                    if abs(side) < 1e-3 or shut[side < 0]:
                        continue
                    start = p + d * 0.02
                    hit = tree.ray_cast(start, d, dist - 0.05)
                    if hit[0] is None:
                        if side > 0:
                            front += 1
                        else:
                            back += 1
                if p is c and not big and abs(front - back) >= 4 and min(front, back) * 4 <= max(front, back):
                    break
                # (Each of these counts as much of it as another, however many
                # see it: a way in's wall is seen by few, its top edge from
                # behind by all the building.)
                a, b = front - was[0], back - was[1]
                for i, k in enumerate((a, b)):
                    sides[i] += k / max(a + b, 4)
            else:
                looks = (front, back)
                if front and back:
                    front, back = sides
            total += 1
            # (Seen by next to none of them, through some gap and maybe from the
            # wrong side: those speak for it as little as nobody does.)
            few = 0 < sum(looks) < FEW_LOOKS
            if few:
                front, back = looks
            for looking in (more, [Vector(e) for e, _, _ in close_by.find_n(c, NEAR_EYES)] if all_eyes else []):
                if (front or back) and not few:
                    break
                for p, shut in zip(pts, slits):
                    for e in looking:
                        d = e - p
                        dist = d.length
                        d.normalize()
                        side = n.dot(d)
                        if abs(side) > 0.02 and not shut[side < 0] and tree.ray_cast(p + d * 0.02, d, dist - 0.05)[0] is None:
                            front += side > 0
                            back += side < 0
            if not front and not back and buried:
                # (Between two others right on it: a slab's skin under a floor laid
                # on it, or half under. Nobody can see it; it only shows through.)
                inside.append(f)
                continue
            if not front and not back:
                # (None of them sees it: to the side there is more room on -
                # out of the building, where nothing is met, is no room.)
                unseen += 1
                room = [0.0, 0.0]
                u = n.orthogonal().normalized()
                v = n.cross(u)
                for i in range(2):
                    m = -n if i else n
                    for a, b in ((0, 0), (1, 0), (-1, 0), (0, 1), (0, -1), (0.5, 0.5), (-0.5, -0.5)):
                        # (What is met far off, the roof over a low row, is
                        # room too: 40 ft of it.)
                        hit = tree.ray_cast(c + m * 0.02, (m + u * a + v * b).normalized(), 400.0)
                        room[i] += min(hit[3] or 0.0, 40.0)
                front, back = room[0] * 1.2, room[1]
                # (Something lies right on it: it goes the same way as that, and
                # so behind it - pull_apart.)
                if covers[0] != covers[1] and max(covers) * 2 > len(pts):
                    front, back = covers
            elif big and min(looks) >= BACK_LOOKS and f.calc_area() * min(looks) / sum(looks) >= BACK_WORTH * (len(f.verts) - 2):
                both.append(f)
            # (A twisted roof's ceiling is right as it was laid: its ribs lie
            # so close under it that few looks at it count.)
            if back > front and not (ROOF == "closed" and CL.get("peaks") and o.name.split(".")[0] == "ceiling" and n.z < 0):
                turn.append(f)
        if turn:
            bmesh.ops.reverse_faces(bm, faces=turn)
            flipped += len(turn)
        if inside:
            bmesh.ops.delete(bm, geom=inside, context="FACES")
            bm.faces.index_update()
            hidden += len(inside)
        bm.normal_update()
        again = {f.index for f in both}
        sheets += [[o.name, f.calc_center_median(), f.normal.copy(), [v.co.copy() for v in f.verts], f.calc_area(), f.index in again] for f in bm.faces]
        meshes.append((o, bm))
    moved, backed = pull_apart(sheets)
    at = 0
    for o, bm in meshes:
        # (Each piece that goes behind, and each back, on corners of its own - a
        # wall's next piece may look the other way - and those of one flat run
        # made one again.)
        bm.faces.ensure_lookup_table()
        new, gone = [], []

        def lay(f, by, turned):
            off = f.normal * -by
            order = list(reversed(f.verts)) if turned else list(f.verts)
            loops = list(reversed(f.loops)) if turned else list(f.loops)
            g = bm.faces.new([bm.verts.new(v.co + off) for v in order], f)
            for l, m in zip(g.loops, loops):
                l.copy_from(m)
            new.append(g)

        for f in list(bm.faces):
            what, i = moved.get(at), at
            at += 1
            if isinstance(what, float):
                lay(f, what, False)
                if sheets[i][5] and i not in backed:
                    lay(f, BACK_OFF + what, True)
                    backs += 1
            elif what == "back":
                lay(f, BACK_OFF, True)
            elif what is None and sheets[i][5] and i not in backed:
                lay(f, BACK_OFF, True)
                backs += 1
            if what:
                gone.append(f)
        if gone:
            bmesh.ops.delete(bm, geom=gone, context="FACES")
        if new:
            bmesh.ops.remove_doubles(bm, verts=list({v for g in new for v in g.verts}), dist=0.002)
        bm.to_mesh(o.data)
        bm.free()
    print("one plane:", {k: sum((v if isinstance(v, str) else "behind") == k for v in moved.values()) for k in ("out", "behind", "back")})
    print("faced the floor:", flipped, "of", total, "faces turned,", unseen, "seen by none,", hidden, "between two others left out,", backs, "given a back of their own")


def into_the_open(objs):
    """The steel's corners a beam's end has inside a joint, or out past a wall:
    dark there, and as the light runs from one end of a beam to the other, dark
    all along it (Kirby Sports Center's white bars came out black). Each is
    moved along its beam to where it first has room round it, for the bake of
    the corners alone. What was moved, to be put back: [(mesh, vertex, where)]."""
    from mathutils.bvhtree import BVHTree

    verts, polys = [], []
    for o in objs:
        if o.name.split(".")[0] in SEE_THROUGH:
            continue
        k = len(verts)
        verts += [v.co.copy() for v in o.data.vertices]
        polys += [[k + i for i in p.vertices] for p in o.data.polygons]
    tree = BVHTree.FromPolygons(verts, polys)
    n = 60
    looks = []
    for i in range(n):
        z, t = 1 - (2 * i + 1) / n, i * math.pi * (3 - math.sqrt(5))
        looks.append(Vector((math.sqrt(1 - z * z) * math.cos(t), math.sqrt(1 - z * z) * math.sin(t), z)))

    def room(p, out):
        # (Nothing at all that way is outdoors.)
        ways = [d for d in looks if d.dot(out) > 0.1]
        free = 0
        for d in ways:
            far = tree.ray_cast(p + out * 0.06, d)[3]
            free += far is not None and far > 1.5
        return free > 0.6 * len(ways)

    was = []
    for o in objs:
        if o.name.split(".")[0] != "steel":
            continue
        me = o.data
        along, out = {}, {}
        for f in me.polygons:
            q = list(f.vertices)
            for v in q:
                out[v] = out.get(v, Vector((0, 0, 0))) + f.normal
            if len(q) != 4:
                continue
            e = [me.vertices[q[(i + 1) % 4]].co - me.vertices[q[i]].co for i in range(4)]
            i = max(range(4), key=lambda i: e[i].length)
            if e[i].length < 3.0 or e[i].length < 6 * e[(i + 1) % 4].length:
                continue
            for j in (i, (i + 2) % 4):
                a, b = q[j], q[(j + 1) % 4]
                along.setdefault(a, []).append(e[j])
                along.setdefault(b, []).append(-e[j])
        moved = []
        for v, ways in along.items():
            p, up = me.vertices[v].co.copy(), out[v].normalized()
            if up.length < 0.5 or room(p, up):
                continue
            to = next((q for d in (0.5, 1.0, 1.5, 2.0, 3.0, 4.5, 6.0, 8.0) for w in ways if d < 0.4 * w.length for q in (p + w.normalized() * d,) if room(q, up)), None)
            if to is not None:
                moved.append((v, to))
                was.append((me, v, p))
        for v, to in moved:
            me.vertices[v].co = to
    print("beams' corners lit out in the open:", len(was))
    return was


def out_of_sight(objs, seats):
    """The faces (the tops of the roof's beams, mostly) that nobody can see: not
    over the floor, not from the seats, not from the air anywhere in the building
    up to under the roof's frame. Baked with the rest - they throw their
    shade - and left out of the file. By mesh, their places in it."""
    from mathutils.bvhtree import BVHTree

    verts, polys = [], []
    for o in objs:
        if o.name.split(".")[0] in SEE_THROUGH:
            continue
        k = len(verts)
        verts += [v.co.copy() for v in o.data.vertices]
        polys += [[k + i for i in p.vertices] for p in o.data.polygons]
    tree = BVHTree.FromPolygons(verts, polys)
    eyes = [Vector((x, -y, z)) for x, y, z in SEEN_FROM]
    eyes += [Vector((st[0], -st[1], st[2] + 2.2)) for st in list(seats)[:: max(1, len(seats) // SEAT_EYES)]]
    # (The air: over something, under something, and in sight of the floor.)
    mid = Vector((CX, -CY, 8.0))
    for z in (12.0, 25.0, 40.0, 55.0, 70.0, 85.0, ZROOF - 22.0):
        for x in range(-150, 250, 24) if z <= ZROOF - 20.0 else ():
            for y in range(-120, 180, 24):
                e = Vector((x, -y, z))
                down, up = tree.ray_cast(e, Vector((0, 0, -1))), tree.ray_cast(e, Vector((0, 0, 1)))
                to = mid - e
                if down[0] is not None and down[3] > 4.0 and up[0] is not None and tree.ray_cast(e, to.normalized(), to.length - 1.0)[0] is None:
                    eyes.append(e)

    # (What isn't the roof's frame is asked of many more seats too: a hole in a
    # wall would show.)
    more = eyes + [Vector((st[0], -st[1], st[2] + 2.2)) for st in list(seats)[3 :: max(1, len(seats) // (SEAT_EYES * 6))]]

    def all_over(f, me):
        """A big one's face at every couple of feet: a wall behind a counter may
        be in sight only between that and the next. And close along its edges:
        a frame shows only what comes out past the thing in it."""
        q = [me.vertices[i].co for i in f.vertices]
        for a, b in zip(q, q[1:] + q[:1]):
            run = b - a
            n = max(1, math.ceil(run.length / 2.0))
            to = f.normal.cross(run)
            to = to.normalized() * EDGE_IN if to.length > 1e-6 else to
            for i in range(n):
                yield a + run * ((i + 0.5) / n) + to
        for a, b, c in ((q[0], q[k], q[k + 1]) for k in range(1, len(q) - 1)):
            n = max(2, math.ceil(max((b - a).length, (c - a).length, (c - b).length) / 2.0))
            for i in range(n):
                for j in range(n - i):
                    yield a + (b - a) * ((i + 1 / 3) / n) + (c - a) * ((j + 1 / 3) / n)

    def seen(p, eyes):
        for e in eyes:
            d = e - p
            dist = d.length
            d.normalize()
            if tree.ray_cast(p + d * 0.02, d, dist - 0.05)[0] is None:
                return True
        return False

    out = {}
    for o in objs:
        steel = o.name.split(".")[0] == "steel"
        if o.name.split(".")[0] in SEE_THROUGH:
            continue
        for f in o.data.polygons:
            c = f.center
            if not any(seen(p, eyes if steel else more) for p in (c, *(c.lerp(o.data.vertices[i].co, 0.9) for i in f.vertices))) and (
                steel or f.area < ALL_OVER or not any(seen(p, more) for p in all_over(f, o.data))
            ):
                out.setdefault(o.name, set()).add(f.index)
    print("out of sight:", sum(len(v) for v in out.values()), "faces, from", len(eyes), "places")
    return out


# LM=2048: the light of the stands and the suites baked into a picture as
# well (bowl-light.webp beside the bowl file, and the .png it is made from),
# a texel every quarter foot or so - the shade under each seat, where a
# tread meets the riser over it, the pools under the suites' lamps - that
# light at the corners alone smears out. Each run of faces flat in a row its
# own patch on it (see bake_lightmap), its light encoded as the corners' is
# (the square root of its share of lmax), so the two agree where the game
# draws one or the other. Only the far side's and the ends': the near side
# keeps the corners' light alone. LM_SAMPLES: the bake's.
LM = int(os.environ.get("LM") or 0)
LM_MATS = {
    "tread", "riser", "concrete", "black", "fascia", "apron", "mullion",
    "suiteWall", "suiteFloor", "suiteCeil", "suiteAccent", "counter", "counterTop",
    "ceiling", "boxFront", "column", "green", "pilaster", "slats", "tanEdge",
    "leather", "slab", "treadL", "riserL", "concreteL", "wood", "woodDark",
    "woodLight", "plaster", "cream",
}
# (Walls the game lights by their corners alone, on either side: those too off
# a lightmap that goes no farther than this - see export_bowl's lm_near.)
CORNER_MATS = {"panel", "trim", "brick", "alum"}
# (The floor out to the stands, whatever it is of: from the open floor to under
# the rows its light changes too much for the corners.)
if isinstance(SPEC.get("FLOOR_RING"), dict) and SPEC["FLOOR_RING"]["mat"] not in CORNER_MATS:
    LM_MATS.add(SPEC["FLOOR_RING"]["mat"])


def png(path, rgb):
    """An RGB picture as a PNG, each row filtered whichever way leaves the
    least to store (as props.py's)."""
    import struct
    import zlib

    h, w, _ = rgb.shape
    a = rgb.astype(np.int32).reshape(h, w * 3)
    left = np.zeros_like(a)
    left[:, 3:] = a[:, :-3]
    up = np.zeros_like(a)
    up[1:] = a[:-1]
    ul = np.zeros_like(a)
    ul[1:, 3:] = a[:-1, :-3]
    g = left + up - ul
    pa, pb, pc = np.abs(g - left), np.abs(g - up), np.abs(g - ul)
    paeth = np.where((pa <= pb) & (pa <= pc), left, np.where(pb <= pc, up, ul))
    ways = [((a - b) % 256).astype(np.uint8) for b in (0, left, up, (left + up) // 2, paeth)]
    cost = np.stack([np.abs(f.astype(np.int8).astype(np.int32)).sum(axis=1) for f in ways])
    best = cost.argmin(axis=0)
    raw = b"".join(bytes([int(best[y])]) + ways[best[y]][y].tobytes() for y in range(h))

    def chunk(t, d):
        c = struct.pack(">I", len(d)) + t + d
        return c + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)

    with open(path, "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\n")
        f.write(chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)))
        f.write(chunk(b"IDAT", zlib.compress(raw, 9)))
        f.write(chunk(b"IEND", b""))


def lm_guides(meshes):
    """Where each texel of the lightmap is on the bowl, which way it faces
    there, and whether it is on it at all (as props.py's guides)."""
    pos = np.zeros((LM, LM, 3), dtype=np.float32)
    nrm = np.zeros((LM, LM, 3), dtype=np.float32)
    cov = np.zeros((LM, LM), dtype=bool)
    for me in meshes:
        me.calc_loop_triangles()
        lml = me.uv_layers["lm"].data
        for tri in me.loop_triangles:
            P_ = np.array([me.vertices[me.loops[li].vertex_index].co for li in tri.loops], dtype=np.float64)
            T = np.array([(lml[li].uv[0] * LM - 0.5, (1 - lml[li].uv[1]) * LM - 0.5) for li in tri.loops])
            x0, y0 = np.floor(T.min(axis=0)).astype(int)
            x1, y1 = np.ceil(T.max(axis=0)).astype(int)
            x0, y0 = max(x0, 0), max(y0, 0)
            x1, y1 = min(x1, LM - 1), min(y1, LM - 1)
            if x1 < x0 or y1 < y0:
                continue
            xs, ys = np.meshgrid(np.arange(x0, x1 + 1), np.arange(y0, y1 + 1))
            (ax, ay), (bx, by), (cx, cy) = T
            d = (by - cy) * (ax - cx) + (cx - bx) * (ay - cy)
            if abs(d) < 1e-12:
                continue
            l0 = ((by - cy) * (xs - cx) + (cx - bx) * (ys - cy)) / d
            l1 = ((cy - ay) * (xs - cx) + (ax - cx) * (ys - cy)) / d
            l2 = 1 - l0 - l1
            inside = (l0 >= -1e-4) & (l1 >= -1e-4) & (l2 >= -1e-4)
            if not inside.any():
                continue
            w = np.stack([l0[inside], l1[inside], l2[inside]], axis=1)
            yy, xx = ys[inside], xs[inside]
            pos[yy, xx] = w @ P_
            nrm[yy, xx] = tuple(tri.normal)
            cov[yy, xx] = True
    return pos, nrm, cov


def lm_sparks(layer, nrm, cov, R=2, most=3.0):
    """The bake's sparks taken out: a texel one of whose few samples found a
    small bright lamp by chance (a roof a colored light's glow only just
    reaches, all specks of it) held to `most` times the middle one of those
    round it that face the same way, color by color - smoothed with the rest
    it would spread into a spot."""
    out = layer.copy()
    pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
    L_, Nn, C = pad(layer), pad(nrm), pad(cov)
    near = [(dy, dx) for dy in range(-R, R + 1) for dx in range(-R, R + 1)]
    n = 0
    for y0 in range(0, LM, 256):
        y1 = min(LM, y0 + 256)
        ys, xs = np.nonzero(cov[y0:y1])
        if not len(ys):
            continue
        ys += y0
        at = [(ys + R + dy, xs + R + dx) for dy, dx in near]
        ok = np.stack([C[p] & ((Nn[p] * nrm[ys, xs]).sum(axis=1) > 0.99) for p in at])
        k = (ok.sum(axis=0) - 1) // 2
        for c in range(3):
            v = np.sort(np.where(ok, np.stack([L_[p[0], p[1], c] for p in at]), np.inf), axis=0)
            top = most * v[k, np.arange(len(ys))]
            was = layer[ys, xs, c]
            n += int((was > top).sum())
            out[ys, xs, c] = np.minimum(was, top)
    print("lightmap sparks", n)
    return out


def lm_even(layer, guides, texel, steps=(2, 4), near=0.12):
    """What grain that leaves, blotches a foot or two across on a white wall,
    out as well: the mean of texels farther round (each step twice as far
    apart as the last), counting only those on the same flat of the bowl and
    lit about as this one is (`near`: of its light) - so a shadow's edge, the
    dark under a seat and a lamp's pool stay as they are."""
    pos, nrm, cov = guides
    out = np.where(cov[..., None], layer, 0).astype(np.float32)
    kern = (1 / 16, 1 / 4, 3 / 8, 1 / 4, 1 / 16)
    for step in steps:
        R = 2 * step
        pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
        lum = out.mean(axis=2)
        P_, Nn, C, L_, l_ = pad(pos), pad(nrm), pad(cov), pad(out), pad(lum)
        acc = np.zeros_like(out)
        wsum = np.zeros((LM, LM), dtype=np.float32)
        for dy in range(-2, 3):
            for dx in range(-2, 3):
                sl = (slice(R + dy * step, R + dy * step + LM), slice(R + dx * step, R + dx * step + LM))
                # (Beside it on the picture and yet far off: another patch.)
                by = 1.5 * texel * step * math.hypot(dx, dy) + 1e-3
                ok = C[sl] & cov & ((Nn[sl] * nrm).sum(axis=2) > 0.99) & (((P_[sl] - pos) ** 2).sum(axis=2) < by * by)
                d = (l_[sl] - lum) / np.maximum(np.maximum(lum, l_[sl]), 1e-4)
                w = kern[dy + 2] * kern[dx + 2] * ok * np.exp(-d * d / (2 * near * near))
                wsum += w
                acc += w[..., None] * L_[sl]
        out = np.where(cov[..., None], acc / np.maximum(wsum, 1e-9)[..., None], 0).astype(np.float32)
    return out


def lm_denoise(meshes, guides, layer, R=3):
    """The bake's grain smoothed out: its sparks (lm_sparks), then each texel
    the mean of those round it on the lightmap near it on the bowl and facing
    the same way, then what blotches are left (lm_even); then the patches grown out over the gaps between them (so
    the card's filtering at a patch's edge takes no black from beyond it)."""
    pos, nrm, cov = guides
    layer = lm_sparks(layer, nrm, cov)
    area3 = sum(p.area for me in meshes for p in me.polygons)
    texel = math.sqrt(area3 / max(1, cov.sum()))
    sp, ss = 2.0 * texel, R / 2.0
    pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
    P_, Nn, C, L_ = pad(pos), pad(nrm), pad(cov.astype(np.float32)), pad(layer)
    acc = np.zeros_like(layer)
    wsum = np.zeros((LM, LM), dtype=np.float32)
    for dy in range(-R, R + 1):
        for dx in range(-R, R + 1):
            if dx * dx + dy * dy > R * R:
                continue
            sl = (slice(R + dy, R + dy + LM), slice(R + dx, R + dx + LM))
            d2 = ((P_[sl] - pos) ** 2).sum(axis=2)
            nn = np.clip((Nn[sl] * nrm).sum(axis=2), 0, 1) ** 16
            w = np.exp(-(dx * dx + dy * dy) / (2 * ss * ss)) * np.exp(-d2 / (2 * sp * sp)) * nn * C[sl]
            wsum += w
            acc += w[..., None] * L_[sl]
    o = np.where(cov[..., None], acc / np.maximum(wsum, 1e-6)[..., None], 0)
    o = lm_even(o, guides, texel)
    have = cov.copy()
    for _ in range(4):
        s_ = np.zeros_like(o)
        n = np.zeros((LM, LM), dtype=np.float32)
        for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1), (-1, -1), (-1, 1), (1, -1), (1, 1)):
            s_ += np.roll(np.roll(o * have[..., None], dy, axis=0), dx, axis=1)
            n += np.roll(np.roll(have, dy, axis=0), dx, axis=1)
        grow = (~have) & (n > 0)
        o[grow] = s_[grow] / n[grow][..., None]
        have |= grow
    print("lightmap texel", round(texel, 4), "ft; covered", int(cov.sum()), "of", LM * LM)
    return o.astype(np.float32)


def lm_corners(light, guides, uv, mid, P, Pmid, N, own, R=2, IN=(0.0, 0.2, 0.4)):
    """What the lightmap has at corners of the bowl's faces: the mean of its
    texels round each, a little way in toward the middle of its face, and
    round places farther in (IN: how far of the way), on the same face - so
    what is far off, drawn by its corners' light, is lit as it is up close
    (one point's own few hundred samples put a red glow on a roof panel
    wherever one of them found a colored lamp; and a big wall whose corners
    alone lay in the dark, under the rows and up behind a beam, went black
    from across the building). uv, mid: the corners' and their faces'
    middles', in texels; P, Pmid: where those are; N: which way they face;
    own: their light where the lightmap has too little of it."""
    pos, nrm, cov = guides
    v = mid - uv
    ln = np.linalg.norm(v, axis=1, keepdims=True)
    texel = np.linalg.norm(np.diff(pos, axis=1), axis=2)[cov[:, 1:] & cov[:, :-1]]
    reach = np.median(texel) * (R + 2) * 1.5
    acc, n = np.zeros((len(uv), 3)), np.zeros(len(uv))
    for way in IN:
        t = np.minimum(1.0, np.maximum(way, (R + 0.5) / np.maximum(ln, 1e-6)))
        at, here = np.round(uv + v * t).astype(int), P + (Pmid - P) * t
        for dy in range(-R, R + 1):
            for dx in range(-R, R + 1):
                y, x = np.clip(at[:, 1] + dy, 0, LM - 1), np.clip(at[:, 0] + dx, 0, LM - 1)
                ok = cov[y, x] & ((nrm[y, x] * N).sum(axis=1) > 0.99) & (np.linalg.norm(pos[y, x] - here, axis=1) < reach)
                acc += light[y, x] * ok[:, None]
                n += ok
    return np.where(n[:, None] >= 3, acc / np.maximum(n, 1)[:, None], own)


def bake_lightmap(lm_objs, share=1.0):
    """The lightmap's patches laid out and its light baked (Cycles, the
    same lights as the corners'; `share` of LM_SAMPLES), the bake's grain
    smoothed out."""
    import time

    t0 = time.time()
    # Patches: runs of faces side by side in one plane (a straight stretch
    # of a row's tread, say) laid flat as one, along the run - a patch's
    # edge a seam - each as many texels a foot as all of them fit in, a
    # texel's gap all round, packed in shelves by height. And what is cut up
    # finer than that in one plane (a mark's or a word's triangles) in one too,
    # unless that takes three times what its pieces with their gaps do: each on
    # its own is mostly edge, dark along it.
    pad = 1
    GAP = 2 * pad / 8.0
    flats = []
    for o in lm_objs:
        me = o.data
        lay = me.uv_layers.new(name="lm")
        me.uv_layers.active = lay
        edges_of = {}
        for poly in me.polygons:
            for ek in poly.edge_keys:
                edges_of.setdefault(ek, []).append(poly.index)
        group = None
        runs = []

        def lay_flat(g):
            loops = [li for pi in g["faces"] for li in me.polygons[pi].loop_indices]
            uv = [((me.vertices[me.loops[li].vertex_index].co - g["o"]).dot(g["ax"]), (me.vertices[me.loops[li].vertex_index].co - g["o"]).dot(g["ay"])) for li in loops]
            u0, v0 = min(c[0] for c in uv), min(c[1] for c in uv)
            uv = [(c[0] - u0, c[1] - v0) for c in uv]
            return (lay, loops, uv, max(c[0] for c in uv), max(c[1] for c in uv))

        for poly in me.polygons:
            P_ = [me.vertices[v].co for v in poly.vertices]
            n = poly.normal
            if group is not None:
                last = group["faces"][-1]
                side = any(last in edges_of[ek] for ek in poly.edge_keys)
                if side and n.dot(group["n"]) > 0.9999:
                    pts = group["pts"] + P_
                    us = [(p - group["o"]).dot(group["ax"]) for p in pts]
                    vs = [(p - group["o"]).dot(group["ay"]) for p in pts]
                    w, h = max(us) - min(us), max(vs) - min(vs)
                    if w * h > 0 and (group["area"] + poly.area) / (w * h) > 0.92 and max(w, h) < 48:
                        group["faces"].append(poly.index)
                        group["pts"] = pts
                        group["area"] += poly.area
                        continue
            if group:
                runs.append(group)
            e = max(((P_[(k + 1) % len(P_)] - P_[k]) for k in range(len(P_))), key=lambda v: v.length)
            ax = e.normalized()
            group = {"faces": [poly.index], "pts": list(P_), "area": poly.area, "n": n.copy(), "o": P_[0].copy(), "ax": ax, "ay": n.cross(ax).normalized()}
        if group:
            runs.append(group)
        seen, run_of = set(), {pi: g for g in runs for pi in g["faces"]}
        for g in runs:
            if g["faces"][0] in seen:
                continue
            sheet, ask = [], [g["faces"][0]]
            seen.add(ask[0])
            while ask:
                pi = ask.pop()
                sheet.append(pi)
                for ek in me.polygons[pi].edge_keys:
                    for pj in edges_of[ek]:
                        if pj not in seen and me.polygons[pj].normal.dot(g["n"]) > 0.9999:
                            seen.add(pj)
                            ask.append(pj)
            # (All of each run that has a face in it.)
            own = list({id(run_of[pi]): run_of[pi] for pi in sheet}.values())
            seen.update(pi for r in own for pi in r["faces"])
            apart = [lay_flat(r) for r in own]
            one = lay_flat({**max(own, key=lambda r: r["area"]), "faces": [pi for r in own for pi in r["faces"]]})
            room = [(f[3] + GAP) * (f[4] + GAP) for f in (one, *apart)]
            flats += [one] if len(own) > 1 and max(one[3], one[4]) < 48 and room[0] <= 3 * sum(room[1:]) else apart
    order = sorted(range(len(flats)), key=lambda i: (-min(flats[i][3], flats[i][4]), -max(flats[i][3], flats[i][4])))

    def pack(dens):
        x = y = shelf = 0
        out = {}
        for i in order:
            w, h = flats[i][3], flats[i][4]
            rot = h > w
            pw, ph = (h, w) if rot else (w, h)
            W_, H_ = int(math.ceil(pw * dens)) + 2 * pad, int(math.ceil(ph * dens)) + 2 * pad
            if x + W_ > LM:
                x, y, shelf = 0, y + shelf, 0
            if y + H_ > LM:
                return None
            out[i] = (x, y, rot)
            x += W_
            shelf = max(shelf, H_)
        return out

    lo, hi = 0.1, 64.0
    for _ in range(30):
        mid = (lo + hi) / 2
        (lo, hi) = (mid, hi) if pack(mid) else (lo, mid)
    dens = lo
    at = pack(dens)
    for i, (x, y, rot) in at.items():
        lay, loops, uv, w, h = flats[i]
        for li, (u, v) in zip(loops, uv):
            if rot:
                u, v = v, u
            lay.data[li].uv = ((x + pad + u * dens) / LM, (y + pad + v * dens) / LM)
    print("lightmap", round(dens, 2), "texels a foot,", len(flats), "patches of", sum(len(f[1]) for f in flats) // 4, "faces")
    print("lightmap laid out", round(time.time() - t0, 1), "s")
    img = bpy.data.images.new("light", LM, LM, alpha=False, float_buffer=True)
    for m in {m for o in lm_objs for m in o.data.materials}:
        n = m.node_tree.nodes.new("ShaderNodeTexImage")
        n.image = img
        m.node_tree.nodes.active = n
    scene.cycles.samples = max(4, round(int(os.environ.get("LM_SAMPLES", "128")) * share))
    # (No margin of Blender's: each object's is laid down over what those
    # before it have there, the texels of thin patches a gap away too - the tops
    # of walls went black by it. The smoothing grows the patches itself. And
    # below nothing to start with: a texel still so afterwards, right on a
    # patch's edge, was never lit, and is no part of it.)
    scene.render.bake.margin = 0
    scene.render.bake.target = "IMAGE_TEXTURES"
    img.pixels.foreach_set(np.full(LM * LM * 4, -1.0, dtype=np.float32))
    t0 = time.time()
    with bpy.context.temp_override(selected_objects=lm_objs, selected_editable_objects=lm_objs, active_object=lm_objs[0], object=lm_objs[0]):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="IMAGE_TEXTURES", margin=0, use_clear=False)
    print("lightmap baked", round(time.time() - t0, 1), "s")
    a = np.zeros(LM * LM * 4, dtype=np.float32)
    img.pixels.foreach_get(a)
    light = a.reshape(LM, LM, 4)[::-1, :, :3].copy()
    t0 = time.time()
    guides = lm_guides([o.data for o in lm_objs])
    lit = light.min(axis=2) >= 0
    print("lightmap texels never lit", int((guides[2] & ~lit).sum()), "of", int(guides[2].sum()))
    guides = (guides[0], guides[1], guides[2] & lit)
    light = lm_denoise([o.data for o in lm_objs], guides, light)
    print("lightmap smoothed", round(time.time() - t0, 1), "s")
    return light, guides


def export_bowl(path):
    import struct

    import bmesh
    from mathutils import kdtree  # noqa: F401

    # A probe at each seat: a little card where a fan's chest is, facing the
    # floor - the light he sits in.
    seats = EXPORT_SEATS
    pm = bpy.data.meshes.new("probes")
    pv, pf = [], []
    for x, y, z, fx, fy, kind in seats:
        rx, ry = -fy, fx
        c = (x + fx * 0.25, y + fy * 0.25, z + 1.6)
        q = [
            (c[0] - rx * 0.3, c[1] - ry * 0.3, c[2] - 0.3),
            (c[0] + rx * 0.3, c[1] + ry * 0.3, c[2] - 0.3),
            (c[0] + rx * 0.3, c[1] + ry * 0.3, c[2] + 0.3),
            (c[0] - rx * 0.3, c[1] - ry * 0.3, c[2] + 0.3),
        ]
        q = [Vector((a, -b, cz)) for a, b, cz in q]
        n = (q[1] - q[0]).cross(q[2] - q[0])
        if n.dot(Vector((fx, -fy, 0))) < 0:
            q = list(reversed(q))
        i = len(pv)
        pv += [tuple(v) for v in q]
        pf.append([i, i + 1, i + 2, i + 3])
    pm.from_pydata(pv, [], pf)
    pm.materials.append(mat_diffuse("probe", hexrgb("#2a2a2e")))
    probe = bpy.data.objects.new("probes", pm)
    scene.collection.objects.link(probe)

    # (Not one whose every face is on the near side, in its own mesh: Atlanta's
    # suites.)
    objs = [o for o in scene.objects if o.type == "MESH" and len(o.data.polygons)]
    for o in objs:
        if o is not probe and o.name != "seatm":
            bm = bmesh.new()
            bm.from_mesh(o.data)
            bmesh.ops.remove_doubles(bm, verts=bm.verts, dist=0.002)
            bm.to_mesh(o.data)
            bm.free()
    # (Nor one of slivers only, gone with that: Utah's floor.)
    objs = [o for o in objs if len(o.data.polygons)]
    if FACE_FIX:
        face_the_floor([o for o in objs if o is not probe and o.name != "seatm"], seats)
        # (Nor one whose every face nobody sees.)
        objs = [o for o in objs if len(o.data.polygons)]
    for o in objs:
        # (On each face's corners: where a row's tread meets its riser the
        # two are lit differently.)
        a = o.data.color_attributes.new("light", "FLOAT_COLOR", "CORNER")
        o.data.color_attributes.active_color = a
        try:
            o.data.color_attributes.render_color_index = o.data.color_attributes.active_color_index
        except Exception:
            pass
    was = into_the_open([o for o in objs if o is not probe and o.name != "seatm"]) if FACE_FIX else []
    scene.render.engine = "CYCLES"
    scene.cycles.device = "CPU"
    scene.cycles.samples = int(os.environ.get("BAKE_SAMPLES", "128"))
    # (No one sample worth much: the near side is lit by these alone, each one
    # point with nothing round it to smooth it by - and Cycles' own 10 let a
    # chance look at a colored lamp's pool turn a whole roof panel red.)
    scene.cycles.sample_clamp_indirect = 2.0
    scene.render.bake.target = "VERTEX_COLORS"
    for o in bpy.context.view_layer.objects:
        o.select_set(o.type == "MESH")
    bpy.context.view_layer.objects.active = objs[0]
    print("baking", len(objs), "meshes", len(bpy.context.view_layer.objects.selected), "selected")
    import time

    t0 = time.time()
    with bpy.context.temp_override(selected_objects=objs, selected_editable_objects=objs, active_object=objs[0], object=objs[0]):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="VERTEX_COLORS")
    for me, v, co in was:
        me.vertices[v].co = co
    print("baked", round(time.time() - t0, 1), "s")
    # (The near side, seen from the floor only, keeps its corners' light - off
    # a lightmap of its own that goes no farther than this: a corner by itself
    # lies in under a row or up behind a beam as often as not, and its walls
    # went black by that. With it the walls lit by their corners on either side:
    # one long wall's corner behind a post threw a shade across all of it.)
    # (The cards at the seats have their light: out of the way of it now. They
    # left a row of smudges on Hammel Court's wall, close behind its last bench.)
    probe.hide_render = True
    lm_all = [o for o in objs if o is not probe and o.name.split(".")[0] in LM_MATS | CORNER_MATS] if LM else []
    lm_near = [o for o in lm_all if o.name.endswith(".near") or o.name.split(".")[0] in CORNER_MATS]
    lm_objs = [o for o in lm_all if o not in lm_near]
    lm_light, guides = bake_lightmap(lm_objs) if lm_objs else (None, None)
    near_light, near_guides = bake_lightmap(lm_near, 0.25) if lm_near else (None, None)

    def light_of(o):
        me = o.data
        a = me.color_attributes["light"]
        buf = np.zeros(len(me.loops) * 4, dtype=np.float32)
        a.data.foreach_get("color", buf)
        return buf.reshape(-1, 4)[:, :3]

    def smooth(me, lt):
        # Each corner the mean of the corners at its point on faces turned
        # the same way (the bake's noise out, the creases kept).
        nrm = [None] * len(me.loops)
        at = {}
        for poly in me.polygons:
            n = poly.normal.copy()
            for li in poly.loop_indices:
                nrm[li] = n
                at.setdefault(me.loops[li].vertex_index, []).append(li)
        out = lt.copy()
        for lis in at.values():
            for li in lis:
                same = [lj for lj in lis if nrm[lj].dot(nrm[li]) > 0.9]
                out[li] = lt[same].mean(axis=0)
        return out

    def off_lightmap(me, lt, light, guides):
        # (Its corners' light where the lightmap has their faces.)
        lay = me.uv_layers["lm"].data
        uv = np.array([(lay[i].uv[0], 1 - lay[i].uv[1]) for i in range(len(lt))]) * LM - 0.5
        mid, P_, Pm_, N_ = np.zeros_like(uv), *(np.zeros((len(lt), 3)) for _ in range(3))
        for poly in me.polygons:
            lis = list(poly.loop_indices)
            mid[lis] = uv[lis].mean(axis=0)
            N_[lis] = tuple(poly.normal)
            P_[lis] = [tuple(me.vertices[v].co) for v in poly.vertices]
            Pm_[lis] = P_[lis].mean(axis=0)
        return lm_corners(light, guides, uv, mid, P_, Pm_, N_, lt)

    # Each seat's light: its probe's four corners.
    pl = light_of(probe).reshape(-1, 4, 3).mean(axis=1)
    # The modeled seat's light at each of its corners, over its probe's:
    # the mean of all of the seats' (its corners as to_blender laid them,
    # the other way round), each seat's kept under 2.5 so that no one seat
    # in an odd spot swings it.
    nF = len(SEAT_FACES)
    # (A place on a bleacher's bench has no chair: only the chairs count - all as bright as
    # their probes where there is none, Hammel Court's.)
    chairs = [i for i, st in enumerate(seats) if st[5] not in ("plank", "stood")]
    seat_shade = np.ones((nF, 4))
    if chairs:
        sl = light_of(OBJ["seatm"]).reshape(len(chairs), nF, 4, 3)[:, :, ::-1, :].mean(axis=3)
        seat_shade = np.clip(sl / np.maximum(pl[chairs].mean(axis=1), 1e-6)[:, None, None], 0, 2.5).mean(axis=0)
    print("seat shade", np.round(seat_shade, 2).tolist())

    pos, uvs, lms, lights, mats, opaque, clear = [], [], [], [], [], [], []
    hidden = out_of_sight([o for o in objs if o is not probe and o.name != "seatm"], seats) if FACE_FIX else {}
    near_opaque = near_clear = 0
    for o in sorted(objs, key=lambda o: o.name.endswith(".near")):
        if o is probe or o.name.split(".")[0] not in GAME_MATS:
            continue
        name = o.name.split(".")[0]
        mid = GAME_MATS.index(name)
        me = o.data
        lt = light_of(o)
        if o in lm_objs:
            lt = off_lightmap(me, lt, lm_light, guides)
        elif o in lm_near:
            lt = off_lightmap(me, lt, near_light, near_guides)
        lt = smooth(me, lt)
        uvl = me.uv_layers["uv"].data if "uv" in me.uv_layers else None
        lml = me.uv_layers["lm"].data if o in lm_objs else None
        out = clear if name in SEE_THROUGH else opaque
        index = {}
        gone = hidden.get(o.name, ())
        for poly, cut in zip(me.polygons, cut_up(me)):
            if poly.index in gone:
                continue
            ids = []
            for li in poly.loop_indices:
                vi = me.loops[li].vertex_index
                uv = tuple(round(c, 5) for c in uvl[li].uv) if uvl else (0.0, 0.0)
                # (None on the lightmap: past its far corner.)
                luv = tuple(round(c, 6) for c in lml[li].uv) if lml else (2.0, 2.0)
                c = tuple(float(v) for v in lt[li])
                k = (vi, uv, luv, tuple(round(v, 4) for v in c))
                if k not in index:
                    index[k] = len(pos)
                    co = me.vertices[vi].co
                    pos.append((co.x, -co.y, co.z))
                    # (Blender's v runs up the picture; the game's down it.)
                    uvs.append((uv[0], 1 - uv[1]))
                    lms.append((luv[0], 1 - luv[1]) if lml else luv)
                    lights.append(c)
                    mats.append(mid)
                ids.append(index[k])
            # Wound as the game sees it (y turned back round).
            # (None that comes out flat in the file's steps.)
            at = [(me.vertices[v].co * FINE).to_tuple(0) for v in poly.vertices]
            shown = [t for t in cut if (Vector(at[t[1]]) - Vector(at[t[0]])).cross(Vector(at[t[2]]) - Vector(at[t[0]])).length > 0.5]
            for a, b, c in shown:
                out += [ids[a], ids[c], ids[b]]
            if o.name.endswith(".near"):
                if out is clear:
                    near_clear += 3 * len(shown)
                else:
                    near_opaque += 3 * len(shown)
    L_ALL = np.array(lights + [tuple(c) for c in pl], dtype=np.float64)
    lmax = float(os.environ.get("LMAX") or np.percentile(L_ALL.max(axis=1), 99.5) * 1.1) or 1.0
    enc = lambda c: [int(round(255 * math.sqrt(min(1.0, max(0.0, v / lmax))))) for v in c]
    nv = len(pos)
    wide = nv > 65535
    # (16 steps a foot, or a small hall's own, finer: FINE.)
    POS = float(FINE)
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIIIfffI", b"BOWL", 2, nv, len(opaque), len(clear), len(seats), 1 / POS, 1 / 65535, lmax, 4 if wide else 2))
        # Where things are, for what the game lays on it (see bowlGl.ts
        # ANCHORS - in the same order).
        # (OCTAGON: the game's floor round at its corners inside the cut
        # across them - a circle that just touches it.)
        anchors = [X0, X1, Y0, Y1, RC * 1.71 if OCTAGON else RC, DB, *RIBBONS[0], *RIBBONS[1], ZU, UZ[-1], DTOP, ROOF_ANCHOR or ZROOF, BANNER_TOP - 10 if SHELL else CZ, RIBBON_ROUND, OVAL["side"] if OVAL else 0.0, BANNERS_BACK, BANNERS_END, BANNERS_LONG if BANNERS_END else 0.0, BANNERS_END_Z, BANNERS_NEXT, BANNERS_ROUND, BANNERS_Z, 1.0 if BANNERS_NEAR else 0.0, BANNERS_NEXT_Z, BANNERS_FAR, BANNERS_ASIDE]
        f.write(struct.pack("<I", len(anchors)) + struct.pack(f"<{len(anchors)}f", *anchors))
        # The near side's share, written last of each: of the opaque
        # indices, the see-through, the seats.
        f.write(struct.pack("<4I", 3, near_opaque, near_clear, NEAR_SEATS))
        f.write(np.array(pos, dtype=np.float64).__mul__(POS).round().astype("<i2").tobytes())
        if (nv * 6) % 4:
            f.write(b"\0\0")
        f.write((np.clip(np.array(uvs), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write(np.array([enc(c) + [m] for c, m in zip(lights, mats)], dtype=np.uint8).tobytes())
        if True:
            # (65535: on no patch of it.)
            f.write(np.where(np.array(lms) > 1.5, 65535, np.minimum((np.clip(np.array(lms), 0, 1) * 65535).round(), 65534)).astype("<u2").tobytes())
        idx = np.array(opaque + clear, dtype="<u4" if wide else "<u2")
        f.write(idx.tobytes())
        if idx.nbytes % 4:
            f.write(b"\0\0")
        sp = []
        for x, y, z, fx, fy, kind in seats:
            sp.append((round(x * POS), round(y * POS), round(z * POS), round(math.atan2(fy, fx) / math.pi * 32767)))
        f.write(np.array(sp, dtype="<i2").tobytes())
        f.write(np.array([enc(c) + [KINDS[st[5]]] for c, st in zip(pl, seats)], dtype=np.uint8).tobytes())
        if True:
            # The seat: its corners (f32 each, feet), their light over the
            # probe's (u8, 255 for twice it) padded to 4, its triangles.
            sp_ = np.array([c for pts in SEAT_FACES for c in pts], dtype="<f4")
            si = [k for j in range(nF) for k in (4 * j, 4 * j + 1, 4 * j + 2, 4 * j, 4 * j + 2, 4 * j + 3)]
            f.write(struct.pack("<II", len(sp_), len(si)))
            f.write(sp_.tobytes())
            sh = np.clip(np.round(seat_shade.ravel() / 2 * 255), 0, 255).astype(np.uint8)
            f.write(sh.tobytes() + b"\0" * ((4 - len(sh) % 4) % 4))
            f.write(np.array(si, dtype="<u2").tobytes() + b"\0" * (2 * (len(si) % 2)))
    if lm_objs:
        light_path = path[: -len(".bin")] + "-light.png"
        png(light_path, np.clip(np.round(255 * np.sqrt(np.clip(lm_light / lmax, 0, 1))), 0, 255).astype(np.uint8))
        print("wrote", light_path, os.path.getsize(light_path), "bytes")
        # (What the game loads: the same as a WebP, a ninth the size - off
        # by a level or so of the 255, no more than that on the whole.)
        webp_path = light_path[: -len(".png")] + ".webp"
        img = bpy.data.images.load(light_path)
        img.colorspace_settings.name = "Non-Color"
        sc = bpy.context.scene
        st = sc.render.image_settings
        st.file_format, st.color_mode, st.quality = "WEBP", "RGB", 90
        vs = sc.view_settings
        vs.view_transform, vs.look, vs.exposure, vs.gamma = "Standard", "None", 0.0, 1.0
        img.save_render(webp_path, scene=sc)
        print("wrote", webp_path, os.path.getsize(webp_path), "bytes")
    print("wrote", path, "verts", nv, "tris", (len(opaque) + len(clear)) // 3, "seats", len(seats), "lmax", round(lmax, 3), "bytes", os.path.getsize(path))


# The look of the pictures (AgX, its contrast) for the game to draw with:
# a 33 x 33 x 33 table of what each color comes out as, its colors in
# stops - from 2^-12.47 (black) to 2^4.03 - blue across in 33 blocks, red
# along each block, green down.
TONE_N = 33
TONE_LO, TONE_HI = -12.47393, 4.026069


def export_tone(path):
    n = TONE_N
    t = np.linspace(0, 1, n)
    v = 2.0 ** (TONE_LO + t * (TONE_HI - TONE_LO))
    v[0] = 0.0
    img = bpy.data.images.new("tone", n * n, n, alpha=False, float_buffer=True)
    px = np.zeros((n, n * n, 4), dtype=np.float32)
    for b in range(n):
        for g in range(n):
            px[g, b * n : (b + 1) * n, 0] = v
            px[g, b * n : (b + 1) * n, 1] = v[g]
            px[g, b * n : (b + 1) * n, 2] = v[b]
    px[..., 3] = 1
    # (Blender's rows run up the picture.)
    img.pixels.foreach_set(px[::-1].ravel())
    scene.view_settings.exposure = 0.0
    scene.render.image_settings.file_format = "PNG"
    scene.render.image_settings.color_mode = "RGB"
    scene.render.image_settings.color_depth = "8"
    img.save_render(path, scene=scene)
    print("wrote", path)


if EXPORT:
    export_tone(os.path.join(os.path.dirname(EXPORT), "bowl-tone.png"))
    export_bowl(EXPORT)
    sys.exit(0)

bpy.ops.wm.save_as_mainfile(filepath=os.path.join(OUT, "bowl.blend"))


CLIP = {"arena": 40.0}


def game_camera(c, name):
    cd = bpy.data.cameras.new("cam")
    ob = bpy.data.objects.new("cam", cd)
    scene.collection.objects.link(ob)
    W, H = c["viewW"], c["viewH"]
    cd.sensor_fit = "HORIZONTAL"
    cd.sensor_width = 36
    cd.lens = c["f"] / W * 36
    cd.shift_x = -(c["cx"] - W / 2) / W
    cd.shift_y = (c["cy"] - H / 2) / W
    # (A camera stood out in the stands where the game has none - its
    # cameras look at the far side - sees past the rows round it.)
    cd.clip_start = CLIP.get(name, 0.5)
    cd.clip_end = 5000
    m = lambda v: Vector((v["x"], -v["y"], v["z"]))
    R = Matrix((m(c["right"]), m(c["up"]), -m(c["fwd"]))).transposed()
    ob.matrix_world = Matrix.Translation(m(c["pos"])) @ R.to_4x4()
    scene.camera = ob
    scene.render.resolution_x = int(W * SCALE)
    scene.render.resolution_y = int(H * SCALE)
    scene.render.resolution_percentage = 100
    return ob


for name in CAMS:
    c = INFO["cams"][name]
    ob = game_camera(c, name)
    aim_fans((c["pos"]["x"], c["pos"]["y"]))
    scene.render.filepath = os.path.join(OUT, f"bowl-{name}.png")
    bpy.ops.render.render(write_still=True)
    print("rendered", name)
