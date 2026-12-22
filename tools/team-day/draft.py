# A TOOL, not part of the game: draft night's room (see
# src/ui/views/LiveGame/court3d/draftStage.ts for the scene, draftHall.ts
# for how the game dresses it): an arena's floor given over to the draft, as
# the photos of 2019's and 2022's have it - the stage at the far end under
# its steel arch, light boxes up in the underside of it, the board of the
# round's picks under that, the LED wall under the board, a tall panel
# angled in either side; the podium before its pale panel, steps down the
# middle of the stage's front, a line of light along every edge; the green
# room's round tables in charcoal cloths down the floor, a gold ball on a
# clear block on each, black folding chairs round them; black drapes washed
# in the team's color behind it all, a big screen in either corner; the
# trusses and their lamps over it; and the stands round the other three
# sides, dark, full of people.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the stage's own white light, and what the team's
# colored lights and LEDs throw (the "cove"), so the room takes the color
# of whoever is picking when the game draws it.
#
#   x along the stage, the game's y from the stage's back (-10) out to the
#   room (62), z up from the floor - the court's own feet (see draftStage.ts
#   STAGE, STEPS, PODIUM, TABLES, seatsAt: the same numbers).
#
#   python runbpy.py tools/team-day/draft.py -- <out dir>
#     PREVIEW=wide,stage,podium,tables,aisle: Cycles pictures of it
#     EXPORT=public/img/team-day/draft.bin: the game's room (see roomkit)
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)
import roomkit  # noqa: E402

rng = random.Random(26)

# (See draftHall.ts HALL_STYLE for their colors in the game.)
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("carpet", "#2c2d33", 0.95, None),
    ("deck", "#25262c", 0.35, None),
    ("fascia", "#14151a", 0.6, None),
    ("step", "#2e2f36", 0.5, None),
    ("strip", "#ffffff", 0.5, ("#8fd0ff", 6.0)),
    ("drape", "#1b1b20", 0.95, None),
    ("wood", "#5b3a26", 0.6, None),
    ("woodDark", "#2c1b12", 0.7, None),
    ("steel", "#a9adb5", 0.35, None),
    ("steelDark", "#4a4d54", 0.4, None),
    ("archUnder", "#1d1e23", 0.7, None),
    ("lightBox", "#ffffff", 0.5, ("#fff3df", 7.0)),
    ("screen", "#050609", 0.4, ("#5aa7d8", 1.2)),
    ("board", "#050609", 0.4, ("#e8ebf0", 1.2)),
    ("dots", "#050609", 0.4, ("#5aa7d8", 0.8)),
    ("screenFrame", "#17181c", 0.4, None),
    ("stone", "#d9dbdf", 0.7, None),
    ("podium", "#2a2320", 0.4, None),
    ("podiumFront", "#2a2320", 0.4, None),
    ("mic", "#101114", 0.4, None),
    ("cloth", "#43444d", 0.9, None),
    ("ball", "#c9932b", 0.3, None),
    ("block", "#c4d3da", 0.1, None),
    ("bottle", "#cfe2ec", 0.15, None),
    ("bottleCap", "#f1f1ee", 0.5, None),
    ("chairPad", "#2c2e36", 0.8, None),
    ("chairFrame", "#33353c", 0.35, None),
    ("truss", "#6b6f77", 0.4, None),
    ("can", "#17181c", 0.4, None),
    ("lens", "#ffffff", 0.5, ("#fff4e2", 14.0)),
    ("rail", "#111217", 0.6, None),
    ("ribbon", "#050609", 0.4, ("#5aa7d8", 0.8)),
    ("tier", "#1c1d24", 0.95, None),
    ("crowd", "#23242c", 0.95, None),
    ("ceiling", "#0c0c10", 0.95, None),
    ("wallDark", "#15161b", 0.95, None),
]
set_materials(MATS)

# ---- the scene's own measures (see draftStage.ts) ---------------------------
STAGE = dict(x0=28.0, x1=66.0, y0=-10.0, y1=0.0, z=3.5)
STEPS = dict(x0=44.5, x1=49.5, y1=4.8, n=4)
POD = dict(x=36.0, y=-4.6, w=3.2, d=2.0, h=4.1)
TABLE_R, TABLE_H, SEAT_R = 2.5, 2.5, 3.3
COLS = [4, 13, 22, 31, 40, 54, 63, 72, 81, 90]
ROWS = [12, 20, 28, 36, 44]
SEATS = [-150, -90, -30, 30, 150]
# (The six tables on the aisle a pick's family can be at: theirs.)
AISLE = {40: [50, 100, 150, -160], 54: [130, 80, 30, -20]}
CX = 47.0
DECK = (CX - 35, CX + 35)
WALL = (STAGE["x0"] - 6, STAGE["x1"] + 6, STAGE["z"], STAGE["z"] + 21)
BOARD = (28.5, 65.5, 25.6, 35.6)
ARCH = dict(zc=-0.5, r=43.5, band=2.2, half=34.6, y0=-3.5, y1=-10.6)
SIDE_Z = ARCH["zc"] + math.sqrt(ARCH["r"] ** 2 - ARCH["half"] ** 2)
# The hall: the floor's edges, how high its roof.
X0, X1, Y0, Y1, TOP = -17.0, 111.0, -13.5, 61.0, 60.0

SPOTS = []
SPOT_KINDS = ["chair"]


# ---- the pictures (see draftHall.ts, which paints each into its place) ------
def at_px(kind, index, x, y, w, h):
    r = {"kind": kind, "index": index, "x": x, "y": y, "w": w, "h": h}
    roomkit.SLOTS.append(r)
    return r


# (What changes once his name is read - the board, the side panels - side by
# side at the top: put over in one piece.)
P_BOARD = at_px("screen", 0, 0, 0, 1184, 320)
P_SIDE = at_px("screen", 1, 1186, 0, 208, 362)
P_WALL = at_px("screen", 2, 1396, 0, 652, 274)
P_BIG = at_px("screen", 3, 0, 440, 512, 288)
P_DOTS = at_px("mural", 0, 1396, 278, 152, 430)
P_STONE = at_px("backdrop", 0, 1552, 278, 90, 430)
P_POD = at_px("plate", 0, 1646, 278, 160, 205)
P_BALL = at_px("plate", 1, 1810, 278, 128, 64)
P_FASCIA = at_px("skirt", 0, 0, 324, 1184, 56)
P_RIBBON = at_px("banner", 0, 0, 384, 1184, 44)
P_CROWD = [at_px("sheet", i, 0, 740 + 50 * i, 2048, 48) for i in range(5)]


def V(x, gy, z):
    return Vector(P(x, gy, z))


def gquad(pts, mat, normal):
    """A face of points of the game's; `normal` the game's too."""
    return face([P(*p) for p in pts], mat, normal=(normal[0], -normal[1], normal[2]))


def shown(c, n, w, h, mat, r):
    """A picture w x h stood up about c facing n (the game's)."""
    return panel(P(*c), (n[0], -n[1], n[2]), (0, 0, 1), w, h, mat, r)


def gbox(x0, x1, y0, y1, z0, z1, mat, **kw):
    return box(P((x0 + x1) / 2, (y0 + y1) / 2, (z0 + z1) / 2), (x1 - x0, y1 - y0, z1 - z0), mat, **kw)


# ---- the floor, the roof ------------------------------------------------------
gquad([(X0, Y0, 0), (X1, Y0, 0), (X1, Y1, 0), (X0, Y1, 0)], "carpet", (0, 0, 1))
gquad([(X0 - 40, Y0, TOP), (X1 + 40, Y0, TOP), (X1 + 40, Y1 + 46, TOP), (X0 - 40, Y1 + 46, TOP)], "ceiling", (0, 0, -1))

# ---- the drapes behind it all, in pleats -------------------------------------
n_pl = 88
for i in range(n_pl):
    a = X0 - 6 + (X1 - X0 + 12) * i / n_pl
    b = X0 - 6 + (X1 - X0 + 12) * (i + 1) / n_pl
    m = (a + b) / 2
    gquad([(a, Y0, 0), (m, Y0 + 0.5, 0), (m, Y0 + 0.5, TOP), (a, Y0, TOP)], "drape", (-0.3, 1, 0))
    gquad([(m, Y0 + 0.5, 0), (b, Y0, 0), (b, Y0, TOP), (m, Y0 + 0.5, TOP)], "drape", (0.3, 1, 0))

# ---- the stage ----------------------------------------------------------------
SZ = STAGE["z"]
gbox(DECK[0], DECK[1], STAGE["y0"] - 0.6, STAGE["y1"], 0, SZ, "fascia", mats={"top": "deck", "side": "fascia", "bottom": "fascia"})
# Its front, either side of the steps, and the line of light along its lip.
for x0, x1 in ((DECK[0], STEPS["x0"]), (STEPS["x1"], DECK[1])):
    f = gquad([(x0, 0.03, 0.05), (x1, 0.03, 0.05), (x1, 0.03, SZ - 0.32), (x0, 0.03, SZ - 0.32)], "fascia", (0, 1, 0))
    f.material_index = MAT_ID["podiumFront"]
    picture(f, P_FASCIA, lambda co: ((co[0] - DECK[0]) / (DECK[1] - DECK[0]), (SZ - 0.32 - co[2]) / (SZ - 0.37)))
    gbox(x0, x1, 0.0, 0.1, SZ - 0.26, SZ - 0.06, "strip")
for x in DECK:
    s = -1 if x < CX else 1
    gbox(min(x, x + s * 0.1), max(x, x + s * 0.1), STAGE["y0"], 0, SZ - 0.26, SZ - 0.06, "strip")
# The steps, a line of light under the edge of each.
tread = (STEPS["y1"] - STAGE["y1"]) / STEPS["n"]
rise = SZ / STEPS["n"]
for i in range(STEPS["n"]):
    y0 = STAGE["y1"] + i * tread
    z1 = SZ - i * rise - (0 if i else 0.0)
    if i == 0:
        z1 = SZ - 0.02
    gbox(STEPS["x0"], STEPS["x1"], y0, y0 + tread, 0, z1, "step")
    gbox(STEPS["x0"] + 0.05, STEPS["x1"] - 0.05, y0 + tread - 0.02, y0 + tread + 0.05, z1 - 0.2, z1 - 0.08, "strip")
for x in (STEPS["x0"] - 0.12, STEPS["x1"] + 0.12):
    gbox(x - 0.12, x + 0.12, 0.05, STEPS["y1"], 0, 0.35, "fascia")

# ---- the wall behind it -------------------------------------------------------
WY = STAGE["y0"] - 0.1
# Dark wood slats from panel to panel, behind the screens.
gquad([(CX - 31, WY - 0.75, SZ), (CX + 31, WY - 0.75, SZ), (CX + 31, WY - 0.75, 37), (CX - 31, WY - 0.75, 37)], "woodDark", (0, 1, 0))
n_sl = 78
for i in range(n_sl):
    x = CX - 30.6 + 61.2 * (i + 0.5) / n_sl
    # (None where the screens hide them.)
    top = 37.0
    if WALL[0] + 0.3 < x < WALL[1] - 0.3:
        lo = WALL[3] + 0.1
        if BOARD[0] + 0.3 < x < BOARD[1] - 0.3:
            gbox(x - 0.2, x + 0.2, WY - 0.7, WY - 0.2, BOARD[3] - 0.2, top, "wood")
            hi = BOARD[2] + 0.2
            gbox(x - 0.2, x + 0.2, WY - 0.7, WY - 0.2, lo - 0.3, hi, "wood")
            continue
        gbox(x - 0.2, x + 0.2, WY - 0.7, WY - 0.2, lo - 0.3, top, "wood")
    else:
        gbox(x - 0.2, x + 0.2, WY - 0.7, WY - 0.2, SZ, top, "wood")
# The LED wall, in its frame.
gbox(WALL[0] - 0.35, WALL[1] + 0.35, WY - 0.5, WY + 0.05, WALL[2], WALL[3] + 0.35, "screenFrame")
shown(((WALL[0] + WALL[1]) / 2, WY + 0.09, (WALL[2] + WALL[3]) / 2), (0, 1, 0), WALL[1] - WALL[0], WALL[3] - WALL[2], "screen", P_WALL)
# The board over it, stood out from the wall in a deep steel frame.
bx, bz = (BOARD[0] + BOARD[1]) / 2, (BOARD[2] + BOARD[3]) / 2
bw, bh = BOARD[1] - BOARD[0], BOARD[3] - BOARD[2]
gbox(BOARD[0] - 0.1, BOARD[1] + 0.1, WY - 0.3, WY + 0.55, BOARD[2] - 0.1, BOARD[3] + 0.1, "steelDark")
shown((bx, WY + 0.6, bz), (0, 1, 0), bw, bh, "board", P_BOARD)
for z0, z1 in ((BOARD[2] - 0.55, BOARD[2] - 0.02), (BOARD[3] + 0.02, BOARD[3] + 0.55)):
    gbox(BOARD[0] - 0.55, BOARD[1] + 0.55, WY - 0.3, WY + 0.95, z0, z1, "steel")
for x0, x1 in ((BOARD[0] - 0.55, BOARD[0] - 0.02), (BOARD[1] + 0.02, BOARD[1] + 0.55)):
    gbox(x0, x1, WY - 0.3, WY + 0.95, BOARD[2] - 0.02, BOARD[3] + 0.02, "steel")
gbox(BOARD[0], BOARD[1], WY + 0.5, WY + 0.7, BOARD[2] - 0.8, BOARD[2] - 0.62, "strip")

# The panels either side, angled in at the room under the ends of the arch.
for a, b in (((CX - 34, -1.6), (CX - 24, -9.8)), ((CX + 24, -9.8), (CX + 34, -1.6))):
    ax, ay, bx_, by = *a, *b
    L = math.hypot(bx_ - ax, by - ay)
    n = ((ay - by) / L, (bx_ - ax) / L, 0)
    mx, my, mz = (ax + bx_) / 2, (ay + by) / 2, (SZ + SIDE_Z) / 2
    h = SIDE_Z - SZ
    R_ = Matrix((Vector(((bx_ - ax) / L, -(by - ay) / L, 0)), Vector((n[0], -n[1], 0)), Vector((0, 0, 1)))).transposed()
    if R_.determinant() < 0:
        R_ = Matrix((Vector((-(bx_ - ax) / L, (by - ay) / L, 0)), Vector((n[0], -n[1], 0)), Vector((0, 0, 1)))).transposed()
    c = V(mx, my, mz)
    N = Vector((n[0], -n[1], 0))
    box(tuple(c - N * 0.4), (L + 0.5, 0.75, h), "screenFrame", rot=R_)
    shown((mx + n[0] * 0.03, my + n[1] * 0.03, mz), n, L - 0.3, h - 0.3, "screen", P_SIDE)
    for s in (-1, 1):
        d = Vector(((bx_ - ax) / L, -(by - ay) / L, 0)) * (s * (L / 2 + 0.1))
        box(tuple(c + d + N * 0.12), (0.22, 0.3, h), "steel", rot=R_)
    box(tuple(c + Vector((0, 0, -h / 2 + 0.12)) + N * 0.2), (L, 0.12, 0.16), "strip", rot=R_)

# ---- the arch -----------------------------------------------------------------
ENDS = math.asin(ARCH["half"] / ARCH["r"])


def arch(a, r, y):
    return (CX + r * math.sin(a), y, ARCH["zc"] + r * math.cos(a))


N_ARC = 56
R0, R1 = ARCH["r"] - ARCH["band"], ARCH["r"]
lit = {1, 2, 5, 6}
for i in range(N_ARC):
    a0, a1 = -ENDS + 2 * ENDS * i / N_ARC, -ENDS + 2 * ENDS * (i + 1) / N_ARC
    am = (a0 + a1) / 2
    nx, nz = math.sin(am), math.cos(am)
    yf, yb = ARCH["y0"], ARCH["y1"]
    # Its face in three: a bright lip, the band set back, a lip under it, a
    # line of light between.
    for r0, r1, y, m in ((R1 - 0.35, R1, yf, "steel"), (R0 + 0.5, R1 - 0.35, yf - 0.25, "steelDark"), (R0 + 0.32, R0 + 0.5, yf - 0.1, "strip"), (R0, R0 + 0.32, yf, "steel")):
        gquad([arch(a0, r0, y), arch(a1, r0, y), arch(a1, r1, y), arch(a0, r1, y)], m, (0, 1, 0))
    gquad([arch(a0, R1 - 0.35, yf), arch(a1, R1 - 0.35, yf), arch(a1, R1 - 0.35, yf - 0.25), arch(a0, R1 - 0.35, yf - 0.25)], "steel", (-nx, 0, -nz))
    gquad([arch(a0, R0 + 0.32, yf), arch(a1, R0 + 0.32, yf), arch(a1, R0 + 0.32, yf - 0.25), arch(a0, R0 + 0.32, yf - 0.25)], "steel", (nx, 0, nz))
    gquad([arch(a0, R1, yf), arch(a1, R1, yf), arch(a1, R1, yb), arch(a0, R1, yb)], "steelDark", (nx, 0, nz))
    # Its underside: eight bays between ribs, a grid of lit panes set up
    # into four of them.
    gquad([arch(a0, R0, yf), arch(a1, R0, yf), arch(a1, R0, yb), arch(a0, R0, yb)], "archUnder", (-nx, 0, -nz))
    if i % 7 == 0:
        c = arch(a0, R0 - 0.2, (yf + yb) / 2)
        box(P(*c), (0.35, yf - yb, 0.5), "steelDark", rot=Matrix.Rotation(a0, 3, "Y"))
    if i // 7 in lit and i % 7 in (1, 2, 3, 4, 5):
        for k in range(4):
            y1_ = yf - 0.9 - k * 1.4
            y0_ = y1_ - 1.15
            g = 0.0016
            gquad([arch(a0 + g, R0 - 0.06, y1_), arch(a1 - g, R0 - 0.06, y1_), arch(a1 - g, R0 - 0.06, y0_), arch(a0 + g, R0 - 0.06, y0_)], "lightBox", (-nx, 0, -nz))

# ---- the podium ---------------------------------------------------------------
# Its backdrop: a pale stone panel, a panel of dots of the team's light
# either side, on a low plinth.
BG_Y = POD["y"] - POD["d"] / 2 - 2.4
BG_W, BG_SIDE, BG_H = 2.7, 4.6, 13.0
gbox(POD["x"] - BG_W / 2 - BG_SIDE - 0.2, POD["x"] + BG_W / 2 + BG_SIDE + 0.2, BG_Y - 1.0, BG_Y - 0.32, SZ, SZ + BG_H + 0.2, "screenFrame")
gbox(POD["x"] - BG_W / 2, POD["x"] + BG_W / 2, BG_Y - 0.4, BG_Y - 0.02, SZ, SZ + BG_H + 0.5, "stone")
shown((POD["x"], BG_Y, SZ + BG_H / 2), (0, 1, 0), BG_W, BG_H, "podiumFront", P_STONE)
for s in (-1, 1):
    shown((POD["x"] + s * (BG_W + BG_SIDE) / 2, BG_Y - 0.28, SZ + BG_H / 2), (0, 1, 0), BG_SIDE, BG_H, "dots", P_DOTS)
    gbox(POD["x"] + s * (BG_W / 2 + 0.02) - 0.03, POD["x"] + s * (BG_W / 2 + 0.02) + 0.03, BG_Y - 0.26, BG_Y - 0.1, SZ, SZ + BG_H, "strip")
# The lectern: its body in at the foot, two bands of steel round its top,
# the desk of it sloped to whoever reads.
px, py, pw, pd, ph = POD["x"], POD["y"], POD["w"], POD["d"], POD["h"]
z0, z1 = SZ + 0.12, SZ + ph - 0.5
wb, wt, db, dt = pw * 0.8, pw, pd * 0.72, pd
gbox(px - wb / 2 - 0.12, px + wb / 2 + 0.12, py - db / 2 - 0.1, py + db / 2 + 0.1, SZ, z0, "steelDark")


def rim(z, w, d):
    return [(px - w / 2, py - d / 2, z), (px + w / 2, py - d / 2, z), (px + w / 2, py + d / 2, z), (px - w / 2, py + d / 2, z)]


lo, hi = rim(z0, wb, db), rim(z1, wt, dt)
for k, nn in ((0, (0, -1, 0)), (1, (1, 0, 0)), (2, (0, 1, 0)), (3, (-1, 0, 0))):
    q = [lo[k], lo[(k + 1) % 4], hi[(k + 1) % 4], hi[k]]
    f = gquad(q, "podiumFront" if k == 2 else "podium", nn)
    if k == 2:
        picture(f, P_POD, lambda co: ((co[0] - (px - wt / 2)) / wt, (z1 - co[2]) / (z1 - z0)))
for z, h in ((z1, 0.14), (z1 + 0.24, 0.14)):
    gbox(px - wt / 2 - 0.05, px + wt / 2 + 0.05, py - dt / 2 - 0.05, py + dt / 2 + 0.05, z, z + h, "steel")
gbox(px - wt / 2 + 0.03, px + wt / 2 - 0.03, py - dt / 2 + 0.03, py + dt / 2 - 0.03, z1 + 0.14, z1 + 0.24, "podium")
gbox(px - wt / 2, px + wt / 2, py - dt / 2, py + dt / 2, z1 + 0.38, z1 + 0.48, "podium", bevel=0.03, segments=1)
for s in (-1, 1):
    m0 = V(px + s * 0.3, py + 0.5, z1 + 0.48)
    m1 = m0 + Vector((-s * 0.05, 0.25, 0.3))
    m2 = m0 + Vector((-s * 0.12, 0.62, 0.4))
    tube([tuple(m0), tuple(m1), tuple(m2)], 0.025, "mic", n=5)
    cylinder(tuple(m2 + (m2 - m1).normalized() * 0.12), 0.06, 0.28, "mic", n=8, axis=tuple(m2 - m1))


# ---- the green room -----------------------------------------------------------
def ball(c, r, nu=12, nv=8):
    C = Vector(c)
    tip = Matrix.Rotation(0.5, 3, "X") @ Matrix.Rotation(0.4, 3, "Y")

    def pt(i, j):
        th, ph_ = 2 * math.pi * i / nu, math.pi * j / nv
        return Vector((math.sin(ph_) * math.cos(th), math.sin(ph_) * math.sin(th), math.cos(ph_)))

    for j in range(nv):
        for i in range(nu):
            ij = [(i, j), (i + 1, j), (i + 1, j + 1), (i, j + 1)]
            if j == 0:
                ij = [(i, 0), (i + 1, 1), (i, 1)]
            elif j == nv - 1:
                ij = [(i, j), (i + 1, j), (i, j + 1)]
            pts = [tuple(C + tip @ pt(*q) * r) for q in ij]
            uvs = []
            for a, b in ij:
                s, t = a / nu, b / nv
                uvs.append(((P_BALL["x"] + 1 + s * (P_BALL["w"] - 2)) / ATLAS[0], 1 - (P_BALL["y"] + 1 + t * (P_BALL["h"] - 2)) / ATLAS[1]))
            mid = sum((Vector(p) for p in pts), Vector()) / len(pts)
            face(pts, "ball", normal=tuple(mid - C), uvs=uvs).smooth = True


# Its cloth hangs from the rim to the floor in soft folds, eleven or so
# round it, no two the same: over the edge smooth, and out into them by the
# floor (CLOTH_N points round, four to a fold - turned from one to the next,
# not a ring of flats).
CLOTH_N, FOLDS = 44, 11
BLOCK_H = 0.38


def table(x, gy, k):
    C = V(x, gy, 0)
    n = CLOTH_N
    turn = rng.uniform(0, math.pi)
    deep = [rng.uniform(0.7, 1.25) for _ in range(FOLDS)]
    slip = [rng.uniform(-0.35, 0.35) for _ in range(FOLDS)]

    def ring(r, z, fold):
        out = []
        for i in range(n):
            a = 2 * math.pi * i / n
            f = i * FOLDS // n
            w = math.cos(a * FOLDS + slip[f] * fold) * deep[f]
            rr = r + fold * 0.19 * w
            out.append(tuple(C + Vector((math.cos(a + turn) * rr, math.sin(a + turn) * rr, z))))
        return out

    rings = [ring(TABLE_R, TABLE_H, 0), ring(TABLE_R + 0.05, TABLE_H - 0.16, 0.25), ring(TABLE_R + 0.12, 0.02, 1)]
    for A, B in zip(rings, rings[1:]):
        for i in range(n):
            j = (i + 1) % n
            a = turn + 2 * math.pi * (i + 0.5) / n
            face([B[i], B[j], A[j], A[i]], "cloth", normal=(math.cos(a), math.sin(a), 0.1)).smooth = True
    face(rings[0], "cloth", normal=(0, 0, 1))
    box(tuple(C + Vector((0, 0, TABLE_H + BLOCK_H / 2))), (0.8, 0.8, BLOCK_H), "block", rot=Matrix.Rotation(rng.uniform(0, 1.5), 3, "Z"))
    ball(tuple(C + Vector((0, 0, TABLE_H + BLOCK_H + 0.37))), 0.38)
    for a, r in ((rng.uniform(0, 6.28), 1.5), (rng.uniform(0, 6.28), 1.7)):
        b = C + Vector((math.cos(a) * r, math.sin(a) * r, TABLE_H))
        cylinder(tuple(b + Vector((0, 0, 0.27))), 0.1, 0.54, "bottle", n=7)
        cylinder(tuple(b + Vector((0, 0, 0.6))), 0.055, 0.12, "bottleCap", n=6)


def fold_chair(x, gy, yaw):
    """A black padded folding chair, turned `yaw` (the game's)."""
    C = V(x, gy, 0)
    R_ = Matrix.Rotation(-yaw, 3, "Z")
    L = lambda a, b, z: tuple(C + R_ @ Vector((a, b, z)))
    for b in (-0.68, 0.68):
        beam(L(-0.86, b, 0.0), L(0.62, b * 0.96, 1.42), 0.075, "chairFrame")
        beam(L(0.72, b, 0.0), L(-0.78, b * 0.96, 2.95), 0.075, "chairFrame")
    box(L(0.03, 0, 1.44), (1.32, 1.3, 0.16), "chairPad", rot=R_)
    tilt = R_ @ Matrix.Rotation(-math.radians(12), 3, "Y")
    box(L(-0.72, 0, 2.6), (0.13, 1.34, 0.86), "chairPad", rot=tilt)
    SPOTS.append({"x": C.x, "y": C.y, "z": 1.5, "angle": -yaw, "kind": "chair"})


k = 0
for gy in ROWS:
    for x in COLS:
        table(x, gy, k)
        k += 1
        for deg in AISLE[x] if x in AISLE and gy <= 28 else SEATS:
            a = math.radians(deg)
            fold_chair(x + math.cos(a) * SEAT_R, gy + math.sin(a) * SEAT_R, a + math.pi)

# ---- the stands -----------------------------------------------------------------
# Three sides of them: a wall round the floor with a ribbon of light on it,
# then row over row of people sat in the dark. Each row is one long picture
# of them (fronts, and - the near side's, seen from over them - backs).
RIB_FT = 1184 / 12.0
CROWD_FT = 2048 / 12.0


def along(a, b, n, z0, z1, mat, r, feet, off=0.0):
    """A strip from a to b (x, y), facing n, its picture so many feet long,
    begun `off` feet along it - cut where it runs out, and begun again."""
    A, B = Vector((*a, 0)), Vector((*b, 0))
    Ln = (B - A).length
    d = (B - A) / Ln
    at, o = 0.0, off % feet
    while at < Ln - 0.01:
        w = min(Ln - at, feet - o)
        p0, p1 = A + d * at, A + d * (at + w)
        s0, s1 = o / feet, (o + w) / feet
        f = gquad([(p0.x, p0.y, z0), (p1.x, p1.y, z0), (p1.x, p1.y, z1), (p0.x, p0.y, z1)], mat, n)
        base, dd = Vector(P(p0.x, p0.y, 0)), Vector((d.x, -d.y, 0))
        picture(f, r, lambda co: (s0 + (s1 - s0) * ((Vector(co) - base).dot(dd) / w), (z1 - co[2]) / (z1 - z0)))
        at += w
        o = 0.0


def stands(a, b, out, rows, z, deep, up, seed, backs=False):
    """Rows of them from a to b, each further `out` (a unit step, x and y)."""
    n = (-out[0], -out[1], 0)
    for r in range(rows):
        o0, o1 = 1.2 + r * deep, 1.2 + (r + 1) * deep
        zr = z + r * up
        q = lambda p, o, zz: (p[0] + out[0] * o, p[1] + out[1] * o, zz)
        gquad([q(a, o0 - deep * 0.2, zr), q(b, o0 - deep * 0.2, zr), q(b, o1 - deep * 0.2, zr), q(a, o1 - deep * 0.2, zr)], "tier", (0, 0, 1))
        gquad([q(a, o0 - deep * 0.2, zr - up), q(b, o0 - deep * 0.2, zr - up), q(b, o0 - deep * 0.2, zr), q(a, o0 - deep * 0.2, zr)], "tier", n)
        c = o0 + deep * 0.35
        # (Left to right as whoever faces them sees them.)
        left, right = (a, b)
        seen = Vector((n[0], n[1], 0))
        d = Vector((b[0] - a[0], b[1] - a[1], 0))
        # (Facing them, one's right is their front turned a quarter.)
        if d.x * seen.y - d.y * seen.x < 0:
            left, right = (b, a)
        along(q(left, c, 0)[:2], q(right, c, 0)[:2], n, zr, zr + 4.0, "crowd", P_CROWD[(r + seed) % 3], CROWD_FT, (r * 47.3 + seed * 31.7))
        if backs:
            along(q(right, c + 0.06, 0)[:2], q(left, c + 0.06, 0)[:2], (out[0], out[1], 0), zr, zr + 4.0, "crowd", P_CROWD[3 + r % 2], CROWD_FT, (r * 61.1))


def rail_wall(a, b, n, z0=0.0, z1=3.4):
    A = Vector((*a, 0))
    B = Vector((*b, 0))
    L = (B - A).length
    ang = math.atan2(-(B - A).y, (B - A).x)
    m = (A + B) / 2
    box(P(m.x - n[0] * 0.3, m.y - n[1] * 0.3, (z0 + z1) / 2), (L, 0.6, z1 - z0), "rail", rot=Matrix.Rotation(ang, 3, "Z"))
    left, right = (a, b)
    d = B - A
    if d.x * n[1] - d.y * n[0] < 0:
        left, right = (b, a)
    e = (n[0] * 0.03, n[1] * 0.03)
    along((left[0] + e[0], left[1] + e[1]), (right[0] + e[0], right[1] + e[1]), n, z1 - 3.0, z1 - 0.1, "ribbon", P_RIBBON, RIB_FT, 5.0)


rail_wall((X0, Y1), (X1, Y1), (0, -1, 0))
rail_wall((X0, Y0 + 6), (X0, Y1), (1, 0, 0))
rail_wall((X1, Y0 + 6), (X1, Y1), (-1, 0, 0))
stands((X0 - 4, Y1), (X1 + 4, Y1), (0, 1), 13, 3.4, 2.9, 1.7, 0, backs=True)
stands((X0, Y0 + 7), (X0, Y1 + 2), (-1, 0), 11, 3.4, 2.9, 1.7, 1)
stands((X1, Y0 + 7), (X1, Y1 + 2), (1, 0), 11, 3.4, 2.9, 1.7, 2)
# The deck over them, either side, its own ribbon.
for x, s, sd in ((X0 - 20, -1, 3), (X1 + 20, 1, 4)):
    rail_wall((x, Y0 + 2), (x, Y1 + 30), (-s, 0, 0), 27.0, 30.6)
    gquad([(x, Y0 + 2, 27.0), (x, Y1 + 30, 27.0), (x + s * 26, Y1 + 30, 27.0), (x + s * 26, Y0 + 2, 27.0)], "tier", (0, 0, -1))
    stands((x, Y0 + 2), (x, Y1 + 30), (s, 0), 7, 30.4, 2.9, 2.3, sd)
# The walls behind them.
for x, s in ((X0 - 40, 1), (X1 + 40, -1)):
    gquad([(x, Y0, 0), (x, Y1 + 46, 0), (x, Y1 + 46, TOP), (x, Y0, TOP)], "wallDark", (s, 0, 0))
gquad([(X0 - 40, Y1 + 46, 0), (X1 + 40, Y1 + 46, 0), (X1 + 40, Y1 + 46, TOP), (X0 - 40, Y1 + 46, TOP)], "wallDark", (0, -1, 0))
for x0, x1 in ((X0 - 40, X0 - 5), (X1 + 5, X1 + 40)):
    gquad([(x0, Y0, 0), (x1, Y0, 0), (x1, Y0, TOP), (x0, Y0, TOP)], "wallDark", (0, 1, 0))

# The big screens in the corners either side of the stage, hung, turned in.
for x, s in ((0.0, 1), (94.0, -1)):
    n = Vector((s * 0.42, 1, 0)).normalized()
    c = (x, -8.0, 19.0)
    N = Vector((n.x, -n.y, 0))
    R_ = Matrix((Vector((0, 0, 1)).cross(N), N, Vector((0, 0, 1)))).transposed()
    if R_.determinant() < 0:
        R_ = Matrix((N.cross(Vector((0, 0, 1))), N, Vector((0, 0, 1)))).transposed()
    box(tuple(V(*c) - N * 0.35), (21.0, 0.6, 12.1), "screenFrame", rot=R_)
    shown((c[0] + n.x * 0.02, c[1] + n.y * 0.02, c[2]), tuple(n), 20.4, 11.5, "screen", P_BIG)


# ---- the rig --------------------------------------------------------------------
def truss(a, b, s=1.5, bay=4.0):
    """A square truss from a to b: its four chords, its diagonals."""
    A, B = V(*a), V(*b)
    d = B - A
    n = max(2, round(d.length / bay))
    u = d.normalized()
    side = Vector((0, 0, 1)).cross(u).normalized() * (s / 2)
    up = Vector((0, 0, s / 2))
    cs = [side + up, -side + up, -side - up, side - up]
    for c in cs:
        beam(tuple(A + c), tuple(B + c), 0.17, "truss")
    for i in range(n):
        p, q = A + d * (i / n), A + d * ((i + 1) / n)
        for k in range(4):
            c0, c1 = cs[k], cs[(k + 1) % 4]
            beam(tuple(p + (c0 if i % 2 else c1)), tuple(q + (c1 if i % 2 else c0)), 0.09, "truss")


KEYS = []


def lamp(at, aim, r=0.42):
    """A lamp hung under a truss, turned on a point."""
    A, T = V(*at), V(*aim)
    d = (T - A).normalized()
    box(tuple(A + Vector((0, 0, 0.75))), (0.6, 0.5, 0.3), "can")
    cylinder(tuple(A - d * 0.15), r * 0.8, 1.0, "can", n=9, axis=tuple(d), r2=r)
    ring(tuple(A + d * 0.36), 0.0, r * 0.86, "lens", n=9, normal=tuple(d))
    return A + d * 0.5, d


# (Where draftVenue.ts RIG has its glares: over the front of the stage, and
# higher over its back.)
truss((14, 4, 48.7), (80, 4, 48.7))
truss((8, -8, 53.7), (86, -8, 53.7))
truss((2, 26, 46.7), (92, 26, 46.7))
truss((2, 46, 46.7), (92, 46, 46.7))
for x in (14, 80):
    truss((x, 4, 48.7), (x, 46, 46.7))
for i in range(11):
    x = 24 + 4.6 * i
    lamp((x, 4, 47), (x + ((i % 3) - 1) * 14, 32, 8))
for i in range(9):
    x = 18 + 7.25 * i
    lamp((x, -8, 52), (x + ((i % 3) - 1) * 16, 40, 8))
# The front light: from out over the room, on the stage.
for x, tx, ty in ((28, 36, -5), (36, 36, -5), (42, 47, -4), (50, 47, -4), (58, 50, -5), (66, 60, -5)):
    KEYS.append(lamp((x, 26, 45), (tx, ty, SZ + 4)))
# And on the tables, straight down.
DOWN = []
for gy in (15, 24, 32, 42):
    for x in (8.5, 22, 35, 59, 72, 85.5):
        at, d = lamp((x, 26 if gy < 30 else 46, 45), (x, gy, 0), 0.34) if gy in (24, 42) else ((V(x, gy, 45)), Vector((0, 0, -1)))
        DOWN.append((at, d))
AISLE_L = [(V(47, 12, 45), Vector((0, 0, -1))), (V(47, 26, 45), Vector((0, 0, -1)))]

# ---- the light ---------------------------------------------------------------------
room = finish("draft")
TEAM = {"screen": "#3f9fd0", "dots": "#b01e2e", "ribbon": "#3f9fd0", "strip": "#5fbbe8"}
materials(room, TEAM)


def aimed(d):
    return Vector(d).to_track_quat("-Z", "Y").to_euler()


POWER = float(os.environ.get("POWER", "1"))
# The stage's own white light.
for i, (at, d) in enumerate(KEYS):
    spot(f"key{i}", tuple(at), 17000.0 * POWER, 26, (1.0, 0.95, 0.88), blend=0.8, radius=0.5, rot=aimed(d))
# (Behind them, off the back truss: an edge of light on their shoulders and
# the deck.)
for i, x in enumerate((36, 47, 58)):
    a = V(x, -9.2, 38.5)
    spot(f"back{i}", tuple(a), 4200.0 * POWER, 40, (0.9, 0.95, 1.0), blend=0.8, radius=0.4, rot=aimed(V(x, -3, SZ) - a))
for i, (at, d) in enumerate(DOWN):
    spot(f"down{i}", tuple(at), 7000.0 * POWER, 30, (1.0, 0.93, 0.84), blend=0.95, radius=0.5, rot=aimed(d))
for i, (at, d) in enumerate(AISLE_L):
    spot(f"aisle{i}", tuple(at), 9000.0 * POWER, 26, (1.0, 0.96, 0.9), blend=0.95, radius=0.5, rot=aimed(d))
# On the arch's face, from out over the room; and up the slats round the
# screens, from behind the tops and the ends of them.
for i, (x, tx, tz) in enumerate(((24, 20, 36), (40, 38, 43), (54, 56, 43), (70, 74, 36))):
    a = V(x, 26, 45)
    spot(f"arch{i}", tuple(a), 9000.0 * POWER, 34, (0.95, 0.97, 1.0), blend=0.9, radius=0.5, rot=aimed(V(tx, -4, tz) - a))
area("slats", P(CX, WY + 0.35, WALL[3] + 0.5), (50, 0.5), 260.0 * POWER, (1.0, 0.82, 0.6), aimed((0, 0.35, 1)))
area("slatsTop", P(CX, WY + 0.6, BOARD[3] + 0.9), (44, 0.5), 160.0 * POWER, (1.0, 0.82, 0.6), aimed((0, 0.35, 1)))
# The light boxes in the arch; the board, white.
area("boxes", P(CX, -7, 39.5), (40, 5), 60.0 * POWER, (1.0, 0.95, 0.86), (0, 0, 0))
area("board", P(bx, WY + 1.2, bz), (bw, bh), 60.0 * POWER, (0.95, 0.97, 1.0), aimed((0, -1, -0.35)))
# The stands: a little of the house's light, cool, so they are there.
for i, (x, gy, dx, dy) in enumerate(((X0 - 6, 24, -1, 0), (X1 + 6, 24, 1, 0), (20, Y1 + 8, 0, 1), (74, Y1 + 8, 0, 1))):
    area(f"house{i}", P(x, gy, 48), (30, 30), 5000.0 * POWER, (0.72, 0.82, 1.0), aimed((dx * 0.5, -dy * 0.5, -1)))
# THE TEAM'S (the "cove"): the LED wall, the panels and the corner screens;
# the wash up the drapes; the lines of light along the stage.
W1 = (1.0, 1.0, 1.0)
area("wall", P(CX, WY + 0.6, 14), (48, 19), 170.0 * POWER, W1, aimed((0, -1, -0.1)), cove=True)
for s in (-1, 1):
    a = V(CX + s * 28.0, -4.6, 15)
    area(f"side{s}", tuple(a), (12, 21), 60.0 * POWER, W1, aimed((-s * 0.63, -0.77, 0)), cove=True)
    c = V(47 - s * 47, -7.2, 19)
    area(f"big{s}", tuple(c), (20, 11), 70.0 * POWER, W1, aimed((s * 0.39, -0.92, -0.1)), cove=True)
for i in range(16):
    x = X0 + 3 + (X1 - X0 - 6) * i / 15
    if DECK[0] + 2 < x < DECK[1] - 2:
        continue
    a = V(x, Y0 + 2.2, 0.6)
    spot(f"wash{i}", tuple(a), 1100.0 * POWER, 70, W1, blend=0.9, radius=0.3, cove=True, rot=aimed((0, 0.13, 1)))
area("lip", P(CX, 0.6, SZ - 0.2), (68, 0.3), 14.0 * POWER, W1, aimed((0, -1, -0.4)), cove=True)
for i, (x, gy, dx, dy) in enumerate(((X0 - 2, 24, 1, 0), (X1 + 2, 24, -1, 0), (47, Y1 - 1, 0, -1))):
    area(f"ribbon{i}", P(x + dx * 2.5, gy, 2.0), (60 if dx else 110, 2.4) if not dx else (60, 2.4), 16.0 * POWER, W1, aimed((dx, -dy, 0)), cove=True)
# Moving lamps on the crowd and the room, the team's.
for i, (x, tx, ty, tz) in enumerate(((20, -26, 30, 12), (74, 120, 30, 12), (30, 20, 72, 10), (64, 74, 72, 10), (47, 47, 76, 14))):
    a = V(x, 4, 47)
    spot(f"sweep{i}", tuple(a), 12000.0 * POWER, 30, W1, blend=0.9, radius=0.5, cove=True, rot=aimed(V(tx, ty, tz) - a))
# And down over the tables, a wash of it.
for i, (x, gy) in enumerate(((10, 18), (30, 22), (64, 22), (84, 18), (10, 40), (32, 42), (62, 42), (84, 40))):
    spot(f"washdown{i}", tuple(V(x, gy, 46)), 5500.0 * POWER, 44, W1, blend=1.0, radius=0.5, cove=True, rot=aimed((0, 0, -1)))
world((0.02, 0.022, 0.03), 1.0)

CAMS = {
    "wide": (P(40, 97, 46), P(47, 6, 14), 62),
    "stage": (P(49, 24, 8.5), P(46, -5, 14), 70),
    "podium": (P(36.8, 26, 8.6), P(36, -6, 8), 24),
    "tables": (P(41, 5, 6), P(40, 30, 3), 62),
    "aisle": (P(53, -2, 10.2), P(47, 30, 3), 58),
    "side": (P(69.5, 7, 4.6), P(46, -4, 8.5), 55),
    "corner": (P(20, 40, 6), P(-10, -8, 12), 75),
}
previews(CAMS, "draft")

# Its anchors: none the game needs but these - the board's and the side
# panels' place among the pictures is their slots' own.
if EXPORT:

    # The light finest on the podium, fine on the stage and the tables by it -
    # the cameras are in close on those - and coarse on the stands, the roof.
    def fine(c):
        x, y, z = c.x, -c.y, c.z
        if abs(x - POD["x"]) < 5.5 and -9 < y < -3 and SZ - 0.1 < z < SZ + 15:
            return 6
        if y < 6 and z < 38 and abs(x - CX) < 36:
            return 2.5
        if y > Y1 - 1 or x < X0 + 1 or x > X1 - 1 or z > 44:
            return 0.45
        if z < 5 and y < 31 and abs(x - CX) < 13:
            return 2
        return 1

    export_room(room, EXPORT, SPOTS, SPOT_KINDS, [STAGE["z"], X0, X1, Y0, Y1, TOP], fine=fine)
