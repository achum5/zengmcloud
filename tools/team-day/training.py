# A TOOL, not part of the game: the team's training room, for the team's day
# in 3D (see src/ui/views/LiveGame/court3d/teamDay/) - as the training
# facility films have it (the project's YTDown "A Day Inside An NBA Training
# Facility" at 6:23, its training room; "Inside The #1 Practice Facility In
# The NBA" at 8:30, its tubs and towel racks): gray walls, a ceiling of
# white tiles with lights in it, a dark polished floor; black padded
# tables, some on a steel lift with a face hole at the head, some on a wood
# frame; along one wall wood cabinets, a dark counter, a sink, cupboards
# over it; the practice court through a long window; the trainers' machines
# on their carts; steel tubs of cold water, a rack of white towels; two
# recliners by a cart of compression boots; a mat and foam rollers to
# stretch on; wood doors, the exit sign, a red clock. Its taping bench and
# its tables are as the ones teams buy are (Hausmann's ProTeam: the
# project's team-day/refs/training-room): a row of oak cabinets, a stuffed
# seat on every other one, its back on the wall with the team's logo on it,
# drawers of tape between; tables on oak bases.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on when the game draws it.
#
#   python runbpy.py tools/team-day/training.py -- <out dir>
#     PREVIEW=wide,tables,tubs,boots,window: Cycles pictures of it
#     EXPORT=public/img/team-day/training.bin: the game's room, plus
#       training-light.webp beside it (LM, BAKE_SAMPLES)
#
# Feet, the game's frame: x along the room, the game's y across it (the
# window's wall at its far side, y -14; the cameras' side y +14 - Blender's
# y is this turned round), z up from the floor.
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(53)

MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("floor", "#45474c", 0.3, None),
    ("floorStrip", "#7c7f85", 0.35, None),
    ("wall", "#b4b6b6", 0.85, None),
    ("accent", "#33363c", 0.7, None),
    ("base", "#3a3c40", 0.6, None),
    ("ceiling", "#e2e1dd", 0.9, None),
    ("grid", "#c9cacc", 0.5, None),
    ("lightStrip", "#ffffff", 0.5, ("#f6f8ff", 10.0)),
    ("mullion", "#c4c7cb", 0.4, None),
    ("sill", "#3a3c40", 0.5, None),
    ("wood", "#b27a45", 0.5, None),
    ("woodPale", "#bd8a55", 0.55, None),
    ("woodIn", "#4a321e", 0.7, None),
    ("counter", "#36383c", 0.35, None),
    ("pad", "#232428", 0.45, None),
    ("padLogo", "#232428", 0.45, None),
    ("piping", "#16171a", 0.5, None),
    ("mural", "#33363c", 0.7, None),
    ("padGray", "#4a4d52", 0.55, None),
    ("hole", "#0b0b0c", 0.6, None),
    ("frame", "#1c1d20", 0.4, None),
    ("handle", "#1a1b1e", 0.4, None),
    ("chrome", "#d3d5d8", 0.2, None),
    ("steel", "#8e9399", 0.35, None),
    ("water", "#4d7482", 0.2, None),
    ("door", "#74391f", 0.5, None),
    ("doorFrame", "#6c6f74", 0.45, None),
    ("exitSign", "#ffffff", 0.5, ("#ff3b2f", 4.0)),
    ("clock", "#0c0c0e", 0.4, None),
    ("digits", "#ffffff", 0.5, ("#ff2a1a", 3.0)),
    ("aed", "#f2f2ee", 0.5, None),
    ("tv", "#0c0d0f", 0.3, ("#2a3550", 1.0)),
    ("mat", "#1b2433", 0.8, None),
    ("roller", "#17181b", 0.7, None),
    ("towel", "#f1f0ec", 0.95, None),
    ("rack", "#9a9da2", 0.4, None),
    ("device", "#d8d9db", 0.4, None),
    ("unit", "#e9eaeb", 0.4, None),
    ("unitDark", "#3b3e43", 0.45, None),
    ("unitAccent", "#d8641e", 0.45, None),
    ("deviceScreen", "#ffffff", 0.3, ("#59c2d8", 2.5)),
    ("sleeve", "#2c4f86", 0.6, None),
    ("bin", "#2a2b2e", 0.6, None),
    ("fridgeIn", "#e9ecee", 0.4, None),
    ("fridgeGlow", "#ffffff", 0.4, ("#f4f8ff", 2.0)),
    ("bottle", "#e8701e", 0.3, None),
    ("bottleB", "#2a9fd8", 0.3, None),
    ("tape", "#f2f0e8", 0.8, None),
    ("tapeB", "#1c1d20", 0.8, None),
    ("tapeC", "#c98f63", 0.8, None),
    ("ball", "#2c5c9a", 0.4, None),
    ("ballB", "#8f959c", 0.4, None),
    ("cooler", "#e4571c", 0.4, None),
    ("coolerLid", "#f1f1ee", 0.4, None),
    ("cup", "#f4f4f0", 0.6, None),
    ("bag", "#1b1d22", 0.8, None),
    ("strap", "#2f3239", 0.7, None),
    ("zip", "#9a9da2", 0.4, None),
    ("shoe", "#e9e9e6", 0.5, None),
    ("shoeB", "#1d1e22", 0.5, None),
    ("soleWhite", "#f3f3f0", 0.5, None),
    ("soleDark", "#121316", 0.6, None),
    ("paper", "#f3f2ee", 0.7, None),
    # The practice court, through the window.
    ("court", "#c4955c", 0.35, None),
    ("courtLine", "#f2f1ec", 0.5, None),
    ("courtPaint", "#7a1f2b", 0.45, None),
    ("gymWall", "#e6e6e3", 0.8, None),
    ("gymPad", "#1f2a52", 0.7, None),
    ("stanchion", "#2a2e35", 0.45, None),
    ("glassBoard", "#e4eaee", 0.15, None),
    ("rim", "#d4581a", 0.4, None),
    ("net", "#f4f4f2", 0.9, None),
    ("scoreboard", "#111214", 0.5, None),
    ("scoreGlow", "#ffffff", 0.5, ("#ffb43a", 3.0)),
]
set_materials(MATS)
ATLAS[:] = [1024, 512]

# THE ROOM (x; the game's y; feet): its walls, its ceiling, the window's
# sill and head.
X0, X1 = -21.0, 21.0
GY0, GY1 = -14.0, 14.0
H = 9.6
SILL, HEAD = 3.3, 7.6
MID = (0.0, 0.0)

FAR = Run((X0, GY0), (X1, GY0), MID)
NEAR = Run((X1, GY1), (X0, GY1), MID)
LEFT = Run((X0, GY1), (X0, GY0), MID)
RIGHT = Run((X1, GY0), (X1, GY1), MID)


def L(u, gy, z):
    """A place by the left wall: so far out from it, at the game's y."""
    return LEFT.at(u, -gy, z)


SPOTS = []
SPOT_KINDS = ["table", "recliner", "tub", "mat", "trainer", "door", "counter", "cart", "stool"]


def place(x, gy, z, angle, kind):
    """Its place in the game: x, the game's y, z, the way it faces there
    (the game's angle: 0 along x, pi/2 toward the cameras)."""
    SPOTS.append({"x": x, "y": -gy, "z": z, "angle": -angle, "kind": kind})


def line(a, b, w=0.17, mat="courtLine", z=0.006):
    """A line painted on a floor from a to b (x, the game's y)."""
    beam(P(a[0], a[1], z), P(b[0], b[1], z), w, mat, h=0.012)


# ---- floor, ceiling --------------------------------------------------------
face([P(X0, GY0, 0), P(X1, GY0, 0), P(X1, GY1, 0), P(X0, GY1, 0)], "floor", normal=(0, 0, 1))
# (A lighter band let into it round the room, a foot in from the walls.)
for a, b in (((X0 + 1, GY0 + 1), (X1 - 1, GY0 + 1.3)), ((X0 + 1, GY1 - 1.3), (X1 - 1, GY1 - 1)), ((X0 + 1, GY0 + 1), (X0 + 1.3, GY1 - 1)), ((X1 - 1.3, GY0 + 1), (X1 - 1, GY1 - 1))):
    face([P(a[0], a[1], 0.004), P(b[0], a[1], 0.004), P(b[0], b[1], 0.004), P(a[0], b[1], 0.004)], "floorStrip", normal=(0, 0, 1))

face([P(X0, GY0, H), P(X1, GY0, H), P(X1, GY1, H), P(X0, GY1, H)], "ceiling", normal=(0, 0, -1))
# The grid it is laid in: two feet by two.
x = X0 + 2.0
while x < X1 - 0.1:
    box(P(x, 0, H - 0.02), (0.08, GY1 - GY0, 0.04), "grid")
    x += 2.0
gy = GY0 + 2.0
while gy < GY1 - 0.1:
    box(P(0, gy, H - 0.02), (X1 - X0, 0.08, 0.04), "grid")
    gy += 2.0
# The lights in it, two feet by four, along y.
LIGHTS = [(x, gy) for x in (-15.0, -7.0, 1.0, 9.0, 17.0) for gy in (-8.0, 0.0, 8.0)]
for x, gy in LIGHTS:
    box(P(x, gy, H - 0.05), (2.0, 4.0, 0.1), "grid")
    face([P(x - 0.9, gy - 1.9, H - 0.11), P(x + 0.9, gy - 1.9, H - 0.11), P(x + 0.9, gy + 1.9, H - 0.11), P(x - 0.9, gy + 1.9, H - 0.11)], "lightStrip", normal=(0, 0, -1))
# A vent or two.
for x, gy in ((-11.0, -4.0), (5.0, 4.0), (13.0, -4.0)):
    box(P(x, gy, H - 0.04), (1.9, 1.9, 0.06), "grid")
    for k in range(4):
        box(P(x, gy - 0.6 + 0.4 * k, H - 0.08), (1.6, 0.12, 0.04), "base")

# ---- the walls -------------------------------------------------------------
# Gray to the ceiling, a dark base along the floor.
for run in (NEAR, LEFT, RIGHT):
    run.quad(0, -run.L / 2, run.L / 2, 0, 0.35, "base")
    run.quad(0, -run.L / 2, run.L / 2, 0.35, H, "wall")

# THE FAR WALL: the long window onto the practice court; the wall round it;
# a TV at its left.
W0, W1 = -13.0, 13.0
THICK = 0.5
FAR.quad(0, -FAR.L / 2, FAR.L / 2, 0, 0.35, "base")
FAR.quad(0, -FAR.L / 2, FAR.L / 2, 0.35, SILL, "wall")
FAR.quad(0, -FAR.L / 2, FAR.L / 2, HEAD, H, "wall")
for v0, v1 in ((-FAR.L / 2, W0), (W1, FAR.L / 2)):
    FAR.quad(0, v0, v1, SILL, HEAD, "wall")
# (The opening through it: the wall's thickness round the glass.)
face([P(W0, GY0, SILL), P(W1, GY0, SILL), P(W1, GY0 - THICK, SILL), P(W0, GY0 - THICK, SILL)], "sill", normal=(0, 0, 1))
face([P(W0, GY0, HEAD), P(W1, GY0, HEAD), P(W1, GY0 - THICK, HEAD), P(W0, GY0 - THICK, HEAD)], "wall", normal=(0, 0, -1))
face([P(W0, GY0, SILL), P(W0, GY0 - THICK, SILL), P(W0, GY0 - THICK, HEAD), P(W0, GY0, HEAD)], "wall", normal=(1, 0, 0))
face([P(W1, GY0, SILL), P(W1, GY0 - THICK, SILL), P(W1, GY0 - THICK, HEAD), P(W1, GY0, HEAD)], "wall", normal=(-1, 0, 0))
# (Its frame and mullions, in the glass's line.)
box(FAR.at(0.12, 0, SILL - 0.05), (0.3, W1 - W0 + 0.3, 0.1), "sill", rot=FAR.R)
for z in (SILL + 0.06, HEAD - 0.06):
    box(FAR.at(-THICK / 2, 0, z), (0.14, W1 - W0, 0.12), "mullion", rot=FAR.R)
for k in range(6):
    v = W0 + (W1 - W0) * k / 5
    box(FAR.at(-THICK / 2, v, (SILL + HEAD) / 2), (0.14, 0.16, HEAD - SILL), "mullion", rot=FAR.R)
# The TV: the team's own on it (the game's picture - a slot of the atlas).
TV = slot("screen", 0, 512, 288)
box(FAR.at(0.08, -17.0, 5.6), (0.16, 4.5, 2.6), "frame", rot=FAR.R, bevel=0.03, segments=1)
FAR.pic(0.17, -17.0, 5.6, 4.25, 2.39, "tv", TV)

# THE PRACTICE COURT through it: its floor, its lines and the team's paint,
# its walls padded to head height, a basket hung off its end wall, the
# scoreboard, its doors. (Seen only through the glass: no roof.)
CX0, CX1 = -40.0, 40.0
CG0, CG1 = -76.0, GY0 - THICK
CH = 18.0
face([P(CX0, CG0, 0), P(CX1, CG0, 0), P(CX1, CG1, 0), P(CX0, CG1, 0)], "court", normal=(0, 0, 1))
BASE_G = CG0 + 4.0
HOOP_G = BASE_G + 5.25
FT_G = BASE_G + 19.0
HALF_G = BASE_G + 47.0
# (The key, in the team's color.)
face([P(-8, BASE_G, 0.004), P(8, BASE_G, 0.004), P(8, FT_G, 0.004), P(-8, FT_G, 0.004)], "courtPaint", normal=(0, 0, 1))
for s in (-25.0, 25.0):
    line((s, BASE_G), (s, CG1 - 1.0))
line((-25, BASE_G), (25, BASE_G))
line((-25, HALF_G), (25, HALF_G))
for s in (-8.0, 8.0):
    line((s, BASE_G), (s, FT_G))
line((-8, FT_G), (8, FT_G))


def arc(cx, cg, r, a0, a1, n):
    pts = [(cx + r * math.sin(a0 + (a1 - a0) * k / n), cg + r * math.cos(a0 + (a1 - a0) * k / n)) for k in range(n + 1)]
    for a, b in zip(pts, pts[1:]):
        line(a, b)


arc(0, FT_G, 6.0, -math.pi / 2, math.pi / 2, 10)
arc(0, HALF_G, 6.0, -math.pi, math.pi, 20)
C3 = math.asin(22.0 / 23.75)
arc(0, HOOP_G, 23.75, -C3, C3, 22)
for s in (-22.0, 22.0):
    line((s, BASE_G), (s, HOOP_G + 23.75 * math.cos(C3)))
# (Its walls: the end wall and the sides, a pad in the team's color to
# head height.)
for a, b in (((CX0, CG0), (CX1, CG0)), ((CX0, CG1), (CX0, CG0)), ((CX1, CG0), (CX1, CG1))):
    run = Run(a, b, (0.0, (CG0 + CG1) / 2))
    run.quad(0, -run.L / 2, run.L / 2, 0, 5.0, "gymPad")
    run.quad(0, -run.L / 2, run.L / 2, 5.0, CH, "gymWall")
END = Run((CX0, CG0), (CX1, CG0), (0.0, (CG0 + CG1) / 2))
# (The basket, hung off the end wall: its board, rim and net, the arms
# that hold it.)
BOARD_G = BASE_G + 4.0
box(P(0, BOARD_G, 10.75), (6.0, 0.12, 3.5), "glassBoard")
for s in (-1, 1):
    box(P(s * 2.95, BOARD_G, 10.75), (0.1, 0.16, 3.5), "stanchion")
for z in (9.05, 12.45):
    box(P(0, BOARD_G, z), (6.0, 0.16, 0.1), "stanchion")
box(P(0, BOARD_G + 0.05, 10.55), (2.0, 0.04, 0.06), "courtLine")
cylinder(P(0, BOARD_G + 1.25, 10.0), 0.75, 0.06, "rim", n=20, cap=False)
cylinder(P(0, BOARD_G + 1.25, 9.3), 0.75, 1.4, "net", n=14, cap=False, r2=0.5)
box(P(0, BOARD_G + 0.3, 9.95), (0.5, 0.5, 0.12), "rim")
for s in (-1.5, 1.5):
    beam(P(s * 1.3, CG0, 14.5), P(s, BOARD_G - 0.1, 11.8), 0.3, "stanchion")
    beam(P(s * 1.3, CG0, 9.0), P(s, BOARD_G - 0.1, 9.8), 0.3, "stanchion")
# (The scoreboard on the end wall, the doors.)
box(END.at(0.4, -22.0, 13.5), (0.8, 8.0, 3.4), "scoreboard", rot=END.R, bevel=0.05, segments=1)
for v, w in ((-24.6, 2.2), (-19.4, 2.2), (-22.0, 1.4)):
    END.quad(0.81, v - w / 2, v + w / 2, 12.6, 14.4, "scoreGlow")
for v in (26.0, 29.4):
    END.quad(0.02, v - 1.6, v + 1.6, 0.0, 7.4, "door")

# THE RIGHT WALL: by the window, a counter with a sink in it, cupboards over
# it; then the taping bench - a stuffed seat on each oak cabinet, its back on
# the wall behind it with the team's logo, drawers between, what they tape
# with on top of those; behind them the wall in the team's color, its name
# along it.
CAB_D = 2.4
OUT_R = tuple(RIGHT.N)
ALONG_R = tuple(RIGHT.R @ Vector((0, 1, 0)))


def cabinet(v0, v1, top, drawers=0, d=CAB_D, wood="wood"):
    """One of the bench's: its kick, its sides, two doors or drawers down it
    with a hair of dark between, a bent bar on each."""
    v, w = (v0 + v1) / 2, v1 - v0
    box(RIGHT.at((d - 0.22) / 2, v, 0.17), (d - 0.22, w, 0.34), "base", rot=RIGHT.R)
    box(RIGHT.at((d - 0.06) / 2, v, (0.34 + top) / 2), (d - 0.06, w, top - 0.34), "woodIn", rot=RIGHT.R, mats={"side": "wood"})
    # (Its front, a hair behind the doors: dark.)
    RIGHT.quad(d - 0.055, v0 + 0.03, v1 - 0.03, 0.36, top - 0.02, "woodIn")
    if drawers:
        h = (top - 0.36) / drawers
        for k in range(drawers):
            z = 0.36 + h * (k + 0.5)
            box(RIGHT.at(d - 0.02, v, z), (0.08, w - 0.05, h - 0.04), wood, rot=RIGHT.R, bevel=0.012, segments=1)
            pull(RIGHT.at(d + 0.02, v, z + h * 0.18), OUT_R, ALONG_R, "handle")
    else:
        for s in (-1, 1):
            box(RIGHT.at(d - 0.02, v + s * w / 4, (0.36 + top) / 2), (0.08, w / 2 - 0.05, top - 0.4), wood, rot=RIGHT.R, bevel=0.012, segments=1)
            pull(RIGHT.at(d + 0.02, v + s * 0.13, top - 0.6), OUT_R, (0, 0, 1), "handle")


# (The counter by the window, its sink, the cupboards over it.)
S0, S1 = -12.6, -8.6
for k in range(2):
    cabinet(S0 + 2.0 * k, S0 + 2.0 * (k + 1), 2.98)
box(RIGHT.at(CAB_D / 2 + 0.03, (S0 + S1) / 2, 3.06), (CAB_D + 0.12, S1 - S0 + 0.06, 0.14), "counter", rot=RIGHT.R, bevel=0.025, segments=1)
box(RIGHT.at(0.04, (S0 + S1) / 2, 3.3), (0.08, S1 - S0, 0.36), "counter", rot=RIGHT.R)
SV = -11.5
box(RIGHT.at(1.25, SV, 3.135), (1.5, 1.7, 0.03), "steel", rot=RIGHT.R)
box(RIGHT.at(1.25, SV, 3.155), (1.25, 1.45, 0.02), "hole", rot=RIGHT.R)
tube([RIGHT.at(0.3, SV, 3.1)] + [RIGHT.at(0.3 + 0.32 * (1 - math.cos(t)), SV, 3.95 + 0.32 * math.sin(t)) for t in (math.pi * k / 6 for k in range(7))] + [RIGHT.at(0.94, SV, 3.72)], 0.045, "chrome", n=8)
for k in range(2):
    v = S0 + 2.0 * k + 1.0
    box(RIGHT.at(0.6, v, 6.4), (1.1, 1.98, 2.4), "woodIn", rot=RIGHT.R, mats={"side": "wood", "bottom": "wood"})
    for s in (-1, 1):
        box(RIGHT.at(1.17, v + s * 0.5, 6.4), (0.07, 0.95, 2.36), "wood", rot=RIGHT.R, bevel=0.012, segments=1)
        pull(RIGHT.at(1.2, v + s * 0.12, 5.6), OUT_R, (0, 0, 1), "handle")
# (On it: the drinks' cooler with its cups, towels folded, the hot packs'
# steel box.)
lathe(RIGHT.at(1.2, -9.3, 3.13), [(0.5, 0), (0.54, 0.08), (0.58, 1.1), (0.6, 1.16)], "cooler", n=20)
lathe(RIGHT.at(1.2, -9.3, 4.29), [(0.63, 0), (0.63, 0.14), (0.52, 0.22), (0.2, 0.24)], "coolerLid", n=20)
box(RIGHT.at(1.83, -9.3, 3.42), (0.16, 0.16, 0.16), "coolerLid", rot=RIGHT.R)
for k in range(5):
    lathe(RIGHT.at(1.5, -10.25, 3.13 + 0.09 * k), [(0.12, 0), (0.16, 0.34)], "cup", n=10, caps=(True, False))

# (The wall behind the bench.)
B0, B1 = -8.6, 4.6
RIGHT.quad(0.02, B0, B1, 0.35, H, "accent")
MURAL = slot("mural", 0, 1000, 150)
RIGHT.pic(0.05, (B0 + B1) / 2, 7.35, 12.0, 1.8, "mural", MURAL)
SEAT_W, DRAW_W = 2.6, 1.8
SEAT_TOP = 3.12
TILT = math.radians(12)
v = B0
for k in range(3):
    # The seat's cabinet, its seat; its back.
    cabinet(v, v + SEAT_W, SEAT_TOP - 0.32)
    m = v + SEAT_W / 2
    pad(RIGHT.at(CAB_D / 2 + 0.1, m, SEAT_TOP - 0.17), (CAB_D + 0.2, SEAT_W + 0.06, 0.3), "pad", rot=RIGHT.R, r=0.13, puff=0.07, corner=4, piping="piping")
    up = Vector(RIGHT.N) * -math.sin(TILT) + Vector((0, 0, math.cos(TILT)))
    n_ = Vector(RIGHT.N) * math.cos(TILT) + Vector((0, 0, math.sin(TILT)))
    M = facing(n_, up)
    c = Vector(RIGHT.at(0.42, m, SEAT_TOP + 1.27))
    pad(tuple(c), (SEAT_W - 0.06, 2.35, 0.26), "pad", rot=M, r=0.13, puff=0.05, corner=4, piping="piping", flat=0.54)
    pad_face(tuple(c + n_ * 0.187), (1.1, 1.1), "padLogo", rot=M)
    v += SEAT_W
    # The drawers by it; what is on them.
    w = DRAW_W
    cabinet(v, v + w, 2.52, drawers=4)
    box(RIGHT.at(CAB_D / 2 + 0.02, v + w / 2, 2.57), (CAB_D + 0.08, w, 0.1), "wood", rot=RIGHT.R, bevel=0.02, segments=1)
    for j in range(rng.randrange(9, 14)):
        u, a = rng.uniform(0.6, CAB_D - 0.25), v + rng.uniform(0.25, w - 0.25)
        if j < 4:
            # (Stood up in two stacks.)
            u, a = 1.6 + 0.04 * j, v + (0.35 if j % 2 else 0.72)
            for z in range(rng.randrange(2, 5)):
                tape_roll(RIGHT.at(u - 0.34 * (j // 2), a, 2.62 + 0.13 * z), "tape")
        elif j < 9:
            tape_roll(RIGHT.at(u, a, 2.62), rng.choice(("tape", "tape", "tapeB", "tapeC")), r=rng.choice((0.13, 0.13, 0.17)), h=rng.choice((0.13, 0.2)))
        elif j < 11:
            lathe(RIGHT.at(0.45, v + 0.3 + 0.4 * (j - 9), 2.62), [(0.1, 0), (0.1, 0.5), (0.05, 0.56), (0.05, 0.66), (0.0, 0.67)], rng.choice(("unit", "bottleB")), n=10)
    folded(RIGHT.at(0.75, v + w - 0.55, 2.62 + 0.14), (0.75, 0.8, 0.28), "towel", rot=RIGHT.R, folds=2)
    v += w
place(X1 - CAB_D - 1.0, -5.0, 0.0, 0.0, "counter")
place(X1 - CAB_D - 1.0, 0.5, 0.0, 0.0, "counter")

# THE LEFT WALL: the steel tubs by the window, a door, the clock and the
# exit sign by it, a rack of towels, the fridge of drinks.
# (The tubs: steel on short legs, a rim round the top, cold water in them,
# the panel of the chiller at the window's end; a step at the side and a
# grab bar on the rim over it.)
TUB_W, TUB_L, TUB_H = 3.0, 5.6, 3.0
# (Its walls' thickness; its floor inside, where a man sits.)
TUB_T, TUB_FLOOR = 0.14, 1.25
for k, gy in enumerate((-10.5, -4.5)):
    tx = X0 + 0.4 + TUB_W / 2
    # (Hollow: its walls and its floor - the water itself is the game's,
    # over the man in it: see teamDay/water.ts.)
    zm, zh = (TUB_H + 0.3) / 2, TUB_H - 0.3
    for s in (-1, 1):
        box(P(tx + s * (TUB_W / 2 - TUB_T / 2), gy, zm), (TUB_T, TUB_L, zh), "steel", bevel=0.04, segments=2)
        box(P(tx, gy + s * (TUB_L / 2 - TUB_T / 2), zm), (TUB_W - 2 * TUB_T, TUB_T, zh), "steel", bevel=0.02, segments=1)
    box(P(tx, gy, (0.3 + TUB_FLOOR - 0.04) / 2), (TUB_W - 2 * TUB_T, TUB_L - 2 * TUB_T, TUB_FLOOR - 0.34), "steel")
    face([P(tx - TUB_W / 2 + TUB_T, gy - TUB_L / 2 + TUB_T, TUB_FLOOR), P(tx + TUB_W / 2 - TUB_T, gy - TUB_L / 2 + TUB_T, TUB_FLOOR), P(tx + TUB_W / 2 - TUB_T, gy + TUB_L / 2 - TUB_T, TUB_FLOOR), P(tx - TUB_W / 2 + TUB_T, gy + TUB_L / 2 - TUB_T, TUB_FLOOR)], "water", normal=(0, 0, 1))
    for sx in (-1, 1):
        for sy in (-1, 1):
            box(P(tx + sx * (TUB_W / 2 - 0.25), gy + sy * (TUB_L / 2 - 0.25), 0.15), (0.2, 0.2, 0.3), "steel")
    rim = (TUB_W + 0.2, TUB_L + 0.2)
    for s in (-1, 1):
        box(P(tx + s * (rim[0] / 2 - 0.12), gy, TUB_H + 0.04), (0.24, rim[1], 0.1), "steel", bevel=0.03, segments=1)
        box(P(tx, gy + s * (rim[1] / 2 - 0.12), TUB_H + 0.04), (rim[0] - 0.48, 0.24, 0.1), "steel", bevel=0.03, segments=1)
    # (The chiller's panel, its dial.)
    box(P(tx, gy - TUB_L / 2 - 0.35, TUB_H + 0.35), (1.8, 0.6, 0.8), "steel", bevel=0.05, segments=1)
    box(P(tx + 0.4, gy - TUB_L / 2 - 0.04, TUB_H + 0.45), (0.5, 0.04, 0.3), "clock")
    # (The step, the bar - by his feet, out of his way.)
    box(P(tx + TUB_W / 2 + 0.75, gy + 1.6, 0.45), (1.4, 2.0, 0.9), "steel", bevel=0.04, segments=1)
    tube([P(tx + TUB_W / 2 - 0.05, gy + 1.9, TUB_H + 0.1), P(tx + TUB_W / 2 - 0.05, gy + 1.9, TUB_H + 1.2), P(tx + TUB_W / 2 - 0.05, gy + 2.6, TUB_H + 1.2), P(tx + TUB_W / 2 - 0.05, gy + 2.6, TUB_H + 0.1)], 0.06, "chrome", n=8)
    # (Where a man sits in it, the cold water to his chest.)
    place(tx, gy + 0.6, 1.3, math.pi / 2, "tub")
# The door, its frame, the exit sign over it; the clock beside it; the box
# of the defibrillator.
DG = 3.0
LEFT.quad(0.01, -DG - 1.8, -DG + 1.8, 0.0, 7.4, "doorFrame")
box(L(0.05, DG, 3.6), (0.1, 3.2, 7.1), "door", rot=LEFT.R)
box(L(0.14, DG - 1.15, 3.5), (0.08, 0.1, 0.9), "chrome", rot=LEFT.R)
box(L(0.08, DG, 8.1), (0.12, 1.4, 0.5), "base", rot=LEFT.R)
box(L(0.15, DG, 8.1), (0.02, 1.2, 0.36), "exitSign", rot=LEFT.R)
box(L(0.06, DG + 3.4, 7.8), (0.1, 1.5, 0.5), "clock", rot=LEFT.R)
box(L(0.12, DG + 3.4, 7.8), (0.02, 1.2, 0.3), "digits", rot=LEFT.R)
box(L(0.12, DG + 3.4, 5.0), (0.22, 1.1, 1.4), "aed", rot=LEFT.R)
place(X0 + 1.5, DG, 0.0, 0.0, "door")
# The rack of towels: wire shelves, the towels folded on them.
RG = 9.0
for sx in (-1.1, 1.1):
    for su in (-0.7, 0.7):
        beam(L(0.9 + su, RG + sx, 0.0), L(0.9 + su, RG + sx, 6.2), 0.06, "rack")
for z in (0.6, 2.0, 3.4, 4.8, 6.0):
    box(L(0.9, RG, z), (1.5, 2.3, 0.05), "rack", rot=LEFT.R)
    if z < 6.0:
        for k in range(3):
            if rng.random() < 0.85:
                folded(L(0.9, RG - 0.75 + 0.75 * k, z + 0.03 + 0.17 * 1.5), (1.25, 0.66, 0.5), "towel", rot=LEFT.R, folds=rng.randrange(2, 5))
# The fridge of drinks: its shelves lit from its back, a glass door's frame.
FG = 12.0
box(L(0.12, FG, 3.3), (0.24, 2.4, 6.6), "base", rot=LEFT.R)
for s in (-1, 1):
    box(L(1.2, FG + s * 1.14, 3.3), (2.2, 0.12, 6.6), "base", rot=LEFT.R)
box(L(1.2, FG, 6.35), (2.3, 2.4, 0.6), "base", rot=LEFT.R, bevel=0.02, segments=1)
box(L(1.2, FG, 0.35), (2.3, 2.4, 0.7), "base", rot=LEFT.R)
LEFT.quad(0.26, -FG - 1.06, -FG + 1.06, 0.7, 6.05, "fridgeIn")
for s in (-1, 1):
    box(L(2.1, FG + s * 1.02, 3.38), (0.06, 0.1, 5.3), "fridgeGlow", rot=LEFT.R)
    box(L(2.34, FG + s * 1.1, 3.38), (0.1, 0.18, 5.4), "frame", rot=LEFT.R)
for z in (1.1, 2.4, 3.7, 5.0):
    box(L(1.2, FG, z), (1.9, 2.1, 0.05), "rack", rot=LEFT.R)
    for k in range(6):
        for u in (1.75, 1.2):
            m = "bottle" if (k + int(z)) % 3 else "bottleB"
            lathe(L(u, FG - 0.85 + 0.34 * k, z + 0.03), [(0.12, 0), (0.13, 0.08), (0.11, 0.3), (0.13, 0.48), (0.055, 0.66), (0.055, 0.74)], m, n=8)

# THE TABLES: two rows of three (each long along y, its head toward the
# window), a steel lift's and a wood frame's by turns, a rolling stool by
# each.
TOP = 2.75
TW, TL = 2.3, 6.3
TABLES = [(x, gy) for gy in (-5.5, 2.5) for x in (-8.0, -1.0, 6.0)]


def stool(x, gy):
    """A rolling stool: a round black seat on a chrome band and a post, a
    ring for his feet, five legs on casters."""
    lathe(P(x, gy, 1.83), [(0.5, 0), (0.62, 0.03), (0.66, 0.1), (0.62, 0.19), (0.42, 0.24)], "pad", n=20)
    lathe(P(x, gy, 1.76), [(0.52, 0), (0.6, 0.02), (0.6, 0.08), (0.5, 0.09)], "chrome", n=20)
    cylinder(P(x, gy, 1.2), 0.055, 1.2, "chrome", n=10)
    cylinder(P(x, gy, 0.62), 0.09, 0.6, "frame", n=10)
    torus(P(x, gy, 0.86), 0.56, 0.04, "chrome", n=20, m=5)
    for k in range(5):
        a = 2 * math.pi * k / 5 + 0.3
        e = (x + math.cos(a) * 0.95, gy + math.sin(a) * 0.95)
        beam(P(x, gy, 0.38), P(e[0], e[1], 0.24), 0.09, "chrome")
        beam(P(x, gy, 0.86), P(x + math.cos(a) * 0.55, gy + math.sin(a) * 0.55, 0.86), 0.04, "chrome")
        cylinder(P(e[0], e[1], 0.1), 0.1, 0.08, "frame", n=10, axis=(math.sin(a), math.cos(a), 0))


def lift_table(x, gy):
    """A treatment table on a steel lift: its pad in two, the head's with a
    hole for the face; the scissors under it, its base on casters."""
    for s in (-1, 1):
        box(P(x + s * 0.75, gy, 0.3), (0.16, TL - 1.2, 0.16), "frame")
    for e in (-1, 1):
        box(P(x, gy + e * (TL / 2 - 0.6), 0.3), (1.66, 0.16, 0.16), "frame")
        for s in (-1, 1):
            cylinder(P(x + s * 0.75, gy + e * (TL / 2 - 0.6), 0.12), 0.12, 0.1, "frame", n=8, axis=(1, 0, 0))
    for s in (-1, 1):
        beam(P(x + s * 0.62, gy - 1.6, 0.4), P(x + s * 0.62, gy + 1.6, TOP - 0.5), 0.14, "frame")
        beam(P(x + s * 0.62, gy + 1.6, 0.4), P(x + s * 0.62, gy - 1.6, TOP - 0.5), 0.14, "frame")
    box(P(x, gy, 0.55), (0.9, 0.5, 0.3), "frame")
    box(P(x, gy + 0.3, TOP - 0.42), (1.9, TL - 1.2, 0.16), "frame")
    pad(P(x, gy + 0.85, TOP - 0.19), (TW, TL - 1.8, 0.3), "pad", r=0.13, puff=0.04, corner=4, piping="piping")
    pad(P(x, gy - TL / 2 + 0.82, TOP - 0.19), (TW - 0.1, 1.55, 0.3), "pad", r=0.13, puff=0.03, corner=4, piping="piping")
    ring(P(x, gy - TL / 2 + 0.75, TOP + 0.012), 0.0, 0.26, "hole", n=16, normal=(0, 0, 1))


def wood_table(x, gy, wood):
    """A treatment table on an oak base: drawers and doors down its sides,
    two legs at its foot, a shelf between; its pad over it all."""
    zt = TOP - 0.34
    # (Its cabinet, under the head two thirds of it.)
    c0_, c1_ = gy - TL / 2 + 0.25, gy + 0.9
    m, l = (c0_ + c1_) / 2, c1_ - c0_
    box(P(x, m, 0.15), (TW - 0.5, l - 0.2, 0.3), "base")
    box(P(x, m, (0.3 + zt) / 2), (TW - 0.24, l, zt - 0.3), "woodIn", mats={"side": wood})
    for s in (-1, 1):
        fx = x + s * (TW / 2 - 0.1)
        for j in range(3):
            y0 = c0_ + l * j / 3
            w = l / 3
            if j == 1:
                h = (zt - 0.36) / 3
                for q in range(3):
                    z = 0.34 + h * (q + 0.5)
                    box(P(fx, y0 + w / 2, z), (0.06, w - 0.05, h - 0.04), wood, bevel=0.01, segments=1)
                    pull(P(fx + s * 0.03, y0 + w / 2, z + 0.1), (s, 0, 0), (0, 1, 0), "handle", long=0.36)
            else:
                box(P(fx, y0 + w / 2, (0.34 + zt) / 2), (0.06, w - 0.05, zt - 0.4), wood, bevel=0.01, segments=1)
                pull(P(fx + s * 0.03, y0 + (0.2 if j else w - 0.2), zt - 0.5), (s, 0, 0), (0, 0, 1), "handle", long=0.36)
    for s in (-1, 1):
        box(P(x + s * (TW / 2 - 0.24), gy + TL / 2 - 0.3, zt / 2), (0.24, 0.24, zt), wood, bevel=0.02, segments=1)
        box(P(x + s * (TW / 2 - 0.24), (c1_ + gy + TL / 2) / 2, zt - 0.2), (0.12, gy + TL / 2 - c1_, 0.4), wood)
    box(P(x, gy + TL / 2 - 0.3, zt - 0.2), (TW - 0.6, 0.12, 0.4), wood)
    box(P(x, (c1_ + gy + TL / 2 - 0.2) / 2, 0.6), (TW - 0.5, gy + TL / 2 - c1_ - 0.2, 0.08), wood)
    if rng.random() < 0.8:
        folded(P(x, gy + TL / 2 - 1.1, 0.64 + 0.24), (1.1, 0.8, 0.48), "towel", folds=3)
    pad(P(x, gy, TOP - 0.19), (TW + 0.06, TL + 0.06, 0.3), "pad", r=0.13, puff=0.04, corner=4, piping="piping")


for k, (x, gy) in enumerate(TABLES):
    if k % 2 == 0:
        lift_table(x, gy)
    else:
        wood_table(x, gy, "woodPale" if k % 4 == 1 else "wood")
    # (A towel folded at its head, now and then.)
    if rng.random() < 0.5:
        folded(P(x + 0.1, gy - TL / 2 + 2.0, TOP + 0.11), (1.3, 0.8, 0.2), "towel", rot=Matrix.Rotation(0.12, 3, "Z"), folds=2)
    # His place on it: sat on its near end, facing the cameras.
    place(x, gy + TL / 2 - 0.55, TOP, math.pi / 2, "table")
    # A trainer's: at its side.
    place(x + 2.2, gy + 1.0, 0.0, math.pi, "trainer")
    # (The stool's, turned to the table: its seat's top.)
    stool(x - 2.2, gy - 1.6)
    place(x - 2.2, gy - 1.6, 2.06, 0.0, "stool")

# THE TRAINERS' MACHINES on their carts, by the tables' heads: a gray unit
# with its leads, a white one on a stand of its own.


def unit_cart(x, gy):
    for sx in (-1, 1):
        for sy in (-1, 1):
            cylinder(P(x + sx * 0.55, gy + sy * 0.5, 0.1), 0.1, 0.08, "frame", n=8, axis=(1, 0, 0))
    box(P(x, gy, 0.25), (1.3, 1.2, 0.1), "unitDark")
    box(P(x, gy, 1.65), (0.3, 0.3, 2.7), "unitDark")
    box(P(x, gy, 3.05), (1.4, 1.2, 0.1), "unitDark")
    box(P(x, gy, 3.45), (1.25, 1.0, 0.7), "unitDark", bevel=0.06, segments=2)
    box(P(x, gy + 0.3, 3.85), (1.25, 0.4, 0.12), "unitAccent", bevel=0.03, segments=1)
    face([P(x - 0.45, gy + 0.505, 3.2), P(x + 0.45, gy + 0.505, 3.2), P(x + 0.45, gy + 0.505, 3.7), P(x - 0.45, gy + 0.505, 3.7)], "deviceScreen", normal=(0, -1, 0))
    for s in (-0.3, 0.0, 0.3):
        tube([P(x + s, gy + 0.5, 3.2), P(x + s * 1.3, gy + 0.75, 2.6), P(x + s * 1.5, gy + 0.6, 1.6)], 0.025, "frame", n=6)


def unit_stand(x, gy):
    for k in range(5):
        a = 2 * math.pi * k / 5
        e = (x + math.cos(a) * 0.8, gy + math.sin(a) * 0.8)
        beam(P(x, gy, 0.3), P(e[0], e[1], 0.18), 0.1, "unit")
        cylinder(P(e[0], e[1], 0.09), 0.08, 0.08, "frame", n=8, axis=(1, 0, 0))
    cylinder(P(x, gy, 1.7), 0.09, 2.8, "unit", n=10)
    box(P(x, gy, 3.6), (0.8, 0.65, 1.4), "unit", bevel=0.1, segments=2)
    face([P(x - 0.3, gy + 0.33, 3.6), P(x + 0.3, gy + 0.33, 3.6), P(x + 0.3, gy + 0.33, 4.1), P(x - 0.3, gy + 0.33, 4.1)], "deviceScreen", normal=(0, -1, 0))
    box(P(x, gy + 0.45, 3.1), (0.3, 0.3, 0.25), "unitDark")


unit_cart(-4.5, -10.6)
unit_stand(2.5, -10.4)
unit_cart(9.5, -1.0)


# THE RECLINERS by the cart of boots: gray, high-backed, their footrests
# down.
def recliner(x, gy, yaw):
    """A recliner, turned `yaw` (the game's: the way he faces in it)."""
    R = Matrix.Rotation(-yaw, 3, "Z")
    c = Vector(P(x, gy, 0))

    def at(u, v, z):
        # (u forward, the way he faces; v across.)
        return tuple(c + R @ Vector((u, -v, z)))

    B = R @ Matrix.Rotation(math.radians(-14), 3, "Y")
    upright = lambda t: facing(R @ Matrix.Rotation(math.radians(-14), 3, "Y") @ Vector((1, 0, 0)), B @ Vector((0, 0, 1)))
    box(at(-0.05, 0.0, 0.62), (2.3, 2.3, 0.8), "padGray", rot=R, bevel=0.1, segments=2)
    pad(at(0.12, 0.0, 1.24), (2.3, 2.1, 0.62), "padGray", rot=R, r=0.22, puff=0.09, corner=4)
    # (Its back in three rolls, the top one the head's; behind them its shell.)
    base = Vector(at(-1.0, 0.0, 1.3))
    box(tuple(base + B @ Vector((-0.22, 0, 1.35))), (0.3, 2.4, 2.9), "padGray", rot=B, bevel=0.12, segments=2)
    for z, h in ((0.55, 1.0), (1.5, 0.95), (2.42, 0.95)):
        pad(tuple(base + B @ Vector((0.08, 0, z))), (2.2, h, 0.42), "padGray", rot=upright(z), r=0.2, puff=0.14, corner=4)
    for s in (-1, 1):
        box(at(-0.05, s * 1.32, 1.0), (2.5, 0.42, 1.5), "padGray", rot=R, bevel=0.1, segments=2)
        pad(at(-0.02, s * 1.32, 1.86), (2.6, 0.62, 0.3), "padGray", rot=R, r=0.15, puff=0.05, corner=4)
    # (Its footrest, folded in under its front.)
    pad(at(1.24, 0.0, 0.72), (2.0, 0.8, 0.2), "padGray", rot=facing(R @ Vector((1, 0, 0))), r=0.1, puff=0.04)
    box(at(0.0, 0.0, 0.1), (2.2, 2.2, 0.2), "frame", rot=R)
    place(x, gy, 1.55, yaw, "recliner")


for gy in (6.5, 11.0):
    recliner(X1 - 3.6, gy, math.pi)
# The cart of boots between them: a wood cart, the unit on it, its screen;
# the sleeves laid over its side.
BX, BY = X1 - 3.4, 8.75
box(P(BX, BY, 1.4), (1.8, 1.4, 2.4), "woodPale", bevel=0.03, segments=1)
for sx in (-0.75, 0.75):
    for sy in (-0.55, 0.55):
        cylinder(P(BX + sx, BY + sy, 0.1), 0.1, 0.08, "frame", n=8, axis=(1, 0, 0))
box(P(BX, BY, 3.2), (1.0, 1.1, 1.2), "device", bevel=0.08, segments=2)
face([P(BX - 0.51, BY - 0.45, 2.85), P(BX - 0.51, BY + 0.45, 2.85), P(BX - 0.51, BY + 0.45, 3.6), P(BX - 0.51, BY - 0.45, 3.6)], "deviceScreen", normal=(-1, 0, 0))
for s in (-0.3, 0.3):
    tube([P(BX - 0.3, BY + s, 2.7), P(BX - 0.6, BY + s * 1.4, 2.0), P(BX - 0.7, BY + s * 1.6, 1.0)], 0.18, "sleeve", n=10)
place(BX - 1.4, BY, 0.0, 0.0, "cart")

# THE MAT to stretch on, foam rollers by it, the big balls in the corner, a
# bag and shoes somebody left by it.
MX, MY = -13.5, 10.0
for s in (-1, 1):
    box(P(MX + s * 1.76, MY, 0.08), (3.48, 4.2, 0.16), "mat", bevel=0.04, segments=2)
for k in range(3):
    lathe(P(MX - 5.25, MY - 1.2 + 1.2 * k, 0.3), [(0.12, 0), (0.29, 0), (0.3, 0.03), (0.3, 1.87), (0.29, 1.9), (0.12, 1.9)], "roller" if k else "ball", n=16, axis=(1, 0, 0))
place(MX, MY, 0.16, math.pi / 2, "mat")


def ball(c, r, mat):
    lathe(c, [(r * math.sin(t), -r * math.cos(t)) for t in (math.pi * k / 9 for k in range(10))], mat, n=20)


ball(P(-5.6, 12.9, 1.05), 1.05, "ball")
ball(P(-3.3, 13.0, 0.9), 0.9, "ballB")
duffel(P(-9.7, 12.7, 0.0), 0.15, "bag", "strap")
shoes(P(-10.2, 11.2, 0.0), -0.5, "shoe", accent="ball")
shoes(P(14.9, 5.2, 0.0), 2.7, "shoeB")

# The bins.
for bx, by in ((X1 - 3.4, -13.1), (-1.4, 13.1)):
    lathe(P(bx, by, 0.0), [(0.62, 0), (0.74, 2.35), (0.8, 2.38), (0.8, 2.48), (0.7, 2.48), (0.6, 0.9)], "bin", n=16, caps=(True, True))

# ---- the light ---------------------------------------------------------------
room = finish("training")
TEAM = {"mat": "#12633a", "courtPaint": "#12633a", "gymPad": "#0f4a2c", "pad": "#0f5a33", "accent": "#0f4a2c", "mural": "#0f4a2c", "padLogo": "#0f5a33"}
materials(room, TEAM)
# The lights in the ceiling, as they are.
for i, (x, gy) in enumerate(LIGHTS):
    area(f"light{i}", P(x, gy, H - 0.15), (1.8, 3.8), 34.0, (1.0, 0.98, 0.95), (0, 0, 0))
# The court's, high over it: the light through the window is theirs.
for i, (x, gy) in enumerate((x, gy) for x in (-26.0, -9.0, 9.0, 26.0) for gy in (-24.0, -44.0, -64.0)):
    area(f"court{i}", P(x, gy, 26.0), (8.0, 3.0), 300.0, (0.97, 0.98, 1.0), (0, 0, 0))
world((0.02, 0.02, 0.022), 1.0)

# THE PICTURES, to put by the films.
CAMS = {
    "wide": (P(-18, 12.5, 7.6), P(4, -6, 2.6), 70),
    "tables": (P(-1, 12.5, 5.8), P(-1, -8, 3.2), 62),
    "tubs": (P(-6, 2, 6.0), P(-18, -9, 2.8), 60),
    "boots": (P(4, 9, 5.5), P(18, 9, 2.4), 58),
    "bench": (P(8, -1, 5.4), P(20, -4, 3.6), 60),
    "window": (P(6, 4, 5.6), P(-2, -30, 5.0), 55),
}
previews(CAMS, "training")

# THE GAME'S ROOM (EXPORT): see roomkit. Its anchors: its walls, its
# ceiling, the window's sill and head and ends, the tables' top.
ANCHORS = [X0, X1, GY0, GY1, H, SILL, HEAD, W0, W1, TOP]
if EXPORT:
    # (The court through the window: seen from afar, its light kept coarser.)
    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS, fine=lambda c: 0.3 if -c.y < GY0 - THICK - 0.1 else 1)
