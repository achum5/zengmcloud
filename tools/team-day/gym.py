# A TOOL, not part of the game: the team's practice gym, for the team's day
# in 3D (see src/ui/views/LiveGame/court3d/teamDay/) - as the reference
# photos have it (the project's team-day/refs/practice-gym/): one court in a
# tall hall, its floor wood out to the walls; pads in the team's color round
# the foot of the walls, white panels over them, a band of windows high on
# the two long walls; white steel overhead - trusses across the hall, the
# roof's deck on them, round ducts hung under, rows of long lights; the
# scoreboard and the team's name on the far wall, its banners either side,
# its logo on an end wall, offices behind glass on the other; along the far
# sideline its chairs, a table of water, a whiteboard on wheels, racks of
# balls.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on when the game draws it.
# The court itself (its lines, its paint), the baskets and the men are the
# game's own, drawn in it - so it is built in the court's own feet:
#
#   x along the court (0 to 94), the game's y across it (0 the far sideline
#   to 50 the near one, where the cameras are) - Blender's y is the game's
#   turned round - z up from the floor.
#
#   python runbpy.py tools/team-day/gym.py -- <out dir>
#     PREVIEW=wide,far,end: Cycles pictures of it in a team's colors
#     EXPORT=public/img/team-day/gym.bin: the game's room (see roomkit)
#     GAME=1 (EXPORT=public/img/team-day/gym-game.bin): the same hall set
#       out for a scrimmage played in it (see court3d/teamDay/gymGame.ts):
#       along the far sideline the two benches' folding chairs where the
#       game sits its men (geometry.ts seatSpot), a folding scorer's table
#       between them, a water table by each bench - its practice things
#       (the chairs, the board, the racks) moved out of their way.
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(47)
GAME = bool(os.environ.get("GAME"))

# THE MATERIALS (see gymScene.ts GYM_STYLE for their colors in the game):
# the team's own - the pads - as a dark team's would be, for the bake.
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("floor", "#c79f66", 0.22, None),
    ("pad", "#1b2433", 0.6, None),
    ("padTrim", "#0f1012", 0.6, None),
    ("wall", "#e6e5e0", 0.8, None),
    ("panel", "#d9d7d0", 0.85, None),
    ("seam", "#9a9993", 0.8, None),
    ("steel", "#e9e9e6", 0.5, None),
    ("deck", "#d2d2ce", 0.7, None),
    ("duct", "#b4b8bd", 0.3, None),
    ("fixture", "#cfd0d2", 0.5, None),
    ("lightStrip", "#ffffff", 0.5, ("#f6f8ff", 14.0)),
    ("window", "#ffffff", 0.5, ("#dce9ff", 5.0)),
    ("mullion", "#2b2d31", 0.5, None),
    ("glass", "#27323b", 0.08, None),
    ("door", "#3a3d42", 0.5, None),
    ("exitSign", "#ffffff", 0.5, ("#ff3b2f", 4.0)),
    ("scoreboard", "#0b0c0e", 0.5, None),
    ("screen", "#08090b", 0.3, None),
    ("plate", "#101114", 0.5, None),
    ("banner", "#d8d8d4", 0.9, None),
    ("wallLogo", "#e6e5e0", 0.8, None),
    ("board", "#f6f6f3", 0.25, None),
    ("chair", "#15161a", 0.55, None),
    ("chairFrame", "#8d9095", 0.3, None),
    ("ball", "#c2622b", 0.6, None),
    ("rack", "#26272b", 0.4, None),
    ("table", "#d6d5d0", 0.5, None),
    ("cooler", "#e8701e", 0.4, None),
    ("towel", "#f1f0ec", 0.95, None),
    ("speaker", "#141517", 0.6, None),
]
set_materials(MATS)

# THE HALL (x; the game's y; feet): its walls, how high its roof is, the
# pads' tops, the windows' band, the trusses' two chords.
X0, X1 = -20.0, 114.0
GY0, GY1 = -12.0, 76.0
H = 31.0
PAD = 8.0
WIN0, WIN1 = 21.0, 27.2
CHORD0, CHORD1 = 27.0, 30.55
MID = ((X0 + X1) / 2, (GY0 + GY1) / 2)

# THE LIGHTS OVERHEAD: long ones, each along x, in rows across the hall -
# where the first is, how far apart, half of each one's size, how high its
# face, how many each way. (The game has them from the room's anchors, for
# their glints in the floor.)
LX0, LY0 = -8.0, -5.0
LDX, LDY = 12.0, 9.5
LHX, LHY = 2.0, 0.42
LZ = 25.4
LNX, LNY = 10, 9


FAR = Run((X0, GY0), (X1, GY0), MID)
NEAR = Run((X1, GY1), (X0, GY1), MID)
LEFT = Run((X0, GY1), (X0, GY0), MID)
RIGHT = Run((X1, GY0), (X1, GY1), MID)
WALLS = [FAR, RIGHT, NEAR, LEFT]

# ---- the floor -------------------------------------------------------------
face([P(X0, GY0, 0), P(X1, GY0, 0), P(X1, GY1, 0), P(X0, GY1, 0)], "floor", normal=(0, 0, 1))

# ---- the walls -------------------------------------------------------------
PAD_W = 4.0
for run in WALLS:
    windows = run in (FAR, NEAR)
    top = WIN0 if windows else H
    L = run.L
    # The wall itself, over the pads; its panels' seams.
    run.quad(0, -L / 2, L / 2, 0, PAD + 0.3, "padTrim")
    run.quad(0, -L / 2, L / 2, PAD + 0.3, top, "wall")
    n = round(L / 8)
    for i in range(1, n):
        v = -L / 2 + L * i / n
        run.quad(0.012, v - 0.02, v + 0.02, PAD + 0.6, top - 0.5, "seam")
    for z in (PAD + 0.6, (PAD + top) / 2 + 0.2, top - 0.5):
        run.quad(0.012, -L / 2, L / 2, z - 0.02, z + 0.02, "seam")
    # The pads: one every four feet, a gap between; a rail along their
    # tops.
    n = round(L / PAD_W)
    w = L / n
    for i in range(n):
        v = -L / 2 + w * (i + 0.5)
        box(run.at(0.14, v, PAD / 2 + 0.2), (0.26, w - 0.05, PAD - 0.4), "pad", rot=run.R)
    box(run.at(0.1, 0, PAD + 0.1), (0.3, L, 0.12), "padTrim", rot=run.R)
    if windows:
        # The band of windows: frosted panes between mullions, a rail
        # across the middle of them; the wall on up to the roof.
        box(run.at(0.15, 0, WIN0 - 0.2), (0.5, L, 0.4), "steel", rot=run.R)
        run.quad(0.05, -L / 2, L / 2, WIN0, WIN1, "window")
        n = round(L / 4.5)
        for i in range(n + 1):
            v = -L / 2 + L * i / n
            box(run.at(0.12, v, (WIN0 + WIN1) / 2), (0.18, 0.16, WIN1 - WIN0), "mullion", rot=run.R)
        box(run.at(0.12, 0, (WIN0 + WIN1) / 2), (0.18, L, 0.14), "mullion", rot=run.R)
        box(run.at(0.15, 0, WIN1 + 0.2), (0.5, L, 0.4), "steel", rot=run.R)
        run.quad(0, -L / 2, L / 2, WIN1, H, "wall")

# The columns the trusses stand on, down the two long walls.
TRUSS_X = [X0 + 6 + 12.0 * i for i in range(11)]
for x in TRUSS_X:
    for gy in (GY0 + 0.45, GY1 - 0.45):
        box(P(x, gy, (PAD + 0.3 + CHORD0) / 2), (0.7, 0.7, CHORD0 - PAD - 0.3), "steel")

# THE FAR WALL: the scoreboard; the team's name on a sign across the pads
# under it; its banners either side, hung from a bar (each a group: only
# the ones the team has are there).
SCORE = slot("screen", 0, 512, 256)
box(FAR.at(0.3, 0, 15.2), (0.5, 9.4, 4.9), "scoreboard", rot=FAR.R, bevel=0.04, segments=1)
FAR.pic(0.56, 0, 15.2, 9.0, 4.5, "screen", SCORE)
NAME = slot("plate", 0, 1024, 112)
box(FAR.at(0.32, 0, 5.2), (0.12, 26.4, 3.1), "plate", rot=FAR.R)
FAR.pic(0.39, 0, 5.2, 26.0, 2.85, "plate", NAME)
BW, BH = 3.6, 5.6
BANNERS = [slot("banner", i, 128, 200) for i in range(10)]
for i, r in enumerate(BANNERS):
    k = i // 2
    v = (1 if i % 2 == 0 else -1) * (10.5 + 5.0 * k)
    with group(i + 1):
        beam(FAR.at(0.45, v - BW / 2 - 0.15, 19.3), FAR.at(0.45, v + BW / 2 + 0.15, 19.3), 0.07, "chairFrame")
        FAR.pic(0.42, v, 19.25 - BH / 2, BW, BH, "banner", r)

# THE RIGHT END: the team's logo, big on the wall.
RIGHT.pic(0.03, 0, 17.5, 15.0, 15.0, "wallLogo", None)

# THE LEFT END: offices behind glass over the doors, a rail along the foot
# of the glass; two pairs of doors, the sign over each.
box(LEFT.at(0.2, 0, 13.0), (0.5, 60, 0.5), "steel", rot=LEFT.R)
LEFT.quad(0.06, -30, 30, 13.25, 20.5, "glass")
for i in range(13):
    v = -30 + 5.0 * i
    box(LEFT.at(0.14, v, 16.9), (0.2, 0.18, 7.3), "mullion", rot=LEFT.R)
box(LEFT.at(0.14, 0, 20.6), (0.2, 60.2, 0.2), "mullion", rot=LEFT.R)
for v in (-22.0, 22.0):
    box(LEFT.at(0.2, v, 3.6), (0.34, 6.6, 7.2), "mullion", rot=LEFT.R)
    for s in (-1, 1):
        box(LEFT.at(0.3, v + s * 1.6, 3.55), (0.2, 3.0, 6.9), "door", rot=LEFT.R)
        box(LEFT.at(0.42, v + s * 0.3, 3.4), (0.08, 0.1, 0.9), "chairFrame", rot=LEFT.R)
        LEFT.quad(0.41, v + s * 1.6 - 0.5, v + s * 1.6 + 0.5, 4.2, 6.2, "glass")
    box(LEFT.at(0.3, v, 8.9), (0.22, 1.5, 0.6), "exitSign", rot=LEFT.R)

# ---- overhead --------------------------------------------------------------
face([P(X0, GY0, H), P(X1, GY0, H), P(X1, GY1, H), P(X0, GY1, H)], "deck", normal=(0, 0, -1))
# The trusses across the hall: two chords, the web between them.
PANELS = 20
for x in TRUSS_X:
    a, b = GY0 + 0.3, GY1 - 0.3
    beam(P(x, a, CHORD0), P(x, b, CHORD0), 0.36, "steel")
    beam(P(x, a, CHORD1), P(x, b, CHORD1), 0.36, "steel")
    step = (b - a) / PANELS
    for i in range(PANELS):
        g0, g1 = a + step * i, a + step * (i + 1)
        lo, hi = (CHORD0, CHORD1) if i % 2 == 0 else (CHORD1, CHORD0)
        beam(P(x, g0, lo), P(x, g1, hi), 0.2, "steel")
# The joists along the hall on them, under the deck.
for i in range(12):
    gy = GY0 + 4 + (GY1 - GY0 - 8) * i / 11
    beam(P(X0, gy, H - 0.22), P(X1, gy, H - 0.22), 0.22, "steel", h=0.44)
# The ducts: round, hung under the trusses between two rows of lights, a
# vent every so often.
for gy in (LY0 + LDY * 1.5, LY0 + LDY * 7.5):
    cylinder(P((X0 + X1) / 2, gy, 23.6), 1.25, X1 - X0 - 8, "duct", n=18, axis=(1, 0, 0))
    for x in TRUSS_X:
        for s in (-1, 1):
            beam(P(x, gy + s * 1.0, 24.3), P(x, gy + s * 1.0, CHORD0), 0.06, "fixture")
    for k in range(10):
        box(P(X0 + 12 + 12.0 * k, gy, 22.36), (2.2, 1.2, 0.16), "fixture")
# The lights: each a long housing, its face lit, hung on two rods.
for i in range(LNX):
    for j in range(LNY):
        x, gy = LX0 + LDX * i, LY0 + LDY * j
        box(P(x, gy, LZ + 0.16), (LHX * 2 + 0.2, LHY * 2 + 0.2, 0.3), "fixture")
        face([P(x - LHX, gy - LHY, LZ), P(x + LHX, gy - LHY, LZ), P(x + LHX, gy + LHY, LZ), P(x - LHX, gy + LHY, LZ)], "lightStrip", normal=(0, 0, -1))
        for s in (-1, 1):
            beam(P(x + s * 1.5, gy, LZ + 0.3), P(x + s * 1.5, gy, CHORD0), 0.04, "fixture")
# Speakers, hung in pairs.
for x in (17.0, 77.0):
    for gy in (6.0, 44.0):
        box(P(x, gy, 24.4), (1.6, 2.2, 2.6), "speaker", rot=Matrix.Rotation(math.radians(18 if gy < 25 else -18), 3, "X"))
        beam(P(x, gy, 25.6), P(x, gy, CHORD0), 0.05, "fixture")

# ---- along the far sideline ------------------------------------------------
SPOTS = []
SPOT_KINDS = ["chair", "coach", "drinks", "board"]
SEAT_Z = 1.5


def chair(x, gy):
    """A padded folding chair facing the court."""
    box(P(x, gy, SEAT_Z - 0.08), (1.45, 1.4, 0.16), "chair", bevel=0.04, segments=1)
    box(P(x, gy - 0.78, SEAT_Z + 1.05), (1.45, 0.14, 1.25), "chair", rot=Matrix.Rotation(math.radians(-9), 3, "X"), bevel=0.04, segments=1)
    for sx in (-0.66, 0.66):
        beam(P(x + sx, gy + 0.62, 0), P(x + sx, gy - 0.72, SEAT_Z - 0.16), 0.07, "chairFrame")
        beam(P(x + sx, gy - 0.62, 0), P(x + sx, gy + 0.62, SEAT_Z - 0.16), 0.07, "chairFrame")
        beam(P(x + sx, gy - 0.72, SEAT_Z - 0.16), P(x + sx, gy - 0.95, SEAT_Z + 1.6), 0.07, "chairFrame")
    SPOTS.append({"x": x, "y": -gy, "z": SEAT_Z, "angle": -math.pi / 2, "kind": "chair"})


def water(tx, ty):
    """The table of water: two coolers, cups, towels."""
    box(P(tx, ty, 2.42), (6.0, 2.5, 0.12), "table")
    for sx in (-2.7, 2.7):
        for sy in (-1.0, 1.0):
            beam(P(tx + sx, ty + sy, 0), P(tx + sx, ty + sy, 2.36), 0.09, "chairFrame")
    for sx in (-1.9, -0.4):
        cylinder(P(tx + sx, ty - 0.2, 3.3), 0.62, 1.64, "cooler", n=14)
        cylinder(P(tx + sx, ty - 0.2, 4.18), 0.66, 0.14, "towel", n=14)
        box(P(tx + sx, ty + 0.48, 2.78), (0.16, 0.2, 0.16), "towel")
    for k in range(3):
        cylinder(P(tx + 0.9 + 0.3 * k, ty + 0.6, 2.48 + 0.3), 0.11, 0.6, "towel", n=8, r2=0.14)
    for k in range(3):
        box(P(tx + 2.1, ty - 0.1, 2.56 + 0.17 * k), (1.1, 0.8, 0.16), "towel", bevel=0.05, segments=1)


def whiteboard(bx, by):
    """The whiteboard on wheels, a play drawn up on it."""
    board = slot("board", 0, 384, 256)
    box(P(bx, by, 4.6), (6.3, 0.14, 4.3), "chairFrame", bevel=0.03, segments=1)
    f = face([P(bx - 3.0, by + 0.08, 2.6), P(bx + 3.0, by + 0.08, 2.6), P(bx + 3.0, by + 0.08, 6.6), P(bx - 3.0, by + 0.08, 6.6)], "board", normal=(0, -1, 0))
    picture(f, board, lambda co: ((co.x - (bx - 3.0)) / 6.0, (6.6 - co.z) / 4.0))
    for sx in (-2.9, 2.9):
        beam(P(bx + sx, by, 0.3), P(bx + sx, by, 2.5), 0.1, "chairFrame")
        beam(P(bx + sx, by - 1.0, 0.3), P(bx + sx, by + 1.0, 0.3), 0.1, "chairFrame")
        for sy in (-1.0, 1.0):
            cylinder(P(bx + sx, by + sy, 0.14), 0.14, 0.1, "rack", n=10, axis=(1, 0, 0))
    SPOTS.append({"x": bx + 1.0, "y": -(by + 3.0), "z": 0.0, "angle": math.pi / 2, "kind": "board"})


# THE BENCHES FOR A SCRIMMAGE (GAME): as the game has its arena's (see
# geometry.ts) - each squad's fifteen chairs a seat apart along the far
# sideline, the first team's from out past its baseline in toward the
# middle, the second's from a few seats past the table out past its own -
# where it sits its men, facing the court; the scorer's table between them
# (two folding tables end to end, skirted in the team's color, the two
# working it sat behind - crew.ts TABLE_SEATS); a table of water by each
# bench, toward the table.
BENCH_SEATS, SEAT_GAP, BENCH_END, BENCH_Y = 15, 2.0, 26.4, -8.6
BENCH_LEN = BENCH_SEATS * SEAT_GAP + 0.6
COURT_W = 94.0


def bench_start(t):
    return BENCH_END - BENCH_LEN if t == 0 else COURT_W - BENCH_END


if GAME:
    for t in (0, 1):
        for i in range(BENCH_SEATS):
            chair(bench_start(t) + 0.78 + i * SEAT_GAP, BENCH_Y + 1.0)
    # The scorer's table: its face toward the court at TY0, its top as high
    # as the water's; a skirt down its face and its ends.
    SX0, SX1, TY0, TD, TZ = 39.0, 55.0, -5.0, 2.5, 2.42
    TYM = TY0 - TD / 2
    box(P((SX0 + SX1) / 2, TYM, TZ), (SX1 - SX0, TD, 0.12), "table")
    for x in (SX0 + 0.4, (SX0 + SX1) / 2 - 0.3, (SX0 + SX1) / 2 + 0.3, SX1 - 0.4):
        for sy in (-1.0, 1.0):
            beam(P(x, TYM + sy, 0), P(x, TYM + sy, TZ - 0.06), 0.09, "chairFrame")
    box(P((SX0 + SX1) / 2, TY0 - 0.04, (TZ + 0.3) / 2), (SX1 - SX0 + 0.06, 0.05, TZ - 0.32), "plate")
    for x in (SX0 - 0.02, SX1 + 0.02):
        box(P(x, TYM, (TZ + 0.3) / 2), (0.05, TD, TZ - 0.32), "plate")
    # On it: the clock's console, a laptop, a ball.
    box(P(46.0, TYM + 0.2, TZ + 0.2), (1.6, 0.9, 0.28), "speaker", bevel=0.03, segments=1)
    box(P(49.6, TYM + 0.3, TZ + 0.08), (1.3, 0.9, 0.04), "rack")
    box(P(49.6, TYM - 0.15, TZ + 0.5), (1.3, 0.04, 0.85), "rack", rot=Matrix.Rotation(math.radians(-12), 3, "X"))
    for x in (44.8, 49.2):
        chair(x, -8.0)
    water(30.5, -7.4)
    water(63.5, -7.4)
    whiteboard(-12.5, -6.6)
else:
    for i in range(14):
        chair(34.0 + 2.0 * i, -5.6)
    # (Where the head coach stands, at the sideline in front of them.)
    SPOTS.append({"x": 47.0, "y": -1.6, "z": 0.0, "angle": -math.pi / 2, "kind": "coach"})
    TX, TY = 70.0, -7.4
    water(TX, TY)
    SPOTS.append({"x": TX - 1.1, "y": -(TY + 2.6), "z": 0.0, "angle": math.pi / 2, "kind": "drinks"})
    whiteboard(25.0, -6.6)


def ball(c, r=0.39):
    made = bmesh.ops.create_uvsphere(bm, u_segments=12, v_segments=7, radius=r, matrix=Matrix.Translation(Vector(c)))
    for f in {f for v in made["verts"] for f in v.link_faces}:
        f.material_index = MAT_ID["ball"]


def rack(x, gy):
    """A cart of balls: two rails a tier, two tiers, on casters."""
    for sx in (-2.1, 2.1):
        for sy in (-0.42, 0.42):
            beam(P(x + sx, gy + sy, 0.2), P(x + sx, gy + sy, 3.5), 0.07, "rack")
            cylinder(P(x + sx, gy + sy, 0.1), 0.1, 0.08, "rack", n=8, axis=(0, 1, 0))
    for z in (1.25, 2.75):
        for sy in (-0.3, 0.3):
            beam(P(x - 2.1, gy + sy, z), P(x + 2.1, gy + sy, z), 0.05, "rack")
        for k in range(5):
            if rng.random() < 0.85:
                ball(P(x - 1.66 + 0.83 * k, gy, z + 0.3))


if GAME:
    # (Out past the benches, the far corners.)
    rack(106.5, -6.8)
    rack(-12.0, 68.5)
    ball(P(103.4, -8.0, 0.39))
    ball(P(-8.6, 69.6, 0.39))
else:
    rack(9.0, -6.8)
    rack(85.0, -6.8)
    # (A ball or two left by the racks.)
    ball(P(12.9, -7.6, 0.39))
    ball(P(81.2, -8.3, 0.39))

# ---- the light --------------------------------------------------------------
room = finish("gym")
TEAM = {"pad": "#7a1f2b", "plate": "#7a1f2b"}
materials(room, TEAM)
# Its own: the rows of lights, a few big ones in the bake for all of them
# (a wash from overhead, as they are together).
for i in range(5):
    for j in range(4):
        x = X0 + (X1 - X0) * (i + 0.5) / 5
        gy = GY0 + (GY1 - GY0) * (j + 0.5) / 4
        area(f"bay{i}{j}", P(x, gy, LZ - 0.1), (18.0, 12.0), 120.0, (1.0, 0.98, 0.95), (0, 0, 0))
# The day outside, in at the windows ("cove" lights: the game has them by
# themselves, for a gym with its lights off).
for run, name in ((FAR, "far"), (NEAR, "near")):
    at = run.at(0.6, 0, (WIN0 + WIN1) / 2)
    area(f"sky-{name}", at, (WIN1 - WIN0 - 0.4, run.L - 2), 260.0, (0.86, 0.92, 1.0), tuple((run.R @ Matrix.Rotation(-math.pi / 2, 3, "Y")).to_euler()), cove=True)
world((0.012, 0.012, 0.014), 1.0)

# THE PICTURES, to put by the photos.
CAMS = {
    "wide": (P(-12, 70, 20), P(50, 14, 4), 62),
    "far": (P(47, 62, 6.5), P(47, -10, 9), 60),
    "end": (P(4, 30, 6), P(110, 22, 12), 58),
    "left": (P(90, 30, 6), P(-18, 22, 11), 58),
    "bench": (P(58, 12, 5.5), P(48, -8, 3.5), 50),
    "roof": (P(47, 60, 4), P(47, 10, 30), 70),
    # (A scrimmage's: the benches and the table, from over the floor.)
    "benches": (P(47, 42, 14), P(47, -8, 1.5), 84),
}
previews(CAMS, "gym")

# THE GAME'S ROOM (EXPORT): see roomkit. Its anchors: the hall's walls and
# height, the pads' tops, the windows' band, and the lights overhead (the
# first one's place, how far apart, half its size, its height, how many).
ANCHORS = [X0, X1, GY0, GY1, H, PAD, WIN0, WIN1, LX0, LY0, LDX, LDY, LHX, LHY, LZ, LNX, LNY]
if EXPORT:
    # (The banners - a group each - are hung only for a team that has them:
    # none of them in the wall's light.)
    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS, ghost_from=1)
