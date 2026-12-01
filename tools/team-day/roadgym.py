# A TOOL, not part of the game: a college's gym the team practices in on
# the road, for the team's day in 3D (see src/ui/views/LiveGame/court3d/
# teamDay/) - as the road-trip film has it (the project's
# team-day/refs/road-trip/: road-practice-college-gym-*, more/p2-road-gym-*):
# a long low hall, its wood floor out to the walls; its block walls painted -
# the school's dark color to over a man's head, a band of its bright one over
# that, white on up to the roof; its name in big letters on the dark, its
# letter painted huge across the far wall; pads behind the baskets; open
# white steel overhead, rows of square lamps hung in it; at one end a level
# of glass over doors. Along the far sideline the visitors' own: chairs,
# their black road cases and bags, water, a whiteboard, racks of balls.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the school's colors and the team's go on when the
# game draws it. The court, its baskets and the men are the game's own, drawn
# in it - so it is built in the court's own feet, as gym.py is (x along the
# court, the game's y across it, 0 the far sideline, z up).
#
#   python runbpy.py tools/team-day/roadgym.py -- <out dir>
#     PREVIEW=wide,far,end: Cycles pictures of it
#     EXPORT=public/img/team-day/roadgym.bin: the game's room (see roomkit)
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(53)

# THE MATERIALS (see roadGymScene.ts ROAD_GYM_STYLE for their colors in the
# game): the school's - the dark, its band, its doors - as a navy and red
# school's, for the bake.
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("floor", "#cfae7e", 0.22, None),
    ("lower", "#1d2a44", 0.75, None),
    ("lowerSeam", "#141d30", 0.8, None),
    ("band", "#a8232b", 0.7, None),
    ("wall", "#e9e8e3", 0.8, None),
    ("seam", "#cfcec8", 0.8, None),
    ("pad", "#1d2a44", 0.6, None),
    ("padTrim", "#0f1012", 0.6, None),
    ("steel", "#ecebe7", 0.5, None),
    ("deck", "#dcdcd8", 0.7, None),
    ("duct", "#b9bdc2", 0.3, None),
    ("fixture", "#d4d5d7", 0.5, None),
    ("lightStrip", "#ffffff", 0.5, ("#f6f8ff", 14.0)),
    ("glass", "#2a3540", 0.08, None),
    ("roomLit", "#ffffff", 0.5, ("#fff6e8", 1.2)),
    ("mullion", "#2b2d31", 0.5, None),
    ("door", "#a8232b", 0.45, None),
    ("doorFrame", "#2b2d31", 0.5, None),
    ("exitSign", "#ffffff", 0.5, ("#ff3b2f", 4.0)),
    ("scoreboard", "#0b0c0e", 0.5, None),
    ("screen", "#08090b", 0.3, None),
    ("plate", "#1d2a44", 0.75, None),
    ("mural", "#e9e8e3", 0.8, None),
    ("muralBand", "#a8232b", 0.7, None),
    ("muralLow", "#1d2a44", 0.75, None),
    ("board", "#f6f6f3", 0.25, None),
    ("chair", "#ecebe6", 0.55, None),
    ("chairFrame", "#8d9095", 0.3, None),
    ("ball", "#c2622b", 0.6, None),
    ("rack", "#26272b", 0.4, None),
    ("table", "#d6d5d0", 0.5, None),
    ("cooler", "#e8701e", 0.4, None),
    ("towel", "#f1f0ec", 0.95, None),
    ("case", "#141517", 0.45, None),
    ("caseTrim", "#3a3b3f", 0.4, None),
    ("bag", "#1f2a52", 0.8, None),
    ("bin", "#5c6066", 0.6, None),
]
set_materials(MATS)

# THE HALL (x; the game's y; feet): its walls, its roof, the top of the dark
# and of the band over it; the steel overhead.
X0, X1 = -16.0, 110.0
GY0, GY1 = -12.0, 68.0
H = 26.0
LOW = 11.0
BAND = 14.0
BEAM = 24.4
MID = ((X0 + X1) / 2, (GY0 + GY1) / 2)

# THE LAMPS OVERHEAD: square-ish panels in rows across the hall (as gym.py's,
# the game has them from the room's anchors, for their glints in the floor).
LX0, LY0 = -9.0, -6.0
LDX, LDY = 11.0, 9.0
LHX, LHY = 1.9, 0.95
LZ = 22.6
LNX, LNY = 11, 9
# (No windows: the band the floor would show them in is over the roof.)
WIN0, WIN1 = H + 10, H + 12

FAR = Run((X0, GY0), (X1, GY0), MID)
NEAR = Run((X1, GY1), (X0, GY1), MID)
LEFT = Run((X0, GY1), (X0, GY0), MID)
RIGHT = Run((X1, GY0), (X1, GY1), MID)
WALLS = [FAR, RIGHT, NEAR, LEFT]

# ---- the floor -------------------------------------------------------------
face([P(X0, GY0, 0), P(X1, GY0, 0), P(X1, GY1, 0), P(X0, GY1, 0)], "floor", normal=(0, 0, 1))

# ---- the walls -------------------------------------------------------------
# Block, painted: the dark to over a man's head, the band, white on up; the
# courses' joints (every other one: an eight-inch block's at sixteen).
for run in WALLS:
    L = run.L
    run.quad(0, -L / 2, L / 2, 0, LOW, "lower")
    run.quad(0, -L / 2, L / 2, LOW, BAND, "band")
    run.quad(0, -L / 2, L / 2, BAND, H, "wall")
    z = 1.333
    while z < LOW - 0.2:
        run.quad(0.01, -L / 2, L / 2, z - 0.02, z + 0.02, "lowerSeam")
        z += 1.333
    z = BAND + 1.333
    while z < H - 0.5:
        run.quad(0.01, -L / 2, L / 2, z - 0.02, z + 0.02, "seam")
        z += 1.333
    # A cove base along the foot of it.
    box(run.at(0.04, 0, 0.2), (0.08, L, 0.4), "padTrim", rot=run.R)


def doors(run, v, z0=0.0, pair=True, sign=True):
    """A steel door (or a pair) in the school's color, in a dark frame, the
    exit sign over it."""
    w = 6.4 if pair else 3.4
    box(run.at(0.12, v, z0 + 3.65), (0.24, w + 0.5, 7.3), "doorFrame", rot=run.R)
    for s in ((-1, 1) if pair else (0,)):
        c = v + s * 1.6
        box(run.at(0.22, c, z0 + 3.55), (0.18, 3.0, 6.9), "door", rot=run.R)
        run.quad(0.32, c - 0.45, c + 0.45, z0 + 4.4, z0 + 6.1, "glass")
        box(run.at(0.36, c - s * 1.1 if pair else c + 1.1, z0 + 3.4), (0.1, 0.12, 1.0), "chairFrame", rot=run.R)
    # (A push bar across each.)
    for s in ((-1, 1) if pair else (0,)):
        box(run.at(0.38, v + s * 1.6, z0 + 3.3), (0.12, 2.5, 0.14), "chairFrame", rot=run.R)
    if sign:
        box(run.at(0.2, v, z0 + 8.0), (0.22, 1.5, 0.6), "exitSign", rot=run.R)


# THE FAR WALL: the school's name on the dark; its letter across the wall,
# dark to white - in three, each the wall's own color under it, so all the
# picture holds is the letter (nothing round it to show at its edges).
NAME = slot("plate", 0, 1024, 112)
FAR.pic(0.03, -22.0, 6.6, 30.0, 3.3, "plate", NAME)
MURAL = slot("mural", 0, 512, 512)
MV, MZ, MS = 22.0, 12.4, 19.0
for z0, z1, mat in ((MZ - MS / 2, LOW, "muralLow"), (LOW, BAND, "muralBand"), (BAND, MZ + MS / 2, "mural")):
    f = FAR.quad(0.03, MV - MS / 2, MV + MS / 2, z0, z1, mat)
    base = Vector(FAR.at(0.03, MV, MZ))

    def at(co, base=base):
        p = Vector(co) - base
        return ((p.dot(FAR.D) + MS / 2) / MS, (MS / 2 - p.z) / MS)

    picture(f, MURAL, at)
doors(FAR, -56.0)
doors(FAR, 56.0)

# THE RIGHT END: pads behind the basket, the scoreboard over them, a door
# in the corner.
for run in (LEFT, RIGHT):
    box(run.at(0.17, 0, 3.6), (0.3, 30.0, 6.4), "pad", rot=run.R, bevel=0.06, segments=1)
    box(run.at(0.1, 0, 6.9), (0.2, 30.4, 0.18), "padTrim", rot=run.R)
SCORE = slot("screen", 0, 512, 256)
box(RIGHT.at(0.3, 0, 15.2), (0.5, 8.6, 4.4), "scoreboard", rot=RIGHT.R, bevel=0.04, segments=1)
RIGHT.pic(0.56, 0, 15.2, 8.2, 4.0, "screen", SCORE)
doors(RIGHT, 30.0, pair=False)

# THE LEFT END: a level of glass over the pads - rooms behind it, lit - a
# rail along its foot; doors either side under it.
LEFT.quad(0.06, -26, 26, 14.6, 21.6, "glass")
LEFT.quad(0.02, -26, 26, 15.2, 21.0, "roomLit")
for i in range(14):
    v = -26 + 4.0 * i
    box(LEFT.at(0.14, v, 18.1), (0.2, 0.18, 7.2), "mullion", rot=LEFT.R)
box(LEFT.at(0.14, 0, 21.7), (0.2, 52.2, 0.2), "mullion", rot=LEFT.R)
box(LEFT.at(0.25, 0, 14.4), (0.5, 52.6, 0.5), "steel", rot=LEFT.R)
for v in (-31.0, 31.0):
    doors(LEFT, v)

# THE NEAR WALL (behind the cameras): doors.
doors(NEAR, -40.0)
doors(NEAR, 40.0, pair=False)

# ---- overhead --------------------------------------------------------------
face([P(X0, GY0, H), P(X1, GY0, H), P(X1, GY1, H), P(X0, GY1, H)], "deck", normal=(0, 0, -1))
# Girders across the hall, deep; joists along it on them, under the deck.
GIRDER_X = [X0 + 2 + 11.0 * i for i in range(12)]
for x in GIRDER_X:
    box(P(x, (GY0 + GY1) / 2, BEAM + 0.8), (0.5, GY1 - GY0, 1.6), "steel")
    box(P(x, (GY0 + GY1) / 2, BEAM + 0.05), (1.1, GY1 - GY0, 0.1), "steel")
for i in range(14):
    gy = GY0 + 3 + (GY1 - GY0 - 6) * i / 13
    beam(P(X0, gy, H - 0.4), P(X1, gy, H - 0.4), 0.18, "steel", h=0.7)
# A duct down the hall, square, a vent off it now and then.
DUCT_Y = LY0 + LDY * 6.5
box(P((X0 + X1) / 2, DUCT_Y, 22.9), (X1 - X0 - 6, 2.6, 1.8), "duct", bevel=0.05, segments=1)
for k in range(9):
    box(P(X0 + 10 + 13.0 * k, DUCT_Y, 21.9), (1.6, 1.6, 0.2), "fixture")
for x in GIRDER_X:
    for s in (-1, 1):
        beam(P(x + 0.6, DUCT_Y + s * 1.0, 23.8), P(x + 0.6, DUCT_Y + s * 1.0, BEAM), 0.05, "fixture")
# The lamps: each a shallow box, its face lit, on two rods.
for i in range(LNX):
    for j in range(LNY):
        x, gy = LX0 + LDX * i, LY0 + LDY * j
        if abs(gy - DUCT_Y) < 2.5:
            continue
        box(P(x, gy, LZ + 0.18), (LHX * 2 + 0.2, LHY * 2 + 0.2, 0.34), "fixture")
        face([P(x - LHX, gy - LHY, LZ), P(x + LHX, gy - LHY, LZ), P(x + LHX, gy + LHY, LZ), P(x - LHX, gy + LHY, LZ)], "lightStrip", normal=(0, 0, -1))
        for s in (-1, 1):
            beam(P(x + s * 1.4, gy, LZ + 0.35), P(x + s * 1.4, gy, H - 0.75), 0.04, "fixture")

# ---- along the far sideline ------------------------------------------------
SPOTS = []
SPOT_KINDS = ["chair", "coach", "drinks", "board"]
SEAT_Z = 1.5


def chair(x, gy):
    """A padded folding chair facing the court, white."""
    box(P(x, gy, SEAT_Z - 0.08), (1.4, 1.35, 0.16), "chair", bevel=0.04, segments=1)
    box(P(x, gy - 0.76, SEAT_Z + 1.05), (1.4, 0.14, 1.2), "chair", rot=Matrix.Rotation(math.radians(-9), 3, "X"), bevel=0.04, segments=1)
    for sx in (-0.64, 0.64):
        beam(P(x + sx, gy + 0.6, 0), P(x + sx, gy - 0.7, SEAT_Z - 0.16), 0.07, "chairFrame")
        beam(P(x + sx, gy - 0.6, 0), P(x + sx, gy + 0.6, SEAT_Z - 0.16), 0.07, "chairFrame")
        beam(P(x + sx, gy - 0.7, SEAT_Z - 0.16), P(x + sx, gy - 0.92, SEAT_Z + 1.58), 0.07, "chairFrame")
    SPOTS.append({"x": x, "y": -gy, "z": SEAT_Z, "angle": -math.pi / 2, "kind": "chair"})


# (Brought out for them, along the wall: a row, a gap, more.)
for i in range(14):
    chair(34.0 + 2.0 * i + (1.2 if i >= 7 else 0.0), -5.6)
SPOTS.append({"x": 47.0, "y": -1.6, "z": 0.0, "angle": -math.pi / 2, "kind": "coach"})


def road_case(x, gy, w, d, h, yaw=0.0):
    """A black road case on casters: ribbed corners, latches, a handle."""
    rot = Matrix.Rotation(yaw, 3, "Z")
    c = Vector(P(x, gy, 0.35 + h / 2))
    box(tuple(c), (w, d, h), "case", rot=rot, bevel=0.06, segments=1)
    for sz in (-1, 1):
        box(tuple(c + Vector((0, 0, sz * (h / 2 - 0.12)))), (w + 0.04, d + 0.04, 0.12), "caseTrim", rot=rot)
    for sx in (-1, 1):
        off = rot @ Vector((sx * (w / 2 - 0.35), -(d / 2 + 0.03), 0.15))
        box(tuple(c + off), (0.26, 0.06, 0.32), "caseTrim", rot=rot)
    for sx in (-1, 1):
        for sy in (-1, 1):
            off = rot @ Vector((sx * (w / 2 - 0.3), sy * (d / 2 - 0.3), -h / 2 - 0.17))
            cylinder(tuple(c + off), 0.17, 0.12, "rack", n=10, axis=tuple(rot @ Vector((0, 1, 0))))


def duffel(x, gy, yaw, k=1.0):
    """A team bag on the floor, zipped, a strap over it."""
    rot = Matrix.Rotation(yaw, 3, "Z")
    c = P(x, gy, 0.55 * k)
    made = bmesh.ops.create_uvsphere(bm, u_segments=12, v_segments=7, radius=1.0, matrix=Matrix.Translation(Vector(c)) @ (rot.to_4x4()) @ Matrix.Diagonal((1.25 * k, 0.6 * k, 0.55 * k, 1.0)))
    for f in {f for v in made["verts"] for f in v.link_faces}:
        f.material_index = MAT_ID["bag"]
    a = Vector(c) + rot @ Vector((-0.6 * k, 0, 0.5 * k))
    b = Vector(c) + rot @ Vector((0.6 * k, 0, 0.5 * k))
    tube([tuple(a), tuple((a + b) / 2 + Vector((0, 0, 0.35 * k))), tuple(b)], 0.05, "caseTrim")


# The visitors' road cases, along the wall past the chairs; their bags.
road_case(68.5, -10.3, 4.2, 2.3, 3.2)
road_case(73.4, -10.3, 4.2, 2.3, 3.2)
road_case(78.0, -10.1, 3.4, 2.0, 2.4, yaw=0.06)
road_case(73.1, -10.3, 3.0, 1.9, 1.6)
for x, gy, yaw in ((31.0, -9.6, 0.3), (32.8, -10.6, -0.2), (62.5, -9.8, 0.1), (64.2, -10.7, 0.6)):
    duffel(x, gy, yaw, 0.95 + rng.random() * 0.1)
# A bin by the door.
cylinder(P(-6.0, -10.6, 1.6), 0.95, 3.2, "bin", n=14)

# The table of water: two coolers, cups, towels.
TX, TY = 86.0, -7.6
box(P(TX, TY, 2.42), (6.0, 2.5, 0.12), "table")
for sx in (-2.7, 2.7):
    for sy in (-1.0, 1.0):
        beam(P(TX + sx, TY + sy, 0), P(TX + sx, TY + sy, 2.36), 0.09, "chairFrame")
for sx in (-1.9, -0.4):
    cylinder(P(TX + sx, TY - 0.2, 3.3), 0.62, 1.64, "cooler", n=14)
    cylinder(P(TX + sx, TY - 0.2, 4.18), 0.66, 0.14, "towel", n=14)
    box(P(TX + sx, TY + 0.48, 2.78), (0.16, 0.2, 0.16), "towel")
for k in range(3):
    cylinder(P(TX + 0.9 + 0.3 * k, TY + 0.6, 2.78), 0.11, 0.6, "towel", n=8, r2=0.14)
for k in range(3):
    box(P(TX + 2.1, TY - 0.1, 2.56 + 0.17 * k), (1.1, 0.8, 0.16), "towel", bevel=0.05, segments=1)
SPOTS.append({"x": TX - 1.1, "y": -(TY + 2.6), "z": 0.0, "angle": math.pi / 2, "kind": "drinks"})

# The whiteboard on wheels.
BX, BY = 22.0, -6.6
BOARD = slot("board", 0, 384, 256)
box(P(BX, BY, 4.6), (6.3, 0.14, 4.3), "chairFrame", bevel=0.03, segments=1)
f = face([P(BX - 3.0, BY + 0.08, 2.6), P(BX + 3.0, BY + 0.08, 2.6), P(BX + 3.0, BY + 0.08, 6.6), P(BX - 3.0, BY + 0.08, 6.6)], "board", normal=(0, -1, 0))
picture(f, BOARD, lambda co: ((co.x - (BX - 3.0)) / 6.0, (6.6 - co.z) / 4.0))
for sx in (-2.9, 2.9):
    beam(P(BX + sx, BY, 0.3), P(BX + sx, BY, 2.5), 0.1, "chairFrame")
    beam(P(BX + sx, BY - 1.0, 0.3), P(BX + sx, BY + 1.0, 0.3), 0.1, "chairFrame")
    for sy in (-1.0, 1.0):
        cylinder(P(BX + sx, BY + sy, 0.14), 0.14, 0.1, "rack", n=10, axis=(1, 0, 0))
SPOTS.append({"x": BX + 1.0, "y": -(BY + 3.0), "z": 0.0, "angle": math.pi / 2, "kind": "board"})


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
            if rng.random() < 0.8:
                ball(P(x - 1.66 + 0.83 * k, gy, z + 0.3))


rack(9.0, -6.8)
rack(95.0, -6.8)
ball(P(12.6, -7.7, 0.39))
ball(P(90.4, -8.4, 0.39))

# ---- the light --------------------------------------------------------------
room = finish("roadgym")
materials(room)
# The rows of lamps: a few big ones in the bake for all of them.
for i in range(5):
    for j in range(4):
        x = X0 + (X1 - X0) * (i + 0.5) / 5
        gy = GY0 + (GY1 - GY0) * (j + 0.5) / 4
        area(f"bay{i}{j}", P(x, gy, LZ - 0.1), (18.0, 14.0), 110.0, (1.0, 0.98, 0.95), (0, 0, 0))
# The rooms behind the glass, lit.
area("upstairs", LEFT.at(1.0, 0, 18.0), (6.0, 50.0), 40.0, (1.0, 0.96, 0.9), tuple((LEFT.R @ Matrix.Rotation(-math.pi / 2, 3, "Y")).to_euler()))
world((0.012, 0.012, 0.014), 1.0)

# THE PICTURES, to put by the film's.
CAMS = {
    "wide": (P(-10, 56, 18), P(50, 10, 4), 62),
    "far": (P(47, 60, 6.5), P(47, -10, 9), 60),
    "end": (P(4, 30, 6), P(108, 22, 11), 58),
    "left": (P(90, 30, 6), P(-14, 22, 11), 58),
    "bench": (P(58, 12, 5.5), P(70, -10, 3.5), 50),
    "mural": (P(60, 40, 5), P(70, -12, 12), 55),
}
previews(CAMS, "roadgym")

# THE GAME'S ROOM (EXPORT): see roomkit - its anchors as gym.py's (the
# hall's walls and roof, the dark's top, a band of windows over the roof -
# none - and the lamps overhead).
ANCHORS = [X0, X1, GY0, GY1, H, LOW, WIN0, WIN1, LX0, LY0, LDX, LDY, LHX, LHY, LZ, LNX, LNY]
if EXPORT:
    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS)
