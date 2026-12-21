# A TOOL, not part of the game: the team's press room as it is set for a
# press conference introducing who it traded for or signed (see
# src/ui/views/LiveGame/court3d/pressStage.ts for the scene, PressStage.tsx
# for the page): the same kind of room as its exit interviews' (podium.py),
# bigger - a wide low stage, the team's step-and-repeat across the back of
# it, a table on it with chairs for the general manager, the coach and as
# many players as it is introducing (or a lectern in the middle of it); rows
# of reporters' chairs facing it, the TV cameras on their tripods at the
# back, soft boxes either side of the stage, track lights over it.
#
# What is set on the stage changes with the conference (see
# pressStage.ts): the chairs, the table, the lectern are groups of the room
# (see roomkit.py group), each left out where it isn't used - the table
# three lengths (two or three chairs at it, four, five or six), the chairs
# eleven places along it (an even number of them sit either side of the
# middle, an odd one in it), and none of them when the pictures are taken.
# They are ghosts in the bake (see export_room): nothing of them is left on
# the stage when they are gone.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on when the game draws it.
#
#   x across the room, the game's y from the stage (-HY) to the back wall
#   (+HY), z up from the floor.
#
#   python runbpy.py tools/team-day/press.py -- <out dir>
#     PREVIEW=wide,stage,photo,reverse: Cycles pictures of it in a team's
#       colors; LAYOUT=2..6 (that many at the table), podium or photo: only
#       what is set for that (the pictures only)
#     EXPORT=public/img/team-day/press.bin: the game's room (see roomkit)
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(73)

# THE MATERIALS (see pressStage.ts PRESS_STYLE for their colors in the
# game): the team's own - the wall behind the backdrop, the lectern, the
# microphones' flags - as a dark team's would be, for the bake.
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("carpet", "#3a3d43", 0.95, None),
    ("wall", "#d9d6cf", 0.85, None),
    ("accent", "#1d2a3d", 0.85, None),
    ("base", "#2a2b2e", 0.6, None),
    ("ceilTile", "#e6e5e0", 0.95, None),
    ("grid", "#c9c9c4", 0.6, None),
    ("lightPanel", "#ffffff", 0.5, ("#fff4e4", 9.0)),
    ("trim", "#e9e9e6", 0.5, None),
    ("grille", "#b9b9b5", 0.6, None),
    ("riser", "#1a1b1f", 0.95, None),
    ("riserFace", "#141518", 0.9, None),
    ("backdrop", "#1d2a3d", 0.6, None),
    ("backdropEdge", "#18191d", 0.6, None),
    ("cloth", "#141518", 0.9, None),
    ("skirt", "#1d2a3d", 0.9, None),
    ("chair", "#17181b", 0.5, None),
    ("chairFrame", "#9da0a5", 0.3, None),
    ("caster", "#101113", 0.5, None),
    ("stackSeat", "#2a2c31", 0.9, None),
    ("stackFrame", "#1c1d21", 0.4, None),
    ("mic", "#101114", 0.4, None),
    ("grilleMic", "#3a3c41", 0.5, None),
    ("micFlag", "#1d2a3d", 0.6, None),
    ("bottle", "#cfe2ec", 0.15, None),
    ("bottleCap", "#f1f1ee", 0.5, None),
    ("tent", "#f2f2ee", 0.6, None),
    ("tentBack", "#e6e6e2", 0.6, None),
    ("lectern", "#1d2a3d", 0.5, None),
    ("lecternLogo", "#1d2a3d", 0.5, None),
    ("panel", "#2c2e34", 0.95, None),
    ("door", "#7d6248", 0.5, None),
    ("doorFrame", "#c9c9c4", 0.5, None),
    ("steel", "#b4b7bc", 0.3, None),
    ("tripod", "#1c1d21", 0.4, None),
    ("camBody", "#2a2b30", 0.45, None),
    ("camLens", "#111215", 0.35, None),
    ("softbox", "#ffffff", 0.5, ("#fffaf2", 6.0)),
    ("softboxBack", "#151619", 0.6, None),
    ("track", "#1b1c20", 0.4, None),
    ("can", "#1b1c20", 0.4, None),
    ("lens", "#ffffff", 0.5, ("#fff1dc", 10.0)),
    ("case", "#16171a", 0.5, None),
    ("bin", "#8f8a7c", 0.4, None),
    ("plate", "#e9e8e3", 0.5, None),
    ("wallLogo", "#d9d6cf", 0.85, None),
]
set_materials(MATS)

# THE ROOM (feet): half its width and depth, how high its ceiling; the
# stage - half its width, how deep, how high; the backdrop - how wide, how
# tall, where it stands; the table - its depth, where its middle is, how
# high its top; the lectern - where its middle is, how high.
HX, HY, H = 15.5, 16.0, 11.0
RX, RD, RZ = 12.0, 8.5, 0.67
BW, BH, BGY = 22.0, 8.6, -HY + 0.9
TD, TGY = 2.5, -HY + 5.6
TZ = RZ + 2.45
LGY, LH = -HY + 5.0, 3.4
# Where the chairs at the table can be: a chair every 3.1 feet, an odd
# number of them about the middle one, an even number either side of it -
# left to right; and the three tables, half their lengths (two or three at
# it, four, five or six).
SEAT_GAP = 3.1
SEAT_XS = sorted([k * SEAT_GAP for k in range(-2, 3)] + [(k + 0.5) * SEAT_GAP for k in range(-3, 3)])
TABLES = [5.0, 6.6, 9.7]
# Their groups (all ghosts: see export_room's ghost_from).
GHOST = 11
CHAIR_GROUP = {x: GHOST + i for i, x in enumerate(SEAT_XS)}
TABLE_GROUP = [GHOST + len(SEAT_XS) + i for i in range(len(TABLES))]
LECTERN_GROUP = TABLE_GROUP[-1] + 1

# (The pictures alone: only what one conference has set on the stage.)
LAYOUT = None if EXPORT else os.environ.get("LAYOUT")


def table_for(n):
    return 0 if n <= 3 else 1 if n == 4 else 2


def xs_for(n):
    return [(i - (n - 1) / 2) * SEAT_GAP for i in range(n)]


def wanted(kind, which=None):
    """Whether a piece set on the stage is in the pictures (LAYOUT)."""
    if LAYOUT is None:
        return True
    if LAYOUT == "photo":
        return False
    if LAYOUT == "podium":
        return kind == "lectern"
    n = int(LAYOUT)
    if kind == "table":
        return which == table_for(n)
    if kind == "chair":
        return any(abs(which - x) < 0.01 for x in xs_for(n))
    return False


FAR = Run((-HX, -HY), (HX, -HY))
NEAR = Run((HX, HY), (-HX, HY))
LEFT = Run((-HX, HY), (-HX, -HY))
RIGHT = Run((HX, -HY), (HX, HY))

SPOTS = []
SPOT_KINDS = ["seat", "row", "cam", "pr", "lectern", "door"]

# ---- the floor, the ceiling -------------------------------------------------
face([P(-HX, -HY, 0), P(HX, -HY, 0), P(HX, HY, 0), P(-HX, HY, 0)], "carpet", normal=(0, 0, 1))


def cuts(lo, hi):
    out = [lo]
    for i in range(1, round((hi - lo) / 2)):
        v = lo + 2.0 * i
        out += [v - 0.045, v + 0.045]
    return out + [hi]


XS, YS = cuts(-HX, HX), cuts(-HY, HY)
for i in range(len(XS) - 1):
    for j in range(len(YS) - 1):
        x0, x1, y0, y1 = XS[i], XS[i + 1], YS[j], YS[j + 1]
        bar = (x1 - x0) < 0.2 or (y1 - y0) < 0.2
        face([P(x0, y0, H), P(x1, y0, H), P(x1, y1, H), P(x0, y1, H)], "grid" if bar else "ceilTile", normal=(0, 0, -1))
# Flat lights in it over the seats, two tiles each, along the room.
LIGHTS = [(x, gy) for x in (-9.0, 0.0, 9.0) for gy in (-2.0, 4.0, 10.0)]
for x, gy in LIGHTS:
    box(P(x, gy, H - 0.03), (2.0, 4.0, 0.05), "trim")
    face([P(x - 0.9, gy - 1.9, H - 0.06), P(x + 0.9, gy - 1.9, H - 0.06), P(x + 0.9, gy + 1.9, H - 0.06), P(x - 0.9, gy + 1.9, H - 0.06)], "lightPanel", normal=(0, 0, -1))
# The air's grilles.
for x, gy in ((-4.5, 7.0), (4.5, 1.0), (0.0, -10.0), (-11.0, -6.0)):
    box(P(x, gy, H - 0.02), (1.9, 1.9, 0.04), "trim")
    for k in range(6):
        box(P(x, gy - 0.75 + 0.3 * k, H - 0.05), (1.7, 0.12, 0.02), "grille")

# THE TRACK LIGHTS over the stage: two rails across, a row of cans hung
# off each, turned down on the stage and the backdrop.
TRACKS = []
for gy, aim_gy, aim_z in ((-HY + 6.0, BGY + 0.4, 5.4), (-HY + 9.6, TGY - 1.6, 4.6)):
    box(P(0, gy, H - 0.09), (21.0, 0.16, 0.12), "track")
    for x in (-8.4, -4.2, 0.0, 4.2, 8.4):
        top = Vector(P(x, gy, H - 0.16))
        aim = Vector(P(x * 0.7, aim_gy, aim_z))
        d = (aim - top).normalized()
        cyl_c = top + d * 0.45
        tube([tuple(top), tuple(top + Vector((0, 0, -0.18)))], 0.04, "track", n=6)
        cylinder(tuple(cyl_c), 0.19, 0.62, "can", n=12, axis=tuple(d))
        ring(tuple(cyl_c + d * 0.312), 0.0, 0.15, "lens", n=12, normal=tuple(d))
        TRACKS.append((tuple(cyl_c + d * 0.34), d))

# ---- the walls --------------------------------------------------------------
# Behind the backdrop: the team's own dark, washed in its color either side.
FAR.quad(0, -HX, HX, 0, H, "accent")
LEFT.quad(0, -HY, HY, 0, H, "wall")
for run in (FAR, LEFT):
    box(run.at(0.03, 0, 0.19), (0.06, run.L, 0.38), "base", rot=run.R)

# THE SIDE DOOR, in from the hall by the stage, on the right; its frame,
# its push bar.
DOOR_V, DOOR_W, DOOR_H = -HY + 10.2, 3.3, 7.2
RIGHT.quad(0, -HY, DOOR_V - DOOR_W / 2, 0, H, "wall")
RIGHT.quad(0, DOOR_V + DOOR_W / 2, HY, 0, H, "wall")
RIGHT.quad(0, DOOR_V - DOOR_W / 2, DOOR_V + DOOR_W / 2, DOOR_H, H, "wall")
RIGHT.quad(-0.25, DOOR_V - DOOR_W / 2, DOOR_V + DOOR_W / 2, 0, DOOR_H, "door")
for v in (DOOR_V - DOOR_W / 2 - 0.12, DOOR_V + DOOR_W / 2 + 0.12):
    box(RIGHT.at(0.0, v, DOOR_H / 2), (0.5, 0.24, DOOR_H), "doorFrame", rot=RIGHT.R)
box(RIGHT.at(0.0, DOOR_V, DOOR_H + 0.12), (0.5, DOOR_W + 0.48, 0.24), "doorFrame", rot=RIGHT.R)
for s in (-1, 1):
    face([RIGHT.at(0, DOOR_V + s * DOOR_W / 2, 0), RIGHT.at(-0.25, DOOR_V + s * DOOR_W / 2, 0), RIGHT.at(-0.25, DOOR_V + s * DOOR_W / 2, DOOR_H), RIGHT.at(0, DOOR_V + s * DOOR_W / 2, DOOR_H)], "doorFrame", normal=tuple(RIGHT.D * -s))
box(RIGHT.at(-0.1, DOOR_V, 3.4), (0.16, DOOR_W - 0.7, 0.2), "steel", rot=RIGHT.R)
box(RIGHT.at(-0.22, DOOR_V, 0.4), (0.04, DOOR_W - 0.3, 0.7), "steel", rot=RIGHT.R)
box(RIGHT.at(0.03, 0, 0.19), (0.06, RIGHT.L, 0.38), "base", rot=RIGHT.R)

# THE BACK WALL: double doors out in the middle of it, behind the cameras.
BD_W, BD_H = 6.0, 7.4
NEAR.quad(0, -HX, -BD_W / 2, 0, H, "wall")
NEAR.quad(0, BD_W / 2, HX, 0, H, "wall")
NEAR.quad(0, -BD_W / 2, BD_W / 2, BD_H, H, "wall")
NEAR.quad(-0.25, -BD_W / 2, BD_W / 2, 0, BD_H, "door")
NEAR.quad(-0.24, -0.03, 0.03, 0, BD_H, "doorFrame")
for v in (-BD_W / 2 - 0.12, BD_W / 2 + 0.12):
    box(NEAR.at(0.0, v, BD_H / 2), (0.5, 0.24, BD_H), "doorFrame", rot=NEAR.R)
box(NEAR.at(0.0, 0, BD_H + 0.12), (0.5, BD_W + 0.48, 0.24), "doorFrame", rot=NEAR.R)
for s in (-1, 1):
    face([NEAR.at(0, s * BD_W / 2, 0), NEAR.at(-0.25, s * BD_W / 2, 0), NEAR.at(-0.25, s * BD_W / 2, BD_H), NEAR.at(0, s * BD_W / 2, BD_H)], "doorFrame", normal=tuple(NEAR.D * -s))
    tube([NEAR.at(-0.12, s * 0.35, 3.0), NEAR.at(-0.12, s * 0.35, 4.6)], 0.045, "steel", n=6)
for v0, v1 in ((-HX, -BD_W / 2 - 0.24), (BD_W / 2 + 0.24, HX)):
    box(NEAR.at(0.03, (v0 + v1) / 2, 0.19), (0.06, v1 - v0, 0.38), "base", rot=NEAR.R)

# THE PANELS against the echo: fabric over board, down both side walls
# past the stage and along the back.
for run, vs in (
    (LEFT, [-HY + 11.4 + 5.2 * k for k in range(4)]),
    (RIGHT, [-HY + 16.8 + 5.2 * k for k in range(3)]),
    (NEAR, [-11.2, -7.0, 7.0, 11.2]),
):
    for v in vs:
        # (The left wall's run goes from the back to the stage: its v the
        # other way round.)
        vv = -v if run is LEFT else v
        box(run.at(0.08, vv, 4.8), (0.16, 4.0, 6.0), "panel", rot=run.R, bevel=0.03, segments=1)
# The team's logo on the back wall, over the doors, and big on each side
# wall by the stage.
NEAR.pic(0.02, 0, 9.4, 2.2, 2.2, "wallLogo", None)
LEFT.pic(0.02, HY - 3.8, 5.8, 4.4, 4.4, "wallLogo", None)
RIGHT.pic(0.02, -HY + 3.8, 5.8, 4.4, 4.4, "wallLogo", None)
# A switch, a thermostat.
box(RIGHT.at(0.02, DOOR_V - DOOR_W / 2 - 0.9, 4.0), (0.03, 0.24, 0.38), "plate", rot=RIGHT.R)
box(NEAR.at(0.02, BD_W / 2 + 1.2, 4.9), (0.04, 0.32, 0.42), "plate", rot=NEAR.R)

# ---- the stage --------------------------------------------------------------
# The riser, carpeted, its front and ends black; a step up at its right end.
box(P(0, -HY + RD / 2, RZ / 2), (2 * RX, RD, RZ), "riser", mats={"top": "riser", "bottom": "riserFace", "side": "riserFace"})
box(P(RX + 0.75, -HY + RD - 1.6, RZ / 4), (1.5, 2.6, RZ / 2), "riser", mats={"top": "riser", "bottom": "riserFace", "side": "riserFace"})

# THE BACKDROP: the team's step-and-repeat on its frame, stood on the riser
# a foot off the wall; its feet behind it.
BACKDROP = slot("backdrop", 0, 1536, 600)
SKIRTS = [slot("skirt", i, w, 118) for i, w in enumerate((480, 624, 912))]
PLATES = [slot("nameplate", i, 160, 48) for i in range(len(SEAT_XS))]
BZ0 = RZ + 0.08
box(P(0, BGY, BZ0 + BH / 2), (BW + 0.1, 0.12, BH + 0.1), "backdropEdge")
panel(P(0, BGY + 0.075, BZ0 + BH / 2), (0, -1, 0), (0, 0, 1), BW, BH, "backdrop", BACKDROP)
for x in (-BW / 2 + 0.6, -BW / 4, 0.0, BW / 4, BW / 2 - 0.6):
    box(P(x, BGY - 0.45, RZ + 0.04), (0.16, 1.5, 0.08), "backdropEdge")

# THE TABLES (one set at a time): a black cloth over it to the floor, the
# team's skirt down its front.
FRONT_GY = TGY + TD / 2
for k, TX in enumerate(TABLES):
    if not wanted("table", k):
        continue
    with group(TABLE_GROUP[k]):
        box(P(0, TGY, TZ - 0.05), (2 * TX, TD, 0.1), "cloth")
        panel(P(0, FRONT_GY + 0.02, (RZ + 0.04 + TZ - 0.03) / 2), (0, -1, 0), (0, 0, 1), 2 * TX, TZ - 0.03 - RZ - 0.04, "skirt", SKIRTS[k])
        for s in (-1, 1):
            face([P(s * TX, TGY - TD / 2, RZ), P(s * TX, FRONT_GY, RZ), P(s * TX, FRONT_GY, TZ - 0.1), P(s * TX, TGY - TD / 2, TZ - 0.1)], "cloth", normal=(s, 0, 0))
        face([P(-TX, FRONT_GY + 0.01, RZ), P(TX, FRONT_GY + 0.01, RZ), P(TX, FRONT_GY + 0.01, TZ - 0.1), P(-TX, FRONT_GY + 0.01, TZ - 0.1)], "cloth", normal=(0, 1, 0))


def mic(x, gy, z, toward):
    """A microphone on a short stand, its neck bent up to whoever sits at
    it (toward: a point at his chin - it is under his mouth, not in front
    of his face), the team's flag round it."""
    base = Vector(P(x, gy, z))
    cylinder(tuple(base + Vector((0, 0, 0.03))), 0.24, 0.06, "mic", n=14)
    top = base + Vector((0, 0, 0.3))
    tube([tuple(base + Vector((0, 0, 0.05))), tuple(top)], 0.035, "steel", n=8)
    to = Vector(toward)
    d = (to - top).normalized()
    mid = top + Vector((0, 0, 0.1)) + d * 0.1
    head0 = mid + d * 0.3
    tube([tuple(top), tuple(mid), tuple(head0)], 0.028, "mic", n=6)
    cylinder(tuple(head0 + d * 0.2), 0.065, 0.4, "mic", n=10, axis=tuple(d), r2=0.075)
    cylinder(tuple(head0 + d * 0.5), 0.09, 0.22, "grilleMic", n=12, axis=tuple(d))
    # The flag: a box round its neck, the logo on its front and back.
    fc = mid + Vector((0, 0, 0.02))
    box(tuple(fc), (0.3, 0.3, 0.26), "micFlag", bevel=0.02, segments=1)
    for n in ((0, -1, 0), (0, 1, 0)):
        panel(tuple(fc + Vector(n) * 0.156), n, (0, 0, 1), 0.25, 0.21, "micFlag", None, logo=True)
    return base


def tent(x, gy, z, r):
    """A name card folded into a tent on the table, its name toward the
    room (slot r), plain behind."""
    w, h, lean = 0.95, 0.34, 0.09
    for side in (1, -1):
        g0 = gy + side * lean
        f = face([P(x - w / 2, g0, z), P(x + w / 2, g0, z), P(x + w / 2, gy, z + h), P(x - w / 2, gy, z + h)], "tent" if side > 0 else "tentBack", normal=(0, -side, 0.3))
        if side > 0:
            picture(f, r, lambda co: ((co[0] - (x - w / 2)) / w, ((z + h) - co[2]) / h))


# THE CHAIRS behind it (one set at a time), each with its microphone, its
# water, its name card on the table in front of it.
for k, x in enumerate(SEAT_XS):
    if not wanted("chair", x):
        continue
    with group(CHAIR_GROUP[x]):
        exec_chair(x, TGY - TD / 2 - 1.0, -math.pi / 2 + rng.uniform(-0.05, 0.05), rng, SPOTS, 1.6, RZ, "seat")
        chin = P(x, TGY - TD / 2 - 0.85, TZ + 0.9)
        mic(x, TGY - TD / 2 + 0.7, TZ, chin)
        # His water, off to one side of him.
        bottle(P(x + (0.95 if k % 2 else -0.95), TGY - TD / 2 + 0.5, TZ))
        tent(x, FRONT_GY - 0.32, TZ, PLATES[k])
# (Spots for the chairs left out of the pictures: the game's are all there.)
if LAYOUT is not None:
    SPOTS[:] = [s for s in SPOTS if s["kind"] != "seat"]

# THE LECTERN in the middle of the stage (when somebody speaks stood up):
# the team's, its logo on its front; two microphones over its top.
LX, LW, LD = 0.0, 2.2, 1.5
if wanted("lectern"):
    with group(LECTERN_GROUP):
        box(P(LX, LGY, RZ + LH / 2 - 0.12), (LW, LD, LH - 0.24), "lectern", bevel=0.04, segments=1)
        tilt = Matrix.Rotation(math.radians(18), 3, "X")
        box(P(LX, LGY - 0.05, RZ + LH - 0.02), (LW + 0.2, LD + 0.25, 0.14), "lectern", rot=tilt, bevel=0.03, segments=1)
        box(P(LX, LGY, RZ + 0.06), (LW + 0.2, LD + 0.2, 0.12), "riserFace")
        panel(P(LX, LGY + LD / 2 + 0.016, RZ + LH * 0.62), (0, -1, 0), (0, 0, 1), 1.5, 1.5, "lecternLogo", None, logo=True)
        for s in (-1, 1):
            # (Bent in low from either side, under the chin of whoever is
            # shortest at it: never across a face.)
            lm = Vector(P(LX + s * 0.62, LGY - 0.3, RZ + LH + 0.06))
            tube([tuple(lm), tuple(lm + Vector((-s * 0.1, -0.1, 0.3))), tuple(lm + Vector((-s * 0.3, -0.3, 0.5)))], 0.022, "mic", n=6)
            cylinder(tuple(lm + Vector((-s * 0.36, -0.38, 0.54))), 0.055, 0.26, "grilleMic", n=10, axis=(-s * 0.55, -0.75, 0.35))
SPOTS.append({"x": LX, "y": -(LGY - LD / 2 - 1.0), "z": RZ, "angle": -math.pi / 2, "kind": "lectern"})

# The box the microphones go out to - every camera's sound plugged into it -
# on the floor in front of the stage, off the middle.
box(P(-3.6, -HY + RD + 0.6, 0.24), (1.4, 0.6, 0.48), "case", bevel=0.03, segments=1)
for k in range(8):
    cylinder(P(-4.16 + 0.16 * k, -HY + RD + 0.92, 0.3), 0.04, 0.06, "steel", n=6, axis=(0, 1, 0))

# THE SOFT BOXES, on stands either side in front of the stage, turned on
# the middle of it.
SOFT = []
for s in (-1, 1):
    foot = Vector(P(s * 11.4, -HY + 10.6, 0))
    aim = Vector(P(s * 1.5, TGY - 1.4, 4.8))
    hub = foot + Vector((0, 0, 1.5))
    for k in range(3):
        a = k * 2 * math.pi / 3 + 0.4
        tube([tuple(hub), tuple(foot + Vector((math.cos(a) * 1.3, math.sin(a) * 1.3, 0.02)))], 0.035, "tripod", n=6)
    top = foot + Vector((0, 0, 7.2))
    tube([tuple(foot + Vector((0, 0, 0.9))), tuple(top)], 0.05, "tripod", n=8)
    d = (aim - top).normalized()
    up = Vector((0, 0, 1))
    side = d.cross(up).normalized()
    up2 = side.cross(d).normalized()
    R_ = Matrix((d, side, up2)).transposed()
    c = top + d * 0.35
    box(tuple(c), (1.0, 2.6, 1.9), "softboxBack", rot=R_)
    panel(tuple(c + d * 0.505), tuple(d), tuple(up2), 2.5, 1.8, "softbox", None)
    SOFT.append((tuple(c + d * 0.6), d, up2))

# The cans on the floor either side of the backdrop, turned up the wall
# (their light the team's color - see the light).
WASH = []
for s in (-1, 1):
    base = Vector(P(s * 13.4, -HY + 0.7, 0.0))
    cylinder(tuple(base + Vector((0, 0, 0.2))), 0.22, 0.4, "can", n=10)
    ring(tuple(base + Vector((0, 0, 0.41))), 0.0, 0.17, "lens", n=10, normal=(0, 0, 1))
    WASH.append((s, base))

# ---- the seats --------------------------------------------------------------
# THE REPORTERS' CHAIRS: four rows, an aisle down the middle - plain
# stacking chairs, turned to the stage, a little out of line as they were
# left; the game's spots row by row from the front, left to right.
SEAT_Z = 1.5
ROWS = [-0.8, 2.4, 5.6, 8.8]
COLS = sorted(s * (2.4 + 2.0 * k) for s in (-1, 1) for k in range(6))


def stack_chair(x, gy, yaw):
    c = Vector(P(x, gy, 0))
    R_ = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(c + R_ @ Vector((a, b, z)))
    for a in (-0.55, 0.55):
        for b in (-0.6, 0.6):
            tube([L(a * 1.08, b * 1.06, 0.0), L(a, b, SEAT_Z - 0.16)], 0.033, "stackFrame", n=6)
    for b in (-0.6, 0.6):
        tube([L(-0.55, b, SEAT_Z - 0.16), L(-0.72, b, 3.0)], 0.033, "stackFrame", n=6)
    box(L(0.02, 0, SEAT_Z - 0.08), (1.35, 1.4, 0.16), "stackSeat", rot=R_, bevel=0.05, segments=2)
    tilt = R_ @ Matrix.Rotation(-math.radians(9), 3, "Y")
    box(tuple(c + R_ @ Vector((-0.68, 0, 2.5))), (0.12, 1.38, 0.95), "stackSeat", rot=tilt, bevel=0.04, segments=2)
    SPOTS.append({"x": c.x, "y": c.y, "z": SEAT_Z, "angle": yaw, "kind": "row"})


for gy in ROWS:
    for x in COLS:
        stack_chair(x + rng.uniform(-0.08, 0.08), gy + rng.uniform(-0.1, 0.1), math.pi / 2 + rng.uniform(-0.07, 0.07))
# A stack of more by the back corner.
for k in range(5):
    box(P(-HX + 1.4, HY - 1.6, 1.36 + 0.2 * k), (1.35, 1.4, 0.16), "stackSeat", bevel=0.04, segments=1)
for a in (-0.55, 0.55):
    for b in (-0.6, 0.6):
        tube([P(-HX + 1.4 + a * 1.08, HY - 1.6 + b, 0.0), P(-HX + 1.4 + a, HY - 1.6 + b, 1.3)], 0.033, "stackFrame", n=6)
cylinder(P(HX - 1.2, HY - 1.4, 0.75), 0.6, 1.5, "bin", n=14)
ring(P(HX - 1.2, HY - 1.4, 1.5), 0.42, 0.6, "bin", n=14, normal=(0, 0, 1))
ring(P(HX - 1.2, HY - 1.4, 1.3), 0.0, 0.42, "caster", n=14, normal=(0, 0, 1))

# ---- the cameras ------------------------------------------------------------
# THE TV CAMERAS on their tripods across the back, high enough to see over
# the rows, each turned on the middle of the stage; cases on the floor by
# them.
CAM_GY = 11.9
CAM_XS = [-6.8, -2.3, 2.3, 6.8]
for k, x in enumerate(CAM_XS):
    foot = Vector(P(x, CAM_GY, 0))
    head = foot + Vector((0, 0, 5.0))
    aim = Vector(P(x * 0.2, TGY - TD / 2 - 0.9, 4.6))
    for j in range(3):
        a = j * 2 * math.pi / 3 + math.pi / 2
        out = foot + Vector((math.cos(a) * 1.35, math.sin(a) * 1.35, 0.02))
        tube([tuple(head - Vector((0, 0, 0.1))), tuple(out)], 0.045, "tripod", n=6)
        tube([tuple(foot + Vector((0, 0, 0.35))), tuple(foot + (out - foot) * 0.55 + Vector((0, 0, 0.18)))], 0.025, "tripod", n=6)
    tube([tuple(foot + Vector((0, 0, 0.35))), tuple(head)], 0.04, "tripod", n=6)
    cylinder(tuple(head + Vector((0, 0, 0.12))), 0.24, 0.24, "tripod", n=10)
    d = aim - (head + Vector((0, 0, 0.55)))
    yaw = math.atan2(d.y, d.x)
    R_ = Matrix.Rotation(yaw, 3, "Z")
    o = head + Vector((0, 0, 0.55))
    C = lambda a, b, z: tuple(o + R_ @ Vector((a, b, z)))
    box(C(-0.1, 0, 0), (1.5, 0.55, 0.72), "camBody", rot=R_, bevel=0.05, segments=1)
    cylinder(C(0.95, 0, -0.05), 0.2, 0.75, "camLens", n=12, axis=tuple(R_ @ Vector((1, 0, 0))))
    cylinder(C(1.42, 0, -0.05), 0.27, 0.22, "camLens", n=12, axis=tuple(R_ @ Vector((1, 0, 0))), r2=0.3)
    box(C(-0.55, -0.42, 0.25), (0.45, 0.35, 0.3), "camBody", rot=R_)
    box(C(0.25, 0, 0.47), (0.7, 0.14, 0.12), "camLens", rot=R_)
    tube([C(-0.6, 0.3, -0.45), C(-1.6, 0.45, -0.85)], 0.03, "steel", n=6)
    tube([C(-0.6, -0.3, -0.45), C(-1.6, -0.45, -0.85)], 0.03, "steel", n=6)
    tube([C(-0.8, 0.1, -0.3), C(-0.6, 0.2, -2.2), C(-0.2, 0.6, -5.45)], 0.025, "case", n=5)
    # Whoever runs it stands behind it.
    at = Vector(C(-2.3, 0, 0))
    SPOTS.append({"x": at.x, "y": at.y, "z": 0.0, "angle": yaw, "kind": "cam"})
    if k % 2 == 0:
        box(P(x + 1.1, CAM_GY + 1.6, 0.42), (1.6, 0.9, 0.84), "case", bevel=0.04, segments=1)
        for e in (-0.5, 0.5):
            box(P(x + 1.1 + e, CAM_GY + 1.6, 0.86), (0.2, 0.5, 0.05), "steel")


# WHERE THE OTHERS ARE: the team's man by the end of the stage; in at the
# side door.
def facing(x, gy, tx, tgy, kind):
    a, b = Vector(P(x, gy, 0)), Vector(P(tx, tgy, 0))
    SPOTS.append({"x": a.x, "y": a.y, "z": 0.0, "angle": math.atan2(b.y - a.y, b.x - a.x), "kind": kind})


facing(-13.3, -HY + 9.6, -2.0, -2.0, "pr")
dr = Vector(RIGHT.at(1.6, DOOR_V, 0))
SPOTS.append({"x": dr.x, "y": dr.y, "z": 0.0, "angle": math.pi, "kind": "door"})

# ---- the light --------------------------------------------------------------
room = finish("press")
TEAM = {"accent": "#0f3a2b", "backdrop": "#0f3a2b", "skirt": "#0f3a2b", "micFlag": "#0f6a45", "lectern": "#16241d", "lecternLogo": "#16241d"}
materials(room, TEAM)
# Its own: the panels over the seats, the cans on the tracks, the soft
# boxes.
for i, (x, gy) in enumerate(LIGHTS):
    area(f"panel{i}", P(x, gy, H - 0.09), (1.8, 3.8), 11.0, (1.0, 0.96, 0.9), (0, 0, 0))


def aimed(d):
    return Vector(d).to_track_quat("-Z", "Y").to_euler()


for i, (at, d) in enumerate(TRACKS):
    spot(f"track{i}", at, 9.0, 34, (1.0, 0.93, 0.82), blend=0.7, radius=0.12, rot=aimed(d))
for i, (at, d, up) in enumerate(SOFT):
    area(f"soft{i}", at, (2.4, 1.7), 16.0, (1.0, 0.98, 0.95), aimed(d))
# The team's color washing the wall either side of the backdrop, from cans
# on the floor (the "cove").
for s, base in WASH:
    spot(f"wash{s}", tuple(base + Vector((0, 0, 0.45))), 90.0, 80, (1.0, 1.0, 1.0), blend=0.9, radius=0.15, cove=True, rot=aimed((0, 0.35, 1)))
world((0.012, 0.012, 0.014), 1.0)

# THE PICTURES, to put by the photos.
CAMS = {
    "wide": (P(13.0, 14.6, 7.8), P(-1.0, -HY + 4.0, 3.4), 64),
    "stage": (P(0.9, 6.0, 5.6), P(0.0, -HY + 3.3, 4.4), 30),
    "photo": (P(1.2, -3.0, 5.2), P(0.0, -HY + 4.0, 4.6), 52),
    "reverse": (P(-9.0, -HY + 6.2, 6.0), P(1.5, 8.0, 3.6), 70),
    "top": (P(0, 2, 10.6), P(0, -7, 0.5), 88),
}
previews(CAMS, "press" + (f"-{LAYOUT}" if LAYOUT else ""))

# THE GAME'S ROOM (EXPORT): see roomkit. Its anchors: half its width and
# depth, how high; the riser's top, half its width, how deep; where the
# table's middle is, its depth, how high its top; the backdrop's y, its
# width, its height; the lectern's middle, how high; the chairs' first
# group, the tables' and the lectern's; the tables' half lengths.
ANCHORS = [HX, HY, H, RZ, RX, RD, TGY, TD, TZ, BGY, BW, BH, LGY, LH, CHAIR_GROUP[SEAT_XS[0]], TABLE_GROUP[0], LECTERN_GROUP, *TABLES]
if EXPORT:
    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS, ghost_from=GHOST)
