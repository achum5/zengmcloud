# A TOOL, not part of the game: the lobby of the team's hotel on the road,
# the night it gets in, for the team's day in 3D (see src/ui/views/LiveGame/
# court3d/teamDay/) - as the road-trip film has it (the project's
# team-day/refs/road-trip/: hotel-*, more/p1-hotel-*): an old grand hotel's
# lobby - its marble floor in dark and light stripes, cream walls in panels
# of molding, round columns, a coffered ceiling, chandeliers lit warm; the
# front desk along one side; the elevators off the other in a hall of their
# own, brass doors facing across it; at its mouth a table the team's
# traveling staff set out for it (the keys in their envelopes, water,
# fruit), the bell carts its bags came in on; by the doors in from the
# night, sofas round a low table.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on its bags when the game
# draws it. Feet; x into the lobby from its doors, y across it (the
# elevators' side over 0), z up.
#
#   python runbpy.py tools/team-day/hotel.py -- <out dir>
#     PREVIEW=wide,lifts,desk: Cycles pictures of it
#     EXPORT=public/img/team-day/hotel.bin: the game's room (see roomkit)
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(61)

MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("marbleDark", "#2a2624", 0.12, None),
    ("marbleLight", "#e4ddd0", 0.12, None),
    ("wall", "#e2cfa9", 0.75, None),
    ("molding", "#efe5d0", 0.6, None),
    ("base", "#4a3322", 0.4, None),
    ("column", "#eadfca", 0.5, None),
    ("ceiling", "#f1ead9", 0.8, None),
    ("coffer", "#e2d5bb", 0.7, None),
    ("brass", "#b08a4a", 0.25, None),
    ("brassDark", "#6e5530", 0.3, None),
    ("liftWood", "#6a4128", 0.35, None),
    ("glass", "#1e2a33", 0.05, None),
    ("night", "#05070b", 0.5, ("#1d2a44", 0.6)),
    ("lamp", "#ffffff", 0.5, ("#ffd7a0", 6.0)),
    ("shade", "#ffffff", 0.7, ("#ffe2b8", 2.2)),
    ("deskWood", "#3b2618", 0.35, None),
    ("deskTop", "#d8d0c2", 0.15, None),
    ("screen", "#101214", 0.3, None),
    ("sofa", "#6c5a48", 0.8, None),
    ("cushion", "#7a6652", 0.85, None),
    ("rug", "#5b3a34", 0.95, None),
    ("rugBorder", "#c9b48a", 0.95, None),
    ("tableWood", "#4a3020", 0.35, None),
    ("cloth", "#f2efe8", 0.9, None),
    ("envelope", "#f5f2ea", 0.8, None),
    ("bottle", "#cfe3ef", 0.1, None),
    ("bottleCap", "#2c5fa8", 0.4, None),
    ("fruitA", "#e2802a", 0.5, None),
    ("fruitB", "#b8282c", 0.45, None),
    ("fruitC", "#d9c443", 0.5, None),
    ("bowl", "#e8e6e0", 0.2, None),
    ("bag", "#1f2a52", 0.8, None),
    ("bagTrim", "#141517", 0.6, None),
    ("pot", "#3a3530", 0.5, None),
    ("leaf", "#2f4a2a", 0.7, None),
    ("flower", "#e9e2e8", 0.7, None),
    ("mirror", "#c8ccd0", 0.03, None),
]
set_materials(MATS)

# THE LOBBY: its doors' wall at x 0, its far wall, its two sides, its roof;
# the hall of elevators off its side over 0 (between x LX0 and LX1, back to
# LY); the front desk along its other side.
X1 = 56.0
Y0, Y1 = -22.0, 22.0
H = 17.0
LX0, LX1, LY = 22.0, 36.0, 36.0
LH = 10.5
RAIL = 3.0

# ---- the floor: marble, dark, stripes of light along the lobby -------------
def slab(x0, x1, y0, y1, mat, z=0.0):
    face([(x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z)], mat, normal=(0, 0, 1))


slab(0, X1, Y0, Y1, "marbleDark")
for k in range(-4, 5):
    y = k * 4.6
    slab(0.4, X1 - 0.4, y - 1.1, y + 1.1, "marbleLight", 0.006)
# The hall of elevators: light, a dark border.
slab(LX0, LX1, Y1, LY, "marbleLight")
for x in (LX0 + 0.5, LX1 - 0.5):
    slab(x - 0.5, x + 0.5, Y1, LY, "marbleDark", 0.006)

# ---- the walls ---------------------------------------------------------------
def wall(a, b, h, toward, z0=0.0, mat="wall", panels=True, rail=True):
    """A wall from a to b (x, y) up to h, facing `toward`: its baseboard, a
    rail at the height of a chair's back, panels of molding over and under."""
    A, B = Vector((a[0], a[1], 0)), Vector((b[0], b[1], 0))
    L = (B - A).length
    d = (B - A).normalized()
    n = Vector(toward).normalized()
    at = lambda u, v, z: tuple(A + d * u + n * v + Vector((0, 0, z)))
    face([at(0, 0, z0), at(L, 0, z0), at(L, 0, h), at(0, 0, h)], mat, normal=tuple(n))
    R = Matrix((d, n, Vector((0, 0, 1)))).transposed()
    # (Each piece standing a hair off the wall, its back not in the wall's
    # face; and none thinner than a few of the light's texels, or the bake
    # has nothing of it but its edges, black - see roomkit.)
    box(at(L / 2, 0.065, z0 + 0.35), (L, 0.12, 0.7), "base", rot=R)
    if rail:
        box(at(L / 2, 0.065, z0 + RAIL), (L, 0.12, 0.32), "molding", rot=R)
    box(at(L / 2, 0.085, h - 0.35), (L, 0.16, 0.7), "molding", rot=R)
    if not panels:
        return
    n_ = max(1, round(L / 5.5))
    w = L / n_
    k, dv = 0.35, 0.06

    def trim(u0, u1, zz0, zz1):
        # (A strip of molding: its face and its edges, no back - the back,
        # in the dark against the wall, would leave its black on the face's
        # few texels in the bake.)
        p = lambda u, v, z: at(u, v, z)
        face([p(u0, dv, zz0), p(u1, dv, zz0), p(u1, dv, zz1), p(u0, dv, zz1)], "molding", normal=tuple(n))
        face([p(u0, 0.005, zz1), p(u1, 0.005, zz1), p(u1, dv, zz1), p(u0, dv, zz1)], "molding", normal=(0, 0, 1))
        face([p(u0, 0.005, zz0), p(u1, 0.005, zz0), p(u1, dv, zz0), p(u0, dv, zz0)], "molding", normal=(0, 0, -1))
        face([p(u0, 0.005, zz0), p(u0, dv, zz0), p(u0, dv, zz1), p(u0, 0.005, zz1)], "molding", normal=tuple(-d))
        face([p(u1, 0.005, zz0), p(u1, dv, zz0), p(u1, dv, zz1), p(u1, 0.005, zz1)], "molding", normal=tuple(d))

    for i in range(n_):
        c = w * (i + 0.5)
        for z0_, z1_ in ((z0 + 0.9, z0 + RAIL - 0.4), (z0 + RAIL + 0.6, h - 1.2)):
            a0, a1 = c - w / 2 + 0.6, c + w / 2 - 0.6
            trim(a0, a1, z0_, z0_ + k)
            trim(a0, a1, z1_ - k, z1_)
            trim(a0, a0 + k, z0_ + k, z1_ - k)
            trim(a1 - k, a1, z0_ + k, z1_ - k)


# The doors' wall (x 0): glass between its posts, the night through it; a
# revolving door in the middle, a door either side.
face([(0, Y1, 0), (0, Y0, 0), (0, Y0, H), (0, Y1, H)], "wall", normal=(1, 0, 0))
face([(0.02, 12, 0.6), (0.02, -12, 0.6), (0.02, -12, 11.5), (0.02, 12, 11.5)], "night", normal=(1, 0, 0))
for y in (-12, -7.5, -4.8, 4.8, 7.5, 12):
    box((0.2, y, 6.05), (0.4, 0.5, 11.0), "brassDark")
box((0.2, 0, 11.6), (0.4, 24.6, 0.4), "brassDark")
box((0.2, 0, 0.3), (0.4, 24.6, 0.6), "brassDark")
for y in (-6.15, 6.15):
    box((0.15, y, 4.2), (0.12, 2.5, 7.6), "glass")
    box((0.28, y - 0.9, 4.0), (0.12, 0.1, 2.4), "brass")
# The revolving door: its drum of glass, its brass top and foot, its four
# wings.
cylinder((0.0, 0.0, 9.6), 4.6, 0.6, "brass", n=28)
cylinder((0.0, 0.0, 0.08), 4.6, 0.16, "brassDark", n=28)
for k in range(28):
    a0, a1 = 2 * math.pi * k / 28, 2 * math.pi * (k + 1) / 28
    if math.cos((a0 + a1) / 2) < 0.15:
        continue
    p0 = (4.5 * math.cos(a0), 4.5 * math.sin(a0))
    p1 = (4.5 * math.cos(a1), 4.5 * math.sin(a1))
    if abs(math.sin((a0 + a1) / 2)) < 0.42:
        continue
    face([(p0[0], p0[1], 0.16), (p1[0], p1[1], 0.16), (p1[0], p1[1], 9.3), (p0[0], p0[1], 9.3)], "glass", toward=(0, 0, 0))
cylinder((0.0, 0.0, 4.7), 0.22, 9.2, "brass", n=10)
for a in (0.4, 0.4 + math.pi / 2):
    d = Vector((math.cos(a), math.sin(a), 0))
    for s in (-1, 1):
        box(tuple(d * s * 2.3 + Vector((0, 0, 4.7))), (4.3, 0.12, 8.6), "glass", rot=Matrix.Rotation(a, 3, "Z"))
        box(tuple(d * s * 2.3 + Vector((0, 0, 3.6))), (4.3, 0.16, 0.14), "brass", rot=Matrix.Rotation(a, 3, "Z"))

# The far wall and the two sides (the elevators' side broken by their hall).
wall((X1, Y0), (X1, Y1), H, (-1, 0, 0))
wall((0, Y1), (LX0, Y1), H, (0, -1, 0))
wall((LX1, Y1), (X1, Y1), H, (0, -1, 0))
wall((X1, Y0), (0, Y0), H, (0, 1, 0))
# Over the mouth of the elevators' hall: the wall down to its arch.
face([(LX0, Y1, LH + 1.0), (LX1, Y1, LH + 1.0), (LX1, Y1, H), (LX0, Y1, H)], "wall", normal=(0, -1, 0))
box(((LX0 + LX1) / 2, Y1 - 0.15, LH + 0.6), (LX1 - LX0 + 1.4, 0.5, 0.8), "molding")
for x in (LX0, LX1):
    box((x, Y1 - 0.15, LH / 2 + 0.3), (1.0, 0.5, LH + 0.6), "molding")

# THE HALL OF ELEVATORS: two each side facing across it, in brass, each its
# frame, the floor it is at over it, its call buttons; a mirror on the end
# wall over a console, flowers on it; its own low ceiling, lamps in it.
wall((LX0, LY), (LX0, Y1), LH, (1, 0, 0), panels=False, rail=False)
wall((LX1, Y1), (LX1, LY), LH, (-1, 0, 0), panels=False, rail=False)
wall((LX1, LY), (LX0, LY), LH, (0, -1, 0), panels=False, rail=False)
face([(LX0, Y1, LH), (LX1, Y1, LH), (LX1, LY, LH), (LX0, LY, LH)], "ceiling", normal=(0, 0, -1))
LIFTS = []
for x, s in ((LX0, 1), (LX1, -1)):
    for y in (Y1 + 4.2, Y1 + 10.0):
        box((x + s * 0.12, y, 4.4), (0.2, 5.0, 8.8), "brassDark")
        for k in (-1, 1):
            box((x + s * 0.26, y + k * 0.98, 4.0), (0.08, 1.9, 7.9), "brass")
        box((x + s * 0.2, y, 9.35), (0.16, 1.6, 0.6), "brassDark")
        face([(x + s * 0.29, y - 0.5, 9.2), (x + s * 0.29, y + 0.5, 9.2), (x + s * 0.29, y + 0.5, 9.5), (x + s * 0.29, y - 0.5, 9.5)], "lamp", normal=(s, 0, 0))
        box((x + s * 0.12, y + 3.0, 4.0), (0.1, 0.4, 0.9), "brass")
        for z in (3.85, 4.15):
            cylinder((x + s * 0.2, y + 3.0, z), 0.07, 0.06, "lamp", n=8, axis=(1, 0, 0))
        LIFTS.append((x + s * 2.6, y, -s))
box(((LX0 + LX1) / 2, LY - 1.0, 1.4), (6.0, 1.6, 0.14), "tableWood")
for dx in (-2.7, 2.7):
    box(((LX0 + LX1) / 2 + dx, LY - 1.0, 0.7), (0.2, 1.2, 1.4), "tableWood")
face([((LX0 + LX1) / 2 - 3.0, LY - 0.03, 2.4), ((LX0 + LX1) / 2 + 3.0, LY - 0.03, 2.4), ((LX0 + LX1) / 2 + 3.0, LY - 0.03, 8.0), ((LX0 + LX1) / 2 - 3.0, LY - 0.03, 8.0)], "mirror", normal=(0, -1, 0))
box(((LX0 + LX1) / 2, LY - 0.06, 5.2), (6.4, 0.08, 5.9), "brassDark")
cylinder(((LX0 + LX1) / 2, LY - 1.0, 2.1), 0.45, 1.3, "bowl", n=12, r2=0.3)
for k in range(14):
    a = rng.uniform(0, 2 * math.pi)
    r = rng.uniform(0.2, 0.75)
    made = bmesh.ops.create_uvsphere(bm, u_segments=6, v_segments=4, radius=0.22, matrix=Matrix.Translation(Vector(((LX0 + LX1) / 2 + r * math.cos(a), LY - 1.0 + r * math.sin(a) * 0.6, 3.0 + rng.uniform(0, 0.7)))))
    for f in {f for v in made["verts"] for f in v.link_faces}:
        f.material_index = MAT_ID["flower"]
for y in (Y1 + 2.5, Y1 + 8.0):
    cylinder(((LX0 + LX1) / 2, y, LH - 0.05), 0.8, 0.1, "lamp", n=16)

# ---- the columns -------------------------------------------------------------
COLS = [(16.0, 11.5), (16.0, -11.5), (40.0, 11.5), (40.0, -11.5)]
for x, y in COLS:
    cylinder((x, y, H / 2), 1.1, H - 2.0, "column", n=20)
    box((x, y, 0.5), (2.9, 2.9, 1.0), "column", bevel=0.08, segments=1)
    box((x, y, 1.05), (2.6, 2.6, 0.12), "base")
    cylinder((x, y, H - 1.3), 1.25, 0.4, "molding", n=20)
    box((x, y, H - 0.75), (3.0, 3.0, 0.7), "molding", bevel=0.06, segments=1)

# ---- the ceiling: coffered, a chandelier in the three big ones ---------------
face([(0, Y0, H), (X1, Y0, H), (X1, Y1, H), (0, Y1, H)], "ceiling", normal=(0, 0, -1))
for x in (4.0, 16.0, 28.0, 40.0, 52.0):
    box((x, 0, H - 0.6), (1.2, Y1 - Y0, 1.2), "coffer")
for y in (-11.5, 0.0, 11.5):
    box((X1 / 2, y, H - 0.6), (X1, 1.2, 1.2), "coffer")
CHANDELIERS = [(10.0, 5.75), (22.0, 5.75), (34.0, 5.75), (46.0, 5.75), (10.0, -5.75), (22.0, -5.75), (34.0, -5.75), (46.0, -5.75)]
for x, y in CHANDELIERS:
    cylinder((x, y, H - 1.5), 0.04, 3.0, "brassDark", n=6)
    cylinder((x, y, H - 3.1), 1.5, 0.5, "brass", n=16, r2=0.6)
    cylinder((x, y, H - 3.45), 1.35, 0.2, "lamp", n=16)
    for k in range(8):
        a = 2 * math.pi * k / 8
        p = Vector((x + 1.7 * math.cos(a), y + 1.7 * math.sin(a), H - 3.0))
        tube([(x, y, H - 3.0), tuple(p)], 0.04, "brass", n=5)
        cylinder(tuple(p + Vector((0, 0, 0.25))), 0.22, 0.45, "shade", n=8, r2=0.14)

# Sconces on the walls between the panels.
SCONCES = []
for x in (8.0, 30.0, 48.0):
    SCONCES.append((x, Y0 + 0.3, (0, 1)))
for x in (8.0, 46.0):
    SCONCES.append((x, Y1 - 0.3, (0, -1)))
for y in (-14.0, 14.0):
    SCONCES.append((X1 - 0.3, y, (-1, 0)))
for x, y, n in SCONCES:
    box((x - n[0] * 0.05, y - n[1] * 0.05, 8.2), (0.3 if n[0] else 0.5, 0.5 if n[0] else 0.3, 1.0), "brass")
    cylinder((x + n[0] * 0.35, y + n[1] * 0.35, 8.9), 0.3, 0.6, "shade", n=10, r2=0.2)

# ---- the front desk ------------------------------------------------------------
DX0, DX1, DY = 28.0, 50.0, Y0 + 6.0
box(((DX0 + DX1) / 2, DY, 1.95), (DX1 - DX0, 2.4, 3.9), "deskWood", bevel=0.05, segments=1)
box(((DX0 + DX1) / 2, DY - 0.1, 3.98), (DX1 - DX0 + 0.4, 2.8, 0.16), "deskTop", bevel=0.03, segments=1)
for k in range(1, 8):
    x = DX0 + (DX1 - DX0) * k / 8
    box((x, DY + 1.22, 1.95), (0.25, 0.06, 3.3), "brassDark")
for x in (DX0 + 4.0, DX0 + 11.0, DX0 + 18.0):
    box((x, DY - 0.6, 3.15), (1.5, 0.08, 1.0), "screen", rot=Matrix.Rotation(math.radians(-8), 3, "X"))
    box((x, DY - 0.45, 2.55), (0.15, 0.15, 0.35), "bagTrim")
# The wall behind it: a lit panel of brass and wood.
box(((DX0 + DX1) / 2, Y0 + 0.2, 7.5), (DX1 - DX0 - 4, 0.3, 9.0), "liftWood")
box(((DX0 + DX1) / 2, Y0 + 0.38, 7.5), (DX1 - DX0 - 8, 0.1, 6.0), "brass")

# ---- the sofas by the doors ----------------------------------------------------
SPOTS = []
SPOT_KINDS = ["sofa", "lift", "table", "desk", "stand", "cart", "staff"]
SEAT_Z = 1.45


def sofa(cx, cy, yaw, seats=3):
    """A deep sofa turned `yaw` (its front that way), a cushion a seat: the
    seats' spots."""
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(Vector((cx, cy, 0)) + R @ Vector((a, b, z)))
    w = 2.3 * seats + 1.2
    box(L(0, 0, 0.75), (2.8, w, 0.9), "sofa", rot=R, bevel=0.1, segments=2)
    box(L(-1.15, 0, 2.1), (0.7, w, 1.9), "sofa", rot=R, bevel=0.15, segments=2)
    for s in (-1, 1):
        box(L(0, s * (w / 2 - 0.35), 1.6), (2.8, 0.7, 1.0), "sofa", rot=R, bevel=0.15, segments=2)
    for k in range(seats):
        b = -w / 2 + 0.6 + 2.3 * (k + 0.5)
        box(L(0.15, b, 1.3), (2.3, 2.2, 0.32), "cushion", rot=R, bevel=0.12, segments=2)
        box(L(-0.65, b, 2.2), (0.45, 2.15, 1.3), "cushion", rot=R, bevel=0.15, segments=2)
        SPOTS.append({"x": L(0.25, b, 0)[0], "y": L(0.25, b, 0)[1], "z": SEAT_Z, "angle": yaw, "kind": "sofa"})


def armchair(cx, cy, yaw):
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(Vector((cx, cy, 0)) + R @ Vector((a, b, z)))
    box(L(0, 0, 0.75), (2.6, 2.8, 0.9), "sofa", rot=R, bevel=0.1, segments=2)
    box(L(-1.05, 0, 2.1), (0.6, 2.8, 1.9), "sofa", rot=R, bevel=0.15, segments=2)
    for s in (-1, 1):
        box(L(0, s * 1.2, 1.6), (2.6, 0.5, 1.0), "sofa", rot=R, bevel=0.12, segments=2)
    box(L(0.15, 0, 1.3), (2.2, 1.9, 0.3), "cushion", rot=R, bevel=0.12, segments=2)
    SPOTS.append({"x": L(0.25, 0, 0)[0], "y": L(0.25, 0, 0)[1], "z": SEAT_Z, "angle": yaw, "kind": "sofa"})


# A rug, a low table on it, a sofa either side, a chair at its end.
RX, RY = 9.0, 12.0
slab(RX - 6.5, RX + 6.5, RY - 5.0, RY + 5.0, "rugBorder", 0.012)
slab(RX - 6.0, RX + 6.0, RY - 4.5, RY + 4.5, "rug", 0.018)
box((RX, RY, 1.1), (4.5, 2.4, 0.16), "tableWood", bevel=0.03, segments=1)
box((RX, RY, 0.55), (4.1, 2.0, 1.0), "tableWood")
sofa(RX, RY - 3.6, math.pi / 2)
sofa(RX, RY + 3.6, -math.pi / 2)
armchair(RX + 5.0, RY, math.pi)
# (Something on the table: a tray, a bowl.)
box((RX - 0.8, RY, 1.22), (1.4, 0.9, 0.06), "brass")
cylinder((RX + 1.0, RY, 1.35), 0.45, 0.3, "bowl", n=12, r2=0.3)

# Palms in pots, in the corners and by the columns.
def palm(x, y, s=1.0):
    cylinder((x, y, 1.1 * s), 0.9 * s, 2.2 * s, "pot", n=12, r2=1.1 * s)
    cylinder((x, y, 3.3 * s), 0.12, 2.6 * s, "pot", n=6)
    for k in range(9):
        a = 2 * math.pi * k / 9 + rng.uniform(-0.2, 0.2)
        d = Vector((math.cos(a), math.sin(a), 0))
        top = Vector((x, y, 4.4 * s))
        tip = top + d * 2.6 * s + Vector((0, 0, rng.uniform(-1.2, 0.2) * s))
        mid = (top + tip) / 2 + Vector((0, 0, 0.6 * s))
        side = Vector((-d.y, d.x, 0)) * 0.45 * s
        face([tuple(top), tuple(mid + side), tuple(tip), tuple(mid - side)], "leaf", normal=(0, 0, 1))


for x, y in ((3.0, Y1 - 3.0), (3.0, Y0 + 3.0), (X1 - 3.0, Y1 - 3.0), (X1 - 3.0, Y0 + 3.0), (LX0 - 2.5, Y1 - 2.2)):
    palm(x, y)

# ---- the team's: its table, its keys, its bags --------------------------------
TX, TY = 29.0, 16.5
box((TX, TY, 2.4), (8.0, 2.8, 0.12), "cloth")
for s in (-1, 1):
    box((TX, TY + s * 1.41, 1.6), (8.0, 0.04, 1.6), "cloth")
for s in (-1, 1):
    box((TX + s * 4.01, TY, 1.6), (0.04, 2.84, 1.6), "cloth")
# The keys: envelopes laid in rows, a few stacked.
for i in range(6):
    for j in range(2):
        x = TX - 3.3 + 0.62 * i
        y = TY - 0.6 + 0.75 * j
        box((x, y, 2.47), (0.5, 0.35, 0.02 + 0.01 * rng.randint(0, 3)), "envelope", rot=Matrix.Rotation(rng.uniform(-0.15, 0.15), 3, "Z"))
# Water, fruit in a bowl.
for k in range(8):
    bottle((TX + 1.1 + 0.32 * (k % 4), TY - 0.7 + 0.32 * (k // 4), 2.46), h=0.7, r=0.11)
cylinder((TX + 3.0, TY + 0.55, 2.62), 0.7, 0.32, "bowl", n=14, r2=0.45)
for k in range(9):
    a = 2 * math.pi * k / 9
    r = 0.38 if k < 6 else 0.12
    made = bmesh.ops.create_uvsphere(bm, u_segments=8, v_segments=5, radius=0.19, matrix=Matrix.Translation(Vector((TX + 3.0 + r * math.cos(a), TY + 0.55 + r * math.sin(a), 2.92 + (0.12 if k >= 6 else 0)))))
    for f in {f for v in made["verts"] for f in v.link_faces}:
        f.material_index = MAT_ID[("fruitA", "fruitB", "fruitC")[k % 3]]
SPOTS.append({"x": TX - 1.5, "y": TY - 2.3, "z": 0.0, "angle": math.pi / 2, "kind": "table"})
SPOTS.append({"x": TX + 1.5, "y": TY - 2.4, "z": 0.0, "angle": math.pi / 2, "kind": "table"})
# (Behind it, the one handing them out.)
SPOTS.append({"x": TX - 0.5, "y": TY + 2.4, "z": 0.0, "angle": -math.pi / 2, "kind": "staff"})


def duffel(c, yaw, k=1.0, mat="bag"):
    R = Matrix.Rotation(yaw, 3, "Z")
    made = bmesh.ops.create_uvsphere(bm, u_segments=12, v_segments=7, radius=1.0, matrix=Matrix.Translation(Vector(c)) @ R.to_4x4() @ Matrix.Diagonal((1.25 * k, 0.6 * k, 0.55 * k, 1.0)))
    for f in {f for v in made["verts"] for f in v.link_faces}:
        f.material_index = MAT_ID[mat]
    a = Vector(c) + R @ Vector((-0.6 * k, 0, 0.5 * k))
    b = Vector(c) + R @ Vector((0.6 * k, 0, 0.5 * k))
    tube([tuple(a), tuple((a + b) / 2 + Vector((0, 0, 0.35 * k))), tuple(b)], 0.05, "bagTrim")


def cart(cx, cy, yaw):
    """A bell cart: its carpeted deck on casters, the brass hoop over it, a
    rail along the top - the team's bags on it."""
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(Vector((cx, cy, 0)) + R @ Vector((a, b, z)))
    box(L(0, 0, 0.75), (4.6, 2.2, 0.3), "rug", rot=R, bevel=0.04, segments=1)
    box(L(0, 0, 0.62), (4.7, 2.3, 0.1), "brass", rot=R)
    for a in (-2.0, 2.0):
        for b in (-0.9, 0.9):
            cylinder(L(a, b, 0.25), 0.25, 0.14, "bagTrim", n=10, axis=tuple(R @ Vector((0, 1, 0))))
    pts = [L(-2.25, 0, 0.9)] + [L(-2.25 + 4.5 * (0.5 - 0.5 * math.cos(math.pi * t / 8)), 0, 0.9 + 5.4 * math.sin(math.pi * t / 8)) for t in range(1, 8)] + [L(2.25, 0, 0.9)]
    for b in (-0.95, 0.95):
        tube([tuple(Vector(p) + R @ Vector((0, b, 0))) for p in pts], 0.07, "brass", n=8)
    tube([L(0, -0.95, 6.3), L(0, 0.95, 6.3)], 0.07, "brass", n=8)
    duffel(L(-1.0, 0, 1.45), yaw + 0.1, 0.9)
    duffel(L(1.1, 0.1, 1.45), yaw - 0.05, 0.85)
    duffel(L(0.1, -0.1, 2.35), yaw + 0.25, 0.75)
    box(L(1.3, 0.2, 2.6), (1.4, 0.9, 1.6), "bagTrim", rot=R, bevel=0.08, segments=1)
    SPOTS.append({"x": L(0, -2.2, 0)[0], "y": L(0, -2.2, 0)[1], "z": 0.0, "angle": yaw - math.pi / 2, "kind": "cart"})


cart(44.0, 15.0, 0.15)
cart(49.0, 9.5, -0.4)
# A few bags on the floor by the elevators.
duffel((LX0 + 2.0, Y1 + 1.2, 0.5), 0.3, 0.9)
duffel((LX1 - 1.6, Y1 + 15.0, 0.5), -0.2, 0.85)

# Where they stand, waiting: in front of each elevator, and about its hall.
for x, y, s in LIFTS:
    SPOTS.append({"x": x, "y": y, "z": 0.0, "angle": 0.0 if s > 0 else math.pi, "kind": "lift"})
# (Down its middle, clear of those at the elevators.)
# (A few out in the lobby: at the desk, at a cart for a bag, by the hall's
# mouth - off its middle, where it is seen into from.)
for x, y, a in ((24.0, 19.5, 1.2), (27.8, 28.5, 0.3), (31.0, 24.5, 2.6), (42.5, 10.5, 0.9), (39.5, -13.2, -math.pi / 2), (20.0, 18.5, 0.4), (37.0, 19.0, 2.4)):
    SPOTS.append({"x": x, "y": y, "z": 0.0, "angle": a, "kind": "stand"})
# The clerk behind the desk.
SPOTS.append({"x": DX0 + 8.0, "y": DY - 2.6, "z": 0.0, "angle": math.pi / 2, "kind": "desk"})
SPOTS.append({"x": DX0 + 15.0, "y": DY - 2.6, "z": 0.0, "angle": math.pi / 2, "kind": "desk"})

# ---- the light --------------------------------------------------------------
room = finish("hotel")
materials(room)
WARM = (1.0, 0.82, 0.62)
for x, y in CHANDELIERS:
    point(f"chand{x}{y}", (x, y, H - 3.3), 2600.0, WARM, radius=1.2)
for i, (x, y, n) in enumerate(SCONCES):
    point(f"sconce{i}", (x + n[0] * 0.6, y + n[1] * 0.6, 8.9), 220.0, WARM, radius=0.3)
for y in (Y1 + 2.5, Y1 + 8.0):
    area(f"lifts{y}", ((LX0 + LX1) / 2, y, LH - 0.15), (2.0, 2.0), 260.0, WARM, (0, 0, 0))
# A soft fill from the coffers (the light round a big lit room).
area("fill", (X1 / 2, 0, H - 0.4), (X1 - 6, Y1 - Y0 - 6), 240.0, (1.0, 0.9, 0.78), (0, 0, 0))
area("desk", ((DX0 + DX1) / 2, DY - 2.0, H - 1.0), (DX1 - DX0, 3.0), 260.0, WARM, (0, 0, 0))
# The night at the doors: a little cold light in.
area("night", (0.8, 0, 6.0), (11.0, 24.0), 60.0, (0.55, 0.65, 0.9), (0, math.radians(90), 0))
world((0.01, 0.01, 0.015), 1.0)

CAMS = {
    "wide": ((4.0, -16.0, 9.0), (36.0, 14.0, 4.0), 60),
    "lifts": ((29.0, 6.0, 5.6), (29.0, 30.0, 4.6), 55),
    "out": ((26.0, 33.0, 5.6), (30.0, 4.0, 4.0), 60),
    "desk": ((24.0, 4.0, 5.6), (40.0, -18.0, 4.0), 55),
    "sofas": ((20.0, 4.0, 6.0), (8.0, 13.0, 2.6), 55),
    "doors": ((32.0, -8.0, 6.0), (0.0, 2.0, 4.5), 60),
}
previews(CAMS, "hotel")

ANCHORS = [X1, Y0, Y1, H, LX0, LX1, LY, LH]
if EXPORT:
    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS)
