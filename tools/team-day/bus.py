# A TOOL, not part of the game: the team bus in the daytime, for the team's
# day in 3D (see src/ui/views/LiveGame/court3d/teamDay/) - a charter coach as
# the road-trip film has it (the project's team-day/refs/road-trip/ bus-*):
# rows of high-backed seats two and two either side of one aisle, grey
# vinyl round blue patterned cloth, a red belt buckle at each; big tinted
# windows between black pillars, the day bright through them; the parcel
# racks over them along both sides, a blue light strip under each rack's
# lip and a reading light and an air vent a seat; a wood-look aisle; the
# driver up front behind the windshield, a screen hung from the ceiling over
# the aisle, the washroom's door at the back.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py, teamDay/room.ts).
#
#   python runbpy.py tools/team-day/bus.py -- <out dir>
#     PREVIEW=aisle,back,window,front: Cycles pictures of it
#     EXPORT=public/img/team-day/bus.bin: the game's room, plus
#       bus-light.webp beside it (LM: the lightmap's size, BAKE_SAMPLES)
#
# Feet, Blender's frame: x along the bus from the windshield (x 0) back, y
# across from the aisle's middle (the game's y is this turned round - its
# frame is left-handed), z up from the floor. The door and its steps on the
# right (y > 0), the driver on the left.
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(31)

MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("aisle", "#5d544b", 0.55, None),
    ("floor", "#2a2c31", 0.95, None),
    ("lowerWall", "#3b4048", 0.95, None),
    ("wall", "#c6c6c3", 0.6, None),
    ("pillar", "#17191c", 0.5, None),
    ("window", "#dbe5ec", 0.1, ("#e8eef2", 3.0)),
    ("rack", "#b4b6b8", 0.5, None),
    ("rackLip", "#2a2d32", 0.45, None),
    ("led", "#ffffff", 0.4, ("#3f7dff", 5.0)),
    ("ceiling", "#d9d8d4", 0.75, None),
    ("vent", "#8d9095", 0.6, None),
    ("psu", "#cdcecb", 0.55, None),
    ("readingLight", "#ffffff", 0.5, ("#fff4e0", 8.0)),
    ("shell", "#a2a7ac", 0.35, None),
    ("shellDark", "#5e6369", 0.4, None),
    ("fabric", "#283c78", 0.95, None),
    ("seatFrame", "#26282c", 0.5, None),
    ("buckle", "#c3262c", 0.4, None),
    ("metal", "#a6a9ad", 0.3, None),
    ("black", "#0c0d0f", 0.5, None),
    ("dash", "#1c1e21", 0.6, None),
    ("screen", "#090b0e", 0.15, None),
    ("door", "#bdbbb6", 0.5, None),
    ("step", "#3a3c40", 0.8, None),
    ("rubber", "#151618", 0.9, None),
    ("sign", "#f2f2ee", 0.6, None),
    ("signGreen", "#1f9a4b", 0.6, None),
    ("curtain", "#2f3440", 0.95, None),
    ("paper", "#ece9e1", 0.8, None),
    ("takeout", "#f1efea", 0.7, None),
    ("bag", "#1d2a3a", 0.7, None),
]
set_materials(MATS)


# THE COACH'S SECTION: its right half, from the middle of the aisle up and
# over to the middle of the ceiling (y, z), in pieces by material. Windows
# from WIN_Z0 to WIN_Z1, the racks over them.
WALL_Y = 3.95
WIN_Z0, WIN_Z1 = 2.05, 5.05
RACK_Y = 2.55
SECTION = [
    ("aisle", [(0.0, 0.0), (0.72, 0.0)]),
    ("floor", [(0.72, 0.0), (WALL_Y - 0.15, 0.0)]),
    ("lowerWall", [(WALL_Y - 0.15, 0.0), (WALL_Y - 0.05, 0.9), (WALL_Y, 1.6), (WALL_Y, WIN_Z0)]),
    # (The windows' band, bay by bay - see bay().)
    ("wall", [(WALL_Y, WIN_Z1), (WALL_Y, 5.35), (WALL_Y - 0.12, 5.55)]),
    # The rack's underside, out to its lip...
    ("psu", [(WALL_Y - 0.12, 5.55), (RACK_Y + 0.08, 5.58)]),
    # ...the lip, its strip of light under it...
    ("rackLip", [(RACK_Y + 0.08, 5.58), (RACK_Y, 5.62), (RACK_Y - 0.02, 6.02)]),
    # ...and up over it to the ceiling.
    ("rack", [(RACK_Y - 0.02, 6.02), (RACK_Y - 0.2, 6.12)]),
    ("ceiling", [(RACK_Y - 0.2, 6.12), (1.9, 6.48), (1.0, 6.72), (0.35, 6.8)]),
    ("vent", [(0.35, 6.8), (0.0, 6.82)]),
]
FRONT = 0.0
SEATS_FROM = 6.2
PITCH = 2.8
ROWS = 11
BACK = SEATS_FROM + PITCH * ROWS + 1.6
BAY = 5.6


def section_outline():
    right = []
    for mat, pts in SECTION:
        for p in pts:
            if not right or right[-1] != p:
                right.append(p)
    right = [p for p in right if p[0] > 0.0 and not (p[1] == 0.0 and p[0] < WALL_Y - 0.2)]
    left = [(-y, z) for y, z in reversed(right)]
    return right + [(0.0, 6.82)] + left


def sweep(pts, x0, x1, mat, side, dx=1.0):
    n = max(1, round((x1 - x0) / dx))
    xs = [x0 + (x1 - x0) * i / n for i in range(n + 1)]
    for a, b in zip(xs, xs[1:]):
        for (y0, z0), (y1, z1) in zip(pts, pts[1:]):
            q = [(a, side * y0, z0), (b, side * y0, z0), (b, side * y1, z1), (a, side * y1, z1)]
            face(q, mat, toward=((a + b) / 2, 0.0, 3.4))


def shell(x0, x1):
    for side in (1, -1):
        for mat, pts in SECTION:
            sweep(pts, x0, x1, mat, side)


# THE WINDOWS: a big pane to each bay, black pillars between, the day through
# them; on the door's side up front, the door's own glass.
WINDOWS = []


def bay(xa, xb, side, window=True):
    y = side * WALL_Y
    to = ((xa + xb) / 2, 0.0, 3.4)
    if not window:
        face([(xa, y, WIN_Z0), (xb, y, WIN_Z0), (xb, y, WIN_Z1), (xa, y, WIN_Z1)], "lowerWall", toward=to)
        return
    p = 0.22
    # The pillars, a little proud of the glass, rounded.
    for x in (xa, xb):
        box((x, y - side * 0.04, (WIN_Z0 + WIN_Z1) / 2), (2 * p, 0.12, WIN_Z1 - WIN_Z0), "pillar", bevel=0.04, segments=2)
    # A black rubber frame round the glass.
    for z in (WIN_Z0 + 0.04, WIN_Z1 - 0.04):
        box(((xa + xb) / 2, y - side * 0.02, z), (xb - xa, 0.08, 0.1), "rubber")
    gy = side * (WALL_Y + 0.02)
    face([(xa + p, gy, WIN_Z0 + 0.08), (xb - p, gy, WIN_Z0 + 0.08), (xb - p, gy, WIN_Z1 - 0.08), (xa + p, gy, WIN_Z1 - 0.08)], "window", toward=to)
    WINDOWS.append(((xa + xb) / 2, side, xb - xa - 2 * p))
    # The sill under it.
    box(((xa + xb) / 2, y - side * 0.12, WIN_Z0 - 0.03), (xb - xa, 0.26, 0.06), "wall", bevel=0.02, segments=1)


def bands(x0, x1, side):
    n = max(1, round((x1 - x0) / BAY))
    for i in range(n):
        bay(x0 + (x1 - x0) * i / n, x0 + (x1 - x0) * (i + 1) / n, side)


def section_y_at(mat_piece, z):
    for mat, pts in SECTION:
        if mat != mat_piece:
            continue
        for (y0, z0), (y1, z1) in zip(pts, pts[1:]):
            if min(z0, z1) <= z <= max(z0, z1) and z1 != z0:
                return y0 + (y1 - y0) * (z - z0) / (z1 - z0)
    return None


READING = []


def racks(x0, x1):
    """Under each rack: its strip of light along the lip, and over each
    row's pair of seats a service unit - two reading lights, two vents."""
    for side in (1, -1):
        # The strip, facing down and in under the lip.
        face([(x0, side * (RACK_Y + 0.03), 5.6), (x1, side * (RACK_Y + 0.03), 5.6), (x1, side * (RACK_Y + 0.11), 5.57), (x0, side * (RACK_Y + 0.11), 5.57)], "led", normal=(0, 0, -1))
        for r in range(ROWS):
            x = SEATS_FROM + PITCH * r
            box((x - 0.2, side * 3.2, 5.5), (1.1, 1.0, 0.08), "psu", bevel=0.02, segments=1)
            for k, v in enumerate((2.75, 3.6)):
                ring((x - 0.35, side * v, 5.45), 0.0, 0.07, "readingLight", normal=(0, 0, -1))
                ring((x + 0.05, side * v, 5.45), 0.05, 0.085, "vent", normal=(0, 0, -1))
                ring((x + 0.05, side * v, 5.445), 0.0, 0.05, "black", normal=(0, 0, -1))
                if (r * 2 + k + (side > 0)) % 5 == 1:
                    READING.append((x - 0.35, side * v, 5.4))
        # A seam between the racks' doors... (they have none: one long
        # rack), its ends' brackets every other row.
        for r in range(0, ROWS + 1, 2):
            x = SEATS_FROM + PITCH * r - 1.2
            box((x, side * (RACK_Y + 0.6), 5.8), (0.05, 1.2, 0.36), "rackLip")


def ceiling_details(x0, x1):
    """The vent strip down the middle, perforated; the ceiling's panel
    seams."""
    n = round((x1 - x0) / 0.5)
    for i in range(n):
        x = x0 + (x1 - x0) * (i + 0.5) / n
        for y in (-0.2, 0.0, 0.2):
            ring((x, y, 6.81), 0.0, 0.035, "black", normal=(0, 0, -1))
    for i in range(1, round((x1 - x0) / 4.0)):
        x = x0 + 4.0 * i
        pts = [(y, 6.82 - 0.12 * abs(y) ** 1.6 - 0.006) for y in (-2.3, -1.2, -0.36, 0.36, 1.2, 2.3)]
        for (ya, za), (yb, zb) in zip(pts, pts[1:]):
            face([(x - 0.012, ya, za), (x + 0.012, ya, za), (x + 0.012, yb, zb), (x - 0.012, yb, zb)], "vent", normal=(0, 0, -1))


def wall_across(x, mat, door=None, facing=1, thick=0.15):
    out = section_outline()
    if door:
        y0, y1, hh = door
        loop = [(y1, 0.0)] + [p for p in out if p[0] > y1 or p[1] > hh] + [(y0, 0.0), (y0, hh), (y1, hh)]
    else:
        loop = [(0.0, 0.0)] + out
    for dx, nx in ((0.0, facing), (-facing * thick, -facing)):
        vs = [bm.verts.new((x + dx, y, z)) for y, z in loop]
        f = bm.faces.new(vs)
        f.material_index = MAT_ID[mat]
        f.normal_update()
        if f.normal.x * nx < 0:
            f.normal_flip()
        bmesh.ops.triangulate(bm, faces=[f], quad_method="BEAUTY", ngon_method="EAR_CLIP")


# THE SEATS. A coach seat: a high back of grey vinyl round a panel of blue
# patterned cloth, its headrest grey, its cushion the cloth with grey sides;
# a red buckle at the back of the pan; an armrest on the aisle side; a grab
# handle on its aisle corner; the back of it hard grey, a pocket and a fold
# down footrest - in its own frame (u the way it faces, v across, z up, from
# the middle of its pan on the floor).
SEATS = []
SEAT_W = 1.45


def seat(x, y, kind="row", recline=14.0, aisle_side=1):
    # (Facing the front: its u is -x.)
    R = Matrix.Rotation(math.pi, 3, "Z")

    def P(u, v, z):
        return tuple(Vector((x, y, 0)) + R @ Vector((u, v, z)))

    # The frame under it, on its rail.
    box(P(0.0, 0, 0.75), (1.1, 1.05, 1.2), "seatFrame", rot=R, bevel=0.04, segments=1)
    box(P(0.0, 0, 0.04), (1.3, 0.25, 0.08), "metal", rot=R)
    # The cushion: cloth on top, grey vinyl round its sides.
    box(P(0.08, 0, 1.45), (1.55, SEAT_W - 0.08, 0.36), "shell", rot=R, bevel=0.1, segments=3, mats={"top": "fabric"})
    tilt = R @ Matrix.Rotation(-math.radians(recline), 3, "Y")

    def B(u, v, z):
        base = Vector((x, y, 0)) + R @ Vector((-0.62, 0, 1.55))
        return tuple(base + tilt @ Vector((u, v, z)))

    # The back: its grey shell, the cloth panel on its face, the headrest.
    box(B(-0.18, 0, 1.35), (0.36, SEAT_W, 2.9), "shell", rot=tilt, bevel=0.12, segments=3)
    box(B(0.02, 0, 1.2), (0.06, SEAT_W - 0.36, 2.0), "fabric", rot=tilt, bevel=0.04, segments=2)
    box(B(0.0, 0, 2.45), (0.14, SEAT_W - 0.3, 0.55), "shell", rot=tilt, bevel=0.06, segments=2)
    # Its back: a darker grey, a net pocket, the footrest folded up.
    box(B(-0.38, 0, 1.0), (0.05, SEAT_W - 0.3, 0.9), "shellDark", rot=tilt, bevel=0.02, segments=1)
    box(B(-0.4, 0, 0.1), (0.04, SEAT_W - 0.5, 0.25), "black", rot=tilt)
    # The grab handle on its aisle corner, and the buckle at the pan's back.
    box(B(-0.15, aisle_side * (SEAT_W / 2 - 0.12), 2.85), (0.13, 0.21, 0.08), "seatFrame", rot=tilt, bevel=0.03, segments=1)
    box(P(-0.48, -aisle_side * 0.25, 1.66), (0.12, 0.09, 0.04), "buckle", rot=R, bevel=0.01, segments=1)
    box(P(-0.48, aisle_side * 0.3, 1.66), (0.1, 0.07, 0.035), "metal", rot=R, bevel=0.008, segments=1)
    SEATS.append({"x": x, "y": y, "z": 1.63, "kind": kind})


def armrest(x, y):
    """An armrest between two seats or on the aisle: grey vinyl on a dark
    arm (at the seat's back: its back is aft, +x)."""
    box((x + 0.05, y, 1.95), (1.25, 0.2, 0.12), "shell", bevel=0.05, segments=2)
    box((x + 0.4, y, 1.7), (0.18, 0.12, 0.4), "seatFrame")


# THE FRONT: the driver's seat and his dash behind the windshield, the door's
# steps on the right, a rail and a low partition behind both; a screen hung
# from the ceiling over the aisle.
def front():
    # The windshield, all across, leant back; the cap over it.
    gy = WALL_Y - 0.1
    face([(0.0, -gy, 2.0), (0.0, gy, 2.0), (-0.45, gy, 6.1), (-0.45, -gy, 6.1)], "window", normal=(1, 0, 0.11))
    WINDOWS.append((0.0, 0, 7.6))
    box((0.2, 0.0, 6.45), (1.4, 2 * WALL_Y, 0.75), "dash", bevel=0.05, segments=1)
    for side in (1, -1):
        face([(-0.5, side * WALL_Y, 0.0), (0.05, side * WALL_Y, 0.0), (0.05, side * WALL_Y, 6.82), (-0.5, side * WALL_Y, 6.82)], "pillar", normal=(0, -side, 0))
    # The dash, low across under it.
    box((0.75, 0.0, 1.5), (1.3, 2 * WALL_Y - 0.3, 1.0), "dash", bevel=0.1, segments=2)
    box((1.4, -2.2, 2.08), (0.5, 1.4, 0.36), "black", bevel=0.05, segments=1)
    # The driver's seat and wheel (left).
    box((3.0, -2.35, 1.35), (1.4, 1.5, 0.45), "seatFrame", bevel=0.12, segments=2)
    box((3.6, -2.35, 2.6), (0.35, 1.5, 2.3), "seatFrame", rot=Matrix.Rotation(math.radians(12), 3, "Y"), bevel=0.12, segments=2)
    tube([(1.95 - 0.15 * math.sin(a * math.pi / 8), -2.35 + 0.7 * math.cos(a * math.pi / 8), 2.55 + 0.65 * math.sin(a * math.pi / 8)) for a in range(17)], 0.05, "black")
    # The door (right): its glass in the band, its rail.
    gy2 = WALL_Y + 0.02
    face([(1.2, gy2, WIN_Z0), (3.9, gy2, WIN_Z0), (3.9, gy2, WIN_Z1), (1.2, gy2, WIN_Z1)], "window", normal=(0, -1, 0))
    WINDOWS.append((2.55, 1, 2.7))
    for x in (1.2, 3.9):
        box((x, WALL_Y - 0.04, (WIN_Z0 + WIN_Z1) / 2), (0.3, 0.12, WIN_Z1 - WIN_Z0), "pillar", bevel=0.04, segments=2)
    tube([(4.2, 1.25, 0.0), (4.2, 1.25, 3.2), (3.8, 1.25, 3.6)], 0.05, "metal")
    # The partition behind both, waist high, a rail over it.
    for side, y0, y1 in ((-1, 0.72, WALL_Y), (1, 1.25, WALL_Y)):
        box((4.6, side * (y0 + y1) / 2, 1.6), (0.12, y1 - y0, 3.2), "shellDark", bevel=0.03, segments=1)
        tube([(4.6, side * y0, 3.2), (4.6, side * y1, 3.2)], 0.045, "metal")
    # The screen over the aisle, down from the ceiling.
    box((4.4, 0.0, 6.55), (0.12, 0.2, 0.5), "black")
    box((4.4, 0.0, 6.05), (0.14, 1.9, 1.1), "black", bevel=0.03, segments=1)
    face([(4.32, -0.88, 5.55), (4.32, 0.88, 5.55), (4.32, 0.88, 6.52), (4.32, -0.88, 6.52)], "screen", normal=(1, 0, 0))
    # A curtain drawn back by the driver.
    box((4.75, -3.6, 4.2), (0.12, 0.6, 2.4), "curtain", bevel=0.05, segments=2)


# THE BACK: the washroom's door on the left, its sign; the wall.
WASH = 4.4


def back(x):
    """The back wall; the washroom in the back left corner (where the last
    row's seats on that side would be), its door on the aisle."""
    wall_across(x, "wall", facing=-1)
    x0 = x - WASH
    box((x0 + WASH / 2, -(0.74 + WALL_Y) / 2, 3.1), (WASH, WALL_Y - 0.74, 6.2), "door", bevel=0.03, segments=1)
    face([(x0 + 0.9, -0.735, 0.2), (x0 + 3.3, -0.735, 0.2), (x0 + 3.3, -0.735, 5.9), (x0 + 0.9, -0.735, 5.9)], "wall", normal=(0, 1, 0))
    box((x0 + 3.0, -0.71, 3.1), (0.08, 0.06, 0.5), "metal", bevel=0.01, segments=1)
    face([(x0 + 1.7, -0.73, 5.3), (x0 + 2.5, -0.73, 5.3), (x0 + 2.5, -0.73, 5.6), (x0 + 1.7, -0.73, 5.6)], "signGreen", normal=(0, 1, 0))


# Bits left on seats nobody is in: a bag, a takeout box, the paper.
def left_on(x, y, what):
    # (The seat faces the front, -x: its back is at x + 0.62.)
    if what == "bag":
        box((x + 0.15, y, 2.0), (0.55, 0.95, 0.75), "bag", bevel=0.16, segments=3)
    elif what == "takeout":
        box((x - 0.15, y, 1.76), (0.7, 0.7, 0.22), "takeout", bevel=0.04, segments=2)
    else:
        box((x - 0.1, y, 1.66), (0.9, 0.7, 0.05), "paper", rot=Matrix.Rotation(0.3, 3, "Z"))


# THE COACH.
shell(FRONT, BACK)
def wall_strip(xa, xb, side):
    y = side * WALL_Y
    face([(xa, y, WIN_Z0), (xb, y, WIN_Z0), (xb, y, WIN_Z1), (xa, y, WIN_Z1)], "wall", toward=((xa + xb) / 2, 0.0, 3.4))


for side in (1, -1):
    # (Up front on the door's side, the door: see front().)
    start = 4.4 if side > 0 else 0.3
    bands(start, BACK - 0.3, side)
    wall_strip(BACK - 0.3, BACK, side)
    if side > 0:
        wall_strip(0.0, 1.2, side)
        wall_strip(3.9, start, side)
    else:
        wall_strip(0.0, start, side)
racks(4.9, BACK - 0.2)
ceiling_details(FRONT + 0.8, BACK - 0.2)
front()
back(BACK)
# Each row: two seats either side, an armrest between and on the aisle.
for r in range(ROWS):
    x = SEATS_FROM + PITCH * r
    for side in (1, -1):
        if side < 0 and x > BACK - WASH - 1.0:
            continue
        for v in (1.47, 3.0):
            # (Its aisle side: toward the aisle, in its own frame.)
            seat(x, side * v, aisle_side=side)
        for v in (0.78, 2.24):
            armrest(x, side * v)
LEFT = {(SEATS_FROM + PITCH * 3, 1.47): "bag", (SEATS_FROM + PITCH * 6, -3.0): "takeout", (SEATS_FROM + PITCH * 8, 3.0): "paper", (SEATS_FROM + PITCH * 8, -1.47): "bag"}
for (x, y), what in LEFT.items():
    left_on(x, y, what)
    for st in SEATS:
        if st["x"] == x and st["y"] == y:
            st["kind"] = what
# The exit's sign over the back windows, a sticker by the door.
face([(BACK - 6.0, WALL_Y - 0.03, 5.15), (BACK - 5.2, WALL_Y - 0.03, 5.15), (BACK - 5.2, WALL_Y - 0.03, 5.32), (BACK - 6.0, WALL_Y - 0.03, 5.32)], "signGreen", normal=(0, -1, 0))

coach = finish("bus")
print(len(SEATS), "seats")
materials(coach)


WIN_POWER = float(os.environ.get("WIN_POWER", "22"))
# THE LIGHTS: the day through the windows - soft and bright, a little cool -
# the strips under the racks, a few reading lights on.
for x, side, w in WINDOWS:
    if side == 0:
        area(f"wind{x:.1f}", (x + 0.5, 0.0, 4.1), (3.8, 7.0), WIN_POWER * 2.2, (0.95, 0.97, 1.0), (0, math.radians(-78), 0))
        continue
    # (Just inside the glass, facing in.)
    area(f"win{x:.1f}{side}", (x, side * (WALL_Y - 0.25), 3.55), (w, 2.9), WIN_POWER, (0.93, 0.96, 1.0), (-side * math.pi / 2, 0, 0))
for side in (1, -1):
    area(f"strip{side}", ((4.9 + BACK) / 2, side * (RACK_Y + 0.07), 5.5), (BACK - 5.5, 0.08), 30.0, (0.45, 0.62, 1.0), (0, 0, 0))
for x, y, z in READING:
    spot(f"read{x:.1f}{y}", (x, y, z), 10.0, 40, (1.0, 0.93, 0.82), blend=0.45, radius=0.03)
world((0.55, 0.6, 0.66), float(os.environ.get("SKY", "0.25")))


CAMS = {
    # Stood in the aisle up front, down the coach.
    "aisle": ((5.0, 0.2, 5.4), (30.0, -0.2, 2.9), 66),
    # From the back, forward.
    "back": ((BACK - 1.0, -0.2, 5.2), (6.0, 0.3, 3.0), 62),
    # In close on a window seat.
    "window": ((SEATS_FROM + PITCH * 4 + 2.6, 0.4, 3.8), (SEATS_FROM + PITCH * 4, -3.0, 3.3), 55),
    # One seat from in front of it.
    "seat": ((SEATS_FROM + PITCH * 2 - 1.4, 0.3, 3.9), (SEATS_FROM + PITCH * 2, 2.2, 2.6), 75),
    # The front, from the first rows.
    "front": ((12.0, -0.5, 4.8), (0.5, 0.6, 3.6), 70),
}
previews(CAMS, "bus")


# THE GAME'S ROOM (EXPORT): its spots are the seats - what is in each
# (SEAT_KINDS) - and its anchors the coach's measures.
SEAT_KINDS = ["row", "bag", "takeout", "paper"]
ANCHORS = [FRONT, BACK, WALL_Y, SEATS_FROM, PITCH, ROWS]
if EXPORT:
    spots = [{"x": st["x"], "y": st["y"], "z": st["z"], "angle": math.pi, "kind": st["kind"]} for st in SEATS]
    export_room(coach, EXPORT, spots, SEAT_KINDS, ANCHORS)
