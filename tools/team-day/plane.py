# A TOOL, not part of the game: the team plane's cabin at night, for the
# team's day in 3D (see src/ui/views/LiveGame/court3d/teamDay/) - a charter
# 757 fitted out for a team, as the reference photos have it (the project's
# team-day/refs/plane/): club tables up front, then rows of big leather
# recliners two and two either side of one aisle, the team's logo on each
# headrest and a basketball's seams stitched into each back, windows in
# their reveals with the shades half down, the bins with their LED cove
# glowing up onto the ceiling, a partition with its wood door frame, the
# galley lit through the door at the front.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (the lightmap: no colors in it, so each team's seats and cove take
# their own colors when the game draws it - see teamDay/room.ts).
#
#   python runbpy.py tools/team-day/plane.py -- <out dir>
#     PREVIEW=aisle,club,window: Cycles pictures of it in a team's colors
#     EXPORT=public/img/team-day/plane.bin.gz: the game's room, plus
#       plane-light.webp beside it (LM: the lightmap's size, BAKE_SAMPLES)
#
# Feet, Blender's frame: x along the cabin from the front bulkhead (x 0)
# aft, y across from the aisle's middle (the game's y is this turned round -
# its frame is left-handed), z up from the floor.
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(23)

# THE MATERIALS, by number (as room.ts ROOM_MATERIALS has them) - for the
# bake, each with about the share of light it gives back; the team's own
# (seat, seatDark, stitch, logo, cove, bag) as a dark team's would.
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("carpet", "#1c2230", 1.0, None),
    ("wall", "#d9d6cf", 0.6, None),
    ("bin", "#e3e0d9", 0.5, None),
    ("seam", "#8f8c86", 0.8, None),
    ("psu", "#c9c6bf", 0.6, None),
    ("ceiling", "#ecebe6", 0.7, None),
    ("cove", "#ffffff", 0.5, ("#3aa0ff", 6.0)),
    ("downlight", "#ffffff", 0.5, ("#ffd9a8", 12.0)),
    ("window", "#05070c", 0.1, None),
    ("reveal", "#cfccc5", 0.6, None),
    ("shade", "#e8e5de", 0.8, None),
    ("seat", "#1d2a3a", 0.45, None),
    ("seatDark", "#141b26", 0.5, None),
    ("stitch", "#c4ced4", 0.6, None),
    ("logo", "#c4ced4", 0.6, None),
    ("console", "#d7d4cd", 0.5, None),
    ("tableTop", "#202a36", 0.35, None),
    ("metal", "#9a9da2", 0.25, None),
    ("pillow", "#f2f1ee", 0.9, None),
    ("partition", "#232831", 0.5, None),
    ("wood", "#a8763f", 0.4, None),
    ("exitSign", "#ffffff", 0.5, ("#ff3b2f", 4.0)),
    ("galley", "#d8d6d0", 0.4, None),
    ("galleyLight", "#ffffff", 0.5, ("#fff1dc", 10.0)),
    ("black", "#0b0c0e", 0.5, None),
    ("bag", "#1d2a3a", 0.7, None),
    ("cards", "#f4f2ec", 0.6, None),
    ("domino", "#111214", 0.3, None),
    ("readingLight", "#ffffff", 0.5, ("#fff4e0", 16.0)),
    ("strap", "#b3262b", 0.6, None),
    ("pathLight", "#ffffff", 0.5, ("#ffcf8a", 3.0)),
    ("screen", "#0a0d12", 0.2, None),
    # On the club tables (see spread, refs/road-trip): the money in the
    # game, a speaker, takeout, drinks; the coaches' tablets and coffee.
    ("cash", "#a3ad93", 0.8, None),
    ("cashBand", "#e6dfc4", 0.7, None),
    ("speaker", "#1d3a4b", 0.85, None),
    ("speakerEnd", "#121416", 0.6, None),
    ("takeout", "#151618", 0.35, None),
    ("rice", "#e6dbbf", 0.8, None),
    ("greens", "#6d973c", 0.7, None),
    ("meat", "#7a4a2a", 0.6, None),
    ("deli", "#dfe5e6", 0.3, None),
    ("bottle", "#c9dde8", 0.12, None),
    ("bottleCap", "#2b6fcf", 0.4, None),
    ("sports", "#ef7a1d", 0.25, None),
    ("sportsCap", "#f2f2ef", 0.4, None),
    ("tablet", "#0d0f12", 0.15, None),
    ("tabletCase", "#2b2e33", 0.6, None),
    ("cup", "#f1efe9", 0.7, None),
    ("cupLid", "#ffffff", 0.5, None),
]
set_materials(MATS)


# THE MESH: see roomkit (the logo's and the stitching's uv on it).


# THE CABIN'S SECTION: its right half, from the middle of the aisle's floor
# round to the middle of the ceiling (y, z), in pieces by material.
WIN_Z0, WIN_Z1 = 2.55, 4.45
WALL_Y = 5.8
SECTION = [
    ("carpet", [(0.0, 0.0), (1.05, 0.0), (5.2, 0.0)]),
    ("wall", [(5.2, 0.0), (5.42, 0.55), (5.6, 1.2), (5.72, 1.9), (5.8, WIN_Z0)]),
    # (The windows' band, bay by bay - see bay().)
    ("wall", [(5.8, WIN_Z1), (5.7, 4.75), (5.55, 4.98), (5.4, 5.12)]),
    ("psu", [(5.4, 5.12), (4.3, 5.15), (3.15, 5.2)]),
    ("bin", [(3.15, 5.2), (3.09, 5.55), (3.05, 5.9), (3.02, 6.26)]),
    ("bin", [(3.02, 6.26), (2.86, 6.3)]),
    ("cove", [(2.86, 6.3), (2.74, 6.33)]),
    ("ceiling", [(2.74, 6.33), (2.68, 6.62), (1.9, 6.88), (0.9, 7.02), (0.0, 7.06)]),
]
FRONT = 0.0
PART = 34.0
END = 52.0
PITCH = 20 / 12


def section_outline():
    """The section's edge all the way round (y, z), from the right side's
    foot up and over to the left's."""
    right = []
    for mat, pts in SECTION:
        for p in pts:
            if not right or right[-1] != p:
                right.append(p)
    # (Not the floor's points short of the wall, nor the ceiling's middle.)
    right = [p for p in right if p[0] > 0.0 and not (p[1] == 0.0 and p[0] < 5.0)]
    left = [(-y, z) for y, z in reversed(right)]
    return right + [(0.0, 7.06)] + left


def sweep(pts, x0, x1, mat, side, dx=1.0):
    """The section's piece swept along the cabin from x0 to x1, on the
    right (side 1) or the left (-1)."""
    n = max(1, round((x1 - x0) / dx))
    xs = [x0 + (x1 - x0) * i / n for i in range(n + 1)]
    for a, b in zip(xs, xs[1:]):
        for (y0, z0), (y1, z1) in zip(pts, pts[1:]):
            q = [(a, side * y0, z0), (b, side * y0, z0), (b, side * y1, z1), (a, side * y1, z1)]
            face(q, mat, toward=((a + b) / 2, 0.0, 3.6))


def shell(x0, x1):
    for side in (1, -1):
        for mat, pts in SECTION:
            sweep(pts, x0, x1, mat, side)


def clip_above(poly, zc, keep_above):
    out = []
    for i in range(len(poly)):
        a, b = poly[i], poly[(i + 1) % len(poly)]
        ina = (a[1] >= zc) == keep_above
        inb = (b[1] >= zc) == keep_above
        if ina:
            out.append(a)
        if ina != inb:
            t = (zc - a[1]) / (b[1] - a[1])
            out.append((a[0] + (b[0] - a[0]) * t, zc))
    return out


# Each window's shade, how far down (0 up, 1 shut): a cabin at night, most
# of them down.
def shade_of():
    r = rng.random()
    return 1.0 if r < 0.35 else 0.55 + 0.3 * rng.random() if r < 0.7 else 0.0 if r < 0.85 else 0.25


def bay(xa, xb, side, window=True):
    """The windows' band from xa to xb: the wall with the window's hole in
    it, its reveal back to the pane, and the pane with its shade."""
    y = side * WALL_Y
    to = ((xa + xb) / 2, 0.0, 3.6)
    if not window:
        face([(xa, y, WIN_Z0), (xb, y, WIN_Z0), (xb, y, WIN_Z1), (xa, y, WIN_Z1)], "wall", toward=to)
        return
    cx, cz, w, h = (xa + xb) / 2, 3.5, 0.84, 1.16
    hole = rounded_rect(cx, cz, w, h, 0.3)
    # The wall round the hole: from each point of it straight out to the
    # band's edge.
    outer = []
    for x, z in hole:
        dx, dz = x - cx, z - cz
        s = min((xb - xa) / 2 / abs(dx) if dx else 1e9, ((WIN_Z1 - cz) if dz > 0 else (cz - WIN_Z0)) / abs(dz) if dz else 1e9)
        outer.append((cx + dx * s, cz + dz * s))
    m = len(hole)
    for i in range(m):
        j = (i + 1) % m
        face([(hole[i][0], y, hole[i][1]), (outer[i][0], y, outer[i][1]), (outer[j][0], y, outer[j][1]), (hole[j][0], y, hole[j][1])], "wall", toward=to)
    # (The corners of the band the rays miss.)
    for (x, z) in ((xa, WIN_Z0), (xb, WIN_Z0), (xb, WIN_Z1), (xa, WIN_Z1)):
        best = min(range(m), key=lambda k: (outer[k][0] - x) ** 2 + (outer[k][1] - z) ** 2)
        a, b = outer[best], outer[(best + 1) % m]
        c = outer[(best - 1) % m]
        face([(x, y, z), (a[0], y, a[1]), (b[0], y, b[1])], "wall", toward=to)
        face([(x, y, z), (c[0], y, c[1]), (a[0], y, a[1])], "wall", toward=to)
    # The reveal: back into the wall, narrowing to the pane.
    depth = 0.3
    yp = side * (WALL_Y + depth)
    pane = [(cx + (x - cx) * 0.86, cz + (z - cz) * 0.88) for x, z in hole]
    for i in range(m):
        j = (i + 1) % m
        face([(hole[i][0], y, hole[i][1]), (hole[j][0], y, hole[j][1]), (pane[j][0], yp, pane[j][1]), (pane[i][0], yp, pane[i][1])], "reveal", toward=(cx, 0.0, cz))
    # The pane, and the shade down over it as far as it is.
    down = shade_of()
    ztop = max(z for _, z in pane)
    zbot = min(z for _, z in pane)
    zc = ztop - (ztop - zbot) * down
    glass = clip_above(pane, zc, False) if down > 0 else pane
    shade = clip_above(pane, zc, True) if down > 0 else []
    if len(glass) >= 3 and down < 1:
        face([(x, yp, z) for x, z in glass], "window", toward=(cx, 0.0, cz))
    if len(shade) >= 3:
        ys = side * (WALL_Y + depth - 0.04)
        face([(x, ys, z) for x, z in shade], "shade", toward=(cx, 0.0, cz))
        # Its pull, a little dark tab at the bottom.
        if down < 1:
            face([(cx - 0.08, ys - side * 0.005, zc + 0.02), (cx + 0.08, ys - side * 0.005, zc + 0.02), (cx + 0.08, ys - side * 0.005, zc + 0.09), (cx - 0.08, ys - side * 0.005, zc + 0.09)], "seam", toward=(cx, 0.0, cz))


def bands(x0, x1):
    """The windows' band all along both sides, a window to each bay."""
    n = round((x1 - x0) / PITCH)
    for side in (1, -1):
        for i in range(n):
            xa = x0 + i * PITCH
            bay(xa, xa + PITCH, side)


def section_y_at(mat_piece, z):
    for mat, pts in SECTION:
        if mat != mat_piece:
            continue
        for (y0, z0), (y1, z1) in zip(pts, pts[1:]):
            if min(z0, z1) <= z <= max(z0, z1) and z1 != z0:
                return y0 + (y1 - y0) * (z - z0) / (z1 - z0)
    return None


def bin_details(x0, x1):
    """The bins' doors: a seam between each, a latch at the top of each, and
    the service strip under them - a reading light and an air vent a seat."""
    door = 4.25
    n = round((x1 - x0) / door)
    for side in (1, -1):
        for i in range(n + 1):
            x = x0 + (x1 - x0) * i / n
            pts = []
            for z in (5.22, 5.55, 5.9, 6.25):
                y = section_y_at("bin", z) - 0.01
                pts.append((x, side * y, z))
            for (a, b) in zip(pts, pts[1:]):
                face([(a[0] - 0.02, a[1], a[2]), (a[0] + 0.02, a[1], a[2]), (b[0] + 0.02, b[1], b[2]), (b[0] - 0.02, b[1], b[2])], "seam", toward=(x, 0, 5.7))
            if i < n:
                xm = x + (x1 - x0) / n / 2
                y = section_y_at("bin", 6.05) - 0.03
                box((xm, side * y, 6.05), (0.5, 0.06, 0.09), "seam", bevel=0.02, segments=2)


def ceiling_details(x0, x1, every=4.5):
    """The ceiling's lights - two rows of little downlights in their rings -
    and its panels' seams."""
    n = round((x1 - x0) / every)
    for i in range(n):
        x = x0 + every * (i + 0.5)
        for y in (-1.25, 1.25):
            z = 7.06 - 0.075 * abs(y) - 0.012
            ring((x, y, z), 0.11, 0.17, "metal", normal=(0, 0, -1))
            ring((x, y, z - 0.003), 0.0, 0.11, "downlight", normal=(0, 0, -1))
            DOWNLIGHTS.append((x, y, z - 0.05))
    for i in range(1, round((x1 - x0) / 5.0)):
        x = x0 + 5.0 * i
        pts = [(y, 7.06 - 0.08 * abs(y) - 0.006) for y in (-2.6, -1.7, 0.0, 1.7, 2.6)]
        for (ya, za), (yb, zb) in zip(pts, pts[1:]):
            face([(x - 0.015, ya, za), (x + 0.015, ya, za), (x + 0.015, yb, zb), (x - 0.015, yb, zb)], "seam", normal=(0, 0, -1))


DOWNLIGHTS = []
READING = []


def path_lights(x0, x1):
    """The floor's path lights along the aisle, either side."""
    x = x0 + 1.5
    while x < x1 - 1:
        for y in (-1.06, 1.06):
            face([(x - 0.08, y - 0.02, 0.006), (x + 0.08, y - 0.02, 0.006), (x + 0.08, y + 0.02, 0.006), (x - 0.08, y + 0.02, 0.006)], "pathLight", normal=(0, 0, 1))
        x += 3.0


def wall_across(x, mat, door=None, facing=1, thick=0.15):
    """A wall across the cabin at x (a bulkhead, a partition), its outline
    the section's, with a door (half width, height) through the middle."""
    out = section_outline()
    if door:
        hw, hh = door
        # (Up round the door from the floor.)
        loop = [(hw, 0.0)] + out + [(-hw, 0.0), (-hw, hh), (hw, hh)]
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
    if door:
        hw, hh = door
        # The door's sides and top, through the wall, and its wood frame.
        x0, x1 = x - facing * thick, x
        face([(x0, -hw, 0), (x1, -hw, 0), (x1, -hw, hh), (x0, -hw, hh)], "wood", normal=(0, 1, 0))
        face([(x0, hw, 0), (x1, hw, 0), (x1, hw, hh), (x0, hw, hh)], "wood", normal=(0, -1, 0))
        face([(x0, -hw, hh), (x1, -hw, hh), (x1, hw, hh), (x0, hw, hh)], "wood", normal=(0, 0, -1))
        for xf, f2 in ((x1, facing), (x0, -facing)):
            xx = xf + f2 * 0.03
            box((xx, -hw - 0.09, hh / 2), (0.06, 0.18, hh), "wood", bevel=0.015, segments=2)
            box((xx, hw + 0.09, hh / 2), (0.06, 0.18, hh), "wood", bevel=0.015, segments=2)
            box((xx, 0.0, hh + 0.09), (0.06, 2 * hw + 0.36, 0.18), "wood", bevel=0.015, segments=2)


# THE SEATS. A recliner: its pan, its back leant back, its headrest, two
# armrests with cream sides, its shell; the team's logo on its headrest and a
# basketball's seams stitched into its back - in its own frame (u the way
# it faces, v across, z up, from the middle of its pan on the floor).
SEATS = []


def seat(x, y, facing, kind="row", recline=12.0, stitch=True):
    ang = 0.0 if facing > 0 else math.pi
    R = Matrix.Rotation(ang, 3, "Z")

    def P(u, v, z):
        return tuple(Vector((x, y, 0)) + R @ Vector((u, v, z)))

    # The base and the pan.
    box(P(-0.02, 0, 0.62), (1.56, 1.6, 1.0), "seatDark", rot=R, bevel=0.06, segments=2)
    box(P(0.12, 0, 1.33), (1.5, 1.46, 0.5), "seat", rot=R, bevel=0.14, segments=4)
    # The back, leant back from the rear of the pan.
    tilt = R @ Matrix.Rotation(-math.radians(recline), 3, "Y")
    def B(u, v, z):
        # (In the back's own frame: u out of its face, z up it, from the
        # bottom of its face at the back of the pan.)
        base = Vector((x, y, 0)) + R @ Vector((-0.62, 0, 1.45))
        return tuple(base + tilt @ Vector((u, v, z)))

    box(B(-0.2, 0, 1.25), (0.42, 1.56, 2.6), "seat", rot=tilt, bevel=0.13, segments=4)
    # Its hard shell behind.
    box(B(-0.46, 0, 1.2), (0.12, 1.6, 2.5), "seatDark", rot=tilt, bevel=0.05, segments=2)
    # The headrest's cushion, a little proud of it.
    box(B(0.03, 0, 2.2), (0.1, 1.06, 0.62), "seat", rot=tilt, bevel=0.045, segments=3)
    # The logo on it, and the stitching under it.
    lu = 0.085
    c0 = Vector(B(lu, 0, 2.21))
    du = tilt @ Vector((0, 0.17, 0))
    dz = tilt @ Vector((0, 0, 0.17))
    q = [c0 - du - dz, c0 + du - dz, c0 + du + dz, c0 - du + dz]
    nrm = tilt @ Vector((1, 0, 0))
    lf = face([tuple(p) for p in q], "logo", normal=nrm)
    # (Upright on the headrest, read from in front of it: v the logo's left
    # to right as the seat faces you.)
    for loop in lf.loops:
        p = loop.vert.co - c0
        loop[UV].uv = (0.5 + p.dot(du) / (2 * du.length_squared), 0.5 + p.dot(dz) / (2 * dz.length_squared))
    if stitch:
        stitching(B, tilt)
    # The armrests: cream sides, a leather pad on top, a cup holder in the
    # inner one's front.
    for v in (-0.89, 0.89):
        box(P(0.02, v, 1.05), (1.6, 0.26, 1.86), "console", rot=R, bevel=0.05, segments=2)
        box(P(0.02, v, 2.03), (1.52, 0.3, 0.14), "seat", rot=R, bevel=0.05, segments=2)
    ring(P(0.55, 0.89, 2.105), 0.07, 0.1, "metal", normal=(0, 0, 1))
    ring(P(0.55, 0.89, 2.11), 0.0, 0.07, "black", normal=(0, 0, 1))
    # The seat's base on its rails.
    box(P(-0.02, 0, 0.05), (1.5, 1.2, 0.1), "metal", rot=R)
    SEATS.append({"x": x, "y": y, "z": 1.58, "facing": facing, "kind": kind})


def stitching(B, tilt):
    """A basketball's seams on the back's face: down its middle, across it,
    and the two curves either side - thin stitched strips of the trim."""
    nrm = tilt @ Vector((1, 0, 0))
    u = 0.016

    def strip(pts, w=0.02):
        for (v0, z0), (v1, z1) in zip(pts, pts[1:]):
            a, b = Vector(B(u, v0, z0)), Vector(B(u, v1, z1))
            d = (b - a).normalized()
            side = nrm.cross(d) * (w / 2)
            face([tuple(a - side), tuple(a + side), tuple(b + side), tuple(b - side)], "stitch", normal=nrm)

    zc, zh = 1.0, 0.78
    strip([(0.0, zc - zh), (0.0, zc + zh)])
    strip([(-0.62, zc), (0.62, zc)])
    for sgn in (-1, 1):
        pts = []
        for i in range(17):
            t = -1 + 2 * i / 16
            pts.append((sgn * (0.62 - 0.24 * (1 - t * t)), zc + t * zh * 0.92))
        strip(pts)


def table(x0, x1, y0, y1, props=None):
    """A club table between two pairs of seats: a leather top with its
    cup holders and its strap, on a pedestal."""
    xc, yc = (x0 + x1) / 2, (y0 + y1) / 2
    box((xc, yc, 2.36), (x1 - x0, y1 - y0, 0.11), "tableTop", bevel=0.04, segments=3)
    box((xc, yc, 2.27), (x1 - x0 - 0.1, y1 - y0 - 0.1, 0.08), "seatDark", bevel=0.02, segments=2)
    box((xc, yc, 1.15), (0.3, 0.3, 2.2), "metal", bevel=0.03, segments=2)
    box((xc, yc, 0.04), (1.0, 1.4, 0.08), "metal", bevel=0.02, segments=2)
    for cx in (x0 + 0.28, x1 - 0.28):
        for cy in (y0 + 0.3, y1 - 0.3):
            ring((cx, cy, 2.418), 0.075, 0.1, "metal", normal=(0, 0, 1))
            ring((cx, cy, 2.414), 0.0, 0.075, "black", normal=(0, 0, 1))
    # The strap across it.
    box((xc + 0.35, yc, 2.42), (0.09, y1 - y0 + 0.02, 0.016), "strap")
    if props == "cards":
        cards(x0, x1, y0, y1, rng)
    elif props == "dominoes":
        # Dominoes: a line down the middle, a hand stood up at each place.
        for i in range(10):
            box((xc - 0.8 + 0.17 * i, yc + (0.09 if i % 2 else 0.0), 2.43), (0.16, 0.08, 0.03), "domino", bevel=0.008, segments=1)
        for px, py in ((x0 + 0.4, y0 + 0.8), (x1 - 0.4, y1 - 0.8)):
            for k in range(5):
                box((px, py - 0.2 + 0.09 * k, 2.48), (0.03, 0.08, 0.16), "domino", bevel=0.006, segments=1)


def cards(x0, x1, y0, y1, r):
    """A game of cards: a pile, a hand face down at each place, a bottle of
    water or two."""
    xc, yc = (x0 + x1) / 2, (y0 + y1) / 2
    for i in range(9):
        a = r.uniform(-0.5, 0.5)
        box((xc - 0.1 + r.uniform(-0.05, 0.05), yc + r.uniform(-0.05, 0.05), 2.42 + 0.004 * i), (0.29, 0.2, 0.004), "cards", rot=Matrix.Rotation(a, 3, "Z"))
    for px, py in ((x0 + 0.45, y0 + 0.75), (x0 + 0.45, y1 - 0.75), (x1 - 0.45, y0 + 0.75), (x1 - 0.45, y1 - 0.75)):
        for k in range(3):
            box((px + 0.03 * k, py + 0.02 * k, 2.425 + 0.004 * k), (0.29, 0.2, 0.004), "cards", rot=Matrix.Rotation(0.3 * k - 0.3, 3, "Z"))


TOP = 2.42


def window_end(y0, y1, side):
    """The table's end by the window, and which way is in from it."""
    return (y1 if side > 0 else y0), -side


def drinks(x0, x1, y0, y1, side):
    """Water by the window, at both ends of the table."""
    wy, inward = window_end(y0, y1, side)
    bottle((x0 + 0.32, wy + inward * 0.32, TOP), h=0.72, r=0.11)
    bottle((x1 - 0.32, wy + inward * 0.32, TOP), h=0.72, r=0.11)


def spread(x0, x1, y0, y1, side, r):
    """After a win (see planeScene.ts), as on the road-trip film
    (refs/road-trip): money in the game - a loose pot by the deck, a
    banded stack, a wad at two places - a speaker going by the window, the
    takeout come on board (one open at a place, one shut), a sports drink
    and a deli cup."""
    xc, yc = (x0 + x1) / 2, (y0 + y1) / 2
    wy, inward = window_end(y0, y1, side)
    ay = y0 if side > 0 else y1
    # The pot.
    for i in range(7):
        a = r.uniform(-0.7, 0.7)
        box((xc + 0.32 + r.uniform(-0.14, 0.14), yc + r.uniform(-0.18, 0.18), TOP + 0.006 + 0.006 * i), (0.51, 0.22, 0.004), "cash", rot=Matrix.Rotation(a, 3, "Z"))
    R = Matrix.Rotation(0.25, 3, "Z")
    at = Vector((xc + 0.42, yc + inward * 0.55, TOP + 0.04))
    box(tuple(at), (0.51, 0.22, 0.075), "cash", rot=R)
    box(tuple(at), (0.09, 0.226, 0.079), "cashBand", rot=R)
    # A wad by two of the hands.
    for px, py in ((x1 - 0.85, ay + inward * -0.75), (x0 + 0.85, wy + inward * 0.75)):
        a = r.uniform(-0.5, 0.5)
        box((px, py, TOP + 0.03), (0.5, 0.22, 0.055), "cash", rot=Matrix.Rotation(a, 3, "Z"))
        box((px + 0.06, py + 0.03, TOP + 0.062), (0.5, 0.22, 0.006), "cash", rot=Matrix.Rotation(a + 0.4, 3, "Z"))
    # The speaker, on its side along the window end.
    sx, sy = xc - 0.15, wy + inward * 0.42
    cylinder((sx, sy, TOP + 0.235), 0.225, 0.86, "speaker", n=24, axis=(1, 0, 0))
    for e in (-1, 1):
        cylinder((sx + e * 0.45, sy, TOP + 0.235), 0.24, 0.05, "speakerEnd", n=24, axis=(1, 0, 0))
    box((sx, sy, TOP + 0.02), (0.6, 0.22, 0.04), "speakerEnd", bevel=0.01, segments=1)
    # Takeout: one open at a place on the aisle side, its lid up behind it.
    cx, cy = x0 + 1.05, ay + inward * -0.62
    box((cx, cy, TOP + 0.065), (0.7, 0.7, 0.12), "takeout", bevel=0.02, segments=1)
    box((cx + 0.42, cy, TOP + 0.4), (0.1, 0.7, 0.66), "takeout", rot=Matrix.Rotation(math.radians(-14), 3, "Y"), bevel=0.02, segments=1)
    for mat, dx, dy, w, d in (("rice", -0.12, -0.12, 0.36, 0.3), ("greens", 0.12, -0.1, 0.28, 0.34), ("meat", 0.0, 0.17, 0.48, 0.22)):
        box((cx + dx, cy + dy, TOP + 0.135), (w, d, 0.05), mat, bevel=0.02, segments=1)
    # One shut, by the window.
    box((x1 - 0.55, wy + inward * 0.95, TOP + 0.075), (0.62, 0.62, 0.15), "takeout", bevel=0.03, segments=1)
    # A sports drink and a deli cup.
    tx, ty = x1 - 0.95, wy + inward * 0.35
    cylinder((tx, ty, TOP + 0.29), 0.11, 0.58, "sports", n=10)
    cylinder((tx, ty, TOP + 0.62), 0.07, 0.08, "sportsCap", n=10)
    cylinder((xc + 0.55, ay + inward * -0.35, TOP + 0.09), 0.2, 0.18, "deli", n=14, r2=0.22)


def coaches(x0, x1, y0, y1, side):
    """The coaches' table: a tablet at each place, coffee, water."""
    xc, yc = (x0 + x1) / 2, (y0 + y1) / 2
    for px, py, a in ((x0 + 0.7, y0 + 0.85, 0.1), (x1 - 0.7, y1 - 0.85, 3.0), (x0 + 0.75, y1 - 0.9, -0.15)):
        R = Matrix.Rotation(a, 3, "Z")
        box((px, py, TOP + 0.02), (0.62, 0.86, 0.035), "tabletCase", rot=R, bevel=0.015, segments=1)
        box((px, py, TOP + 0.04), (0.55, 0.79, 0.006), "tablet", rot=R)
    cup((x1 - 0.5, y0 + 0.5, TOP))
    cup((x0 + 0.5, y1 - 0.45, TOP))
    drinks(x0, x1, y0, y1, side)


def pillow(x, y, facing):
    """A white pillow left on a seat, against its back."""
    box((x + facing * -0.25, y, 1.85), (0.38, 1.1, 0.62), "pillow", rot=Matrix.Rotation(math.radians(-facing * 14), 3, "Y"), bevel=0.16, segments=3)


def bag(x, y, facing):
    """A team backpack on a seat, the logo on its front."""
    box((x + facing * 0.05, y, 1.95), (0.55, 1.0, 0.75), "bag", bevel=0.16, segments=3)
    c = Vector((x + facing * 0.05 + facing * 0.283, y, 1.98))
    dv = Vector((0, 0.16, 0))
    dz = Vector((0, 0, 0.16))
    q = [c - dv - dz, c + dv - dz, c + dv + dz, c - dv + dz]
    f = face([tuple(p) for p in q], "logo", normal=(facing, 0, 0))
    for loop in f.loops:
        p = loop.vert.co - c
        loop[UV].uv = (0.5 + p.y * facing / 0.32, 0.5 + p.z / 0.32)


def galley(x0, x1):
    """The galley through the front door: its cabinets, lit."""
    hw = 2.6
    face([(x0, -hw, 0), (x1, -hw, 0), (x1, hw, 0), (x0, hw, 0)], "carpet", normal=(0, 0, 1))
    face([(x0, -hw, 7.0), (x1, -hw, 7.0), (x1, hw, 7.0), (x0, hw, 7.0)], "galley", normal=(0, 0, -1))
    face([(x0, -hw, 0), (x0, hw, 0), (x0, hw, 7.0), (x0, -hw, 7.0)], "galley", normal=(1, 0, 0))
    for s in (-1, 1):
        face([(x0, s * hw, 0), (x1, s * hw, 0), (x1, s * hw, 7.0), (x0, s * hw, 7.0)], "galley", normal=(0, -s, 0))
    # Cabinets and a counter along its far wall.
    box((x0 + 0.9, 0, 1.6), (1.6, 4.6, 3.2), "galley", bevel=0.02, segments=1)
    box((x0 + 1.0, 0, 3.24), (1.8, 4.8, 0.08), "metal")
    for i in range(6):
        box((x0 + 1.71, -2.0 + 0.8 * i, 1.6), (0.02, 0.7, 2.9), "metal")
    face([(x0 + 0.5, -1.0, 6.98), (x0 + 3.5, -1.0, 6.98), (x0 + 3.5, 1.0, 6.98), (x0 + 0.5, 1.0, 6.98)], "galleyLight", normal=(0, 0, -1))


def exit_sign(x, facing):
    box((x + facing * 0.06, 0.0, 6.58), (0.06, 0.9, 0.3), "black", bevel=0.02, segments=1)
    face([(x + facing * 0.095, -0.38, 6.47), (x + facing * 0.095, 0.38, 6.47), (x + facing * 0.095, 0.38, 6.69), (x + facing * 0.095, -0.38, 6.69)], "exitSign", normal=(facing, 0, 0))


def reading_light(x, y, z):
    """A reading light on in the strip under the bins, over a seat."""
    ring((x, y, z - 0.006), 0.0, 0.07, "readingLight", normal=(0, 0, -1))
    READING.append((x, y, z - 0.04))


# THE CABIN.
shell(FRONT, END)
bands(FRONT + 1.0, END - 1.0)
for side in (1, -1):
    # (The bands' ends, before the first window and after the last.)
    for xa, xb in ((FRONT, FRONT + 1.0), (FRONT + 1.0 + round((END - 2 - FRONT) / PITCH) * PITCH, END)):
        bay(xa, xb, side, window=False)
bin_details(FRONT, END)
ceiling_details(FRONT, END)
path_lights(FRONT, END)
wall_across(FRONT, "partition", door=(1.1, 6.3), facing=1)
exit_sign(FRONT, 1)
galley(FRONT - 4.5, FRONT - 0.15)
wall_across(PART, "partition", door=(1.1, 6.3), facing=-1)
exit_sign(PART, -1)
wall_across(END, "partition", door=None, facing=-1)

# Up front, the club tables: four seats round a table either side - the
# coaches' and the veterans'. Then the rows, two and two, to the
# partition; past it the rest of the cabin, darker.
PAIR = (2.05, 4.12)
CLUB_AFT, CLUB_FWD = 2.6, 9.3
# What is on the tables is the game's to show (see planeScene.ts tablesHidden):
# either one the card game's or the coaches', and the card game's the more
# after a win. (Groups: the cards 11 | 12, the coaches' 13 | 14, after a win
# 15 | 16 - right side | left; ghosts, see export_room.)
srng = random.Random(41)
# (For the previews only: SHOW=11,14,15 builds just those of them.)
SHOW = os.environ.get("SHOW")
assert not (SHOW and EXPORT), "SHOW is for previews"


def shows(n):
    return not SHOW or str(n) in SHOW.split(",")


for side in (1, -1):
    for v in PAIR:
        seat(CLUB_AFT, side * v, 1, kind="club")
        seat(CLUB_FWD, side * v, -1, kind="club")
    ya, yb = sorted((side * 1.2, side * 4.95))
    tx0, tx1 = CLUB_AFT + 1.75, CLUB_FWD - 1.75
    table(tx0, tx1, ya, yb)
    k = 0 if side > 0 else 1
    with group(11 + k):
        # (The right side's deal as it always was.)
        cards(tx0, tx1, ya, yb, rng if side > 0 else srng)
        drinks(tx0, tx1, ya, yb, side)
        if not shows(11 + k):
            for f in [f for f in bm.faces if f[GROUP] == 0]:
                bm.faces.remove(f)
    with group(13 + k):
        if shows(13 + k):
            coaches(tx0, tx1, ya, yb, side)
    with group(15 + k):
        if shows(15 + k):
            spread(tx0, tx1, ya, yb, side, srng)
ROWS = [14.0, 19.0, 24.0, 29.0, 38.5, 43.5, 48.5]
for x in ROWS:
    for side in (1, -1):
        for v in PAIR:
            seat(x, side * v, -1)
# Pillows and bags left on seats nobody is in (see the seats' flags).
LEFT = {(24.0, 4.12): "pillow", (29.0, -2.05): "pillow", (19.0, -4.12): "bag", (43.5, 2.05): "pillow", (38.5, -4.12): "pillow", (29.0, 4.12): "bag"}
for (x, y), what in LEFT.items():
    (pillow if what == "pillow" else bag)(x, y, -1)
    for st in SEATS:
        if st["x"] == x and st["y"] == y:
            st["kind"] = what
# Reading lights on over a few seats.
for x, y in ((14.0, 4.12), (24.0, -4.12), (CLUB_FWD, 4.12), (CLUB_AFT, -4.12), (43.5, -4.12)):
    reading_light(x, y, 5.15)

cabin = finish("cabin")
print(len(SEATS), "seats")

# MATERIALS for Blender: the team's (Dallas's, for the pictures) on its
# seats and cove.
TEAM = {"seat": "#1d2a3a", "seatDark": "#111821", "stitch": "#c4ced4", "logo": "#c4ced4", "bag": "#0064b1", "cove": "#2f8fff"}
materials(cabin, TEAM)


# THE LIGHTS: night, the cabin dimmed - the cove glowing up off the bins,
# the downlights low, a few reading lights on, the galley lit.
DIM_AFT = 0.45
for side in (1, -1):
    n = 13
    for i in range(n):
        xa = FRONT + (END - FRONT) * i / n
        xb = FRONT + (END - FRONT) * (i + 1) / n
        k = DIM_AFT if xa >= PART else 1.0
        # (Lying along the lip, facing up and in.)
        area(f"cove{side}{i}", ((xa + xb) / 2, side * 2.8, 6.34), ((xb - xa) * 0.98, 0.08), 14.0 * k, (1, 1, 1), (math.pi + math.radians(side * 40), 0, 0), cove=True)
WARM = (1.0, 0.86, 0.68)
for x, y, z in DOWNLIGHTS:
    k = DIM_AFT if x >= PART else 1.0
    spot(f"down{x:.1f}{y}", (x, y, z), 16.0 * k, 80, WARM, blend=0.85, radius=0.08)
for x, y, z in READING:
    spot(f"read{x:.1f}{y}", (x, y, z), 14.0, 38, (1.0, 0.93, 0.82), blend=0.45, radius=0.03)
area("galley", (FRONT - 2.4, 0, 6.9), (3.0, 2.0), 18.0, (1.0, 0.92, 0.8), (0, 0, 0))
world((0.02, 0.025, 0.04))


# THE PICTURES, to put by the photos.
CAMS = {
    # Stood at the back of the front rows, down the aisle to the front.
    "aisle": ((31.0, 0.35, 5.25), (2.0, -0.2, 3.6), 68),
    # Across the aisle at the right side's club table.
    "club": ((12.4, -0.7, 4.7), (5.6, 3.3, 2.4), 62),
    # In close on a window seat.
    "window": ((17.2, 1.3, 3.9), (14.6, 4.6, 2.8), 55),
    # From the front, back down the cabin.
    "back": ((1.2, -0.4, 5.3), (30.0, 0.5, 3.4), 62),
    # Over the right side's club table from the aisle.
    "table": ((5.95, 0.2, 4.5), (5.95, 3.2, 2.42), 52),
}
previews(CAMS, "plane")


# THE GAME'S ROOM (EXPORT): see roomkit. Its spots are the seats - what is
# in each (SEAT_KINDS) - and its anchors the cabin's measures.
SEAT_KINDS = ["row", "club", "pillow", "bag"]
ANCHORS = [FRONT, PART, END, WALL_Y, 2.86, 6.3]
if EXPORT:
    spots = [{"x": st["x"], "y": st["y"], "z": st["z"], "angle": 0.0 if st["facing"] > 0 else math.pi, "kind": st["kind"]} for st in SEATS]
    export_room(cabin, EXPORT, spots, SEAT_KINDS, ANCHORS, ghost_from=11)
