# A TOOL, not part of the game: the team plane's cabin, for the team's day
# in 3D (see src/ui/views/LiveGame/court3d/teamDay/) - a charter 757 as the
# road-trip film has it (the project's team-day/refs/road-trip/ plane-* and
# more/p1-plane-night-*, p2-plane-day-*): a white cabin, its lights all on,
# the windows' deep rounded bezels round the glass (the tarmac's orange
# lights in it at night, the day's sky by day), most of the shades up; up
# front the club seats - big dark brown leather recliners, two and two
# facing each other either side of the aisle - round tables under black
# cloths (the card game, the money in it, a speaker, takeout, water, sports
# drinks); then rows of blue leather first-class seats two and two either
# side of one aisle to a gray bulkhead; the bins white with their lights
# washing the wall over the windows and the ceiling; the galley lit through
# the door at the front, its curtain pulled back.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (the lightmap: see teamDay/room.ts).
#
#   python runbpy.py tools/team-day/plane.py -- <out dir>
#     PREVIEW=aisle,club,window,back,table: Cycles pictures of it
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
from roomkit import facing as facing_  # noqa: E402 (a seat's own facing is a sign)

rng = random.Random(23)

# THE MATERIALS, by number (as room.ts ROOM_MATERIALS has them) - for the
# bake, each with about the share of light it gives back. (The windows'
# glass gives off light of its own in the game - the tarmac's or the sky's,
# by the day: see planeScene.ts - none in the bake.)
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("carpet", "#2a3040", 1.0, None),
    ("wall", "#e6e4df", 0.55, None),
    ("bezel", "#e9e7e2", 0.45, None),
    ("bin", "#eeece7", 0.45, None),
    ("seam", "#a3a19b", 0.8, None),
    ("latch", "#8d8f93", 0.4, None),
    ("psu", "#d6d4ce", 0.6, None),
    ("ceiling", "#efeee9", 0.6, None),
    ("cove", "#ffffff", 0.5, ("#fff1de", 6.0)),
    ("lens", "#ffffff", 0.4, ("#fff4e6", 8.0)),
    ("downlight", "#ffffff", 0.5, ("#fff0dc", 12.0)),
    ("winHi", "#05070c", 0.1, ("#8a4a1c", 2.0)),
    ("winMid", "#05070c", 0.1, ("#d9782a", 3.0)),
    ("winLo", "#05070c", 0.1, ("#ffb35a", 4.0)),
    ("shade", "#ecebe6", 0.7, None),
    ("grille", "#8b8d91", 0.7, None),
    # The club seats' dark brown leather, and their dark shells.
    ("club", "#43201d", 0.42, None),
    ("clubDark", "#1f1412", 0.5, None),
    # The rows' blue leather, the lighter blue-gray down the middle of each
    # back, their shells.
    ("row", "#22324c", 0.42, None),
    ("rowPanel", "#4d5d78", 0.45, None),
    ("shell", "#2a2c31", 0.5, None),
    ("rowBack", "#1d2a40", 0.45, None),
    ("console", "#c9c5bd", 0.5, None),
    ("strap", "#55585e", 0.7, None),
    ("cloth", "#0f1012", 0.95, None),
    ("metal", "#a2a5aa", 0.25, None),
    ("pillow", "#f2f1ee", 0.9, None),
    ("blanket", "#3b4352", 0.95, None),
    ("bulkhead", "#cfcdc7", 0.55, None),
    ("curtain", "#25304a", 0.9, None),
    ("exitSign", "#ffffff", 0.5, ("#ff3b2f", 4.0)),
    ("galley", "#b8bbbf", 0.3, None),
    ("galleyDark", "#5c6066", 0.4, None),
    ("galleyLight", "#ffffff", 0.5, ("#fff6ea", 10.0)),
    ("black", "#0b0c0e", 0.5, None),
    ("bag", "#1d2a3a", 0.7, None),
    ("logo", "#c4ced4", 0.6, None),
    ("cards", "#f4f2ec", 0.6, None),
    ("cardBack", "#2f4f9a", 0.6, None),
    ("deck", "#2f4f9a", 0.6, None),
    ("readingLight", "#ffffff", 0.5, ("#fff4e0", 16.0)),
    ("pathLight", "#ffffff", 0.5, ("#ffcf8a", 3.0)),
    # On the club tables (see spread, refs/road-trip): the money in the
    # game, a speaker, takeout, drinks; the coaches' tablets and coffee.
    ("cash", "#a3ad93", 0.8, None),
    ("cashBand", "#e6dfc4", 0.7, None),
    ("speaker", "#1d3a4b", 0.85, None),
    ("speakerEnd", "#121416", 0.6, None),
    ("takeout", "#151618", 0.35, None),
    ("rice", "#e6dbbf", 0.8, None),
    ("greens", "#86a94a", 0.7, None),
    ("meat", "#7a4a2a", 0.6, None),
    ("deli", "#dfe5e6", 0.3, None),
    ("bottle", "#cfe0ea", 0.12, None),
    ("bottleCap", "#f2f3f4", 0.4, None),
    ("sports", "#f07d18", 0.25, None),
    ("sportsLime", "#c8d63a", 0.25, None),
    ("sportsCap", "#f2f2ef", 0.4, None),
    ("tablet", "#0d0f12", 0.15, None),
    ("tabletCase", "#2b2e33", 0.6, None),
    ("phone", "#0d0f12", 0.2, None),
    ("cup", "#f1efe9", 0.7, None),
    ("cupLid", "#ffffff", 0.5, None),
    ("box", "#141517", 0.4, None),
]
set_materials(MATS)


# THE CABIN'S SECTION: its right half, from the middle of the aisle's floor
# round to the middle of the ceiling (y, z), in pieces by material - the
# kick panel with its air grille low on the wall, the wall bowing out to the
# windows' band, in over them to the bins (the lens of the light washing the
# wall under their edge), the bins' doors, the cove over them, the ceiling.
WIN_Z0, WIN_Z1 = 2.45, 4.6
WIN_C = 3.52
WALL_Y = 5.82
SECTION = [
    ("carpet", [(0.0, 0.0), (1.05, 0.0), (5.22, 0.0)]),
    ("wall", [(5.22, 0.0), (5.24, 0.16)]),
    ("grille", [(5.24, 0.16), (5.27, 0.5)]),
    ("wall", [(5.27, 0.5), (5.3, 0.62), (5.48, 1.25), (5.66, 1.85), (WALL_Y, WIN_Z0)]),
    # (The windows' band, bay by bay - see bay().)
    ("wall", [(WALL_Y, WIN_Z1), (5.74, 4.84), (5.6, 5.0), (5.45, 5.1)]),
    ("lens", [(5.45, 5.1), (5.24, 5.08)]),
    ("psu", [(5.24, 5.08), (4.3, 5.14), (3.15, 5.2)]),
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


def clip_band(poly, z0, z1):
    return clip_above(clip_above(poly, z0, True), z1, False)


# Each window's shade, how far down (0 up, 1 shut): as on the film, most of
# them up, a few part way, now and then one shut.
def shade_of():
    r = rng.random()
    return 0.0 if r < 0.62 else 0.25 + 0.3 * rng.random() if r < 0.88 else 1.0


def bay(xa, xb, side, window=True):
    """The windows' band from xa to xb: the wall with the bezel's opening
    in it, the bezel's rounded funnel in to the glass, the glass (lit from
    outside: its top, its middle, its bottom - the tarmac's lights low in
    it) and the shade down over it as far as it is."""
    y = side * WALL_Y
    to = ((xa + xb) / 2, 0.0, 3.6)
    if not window:
        face([(xa, y, WIN_Z0), (xb, y, WIN_Z0), (xb, y, WIN_Z1), (xa, y, WIN_Z1)], "wall", toward=to)
        return
    cx, cz = (xa + xb) / 2, WIN_C
    N = 7
    hole = rounded_rect(cx, cz, 1.2, 1.74, 0.46, n=N)
    # The wall round the opening: from each point of it straight out to the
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
    # The bezel: in from the opening, curving round to the glass.
    rings = [
        (hole, 0.0),
        (rounded_rect(cx, cz, 1.04, 1.52, 0.42, n=N), 0.12),
        (rounded_rect(cx, cz, 0.88, 1.28, 0.36, n=N), 0.27),
        (rounded_rect(cx, cz, 0.76, 1.08, 0.31, n=N), 0.44),
    ]
    # (Its light on one piece, laid out as it is seen from the cabin, drawn
    # in toward the middle a little further than it is.)
    whole = new_laid()
    flat = [rounded_rect(0, 0, w, h, r, n=N) for w, h, r in ((1.2, 1.74, 0.46), (0.96, 1.46, 0.39), (0.68, 1.12, 0.29), (0.4, 0.78, 0.18))]
    for ring, ((ra, da), (rb, db)) in enumerate(zip(rings, rings[1:])):
        ya, yb = side * (WALL_Y + da), side * (WALL_Y + db)
        for i in range(m):
            j = (i + 1) % m
            pts = [(ra[i][0], ya, ra[i][1]), (ra[j][0], ya, ra[j][1]), (rb[j][0], yb, rb[j][1]), (rb[i][0], yb, rb[i][1])]
            laid(face(pts, "bezel", toward=(cx, 0.0, cz)), whole, dict(zip(pts, (flat[ring][i], flat[ring][j], flat[ring + 1][j], flat[ring + 1][i]))))
    pane, depth = rings[-1]
    yp = side * (WALL_Y + depth)
    # The glass, and the shade down over it as far as it is.
    down = shade_of()
    ztop = max(z for _, z in pane)
    zbot = min(z for _, z in pane)
    h = ztop - zbot
    zc = ztop - h * down
    if down < 1:
        lit = clip_above(pane, zc, False)
        for mat, z0, z1 in (("winLo", zbot - 1, zbot + 0.34 * h), ("winMid", zbot + 0.34 * h, zbot + 0.68 * h), ("winHi", zbot + 0.68 * h, ztop + 1)):
            g = clip_band(lit, z0, z1)
            if len(g) >= 3:
                face([(x, yp, z) for x, z in g], mat, toward=(cx, 0.0, cz))
    if down > 0:
        # (As wide as the bezel is where it hangs, and a little into it.)
        shade = clip_above(rounded_rect(cx, cz, 0.8, 1.135, 0.325, n=N), zc, True)
        ys = side * (WALL_Y + depth - 0.03)
        if len(shade) >= 3:
            face([(x, ys, z) for x, z in shade], "shade", toward=(cx, 0.0, cz))
        # Its pull, a little lip along its bottom.
        if down < 1:
            box((cx, ys - side * 0.02, zc + 0.035), (0.34, 0.04, 0.07), "shade", bevel=0.01, segments=1)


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
    """The bins' doors: a seam between each, a latch at the top of each; and
    the service strip under them - a reading light and an air vent over
    each seat, its little signs."""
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
                box((xm, side * y, 6.05), (0.62, 0.07, 0.11), "latch", bevel=0.025, segments=2)


def psu_row(x, side):
    """Over a pair of seats: the service strip's reading lights and air
    vents, the no-smoking and seat-belt signs between."""
    z = 5.13
    # (All of it in the strip, in under the bins' edge: the aisle seat's
    # vents nearest the aisle, the window seat's out by the light.)
    for v in (3.35, 3.6, 3.95, 4.25):
        ring((x, side * v, z - 0.004), 0.0, 0.085, "metal", normal=(0, 0, -1))
        ring((x, side * v, z - 0.008), 0.0, 0.045, "black", normal=(0, 0, -1))
    box((x - 0.6, side * 3.75, z - 0.02), (0.22, 0.4, 0.04), "psu", bevel=0.01, segments=1)


def ceiling_details(x0, x1, every=4.5):
    """The ceiling's lights - two rows of little downlights in their rings -
    and its panels' seams."""
    n = round((x1 - x0) / every)
    for i in range(n):
        x = x0 + every * (i + 0.5)
        for y in (-1.25, 1.25):
            z = 7.06 - 0.075 * abs(y) - 0.012
            ring((x, y, z), 0.09, 0.15, "metal", normal=(0, 0, -1))
            ring((x, y, z - 0.003), 0.0, 0.09, "downlight", normal=(0, 0, -1))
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


def wall_across(x, mat, door=None, facing=1, thick=0.15, curtain=None):
    """A wall across the cabin at x (a bulkhead), its outline the section's,
    with a door (half width, height) through the middle - its edges
    trimmed, and a curtain gathered back at one side of it (`curtain`: which
    side, 1 or -1)."""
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
        # The door's sides and top, through the wall, and the trim round it.
        x0, x1 = x - facing * thick, x
        face([(x0, -hw, 0), (x1, -hw, 0), (x1, -hw, hh), (x0, -hw, hh)], mat, normal=(0, 1, 0))
        face([(x0, hw, 0), (x1, hw, 0), (x1, hw, hh), (x0, hw, hh)], mat, normal=(0, -1, 0))
        face([(x0, -hw, hh), (x1, -hw, hh), (x1, hw, hh), (x0, hw, hh)], mat, normal=(0, 0, -1))
        for xf, f2 in ((x1, facing), (x0, -facing)):
            xx = xf + f2 * 0.03
            box((xx, -hw - 0.13, hh / 2), (0.06, 0.26, hh), "bezel", bevel=0.02, segments=2)
            box((xx, hw + 0.13, hh / 2), (0.06, 0.26, hh), "bezel", bevel=0.02, segments=2)
            box((xx, 0.0, hh + 0.13), (0.06, 2 * hw + 0.52, 0.26), "bezel", bevel=0.02, segments=2)
        if curtain:
            # Gathered back against the wall at the door's side: its folds.
            s = curtain
            xc = x1 + facing * 0.32
            box((xc, s * (hw + 0.55), hh + 0.05), (0.12, 1.6, 0.1), "metal")
            for k in range(6):
                yy = s * (hw + 0.08 + 0.17 * k)
                cylinder((xc + facing * (0.05 if k % 2 else -0.03), yy, hh / 2), 0.11, hh, "curtain", n=8)


# THE SEATS - in each one's own frame (u the way it faces, v across, z up,
# from the middle of its pan on the floor).
SEATS = []


def seat_frame(x, y, facing, recline):
    ang = 0.0 if facing > 0 else math.pi
    R = Matrix.Rotation(ang, 3, "Z")

    def P(u, v, z):
        return tuple(Vector((x, y, 0)) + R @ Vector((u, v, z)))

    tilt = R @ Matrix.Rotation(-math.radians(recline), 3, "Y")

    def B(u, v, z):
        # (In the back's own frame: u out of its face, z up it, from the
        # bottom of its face at the back of the pan.)
        base = Vector((x, y, 0)) + R @ Vector((-0.62, 0, 1.45))
        return tuple(base + tilt @ Vector((u, v, z)))

    return R, P, tilt, B


# (A pan's shape across, its sides stuffed over the middle.)
PAN = [(-1.0, -0.2), (-0.98, -0.06), (-0.86, 0.02), (-0.68, 0.0), (-0.3, -0.01), (0.3, -0.01), (0.68, 0.0), (0.86, 0.02), (0.98, -0.06), (1.0, -0.2)]


def arm(P, v, w, z, u0, u1, mat):
    """An arm's pad, leather, its front rolled over."""
    h = 0.09
    sec = [(-1, -0.7), (-1, 0.35), (-0.62, 0.95), (0, 1.08), (0.62, 0.95), (1, 0.35), (1, -0.7), (0, -0.9)]
    loft([[P(u, v + a * w * k, z + drop + b * h * k) for a, b in sec] for u, drop, k in ((u0, -0.03, 0.8), (u0 + 0.1, 0.0, 1.0), ((u0 + u1) / 2, 0.0, 1.0), (u1 - 0.12, 0.0, 1.0), (u1 - 0.03, -0.02, 0.92), (u1, -0.08, 0.6))], mat)


def club_seat(x, y, facing):
    """A club seat, as on the road-trip film: a big recliner in oxblood
    leather, stuffed full - its back in three rolls between its sides, its
    head a fat roll sewn down in ribs, its arms wide and padded; a dark
    shell behind, a belt strapped round it."""
    R, P, tilt, B = seat_frame(x, y, facing, 15.0)
    box(P(-0.05, 0, 0.6), (1.5, 1.5, 0.96), "clubDark", rot=R, bevel=0.06, segments=1)
    W = 0.72
    seat_pan(P, W, [(-0.68, 1.56, -0.4), (-0.3, 1.57, -0.46), (0.1, 1.6, -0.5), (0.5, 1.6, -0.5), (0.52, 1.575, -0.5), (0.72, 1.59, -0.5), (0.9, 1.55, -0.46), (0.99, 1.45, -0.36), (1.0, 1.25, -0.15)], PAN, "club")
    front = [(-1.0, -0.2), (-0.99, 0.02), (-0.86, 0.11), (-0.68, 0.06), (-0.62, 0.0), (0.0, 0.03), (0.62, 0.0), (0.68, 0.06), (0.86, 0.11), (0.99, 0.02), (1.0, -0.2)]
    rows = [(0.0, -0.05, 0.98, 0.34, 1), (0.25, 0.05, 1.0, 0.38, 1), (0.55, 0.05, 1.0, 0.4, 1), (0.74, -0.02, 1.0, 0.4, 1), (0.95, 0.04, 1.0, 0.4, 1), (1.22, 0.03, 1.0, 0.4, 1), (1.42, -0.04, 1.0, 0.4, 1), (1.62, 0.02, 1.0, 0.4, 1), (1.88, 0.0, 1.0, 0.4, 0.9), (2.04, -0.08, 0.99, 0.36, 0.8)]
    seat_back(B, W, rows, front, "club")
    head = [(-1.0, -0.12), (-0.98, 0.02), (-0.8, 0.07), (-0.62, 0.05), (-0.58, 0.02), (-0.3, 0.07), (0.0, 0.03), (0.3, 0.07), (0.58, 0.02), (0.62, 0.05), (0.8, 0.07), (0.98, 0.02), (1.0, -0.12)]
    seat_back(B, W, [(2.02, -0.08, 0.92, 0.3, 0.5), (2.12, 0.06, 1.0, 0.42, 1), (2.36, 0.1, 1.0, 0.46, 1), (2.6, 0.07, 1.0, 0.44, 1), (2.78, -0.03, 0.95, 0.34, 0.8), (2.86, -0.14, 0.86, 0.16, 0.5)], head, "club")
    box(B(-0.48, 0, 1.25), (0.16, 1.5, 2.6), "clubDark", rot=tilt, bevel=0.07, segments=1)
    # (The belt round its back, as on the film.)
    box(B(-0.24, 0, 2.0), (0.68, 1.5, 0.11), "strap", rot=tilt)
    for v in (-0.89, 0.89):
        box(P(-0.02, v, 1.03), (1.62, 0.28, 1.6), "club", rot=R, bevel=0.07, segments=1)
        arm(P, v, 0.18, 1.91, -0.86, 0.86, "club")
    ring(P(0.55, 0.89, 2.012), 0.065, 0.095, "metal", n=14, normal=(0, 0, 1))
    ring(P(0.55, 0.89, 2.016), 0.0, 0.065, "black", n=12, normal=(0, 0, 1))
    box(P(-0.05, 0, 0.05), (1.4, 1.2, 0.1), "metal", rot=R)
    SEATS.append({"x": x, "y": y, "z": 1.58, "facing": facing, "kind": "club"})


def row_seat(x, y, facing):
    """A first-class seat in the rows: blue leather, the middle of its back
    a lighter blue-gray sewn across in rolls, its headrest a fat roll wider
    than its neck, its ends turned in; arms with gray sides and leather
    pads; its gray shell behind with a pocket in it."""
    R, P, tilt, B = seat_frame(x, y, facing, 13.0)
    box(P(-0.02, 0, 0.62), (1.5, 1.44, 0.98), "shell", rot=R, bevel=0.05, segments=1)
    W = 0.72
    seat_pan(P, W, [(-0.66, 1.56, -0.4), (-0.25, 1.57, -0.46), (0.15, 1.6, -0.48), (0.46, 1.6, -0.48), (0.48, 1.575, -0.48), (0.68, 1.59, -0.48), (0.84, 1.55, -0.42), (0.92, 1.45, -0.3), (0.93, 1.3, -0.14)], PAN, "row")
    front = [(-1.0, -0.16), (-0.98, 0.02), (-0.84, 0.09), (-0.62, 0.04), (-0.58, 0.0), (0.0, 0.0), (0.58, 0.0), (0.62, 0.04), (0.84, 0.09), (0.98, 0.02), (1.0, -0.16)]
    rows = [(0.0, -0.04, 0.98, 0.32, 1), (0.2, 0.035, 1.0, 0.36, 1), (0.42, -0.01, 1.0, 0.38, 1), (0.65, 0.05, 1.0, 0.38, 1), (0.88, 0.0, 1.0, 0.38, 1), (1.12, 0.045, 1.0, 0.38, 1), (1.36, -0.01, 1.0, 0.38, 1), (1.6, 0.03, 0.98, 0.36, 1), (1.84, -0.03, 0.95, 0.34, 0.9), (2.0, -0.1, 0.9, 0.28, 0.7)]
    seat_back(B, W, rows, front, "row", mat_of=lambda k, i: "rowPanel" if (4 <= i <= 5 and k < 8) or (i in (11, 12) and 1 <= k < 7) else "row" if i < 10 else "rowBack")
    head = [(-1.0, -0.06), (-0.99, 0.13), (-0.84, 0.14), (-0.64, 0.05), (-0.6, 0.03), (0.0, 0.03), (0.6, 0.03), (0.64, 0.05), (0.84, 0.14), (0.99, 0.13), (1.0, -0.06)]
    seat_back(B, W, [(1.95, -0.08, 0.92, 0.26, 0.5), (2.05, 0.04, 1.02, 0.36, 1), (2.3, 0.08, 1.04, 0.4, 1), (2.52, 0.05, 1.03, 0.38, 1), (2.68, -0.05, 0.97, 0.28, 0.8), (2.75, -0.15, 0.88, 0.12, 0.5)], head, "row", mat_of=lambda k, i: "rowPanel" if 4 <= i <= 5 and 1 <= k < 3 else "row")
    # (The pocket low in its back, its table folded up over that.)
    box(B(-0.42, 0, 0.5), (0.05, 1.08, 0.62), "shell", rot=tilt, bevel=0.02, segments=1)
    box(B(-0.43, 0, 1.12), (0.05, 0.98, 0.5), "shell", rot=tilt, bevel=0.03, segments=1)
    for v in (-0.88, 0.88):
        box(P(0.02, v, 1.05), (1.58, 0.24, 1.86), "console", rot=R, bevel=0.05, segments=1)
        arm(P, v, 0.155, 2.02, -0.76, 0.82, "row")
    ring(P(0.55, 0.88, 2.122), 0.065, 0.095, "metal", n=14, normal=(0, 0, 1))
    ring(P(0.55, 0.88, 2.126), 0.0, 0.065, "black", n=12, normal=(0, 0, 1))
    box(P(-0.02, 0, 0.05), (1.5, 1.2, 0.1), "metal", rot=R)
    SEATS.append({"x": x, "y": y, "z": 1.58, "facing": facing, "kind": "row"})


TOP = 2.44


def table(x0, x1, y0, y1):
    """A club table between two pairs of seats, under a black cloth hanging
    down over its edges, on its pedestal."""
    xc, yc = (x0 + x1) / 2, (y0 + y1) / 2
    box((xc, yc, 2.33), (x1 - x0 - 0.1, y1 - y0 - 0.1, 0.1), "black", bevel=0.02, segments=1)
    box((xc, yc, 1.15), (0.3, 0.3, 2.2), "metal", bevel=0.03, segments=2)
    box((xc, yc, 0.04), (1.0, 1.4, 0.08), "metal", bevel=0.02, segments=2)
    # The cloth: over its top, down round its edges, in folds, the more at
    # its corners.
    box((xc, yc, TOP - 0.035), (x1 - x0 + 0.04, y1 - y0 + 0.04, 0.07), "cloth", bevel=0.03, segments=2)
    drop, out = 0.62, 0.05
    edge = []
    a = [(x0 - 0.02, y0 - 0.02), (x1 + 0.02, y0 - 0.02), (x1 + 0.02, y1 + 0.02), (x0 - 0.02, y1 + 0.02)]
    for i in range(4):
        (ax, ay), (bx, by) = a[i], a[(i + 1) % 4]
        ln = math.hypot(bx - ax, by - ay)
        nx, ny = (by - ay) / ln, -(bx - ax) / ln
        n = round(ln / 0.16)
        for k in range(n):
            t = k / n
            c = abs(2 * t - 1) ** 4
            fold = 0.035 * math.sin(k * 1.9 + i) + 0.02 * math.sin(k * 0.8 + 2 * i) + 0.12 * c
            edge.append((ax + (bx - ax) * t, ay + (by - ay) * t, nx, ny, fold, 0.05 * math.sin(k * 0.7 + i) + 0.1 * c))
    rings = [[(px + nx * f * k * 0.9 + nx * out * k, py + ny * f * k * 0.9 + ny * out * k, TOP - 0.05 - (drop + low) * k) for px, py, nx, ny, f, low in edge] for k in (0.0, 0.35, 0.7, 1.0)]
    loft(rings, "cloth", caps=(False, False))
    for f in loft([[(p[0] + (xc - p[0]) * 0.012, p[1] + (yc - p[1]) * 0.012, p[2]) for p in r_] for r_ in rings], "cloth", caps=(False, False)):
        f.normal_flip()


def window_end(y0, y1, side):
    """The table's end by the window, and which way is in from it."""
    return (y1 if side > 0 else y0), -side


def deck_box(c, a, back=False):
    R = Matrix.Rotation(a, 3, "Z")
    box(c, (0.29, 0.2, 0.08), "deck", rot=R, bevel=0.01, segments=1)


def cards(x0, x1, y0, y1, side, r):
    """A game of cards: the pile in the middle, a hand face down at each
    place, the decks' boxes, water by the window."""
    xc, yc = (x0 + x1) / 2, (y0 + y1) / 2
    for i in range(9):
        a = r.uniform(-0.5, 0.5)
        box((xc - 0.1 + r.uniform(-0.05, 0.05), yc + r.uniform(-0.05, 0.05), TOP + 0.004 * i), (0.29, 0.2, 0.004), "cards", rot=Matrix.Rotation(a, 3, "Z"))
    for px, py in ((x0 + 0.45, y0 + 0.75), (x0 + 0.45, y1 - 0.75), (x1 - 0.45, y0 + 0.75), (x1 - 0.45, y1 - 0.75)):
        for k in range(3):
            box((px + 0.03 * k, py + 0.02 * k, TOP + 0.005 + 0.004 * k), (0.29, 0.2, 0.004), "cardBack", rot=Matrix.Rotation(0.3 * k - 0.3, 3, "Z"))
    wy, inward = window_end(y0, y1, side)
    deck_box((xc + 0.55, wy + inward * 0.5, TOP + 0.04), 0.2)
    deck_box((xc - 0.75, wy + inward * 1.4, TOP + 0.04), -0.4)
    drinks(x0, x1, y0, y1, side)


def drinks(x0, x1, y0, y1, side):
    """Water by the window at both ends of the table - tall bottles - and a
    sports drink."""
    wy, inward = window_end(y0, y1, side)
    for px in (x0 + 0.3, x1 - 0.3):
        bottle((px, wy + inward * 0.28, TOP), h=0.95, r=0.12)
    bottle((x1 - 0.62, wy + inward * 0.3, TOP), h=0.95, r=0.12)
    tx, ty = x0 + 0.68, wy + inward * 0.32
    cylinder((tx, ty, TOP + 0.3), 0.13, 0.6, "sports", n=10)
    cylinder((tx, ty, TOP + 0.65), 0.085, 0.1, "sportsCap", n=10)


def spread(x0, x1, y0, y1, side, r):
    """After a win (see planeScene.ts), as on the road-trip film
    (refs/road-trip): money in the game - a loose pot by the deck, a
    banded stack, a wad at two places - a speaker going by the window, the
    takeout come on board (one open at a place, salad in it; one shut), a
    second sports drink and a deli cup."""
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
    sx, sy = xc - 0.15, wy + inward * 0.5
    cylinder((sx, sy, TOP + 0.235), 0.225, 0.86, "speaker", n=24, axis=(1, 0, 0))
    for e in (-1, 1):
        cylinder((sx + e * 0.45, sy, TOP + 0.235), 0.24, 0.05, "speakerEnd", n=24, axis=(1, 0, 0))
    box((sx, sy, TOP + 0.02), (0.6, 0.22, 0.04), "speakerEnd", bevel=0.01, segments=1)
    # Takeout: one open at a place on the aisle side, its lid up behind it.
    cx, cy = x0 + 1.05, ay + inward * -0.62
    box((cx, cy, TOP + 0.065), (0.7, 0.7, 0.12), "takeout", bevel=0.02, segments=1)
    box((cx + 0.42, cy, TOP + 0.4), (0.1, 0.7, 0.66), "takeout", rot=Matrix.Rotation(math.radians(-14), 3, "Y"), bevel=0.02, segments=1)
    for mat, dx, dy, w, d in (("greens", -0.1, -0.1, 0.4, 0.36), ("rice", 0.12, 0.12, 0.3, 0.28), ("meat", -0.06, 0.17, 0.3, 0.2)):
        box((cx + dx, cy + dy, TOP + 0.135), (w, d, 0.05), mat, bevel=0.02, segments=1)
    # One shut, by the window.
    box((x1 - 0.55, wy + inward * 1.0, TOP + 0.075), (0.62, 0.62, 0.15), "takeout", bevel=0.03, segments=1)
    # A lime sports drink and a deli cup.
    tx, ty = x1 - 0.95, wy + inward * 0.4
    cylinder((tx, ty, TOP + 0.3), 0.13, 0.6, "sportsLime", n=10)
    cylinder((tx, ty, TOP + 0.65), 0.085, 0.1, "sportsCap", n=10)
    cylinder((xc + 0.55, ay + inward * -0.35, TOP + 0.09), 0.2, 0.18, "deli", n=14, r2=0.22)


def coaches(x0, x1, y0, y1, side):
    """The coaches' table: a tablet at each place, coffee, water."""
    for px, py, a in ((x0 + 0.7, y0 + 0.85, 0.1), (x1 - 0.7, y1 - 0.85, 3.0), (x0 + 0.75, y1 - 0.9, -0.15)):
        R = Matrix.Rotation(a, 3, "Z")
        box((px, py, TOP + 0.02), (0.62, 0.86, 0.035), "tabletCase", rot=R, bevel=0.015, segments=1)
        box((px, py, TOP + 0.04), (0.55, 0.79, 0.006), "tablet", rot=R)
    cup((x1 - 0.5, y0 + 0.5, TOP))
    cup((x0 + 0.5, y1 - 0.45, TOP))
    drinks(x0, x1, y0, y1, side)


def pillow(x, y, facing):
    """A white pillow left on a seat, against its back, a blanket folded on
    the pan."""
    R = Matrix.Rotation(math.radians(-facing * 16), 3, "Y")
    pad((x + facing * -0.27, y, 1.95), (1.15, 0.72, 0.16), "pillow", rot=facing_(R @ Vector((facing, 0, 0)), R @ Vector((0, 0, 1))), r=0.16, puff=0.13, corner=4, back=True)
    folded((x + facing * 0.3, y + 0.1, 1.71), (0.95, 0.7, 0.22), "blanket", rot=Matrix.Rotation(math.pi / 2 if facing < 0 else -math.pi / 2, 3, "Z"), folds=2)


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
    """The galley through the front door: its carts in their bays under the
    counter, the ovens and the cupboards over it, all of it steel, lit;
    the flight deck's door at the far end."""
    hw = 2.8
    face([(x0, -hw, 0), (x1, -hw, 0), (x1, hw, 0), (x0, hw, 0)], "galleyDark", normal=(0, 0, 1))
    face([(x0, -hw, 7.0), (x1, -hw, 7.0), (x1, hw, 7.0), (x0, hw, 7.0)], "ceiling", normal=(0, 0, -1))
    face([(x0, -hw, 0), (x0, hw, 0), (x0, hw, 7.0), (x0, -hw, 7.0)], "bulkhead", normal=(1, 0, 0))
    for s in (-1, 1):
        face([(x0, s * hw, 0), (x1, s * hw, 0), (x1, s * hw, 7.0), (x0, s * hw, 7.0)], "bulkhead", normal=(0, -s, 0))
    # The flight deck's door, in the far wall.
    box((x0 + 0.04, 0.0, 3.2), (0.08, 2.3, 6.2), "galleyDark", bevel=0.02, segments=1)
    box((x0 + 0.1, -0.85, 3.2), (0.06, 0.12, 0.5), "metal", bevel=0.02, segments=1)
    # Along each side: the carts under the counter, the counter, ovens and
    # cupboards over it.
    for s in (-1, 1):
        y = s * (hw - 0.75)
        box((x0 + (x1 - x0) / 2, y, 1.6), (x1 - x0 - 0.3, 1.5, 3.2), "galley", bevel=0.02, segments=1)
        n = 3
        w = (x1 - x0 - 0.6) / n
        for i in range(n):
            xm = x0 + 0.3 + w * (i + 0.5)
            fy = s * (hw - 1.5) - s * 0.02
            box((xm, fy, 1.55), (w - 0.08, 0.04, 2.9), "galley", bevel=0.015, segments=1)
            box((xm, fy - s * 0.04, 2.6), (w * 0.6, 0.06, 0.1), "galleyDark")
        box((x0 + (x1 - x0) / 2, s * (hw - 0.8), 3.26), (x1 - x0 - 0.2, 1.7, 0.1), "metal")
        box((x0 + (x1 - x0) / 2, s * (hw - 0.6), 5.3), (x1 - x0 - 0.3, 1.2, 2.6), "galley", bevel=0.02, segments=1)
        for i in range(n):
            xm = x0 + 0.3 + w * (i + 0.5)
            box((xm, s * (hw - 1.22), 5.3), (w - 0.1, 0.03, 2.4), "galleyDark")
            box((xm, s * (hw - 1.24), 5.3), (w - 0.2, 0.03, 2.2), "galley")
    face([(x0 + 0.5, -1.0, 6.98), (x1 - 0.5, -1.0, 6.98), (x1 - 0.5, 1.0, 6.98), (x0 + 0.5, 1.0, 6.98)], "galleyLight", normal=(0, 0, -1))


def exit_sign(x, facing):
    box((x + facing * 0.06, 0.0, 6.6), (0.06, 0.9, 0.3), "black", bevel=0.02, segments=1)
    face([(x + facing * 0.095, -0.38, 6.49), (x + facing * 0.095, 0.38, 6.49), (x + facing * 0.095, 0.38, 6.71), (x + facing * 0.095, -0.38, 6.71)], "exitSign", normal=(facing, 0, 0))


def reading_light(x, y, z):
    """A reading light on in the strip under the bins, over a seat."""
    ring((x, y, z - 0.012), 0.0, 0.07, "readingLight", normal=(0, 0, -1))
    READING.append((x, y, z - 0.05))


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
wall_across(FRONT, "bulkhead", door=(1.1, 6.3), facing=1, curtain=1)
exit_sign(FRONT, 1)
galley(FRONT - 4.8, FRONT - 0.15)
wall_across(PART, "bulkhead", door=(1.1, 6.3), facing=-1, curtain=-1)
exit_sign(PART, -1)
wall_across(END, "bulkhead", door=None, facing=-1)

# Up front, the club seats: four round a table either side - the coaches'
# and the card game's. Then the rows, two and two, to the bulkhead; past it
# the rest of the cabin.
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
        club_seat(CLUB_AFT, side * v, 1)
        club_seat(CLUB_FWD, side * v, -1)
    ya, yb = sorted((side * 1.2, side * 4.95))
    tx0, tx1 = CLUB_AFT + 1.75, CLUB_FWD - 1.75
    table(tx0, tx1, ya, yb)
    k = 0 if side > 0 else 1
    with group(11 + k):
        if shows(11 + k):
            cards(tx0, tx1, ya, yb, side, rng if side > 0 else srng)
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
            row_seat(x, side * v, -1)
        psu_row(x - 0.3, side)
for side in (1, -1):
    psu_row(CLUB_AFT + 0.3, side)
    psu_row(CLUB_FWD - 0.3, side)
# Pillows and bags left on seats nobody is in (see the seats' flags).
LEFT = {(24.0, 4.12): "pillow", (29.0, -2.05): "pillow", (19.0, -4.12): "bag", (43.5, 2.05): "pillow", (38.5, -4.12): "pillow", (29.0, 4.12): "bag"}
for (x, y), what in LEFT.items():
    (pillow if what == "pillow" else bag)(x, y, -1)
    for st in SEATS:
        if st["x"] == x and st["y"] == y:
            st["kind"] = what
# Reading lights on over a few seats.
for x, y in ((14.0, 4.12), (24.0, -4.12), (43.5, -4.12)):
    reading_light(x - 0.3 - 0.2, y, 5.13)

cabin = finish("cabin")
print(len(SEATS), "seats")

TEAM = {"bag": "#0064b1"}
materials(cabin, TEAM)


# THE LIGHTS: the cabin's all on, as the film has it - the wall over the
# windows washed bright from the lens under the bins' edge, the ceiling
# from the cove over them (the cove's light the game's to color: white, as
# the film's), the downlights, a few reading lights, the galley lit.
WHITE = (1.0, 0.95, 0.88)
for side in (1, -1):
    n = 13
    for i in range(n):
        xa = FRONT + (END - FRONT) * i / n
        xb = FRONT + (END - FRONT) * (i + 1) / n
        # (Lying along the bins' lip, facing up and in.)
        area(f"cove{side}{i}", ((xa + xb) / 2, side * 2.8, 6.34), ((xb - xa) * 0.98, 0.08), 18.0, (1, 1, 1), (math.pi + math.radians(side * 40), 0, 0), cove=True)
        # (Under the bins' edge, facing down and out onto the wall.)
        area(f"wash{side}{i}", ((xa + xb) / 2, side * 5.3, 5.02), ((xb - xa) * 0.98, 0.1), 15.0, WHITE, (math.radians(side * 50), 0, 0))
for x, y, z in DOWNLIGHTS:
    spot(f"down{x:.1f}{y}", (x, y, z), 10.0, 90, WHITE, blend=0.9, radius=0.08)
for x, y, z in READING:
    spot(f"read{x:.1f}{y}", (x, y, z), 12.0, 38, (1.0, 0.93, 0.82), blend=0.45, radius=0.03)
area("galley", (FRONT - 2.4, 0, 6.9), (3.0, 2.0), 30.0, (1.0, 0.96, 0.9), (0, 0, 0))
world((0.05, 0.05, 0.06))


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
    # (The windows' bezels finer: their round is in a hand's width.)
    export_room(cabin, EXPORT, spots, SEAT_KINDS, ANCHORS, ghost_from=11, fine=lambda c: 2.5 if abs(c.y) > WALL_Y + 0.02 and abs(c.z - WIN_C) < 1 else 1)
