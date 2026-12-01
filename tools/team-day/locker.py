# A TOOL, not part of the game: the team's locker room, for the team's day
# in 3D (see src/ui/views/LiveGame/court3d/teamDay/) - as the reference
# photos have it (the project's team-day/refs/locker-room/):
#
#   home: an eight-sided room ringed with open wood stalls, each with its
#     man's jersey hung on a hanger, his name and number on the plate over
#     it, a cushioned bench with an LED strip glowing under it, a cabinet
#     on top; an office chair out front of each; a carpet in the team's
#     color with its logo in the middle; a white soffit round the room over
#     the stalls, its cove glowing up onto the ceiling, wood slats across the
#     middle with lines of light between them; the doors, a whiteboard and
#     a TV at one end; fridges of drinks, towels, the logo on the corners.
#   visitors: the road team's room in somebody else's building - plain
#     laminate stalls, a hook rail, no plates, padded stacking chairs, a
#     dropped ceiling of fluorescent panels, gray carpet, ice tubs, a
#     whiteboard on wheels.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on when the game draws it.
#
#   python runbpy.py tools/team-day/locker.py -- <out dir>
#     ROOM=home|visitors (home)
#     PREVIEW=wide,stalls,door: Cycles pictures of it in a team's colors
#     EXPORT=public/img/team-day/locker.bin: the game's room (see roomkit)
#
# Feet, Blender's frame: x along the room from its middle (the doors at -x),
# y across it, z up from the floor.
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

ROOM = os.environ.get("ROOM", "home")
HOME = ROOM == "home"
rng = random.Random(41 if HOME else 43)

# THE MATERIALS (see locker.ts LOCKER_STYLE for their colors in the game):
# the team's own - the carpet, the cushions, the plates' band, the chairs -
# as a dark team's would be, for the bake.
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("carpet", "#1b2433", 1.0, None),
    ("rug", "#1b2433", 1.0, None),
    ("wall", "#d8d4cc", 0.7, None),
    ("wood", "#9a6a3c", 0.45, None),
    ("woodDark", "#5b3a20", 0.5, None),
    ("cushion", "#1b2433", 0.55, None),
    ("plinth", "#121315", 0.6, None),
    ("metal", "#a3a6ab", 0.25, None),
    ("jersey", "#c8c8c8", 0.8, None),
    ("plate", "#111214", 0.4, None),
    ("band", "#111214", 0.4, None),
    ("soffit", "#ecebe7", 0.7, None),
    ("plenum", "#141416", 0.9, None),
    ("slat", "#8a5c32", 0.5, None),
    ("lightStrip", "#ffffff", 0.5, ("#fff3e2", 10.0)),
    ("downlight", "#ffffff", 0.5, ("#fff0da", 12.0)),
    ("cove", "#ffffff", 0.5, ("#3aa0ff", 6.0)),
    ("chair", "#16171a", 0.5, None),
    ("chairFrame", "#2a2b2e", 0.35, None),
    ("chairLogo", "#16171a", 0.5, None),
    ("shoe", "#ecebe8", 0.6, None),
    ("shoeDark", "#1a1b1e", 0.6, None),
    ("sole", "#d9d6cf", 0.7, None),
    ("towel", "#f1f0ec", 0.95, None),
    ("box", "#d4692a", 0.7, None),
    ("door", "#3b2a1c", 0.5, None),
    ("exitSign", "#ffffff", 0.5, ("#ff3b2f", 4.0)),
    ("board", "#f6f6f3", 0.25, None),
    ("screen", "#08090b", 0.15, None),
    ("tvFrame", "#0d0e10", 0.4, None),
    ("fridgeGlow", "#ffffff", 0.5, ("#f4f8ff", 5.0)),
    ("bottle", "#e8701e", 0.3, None),
    ("bottleB", "#2a9fd8", 0.3, None),
    ("bottleC", "#e3c626", 0.3, None),
    ("bottleD", "#c9302a", 0.3, None),
    ("water", "#cfe2ec", 0.2, None),
    ("wallLogo", "#5b3a20", 0.5, None),
    ("tub", "#9ea3a8", 0.6, None),
    ("ice", "#e9f1f6", 0.2, None),
    ("tile", "#bfc2c4", 0.6, None),
    ("panel", "#f1f1ee", 0.6, None),
    ("laminate", "#6d7177", 0.5, None),
    ("hanger", "#1b1c1f", 0.5, None),
]
set_materials(MATS)

# THE ROOM'S SHAPE: its floor plan, the walls round it (x, y), counter-
# clockwise - the doors in the wall at -x.
if HOME:
    HX, HY, CH = 19.0, 13.0, 5.0
    WALL_H = 9.0
    CEIL = 10.6
else:
    HX, HY, CH = 15.0, 11.0, 0.0
    WALL_H = 9.0
    CEIL = 9.0


def plan(hx, hy, ch):
    if ch <= 0:
        return [(-hx, -hy), (hx, -hy), (hx, hy), (-hx, hy)]
    return [(-hx, -hy + ch), (-hx + ch, -hy), (hx - ch, -hy), (hx, -hy + ch), (hx, hy - ch), (hx - ch, hy), (-hx + ch, hy), (-hx, hy - ch)]


PLAN = plan(HX, HY, CH)


def inset(poly, d):
    """The plan moved in by d all round (it is convex)."""
    n = len(poly)
    lines = []
    for i in range(n):
        a, b = Vector(poly[i]), Vector(poly[(i + 1) % n])
        t = (b - a).normalized()
        nrm = Vector((-t.y, t.x))
        lines.append((a + nrm * d, t))
    out = []
    for i in range(n):
        p0, t0 = lines[i - 1]
        p1, t1 = lines[i]
        # p0 + t0 s = p1 + t1 r
        det = t0.x * (-t1.y) - t0.y * (-t1.x)
        s = ((p1.x - p0.x) * (-t1.y) - (p1.y - p0.y) * (-t1.x)) / det
        q = p0 + t0 * s
        out.append((q.x, q.y))
    return out


def band(outer, inner, z, mat, normal):
    """A flat ring at height z between two plans of the same shape."""
    n = len(outer)
    for i in range(n):
        j = (i + 1) % n
        face([(*outer[i], z), (*outer[j], z), (*inner[j], z), (*inner[i], z)], mat, normal=normal)


def flat(poly, z, mat, normal):
    face([(*p, z) for p in poly], mat, normal=normal)


def walls(poly, z0, z1, mat, skip=()):
    n = len(poly)
    for i in range(n):
        if i in skip:
            continue
        a, b = poly[i], poly[(i + 1) % n]
        face([(*a, z0), (*b, z0), (*b, z1), (*a, z1)], mat, toward=(0, 0, (z0 + z1) / 2))


# A RUN OF THE WALL, in its own frame: from its start `a` to its end `b`,
# u out from it into the room, v along it (to the right, looking at it), z
# up.
class Run:
    def __init__(self, a, b):
        A, B = Vector((*a, 0)), Vector((*b, 0))
        self.L = (B - A).length
        self.mid = (A + B) / 2
        d = (B - A).normalized()
        n = Vector((-d.y, d.x, 0))
        if n.dot(Vector((0, 0, 0)) - self.mid) < 0:
            n = -n
        self.N = n
        # (So u, v, z turn like x, y, z: a box turned into it is not inside out.)
        self.D = Vector((0, 0, 1)).cross(n)
        self.R = Matrix((self.N, self.D, Vector((0, 0, 1)))).transposed()
        self.angle = math.atan2(n.y, n.x)

    def at(self, u, v, z, along=0.0):
        return tuple(self.mid + self.N * u + self.D * (v + along) + Vector((0, 0, z)))


RUNS = [Run(PLAN[i], PLAN[(i + 1) % len(PLAN)]) for i in range(len(PLAN))]


# THE PICTURES' SHAPES.
# The jersey as it hangs (feet): as pressVenue.ts paintJersey has it - its
# straps, the scoop of the neck, the armholes down to its sides.
JW, JH = 1.92, 2.5


def jersey_outline(n=7):
    sl, sr, half = 0.24, 0.76, 0.068
    a, b, d, e = (sl - half) * JW, (sl + half) * JW, (sr - half) * JW, (sr + half) * JW
    pit = 0.37 * JH

    def bez(p0, p1, p2, p3, k):
        return [tuple((1 - t) ** 3 * p0[i] + 3 * (1 - t) ** 2 * t * p1[i] + 3 * (1 - t) * t * t * p2[i] + t**3 * p3[i] for i in (0, 1)) for t in (j / k for j in range(1, k + 1))]

    pts = [(a, 0.0), (b, 0.0)]
    # (The back of the neck: a shallow scoop.)
    for j in range(1, n):
        t = j / n
        x = (1 - t) ** 2 * b + 2 * (1 - t) * t * (JW / 2) + t * t * d
        y = 2 * (1 - t) * t * (0.13 * JH)
        pts.append((x, y))
    pts.append((d, 0.0))
    pts.append((e, 0.0))
    pts += bez((e, 0), (e + JW * 0.005, JH * 0.17), (JW * 0.96, pit - JH * 0.02), (JW, pit), n)
    pts += [(JW, JH), (0.0, JH), (0.0, pit)]
    pts += bez((0, pit), (JW * 0.04, pit - JH * 0.02), (a - JW * 0.005, JH * 0.17), (a, 0), n)[:-1]
    return pts


JERSEY_PTS = jersey_outline()

# THE STALLS: each one's run, where along it, which one it is.
STALL_W = 3.3 if HOME else 2.9
STALL_D = 2.0 if HOME else 1.7
STALLS = []
SPOTS = []
SPOT_KINDS = ["chair", "stall", "board", "door", "tv", "middle", "drinks"]


# (Each one's pictures, made before any of them - all the jerseys, then all
# the plates - so the atlas's shelves are each of one height.)
JERSEY_SLOT = {}
PLATE_SLOT = {}


def stall_slots(n):
    for i in range(n):
        JERSEY_SLOT[i] = slot("jersey", i, 160, 208)
    for i in range(n):
        PLATE_SLOT[i] = slot("nameplate", i, 300, 64)


def bottle(foot, mat, n=7, cap="towel"):
    """A bottle of drink stood on its foot: its body, its shoulder in to
    the neck, its cap."""
    c = Vector(foot)
    cylinder(tuple(c + Vector((0, 0, 0.25))), 0.1, 0.5, mat, n=n)
    cylinder(tuple(c + Vector((0, 0, 0.57))), 0.1, 0.14, mat, n=n, cap=False, r2=0.045)
    cylinder(tuple(c + Vector((0, 0, 0.675))), 0.05, 0.07, cap, n=n)


def hanger(run, s, u, z_rod):
    """A hanger on the rod, the jersey on it: its hook over the rod, its
    shoulders under the jersey's straps."""
    top = z_rod - 0.18
    hook = [run.at(u, 0.0, z_rod + 0.08, s), run.at(u - 0.06, 0.0, z_rod + 0.13, s), run.at(u - 0.12, 0.0, z_rod + 0.06, s)]
    tube(hook, 0.012, "hanger", n=5)
    tube([run.at(u, 0.0, z_rod + 0.08, s), run.at(u, 0.0, top + 0.06, s)], 0.014, "hanger", n=5)
    tube([run.at(u, -0.86, top - 0.05, s), run.at(u, 0.0, top + 0.06, s), run.at(u, 0.86, top - 0.05, s)], 0.022, "hanger", n=6)


def jersey(run, s, u, top, idx, plain=False):
    """The jersey: its shape facing out, its picture its slot's - and the
    other side of it behind, plain."""
    r = JERSEY_SLOT[idx]
    pts = []
    for x, y in JERSEY_PTS:
        # (A little fuller across the middle, as it hangs.)
        bulge = 0.05 * math.sin(math.pi * x / JW) * min(1, y / (0.4 * JH))
        pts.append(run.at(u + bulge, x - JW / 2, top - y, s))
    f = face(pts, "jersey", normal=tuple(run.N))
    D, N = run.D, run.N
    base = Vector(run.at(0, 0, top, s))

    def at(co):
        p = Vector(co) - base
        return ((p.dot(D) + JW / 2) / JW, -p.z / JH)

    picture(f, r, at)
    back = [run.at(u - 0.05, x - JW / 2, top - y, s) for x, y in JERSEY_PTS]
    face(back, "jersey", normal=tuple(-N))


def shoes(run, s, u, v, dark=False):
    """A pair of sneakers on the floor, toes out: the sole, the toe box low
    and round, the upper rising to the collar at the heel, the opening dark,
    a stripe down the side."""
    m = "shoeDark" if dark else "shoe"
    accent = "shoe" if dark else "shoeDark"
    for side in (-0.21, 0.21):
        c = Vector(run.at(u, v + side, 0.0, s))
        R = run.R @ Matrix.Rotation(rng.uniform(-0.15, 0.15), 3, "Z")
        P = lambda x, y, z: tuple(c + R @ Vector((x, y, z)))
        box(P(0, 0, 0.06), (1.08, 0.37, 0.12), "sole", rot=R, bevel=0.05, segments=3)
        box(P(0.3, 0, 0.19), (0.46, 0.33, 0.16), m, rot=R, bevel=0.07, segments=3)
        box(P(-0.13, 0, 0.27), (0.6, 0.34, 0.32), m, rot=R, bevel=0.09, segments=3)
        box(P(-0.36, 0, 0.47), (0.3, 0.3, 0.2), m, rot=R, bevel=0.08, segments=2)
        box(P(-0.24, 0, 0.485), (0.3, 0.2, 0.04), "plinth", rot=R, bevel=0.015, segments=1)
        for y in (-0.172, 0.172):
            box(P(-0.05, y, 0.25), (0.5, 0.01, 0.07), accent, rot=R)


def office_chair(run, s, u, idx):
    """An office chair out in front of the stall, facing the room: five
    legs on casters, its post, its seat, its back (the team's logo on it),
    its arms."""
    c = Vector(run.at(u, 0.0, 0.0, s))
    yaw = run.angle + rng.uniform(-0.25, 0.25)
    R = Matrix.Rotation(yaw, 3, "Z")
    for k in range(5):
        a = yaw + k * 2 * math.pi / 5
        d = Vector((math.cos(a), math.sin(a), 0))
        tube([tuple(c + Vector((0, 0, 0.32))), tuple(c + d * 1.05 + Vector((0, 0, 0.22)))], 0.06, "chairFrame", n=6)
        cylinder(tuple(c + d * 1.05 + Vector((0, 0, 0.1))), 0.1, 0.1, "plinth", n=8, axis=(d.y, -d.x, 0))
    cylinder(tuple(c + Vector((0, 0, 0.85))), 0.07, 1.05, "metal", n=10)
    cylinder(tuple(c + Vector((0, 0, 0.5))), 0.12, 0.35, "chairFrame", n=10)
    P = lambda x, y, z: tuple(c + R @ Vector((x, y, z)))
    box(P(0.1, 0, 1.52), (1.55, 1.6, 0.3), "chair", rot=R, bevel=0.1, segments=3)
    # The back, leant back, its logo up on the front of it.
    tilt = R @ Matrix.Rotation(-math.radians(14), 3, "Y")
    B = lambda x, y, z: tuple(c + R @ Vector((-0.72, 0, 1.6)) + tilt @ Vector((x, y, z)))
    box(B(0, 0, 1.25), (0.22, 1.5, 2.45), "chair", rot=tilt, bevel=0.1, segments=3)
    box(B(-0.06, 0, 0.1), (0.14, 0.4, 0.5), "chairFrame", rot=tilt)
    lc = Vector(B(0.115, 0, 2.0))
    du = tilt @ Vector((0, 0.3, 0))
    dz = tilt @ Vector((0, 0, 0.3))
    q = [lc - du - dz, lc + du - dz, lc + du + dz, lc - du + dz]
    lf = face([tuple(p) for p in q], "chairLogo", normal=tuple(tilt @ Vector((1, 0, 0))))
    for loop in lf.loops:
        p = loop.vert.co - lc
        loop[UV].uv = (0.5 + p.dot(du) / (2 * du.length_squared), 0.5 + p.dot(dz) / (2 * dz.length_squared))
    for y in (-0.88, 0.88):
        tube([P(-0.3, y, 1.6), P(-0.25, y, 2.3), P(0.45, y, 2.3)], 0.05, "chairFrame", n=6)
        box(P(0.1, y, 2.34), (0.85, 0.22, 0.08), "chair", rot=R, bevel=0.03, segments=2)
    SPOTS.append({"x": c.x, "y": c.y, "z": 1.67, "angle": yaw, "kind": "chair"})


def home_stall(run, s, idx):
    """One stall: its sides, its back, the bench and its light under it,
    the rod and the jersey on it, the cabinet over it, its plate."""
    w, d = STALL_W, STALL_D
    P = lambda u, v, z: run.at(u, v, z, s)
    R = run.R
    # Its back: a wood panel.
    box(P(0.04, 0, 3.8), (0.08, w, 7.6), "woodDark", rot=R)
    # The bench: a cushion on a wood front, a dark plinth under it set back
    # (the LED strip under its lip).
    box(P(d / 2, 0, 1.0), (d - 0.1, w - 0.12, 1.0), "wood", rot=R, bevel=0.02, segments=1)
    box(P(d / 2 + 0.02, 0, 1.6), (d - 0.06, w - 0.16, 0.2), "cushion", rot=R, bevel=0.06, segments=3)
    box(P((d - 0.25) / 2, 0, 0.25), (d - 0.25, w - 0.12, 0.5), "plinth", rot=R)
    box(P(d - 0.2, 0, 0.47), (0.06, w - 0.2, 0.03), "cove", rot=R)
    # A drawer's line across the bench's front.
    box(P(d - 0.04, 0, 1.0), (0.02, w * 0.7, 0.03), "metal", rot=R)
    # The rod, the hanger and the jersey (or the stall's practice shirt,
    # if nobody's in it).
    rod_z = 6.05
    for v in (-w / 2 + 0.1, w / 2 - 0.1):
        cylinder(P(1.0, v, rod_z), 0.05, 0.08, "metal", n=8, axis=tuple(run.D))
    cylinder(P(1.0, 0, rod_z), 0.035, w - 0.2, "metal", n=8, axis=tuple(run.D))
    hanger(run, s, 1.02, rod_z)
    # (His things - his jersey, what is on his bench and under it - a group
    # of their own: an empty stall is drawn without them.)
    with group(idx + 1):
        jersey(run, s, 1.0, rod_z - 0.2, idx)
        # A towel folded on the bench, a bottle at one end.
        if rng.random() < 0.6:
            box(P(1.0, rng.uniform(-0.8, 0.8), 1.8), (0.9, 0.7, 0.18), "towel", rot=R, bevel=0.06, segments=2)
        if rng.random() < 0.5:
            cylinder(P(1.3, -w / 2 + 0.4, 2.15), 0.13, 0.75, "bottle" if rng.random() < 0.6 else "bottleB", n=10)
    # The shelf and the cabinet over it, its doors.
    box(P(d / 2, 0, 6.42), (d, w - 0.12, 0.08), "wood", rot=R)
    box(P(d / 2, 0, 7.05), (d, w - 0.12, 1.2), "wood", rot=R, bevel=0.015, segments=1)
    box(P(d + 0.005, 0, 7.05), (0.012, 0.025, 1.1), "woodDark", rot=R)
    for v in (-0.12, 0.12):
        box(P(d + 0.03, v, 6.7), (0.04, 0.03, 0.22), "metal", rot=R)
    # Shoe boxes on the shelf under it, now and then.
    if rng.random() < 0.4:
        with group(idx + 1):
            box(P(1.0, rng.uniform(-0.6, 0.6), 6.62), (1.1, 0.7, 0.35), "box", rot=R, bevel=0.01, segments=1)
    # Its plate over it, on the band round the room.
    r = PLATE_SLOT[idx]
    pw, ph = w - 0.3, 0.62
    q = [P(d + 0.01, -pw / 2, 8.0 - ph / 2), P(d + 0.01, pw / 2, 8.0 - ph / 2), P(d + 0.01, pw / 2, 8.0 + ph / 2), P(d + 0.01, -pw / 2, 8.0 + ph / 2)]
    f = face(q, "plate", normal=tuple(run.N))
    base = Vector(P(d + 0.01, 0, 8.0))

    def at(co):
        p = Vector(co) - base
        return ((p.dot(run.D) + pw / 2) / pw, (ph / 2 - p.z) / ph)

    picture(f, r, at)
    # Sneakers on the floor in front of it.
    if rng.random() < 0.75:
        with group(idx + 1):
            shoes(run, s, d + 0.7, rng.uniform(-0.7, 0.7), dark=rng.random() < 0.35)
    STALLS.append({"run": run, "s": s, "idx": idx})
    p = Vector(P(d + 0.4, 0, 0))
    SPOTS.append({"x": p.x, "y": p.y, "z": 0.0, "angle": run.angle, "kind": "stall"})


def stall_sides(run, s0, n):
    """The sides between the stalls of a run, and at its ends; the dark
    band their plates are on, across the top of them."""
    for k in range(n + 1):
        v = -n * STALL_W / 2 + k * STALL_W
        box(run.at(STALL_D / 2, v, 3.8, s0), (STALL_D, 0.12, 7.6), "wood", rot=run.R, bevel=0.02, segments=1)
    box(run.at(STALL_D - 0.06, 0, 8.02, s0), (0.12, n * STALL_W + 0.12, 0.76), "band", rot=run.R)


# THE ROOM.
if HOME:
    SOFFIT = 4.4
    soffit_in = inset(PLAN, SOFFIT)
    slat_in = inset(PLAN, SOFFIT + 1.3)
    # The carpet, the logo in the middle of it on a round of its own.
    flat(PLAN, 0.0, "carpet", (0, 0, 1))
    ring((0, 0, 0.012), 0.0, 3.6, "rug", n=48, normal=(0, 0, 1))
    # (Read from the doors: its top away from them.)
    for f in list(bm.faces)[-48:]:
        for loop in f.loops:
            loop[UV].uv = (0.5 - loop.vert.co.y / 7.2, 0.5 + loop.vert.co.x / 7.2)
    # The walls (the doors' wall in pieces, round them), to the soffit; the
    # soffit's underside over the stalls, its lip, its top where the cove
    # lies; the wall above it; the ceiling - white over the cove, the dark
    # plenum over the slats.
    DOOR_W, DOOR_H = 5.6, 7.4
    walls(PLAN, 0.0, WALL_H, "wall", skip=(len(PLAN) - 1,))
    ent = RUNS[-1]
    for v0, v1 in ((-ent.L / 2, -DOOR_W / 2), (DOOR_W / 2, ent.L / 2)):
        face([ent.at(0, v0, 0), ent.at(0, v1, 0), ent.at(0, v1, WALL_H), ent.at(0, v0, WALL_H)], "wall", normal=tuple(ent.N))
    face([ent.at(0, -DOOR_W / 2, DOOR_H), ent.at(0, DOOR_W / 2, DOOR_H), ent.at(0, DOOR_W / 2, WALL_H), ent.at(0, -DOOR_W / 2, WALL_H)], "wall", normal=tuple(ent.N))
    band(PLAN, soffit_in, WALL_H, "soffit", (0, 0, -1))
    walls(soffit_in, WALL_H, WALL_H + 0.6, "soffit")
    band(PLAN, soffit_in, WALL_H + 0.6, "soffit", (0, 0, 1))
    walls(PLAN, WALL_H + 0.6, CEIL, "soffit")
    band(PLAN, slat_in, CEIL, "soffit", (0, 0, -1))
    flat(slat_in, CEIL, "plenum", (0, 0, -1))
    # The cove: an LED strip along the top of the soffit's lip.
    n = len(soffit_in)
    for i in range(n):
        a, b = Vector(soffit_in[i]), Vector(soffit_in[(i + 1) % n])
        d = (b - a).normalized()
        nrm = Vector((-d.y, d.x))
        if nrm.dot(-(a + b) / 2) < 0:
            nrm = -nrm
        q = [a - nrm * 0.3, b - nrm * 0.3, b - nrm * 0.18, a - nrm * 0.18]
        face([(p.x, p.y, WALL_H + 0.62) for p in q], "cove", normal=(0, 0, 1))
        L = (b - a).length
        k = max(1, round(L / 6))
        for j in range(k):
            t0, t1 = j / k, (j + 1) / k
            m = a + (b - a) * ((t0 + t1) / 2) - nrm * 0.24
            ang = math.atan2(nrm.y, nrm.x)
            # (Lying along the lip, facing up and in.)
            area(f"cove{i}_{j}", (m.x, m.y, WALL_H + 0.66), (0.08, L / k * 0.97), 9.0, (1, 1, 1), (0, math.radians(-130), ang), cove=True)
    # The slats across the middle, lines of light between them.
    xs = [p[0] for p in slat_in]
    x0, x1 = min(xs), max(xs)

    def y_span(x):
        ys = []
        m = len(slat_in)
        for i in range(m):
            (ax, ay), (bx, by) = slat_in[i], slat_in[(i + 1) % m]
            if (ax - x) * (bx - x) <= 0 and ax != bx:
                ys.append(ay + (by - ay) * (x - ax) / (bx - ax))
        return (min(ys), max(ys)) if len(ys) >= 2 else None

    pitch = 0.62
    k = 0
    x = x0 + 0.3
    while x < x1 - 0.3:
        sp = y_span(x)
        if sp:
            ya, yb = sp[0] + 0.05, sp[1] - 0.05
            if k % 7 == 3:
                # A line of light, in its channel.
                box((x, (ya + yb) / 2, CEIL - 0.42), (0.24, yb - ya, 0.06), "lightStrip")
                box((x, (ya + yb) / 2, CEIL - 0.25), (0.34, yb - ya, 0.3), "plenum")
                area(f"line{k}", (x, (ya + yb) / 2, CEIL - 0.47), (0.24, yb - ya), 70.0 * (yb - ya) / 20, (1.0, 0.93, 0.84), (0, 0, 0))
            else:
                box((x, (ya + yb) / 2, CEIL - 0.3), (0.14, yb - ya, 0.42), "slat")
        x += pitch
        k += 1
    # Downlights in the soffit over the stalls' fronts.
    for run in RUNS[:-1]:
        m = max(1, round(run.L / STALL_W))
        for j in range(m):
            v = -m * STALL_W / 2 + (j + 0.5) * STALL_W
            p = run.at(STALL_D + 1.2, v, WALL_H - 0.01)
            ring(p, 0.0, 0.2, "downlight", n=12, normal=(0, 0, -1))
            spot(f"down{run.angle:.2f}_{j}", p, 9.0, 70, (1.0, 0.92, 0.8), blend=0.8, radius=0.1)

    # THE STALLS: down each long wall and across the far end; the corners
    # the drinks, the towels, the logo, a TV.
    walled = [run for ri, run in enumerate(RUNS[:-1]) if ri % 2 == 1]
    stall_slots(sum(int(run.L // STALL_W) for run in walled))
    idx = 0
    for run in walled:
        m = int(run.L // STALL_W)
        stall_sides(run, 0.0, m)
        for j in range(m):
            s = -m * STALL_W / 2 + (j + 0.5) * STALL_W
            home_stall(run, s, idx)
            office_chair(run, s, STALL_D + 2.9, idx)
            idx += 1
    corners = [RUNS[i] for i in range(0, len(RUNS) - 1, 2)]
    # (By the doors, the logo on a wood panel; the far corners, the drinks
    # and the towels.)
    for run in corners:
        box(run.at(0.05, 0, 4.0), (0.1, run.L - 0.4, 8.0), "woodDark", rot=run.R)
    near = sorted(corners, key=lambda r: r.mid.x)
    for run in near[:2]:
        if run.mid.y > 0:
            # The team's logo, big, on the panel.
            q = [run.at(0.11, -2.2, 2.6), run.at(0.11, 2.2, 2.6), run.at(0.11, 2.2, 6.8), run.at(0.11, -2.2, 6.8)]
            lf = face(q, "wallLogo", normal=tuple(run.N))
            base = Vector(run.at(0.11, 0, 4.7))
            for loop in lf.loops:
                p = loop.vert.co - base
                loop[UV].uv = (0.5 + p.dot(run.D) / 4.4, 0.5 + p.z / 4.2)
        else:
            # A TV on the wall.
            box(run.at(0.12, 0, 5.4), (0.14, 4.2, 2.45), "tvFrame", rot=run.R, bevel=0.02, segments=1)
            r = slot("screen", 0, 320, 180)
            q = [run.at(0.2, -2.0, 4.29), run.at(0.2, 2.0, 4.29), run.at(0.2, 2.0, 6.51), run.at(0.2, -2.0, 6.51)]
            f = face(q, "screen", normal=tuple(run.N))
            base = Vector(run.at(0.2, 0, 5.4))
            picture(f, r, lambda co, base=base, run=run: ((Vector(co) - base).dot(run.D) / 4.0 + 0.5, 0.5 - (Vector(co) - base).z / 2.22))
            SPOTS.append({"x": base.x, "y": base.y, "z": 5.4, "angle": run.angle, "kind": "tv"})
    for run in near[2:]:
        if run.mid.y > 0:
            # Two fridges of drinks, lit.
            for v in (-1.35, 1.35):
                # (Open-fronted: its back lit, the shelves of bottles in
                # front of the light, the case round them black. Stocked as
                # they are: water up top, each kind of drink in its own
                # columns under it.)
                box(run.at(0.2, v, 3.4), (0.3, 2.5, 6.8), "tvFrame", rot=run.R)
                for dv in (-1.2, 1.2):
                    box(run.at(1.2, v + dv, 3.4), (2.3, 0.1, 6.8), "tvFrame", rot=run.R)
                box(run.at(1.2, v, 6.55), (2.3, 2.5, 0.5), "tvFrame", rot=run.R)
                box(run.at(1.2, v, 0.3), (2.3, 2.5, 0.6), "tvFrame", rot=run.R)
                box(run.at(0.37, v, 3.45), (0.02, 2.3, 5.6), "fridgeGlow", rot=run.R)
                kinds = ["bottle", "bottleB", "bottleC", "bottleD"]
                for k in range(6):
                    z = 0.62 + k * 0.94
                    box(run.at(1.3, v, z), (1.9, 2.3, 0.04), "metal", rot=run.R)
                    for b in range(7):
                        mat = "water" if k >= 4 else kinds[((b + (v > 0) * 3) // 2 + k // 2) % 4]
                        bv = v - 0.93 + b * 0.31
                        bottle(run.at(2.0, bv, z + 0.02), mat)
                        # (More of them behind it.)
                        cylinder(run.at(1.66, bv, z + 0.3), 0.1, 0.56, mat, n=6, cap=False)
                area(f"fridge{v}", run.at(0.45, v, 3.45), (5.4, 2.2), 2.5, (0.95, 0.97, 1.0), tuple((run.R @ Matrix.Rotation(-math.pi / 2, 3, "Y")).to_euler()))
            # (Where a man stands to take one.)
            fp = Vector(run.at(3.7, 0.4, 0))
            SPOTS.append({"x": fp.x, "y": fp.y, "z": 0.0, "angle": run.angle, "kind": "drinks"})
        else:
            # Open shelves of towels: a back, two sides and the boards,
            # the towels folded in stacks on them.
            box(run.at(0.05, 0, 3.1), (0.1, 4.6, 6.2), "woodDark", rot=run.R)
            for v in (-2.3, 2.3):
                box(run.at(0.9, v, 3.1), (1.8, 0.1, 6.2), "wood", rot=run.R)
            for z in (0.3, 1.75, 3.2, 4.65, 6.15):
                box(run.at(0.9, 0, z), (1.8, 4.5, 0.1), "wood", rot=run.R)
            for z in (0.35, 1.8, 3.25, 4.7):
                for b in range(4):
                    for j in range(rng.randint(2, 4)):
                        box(run.at(1.0 + rng.uniform(-0.05, 0.05), -1.65 + b * 1.1 + rng.uniform(-0.04, 0.04), z + 0.14 + j * 0.27), (1.3, 0.95, 0.26), "towel", rot=run.R, bevel=0.09, segments=2)
    # The doors, the exit sign over them; the whiteboard on one side of them.
    for v in (-DOOR_W / 4, DOOR_W / 4):
        box(ent.at(-0.05, v, DOOR_H / 2), (0.12, DOOR_W / 2 - 0.04, DOOR_H), "door", rot=ent.R, bevel=0.01, segments=1)
        box(ent.at(0.05, v - math.copysign(1.0, v), 3.6), (0.08, 0.06, 1.2), "metal", rot=ent.R)
    box(ent.at(0.04, 0, DOOR_H + 0.08), (0.1, DOOR_W + 0.4, 0.16), "door", rot=ent.R)
    box(ent.at(0.1, 0, DOOR_H + 0.55), (0.1, 1.2, 0.5), "tvFrame", rot=ent.R)
    box(ent.at(0.16, 0, DOOR_H + 0.55), (0.02, 1.0, 0.36), "exitSign", rot=ent.R)
    bw, bh = 4.4, 3.1
    bv = DOOR_W / 2 + 0.6 + bw / 2
    box(ent.at(0.06, bv, 5.0), (0.1, bw + 0.2, bh + 0.2), "metal", rot=ent.R)
    r = slot("board", 0, 384, 262)
    q = [ent.at(0.12, bv - bw / 2, 5.0 - bh / 2), ent.at(0.12, bv + bw / 2, 5.0 - bh / 2), ent.at(0.12, bv + bw / 2, 5.0 + bh / 2), ent.at(0.12, bv - bw / 2, 5.0 + bh / 2)]
    f = face(q, "board", normal=tuple(ent.N))
    bbase = Vector(ent.at(0.12, bv, 5.0))
    picture(f, r, lambda co: ((Vector(co) - bbase).dot(ent.D) / bw + 0.5, 0.5 - (Vector(co) - bbase).z / bh))
    box(ent.at(0.25, bv, 3.25), (0.3, bw, 0.06), "metal", rot=ent.R)
    SPOTS.append({"x": bbase.x, "y": bbase.y, "z": 5.0, "angle": ent.angle, "kind": "board"})
    dp = Vector(ent.at(1.0, 0, 0))
    SPOTS.append({"x": dp.x, "y": dp.y, "z": 0.0, "angle": ent.angle, "kind": "door"})
    SPOTS.append({"x": 0.0, "y": 0.0, "z": 0.0, "angle": 0.0, "kind": "middle"})
    print(idx, "stalls")
    NSTALLS = idx

else:
    # THE VISITORS' ROOM: four plain walls - gray to the height of a man's
    # waist, off-white over it - a dropped ceiling of panels with
    # fluorescent ones among them, gray carpet.
    flat(PLAN, 0.0, "carpet", (0, 0, 1))
    DOOR_W, DOOR_H = 3.6, 7.0
    ent = RUNS[-1]
    for z0, z1, mat in ((0.0, 3.6, "tile"), (3.6, CEIL, "wall")):
        walls(PLAN, z0, z1, mat, skip=(len(PLAN) - 1,))
        for v0, v1 in ((-ent.L / 2, -DOOR_W / 2), (DOOR_W / 2, ent.L / 2)):
            face([ent.at(0, v0, z0), ent.at(0, v1, z0), ent.at(0, v1, z1), ent.at(0, v0, z1)], mat, normal=tuple(ent.N))
    face([ent.at(0, -DOOR_W / 2, DOOR_H), ent.at(0, DOOR_W / 2, DOOR_H), ent.at(0, DOOR_W / 2, CEIL), ent.at(0, -DOOR_W / 2, CEIL)], "wall", normal=tuple(ent.N))
    # (A rail along the top of the gray, where no stalls stand against it,
    # either side of the door.)
    for run, m in zip(RUNS, [8, 4, 8, 0]):
        half = m * STALL_W / 2 + 0.06 if m else DOOR_W / 2 + 0.15
        for v0, v1 in ((-run.L / 2, -half), (half, run.L / 2)):
            if v1 - v0 > 0.1:
                box(run.at(0.03, (v0 + v1) / 2, 3.62), (0.06, v1 - v0, 0.1), "laminate", rot=run.R)
    flat(PLAN, CEIL, "panel", (0, 0, -1))
    x = -HX + 1.0
    while x < HX:
        box((x, 0, CEIL - 0.012), (0.07, 2 * HY, 0.024), "metal")
        x += 2.0
    y = -HY + 3.0
    while y < HY:
        box((0, y, CEIL - 0.012), (2 * HX, 0.07, 0.024), "metal")
        y += 4.0
    for tx in (-10.0, -4.0, 4.0, 10.0):
        for ty in (-6.0, 0.0, 6.0):
            # (In a cell of the grid: lines at odd x, at y -8, -4, 0 ...)
            cx, cy = tx, ty + 1.0
            box((cx, cy, CEIL - 0.03), (1.86, 3.86, 0.03), "lightStrip")
            area(f"troffer{tx}{ty}", (cx, cy, CEIL - 0.06), (1.8, 3.8), 46.0, (0.95, 0.98, 1.0), (0, 0, 0))

    def stack_chair(run, s, u, idx):
        """A padded stacking chair out in front of the stall: four legs, its
        seat, its back on two uprights."""
        c = Vector(run.at(u, 0.0, 0.0, s))
        yaw = run.angle + rng.uniform(-0.3, 0.3)
        R = Matrix.Rotation(yaw, 3, "Z")
        P = lambda x, y, z: tuple(c + R @ Vector((x, y, z)))
        for x, y in ((0.62, 0.62), (0.62, -0.62), (-0.62, 0.62), (-0.62, -0.62)):
            tube([P(x * 1.08, y * 1.05, 0.0), P(x, y, 1.42)], 0.035, "chairFrame", n=6)
        for y in (-0.62, 0.62):
            tube([P(-0.62, y, 1.42), P(-0.8, y, 3.0)], 0.035, "chairFrame", n=6)
            tube([P(0.62, y, 1.4), P(-0.62, y, 1.4)], 0.03, "chairFrame", n=6)
        box(P(0.0, 0, 1.5), (1.42, 1.4, 0.2), "chair", rot=R, bevel=0.07, segments=3)
        tilt = R @ Matrix.Rotation(-math.radians(9), 3, "Y")
        box(tuple(c + R @ Vector((-0.74, 0, 2.55))), (0.16, 1.4, 0.95), "chair", rot=tilt, bevel=0.07, segments=3)
        SPOTS.append({"x": c.x, "y": c.y, "z": 1.6, "angle": yaw, "kind": "chair"})

    def away_stall(run, s, idx):
        """A visitors' stall: laminate, a bench, a shelf over it with a paper
        plate on its front, a rail of hooks, the jersey on a hanger."""
        w, d = STALL_W, STALL_D
        P = lambda u, v, z: run.at(u, v, z, s)
        R = run.R
        box(P(0.03, 0, 3.4), (0.06, w, 6.8), "laminate", rot=R)
        box(P(d / 2, 0, 1.42), (d, w - 0.1, 0.12), "wood", rot=R, bevel=0.02, segments=1)
        box(P(0.3, 0, 0.7), (0.08, w - 0.1, 1.3), "laminate", rot=R)
        box(P(d / 2, 0, 6.2), (d, w - 0.1, 0.08), "laminate", rot=R)
        box(P(d - 0.03, 0, 6.42), (0.06, w - 0.1, 0.5), "laminate", rot=R)
        box(P(0.1, 0, 5.5), (0.06, w - 0.5, 0.14), "metal", rot=R)
        for v in (-0.8, 0.0, 0.8):
            tube([P(0.12, v, 5.5), P(0.3, v, 5.46), P(0.32, v, 5.56)], 0.018, "metal", n=5)
        hanger(run, s, 0.34, 5.38)
        # (His things a group of their own - see home_stall: the slip of
        # paper with his name on it too.)
        with group(idx + 1):
            jersey(run, s, 0.34, 5.18, idx)
            r = PLATE_SLOT[idx]
            pw, ph = 1.5, 0.32
            q = [P(d + 0.02, -pw / 2, 6.42 - ph / 2), P(d + 0.02, pw / 2, 6.42 - ph / 2), P(d + 0.02, pw / 2, 6.42 + ph / 2), P(d + 0.02, -pw / 2, 6.42 + ph / 2)]
            f = face(q, "plate", normal=tuple(run.N))
            base = Vector(P(d + 0.02, 0, 6.42))

            def at(co):
                p = Vector(co) - base
                return ((p.dot(run.D) + pw / 2) / pw, (ph / 2 - p.z) / ph)

            picture(f, r, at)
            # His bag up on the shelf, a towel on the bench, shoes under it.
            if rng.random() < 0.7:
                box(P(d / 2, rng.uniform(-0.4, 0.4), 6.62), (1.1, 1.9, 0.72), "plinth", rot=R, bevel=0.2, segments=3)
            if rng.random() < 0.5:
                box(P(d / 2, rng.uniform(-0.7, 0.7), 1.57), (0.9, 0.7, 0.18), "towel", rot=R, bevel=0.06, segments=2)
            if rng.random() < 0.7:
                shoes(run, s, 1.0, rng.uniform(-0.7, 0.7), dark=rng.random() < 0.4)
        STALLS.append({"run": run, "s": s, "idx": idx})
        p = Vector(P(d + 0.4, 0, 0))
        SPOTS.append({"x": p.x, "y": p.y, "z": 0.0, "angle": run.angle, "kind": "stall"})

    counts = [8, 4, 8]
    stall_slots(sum(counts))
    idx = 0
    for run, m in zip(RUNS[:-1], counts):
        for k in range(m + 1):
            v = -m * STALL_W / 2 + k * STALL_W
            box(run.at(STALL_D / 2, v, 3.4), (STALL_D, 0.09, 6.8), "laminate", rot=run.R)
        for j in range(m):
            s = -m * STALL_W / 2 + (j + 0.5) * STALL_W
            away_stall(run, s, idx)
            stack_chair(run, s, STALL_D + 2.4, idx)
            idx += 1
    NSTALLS = idx
    # The door, the exit sign over it.
    box(ent.at(-0.05, 0, DOOR_H / 2), (0.12, DOOR_W - 0.04, DOOR_H), "door", rot=ent.R, bevel=0.01, segments=1)
    box(ent.at(0.05, -DOOR_W / 2 + 0.5, 3.5), (0.08, 0.06, 0.5), "metal", rot=ent.R)
    box(ent.at(0.03, 0, DOOR_H + 0.08), (0.08, DOOR_W + 0.3, 0.16), "laminate", rot=ent.R)
    box(ent.at(0.1, 0, DOOR_H + 0.6), (0.1, 1.2, 0.5), "tvFrame", rot=ent.R)
    box(ent.at(0.16, 0, DOOR_H + 0.6), (0.02, 1.0, 0.36), "exitSign", rot=ent.R)
    # A whiteboard on wheels by the doors, turned to the room.
    bw, bh = 4.6, 3.2
    bc = Vector((-HX + 4.2, 5.6, 0.0))
    byaw = -0.35
    BR = Matrix.Rotation(byaw, 3, "Z")
    BP = lambda x, y, z: tuple(bc + BR @ Vector((x, y, z)))
    for y in (-bw / 2 - 0.08, bw / 2 + 0.08):
        tube([BP(0, y, 0.2), BP(0, y, 6.7)], 0.05, "metal", n=8)
        tube([BP(-1.0, y, 0.2), BP(1.0, y, 0.2)], 0.05, "metal", n=8)
        for x in (-1.0, 1.0):
            cylinder(BP(x, y, 0.09), 0.09, 0.08, "plinth", n=8, axis=tuple(BR @ Vector((0, 1, 0))))
    box(BP(0, 0, 4.9), (0.08, bw + 0.16, bh + 0.16), "metal", rot=BR)
    r = slot("board", 0, 384, 262)
    q = [BP(0.05, -bw / 2, 4.9 - bh / 2), BP(0.05, bw / 2, 4.9 - bh / 2), BP(0.05, bw / 2, 4.9 + bh / 2), BP(0.05, -bw / 2, 4.9 + bh / 2)]
    BN = BR @ Vector((1, 0, 0))
    BD = BR @ Vector((0, 1, 0))
    f = face(q, "board", normal=tuple(BN))
    bbase = Vector(BP(0.05, 0, 4.9))
    picture(f, r, lambda co: ((Vector(co) - bbase).dot(BD) / bw + 0.5, 0.5 - (Vector(co) - bbase).z / bh))
    box(BP(0.2, 0, 3.22), (0.25, bw, 0.05), "metal", rot=BR)
    SPOTS.append({"x": bbase.x, "y": bbase.y, "z": 4.9, "angle": byaw, "kind": "board"})
    # A TV up on the wall by the doors.
    north = RUNS[2]
    tv_v = HX - 1.9
    box(north.at(0.25, tv_v, 6.6), (0.14, 3.3, 1.95), "tvFrame", rot=north.R, bevel=0.02, segments=1)
    box(north.at(0.1, tv_v, 6.6), (0.2, 0.5, 0.5), "plinth", rot=north.R)
    r = slot("screen", 0, 320, 180)
    q = [north.at(0.33, tv_v - 1.55, 5.73), north.at(0.33, tv_v + 1.55, 5.73), north.at(0.33, tv_v + 1.55, 7.47), north.at(0.33, tv_v - 1.55, 7.47)]
    f = face(q, "screen", normal=tuple(north.N))
    tbase = Vector(north.at(0.33, tv_v, 6.6))
    picture(f, r, lambda co: ((Vector(co) - tbase).dot(north.D) / 3.1 + 0.5, 0.5 - (Vector(co) - tbase).z / 1.74))
    SPOTS.append({"x": tbase.x, "y": tbase.y, "z": 6.6, "angle": north.angle, "kind": "tv"})
    # A table of drinks and towels by the doors; two tubs of ice.
    tc = Vector(ent.at(1.5, -6.6, 0))
    box(tuple(tc + Vector((0, 0, 2.45))), (2.3, 5.2, 0.1), "panel", rot=ent.R, bevel=0.02, segments=1)
    for u in (-1.0, 1.0):
        for v in (-2.4, 2.4):
            tube([tuple(tc + ent.R @ Vector((u, v, 0.0))), tuple(tc + ent.R @ Vector((u, v, 2.4)))], 0.05, "metal", n=6)
    cylinder(tuple(tc + ent.R @ Vector((0, -1.6, 3.2))), 0.62, 1.4, "box", n=20)
    cylinder(tuple(tc + ent.R @ Vector((0, -1.6, 3.95))), 0.64, 0.14, "towel", n=20)
    for k in range(3):
        for j in range(2):
            box(tuple(tc + ent.R @ Vector((-0.4 + j * 0.9, 0.2 + k * 0.75, 2.5 + 0.32))), (0.8, 0.65, 0.6), "towel", rot=ent.R, bevel=0.07, segments=2)
    for k in range(8):
        for j in range(2):
            bottle(tuple(tc + ent.R @ Vector((0.75 - j * 0.3, -0.95 + k * 0.27, 2.5))), "water" if k < 4 else ("bottle" if k % 2 else "bottleB"))
    # (Where a man stands to take one.)
    fp = Vector(ent.at(3.9, -6.0, 0))
    SPOTS.append({"x": fp.x, "y": fp.y, "z": 0.0, "angle": ent.angle, "kind": "drinks"})
    for k, v in enumerate((3.6, 6.2)):
        ic = Vector(ent.at(1.6, v + 2.5, 0))
        box(tuple(ic + Vector((0, 0, 0.65))), (1.7, 2.3, 1.3), "tub", rot=ent.R, bevel=0.12, segments=3)
        box(tuple(ic + Vector((0, 0, 1.28))), (1.45, 2.05, 0.08), "ice", rot=ent.R, bevel=0.03, segments=1)
    # A laundry cart by the door: a bin on a frame on casters, towels
    # thrown in it.
    lc = Vector(ent.at(1.5, 3.3, 0))
    box(tuple(lc + Vector((0, 0, 1.5))), (1.9, 2.5, 2.1), "tub", rot=ent.R, bevel=0.12, segments=3)
    box(tuple(lc + Vector((0, 0, 2.56))), (2.0, 2.6, 0.08), "metal", rot=ent.R, bevel=0.03, segments=1)
    box(tuple(lc + Vector((0, 0, 0.36))), (1.7, 2.3, 0.08), "metal", rot=ent.R)
    for u in (-0.75, 0.75):
        for v in (-1.05, 1.05):
            cylinder(tuple(lc + ent.R @ Vector((u, v, 0.14))), 0.14, 0.1, "plinth", n=8, axis=tuple(ent.D))
    for u, v, a in ((-0.3, -0.5, 0.3), (0.35, 0.4, -0.5), (-0.1, 0.7, 1.0)):
        box(tuple(lc + ent.R @ Vector((u, v, 2.68))), (1.0, 1.2, 0.3), "towel", rot=ent.R @ Matrix.Rotation(a, 3, "Z") @ Matrix.Rotation(0.2, 3, "Y"), bevel=0.11, segments=2)
    # A bin by it; a clock on the wall over the table.
    cylinder(ent.at(0.9, -2.8, 1.1), 0.55, 2.2, "plinth", n=14, r2=0.66)
    cylinder(ent.at(0.9, -2.8, 2.19), 0.6, 0.03, "tvFrame", n=14)
    cc = Vector(ent.at(0.0, -6.6, 7.3))
    cylinder(tuple(cc + ent.N * 0.06), 0.62, 0.12, "plinth", n=24, axis=tuple(ent.N))
    cylinder(tuple(cc + ent.N * 0.125), 0.55, 0.01, "panel", n=24, axis=tuple(ent.N))
    for a, w, ln in ((-math.radians(187), 0.05, 0.3), (-math.radians(62), 0.035, 0.46)):
        hr = ent.R @ Matrix.Rotation(a, 3, "X")
        box(tuple(cc + ent.N * 0.14 + hr @ Vector((0, 0, ln / 2 - 0.04))), (0.012, w, ln), "plinth", rot=hr)
    dp = Vector(ent.at(1.0, 0, 0))
    SPOTS.append({"x": dp.x, "y": dp.y, "z": 0.0, "angle": ent.angle, "kind": "door"})
    SPOTS.append({"x": 0.0, "y": 0.0, "z": 0.0, "angle": 0.0, "kind": "middle"})
    print(idx, "stalls")

room = finish(f"locker-{ROOM}")

# MATERIALS for Blender: the team's (Dallas's, for the pictures).
TEAM = {"carpet": "#14233a", "rug": "#0b1626", "cushion": "#0e1a2c", "chair": "#0e1a2c", "chairLogo": "#0e1a2c", "cove": "#2f8fff"}
materials(room, TEAM)

# THE LIGHTS (the lines between the slats, the downlights and the cove are
# made with the room), and the world's: a room with no windows.
world((0.01, 0.01, 0.012), 1.0)

# THE PICTURES, to put by the photos.
CAMS = {
    # From the doors, the length of the room.
    "wide": ((-HX + 2.5, 0.0, 6.0), (10.0, 0.0, 3.4), 78),
    # Down one wall of stalls.
    "stalls": ((-HX * 0.5, -HY * 0.5, 5.0), (8.0, HY - 2, 4.0), 62),
    # From the far end, back at the doors.
    "door": ((HX - 3.5, 0.0, 5.6), (-HX, 0.0, 4.0), 70),
    # In on a stall.
    "stall": ((0.5, HY - 10, 4.2), (0.5, HY, 4.4), 60),
    # The far corners: the drinks, the towels.
    "drinks": ((HX - 11, HY - 8.5, 5.0), (HX - 2.5, HY - 2.5, 3.5), 52),
    "towels": ((HX - 11, -HY + 8.5, 5.0), (HX - 2.5, -HY + 2.5, 3.3), 52),
}
previews(CAMS, f"locker-{ROOM}")

# THE GAME'S ROOM (EXPORT): see roomkit. Its spots: the chairs (in the
# stalls' order: chair i is stall i's, its plate and jersey slot i), the
# stalls, the board, the doors, the TV, the middle of the room.
ANCHORS = [HX, HY, CH, WALL_H, CEIL, STALL_W, STALL_D, NSTALLS]
# (What is in the stalls past the tenth is a ghost in the bake: those are
# the stalls a team may leave empty, and nothing of what was in them is left
# in the light on their walls.)
if EXPORT:
    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS, ghost_from=11)
