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
#   old: a room of the 1950s to the 70s (era-1960s-wood-stalls-hooks,
#     era-1970s-tile-bench), home or road - small square tile to over a
#     man's head, painted plaster over it; open wood stalls on the tile, a
#     board of hooks across the back of each, a shelf over it, a number on
#     the board across the top; one long plank bench down each row of them;
#     a chalkboard by the door, a trainer's table, a water cooler, an iron
#     radiator, pipes along the ceiling, milk-glass globes hung from it.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on when the game draws it.
#
#   python runbpy.py tools/team-day/locker.py -- <out dir>
#     ROOM=home|visitors|old (home)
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
OLD = ROOM == "old"
rng = random.Random(41 if HOME else 47 if OLD else 43)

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
    ("chrome", "#c9ccd0", 0.25, None),
    ("soleWhite", "#efeeea", 0.5, None),
    ("soleDark", "#121316", 0.6, None),
    ("shoeAccent", "#2c4f8c", 0.5, None),
    ("clothA", "#6f737a", 0.95, None),
    ("clothB", "#1c1e23", 0.95, None),
    ("clothC", "#1b2433", 0.95, None),
    ("bag", "#1c1e23", 0.8, None),
    ("strap", "#34373d", 0.7, None),
    ("zip", "#9a9da2", 0.4, None),
]
# (The old room's own - see lockerScene.ts OLD_LOCKER_STYLE: a plate's
# ground the wood it is on, what is painted on it the plate.)
OLD_MATS = [
    ("floor", "#6e6a62", 0.6, None),
    ("tileWall", "#d3ccbc", 0.25, None),
    ("tileCap", "#2e4a3a", 0.3, None),
    ("plaster", "#e4dcc8", 0.85, None),
    ("ceiling", "#ebe6d8", 0.9, None),
    ("wood", "#6b4426", 0.5, None),
    ("woodDark", "#47301c", 0.55, None),
    ("plate", "#6b4426", 0.5, None),
    ("jersey", "#c8c8c8", 0.8, None),
    ("hanger", "#9a9da2", 0.35, None),
    ("metal", "#a3a6ab", 0.3, None),
    ("brass", "#a8864a", 0.35, None),
    ("coatA", "#5a4632", 0.9, None),
    ("coatB", "#3b3d42", 0.9, None),
    ("coatC", "#2a3346", 0.9, None),
    ("coatD", "#8e7f66", 0.9, None),
    ("hat", "#4a4038", 0.8, None),
    ("hatBand", "#1c1a19", 0.7, None),
    ("towel", "#f1f0ec", 0.95, None),
    ("leather", "#4a2e1c", 0.5, None),
    ("shoeDark", "#19191b", 0.4, None),
    ("canvas", "#cfc6ad", 0.95, None),
    ("ball", "#8a4a26", 0.6, None),
    ("seam", "#1d1a18", 0.6, None),
    ("board", "#2a3530", 0.6, None),
    ("chalk", "#efede4", 0.9, None),
    ("eraser", "#3a3633", 0.9, None),
    ("door", "#5b3a20", 0.45, None),
    ("frosted", "#c9cfd1", 0.3, None),
    ("trim", "#2e4a3a", 0.4, None),
    ("pad", "#4b2a1e", 0.45, None),
    ("radiator", "#b9bab5", 0.4, None),
    ("pipe", "#dcd7c9", 0.6, None),
    ("globe", "#f4f1ea", 0.3, ("#fff0d6", 8.0)),
    ("glass", "#a9cbd6", 0.1, None),
    ("water", "#cfe2ec", 0.2, None),
    ("cooler", "#dedcd4", 0.35, None),
    ("cup", "#f3f2ee", 0.8, None),
    ("clockFace", "#f4f2ea", 0.6, None),
    ("plinth", "#151517", 0.6, None),
    ("pennant", "#1b2433", 0.95, None),
    ("pennantLogo", "#1b2433", 0.95, None),
    ("trunk", "#33465a", 0.6, None),
    ("tape", "#efe9d6", 0.7, None),
    ("drain", "#1c1d1f", 0.5, None),
]
set_materials(OLD_MATS if OLD else MATS)

# THE ROOM'S SHAPE: its floor plan, the walls round it (x, y), counter-
# clockwise - the doors in the wall at -x.
if HOME:
    HX, HY, CH = 19.0, 13.0, 5.0
    WALL_H = 9.0
    CEIL = 10.6
elif OLD:
    # (Its tile up to here, the plaster over it.)
    HX, HY, CH = 14.0, 10.0, 0.0
    WALL_H = 7.0
    CEIL = 10.5
else:
    # (Somebody else's building: its stalls black, as in the films.)
    MATS = [(m[0], "#2f3237", *m[2:]) if m[0] == "laminate" else m for m in MATS]
    set_materials(MATS)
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
# The jersey as it hangs (feet): as stallJersey.ts paintJersey has it - its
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
STALL_W = 3.3 if HOME else 2.7 if OLD else 2.9
STALL_D = 2.0 if HOME else 1.5 if OLD else 1.7
STALLS = []
SPOTS = []
SPOT_KINDS = ["chair", "stall", "board", "door", "tv", "middle", "drinks"]


# (Each one's pictures, made before any of them - all the jerseys, then all
# the plates - so the atlas's shelves are each of one height.)
JERSEY_SLOT = {}
PLATE_SLOT = {}


def stall_slots(n, plate=(300, 64)):
    for i in range(n):
        JERSEY_SLOT[i] = slot("jersey", i, 160, 208)
    for i in range(n):
        PLATE_SLOT[i] = slot("nameplate", i, *plate)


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


# WHAT THEY LEAVE ABOUT, as the references have it: shoes kicked off out in
# front, slides, what he wore in or will wear home hung beside his jersey,
# his bag, a towel dropped over something.
KICKS = [("shoe", "shoeAccent"), ("shoe", "shoeDark"), ("shoeDark", "shoe"), ("shoeAccent", "shoe"), ("shoe", None), ("shoeDark", None)]


def kicks(run, s, u, v):
    """His pair on the floor, toes out into the room, neither just so."""
    m, accent = rng.choice(KICKS)
    a = run.angle + rng.uniform(-0.5, 0.5)
    c = Vector(run.at(u, v, 0.0, s))
    for k in (-1, 1):
        off = Matrix.Rotation(a, 3, "Z") @ Vector((rng.uniform(-0.12, 0.12), k * rng.uniform(0.19, 0.28), 0))
        shoe(tuple(c + off), a + rng.uniform(-0.25, 0.25), m, left=k > 0, accent=accent, size=1.06)


def slides(run, s, u, v):
    """His slides: a sole each, the strap over it."""
    a = run.angle + rng.uniform(-0.8, 0.8)
    c = Vector(run.at(u, v, 0.0, s))
    for k in (-1, 1):
        R = Matrix.Rotation(a + rng.uniform(-0.3, 0.3), 3, "Z")
        o = c + Matrix.Rotation(a, 3, "Z") @ Vector((rng.uniform(-0.15, 0.15), 0.24 * k, 0))
        outline = [(0.0, 0.14), (0.0, -0.14), (0.14, -0.18), (0.6, -0.19), (0.88, -0.2), (1.03, -0.1), (1.03, 0.1), (0.88, 0.2), (0.6, 0.19), (0.14, 0.18)]
        loft([[o + R @ Vector((x, y, z)) for x, y in outline] for z in (0.005, 0.11)], "soleDark")
        arc = [(math.cos(t), math.sin(t)) for t in (math.pi * i / 6 for i in range(7))]
        loft([[o + R @ Vector((x, 0.21 * a_, 0.07 + h * b)) for a_, b in arc] + [o + R @ Vector((x, 0.17 * a_, 0.06 + (h - 0.03) * b)) for a_, b in reversed(arc)] for x, h in ((0.5, 0.25), (0.68, 0.22), (0.84, 0.16))], "clothB")


def garment(run, s, u, v, z, mat, long=2.3, wide=1.35):
    """Something hung on the rod side on - a hoodie, a coat, his warm-ups:
    narrow at the hanger, full below, in folds; its sleeve down its near
    side."""
    seed = rng.uniform(0, 6)
    tube([run.at(u, v, z + 0.05, s), run.at(u, v, z - 0.14, s)], 0.014, "hanger", n=5)
    n = 14
    rings = []
    for k, (h, w, th) in enumerate(((0.12, 0.24, 0.06), (0.2, 0.62, 0.1), (0.36, 0.94, 0.16), (0.8, 1.0, 0.2), (1.4, 0.97, 0.2), (2.0, 1.0, 0.22), (2.3, 0.98, 0.2))):
        ring_ = []
        for i in range(n):
            t = 2 * math.pi * i / n
            a, b = math.cos(t), math.sin(t)
            fold = 1 + (0.32 * math.sin(3 * t + seed + 0.4 * k) if k > 1 else 0)
            ring_.append(run.at(u + a * wide / 2 * w, v + b * th * fold + 0.03 * math.sin(k * 0.9 + seed), z - h * long / 2.3, s))
        rings.append(ring_)
    loft(rings, mat)
    arm_ = [(0.42, 0.34), (0.5, 0.8), (0.53, 1.35), (0.5, 1.95)]
    loft([[run.at(u + wide * a + 0.13 * math.cos(t) * wt, v + 0.03 + 0.1 * math.sin(t) * wt, z - h * long / 2.3, s) for t in (2 * math.pi * i / 7 for i in range(7))] for (a, h), wt in zip(arm_, (0.9, 1.15, 1.05, 0.85))], mat)


def dropped(c, mat, size=1.0, seed=0.0):
    """A towel or a shirt dropped in a heap."""
    C = Vector(c)
    n = 14
    rings = []
    for k, (rr, h) in enumerate(((0.62, 0.0), (0.6, 0.07), (0.42, 0.16), (0.24, 0.24), (0.08, 0.25))):
        rings.append([C + Vector((math.cos(t) * rr * size * (1 + 0.24 * math.sin(3 * t + seed) + 0.12 * math.sin(5 * t + seed * 2 + k)), math.sin(t) * rr * size * 0.8 * (1 + 0.2 * math.sin(2 * t + seed * 3)), h * size * (1 + 0.35 * math.sin(4 * t + seed + k)))) for t in (2 * math.pi * i / n for i in range(n))])
    loft(rings, mat)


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
        side = Vector((-d.y, d.x, 0))
        loft([[c + d * r_ + side * w_ + Vector((0, 0, z0)), c + d * r_ - side * w_ + Vector((0, 0, z0)), c + d * r_ - side * w_ * 0.7 + Vector((0, 0, z1)), c + d * r_ + side * w_ * 0.7 + Vector((0, 0, z1))] for r_, w_, z0, z1 in ((0.05, 0.1, 0.27, 0.45), (0.6, 0.08, 0.22, 0.34), (1.1, 0.05, 0.19, 0.26))], "chrome")
        cylinder(tuple(c + d * 1.05 + Vector((0, 0, 0.1))), 0.1, 0.1, "plinth", n=8, axis=(d.y, -d.x, 0))
    cylinder(tuple(c + Vector((0, 0, 0.85))), 0.07, 1.05, "metal", n=10)
    cylinder(tuple(c + Vector((0, 0, 0.5))), 0.12, 0.35, "chairFrame", n=10)
    P = lambda x, y, z: tuple(c + R @ Vector((x, y, z)))
    pad(P(0.1, 0, 1.51), (1.6, 1.62, 0.28), "chair", rot=R, r=0.26, puff=0.04, corner=5)
    # The back, leant back: in at the waist, a roll for his head over it,
    # sewn across; its logo up on the front of it.
    tilt = R @ Matrix.Rotation(-math.radians(14), 3, "Y")
    B = lambda x, y, z: tuple(c + R @ Vector((-0.72, 0, 1.6)) + tilt @ Vector((x, y, z)))
    front = [(-1.0, -0.1), (-0.97, 0.02), (-0.8, 0.08), (-0.55, 0.05), (0.0, 0.0), (0.55, 0.05), (0.8, 0.08), (0.97, 0.02), (1.0, -0.1)]
    seat_back(B, 0.76, [(0.0, 0.0, 0.8, 0.14, 0.8), (0.12, 0.06, 0.88, 0.2, 1), (0.55, 0.09, 0.94, 0.22, 1), (0.98, 0.06, 0.99, 0.22, 1), (1.02, 0.03, 0.99, 0.2, 1), (1.06, 0.05, 0.99, 0.22, 1), (1.5, 0.04, 1.0, 0.22, 1), (1.98, 0.02, 0.96, 0.2, 1), (2.14, -0.03, 0.88, 0.16, 0.8)], front, "chair")
    seat_back(B, 0.76, [(2.12, -0.03, 0.62, 0.14, 0.4), (2.2, 0.07, 0.7, 0.22, 0.6), (2.4, 0.1, 0.72, 0.26, 0.6), (2.58, 0.06, 0.68, 0.22, 0.6), (2.66, -0.03, 0.56, 0.1, 0.4)], front, "chair")
    box(B(-0.17, 0, 0.1), (0.1, 0.4, 0.5), "chairFrame", rot=tilt)
    lc = Vector(B(0.096, 0, 1.55))
    du = tilt @ Vector((0, 0.32, 0))
    dz = tilt @ Vector((0, 0, 0.32))
    q = [lc - du - dz, lc + du - dz, lc + du + dz, lc - du + dz]
    lf = face([tuple(p) for p in q], "chairLogo", normal=tuple(tilt @ Vector((1, 0, 0))))
    for loop in lf.loops:
        p = loop.vert.co - lc
        loop[UV].uv = (0.5 + p.dot(du) / (2 * du.length_squared), 0.5 + p.dot(dz) / (2 * dz.length_squared))
    for y in (-0.88, 0.88):
        tube([P(-0.62, y * 0.92, 1.55), P(-0.55, y, 2.24), P(-0.36, y, 2.32), P(0.4, y, 2.32), P(0.52, y, 2.2), P(0.4, y * 0.92, 1.42)], 0.045, "chrome", n=6)
        pad(P(0.04, y, 2.385), (0.78, 0.21, 0.09), "chair", rot=R, r=0.08, puff=0.015)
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
            folded(P(1.0, rng.uniform(0.1, 0.8), 1.86), (0.8, 0.95, 0.3), "towel", rot=R @ Matrix.Rotation(math.pi / 2, 3, "Z"), folds=2)
        if rng.random() < 0.5:
            bottle(P(1.3, -w / 2 + 0.4, 1.7), "bottle" if rng.random() < 0.6 else "bottleB", n=10)
        # What he wore in, what he warms up in, on the rod either side of it.
        garment(run, s, 0.98, w / 2 - 0.34, rod_z, rng.choice(("clothA", "clothB", "clothC")))
        if rng.random() < 0.6:
            garment(run, s, 0.98, -w / 2 + 0.34, rod_z, rng.choice(("clothB", "clothC")), long=1.9)
        if rng.random() < 0.4:
            duffel(P(1.0, -0.65, 1.7), run.angle + math.pi / 2 + rng.uniform(-0.15, 0.15), "bag", "strap", size=(1.35, 0.8, 0.75))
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
    with group(idx + 1):
        if rng.random() < 0.85:
            kicks(run, s, d + 0.3, rng.uniform(-0.9, 0.9))
        if rng.random() < 0.35:
            slides(run, s, d + 0.6, rng.choice((-1, 1)) * rng.uniform(0.7, 1.1))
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
                    m_ = rng.randint(3, 5)
                    folded(run.at(1.0 + rng.uniform(-0.05, 0.05), -1.65 + b * 1.1 + rng.uniform(-0.04, 0.04), z + 0.03 + m_ * 0.1), (0.95, 1.3, m_ * 0.2), "towel", rot=run.R @ Matrix.Rotation(-math.pi / 2, 3, "Z"), folds=m_)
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

elif not OLD:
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
        """A folding chair out in front of the stall, as in the films: a
        black frame of two hoops crossed, its seat and its back black
        vinyl, stuffed."""
        c = Vector(run.at(u, 0.0, 0.0, s))
        yaw = run.angle + rng.uniform(-0.3, 0.3)
        R = Matrix.Rotation(yaw, 3, "Z")
        P = lambda x, y, z: tuple(c + R @ Vector((x, y, z)))
        # (The back's hoop, down to the front feet; the seat's, down to the
        # back ones; a bar across each at the floor.)
        for y in (-0.7, 0.7):
            tube([P(0.82, y, 0.03), P(-0.52, y, 1.62), P(-0.72, y, 2.3), P(-0.86, y, 2.86), P(-0.89, y * 0.84, 3.05)], 0.045, "chairFrame", n=6)
            tube([P(-0.88, y * 0.88, 0.03), P(0.5, y * 0.88, 1.42)], 0.045, "chairFrame", n=6)
        tube([P(-0.89, -0.59, 3.05), P(-0.89, 0.59, 3.05)], 0.045, "chairFrame", n=6)
        tube([P(0.72, -0.7, 0.15), P(0.72, 0.7, 0.15)], 0.03, "chairFrame", n=5)
        tube([P(-0.76, -0.62, 0.15), P(-0.76, 0.62, 0.15)], 0.03, "chairFrame", n=5)
        pad(P(0.02, 0, 1.49), (1.42, 1.3, 0.17), "chair", rot=R, r=0.2, puff=0.04, corner=4)
        up = R @ Vector((-0.24, 0, 1))
        pad(P(-0.72, 0, 2.55), (1.36, 0.92, 0.15), "chair", rot=facing(R @ Vector((1, 0, 0.24)), up), r=0.16, puff=0.05, corner=4, back=True)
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
            on = rng.random()
            if on < 0.45:
                duffel(P(d / 2 + 0.05, rng.uniform(-0.3, 0.3), 1.48), run.angle + math.pi / 2 + rng.uniform(-0.12, 0.12), "bag", "strap", size=(1.8, 0.95, 0.85))
            elif on < 0.8:
                folded(P(d / 2, rng.uniform(-0.6, 0.6), 1.48 + 0.16), (0.8, 0.95, 0.32), "towel", rot=R @ Matrix.Rotation(-math.pi / 2, 3, "Z"), folds=2)
            if rng.random() < 0.55:
                duffel(P(d / 2, rng.uniform(-0.3, 0.3), 6.24), run.angle + math.pi / 2, "bag", "strap", size=(1.7, 0.85, 0.72))
            # (Hung by the jersey on its own hook: a hoodie, his warm-ups.)
            garment(run, s, 0.62, w / 2 - 0.36, 5.5, rng.choice(("clothA", "clothB", "clothC")), wide=0.95)
            if rng.random() < 0.5:
                garment(run, s, 0.62, -w / 2 + 0.36, 5.5, rng.choice(("clothA", "clothB", "clothC")), long=2.0, wide=0.95)
            if rng.random() < 0.8:
                kicks(run, s, d + rng.uniform(0.0, 0.3), rng.uniform(-0.8, 0.8))
            if rng.random() < 0.45:
                slides(run, s, d + rng.uniform(0.3, 0.9), rng.choice((-1, 1)) * rng.uniform(0.8, 1.1))
            if rng.random() < 0.3:
                dropped(P(d + rng.uniform(0.5, 1.0), rng.choice((-1, 1)) * rng.uniform(0.7, 1.0), 0.0), rng.choice(("towel", "clothC", "clothB")), size=rng.uniform(0.6, 0.85), seed=rng.uniform(0, 6))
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
    lathe(tuple(tc + ent.R @ Vector((0, -1.6, 2.5))), [(0.54, 0), (0.58, 0.08), (0.63, 1.34), (0.65, 1.4)], "box", n=22)
    lathe(tuple(tc + ent.R @ Vector((0, -1.6, 3.9))), [(0.68, 0), (0.68, 0.14), (0.56, 0.23), (0.2, 0.25)], "towel", n=22)
    for k in range(3):
        for j in range(2):
            folded(tuple(tc + ent.R @ Vector((-0.4 + j * 0.9, 0.2 + k * 0.75, 2.5 + 0.32))), (0.65, 0.8, 0.62), "towel", rot=ent.R @ Matrix.Rotation(-math.pi / 2, 3, "Z"), folds=4)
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
    for u, v, a in ((-0.3, -0.5, 0.3), (0.35, 0.4, 2.5), (-0.1, 0.7, 4.0)):
        dropped(tuple(lc + ent.R @ Vector((u, v, 2.55))), "towel", size=0.95, seed=a)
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

else:
    # THE OLD ROOM (see the top). Its floor of tiles, the drain in the
    # middle of it; its walls - a dark base, the small square tile up to
    # its dark cap at the top of the door, cream plaster over it; the
    # plaster ceiling.
    flat(PLAN, 0.0, "floor", (0, 0, 1))
    ring((0, 0, 0.006), 0.0, 0.36, "drain", n=18, normal=(0, 0, 1))
    for k in range(-3, 4):
        y = k * 0.09
        h = math.sqrt(max(0.0, 0.3**2 - y * y))
        box((0, y, 0.011), (2 * h, 0.035, 0.01), "metal")
    DOOR_W, DOOR_H = 3.3, 6.8
    DOOR_V = -1.2
    BASE_H = 0.45
    ent = RUNS[-1]
    for z0, z1, mat in ((0.0, BASE_H, "tileCap"), (BASE_H, DOOR_H, "tileWall"), (DOOR_H, WALL_H, "tileWall"), (WALL_H, CEIL, "plaster")):
        walls(PLAN, z0, z1, mat, skip=(len(PLAN) - 1,))
        spans = ((-ent.L / 2, DOOR_V - DOOR_W / 2), (DOOR_V + DOOR_W / 2, ent.L / 2)) if z1 <= DOOR_H else ((-ent.L / 2, ent.L / 2),)
        for v0, v1 in spans:
            face([ent.at(0, v0, z0), ent.at(0, v1, z0), ent.at(0, v1, z1), ent.at(0, v0, z1)], mat, normal=tuple(ent.N))
    flat(PLAN, CEIL, "ceiling", (0, 0, -1))
    for run in RUNS:
        box(run.at(0.04, 0, WALL_H), (0.08, run.L, 0.16), "tileCap", rot=run.R)

    def sphere(c, r, mat, seg=14, rings=9):
        made = bmesh.ops.create_uvsphere(bm, u_segments=seg, v_segments=rings, radius=r, matrix=Matrix.Translation(Vector(c)))
        for f in {f for v in made["verts"] for f in v.link_faces}:
            f.material_index = MAT_ID[mat]

    def plank_bench(run, s0, length, u0, u1, legs):
        """A bench of two planks on 2x4 legs, along the run: from u0 out to
        u1, its top at BENCH_Z."""
        P = lambda u, v, z: run.at(u, v, z, s0)
        mid = u0 + (u1 - u0) * 0.48
        for a, b in ((u0, mid - 0.03), (mid + 0.03, u1)):
            box(P((a + b) / 2, 0, BENCH_Z - 0.06), (b - a, length - 0.08, 0.12), "wood", rot=run.R, bevel=0.015, segments=1)
        for k in range(legs + 1):
            v = -length / 2 + 0.3 + k * (length - 0.6) / legs
            for u in (u0 + 0.2, u1 - 0.2):
                box(P(u, v, (BENCH_Z - 0.12) / 2), (0.15, 0.3, BENCH_Z - 0.12), "woodDark", rot=run.R)
            box(P((u0 + u1) / 2, v, 0.4), (u1 - u0 - 0.4, 0.12, 0.12), "woodDark", rot=run.R)
            box(P((u0 + u1) / 2, v, BENCH_Z - 0.2), (u1 - u0 - 0.1, 0.25, 0.16), "woodDark", rot=run.R)

    def hook(run, s, v, z, reach):
        """A coat hook on the board: out from it, turned up at its end."""
        tube([run.at(0.1, v, z, s), run.at(reach, v, z - 0.06, s), run.at(reach + 0.05, v, z + 0.1, s)], 0.025, "brass", n=6)
        cylinder(run.at(0.11, v, z, s), 0.06, 0.03, "brass", n=8, axis=tuple(run.N))

    def oxfords(run, s, u, v):
        """His street shoes on the floor of the stall, toes out."""
        for side in (-0.19, 0.19):
            c = Vector(run.at(u, v + side, 0.0, s))
            R = run.R @ Matrix.Rotation(rng.uniform(-0.12, 0.12), 3, "Z")
            Q = lambda x, y, z: tuple(c + R @ Vector((x, y, z)))
            m = "shoeDark" if rng.random() < 0.6 else "leather"
            box(Q(0, 0, 0.04), (0.98, 0.32, 0.08), "plinth", rot=R, bevel=0.03, segments=2)
            box(Q(0.12, 0, 0.17), (0.7, 0.29, 0.2), m, rot=R, bevel=0.08, segments=2)
            box(Q(-0.28, 0, 0.21), (0.36, 0.28, 0.28), m, rot=R, bevel=0.08, segments=2)

    def old_stall(run, s, idx):
        """One open stall on the tile: the board of hooks across its back,
        his jersey on its hanger on the middle one (his coat behind it, a
        towel); the shelf over it - his hat, his bag; his shoes under; his
        number on the board across its top."""
        w, d = STALL_W, STALL_D
        P = lambda u, v, z: run.at(u, v, z, s)
        R = run.R
        box(P(0.05, 0, 5.55), (0.1, w - 0.12, 0.42), "wood", rot=R, bevel=0.015, segments=1)
        hook(run, s, 0.0, 5.62, 0.55)
        for v in (-0.85, 0.85):
            hook(run, s, v, 5.55, 0.28)
        box(P(d / 2, 0, 6.3), (d - 0.04, w - 0.12, 0.08), "wood", rot=R)
        hanger(run, s, 0.55, 5.62)
        with group(idx + 1):
            jersey(run, s, 0.55, 5.42, idx)
            if rng.random() < 0.75:
                coat = rng.choice(["coatA", "coatB", "coatC", "coatD"])
                box(P(0.25, -0.72, 4.95), (0.34, 1.0, 0.75), coat, rot=R, bevel=0.14, segments=2)
                box(P(0.24, -0.72, 3.55), (0.3, 0.92, 2.3), coat, rot=R, bevel=0.1, segments=2)
            if rng.random() < 0.55:
                box(P(0.2, 0.8, 4.4), (0.1, 0.72, 1.9), "towel", rot=R, bevel=0.04, segments=2)
            roll = rng.random()
            sv = rng.uniform(-0.5, 0.5)
            if roll < 0.45:
                # His hat.
                cylinder(P(0.8, sv, 6.355), 0.48, 0.03, "hat", n=18)
                cylinder(P(0.8, sv, 6.52), 0.27, 0.3, "hat", n=14, r2=0.23)
                cylinder(P(0.8, sv, 6.42), 0.275, 0.08, "hatBand", n=14)
            elif roll < 0.8:
                # His bag.
                box(P(0.78, sv, 6.67), (0.85, 1.25, 0.66), "leather", rot=R, bevel=0.07, segments=2)
                tube([P(0.78, sv - 0.25, 7.0), P(0.78, sv - 0.2, 7.12), P(0.78, sv + 0.2, 7.12), P(0.78, sv + 0.25, 7.0)], 0.03, "leather", n=5)
            if rng.random() < 0.65:
                oxfords(run, s, 0.75, rng.uniform(-0.6, 0.6))
        # His number on the board across the top (painted by the game: the
        # wood round it is the plate's own).
        r = PLATE_SLOT[idx]
        pw, ph = 1.3, 0.5
        q = [P(d + 0.006, -pw / 2, 7.15 - ph / 2), P(d + 0.006, pw / 2, 7.15 - ph / 2), P(d + 0.006, pw / 2, 7.15 + ph / 2), P(d + 0.006, -pw / 2, 7.15 + ph / 2)]
        f = face(q, "plate", normal=tuple(run.N))
        base = Vector(P(d + 0.006, 0, 7.15))

        def at(co):
            p = Vector(co) - base
            return ((p.dot(run.D) + pw / 2) / pw, (ph / 2 - p.z) / ph)

        picture(f, r, at)
        STALLS.append({"run": run, "s": s, "idx": idx})
        c = Vector(P(d + 0.45, 0, 0))
        SPOTS.append({"x": c.x, "y": c.y, "z": BENCH_Z, "angle": run.angle, "kind": "chair"})
        p = Vector(P(d + 2.0, 0, 0))
        SPOTS.append({"x": p.x, "y": p.y, "z": 0.0, "angle": run.angle, "kind": "stall"})

    # THE STALLS: down each long wall from the door end and back up the
    # other, across the far end between - each row with its dividers, the
    # board across its top (the cap over that), its bench.
    BENCH_Z = 1.5
    ROWS = [(RUNS[0], -1.85, 7), (RUNS[1], 0.0, 5), (RUNS[2], 1.85, 7)]
    stall_slots(sum(n for _, _, n in ROWS), plate=(208, 80))
    idx = 0
    for run, s0, n in ROWS:
        L = n * STALL_W
        for k in range(n + 1):
            box(run.at(STALL_D / 2, s0 - L / 2 + k * STALL_W, 3.75), (STALL_D, 0.1, 7.5), "wood", rot=run.R, bevel=0.01, segments=1)
        box(run.at(STALL_D - 0.06, s0, 7.15), (0.12, L + 0.1, 0.7), "wood", rot=run.R)
        box(run.at(STALL_D / 2 + 0.02, s0, 7.53), (STALL_D + 0.12, L + 0.24, 0.06), "woodDark", rot=run.R)
        plank_bench(run, s0, L, STALL_D - 0.25, STALL_D + 0.9, n)
        for j in range(n):
            old_stall(run, s0 + (n - 1) / 2 * STALL_W - j * STALL_W, idx)
            idx += 1
    NSTALLS = idx

    # THE DOOR: in its painted frame, a window of frosted glass in it, two
    # panels under; the clock over it.
    dv = DOOR_V
    for side in (-1, 1):
        box(ent.at(0.07, dv + side * (DOOR_W / 2 + 0.12), DOOR_H / 2), (0.14, 0.24, DOOR_H), "trim", rot=ent.R)
    box(ent.at(0.07, dv, DOOR_H + 0.12), (0.14, DOOR_W + 0.48, 0.24), "trim", rot=ent.R)
    box(ent.at(-0.07, dv, DOOR_H / 2), (0.12, DOOR_W, DOOR_H), "door", rot=ent.R)
    face([ent.at(0.0, dv - 0.95, 3.9), ent.at(0.0, dv + 0.95, 3.9), ent.at(0.0, dv + 0.95, 6.05), ent.at(0.0, dv - 0.95, 6.05)], "frosted", normal=tuple(ent.N))
    for v, z, wv, hz in ((dv, 3.86, 2.0, 0.08), (dv, 6.09, 2.0, 0.08), (dv - 0.99, 4.97, 0.08, 2.3), (dv + 0.99, 4.97, 0.08, 2.3)):
        box(ent.at(0.01, v, z), (0.05, wv, hz), "door", rot=ent.R)
    for v in (dv - 0.62, dv + 0.62):
        box(ent.at(0.0, v, 1.95), (0.05, 0.95, 2.7), "door", rot=ent.R, bevel=0.02, segments=1)
    kv = dv + DOOR_W / 2 - 0.35
    box(ent.at(0.0, kv, 3.05), (0.04, 0.22, 0.75), "brass", rot=ent.R)
    cylinder(ent.at(0.1, kv, 3.15), 0.09, 0.16, "brass", n=10, axis=tuple(ent.N))
    cc = Vector(ent.at(0.0, dv, 8.6))
    cylinder(tuple(cc + ent.N * 0.06), 0.62, 0.12, "plinth", n=24, axis=tuple(ent.N))
    cylinder(tuple(cc + ent.N * 0.125), 0.55, 0.01, "clockFace", n=24, axis=tuple(ent.N))
    for k in range(12):
        hr = ent.R @ Matrix.Rotation(k * math.pi / 6, 3, "X")
        box(tuple(cc + ent.N * 0.135 + hr @ Vector((0, 0, 0.45))), (0.01, 0.035, 0.09), "plinth", rot=hr)
    for a, w, ln in ((-math.radians(130), 0.05, 0.3), (-math.radians(-20), 0.035, 0.44)):
        hr = ent.R @ Matrix.Rotation(a, 3, "X")
        box(tuple(cc + ent.N * 0.14 + hr @ Vector((0, 0, ln / 2 - 0.04))), (0.012, w, ln), "plinth", rot=hr)

    # THE CHALKBOARD by the door, its tray of chalk; a felt pennant over it
    # (at home - a group of its own, left out on the road).
    BOARD_V = 4.2
    bw, bh, bz = 5.2, 3.3, 4.55
    box(ent.at(0.06, BOARD_V, bz), (0.12, bw + 0.36, bh + 0.36), "wood", rot=ent.R, bevel=0.02, segments=1)
    r = slot("board", 0, 384, 262)
    q = [ent.at(0.13, BOARD_V - bw / 2, bz - bh / 2), ent.at(0.13, BOARD_V + bw / 2, bz - bh / 2), ent.at(0.13, BOARD_V + bw / 2, bz + bh / 2), ent.at(0.13, BOARD_V - bw / 2, bz + bh / 2)]
    f = face(q, "board", normal=tuple(ent.N))
    bbase = Vector(ent.at(0.13, BOARD_V, bz))
    picture(f, r, lambda co: ((Vector(co) - bbase).dot(ent.D) / bw + 0.5, 0.5 - (Vector(co) - bbase).z / bh))
    tz = bz - bh / 2 - 0.12
    box(ent.at(0.26, BOARD_V, tz), (0.3, bw + 0.2, 0.05), "wood", rot=ent.R)
    box(ent.at(0.4, BOARD_V, tz + 0.04), (0.03, bw + 0.2, 0.12), "wood", rot=ent.R)
    for v in (-1.7, -1.52, 0.6):
        cylinder(ent.at(0.25, BOARD_V + v, tz + 0.05), 0.025, 0.3, "chalk", n=6, axis=tuple(ent.D))
    box(ent.at(0.26, BOARD_V + 1.6, tz + 0.09), (0.2, 0.55, 0.1), "wood", rot=ent.R)
    box(ent.at(0.26, BOARD_V + 1.6, tz + 0.035), (0.2, 0.55, 0.03), "eraser", rot=ent.R)
    SPOTS.append({"x": bbase.x, "y": bbase.y, "z": bz, "angle": ent.angle, "kind": "board"})
    with group(NSTALLS + 1):
        pz = 8.75
        face([ent.at(0.03, BOARD_V - 2.3, pz - 0.78), ent.at(0.03, BOARD_V + 2.5, pz), ent.at(0.03, BOARD_V - 2.3, pz + 0.78)], "pennant", normal=tuple(ent.N))
        lc = Vector(ent.at(0.045, BOARD_V - 1.5, pz))
        D, Z = ent.D, Vector((0, 0, 1))
        k = 0.56
        lf = face([tuple(lc - D * k - Z * k), tuple(lc + D * k - Z * k), tuple(lc + D * k + Z * k), tuple(lc - D * k + Z * k)], "pennantLogo", normal=tuple(ent.N))
        for loop in lf.loops:
            p = loop.vert.co - lc
            loop[UV].uv = (0.5 + p.dot(D) / (2 * k), 0.5 + p.z / (2 * k))

    # THE RADIATOR under the window that isn't there, by the door; its pipe.
    for k in range(13):
        box(ent.at(0.45, -6.9 + k * 0.22, 1.45), (0.55, 0.16, 2.3), "radiator", rot=ent.R, bevel=0.06, segments=2)
    for v in (-6.95, -4.25):
        box(ent.at(0.45, v, 0.15), (0.5, 0.12, 0.3), "radiator", rot=ent.R)
    tube([ent.at(0.25, -4.0, 1.0), ent.at(0.25, -4.0, CEIL)], 0.1, "radiator", n=8)
    tube([ent.at(0.25, -4.0, 1.0), ent.at(0.45, -4.12, 1.0)], 0.08, "radiator", n=8)

    # THE WATER COOLER in the corner, its bottle upside down in it, the cups
    # by it; a wastebasket.
    wc = Vector((-HX + 0.85, -HY + 0.85, 0.0))
    box(tuple(wc + Vector((0, 0, 1.55))), (1.15, 1.15, 3.1), "cooler", bevel=0.06, segments=2)
    cylinder(tuple(wc + Vector((0, 0, 3.13))), 0.5, 0.08, "metal", n=16)
    cylinder(tuple(wc + Vector((0, 0, 3.3))), 0.13, 0.26, "glass", n=12)
    cylinder(tuple(wc + Vector((0, 0, 3.53))), 0.14, 0.2, "glass", n=14, r2=0.45)
    cylinder(tuple(wc + Vector((0, 0, 4.2))), 0.46, 1.14, "glass", n=16)
    cylinder(tuple(wc + Vector((0, 0, 4.8))), 0.44, 0.06, "glass", n=16)
    to = Vector((1, 1, 0)).normalized()
    box(tuple(wc + to * 0.56 + Vector((0, 0, 2.6))), (0.5, 0.5, 0.06), "metal", rot=Matrix.Rotation(math.pi / 4, 3, "Z"))
    cylinder(tuple(wc + to * 0.6 + Vector((0, 0, 2.86))), 0.05, 0.16, "metal", n=8)
    cylinder(tuple(wc + Vector((0.1, 0.68, 2.55))), 0.11, 1.1, "metal", n=10)
    cylinder(tuple(wc + Vector((0.1, 0.68, 1.96))), 0.1, 0.1, "cup", n=10, r2=0.06)
    cylinder(tuple(wc + Vector((-0.2, 1.7, 0.62))), 0.4, 1.24, "metal", n=14, r2=0.46)
    dp = Vector((-HX + 2.1, -HY + 2.0, 0))
    SPOTS.append({"x": dp.x, "y": dp.y, "z": 0.0, "angle": math.atan2(dp.y - wc.y, dp.x - wc.x), "kind": "drinks"})
    # A bench against the tile by it (the 1970s photo): towels on it, a
    # pair of sneakers under it.
    south = RUNS[0]
    plank_bench(south, 9.45, 3.0, 0.1, 1.3, 2)
    for j in range(2):
        box(south.at(0.7, 9.0 + rng.uniform(-0.1, 0.1), BENCH_Z + 0.09 + j * 0.16), (0.9, 0.75, 0.16), "towel", rot=south.R, bevel=0.05, segments=2)

    # THE TRAINER'S TABLE along the wall by the door: its pad, the tape on
    # it, a bottle of liniment, towels on the shelf under it.
    tc = Vector((-10.6, HY - 1.05, 0))
    TL, TWD, TZ = 5.0, 2.0, 2.55
    box(tuple(tc + Vector((0, 0, TZ))), (TL, TWD, 0.28), "pad", bevel=0.08, segments=2)
    box(tuple(tc + Vector((0, 0, TZ - 0.2))), (TL - 0.1, TWD - 0.1, 0.12), "wood")
    for x in (-TL / 2 + 0.15, TL / 2 - 0.15):
        for y in (-TWD / 2 + 0.15, TWD / 2 - 0.15):
            box(tuple(tc + Vector((x, y, (TZ - 0.26) / 2))), (0.16, 0.16, TZ - 0.26), "wood")
    box(tuple(tc + Vector((0, 0, 0.55))), (TL - 0.2, TWD - 0.2, 0.07), "wood")
    for k in range(3):
        for j in range(rng.randint(2, 3)):
            box(tuple(tc + Vector((-1.6 + k * 1.15, 0.05, 0.67 + j * 0.17))), (1.0, 0.85, 0.17), "towel", bevel=0.05, segments=2)
    top = TZ + 0.14
    for x, y in ((1.3, -0.45), (1.62, -0.2), (1.45, 0.15)):
        cylinder(tuple(tc + Vector((x, y, top + 0.08))), 0.19, 0.16, "tape", n=14)
    cylinder(tuple(tc + Vector((1.9, 0.5, top + 0.33))), 0.11, 0.66, "woodDark", n=10)
    cylinder(tuple(tc + Vector((1.9, 0.5, top + 0.7))), 0.06, 0.08, "plinth", n=8)
    box(tuple(tc + Vector((-1.5, 0.0, top + 0.08))), (1.1, 1.0, 0.14), "towel", bevel=0.05, segments=2)

    # THE FAR CORNERS: the team's trunk; a canvas bag of balls.
    tk = Vector((HX - 0.9, HY - 1.5, 0))
    box(tuple(tk + Vector((0, 0, 0.9))), (1.5, 2.6, 1.8), "trunk", bevel=0.04, segments=1)
    for z in (0.35, 1.45):
        box(tuple(tk + Vector((0, 0, z))), (1.54, 2.64, 0.1), "woodDark")
    for x in (-0.76, 0.76):
        for y in (-1.31, 1.31):
            box(tuple(tk + Vector((x, y, 0.9))), (0.08, 0.08, 1.84), "metal")
    tube([tuple(tk + Vector((-0.77, -0.3, 1.1))), tuple(tk + Vector((-0.86, 0.0, 1.05))), tuple(tk + Vector((-0.77, 0.3, 1.1)))], 0.03, "leather", n=5)
    bb = Vector((HX - 1.0, -HY + 1.4, 0))
    box(tuple(bb + Vector((0, 0, 0.75))), (1.3, 1.3, 1.5), "canvas", bevel=0.45, segments=3)
    for p in ((-0.15, 0.2, 1.75), (0.3, -0.2, 1.7), (-1.0, -0.6, 0.39)):
        c = bb + Vector(p)
        sphere(tuple(c), 0.39, "ball")
        cylinder(tuple(c), 0.395, 0.025, "seam", n=16, axis=(rng.uniform(-1, 1), rng.uniform(-1, 1), 1))
    tube([(HX - 0.2, HY - 0.2, 0.0), (HX - 0.2, HY - 0.2, CEIL)], 0.11, "pipe", n=8)

    # THE PIPES along the ceiling; the milk-glass globes hung from it, each
    # a lamp in it.
    for y, z, rr in ((6.9, CEIL - 0.38, 0.14), (7.45, CEIL - 0.3, 0.09)):
        tube([(-HX, y, z), (HX, y, z)], rr, "pipe", n=10)
    for x in range(-12, 13, 4):
        tube([(x, 7.17, CEIL), (x, 7.17, CEIL - 0.22)], 0.02, "metal", n=4)
        box((x, 7.17, CEIL - 0.24), (0.06, 0.95, 0.04), "metal")
    for k, (x, y) in enumerate((x, y) for x in (-8.0, 0.0, 8.0) for y in (-4.5, 4.5)):
        cylinder((x, y, CEIL - 0.03), 0.22, 0.06, "metal", n=12)
        tube([(x, y, CEIL), (x, y, CEIL - 0.75)], 0.035, "metal", n=6)
        cylinder((x, y, CEIL - 0.85), 0.2, 0.22, "brass", n=12, r2=0.16)
        sphere((x, y, CEIL - 1.41), 0.52, "globe")
        point(f"globe{k}", (x, y, CEIL - 1.41), 120.0, (1.0, 0.86, 0.68), radius=0.45)

    dp = Vector(ent.at(1.0, DOOR_V, 0))
    SPOTS.append({"x": dp.x, "y": dp.y, "z": 0.0, "angle": ent.angle, "kind": "door"})
    SPOTS.append({"x": 0.0, "y": 0.0, "z": 0.0, "angle": 0.0, "kind": "middle"})
    print(idx, "stalls")

room = finish(f"locker-{ROOM}")

# MATERIALS for Blender: the team's (Dallas's, for the pictures).
TEAM = {"carpet": "#14233a", "rug": "#0b1626", "cushion": "#0e1a2c", "chair": "#0e1a2c", "chairLogo": "#0e1a2c", "cove": "#2f8fff", "pennant": "#14233a", "pennantLogo": "#14233a"}
materials(room, TEAM)
if OLD:
    # (A globe lets its lamp's light out: there for the camera, and for no
    # other ray - see export_room's ghosts.)
    nt = bpy.data.materials["globe"].node_tree
    out = nt.nodes["Material Output"]
    lit = out.inputs["Surface"].links[0].from_socket
    path_ = nt.nodes.new("ShaderNodeLightPath")
    clear = nt.nodes.new("ShaderNodeBsdfTransparent")
    mix = nt.nodes.new("ShaderNodeMixShader")
    nt.links.new(path_.outputs["Is Camera Ray"], mix.inputs[0])
    nt.links.new(clear.outputs[0], mix.inputs[1])
    nt.links.new(lit, mix.inputs[2])
    nt.links.new(mix.outputs[0], out.inputs["Surface"])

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
if OLD:
    CAMS = {
        "wide": ((-HX + 2.0, 0.0, 6.0), (10.0, 0.0, 3.2), 80),
        "stalls": ((-4.0, 2.0, 5.0), (8.0, -HY + 1, 3.8), 64),
        "door": ((HX - 3.0, 0.0, 5.6), (-HX, 0.0, 4.0), 72),
        "stall": ((1.0, -HY + 8.0, 4.4), (1.0, -HY, 4.2), 62),
        "corner": ((HX - 7, -HY + 6, 5.0), (HX, -HY + 1.5, 2.5), 62),
        "board": ((-4.0, 3.0, 5.4), (-HX, 4.5, 4.4), 70),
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
