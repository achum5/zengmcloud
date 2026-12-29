# A TOOL, not part of the game: the things that stand on the arena's floor,
# modeled in Blender and their light baked by Cycles under the bowl's own
# court lights (see bowl.py) - drawn on the graphics card among the men
# (see src/ui/views/LiveGame/court3d/gpu/props.ts), in front of or behind
# each of them as they are.
#
# Each SET its own file. The baskets (see basket): the stanchion - its padded base behind
# the baseline, the padded column up off it, the steel post, arm and boom
# out to the board with the lit box on top, the boom's padding at the board
# - and the backboard: the glass in its frame, its painted border and
# shooter's square, the strip of lights round the inside of the frame (red
# at the horn), its padding, the rim's bracket, the round shot clock on top.
# The scorer's table (see scorers_table): its LED face between a padded
# rail and a kick plate, its top; the counter behind it, the step the second
# row sits up on - both left out by the game in a building without the room
# for them (farFloor.ts). (What is on the table and the counter - the monitors, laptops,
# consoles, bottles - and round the benches - the towels, the coolers, the
# bottles - is extras.py's, its own set.)
#
# Not here, as they move or change: the net (it takes the ball - see
# net.py), the clock's faces (its digits), the panels' pictures (the
# team's, the sponsors' - laid on as the game draws), what shakes after a
# dunk (each point says how much it goes with it).
#
# The light is baked into a picture of the light alone (the lightmap: no
# colors in it, so the pads take the home team's when it is drawn).
#
#   python runbpy.py tools/court3d-arena/props.py -- <out dir>
#     SET=baskets (public/img/arena/props.bin) or sideline (sideline.bin:
#       the scorer's table and the benches' chairs) or courtside
#       (courtside.bin: the seats on the floor)
#     CASTERS=public/img/arena/extras.bin,...: other sets' files, there in
#       the bake (they shade this one, and are lit round it) but not
#       written out
#     PREVIEW=court,side,behind: Cycles pictures of it in a team's colors
#     EXPORT=public/img/arena/props.bin: the game's, and props-light.png
#       beside it (LM: the lightmap's size, BAKE_SAMPLES)
#     FLOOR_LIGHT=public/img/arena/floor-light.webp: the light on the floor
#       instead (see bake_floor), FLOOR_PX to a foot
#
# Feet, the game's frame: x along the court from the left baseline, y
# across it from the far sideline (the scorer's table's), z up - written
# into Blender's with y turned round (the game's frame is left-handed). A
# basket's pieces are laid out in d, in from its baseline toward the court
# (the left basket's d is x; the right's, 94 - x).
import math
import os
import sys
import time

import bmesh
import bpy
import numpy as np
from mathutils import Vector

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from propbake import drop_unseen, export_props, png, the_rest
from propfile import PAIR, read_props

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-props"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = [c for c in os.environ.get("PREVIEW", "").split(",") if c]
LM = int(os.environ.get("LM", "1024"))
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "128"))
SET = os.environ.get("SET", "baskets")
CASTERS = [c for c in os.environ.get("CASTERS", "").split(",") if c]

# In the Barn fit bake, z=0 is the lower floor for both furniture sets.
# Leave the standard props and court-level basket set alone.
BARN_FIT = os.environ.get("BARN_DECK_CHECK") == "1" and SET in ("sideline", "courtside")
if BARN_FIT:
    from barn_deck import SIDE, END, DROP, LEG_REACH, TABLE_FRONT, BENCH_LINE, ROOM_BOUNDS

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene
COURT_W = 94.0

# THE MATERIALS, by number (as props.ts PROP_MATERIALS has them): name,
# its color (for the bake and the pictures - the pads a dark team's),
# roughness.
MATS = [
    ("pad", "#1d428a", 0.45),
    ("print", "#1d428a", 0.45),
    ("arm", "#8e9299", 0.35),
    ("metal", "#2a2c33", 0.4),
    ("steel", "#8a8d94", 0.3),
    ("black", "#111216", 0.6),
    ("frame", "#18191d", 0.35),
    ("paint", "#f4f4f2", 0.5),
    ("glass", "#ffffff", 0.05),
    ("screen", "#202226", 0.3),
    ("screenOff", "#0c0d10", 0.25),
    ("bracket", "#e0521c", 0.4),
    ("horn", "#2a1210", 0.3),
    ("clock", "#26282e", 0.4),
    ("curtain", "#0b0b0e", 0.95),
    ("glow", "#9fb8d8", 0.3),
    ("lid", "#b9b6ae", 0.35),
    ("bottle", "#d6e2ea", 0.15),
    ("cap", "#2d5fa8", 0.4),
    ("trim", "#1d428a", 0.45),
    ("towel", "#f2f2ef", 0.9),
    ("cooler", "#f07c1c", 0.35),
    ("tape", "#111216", 0.7),
    # What the things there are many of are made of where each has its own
    # (propfile.py ANY), and the home team's logo on a chair's back.
    ("any", "#1d2a44", 0.45),
    ("crest", "#111216", 0.45),
]
MAT = {m[0]: i for i, m in enumerate(MATS)}
# How far out a picture or a screen is laid on what it is on (feet): a hair,
# but more than a few of the file's units (see propfile.py POS), so the
# card never takes the two for one.
PROUD = 0.03
SEE_THROUGH = {"glass"}


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


# THE MESH: all of it in one, each face with its material, what it is a part
# of (see PART), its own uv (the panels' pictures) and - once unwrapped -
# the lightmap's.
bm = bmesh.new()
UV = bm.loops.layers.uv.new("uv")
PART = bm.faces.layers.int.new("part")
# The things there are many of (a chair): the mesh has the first of each, its
# faces told which (from 1; 0, of none), and where the rest are is only
# written down (see propbake.py) - kept once, drawn everywhere it stands.
KIND = bm.faces.layers.int.new("kind")
KIND_NOW = 0
COPIES = []
# Those that are another of them again in fewer faces, for farther off: each
# made where so many-th of that one stands (see many_of) - this one of them,
# whose it is and which of them it is made at.
AGAIN = {}

# What a face is part of: nothing that moves (0), or a basket's (1 + 16 x
# its side + how it goes when the basket shakes after a dunk: STILL not at
# all, ALONG as far along the boom as it is, BOARD all of it, RIM as the
# rim does).
STILL, ALONG, BOARD, RIM = 0, 1, 2, 3


def part_of(side, kind):
    return 1 + 16 * side + kind


def placer(side):
    """A basket's d, y, z -> Blender's point."""
    if side == 0:
        return lambda p: Vector((p[0], -p[1], p[2]))
    return lambda p: Vector((COURT_W - p[0], -p[1], p[2]))


def add(tmp, mat, part, W, closed=True):
    """The pieces of tmp (a bmesh in d, y, z) put into the mesh."""
    vmap = {v: bm.verts.new(W(v.co)) for v in tmp.verts}
    new = []
    for f in tmp.faces:
        nf = bm.faces.new([vmap[v] for v in f.verts])
        nf.material_index = MAT[mat]
        nf[PART] = part
        nf[KIND] = KIND_NOW
        new.append(nf)
    tmp.free()
    if closed:
        bmesh.ops.recalc_face_normals(bm, faces=new)
    return new


def box(lo, hi, mat, part, W, bevel=0.0, segs=3):
    t = bmesh.new()
    bmesh.ops.create_cube(t, size=1.0)
    c = (Vector(lo) + Vector(hi)) / 2
    s = Vector(hi) - Vector(lo)
    for v in t.verts:
        v.co = Vector((v.co.x * s.x, v.co.y * s.y, v.co.z * s.z)) + c
    if bevel > 0:
        bmesh.ops.bevel(t, geom=list(t.edges), offset=min(bevel, min(s) * 0.45), segments=segs, affect="EDGES", profile=0.5)
    return add(t, mat, part, W)


def frustum(foot, top, mat, part, W, bevel=0.0, segs=3):
    """A box narrowing from its foot to its top: each (d0, d1, y0, y1, z)."""
    t = bmesh.new()
    vs = []
    for d0, d1, y0, y1, z in (foot, top):
        for d, y in ((d0, y0), (d1, y0), (d1, y1), (d0, y1)):
            vs.append(t.verts.new((d, y, z)))
    for i in range(4):
        j = (i + 1) % 4
        t.faces.new((vs[i], vs[j], vs[4 + j], vs[4 + i]))
    t.faces.new(vs[3::-1])
    t.faces.new(vs[4:8])
    t.normal_update()
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    if bevel > 0:
        bmesh.ops.bevel(t, geom=list(t.edges), offset=bevel, segments=segs, affect="EDGES", profile=0.5)
    return add(t, mat, part, W)


def rod(a, b, r, mat, part, W, n=10, caps=True):
    """A round bar from a to b, closed at its ends (or open, `caps` off:
    too thin to see into)."""
    a, b = Vector(a), Vector(b)
    ax = (b - a).normalized()
    u = ax.cross(Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))).normalized()
    v = ax.cross(u)
    t = bmesh.new()
    ra, rb = [], []
    for i in range(n):
        an = 2 * math.pi * i / n
        o = (u * math.cos(an) + v * math.sin(an)) * r
        ra.append(t.verts.new(a + o))
        rb.append(t.verts.new(b + o))
    for i in range(n):
        j = (i + 1) % n
        t.faces.new((ra[i], ra[j], rb[j], rb[i]))
    if caps:
        t.faces.new(ra[::-1])
        t.faces.new(rb)
        return add(t, mat, part, W)
    new = add(t, mat, part, W, closed=False)
    # (Out from its axis.)
    c0 = W(a)
    axis = (W(b) - c0).normalized()
    for f in new:
        f.normal_update()
        rel = f.calc_center_median() - c0
        if f.normal.dot(rel - axis * rel.dot(axis)) < 0:
            f.normal_flip()
    return new


def torus(cd, cy, cz, R, r, mat, part, W, nu=48, nv=10):
    """A ring of round bar (the rim): its middle, how far round its bar's
    middle runs, the bar this thick (its radius) - level."""
    t = bmesh.new()
    rows = []
    for i in range(nu):
        a = 2 * math.pi * i / nu
        out = Vector((math.cos(a), math.sin(a), 0))
        mid = Vector((cd, cy, cz)) + out * R
        rows.append([t.verts.new(mid + (out * math.cos(b) + Vector((0, 0, math.sin(b)))) * r) for b in (2 * math.pi * j / nv for j in range(nv))])
    for i in range(nu):
        for j in range(nv):
            i1, j1 = (i + 1) % nu, (j + 1) % nv
            t.faces.new((rows[i][j], rows[i1][j], rows[i1][j1], rows[i][j1]))
    new = add(t, mat, part, W, closed=False)
    # (Out from its bar's middle.)
    c = W(Vector((cd, cy, cz)))
    for f in new:
        f.normal_update()
        m = f.calc_center_median()
        flat = Vector((m.x - c.x, m.y - c.y, 0))
        if flat.length > 1e-9:
            mid = c + flat.normalized() * R
            if f.normal.dot(m - mid) < 0:
                f.normal_flip()
    return new


def drum(cd, cy, cz, r, depth, mat, part, W, n=40, lip=0.06):
    """The shot clock's drum: round, its axis along d - its band, and a lip
    round the front and back of it (its faces left open: the clock's
    faces are the game's to draw)."""
    t = bmesh.new()

    def ring(d, rr):
        return [t.verts.new((d, cy + rr * math.cos(2 * math.pi * i / n), cz + rr * math.sin(2 * math.pi * i / n))) for i in range(n)]

    d0, d1 = cd - depth / 2, cd + depth / 2
    rings = [ring(d0, r - lip), ring(d0, r), ring(d1, r), ring(d1, r - lip)]
    for k in range(3):
        A, B = rings[k], rings[k + 1]
        for i in range(n):
            j = (i + 1) % n
            t.faces.new((A[i], A[j], B[j], B[i]))
    # (Its inside, a little in from the band, so no gap shows round the face.)
    inner = [ring(d0 + 0.02, r - lip), ring(d1 - 0.02, r - lip)]
    for A, B in ((rings[0], inner[0]), (inner[1], rings[3])):
        for i in range(n):
            j = (i + 1) % n
            t.faces.new((A[i], A[j], B[j], B[i]))
    for i in range(n):
        j = (i + 1) % n
        t.faces.new((inner[0][i], inner[0][j], inner[1][j], inner[1][i]))
    new = add(t, mat, part, W, closed=False)
    # (Out from its axis, and the lips facing out along it.)
    c0 = W((cd, cy, cz))
    axis = (W((cd + 1, cy, cz)) - c0).normalized()
    for f in new:
        f.normal_update()
        m = f.calc_center_median()
        rel = m - c0
        along = rel.dot(axis)
        radial = rel - axis * along
        want = radial if abs(f.normal.dot(axis)) < 0.7 else axis * (1 if along > 0 else -1)
        # (The inside faces in, toward the axis.)
        if radial.length < r - lip * 0.5 and abs(f.normal.dot(axis)) < 0.7:
            want = -radial
        if f.normal.dot(want) < 0:
            f.normal_flip()
    return new


def quad(pts, mat, part, W, facing, uvs=None):
    """A flat face (d, y, z corners), turned to face `facing` (a way in d, y,
    z), each corner's uv as given."""
    vs = [bm.verts.new(W(p)) for p in pts]
    f = bm.faces.new(vs)
    f.material_index = MAT[mat]
    f[PART] = part
    f[KIND] = KIND_NOW
    f.normal_update()
    want = W(facing) - W((0, 0, 0))
    if f.normal.dot(want) < 0:
        f.normal_flip()
    if uvs is not None:
        by = dict(zip(vs, uvs))
        for loop in f.loops:
            loop[UV].uv = by[loop.vert]
    return f


def frame_lines(d, y0, y1, z0, z1, w, mat, part, W, facing):
    """A rectangle's outline, w wide, its outside edge on y0..y1, z0..z1."""
    for a, b, c, e in (
        (y0, y1, z1 - w, z1),
        (y0, y1, z0, z0 + w),
        (y0, y0 + w, z0 + w, z1 - w),
        (y1 - w, y1, z0 + w, z1 - w),
    ):
        quad([(d, a, c), (d, b, c), (d, b, e), (d, a, e)], mat, part, W, facing)


def panel(corners, part, W, facing, flip):
    """A lit panel: tl, tr, bl corners (as read from in front) - its picture
    the game's (uv 0..1 across, down); `flip` for the other basket, whose
    faces are the mirror of this one's."""
    tl, tr, bl = (Vector(c) for c in corners)
    br = tr + (bl - tl)
    u0, u1 = (1.0, 0.0) if flip else (0.0, 1.0)
    # (Blender's v runs up the picture.)
    quad([tuple(tl), tuple(tr), tuple(br), tuple(bl)], "screen", part, W, facing, uvs=[(u0, 1), (u1, 1), (u1, 0), (u0, 0)])


# ---- A BASKET ----
# Laid out off real NBA baskets (the project's arena-3d/real-refs: the
# Clippers', Houston's and Iowa's from the side, OKC's and Orlando's from
# the front, Chicago's from above) on the court's own measures: the base,
# its padding in panels, narrower at its top than its foot, a hole at the
# foot of its face for its wheels; the padded column flared out onto it,
# its top open down the middle where the arm comes through; the arm one
# piece of painted steel, up behind the column, bent over it and out level
# to the board AT THE HEIGHT OF THE RIM, thinner as it goes, slots cut in
# it, the cables run along it; the lit box and a camera stood on it, its
# padding where it meets the board; the board as arena.ts drawHoop has it -
# the glass's face 4 ft in from the baseline, 6 ft across, 3.5 ft up from
# 9.5 ft - in its aluminum frame, held at its corners by braces off the
# arm, padded along its foot and round its corners; the round clock over it
# on a mast of its own off the arm.
#
# ONE BASKET ONLY, the left one: the right one is its mirror (drawn a
# second time turned round - see gpu/props.ts), so what each holds of the
# file and of the light is the other's too.
BASE_FOOT = (-11.6, -5.0, 2.7, 0.14)
BASE_TOP = (-11.45, -5.75, 2.02, 3.0)
# The column, its foot to where it opens: its back, its front, half as wide
# as it is, how high.
COLUMN = ((-8.25, -5.5, 1.82, 2.9), (-8.12, -5.68, 1.64, 3.35), (-8.0, -5.84, 1.5, 4.0), (-7.92, -5.92, 1.44, 5.0), (-7.85, -5.98, 1.4, 7.4))
COL_TOP_Z, NOTCH = 9.0, 0.58
ARM_Z = 10.35
ADBOX = (-5.3, -1.5, 24.66, 25.34, 10.98, 12.18)
BOOM_PAD = (-0.3, 3.62, 0.6)
GLASS = (3.958, 4.0, 22.0, 28.0, 9.5, 13.0)
# The rim: its middle this far out from the baseline, this high (geometry.ts
# RIM_Z), its bar's middle this far round (RIM_R), the bar this thick.
RIM_D, RIM_Z, RIM_R, RIM_T = 5.25, 10.0, 0.75, 0.028
FRAME_W = 0.1
BORDER = 0.167
HORN_W = 0.05
# The clock (as arena.ts's CLOCK_): its round face on top of a box, the
# maker's name and the game clock's little panel on the front of that.
CLOCK_D, CLOCK_T, CLOCK_R, CLOCK_Z = 3.8, 0.42, 1.45, 15.95
CBOX = (3.6, 4.0, 1.02, 13.32, 14.78)
# The clock on the stanchion's back (scoreboard.py's CLOCK_UD) stands here.
BACK_CLOCK = (-8.7, 10.66)


def print_on(corners, part, W, facing, flip):
    """The base's own picture printed on its padding (lit as the pad is)."""
    tl, tr, bl = (Vector(c) for c in corners)
    br = tr + (bl - tl)
    u0, u1 = (1.0, 0.0) if flip else (0.0, 1.0)
    quad([tuple(tl), tuple(tr), tuple(br), tuple(bl)], "print", part, W, facing, uvs=[(u0, 1), (u1, 1), (u1, 0), (u0, 0)])


def rounded(a0, a1, b0, b1, r, k=3, seams=()):
    """A rectangle's outline, its corners rounded (k points each), round it
    from (a1, b0): (a, b) pairs. `seams`: where its padding is sewn, (which
    side - "b0", "b1", "a1" -, how far along it) - a groove there."""
    pts = []
    r = min(r, (a1 - a0) * 0.49, (b1 - b0) * 0.49)
    g, deep = 0.035, 0.05

    def corner(ca, cb, an0):
        for i in range(k):
            an = an0 + math.pi / 2 * i / (k - 1)
            pts.append((ca + r * math.cos(an), cb + r * math.sin(an)))

    def groove(side):
        at = sorted((s for w, s in seams if w == side), reverse=side in ("b1",))
        for s in at:
            if side == "a1":
                pts.extend([(a1, s - g), (a1 - deep, s), (a1, s + g)])
            elif side == "b1":
                pts.extend([(s + g, b1), (s, b1 - deep), (s - g, b1)])
            else:
                pts.extend([(s - g, b0), (s, b0 + deep), (s + g, b0)])

    corner(a1 - r, b0 + r, -math.pi / 2)
    groove("a1")
    corner(a1 - r, b1 - r, 0)
    groove("b1")
    corner(a0 + r, b1 - r, math.pi / 2)
    corner(a0 + r, b0 + r, math.pi)
    groove("b0")
    return pts


def loft(rings, mat, part, W, cap0=True, cap1=True):
    """A skin over a run of rings (each as many (d, y, z) points)."""
    t = bmesh.new()
    vs = [[t.verts.new(p) for p in ring] for ring in rings]
    n = len(vs[0])
    for A, B in zip(vs, vs[1:]):
        for i in range(n):
            j = (i + 1) % n
            t.faces.new((A[i], A[j], B[j], B[i]))
    if cap0:
        t.faces.new(vs[0][::-1])
    if cap1:
        t.faces.new(vs[-1])
    return add(t, mat, part, W)


def sweep(path, across, section, mat, part, W, cap=True):
    """A section run along a flat path: `across` square to the path's
    plane; section(i, share along it) its outline, (across, out) pairs."""
    path = [Vector(p) for p in path]
    across = Vector(across).normalized()
    ln = [0.0]
    for a, b in zip(path, path[1:]):
        ln.append(ln[-1] + (b - a).length)
    rings = []
    for i, p in enumerate(path):
        a, b = path[max(0, i - 1)], path[min(len(path) - 1, i + 1)]
        out = across.cross((b - a).normalized()).normalized()
        rings.append([tuple(p + across * u + out * v) for u, v in section(i, ln[i] / ln[-1])])
    return loft(rings, mat, part, W, cap, cap)


def cable(pts, r, mat, part, W, n=4, k=4):
    """A cable through some points, round its bends (k steps a stretch)."""
    P = [Vector(p) for p in pts]
    path = []
    for i in range(len(P) - 1):
        p0, p1, p2, p3 = P[max(0, i - 1)], P[i], P[i + 1], P[min(len(P) - 1, i + 2)]
        for s in range(k):
            t = s / k
            path.append(0.5 * (2 * p1 + (p2 - p0) * t + (2 * p0 - 5 * p1 + 4 * p2 - p3) * t * t + (3 * p1 - p0 - 3 * p2 + p3) * t ** 3))
    path.append(P[-1])
    rings, u = [], None
    for i, p in enumerate(path):
        ax = (path[min(len(path) - 1, i + 1)] - path[max(0, i - 1)]).normalized()
        u = (u or ax.orthogonal())
        u = (u - ax * u.dot(ax)).normalized()
        v = ax.cross(u)
        rings.append([tuple(p + (u * math.cos(2 * math.pi * j / n) + v * math.sin(2 * math.pi * j / n)) * r) for j in range(n)])
    return loft(rings, mat, part, W, False, False)


def slot(cd, cz, ln, w, an, part, W):
    """A slot cut in the arm, dark, on both its sides (laid on it)."""
    for s in (-1, 1):
        pts = []
        for j in range(12):
            a = 2 * math.pi * j / 12
            x, z = w * math.cos(a) + (ln / 2 if math.cos(a) > 0 else -ln / 2), w * math.sin(a)
            pts.append((cd + x * math.cos(an) - z * math.sin(an), 25 + s * (arm_half(cd) + 0.012), cz + x * math.sin(an) + z * math.cos(an)))
        quad(pts, "black", part, W, (0, s, 0))


def arm_half(d):
    """Half the arm's width, where along it."""
    return 0.5 - 0.12 * max(0.0, min(1.0, (d + 6.0) / 9.6))


def at_height(rings, z):
    """A padded piece's back, front and half width at a height."""
    for a, b in zip(rings, rings[1:]):
        if z <= b[3]:
            t = max(0.0, (z - a[3]) / (b[3] - a[3]))
            return tuple(p + (q - p) * t for p, q in zip(a[:3], b[:3]))
    return rings[-1][:3]


def basket():
    W = placer(0)
    flip = False
    P = lambda kind: part_of(0, kind)
    # THE BASE: padded in panels, sewn where they meet, its edges rounded, a
    # black kick strip round its foot - the picture printed on its face and
    # on each side, as wide as it reads.
    base = (BASE_FOOT, BASE_TOP)
    f0, f1, fh, fz = BASE_FOOT
    t0, t1, th, tz = BASE_TOP
    rings = []
    for z, inset in ((fz, 0.1), (fz + 0.06, 0.0), (1.4, -0.03), (tz - 0.22, 0.0), (tz - 0.09, 0.05), (tz - 0.015, 0.17), (tz, 0.32)):
        d0, d1, hw = at_height(base, z)
        seams = (("b0", -9.3), ("b0", -6.9), ("b1", -9.3), ("b1", -6.9))
        rings.append([(a, b, z) for a, b in rounded(d0 + inset, d1 - inset, 25 - hw + inset, 25 + hw - inset, 0.24, 3, seams)])
    loft(rings, "pad", P(STILL), W)
    box((f0 + 0.1, 25 - fh + 0.1, 0.0), (f1 - 0.1, 25 + fh - 0.1, 0.3), "black", P(STILL), W)
    face = lambda z: at_height(base, z)[1] + 0.03 + PROUD
    pz0, pz1 = 0.95, 2.2
    w = (pz1 - pz0) * 3.08
    way = (tz - fz, 0, f1 - t1)
    print_on([(face(pz1), 25 - w / 2, pz1), (face(pz1), 25 + w / 2, pz1), (face(pz0), 25 - w / 2, pz0)], P(STILL), W, way, not flip)
    sz0, sz1 = 0.7, 2.25
    sw = (sz1 - sz0) * 3.08
    sm = (f0 + t1) / 2 - 0.1
    side = lambda z: at_height(base, z)[2] + 0.03 + PROUD
    print_on([(sm - sw / 2, 25 + side(sz1), sz1), (sm + sw / 2, 25 + side(sz1), sz1), (sm - sw / 2, 25 + side(sz0), sz0)], P(STILL), W, (0, 1, 0), flip)
    print_on([(sm + sw / 2, 25 - side(sz1), sz1), (sm - sw / 2, 25 - side(sz1), sz1), (sm + sw / 2, 25 - side(sz0), sz0)], P(STILL), W, (0, -1, 0), flip)
    # (The hole its wheels show through.)
    hz0, hz1 = 0.17, 0.72
    quad([(face(hz1), 24.5, hz1), (face(hz1), 25.5, hz1), (face(hz0), 25.5, hz0), (face(hz0), 24.5, hz0)], "black", P(STILL), W, way)
    for y in (24.76, 25.24):
        rod((face(0.32) - 0.02, y, 0.33), (face(0.32) + 0.05, y, 0.33), 0.15, "metal", P(STILL), W, n=10)
    # THE COLUMN, flared out onto the base, open down the middle of its top
    # (a pad up either side of the arm); the picture across its front and on
    # its sides.
    rings = []
    for k, (d0, d1, hw, z) in enumerate(COLUMN):
        rings.append([(a, b, z) for a, b in rounded(d0, d1, 25 - hw, 25 + hw, 0.18, 3, (("b0", d1 - 0.62), ("b1", d1 - 0.62)))])
    loft(rings, "pad", P(STILL), W, cap0=False)
    d0, d1, hw, z0 = COLUMN[-1]
    for s in (-1, 1):
        ya, yb = sorted((25 + s * NOTCH, 25 + s * hw))
        rings = [[(a, b, z) for a, b in rounded(d0 + i, d1 - i, ya + i, yb - i, 0.12, 3)] for z, i in ((z0 - 0.02, 0.03), (z0 + 0.05, 0.0), (COL_TOP_Z - 0.12, 0.0), (COL_TOP_Z - 0.03, 0.05), (COL_TOP_Z, 0.14))]
        loft(rings, "pad", P(STILL), W)
    cz0, cz1 = 6.2, 6.95
    front = lambda z: at_height(COLUMN, z)[1] + PROUD
    cw = (cz1 - cz0) * 3.08
    print_on([(front(cz1), 25 - cw / 2, cz1), (front(cz1), 25 + cw / 2, cz1), (front(cz0), 25 - cw / 2, cz0)], P(STILL), W, (1, 0, 0), not flip)
    cm, sdw = (d0 + d1) / 2 - 0.05, d1 - d0 - 0.42
    sdh = sdw / 3.08
    for s in (1, -1):
        zt, yy = 8.55, 25 + s * (hw + PROUD)
        print_on([(cm - s * sdw / 2, yy, zt), (cm + s * sdw / 2, yy, zt), (cm - s * sdw / 2, yy, zt - sdh)], P(STILL), W, (0, s, 0), flip)
    # THE ARM: up behind the column, bent over it and out level to the
    # board, thinner as it goes (it rings with the board, the more the
    # nearer it).
    path = [(-8.55, 25, 2.7), (-8.55, 25, 8.0)]
    a, b, c = Vector((-8.55, 25, 8.0)), Vector((-8.5, 25, 10.2)), Vector((-5.7, 25, ARM_Z))
    for k in range(1, 8):
        t = k / 7
        path.append(tuple(a * (1 - t) ** 2 + b * 2 * t * (1 - t) + c * t * t))
    path += [(-3.4, 25, ARM_Z), (-0.6, 25, ARM_Z), (3.64, 25, ARM_Z)]
    high = lambda d, z: 0.52 if z < 8.5 else 0.6 if d < -5.7 else 0.6 - 0.3 * min(1.0, (d + 5.7) / 5.1)

    def section(i, s):
        d, _, z = path[i]
        h, hw = high(d, z), arm_half(d)
        return [(u, v) for u, v in rounded(-hw, hw, -h, h, 0.1, 2)]

    sweep(path, (0, 1, 0), section, "arm", P(ALONG), W)
    # What the clock on its back stands on.
    bd, bz = BACK_CLOCK
    box((bd - 0.2, 24.8, 8.9), (bd + 0.2, 25.2, bz - 0.06), "arm", P(STILL), W)
    box((bd - 0.42, 24.58, bz - 0.08), (bd + 0.42, 25.42, bz), "metal", P(STILL), W)
    slot(-7.75, 9.42, 0.62, 0.13, math.radians(52), P(ALONG), W)
    slot(-5.2, ARM_Z, 0.55, 0.12, 0, P(ALONG), W)
    slot(-3.4, ARM_Z, 0.5, 0.1, 0, P(ALONG), W)
    # (The cables: off the clock's mast and the camera, along the arm, down
    # the back of it to the base.)
    for y, up, sag, r in ((25.3, 0.03, 0.1, 0.045), (24.8, 0.02, 0.16, 0.035), (25.08, 0.05, 0.05, 0.03)):
        cable(
            [(2.7, y, 10.78), (0.9, y + 0.05, 10.72 + up), (-1.2, y - 0.04, 10.78 + up), (-3.4, y, 10.86 + up), (-5.6, y + 0.03, 11.0 + up), (-7.2, y, 10.72 + up), (-8.4, y - 0.02, 9.75 + up), (-9.12, y, 8.4), (-9.16 - sag, y + 0.05, 6.2), (-9.13, y, 4.2), (-9.3, y, 3.0)],
            r, "black", P(ALONG), W, k=3,
        )
    # A camera stood on it behind the glass, its lens to the court.
    box((-0.95, 24.86, 10.72), (-0.3, 25.14, 10.94), "metal", P(ALONG), W)
    box((-1.15, 24.76, 10.94), (0.0, 25.24, 11.42), "black", P(ALONG), W, bevel=0.04, segs=1)
    box((-1.4, 24.84, 11.02), (-1.15, 25.16, 11.34), "metal", P(ALONG), W)
    rod((0.0, 25, 11.18), (0.38, 25, 11.18), 0.17, "black", P(ALONG), W, n=12)
    rod((0.38, 25, 11.18), (0.42, 25, 11.18), 0.13, "screenOff", P(ALONG), W, n=12)
    # The lit box stood along the arm, its screens either side.
    a0, a1, ay0, ay1, az0, az1 = ADBOX
    for dd in (a0 + 0.7, a1 - 0.7):
        box((dd - 0.12, 24.8, ARM_Z + 0.3), (dd + 0.12, 25.2, az0 + 0.02), "metal", P(ALONG), W)
    box((a0, ay0, az0), (a1, ay1, az1), "black", P(ALONG), W, bevel=0.05, segs=2)
    bt, bb = az1 - 0.08, az0 + 0.08
    panel([(a0 + 0.08, ay1 + PROUD, bt), (a1 - 0.08, ay1 + PROUD, bt), (a0 + 0.08, ay1 + PROUD, bb)], P(ALONG), W, (0, 1, 0), flip)
    panel([(a1 - 0.08, ay0 - PROUD, bt), (a0 + 0.08, ay0 - PROUD, bt), (a1 - 0.08, ay0 - PROUD, bb)], P(ALONG), W, (0, -1, 0), flip)
    # The arm's padding where it meets the board, a sleeve cut on the slant,
    # printed both sides.
    b0, b1, bw2 = BOOM_PAD
    rings = []
    for d, h, i in ((b0, 0.4, 0.06), (b0 + 0.06, 0.46, 0.0), (1.6, 0.51, 0.0), (b1 - 0.08, 0.56, 0.0), (b1, 0.54, 0.05)):
        cut = 0.32 * max(0.0, 1 - (d - b0) / 1.2)
        rings.append([(d + cut * (z - ARM_Z) / 0.5, y, z) for y, z in rounded(25 - bw2 + i, 25 + bw2 - i, ARM_Z - h, ARM_Z + h, 0.14, 3)])
    loft(rings, "pad", P(ALONG), W)
    bh = 0.8
    bw = min(bh * 3.08, b1 - b0 - 0.8)
    bm_ = (b0 + b1) / 2 + 0.15
    for s in (1, -1):
        yy, zt = 25 + s * (bw2 + PROUD), ARM_Z + bw / 3.08 / 2
        print_on([(bm_ - s * bw / 2, yy, zt), (bm_ + s * bw / 2, yy, zt), (bm_ - s * bw / 2, yy, zt - bw / 3.08)], P(ALONG), W, (0, s, 0), flip)
    # What it holds the board by: a plate behind the glass, and braces off
    # it to the frame's corners.
    g0, g1, gy0, gy1, gz0, gz1 = GLASS
    box((3.66, 24.56, 9.84), (3.94, 25.44, 10.74), "metal", P(BOARD), W, bevel=0.03, segs=1)
    for s in (-1, 1):
        for a, b in (((0.6, 25 + s * 0.34, 10.62), (3.88, 25 + s * 2.92, 12.86)), ((2.2, 25 + s * 0.45, 10.2), (3.88, 25 + s * 2.92, 9.72))):
            rod(a, b, 0.05, "frame", P(BOARD), W, n=8, caps=False)
    # THE BOARD: the glass, its aluminum frame round it, the lights round
    # the inside of the frame, its painted border and the shooter's square -
    # on its face and, seen through it, its back.
    box((g0, gy0 + FRAME_W * 0.5, gz0 + FRAME_W * 0.5), (g1, gy1 - FRAME_W * 0.5, gz1 - FRAME_W * 0.5), "glass", P(BOARD), W)
    fd0, fd1 = g0 - 0.12, g1 + 0.035
    for lo, hi in (
        ((fd0, gy0, gz1 - FRAME_W), (fd1, gy1, gz1)),
        ((fd0, gy0, gz0), (fd1, gy1, gz0 + FRAME_W)),
        ((fd0, gy0, gz0 + FRAME_W), (fd1, gy0 + FRAME_W, gz1 - FRAME_W)),
        ((fd0, gy1 - FRAME_W, gz0 + FRAME_W), (fd1, gy1, gz1 - FRAME_W)),
    ):
        box(lo, hi, "steel", P(BOARD), W, bevel=0.015, segs=1)
    iy0, iy1, iz0, iz1 = gy0 + FRAME_W, gy1 - FRAME_W, gz0 + FRAME_W, gz1 - FRAME_W
    for d, way in ((g1 + 0.004, 1), (g0 - 0.004, -1)):
        frame_lines(d, iy0, iy1, iz0, iz1, HORN_W, "horn", P(BOARD), W, (way, 0, 0))
        frame_lines(d, iy0 + HORN_W + 0.03, iy1 - HORN_W - 0.03, iz0 + HORN_W + 0.03, iz1 - HORN_W - 0.03, BORDER, "paint", P(BOARD), W, (way, 0, 0))
        frame_lines(d, 24.0, 26.0, 9.97, 11.5, BORDER, "paint", P(BOARD), W, (way, 0, 0))
    # Its padding along its foot, round both corners and up each side.
    r, up = 0.16, 1.2
    pts = [(4 - 0.025, gy0, gz0 + up), (4 - 0.025, gy0, gz0 + r)]
    pts += [(4 - 0.025, gy0 + r - r * math.cos(math.pi / 2 * k / 4), gz0 + r - r * math.sin(math.pi / 2 * k / 4)) for k in range(1, 5)]
    pts += [(p[0], 50 - p[1], p[2]) for p in pts[::-1]]
    ends = len(pts) - 1

    def lip(i, s):
        k = 0.7 if i in (0, ends) else 1.0
        return rounded(-0.15 * k, 0.12 * k, -0.17 * k, 0.07, 0.055, 2)

    # (Drawn in a little at its ends.)
    pts.insert(1, (pts[0][0], pts[0][1], pts[0][2] - 0.05))
    pts.insert(-1, (pts[-1][0], pts[-1][1], pts[-1][2] - 0.05))
    ends = len(pts) - 1
    sweep(pts, (1, 0, 0), lip, "pad", P(BOARD), W)
    # THE RIM: the plate on the glass, the housing of its spring out from
    # it, a wing either side of that to the bar; the bar (bending down with
    # its front and ringing as the game has it - see weights); its net the
    # game's (see net.py).
    box((g1, 24.66, 9.4), (g1 + 0.05, 25.34, 10.05), "bracket", P(BOARD), W, bevel=0.02, segs=1)
    frustum((g1 + 0.05, 4.4, 24.74, 25.26, 9.62), (g1 + 0.05, 4.52, 24.78, 25.22, 9.985), "bracket", P(RIM), W, bevel=0.02, segs=2)
    for s in (-1, 1):
        an = [math.radians(180 - s * x) for x in (14, 30, 46, 58)]
        ring = [(RIM_D + RIM_R * math.cos(x), 25 + RIM_R * math.sin(x)) for x in an]
        outline = [(g1 + 0.04, 25 + s * 0.2), (g1 + 0.04, 25 + s * 0.3)] + ring[::-1]
        t = bmesh.new()
        lo = [t.verts.new((d, y, RIM_Z - 0.022)) for d, y in outline]
        hi = [t.verts.new((d, y, RIM_Z + 0.004)) for d, y in outline]
        n = len(outline)
        t.faces.new(lo)
        t.faces.new(hi[::-1])
        for i in range(n):
            t.faces.new((lo[i], lo[(i + 1) % n], hi[(i + 1) % n], hi[i]))
        add(t, "bracket", P(RIM), W)
    torus(RIM_D, 25.0, RIM_Z, RIM_R, RIM_T, "bracket", P(RIM), W, nu=44, nv=8)
    for y in (24.73, 25.27):
        for z in (9.47, 9.98):
            rod((g1 + 0.05, y, z), (g1 + 0.075, y, z), 0.032, "steel", P(BOARD), W, n=6)
    # THE SHOT CLOCK over it, on a mast up off the arm behind the glass: the
    # box with the maker's name and the little game clock on its faces, the
    # round drum on that (its faces the game's: the clocks), the rim camera
    # on top.
    box((2.66, 24.88, ARM_Z + 0.4), (2.9, 25.12, 14.3), "frame", P(BOARD), W, bevel=0.03, segs=1)
    box((2.62, 24.8, 13.75), (3.62, 25.2, 14.3), "frame", P(BOARD), W, bevel=0.03, segs=1)
    c0, c1, ch, cz0, cz1 = CBOX
    box((c0, 25 - ch, cz0), (c1, 25 + ch, cz1), "clock", P(BOARD), W, bevel=0.06, segs=2)
    for d, way in ((c1 + PROUD, 1), (c0 - PROUD, -1)):
        quad([(d, 25 - ch + 0.14, cz0 + 0.62), (d, 25 + ch - 0.14, cz0 + 0.62), (d, 25 + ch - 0.14, cz0 + 0.14), (d, 25 - ch + 0.14, cz0 + 0.14)], "screenOff", P(BOARD), W, (way, 0, 0))
    drum(CLOCK_D, 25.0, CLOCK_Z, CLOCK_R, CLOCK_T, "clock", P(BOARD), W, n=36)
    box((3.72, 24.9, CLOCK_Z + CLOCK_R - 0.05), (3.88, 25.1, CLOCK_Z + CLOCK_R + 0.12), "clock", P(BOARD), W)
    box((3.52, 24.74, CLOCK_Z + CLOCK_R + 0.12), (4.12, 25.26, CLOCK_Z + CLOCK_R + 0.5), "black", P(BOARD), W, bevel=0.04, segs=1)
    rod((4.12, 25.0, CLOCK_Z + CLOCK_R + 0.31), (4.2, 25.0, CLOCK_Z + CLOCK_R + 0.31), 0.11, "black", P(BOARD), W, n=12)


# ---- THE SCORER'S TABLE ----
# Off the real ones (the project's arena-3d/real-refs: Miami's, Chicago's,
# Washington's) on the game's own measures (see arena.ts TABLE_*, and
# scorersTable.ts for the rows behind it): the long LED face toward the
# court, a black padded rail along its top standing a little proud of it, a
# black kick plate set back at its foot; its top dark, papers and all (the
# game's picture); behind, the counter the second row works at, the step
# they sit up on. (What is on them is
# extras.py's.)
TX0 = 32.5
TX1 = COURT_W - TX0
TY, TD, TH = -5.0, 2.2, 2.7
if BARN_FIT:
    TY = TABLE_FRONT
KICK_H, RAIL_H = 0.3, 0.3
TABLE_SEATS = [42.6, 44.8, 49.2, 51.4]
FRONT_X = [x for x in ((TX0 + TX1) / 2 + (i - 6) * 2.2 for i in range(13)) if all(abs(s - x) > 0.5 for s in TABLE_SEATS)]
COUNTER_Y0, COUNTER_Y1, COUNTER_Z = -9.25, -10.05, 4.0
BACK_N, RISER_Y1, RISER_Z = 12, -11.5, 1.6
if BARN_FIT:
    shift = TY - (-5.0)
    COUNTER_Y0 += shift
    COUNTER_Y1 += shift
    RISER_Y1 += shift


def game(p):
    return Vector((p[0], -p[1], p[2]))


def quad_uv(pts, uvs, mat, facing):
    """A flat face in the game's frame, each corner's uv given (Blender's:
    v up the picture)."""
    return quad(pts, mat, 0, game, facing, uvs=uvs)


def scorers_table():
    W = game
    # THE TABLE: its body behind the face, the kick plate set back at its
    # foot, the rail along its top, its top.
    box((TX0, TY - TD + 0.05, KICK_H), (TX1, TY - 0.065, TH - 0.06), "black", 0, W)
    box((TX0 + 0.03, TY - TD + 0.1, 0.0), (TX1 - 0.03, TY - 0.09, KICK_H + 0.02), "black", 0, W)
    box((TX0 - 0.05, TY - 0.6, TH - RAIL_H), (TX1 + 0.05, TY + 0.08, TH + 0.035), "black", 0, W, bevel=0.09, segs=3)
    box((TX0, TY - TD - 0.08, TH - 0.08), (TX1, TY - 0.55, TH - PROUD), "black", 0, W)
    # (Its top: the game's picture of it, papers and all - its far edge at
    # y TY - TD, its near TY, as arena.ts TABLE_TOP has it.)
    top = lambda x, y: ((x - TX0) / (TX1 - TX0), 1 - (y - (TY - TD)) / TD)
    corners = [(TX0, TY - TD - 0.08, TH), (TX1, TY - TD - 0.08, TH), (TX1, TY - 0.56, TH), (TX0, TY - 0.56, TH)]
    quad_uv(corners, [top(c[0], c[1]) for c in corners], "print", (0, 0, 1))
    # (Its face: the game's picture of the board, as arena.ts TABLE_FRONT
    # has it from TH down to the floor.)
    fz0, fz1 = KICK_H + 0.01, TH - RAIL_H
    corners = [(TX0 + 0.02, TY - 0.025, fz1), (TX1 - 0.02, TY - 0.025, fz1), (TX1 - 0.02, TY - 0.025, fz0), (TX0 + 0.02, TY - 0.025, fz0)]
    quad_uv(corners, [((c[0] - TX0) / (TX1 - TX0), c[2] / TH) for c in corners], "screen", (0, 1, 0))
    # BEHIND IT: the counter, its top (what it is, the game says: "pad").
    box((TX0, COUNTER_Y1, 0.0), (TX1, COUNTER_Y0, COUNTER_Z - 0.07), "black", 0, W)
    box((TX0 - 0.06, COUNTER_Y1 - 0.06, COUNTER_Z - 0.07), (TX1 + 0.06, COUNTER_Y0 + 0.1, COUNTER_Z), "pad", 0, W, bevel=0.025, segs=2)
    # The step the second row sits on.
    box((TX0, RISER_Y1, 0.0), (TX1, COUNTER_Y1, RISER_Z), "black", 0, W)


# ---- THE BENCHES: each team's row of chairs ----
# Off the real ones (arena-3d/real-refs: the Thunder's and the Knicks'):
# the courtside folding chair, the home team's logo on its back. (The towels
# over the backs of some are extras.py's.) One a seat, where the game sits
# each man (geometry.ts seatSpot): along the far sideline from a few seats
# short of the table out past the baseline, facing the court.
BENCH_SEATS, SEAT_GAP, BENCH_END, BENCH_Y = 15, 2.0, 26.4, -8.6
if BARN_FIT:
    BENCH_Y = BENCH_LINE
BENCH_LEN = BENCH_SEATS * SEAT_GAP + 0.6
SEAT_Z = 1.45


def bench_start(t):
    return BENCH_END - BENCH_LEN if t == 0 else COURT_W - BENCH_END


def facing(at, f):
    """A thing's own frame (across it, out its front, up) -> Blender's."""
    rx, ry = f[1], -f[0]
    return lambda p: game((at[0] + p[0] * rx + p[1] * f[0], at[1] + p[0] * ry + p[1] * f[1], at[2] + p[2]))


def many_of(make, places, *farther):
    """A thing there are many of: made at the first of its places. `farther`:
    the same thing made again in fewer faces, each for farther off than the
    one before it (see propsPieces.mjs) - at the places nearest the first,
    so its light is as good as the same."""
    global KIND_NOW
    COPIES.append(places)
    of = len(COPIES)
    x, y, _ = places[0][0]
    near = sorted(range(1, len(places)), key=lambda i: math.hypot(places[i][0][0] - x, places[i][0][1] - y))
    for i, one in enumerate((make, *farther)):
        at = 0 if i == 0 else near[i - 1]
        if i > 0:
            COPIES.append([places[at]])
            AGAIN[len(COPIES)] = (of, at)
        KIND_NOW = len(COPIES)
        one(facing(*places[at][:2]))
    KIND_NOW = 0


# THE CHAIR, off the real ones (arena-3d/real-refs: the Thunder's and the
# Knicks'), round the middle of its seat: the seat's cushion, dished, its
# front rounded over, on a steel pan; its back a pad cut like a lens, arched
# over and bowed under, round it the tube it hangs in - which runs on down
# past the seat to the front feet; the back legs crossed with that, up to
# the seat's front; a bar across the front legs, two across the back's, a
# plate in each front corner; its feet shod. `best`: the benches', in front
# of every camera; otherwise as few faces as show the same shape (the
# seats' on the floor, two hundred of them, someone in nearly every one).
# (And from as far off as a phone's picture has them, far_chair.)
CHAIR_HW, CHAIR_YF, CHAIR_YB = 0.74, 0.72, -0.66
CHAIR_B0, CHAIR_B1 = SEAT_Z + 0.74, SEAT_Z + 1.86
# (Its back's faces, how far each side of upright.)
CHAIR_BACK = (-0.98, -0.82)


def chair_back(hw, grow, n):
    """The back pad's outline (x, z), n steps over its top and half as many
    along its foot, `grow` out from it."""
    side = CHAIR_B0 + 0.34
    pts = []
    for i in range(n + 1):
        a = math.pi * i / n
        pts.append(((hw + grow) * math.cos(a), side + (CHAIR_B1 - side + grow) * math.sin(a)))
    m = n // 2
    for i in range(1, m):
        a = math.pi + math.pi * i / m
        pts.append(((hw + grow) * math.cos(a), side + (side - CHAIR_B0 + grow) * math.sin(a)))
    return pts


CHAIR_LEAN = -0.13


def chair_logo(front, rear, W):
    """The logo, on its back's face and behind it."""
    zc, h, w = CHAIR_B0 + 0.62, 0.23, 0.31
    for y, way in ((front, 1), (rear, -1)):
        quad([(sx * w, y + CHAIR_LEAN * (z - CHAIR_B0), z) for sx, z in ((-way, zc + h), (way, zc + h), (way, zc - h), (-way, zc - h))], "crest", 0, W, (0, way, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)])


def far_chair(cushion):
    """The chair in as few faces as show it a foot of it to twenty pixels: its
    cushion a block, its back a lens (its edge one line, fuller to its middle
    on both sides), its bars flat, turned halfway between the way it faces
    and its side."""

    def make(W):
        z1 = SEAT_Z
        hw, yb, yf = CHAIR_HW, CHAIR_YB, CHAIR_YF
        block = [(-hw, yb), (hw, yb), (hw, yf - 0.16), (hw - 0.16, yf), (0.16 - hw, yf), (-hw, yf - 0.16)]
        loft([[(x, y, z) for x, y in block] for z in (z1 - 0.28, z1 - 0.02)], cushion, 0, W, cap0=False)
        lean = lambda z: CHAIR_LEAN * (z - CHAIR_B0)
        d0, d1 = CHAIR_BACK
        mid = (d0 + d1) / 2
        edge = [(x, mid + lean(z), z) for x, z in chair_back(hw - 0.05, 0.0, 6)]
        zc = CHAIR_B0 + 0.58
        t = bmesh.new()
        ring = [t.verts.new(p) for p in edge]
        for y in (d0 - 0.03, d1 + 0.03):
            c = t.verts.new((0, y + lean(zc), zc))
            for a, b in zip(ring, ring[1:] + ring[:1]):
                t.faces.new((a, b, c))
        add(t, cushion, 0, W)
        chair_logo(d1 + 0.05, d0 - 0.05, W)
        x = hw + 0.03
        hip = (x, -0.52, z1 - 0.05)
        shoulder = CHAIR_B0 + 0.34
        for s_ in (-1, 1):
            across = Vector((s_, 1.0, 0.0)).normalized() * 0.042
            for a, b in (((x, yf + 0.1, 0.0), hip), (hip, (hw - 0.02, mid + lean(shoulder) + 0.05, shoulder)), ((x - 0.07, yb - 0.3, 0.0), (x - 0.07, yf - 0.2, z1 - 0.26))):
                a, b = (Vector((s_ * q[0], q[1], q[2])) for q in (a, b))
                quad([a - across, a + across, b + across, b - across], "frame", 0, W, (s_, -1, 0))
        front = lambda z: yf + 0.1 + (hip[1] - yf - 0.1) * z / hip[2]
        quad([(-x, front(0.92), 0.92), (x, front(0.92), 0.92), (x, front(0.8), 0.8), (-x, front(0.8), 0.8)], "frame", 0, W, (0, 1, 0))

    return make


def chair(best, cushion):

    def make(W):
        P = 0
        z1 = SEAT_Z
        # THE CUSHION: rings up its side and in over its top, its middle
        # let down, its front rounded over.
        k = 3 if best else 2
        ring = lambda grow, r: [(x, y) for x, y in rounded(CHAIR_YB - grow, CHAIR_YF + grow, -CHAIR_HW - grow, CHAIR_HW + grow, r, k)]
        at = lambda pts, z: [(x, y, z(x, y)) for y, x in pts]
        dish = lambda x, y: z1 - 0.055 + 0.05 * (x / CHAIR_HW) ** 2 - (0.05 if y > 0.55 else 0.0)
        low = lambda x, y: z1 - 0.21
        if best:
            rings = [at(ring(-0.02, 0.14), low), at(ring(0.0, 0.15), lambda x, y: z1 - 0.17), at(ring(0.0, 0.15), lambda x, y: z1 - (0.1 if y > 0.55 else 0.06)), at(ring(-0.045, 0.14), lambda x, y: z1 - (0.045 if y > 0.55 else 0.012)), at(ring(-0.13, 0.12), lambda x, y: z1 - (0.012 if y > 0.45 else 0.0) - 0.03 * (1 - min(1, abs(x) / 0.6))), at(ring(-0.36, 0.12), dish)]
        else:
            rings = [at(ring(-0.01, 0.12), lambda x, y: z1 - 0.28), at(ring(0.0, 0.12), lambda x, y: z1 - 0.05), at(ring(-0.07, 0.1), lambda x, y: z1 - 0.005)]
        loft(rings, cushion, P, W, cap0=False, cap1=True)
        # (Its pan.)
        if best:
            rs = [at(ring(-0.05, 0.12), lambda x, y: z1 - 0.29), at(ring(-0.02, 0.12), lambda x, y: z1 - 0.21)]
            loft(rs, "frame", P, W, cap0=True, cap1=False)
        # THE BACK, leant back from its foot to its top.
        lean = lambda z: CHAIR_LEAN * (z - CHAIR_B0)
        d0, d1 = CHAIR_BACK
        bow = lambda x: 0.05 * (x / CHAIR_HW) ** 2
        lay = lambda grow, d, n: [(x, d + lean(z) + bow(x), z) for x, z in chair_back(CHAIR_HW - 0.05, grow, n)]
        if best:
            n = 12
            loft([lay(-0.06, d0, n), lay(0.0, d0 + 0.05, n), lay(0.0, d1 - 0.05, n), lay(-0.05, d1 - 0.008, n), lay(-0.24, d1 + 0.015, n)], cushion, P, W)
        else:
            n = 6
            loft([lay(0.0, d0 + 0.02, n), lay(0.0, d1 - 0.03, n), lay(-0.05, d1, n)], cushion, P, W)
        chair_logo(d1 + (0.035 if best else PROUD), d0 - (0.02 if best else 0.01), W)
        # THE FRAME: the tube from each front foot up past the seat and over
        # the back; the back legs, up to the seat's front.
        sides = 5 if best else 3
        x = CHAIR_HW + 0.03
        mid = (d0 + d1) / 2
        hip = (x, -0.52, z1 - 0.05)
        shoulder = CHAIR_B0 + 0.34
        for s_ in (-1, 1):
            rod((s_ * x, CHAIR_YF + 0.1, 0.0), (s_ * hip[0], hip[1], hip[2]), 0.034, "frame", P, W, n=sides, caps=False)
            rod((s_ * hip[0], hip[1], hip[2]), (s_ * (CHAIR_HW - 0.02), mid + lean(shoulder) + 0.05, shoulder), 0.034, "frame", P, W, n=sides, caps=False)
            rod((s_ * (x - 0.07), CHAIR_YB - 0.3, 0.0), (s_ * (x - 0.07), CHAIR_YF - 0.2, z1 - 0.26), 0.03, "frame", P, W, n=sides, caps=False)
        # (The front legs' bar.)
        front = lambda z: CHAIR_YF + 0.1 + (hip[1] - CHAIR_YF - 0.1) * z / hip[2]
        if best:
            box((-x, front(0.86) - 0.02, 0.8), (x, front(0.86) + 0.02, 0.92), "frame", P, W)
        else:
            quad([(-x, front(0.92), 0.92), (x, front(0.92), 0.92), (x, front(0.8), 0.8), (-x, front(0.8), 0.8)], "frame", P, W, (0, 1, 0))
        if best:
            arch = [(px, mid + lean(pz) + bow(px), pz) for px, pz in chair_back(CHAIR_HW - 0.05, 0.022, 12)[:13]]
            cable(arch, 0.034, "frame", P, W, n=4, k=1)
            rear = lambda z: CHAIR_YB - 0.3 + (CHAIR_YF - 0.2 - CHAIR_YB + 0.3) * z / (z1 - 0.26)
            for z in (0.4, 0.68):
                rod((-x + 0.07, rear(z), z), (x - 0.07, rear(z), z), 0.028, "frame", P, W, n=4, caps=False)
            for s_ in (-1, 1):
                # (The plates in the front corners; the feet's shoes.)
                pts = [(s_ * (x - 0.01), front(0.8) + 0.005, 0.8), (s_ * (x - 0.3), front(0.8) + 0.005, 0.8), (s_ * (x - 0.01), front(0.24) + 0.005, 0.24)]
                quad(pts, "frame", P, W, (0, 1, 0))
                box((s_ * x - 0.05, CHAIR_YF + 0.03, 0.0), (s_ * x + 0.05, CHAIR_YF + 0.16, 0.1), "black", P, W)
                box((s_ * (x - 0.07) - 0.045, CHAIR_YB - 0.36, 0.0), (s_ * (x - 0.07) + 0.045, CHAIR_YB - 0.25, 0.1), "black", P, W)

    return make


def benches():
    # (Their middles: the seats' - from 0.3 ft to 1.7 in from the bench's
    # line.)
    at = [(bench_start(t) + 0.78 + i * SEAT_GAP, t) for t in (0, 1) for i in range(BENCH_SEATS)]
    mid = at[BENCH_SEATS // 2]
    at.remove(mid)
    many_of(chair(True, "black"), [((x, BENCH_Y + 1.0, 0.0), (0.0, 1.0), t + 1, MAT["black"]) for x, t in [mid, *at]], chair(False, "black"), far_chair("black"))


# ---- THE SEATS ON THE FLOOR (as arena.ts courtsideSeats has them): rows of
# the same padded folding chairs behind each baseline, the back row up a
# step, and two rows in each far corner between the bench and the table;
# behind each bench, up a step, its second row (the assistants', the
# trainers' - their chairs the team's color), two of its places left for
# its drinks (extras.py's, as the towels by the table are). Each chair
# round the spot the game has someone sitting (its seat's middle), facing
# the court; the person in it the game's to draw. Lighter than the bench's
# (fewer sides to its bars, its back's curve), there being a hundred of
# them.
COURT_H = 50.0
CS_FRONT, CS_ROW, CS_STEP = 8.0, 2.6, 1.1
if BARN_FIT:
    CS_FRONT = END + LEG_REACH
CS_Y0, CS_Y1 = -3.0, COURT_H + 3.0
CS_AISLES = (8.5, COURT_H - 8.5)
STANCHION_BACK, STANCHION_HALF = 11.6, 2.7
CS_CHAIR = 2.05
TABLE_X0, TABLE_X1 = TX0, TX1
CS_BESIDE_Y = BENCH_Y + 0.6
CS_BESIDE_W = TABLE_X0 - BENCH_END - 1.6
STAFF_N, STAFF_Y, STAFF_Z = 12, BENCH_Y - 2.0, 0.6
COOLER_AT = (7, 8)
# All along the near sideline: the front row's middles this far off the
# floor, from past one baseline to past the other, the aisles through them.
CS_NEAR_Y = COURT_H + 6.0
if BARN_FIT:
    CS_NEAR_Y = COURT_H + SIDE + LEG_REACH
CS_NEAR_X0, CS_NEAR_X1 = -2.0, COURT_W + 2.0
CS_NEAR_AISLES = (19.0, COURT_W / 2, COURT_W - 19.0)


def courtside_seats():
    """Each seat: its middle (x, y, z of the floor under it), the way it
    faces (to the court), whose (None, or a team's staff), as arena.ts has
    them; and the steps, each a box (x0, x1, y0, y1, z)."""
    seats, steps = [], []
    for side in (0, 1):
        s = -1 if side == 0 else 1
        line = 0.0 if side == 0 else COURT_W
        for r in range(2):
            x = line + s * (CS_FRONT + r * CS_ROW)
            if r > 0:
                a = line + s * (CS_FRONT + (r - 0.5) * CS_ROW)
                b = line + s * (CS_FRONT + (r + 0.5) * CS_ROW)
                steps.append((min(a, b), max(a, b), CS_Y0, CS_Y1, r * CS_STEP))
            y = CS_Y0 + CS_CHAIR / 2 + (r % 2) * 0.5
            while y < CS_Y1:
                if not (any(abs(y - a) < 1.4 for a in CS_AISLES) or (abs(x - line) < STANCHION_BACK and abs(y - 25) < STANCHION_HALF + CS_CHAIR / 2)):
                    seats.append(((x, y, r * CS_STEP), (-s, 0.0), None))
                y += CS_CHAIR
        x0 = BENCH_END + 0.8 if side == 0 else TABLE_X1 + 0.8
        for r in range(2):
            y = CS_BESIDE_Y - r * CS_ROW
            if r > 0:
                steps.append((x0, x0 + CS_BESIDE_W, y - CS_ROW / 2, y + CS_ROW / 2, r * CS_STEP))
            n = math.floor(CS_BESIDE_W / CS_CHAIR)
            x = x0 + (CS_BESIDE_W - n * CS_CHAIR) / 2 + CS_CHAIR / 2
            while x < x0 + CS_BESIDE_W:
                seats.append(((x, y, r * CS_STEP), (0.0, 1.0), None))
                x += CS_CHAIR
    for t in (0, 1):
        x0, x1 = bench_start(t) + 1.5, bench_start(t) + BENCH_LEN - 1.5
        # Clip the unused ends of the staff platform to clear the mitres.
        inset = 1.5 - CHAIR_HW if BARN_FIT else 0
        steps.append((bench_start(t) + inset, bench_start(t) + BENCH_LEN - inset, STAFF_Y - 1.1, STAFF_Y + 1.1, STAFF_Z))
        for k in range(STAFF_N):
            if (k if t == 0 else STAFF_N - 1 - k) in COOLER_AT:
                continue
            seats.append(((x0 + (x1 - x0) * k / (STAFF_N - 1), STAFF_Y, STAFF_Z), (0.0, 1.0), t))
    for r in range(2):
        y = CS_NEAR_Y + r * CS_ROW
        if r > 0:
            steps.append((CS_NEAR_X0, CS_NEAR_X1, y - CS_ROW / 2, y + CS_ROW / 2, r * CS_STEP))
        x = CS_NEAR_X0 + CS_CHAIR / 2 + (r % 2) * 0.5
        while x < CS_NEAR_X1:
            if not any(abs(x - a) < 1.4 for a in CS_NEAR_AISLES):
                seats.append(((x, y, r * CS_STEP), (0.0, -1.0), None))
            x += CS_CHAIR
    return seats, steps


def step_box(x0, x1, y0, y1, z, cut=None):
    """A step the back row is up on: a box on the floor, its top carpeted
    black, a lip of steel along its front edge (`cut`: a stretch of y it
    leaves out - the basket's base)."""
    spans = [(y0, y1)] if cut is None else [(y0, cut[0]), (cut[1], y1)]
    for a, b in spans:
        box((x0, a, 0.0), (x1, b, z), "black", 0, game, bevel=0.03, segs=1)


# THE PHOTOGRAPHERS' BOXES (as arena.ts has them) on the floor behind each
# baseline, either side of the basket: a strip of tape along the front of
# each, one down each side back to the courtside seats - its color the
# game's (dark, or on a dark floor light).
PHOTO_BOXES = ((2.6, 14.4), (COURT_H - 14.4, COURT_H - 2.6))
BOX_FRONT, BOX_BACK, BOX_LINE = 1.2, 6.8, 2 / 12
TAPE_T = 0.012


def photo_boxes():
    for side in (0, 1):
        at = (lambda d: -d) if side == 0 else (lambda d: COURT_W + d)
        for y0, y1 in PHOTO_BOXES:
            strips = [(BOX_FRONT, BOX_FRONT + BOX_LINE, y0, y1)] + [(BOX_FRONT, BOX_BACK, y, y + BOX_LINE) for y in (y0, y1 - BOX_LINE)]
            for d0, d1, ya, yb in strips:
                xa, xb = sorted((at(d0), at(d1)))
                box((xa, ya, 0.0), (xb, yb, TAPE_T), "tape", 0, game)


def courtside():
    if not BARN_FIT:  # photographer tape stays on the raised wood
        photo_boxes()
    if BARN_FIT:
        # Continue the bearing surface under the shared basket's kick strip
        # through the gap in each riser. Model constraint only, not a survey
        # of the Barn's supports. Keep the basket and rim at court height.
        back, _, half, _ = BASE_FOOT
        assert -back == STANCHION_BACK and half == STANCHION_HALF
        for line, sign in ((0, -1), (COURT_W, 1)):
            inner = line + sign * END
            outer = line - sign * back
            box((min(inner, outer), 25 - half, 0),
                (max(inner, outer), 25 + half, DROP), "black", 0, game)
    seats, steps = courtside_seats()
    for x0, x1, y0, y1, z in steps:
        # (Behind a basket, its base comes back through where the step is.)
        end = y1 - y0 > COURT_H
        step_box(x0, x1, y0, y1, z, (25 - STANCHION_HALF - 0.1, 25 + STANCHION_HALF + 0.1) if end else None)
    # (The one kept: one of the front row's, in the middle of its row.)
    mid = seats.index(min((c for c in seats if c[0][1] > COURT_H), key=lambda c: abs(c[0][0] - 33) + c[0][1]))
    many_of(chair(False, "any"), [(at, f, 0 if staff is None else staff + 1, MAT["pad" if staff is None else "trim"]) for at, f, staff in [seats[mid], *seats[:mid], *seats[mid + 1 :]]], far_chair("any"))


if SET == "courtside":
    courtside()
elif SET == "sideline":
    scorers_table()
    benches()
else:
    basket()

bm.normal_update()
drop_unseen(bm, COPIES)
me = bpy.data.meshes.new("props")
bm.to_mesh(me)
bm.free()
props = bpy.data.objects.new("props", me)
scene.collection.objects.link(props)
print("props", len(me.vertices), "verts", sum(len(p.vertices) - 2 for p in me.polygons), "tris")

TEAM = {"pad": os.environ.get("PAD", "#1d428a"), "print": os.environ.get("PAD", "#1d428a"), "trim": os.environ.get("PAD", "#1d428a")}
for name, alb, rough in MATS:
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    b = nt.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(TEAM.get(name, alb))
    b.inputs["Roughness"].default_value = rough
    if name == "glass":
        # (Light through it: it casts no shadow on the mount behind it.)
        b.inputs["Transmission Weight"].default_value = 1.0
        b.inputs["Alpha"].default_value = 0.15
    me.materials.append(m)


# ---- The other sets, as the game has them (CASTERS): read out of their own
# files, there to shade this one and be lit round it ----
def caster(path):
    P, mats = read_props(path)
    P = P.reshape(-1, 3) * [1, -1, 1]
    cm = bpy.data.meshes.new(os.path.basename(path))
    cm.from_pydata([tuple(p) for p in P], [], [(i, i + 1, i + 2) for i in range(0, len(P), 3)])
    for m in me.materials:
        cm.materials.append(m)
    cm.polygons.foreach_set("material_index", mats.astype(np.int32))
    ob = bpy.data.objects.new(os.path.basename(path), cm)
    scene.collection.objects.link(ob)
    print("caster", path, len(P) // 3, "tris")
    return ob


for c in CASTERS:
    caster(c)


# ---- Who is in the seats on the floor: somebody in nearly every one of them,
# drawn by the game - here only for the shade they are in under him (his seat
# lit as an empty one, it was the brightest thing in the row) ----
def sitters():
    t = bmesh.new()
    # (His trunk, his thighs, his shins: each its middle, how far out it goes.)
    for at, out in (((0, -0.38, SEAT_Z + 1.2), (0.62, 0.4, 1.15)), ((-0.33, 0.45, SEAT_Z + 0.32), (0.3, 0.95, 0.27)), ((0.33, 0.45, SEAT_Z + 0.32), (0.3, 0.95, 0.27)), ((-0.33, 1.2, 0.85), (0.22, 0.24, 0.9)), ((0.33, 1.2, 0.85), (0.22, 0.24, 0.9))):
        made = bmesh.ops.create_uvsphere(t, u_segments=12, v_segments=8, radius=1.0)["verts"]
        for v in made:
            v.co = Vector((v.co.x * out[0] + at[0], v.co.y * out[1] + at[1], v.co.z * out[2] + at[2]))
    him = bpy.data.meshes.new("sitter")
    t.to_mesh(him)
    t.free()
    him.materials.append(hexmat("sitterMat", "#4a4a50"))
    for i, (at, f, *_) in enumerate(COPIES[0]):
        W = facing(at, f)
        m = him.copy()
        for v in m.vertices:
            v.co = W(tuple(v.co))
        scene.collection.objects.link(bpy.data.objects.new(f"sitter{i}", m))


# ---- What lights it: the bowl's court lights (as bowl.py has them), and
# round it the building - the floor, the stands dark round it, the LED
# boards along their front glowing ----
def hexmat(name, color, emit=None, strength=0.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(color)
    b.inputs["Roughness"].default_value = 0.8
    if emit:
        b.inputs["Emission Color"].default_value = hexrgb(emit)
        b.inputs["Emission Strength"].default_value = strength
    return m


def slab(name, pts_list, mat):
    m = bpy.data.meshes.new(name)
    vs, fs = [], []
    for pts in pts_list:
        i = len(vs)
        vs += [(x, -y, z) for x, y, z in pts]
        fs.append(list(range(i, i + len(pts))))
    m.from_pydata(vs, [], fs)
    m.materials.append(mat)
    o = bpy.data.objects.new(name, m)
    scene.collection.objects.link(o)
    return o


if SET == "courtside":
    sitters()

X0, X1, Y0, Y1 = -13.0, COURT_W + 13.0, -12.0, 62.0
if BARN_FIT:
    X0, X1, Y0, Y1 = ROOM_BOUNDS
ROOM = []
ROOM.append(slab("floor", [[(-60, -60, 0), (160, -60, 0), (160, 110, 0), (-60, 110, 0)]], hexmat("floorMat", "#9a7452")))
wall = hexmat("standsMat", "#16171b")
led = hexmat("ledMat", "#101014", "#c8d0ff", 0.9)
for (xa, ya), (xb, yb) in (((X0, Y0), (X1, Y0)), ((X1, Y0), (X1, Y1)), ((X1, Y1), (X0, Y1)), ((X0, Y1), (X0, Y0))):
    ROOM.append(slab("led", [[(xa, ya, 0), (xb, yb, 0), (xb, yb, 3.6), (xa, ya, 3.6)]], led))
    # (The stands raked back from the top of the boards.)
    dx, dy = xb - xa, yb - ya
    ln = math.hypot(dx, dy)
    ox, oy = dy / ln * 60, -dx / ln * 60
    ROOM.append(slab("stands", [[(xa, ya, 3.6), (xb, yb, 3.6), (xb + ox, yb + oy, 50), (xa + ox, ya + oy, 50)]], wall))
ROOM.append(slab("roof", [[(-80, -80, 130), (180, -80, 130), (180, 130, 130), (-80, 130, 130)]], wall))


def add_spot(name, at, aim, power, size_deg, blend, color=(1, 0.97, 0.93), radius=0.6):
    ld = bpy.data.lights.new(name, "SPOT")
    ld.energy = power
    ld.spot_size = math.radians(size_deg)
    ld.spot_blend = blend
    ld.color = color
    ld.shadow_soft_size = radius
    ob = bpy.data.objects.new(name, ld)
    loc = Vector((at[0], -at[1], at[2]))
    ob.location = loc
    d = Vector((aim[0], -aim[1], aim[2])) - loc
    ob.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(ob)


def add_area(name, at, size, power, color=(1, 0.95, 0.88)):
    ld = bpy.data.lights.new(name, "AREA")
    ld.energy = power
    ld.shape = "RECTANGLE"
    ld.size, ld.size_y = size
    ld.color = color
    ob = bpy.data.objects.new(name, ld)
    ob.location = Vector((at[0], -at[1], at[2]))
    scene.collection.objects.link(ob)


CZ = 98.0
CW_X0, CW_X1, CW_Y0, CW_Y1 = -22.0, COURT_W + 22.0, -26.0, 76.0
LIGHTS = []
for (xa, ya), (xb, yb) in (((CW_X0, CW_Y0), (CW_X1, CW_Y0)), ((CW_X1, CW_Y0), (CW_X1, CW_Y1)), ((CW_X1, CW_Y1), (CW_X0, CW_Y1)), ((CW_X0, CW_Y1), (CW_X0, CW_Y0))):
    n = int(math.hypot(xb - xa, yb - ya) / 9)
    for k in range(n):
        t = (k + 0.5) / n
        LIGHTS.append((xa + (xb - xa) * t, ya + (yb - ya) * t, CZ - 1.2))
COURT_POWER = float(os.environ.get("COURT_POWER", "90000"))
for i, (x, y, z) in enumerate(LIGHTS):
    ax = min(COURT_W - 6, max(6, x)) * 0.6 + COURT_W / 2 * 0.4
    ay = min(44, max(6, y)) * 0.6 + 25 * 0.4
    add_spot(f"court{i}", (x, y, z), (ax, ay, 0), COURT_POWER, 62, 0.55)
HOUSE = float(os.environ.get("HOUSE_POWER", "0.3"))
for cx, cy, sx, sy in (
    ((X0 + X1) / 2, Y0 - 32, X1 - X0 + 40, 40),
    ((X0 + X1) / 2, Y1 + 32, X1 - X0 + 40, 40),
    (X0 - 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
    (X1 + 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
):
    add_area("house", (cx, cy, CZ + 10), (sx, sy), 260000 * HOUSE)
world = bpy.data.worlds.new("world")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.004, 0.004, 0.005, 1)
scene.world = world

scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
scene.cycles.max_bounces = 4
scene.view_settings.view_transform = "AgX"
try:
    scene.view_settings.look = "AgX - Medium High Contrast"
except Exception:
    pass
scene.view_settings.exposure = float(os.environ.get("EXPOSURE", "-0.3"))


# THE PICTURES (PREVIEW), to put by the 2K shots: game frame, at -> looking at.
CAMS = {
    # Out on the court by the free throw line, up at the basket.
    "court": ((24, 38, 9), (4, 25, 9), 50),
    # Along the baseline from the near corner.
    "side": ((2, 58, 7), (-3, 25, 7), 40),
    # From behind, up the lane (a dunk's replay).
    "behind": ((-20, 36, 13), (-2, 25, 9), 50),
    # The main camera's way, high over the near side.
    "main": ((10, 120, 62), (10, 25, 0), 30),
    # The rim, up close; the foot of it from under the basket.
    "rim": ((13, 32, 11.5), (4.8, 25, 10.3), 35),
    "foot": ((12, 31, 5), (-7, 25, 4.5), 45),
    # The scorer's table from out on the court, and the main camera's way.
    "table": ((47, 22, 6), (47, -7, 3), 55),
    "tableMain": ((47, 120, 62), (47, -6, 2), 22),
    # A bench from out on the floor.
    "bench": ((20, 4, 4.5), (10, -8, 2), 50),
    "chair": ((16.5, -3.2, 3.2), (13.2, -7.9, 1.8), 50),
    "chairBack": ((15.5, -14.5, 5.0), (12.6, -8, 2.0), 50),
    "seat": ((36, 50.8, 3.6), (32.5, 56, 1.8), 50),
    # The seats behind the left basket from out on the floor; the corner
    # between a bench and the table, the staff row and its coolers.
    "end": ((18, 40, 8), (-10, 20, 2), 55),
    "corner": ((34, 4, 5), (24, -10, 2), 55),
}


def camera(name):
    (ax, ay, az), (lx, ly, lz), fov = CAMS[name]
    c = bpy.data.cameras.new(name)
    c.angle = math.radians(fov)
    c.clip_start = 0.1
    c.clip_end = 1000
    o = bpy.data.objects.new(name, c)
    o.location = Vector((ax, -ay, az))
    d = Vector((lx, -ly, lz)) - o.location
    o.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(o)
    return o


if PREVIEW:
    the_rest(me, COPIES, AGAIN)
    scene.cycles.samples = int(os.environ.get("SAMPLES", "48"))
    scene.cycles.use_denoising = True
    scene.render.resolution_x = int(os.environ.get("RES_X", "960"))
    scene.render.resolution_y = int(os.environ.get("RES_Y", "540"))
    for name in PREVIEW:
        scene.camera = camera(name)
        scene.render.filepath = os.path.join(OUT, f"props-{name}.png")
        bpy.ops.render.render(write_still=True)
        print("rendered", name)


# THE GAME'S (EXPORT): the light baked into a picture - the light alone, no
# colors - and the props with where each point of them is in it: propbake.py,
# the file propfile.py.


def weights(part, x):
    """Which basket a point is of, how much it goes with that basket's shake,
    and how much down with its rim (0-255 each)."""
    if part <= 0:
        return 0, 0, 0
    side, kind = (part - 1) // 16, (part - 1) % 16
    d = x if side == 0 else COURT_W - x
    if kind == STILL:
        w, bend = 0.0, 0.0
    elif kind == ALONG:
        w, bend = max(0.0, min(1.0, (d + 6.3) / 10)), 0.0
    elif kind == BOARD:
        w, bend = 1.0, 0.0
    else:
        w, bend = 0.5, 1.0
    return side + 1, round(255 * w), round(255 * bend)


# ---- THE FLOOR'S LIGHT (FLOOR_LIGHT=<path>.webp): the light on the floor
# round the court and on it, out to the foot of the stands (arena.ts
# FLOOR_EDGE) - the court lights' pools, the shade the stanchions, the
# table, the benches and the seats on the floor (all the sets, as CASTERS)
# throw on it and the dark in under them - baked by Cycles, laid over the
# court's own picture by the game (gpu/scene.ts), the court as bright as
# it is drawn where most of it is lit.
FLOOR_LIGHT = os.environ.get("FLOOR_LIGHT")
FLOOR_PX = float(os.environ.get("FLOOR_PX", "8"))
FE = (-13.0, -12.0, COURT_W + 13.0, 62.0)


def bake_floor(path):
    x0, y0, x1, y1 = FE
    W, H = round((x1 - x0) * FLOOR_PX), round((y1 - y0) * FLOOR_PX)
    fm = bpy.data.meshes.new("floorLight")
    # (Its picture's top row the far side's, y0; facing up.)
    fm.from_pydata([(x0, -y1, 0.0), (x1, -y1, 0.0), (x1, -y0, 0.0), (x0, -y0, 0.0)], [], [(0, 1, 2, 3)])
    uv = fm.uv_layers.new(name="uv")
    for loop, (u, v) in zip(fm.loops, ((0, 0), (1, 0), (1, 1), (0, 1))):
        uv.data[loop.index].uv = (u, v)
    fm.materials.append(bpy.data.materials["floorMat"])
    fl = bpy.data.objects.new("floorLight", fm)
    scene.collection.objects.link(fl)
    # (In place of the room's floor; the boards' glow on it left to the
    # game, which shows what is on them.)
    for o in scene.objects:
        if o.name.startswith("floor") and o is not fl:
            o.hide_render = True
    led.node_tree.nodes["Principled BSDF"].inputs["Emission Strength"].default_value = 0.0
    img = bpy.data.images.new("floorLight", W, H, alpha=False, float_buffer=True)
    m = fm.materials[0]
    n = m.node_tree.nodes.new("ShaderNodeTexImage")
    n.image = img
    m.node_tree.nodes.active = n
    scene.cycles.samples = SAMPLES
    t0 = time.time()
    for o in scene.objects:
        o.select_set(o is fl)
    with bpy.context.temp_override(selected_objects=[fl], selected_editable_objects=[fl], active_object=fl, object=fl):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="IMAGE_TEXTURES", margin=0)
    print("baked floor", W, "x", H, round(time.time() - t0, 1), "s")
    a = np.zeros(W * H * 4, dtype=np.float32)
    img.pixels.foreach_get(a)
    rgb = a.reshape(H, W, 4)[::-1, :, :3]
    lum = rgb @ np.array([0.2126, 0.7152, 0.0722], dtype=np.float32)
    # (The bake's grain: a little blur, 3 x 3 twice.)
    for _ in range(2):
        p_ = np.pad(lum, 1, mode="edge")
        lum = sum(p_[1 + dy : 1 + dy + H, 1 + dx : 1 + dx + W] for dy in (-1, 0, 1) for dx in (-1, 0, 1)) / 9
    # The court as bright as it is drawn where most of it is lit.
    cx0, cx1 = round((0 - x0) * FLOOR_PX), round((COURT_W - x0) * FLOOR_PX)
    cy0, cy1 = round((0 - y0) * FLOOR_PX), round((50 - y0) * FLOOR_PX)
    ref = float(np.percentile(lum[cy0:cy1, cx0:cx1], 70))
    out = np.clip(lum / ref, 0, 1)
    print("floor light: court min", round(float(out[cy0:cy1, cx0:cx1].min()), 3), "mean", round(float(out[cy0:cy1, cx0:cx1].mean()), 3), "all min", round(float(out.min()), 3), "mean", round(float(out.mean()), 3))
    png_path = path[: -len(".webp")] + ".png"
    # (As the game's pictures are, gamma and all: the court's picture is
    # multiplied by it as it is drawn.)
    g8 = (out ** (1 / 2.2) * 255).round().astype(np.uint8)
    png(png_path, np.repeat(g8[..., None], 3, axis=2))
    # (Shipped as a WebP: Blender's own saver, the light as it is.)
    pic = bpy.data.images.load(png_path)
    pic.colorspace_settings.name = "Non-Color"
    st = scene.render.image_settings
    st.file_format, st.color_mode, st.quality = "WEBP", "RGB", 90
    vs = scene.view_settings
    vs.view_transform, vs.look, vs.exposure, vs.gamma = "Standard", "None", 0.0, 1.0
    pic.save_render(path, scene=scene)
    print("wrote", path, os.path.getsize(path), "and", png_path, os.path.getsize(png_path))


if FLOOR_LIGHT:
    bake_floor(FLOOR_LIGHT)
elif EXPORT:
    export_props(props, EXPORT, LM, SAMPLES, weights, {MAT[n] for n in SEE_THROUGH}, PAIR if SET == "baskets" else 0, COPIES, AGAIN)
