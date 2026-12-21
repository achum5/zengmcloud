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
# rail and a kick plate, its top; the counter behind it (its top the home
# team's), the step the second row sits up on, the curtain hung behind
# them all. (What is on the table and the counter - the monitors, laptops,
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
import struct
import sys
import time
import zlib

import bmesh
import bpy
import numpy as np
from mathutils import Vector

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-props"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = [c for c in os.environ.get("PREVIEW", "").split(",") if c]
LM = int(os.environ.get("LM", "1024"))
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "128"))
SET = os.environ.get("SET", "baskets")
CASTERS = [c for c in os.environ.get("CASTERS", "").split(",") if c]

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
]
MAT = {m[0]: i for i, m in enumerate(MATS)}
# How far out a picture or a screen is laid on what it is on (feet): a hair,
# but more than a few of the file's units (see export_props POS), so the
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


def beam(a, b, wa, ha, wb, hb, mat, part, W, bevel=0.0, segs=2):
    """A box from a to b (along d), wa x ha across at a, wb x hb at b."""
    a, b = Vector(a), Vector(b)
    ax = (b - a).normalized()
    up = Vector((0, 0, 1))
    side = ax.cross(up).normalized()
    top = side.cross(ax).normalized()
    t = bmesh.new()
    vs = []
    for p, w, h in ((a, wa, ha), (b, wb, hb)):
        for sx, sz in ((-1, -1), (1, -1), (1, 1), (-1, 1)):
            vs.append(t.verts.new(p + side * (sx * w / 2) + top * (sz * h / 2)))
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
# Laid out off real NBA baskets (the project's arena-3d/real-refs: Houston's
# and the Clippers' from the side, OKC's and Orlando's from the front) on
# the court's own measures (see stanchion.py): the base, padded, its face
# toward the court leaning back, behind the baseline; the padded column up
# off the front of it to about 9 ft; behind it the bare steel post, the arm
# angled up off its top and the boom out level to the board, a brace from
# the post up under it; the lit box on the boom, the boom's padding where it
# meets the board; the board as arena.ts drawHoop has it - the glass's face
# 4 ft in from the baseline, 6 ft across, 3.5 ft up from 9.5 ft - and the
# round clock on top of it.
BASE = (-11.6, -5.0, 22.3, 27.7, 3.0)
BASE_LEAN = 0.55
COL_FOOT = (-7.95, -5.75, 23.45, 26.55, 2.95)
COL_TOP = (-7.8, -5.95, 23.6, 26.4, 9.0)
POST = (-9.0, -7.95, 24.45, 25.55)
BOOM_Z = 12.2
ELBOW = ((-8.45, 10.2), (-6.05, BOOM_Z))
BOOM_D = (-6.6, -0.1)
ADBOX = (-4.3, -0.5, 24.56, 25.44, BOOM_Z + 0.52, BOOM_Z + 1.72)
BOOM_PAD = (-0.1, 3.62, 24.38, 25.62, BOOM_Z - 0.68, BOOM_Z + 0.62)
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


def print_on(corners, part, W, facing, flip):
    """The base's own picture printed on its padding (lit as the pad is)."""
    tl, tr, bl = (Vector(c) for c in corners)
    br = tr + (bl - tl)
    u0, u1 = (1.0, 0.0) if flip else (0.0, 1.0)
    quad([tuple(tl), tuple(tr), tuple(br), tuple(bl)], "print", part, W, facing, uvs=[(u0, 1), (u1, 1), (u1, 0), (u0, 0)])


def basket(side):
    W = placer(side)
    flip = side == 1
    P = lambda kind: part_of(side, kind)
    # THE BASE: padded all round, its edges rounded, its face toward the
    # court leaning back, a black kick strip round its foot - the picture
    # printed on that face and on each side, as wide as it reads.
    d0, d1, y0, y1, h = BASE
    frustum((d0, d1, y0, y1, 0.16), (d0, d1 - BASE_LEAN, y0, y1, h), "pad", P(STILL), W, bevel=0.3, segs=4)
    box((d0 + 0.08, y0 + 0.08, 0.0), (d1 - 0.08, y1 - 0.08, 0.26), "black", P(STILL), W, bevel=0.04, segs=1)
    pz0, pz1 = 0.75, 2.25
    lean = lambda z: d1 - BASE_LEAN * (z - 0.16) / (h - 0.16) + PROUD
    w = (pz1 - pz0) * 3.08
    # (Read from the court, a face toward it runs the other way along y.)
    print_on([(lean(pz1), 25 - w / 2, pz1), (lean(pz1), 25 + w / 2, pz1), (lean(pz0), 25 - w / 2, pz0)], P(STILL), W, (1, 0, BASE_LEAN / h), not flip)
    sz0, sz1 = 0.6, 2.4
    sw = (sz1 - sz0) * 3.08
    sm = (d0 + d1 - BASE_LEAN) / 2
    print_on([(sm - sw / 2, y1 + PROUD, sz1), (sm + sw / 2, y1 + PROUD, sz1), (sm - sw / 2, y1 + PROUD, sz0)], P(STILL), W, (0, 1, 0), flip)
    print_on([(sm + sw / 2, y0 - PROUD, sz1), (sm - sw / 2, y0 - PROUD, sz1), (sm + sw / 2, y0 - PROUD, sz0)], P(STILL), W, (0, -1, 0), flip)
    # THE COLUMN padded up off the base's front, and the picture across the
    # top of its front and its sides.
    frustum(COL_FOOT, COL_TOP, "pad", P(STILL), W, bevel=0.22, segs=4)
    cz0, cz1 = 7.55, 8.2
    front = lambda z: COL_FOOT[1] + (COL_TOP[1] - COL_FOOT[1]) * (z - COL_FOOT[4]) / (COL_TOP[4] - COL_FOOT[4]) + PROUD
    cw = (cz1 - cz0) * 3.08
    print_on([(front(cz1), 25 - cw / 2, cz1), (front(cz1), 25 + cw / 2, cz1), (front(cz0), 25 - cw / 2, cz0)], P(STILL), W, (1, 0, 0), not flip)
    cm, sdw = (COL_TOP[0] + COL_TOP[1]) / 2, min(cw, COL_TOP[1] - COL_TOP[0] - 0.4)
    sdh = sdw / 3.08
    for yy, way, a, b in ((COL_TOP[3] + PROUD, 1, -1, 1), (COL_TOP[2] - PROUD, -1, 1, -1)):
        zt, zb = 8.4, 8.4 - sdh
        print_on([(cm + a * sdw / 2, yy, zt), (cm + b * sdw / 2, yy, zt), (cm + a * sdw / 2, yy, zb)], P(STILL), W, (0, way, 0), flip)
    # THE STEEL: the post up behind the column, the arm angled up off its
    # top, the boom out level to the board, the brace under it.
    p0, p1, py0, py1 = POST
    box((p0, py0, 2.9), (p1, py1, ELBOW[0][1] + 0.5), "arm", P(STILL), W, bevel=0.06, segs=2)
    (ed0, ez0), (ed1, ez1) = ELBOW
    beam((ed0, 25, ez0), (ed1, 25, ez1), 1.0, 0.92, 0.95, 0.86, "arm", P(STILL), W, bevel=0.05)
    beam((BOOM_D[0], 25, BOOM_Z), (BOOM_D[1], 25, BOOM_Z), 0.95, 0.86, 0.7, 0.62, "arm", P(ALONG), W, bevel=0.05)
    rod((p1 - 0.1, 24.7, 6.4), (-4.4, 24.7, BOOM_Z - 0.35), 0.09, "arm", P(STILL), W)
    rod((p1 - 0.1, 25.3, 6.4), (-4.4, 25.3, BOOM_Z - 0.35), 0.09, "arm", P(STILL), W)
    # The lit box along the top of the boom, its screens either side.
    a0, a1, ay0, ay1, az0, az1 = ADBOX
    box((a0 + 0.3, 24.85, BOOM_Z + 0.2), (a1 - 0.3, 25.15, az0 + 0.02), "metal", P(ALONG), W, bevel=0.02, segs=1)
    box((a0, ay0, az0), (a1, ay1, az1), "black", P(ALONG), W, bevel=0.06, segs=2)
    bt, bb = az1 - 0.1, az0 + 0.1
    panel([(a0 + 0.1, ay1 + PROUD, bt), (a1 - 0.1, ay1 + PROUD, bt), (a0 + 0.1, ay1 + PROUD, bb)], P(ALONG), W, (0, 1, 0), flip)
    panel([(a1 - 0.1, ay0 - PROUD, bt), (a0 + 0.1, ay0 - PROUD, bt), (a1 - 0.1, ay0 - PROUD, bb)], P(ALONG), W, (0, -1, 0), flip)
    # The boom's padding where it meets the board, printed both sides.
    b0, b1, by0, by1, bz0, bz1 = BOOM_PAD
    box((b0, by0, bz0), (b1, by1, bz1), "pad", P(ALONG), W, bevel=0.14, segs=3)
    bh = (bz1 - bz0) - 0.5
    bw = min(bh * 3.08, b1 - b0 - 0.4)
    bm_ = (b0 + b1) / 2
    for yy, way, a, b in ((by1 + PROUD, 1, -1, 1), (by0 - PROUD, -1, 1, -1)):
        print_on([(bm_ + a * bw / 2, yy, bz1 - 0.25), (bm_ + b * bw / 2, yy, bz1 - 0.25), (bm_ + a * bw / 2, yy, bz1 - 0.25 - bw / 3.08)], P(ALONG), W, (0, way, 0), flip)
    # The mount behind the glass, up to the boom.
    box((3.66, 24.45, 10.05), (3.94, 25.55, BOOM_Z + 0.3), "metal", P(BOARD), W, bevel=0.03, segs=1)
    for zz in (10.4, 12.55):
        box((3.7, 22.3, zz - 0.06), (3.9, 27.7, zz + 0.06), "metal", P(BOARD), W, bevel=0.015, segs=1)
    # THE BOARD: the glass, its frame round it, the lights round the inside
    # of the frame, its painted border and the shooter's square - on its
    # face and, seen through it, its back.
    g0, g1, gy0, gy1, gz0, gz1 = GLASS
    box((g0, gy0 + FRAME_W * 0.5, gz0 + FRAME_W * 0.5), (g1, gy1 - FRAME_W * 0.5, gz1 - FRAME_W * 0.5), "glass", P(BOARD), W)
    fd0, fd1 = g0 - 0.07, g1 + 0.035
    for lo, hi in (
        ((fd0, gy0, gz1 - FRAME_W), (fd1, gy1, gz1)),
        ((fd0, gy0, gz0), (fd1, gy1, gz0 + FRAME_W)),
        ((fd0, gy0, gz0 + FRAME_W), (fd1, gy0 + FRAME_W, gz1 - FRAME_W)),
        ((fd0, gy1 - FRAME_W, gz0 + FRAME_W), (fd1, gy1, gz1 - FRAME_W)),
    ):
        box(lo, hi, "frame", P(BOARD), W, bevel=0.012, segs=1)
    iy0, iy1, iz0, iz1 = gy0 + FRAME_W, gy1 - FRAME_W, gz0 + FRAME_W, gz1 - FRAME_W
    for d, way in ((g1 + 0.004, 1), (g0 - 0.004, -1)):
        frame_lines(d, iy0, iy1, iz0, iz1, HORN_W, "horn", P(BOARD), W, (way, 0, 0))
        frame_lines(d, iy0 + HORN_W + 0.03, iy1 - HORN_W - 0.03, iz0 + HORN_W + 0.03, iz1 - HORN_W - 0.03, BORDER, "paint", P(BOARD), W, (way, 0, 0))
        frame_lines(d, 24.0, 26.0, 9.97, 11.5, BORDER, "paint", P(BOARD), W, (way, 0, 0))
    # Its padding along the bottom, wrapped round the glass's edge, and up
    # each side a little.
    box((g0 - 0.1, gy0 - 0.06, gz0 - 0.2), (g1 + 0.09, gy1 + 0.06, gz0 + 0.07), "black", P(BOARD), W, bevel=0.06, segs=2)
    for ya, yb in ((gy0 - 0.06, gy0 + 0.05), (gy1 - 0.05, gy1 + 0.06)):
        box((g0 - 0.1, ya, gz0), (g1 + 0.09, yb, gz0 + 1.25), "black", P(BOARD), W, bevel=0.04, segs=2)
    # The rim's bracket: the plate on the glass and the box out to the rim;
    # the rim (bending down with its front and ringing as the game has it -
    # see weights); its net the game's (see net.py).
    box((g1, 24.62, 9.42), (g1 + 0.06, 25.38, 10.06), "bracket", P(BOARD), W, bevel=0.02, segs=1)
    frustum((g1 + 0.06, 4.5, 24.72, 25.28, 9.72), (g1 + 0.06, 4.5, 24.8, 25.2, 9.98), "bracket", P(RIM), W, bevel=0.015, segs=1)
    torus(RIM_D, 25.0, RIM_Z, RIM_R, RIM_T, "bracket", P(RIM), W)
    # THE SHOT CLOCK on top: a neck up off the frame, the box with the
    # maker's name and the little game clock on its faces, the round drum on
    # that (its faces the game's: the clocks), the struts from the drum's
    # sides down to the board's top corners, the rim camera on top.
    box((3.68, 24.7, gz1 - 0.04), (3.92, 25.3, CBOX[3] + 0.02), "clock", P(BOARD), W, bevel=0.02, segs=1)
    c0, c1, ch, cz0, cz1 = CBOX
    box((c0, 25 - ch, cz0), (c1, 25 + ch, cz1), "clock", P(BOARD), W, bevel=0.06, segs=2)
    for d, way in ((c1 + PROUD, 1), (c0 - PROUD, -1)):
        quad([(d, 25 - ch + 0.14, cz0 + 0.62), (d, 25 + ch - 0.14, cz0 + 0.62), (d, 25 + ch - 0.14, cz0 + 0.14), (d, 25 - ch + 0.14, cz0 + 0.14)], "screenOff", P(BOARD), W, (way, 0, 0))
    for s in (-1, 1):
        rod((CLOCK_D, 25 + s * 1.11, CLOCK_Z - 0.93), (3.86, 25 + s * 2.15, gz1 + 0.02), 0.035, "steel", P(BOARD), W)
    drum(CLOCK_D, 25.0, CLOCK_Z, CLOCK_R, CLOCK_T, "clock", P(BOARD), W)
    box((3.72, 24.9, CLOCK_Z + CLOCK_R - 0.05), (3.88, 25.1, CLOCK_Z + CLOCK_R + 0.12), "clock", P(BOARD), W, bevel=0.015, segs=1)
    box((3.52, 24.74, CLOCK_Z + CLOCK_R + 0.12), (4.12, 25.26, CLOCK_Z + CLOCK_R + 0.5), "black", P(BOARD), W, bevel=0.04, segs=2)
    rod((4.12, 25.0, CLOCK_Z + CLOCK_R + 0.31), (4.2, 25.0, CLOCK_Z + CLOCK_R + 0.31), 0.11, "black", P(BOARD), W, n=14)


def plate(o, u, v, t, mat, part, W, bevel=0.0):
    """A thin slab: its corner o, its two edges u and v, t thick (out of
    u x v)."""
    o, u, v = Vector(o), Vector(u), Vector(v)
    n = u.cross(v).normalized() * t
    tmp = bmesh.new()
    cs = [o, o + u, o + u + v, o + v]
    lo = [tmp.verts.new(c) for c in cs]
    hi = [tmp.verts.new(c + n) for c in cs]
    for i in range(4):
        j = (i + 1) % 4
        tmp.faces.new((lo[i], lo[j], hi[j], hi[i]))
    tmp.faces.new(lo[::-1])
    tmp.faces.new(hi)
    tmp.normal_update()
    bmesh.ops.recalc_face_normals(tmp, faces=tmp.faces)
    if bevel > 0:
        bmesh.ops.bevel(tmp, geom=list(tmp.edges), offset=bevel, segments=1, affect="EDGES", profile=0.5)
    return add(tmp, mat, part, W)


# ---- THE SCORER'S TABLE ----
# Off the real ones (the project's arena-3d/real-refs: Miami's, Chicago's,
# Washington's) on the game's own measures (see arena.ts TABLE_*, and
# scorersTable.ts for the rows behind it): the long LED face toward the
# court, a black padded rail along its top standing a little proud of it, a
# black kick plate set back at its foot; its top dark, papers and all (the
# game's picture); behind, the counter the second row works at, the step
# they sit up on, the black curtain on its pipe. (What is on them is
# extras.py's.)
TX0 = 32.5
TX1 = COURT_W - TX0
TY, TD, TH = -5.0, 2.2, 2.7
KICK_H, RAIL_H = 0.3, 0.3
TABLE_SEATS = [42.6, 44.8, 49.2, 51.4]
FRONT_X = [x for x in ((TX0 + TX1) / 2 + (i - 6) * 2.2 for i in range(13)) if all(abs(s - x) > 0.5 for s in TABLE_SEATS)]
COUNTER_Y0, COUNTER_Y1, COUNTER_Z = -9.25, -10.05, 4.0
BACK_N, RISER_Y1, RISER_Z = 12, -11.5, 1.6
CURTAIN_Y, CURTAIN_H = -11.6, 7.6
CX0, CX1 = TX0 - 0.4, TX1 + 0.4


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
    # BEHIND IT: the counter, its top in the home color.
    box((TX0, COUNTER_Y1, 0.0), (TX1, COUNTER_Y0, COUNTER_Z - 0.07), "black", 0, W)
    box((TX0 - 0.06, COUNTER_Y1 - 0.06, COUNTER_Z - 0.07), (TX1 + 0.06, COUNTER_Y0 + 0.1, COUNTER_Z), "pad", 0, W, bevel=0.025, segs=2)
    # The step the second row sits on.
    box((TX0, RISER_Y1, 0.0), (TX1, COUNTER_Y1, RISER_Z), "black", 0, W)
    # THE CURTAIN: in folds, from its pipe to the floor.
    tmp = bmesh.new()
    n = int((CX1 - CX0) / 0.1375)
    cols = []
    for i in range(n + 1):
        x = CX0 + (CX1 - CX0) * i / n
        y = CURTAIN_Y + 0.09 * math.sin(2 * math.pi * (x - CX0) / 1.1)
        cols.append([tmp.verts.new((x, y, z)) for z in (0.0, CURTAIN_H * 0.5, CURTAIN_H)])
    for i in range(n):
        for k in range(2):
            tmp.faces.new((cols[i][k], cols[i + 1][k], cols[i + 1][k + 1], cols[i][k + 1]))
    new = add(tmp, "curtain", 0, W, closed=False)
    for f in new:
        f.normal_update()
        if f.normal.dot(game((0, 1, 0)) - game((0, 0, 0))) < 0:
            f.normal_flip()
    rod((CX0, CURTAIN_Y, CURTAIN_H + 0.06), (CX1, CURTAIN_Y, CURTAIN_H + 0.06), 0.06, "steel", 0, W, n=8)


# ---- THE BENCHES: each team's row of chairs ----
# Off the real ones (arena-3d/real-refs: the Thunder's and the Knicks'):
# the courtside folding chair - its padded seat, its padded back rounded at
# the top, a patch of the team's color on its face (where the logo is),
# black steel legs crossed under the seat, bars between them. (The towels
# over the backs of some are extras.py's.) One a seat, where the game sits each man (geometry.ts
# seatSpot): along the far sideline from a few seats short of the table out
# past the baseline, facing the court.
BENCH_SEATS, SEAT_GAP, BENCH_END, BENCH_Y = 15, 2.0, 26.4, -8.6
BENCH_LEN = BENCH_SEATS * SEAT_GAP + 0.6
SEAT_Z = 1.45


def bench_start(t):
    return BENCH_END - BENCH_LEN if t == 0 else COURT_W - BENCH_END


def prism(outline, y0, y1, mat, part, W, bevel=0.0, segs=2):
    """A flat shape (x, z round its edge, convex, counterclockwise from the
    front) stood up from y0 to y1, its edges rounded off by bevel."""
    tmp = bmesh.new()
    a = [tmp.verts.new((x, y0, z)) for x, z in outline]
    b = [tmp.verts.new((x, y1, z)) for x, z in outline]
    n = len(outline)
    for i in range(n):
        j = (i + 1) % n
        tmp.faces.new((a[i], a[j], b[j], b[i]))
    tmp.faces.new(a[::-1])
    tmp.faces.new(b)
    tmp.normal_update()
    bmesh.ops.recalc_face_normals(tmp, faces=tmp.faces)
    if bevel > 0:
        caps = [e for e in tmp.edges if abs(e.verts[0].co.y - e.verts[1].co.y) < 1e-6]
        bmesh.ops.bevel(tmp, geom=caps, offset=bevel, segments=segs, affect="EDGES", profile=0.5)
    return add(tmp, mat, part, W)


def back_outline(cx, z0, z1, hw, n=12):
    """The chair back's face: straight across its foot and up its sides,
    rounded over its top as the real one's."""
    zs = z0 + (z1 - z0) * 0.45
    pts = [(cx - hw, z0), (cx + hw, z0), (cx + hw, zs)]
    for k in range(1, n):
        an = math.pi * k / n
        pts.append((cx + hw * math.cos(an), zs + (z1 - zs) * math.sin(an)))
    pts.append((cx - hw, zs))
    return pts


def chair(cx, t):
    W = game
    P = part_of(t, STILL)
    yb, yf = BENCH_Y + 0.3, BENCH_Y + 1.7
    # The seat, padded, on its pan.
    box((cx - 0.72, yb + 0.06, SEAT_Z - 0.2), (cx + 0.72, yf, SEAT_Z), "black", P, W, bevel=0.08, segs=2)
    box((cx - 0.7, yb + 0.1, SEAT_Z - 0.27), (cx + 0.7, yf - 0.05, SEAT_Z - 0.2), "frame", P, W)
    # The back: padded, rounded, leant back a little; the team's patch on
    # its face (and on its back, for the cameras behind).
    lean = 0.12
    b0, b1 = SEAT_Z + 0.8, SEAT_Z + 1.92
    prism(back_outline(cx, b0, b1, 0.76), yb - 0.2 - lean, yb - lean, "black", P, W, bevel=0.07)
    for y, way in ((yb - lean + PROUD, 1), (yb - 0.2 - lean - PROUD, -1)):
        quad([(cx - 0.3, y, b1 - 0.3), (cx + 0.3, y, b1 - 0.3), (cx + 0.3, y, b1 - 0.62), (cx - 0.3, y, b1 - 0.62)], "trim", P, W, (0, way, 0))
    # The legs: the uprights from the back feet up the back, the front legs
    # crossed with the back's under the seat, the bars between them.
    for s_ in (-1, 1):
        x = cx + s_ * 0.7
        rod((x, yb - 0.02, 0.0), (x, yb - lean - 0.1, b0 + (b1 - b0) * 0.5), 0.032, "frame", P, W, n=6)
        rod((x, yf + 0.05, 0.0), (x, yb + 0.15, SEAT_Z - 0.24), 0.03, "frame", P, W, n=6)
        rod((x, yb + 0.1, 0.0), (x, yf - 0.1, SEAT_Z - 0.24), 0.03, "frame", P, W, n=6)
    for y, z in ((yf - 0.12, 0.42), (yb + 0.2, 0.3), (yb + 0.75, 0.75)):
        rod((cx - 0.7, y, z), (cx + 0.7, y, z), 0.026, "frame", P, W, n=6)


def benches():
    for t in (0, 1):
        for i in range(BENCH_SEATS):
            chair(bench_start(t) + 0.78 + i * SEAT_GAP, t)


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
        steps.append((bench_start(t), bench_start(t) + BENCH_LEN, STAFF_Y - 1.1, STAFF_Y + 1.1, STAFF_Z))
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


def facing(at, f):
    """A seat's own frame (across it, out its front, up) -> Blender's."""
    rx, ry = f[1], -f[0]
    return lambda p: game((at[0] + p[0] * rx + p[1] * f[0], at[1] + p[0] * ry + p[1] * f[1], at[2] + p[2]))


def seat_chair(at, f, staff):
    W = facing(at, f)
    P = 0 if staff is None else part_of(staff, STILL)
    mat = "pad" if staff is None else "trim"
    yf, yb = 0.7, -0.64
    box((-0.72, yb, SEAT_Z - 0.24), (0.72, yf, SEAT_Z), mat, P, W, bevel=0.06, segs=1)
    lean = 0.12
    b0, b1 = SEAT_Z + 0.8, SEAT_Z + 1.92
    prism(back_outline(0.0, b0, b1, 0.76, n=8), yb - 0.26 - lean, yb - 0.06 - lean, mat, P, W)
    for s_ in (-1, 1):
        x = s_ * 0.7
        rod((x, yb - 0.08, 0.0), (x, yb - 0.16 - lean, b0 + (b1 - b0) * 0.5), 0.032, "frame", P, W, n=3, caps=False)
        rod((x, yf + 0.05, 0.0), (x, yb + 0.15, SEAT_Z - 0.24), 0.03, "frame", P, W, n=3, caps=False)
        rod((x, yb + 0.1, 0.0), (x, yf - 0.1, SEAT_Z - 0.24), 0.03, "frame", P, W, n=3, caps=False)
    rod((-0.7, yf - 0.12, 0.42), (0.7, yf - 0.12, 0.42), 0.026, "frame", P, W, n=3, caps=False)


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
    photo_boxes()
    seats, steps = courtside_seats()
    for x0, x1, y0, y1, z in steps:
        # (Behind a basket, its base comes back through where the step is.)
        end = y1 - y0 > COURT_H
        step_box(x0, x1, y0, y1, z, (25 - STANCHION_HALF - 0.1, 25 + STANCHION_HALF + 0.1) if end else None)
    for at, f, staff in seats:
        seat_chair(at, f, staff)


if SET == "courtside":
    courtside()
elif SET == "sideline":
    scorers_table()
    benches()
else:
    basket(0)
    basket(1)

bm.normal_update()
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
    with open(path, "rb") as f:
        data = f.read()
    magic, ver, nv, nsolid, nclear, unit, bmax, ib, lmsize = struct.unpack_from("<4sIIIIffII", data, 0)
    assert magic == b"PROP", path
    at = 36
    pos = np.frombuffer(data, dtype="<i2", count=nv * 4, offset=at).reshape(nv, 4)[:, :3].astype(np.float64) * unit
    at += nv * 16
    mats = np.frombuffer(data, dtype=np.uint8, count=nv * 4, offset=at).reshape(nv, 4)
    at += nv * 4
    # (Cut into pieces - see propsPieces.mjs: each at its finest alone, those
    # first.)
    tail = at + (((nsolid + nclear) * ib + 3) & ~3)
    if data[tail : tail + 4] == b"PCES":
        npieces, levels = struct.unpack_from("<II", data, tail + 4)
        nsolid = sum(struct.unpack_from(f"<{npieces}I", data, tail + 16 + levels * 4 + npieces * 24))
    idx = np.frombuffer(data, dtype="<u4" if ib == 4 else "<u2", count=nsolid, offset=at).reshape(-1, 3)
    cm = bpy.data.meshes.new(os.path.basename(path))
    cm.from_pydata([(p[0], -p[1], p[2]) for p in pos], [], [tuple(int(i) for i in tri) for tri in idx])
    for m in me.materials:
        cm.materials.append(m)
    for poly, tri in zip(cm.polygons, idx):
        poly.material_index = int(mats[tri[0], 0])
    ob = bpy.data.objects.new(os.path.basename(path), cm)
    scene.collection.objects.link(ob)
    print("caster", path, len(idx), "tris")
    return ob


for c in CASTERS:
    caster(c)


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


X0, X1, Y0, Y1 = -13.0, COURT_W + 13.0, -12.0, 62.0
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
    # Out on the court by the free throw line, up at the right basket.
    "court": ((70, 38, 9), (90, 25, 9), 50),
    # Along the baseline from the near corner.
    "side": ((92, 58, 7), (97, 25, 7), 55),
    # From behind, up the lane (a dunk's replay).
    "behind": ((106, 33, 14), (88, 25, 9), 55),
    # The main camera's way, high over the near side.
    "main": ((84, 120, 62), (84, 25, 0), 30),
    # The scorer's table from out on the court, and the main camera's way.
    "table": ((47, 22, 6), (47, -7, 3), 55),
    "tableMain": ((47, 120, 62), (47, -6, 2), 22),
    # A bench from out on the floor.
    "bench": ((20, 4, 4.5), (10, -8, 2), 50),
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
# colors - and the props with where each point of them is in it.
#
# The file (see propsData.ts), little-endian:
#   header: "PROP", version, points, opaque indices, see-through indices
#     (u32 each); feet a unit of position, the brightest light (f32 each);
#     bytes an index, the lightmap's size (u32 each)
#   points: x, y, z (i16 each, in units) and a pad; u, v (u16 each: a
#     panel's picture); its place in the lightmap (u16 each); its material,
#     which basket's it is (0 none, 1 the left, 2 the right), how much it
#     goes when that basket shakes and how much it goes down with its rim
#     (u8 each, 0-255)
#   indices: the opaque triangles, then the see-through, padded to 4


def png(path, rgb):
    """An RGB picture as a PNG, each row filtered whichever way leaves the
    least to store (as an optimizer would: the light is smooth, and
    unfiltered it took half as much again)."""
    h, w, _ = rgb.shape
    a = rgb.astype(np.int32).reshape(h, w * 3)
    left = np.zeros_like(a)
    left[:, 3:] = a[:, :-3]
    up = np.zeros_like(a)
    up[1:] = a[:-1]
    ul = np.zeros_like(a)
    ul[1:, 3:] = a[:-1, :-3]
    g = left + up - ul
    pa, pb, pc = np.abs(g - left), np.abs(g - up), np.abs(g - ul)
    paeth = np.where((pa <= pb) & (pa <= pc), left, np.where(pb <= pc, up, ul))
    ways = [((a - b) % 256).astype(np.uint8) for b in (0, left, up, (left + up) // 2, paeth)]
    cost = np.stack([np.abs(f.astype(np.int8).astype(np.int32)).sum(axis=1) for f in ways])
    best = cost.argmin(axis=0)
    raw = b"".join(bytes([int(best[y])]) + ways[best[y]][y].tobytes() for y in range(h))

    def chunk(t, d):
        c = struct.pack(">I", len(d)) + t + d
        return c + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)

    with open(path, "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\n")
        f.write(chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)))
        f.write(chunk(b"IDAT", zlib.compress(raw, 9)))
        f.write(chunk(b"IEND", b""))


def guides(me):
    """Where each texel of the lightmap is on the props, which way it faces
    there, and whether it is on them at all (as plane.py's)."""
    pos = np.zeros((LM, LM, 3), dtype=np.float32)
    nrm = np.zeros((LM, LM, 3), dtype=np.float32)
    cov = np.zeros((LM, LM), dtype=bool)
    me.calc_loop_triangles()
    lml = me.uv_layers["lm"].data
    for tri in me.loop_triangles:
        P = np.array([me.vertices[me.loops[li].vertex_index].co for li in tri.loops], dtype=np.float64)
        T = np.array([(lml[li].uv[0] * LM - 0.5, (1 - lml[li].uv[1]) * LM - 0.5) for li in tri.loops])
        x0, y0 = np.floor(T.min(axis=0)).astype(int)
        x1, y1 = np.ceil(T.max(axis=0)).astype(int)
        x0, y0 = max(x0, 0), max(y0, 0)
        x1, y1 = min(x1, LM - 1), min(y1, LM - 1)
        if x1 < x0 or y1 < y0:
            continue
        xs, ys = np.meshgrid(np.arange(x0, x1 + 1), np.arange(y0, y1 + 1))
        (ax, ay), (bx, by), (cx, cy) = T
        d = (by - cy) * (ax - cx) + (cx - bx) * (ay - cy)
        if abs(d) < 1e-12:
            continue
        l0 = ((by - cy) * (xs - cx) + (cx - bx) * (ys - cy)) / d
        l1 = ((cy - ay) * (xs - cx) + (ax - cx) * (ys - cy)) / d
        l2 = 1 - l0 - l1
        inside = (l0 >= -1e-4) & (l1 >= -1e-4) & (l2 >= -1e-4)
        if not inside.any():
            continue
        w = np.stack([l0[inside], l1[inside], l2[inside]], axis=1)
        yy, xx = ys[inside], xs[inside]
        pos[yy, xx] = w @ P
        nrm[yy, xx] = tuple(tri.normal)
        cov[yy, xx] = True
    return pos, nrm, cov


def denoise(me, layer, R=4):
    """The bake's grain smoothed out: each texel the mean of those round it
    on the lightmap near it on the props and facing the same way."""
    pos, nrm, cov = guides(me)
    area3 = sum(p.area for p in me.polygons)
    texel = math.sqrt(area3 / max(1, cov.sum()))
    sp, ss = 2.5 * texel, R / 2.0
    pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
    P, Nn, C, L = pad(pos), pad(nrm), pad(cov.astype(np.float32)), pad(layer)
    acc = np.zeros_like(layer)
    wsum = np.zeros((LM, LM), dtype=np.float32)
    for dy in range(-R, R + 1):
        for dx in range(-R, R + 1):
            if dx * dx + dy * dy > R * R:
                continue
            sl = (slice(R + dy, R + dy + LM), slice(R + dx, R + dx + LM))
            d2 = ((P[sl] - pos) ** 2).sum(axis=2)
            nn = np.clip((Nn[sl] * nrm).sum(axis=2), 0, 1) ** 16
            w = np.exp(-(dx * dx + dy * dy) / (2 * ss * ss)) * np.exp(-d2 / (2 * sp * sp)) * nn * C[sl]
            wsum += w
            acc += w[..., None] * L[sl]
    o = np.where(cov[..., None], acc / np.maximum(wsum, 1e-6)[..., None], 0)
    have = cov.copy()
    for _ in range(6):
        s = np.zeros_like(o)
        n = np.zeros((LM, LM), dtype=np.float32)
        for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1), (-1, -1), (-1, 1), (1, -1), (1, 1)):
            s += np.roll(np.roll(o * have[..., None], dy, axis=0), dx, axis=1)
            n += np.roll(np.roll(have, dy, axis=0), dx, axis=1)
        grow = (~have) & (n > 0)
        o[grow] = s[grow] / n[grow][..., None]
        have |= grow
    print("texel", round(texel, 4), "ft; covered", int(cov.sum()))
    return o.astype(np.float32)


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


def export_props(path):
    lm = me.uv_layers.new(name="lm")
    me.uv_layers.active = lm
    bpy.context.view_layer.objects.active = props
    props.select_set(True)
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    t0 = time.time()
    bpy.ops.uv.smart_project(angle_limit=math.radians(66), island_margin=0.0, area_weight=0.0, correct_aspect=True, scale_to_bounds=False)
    bpy.ops.uv.pack_islands(rotate=True, margin_method="FRACTION", margin=3.0 / LM, shape_method="CONCAVE")
    bpy.ops.object.mode_set(mode="OBJECT")
    print("unwrapped", round(time.time() - t0, 1), "s")

    img = bpy.data.images.new("light", LM, LM, alpha=False, float_buffer=True)
    for m in me.materials:
        n = m.node_tree.nodes.new("ShaderNodeTexImage")
        n.image = img
        m.node_tree.nodes.active = n
    scene.cycles.samples = SAMPLES
    scene.render.bake.margin = 3
    scene.render.bake.target = "IMAGE_TEXTURES"
    t0 = time.time()
    for o in scene.objects:
        o.select_set(o is props)
    with bpy.context.temp_override(selected_objects=[props], selected_editable_objects=[props], active_object=props, object=props):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="IMAGE_TEXTURES", margin=3)
    print("baked", round(time.time() - t0, 1), "s")
    a = np.zeros(LM * LM * 4, dtype=np.float32)
    img.pixels.foreach_get(a)
    light = a.reshape(LM, LM, 4)[::-1, :, :3]
    t0 = time.time()
    light = denoise(me, light)
    print("denoised", round(time.time() - t0, 1), "s")
    bmax = float(np.percentile(light.max(axis=2), 99.7) * 1.15) or 1.0
    enc = np.clip(np.round(255 * np.sqrt(np.clip(light / bmax, 0, 1))), 0, 255).astype(np.uint8)
    light_path = path[: -len(".bin")] + "-light.png"
    png(light_path, enc)

    me.calc_loop_triangles()
    uvl = me.uv_layers["uv"].data
    lml = me.uv_layers["lm"].data
    parts = me.attributes["part"].data
    index, pos, uvs, lms, mats, solid, clear = {}, [], [], [], [], [], []
    see = {MAT[n] for n in SEE_THROUGH}
    for tri in me.loop_triangles:
        poly = me.polygons[tri.polygon_index]
        mid = poly.material_index
        pt = parts[tri.polygon_index].value
        ids = []
        for li in tri.loops:
            vi = me.loops[li].vertex_index
            uv = tuple(round(c, 5) for c in uvl[li].uv)
            luv = tuple(round(c, 6) for c in lml[li].uv)
            k = (vi, uv, luv, mid, pt)
            if k not in index:
                index[k] = len(pos)
                co = me.vertices[vi].co
                pos.append((co.x, -co.y, co.z))
                uvs.append((uv[0], 1 - uv[1]))
                lms.append((luv[0], 1 - luv[1]))
                mats.append((mid, *weights(pt, co.x)))
            ids.append(index[k])
        (clear if mid in see else solid).extend(reversed(ids))
    nv = len(pos)
    wide = nv > 65535
    POS = 256.0
    p = np.array(pos) * POS
    assert np.abs(p).max() < 32767, "too big for its units"
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIIffII", b"PROP", 1, nv, len(solid), len(clear), 1 / POS, bmax, 4 if wide else 2, LM))
        pts = np.zeros((nv, 4), dtype="<i2")
        pts[:, :3] = p.round()
        f.write(pts.tobytes())
        f.write((np.clip(np.array(uvs), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write((np.clip(np.array(lms), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write(np.array(mats, dtype=np.uint8).tobytes())
        ia = np.array(solid + clear, dtype="<u4" if wide else "<u2")
        f.write(ia.tobytes())
        if ia.nbytes % 4:
            f.write(b"\0\0")
    print("wrote", path, "points", nv, "tris", (len(solid) + len(clear)) // 3, "bytes", os.path.getsize(path), "light", light_path, os.path.getsize(light_path), "bmax", round(bmax, 4))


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
    export_props(EXPORT)
