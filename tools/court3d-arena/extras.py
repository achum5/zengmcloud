# A TOOL, not part of the game: the small things round the benches and on
# the scorer's table, modeled in Blender and their light baked by Cycles
# under the bowl's court lights - drawn on the graphics card with the
# table and the seats (see src/ui/views/LiveGame/court3d/gpu/props.ts, the
# "extras" set), in front of or behind each man as they are.
#
# AT EACH BENCH: towels over the backs of some of its chairs (hung as cloth
# off the chair's back), a squeeze bottle under some of them, a cup or two
# dropped by them; in its second row, where the old coolers stood, the
# drinks station - two coolers in the building's color on their stand, the
# cups in a tube down its leg and a sleeve of them on top, a carrier of
# squeeze bottles and the bin for the cups beside it; at its end past the
# baseline, a stack of folded towels and another carrier.
# ON THE SCORER'S TABLE: at each seat a monitor (its keyboard and mouse in
# front of it) or a laptop, the clock's and the shot clock's consoles in
# front of the two who run them, the announcer's microphone on its neck,
# headsets, papers, phones, bottled water and cups; on the counter behind,
# the second row's laptops, a monitor or two, headsets and bottles; at each
# end of the table a stack of towels on the floor.
#
# Nothing on any of it says whose it is: no maker's name, no logo.
#
#   python runbpy.py tools/court3d-arena/extras.py -- <out dir>
#     ERA=modern (the only one yet)
#     CASTERS=public/img/arena/sideline.bin,public/img/arena/courtside.bin:
#       the table and the chairs, there in the bake (they shade these, and
#       are lit round them) but not written out
#     PREVIEW=station,bench,table,...: Cycles pictures (see CAMS)
#     EXPORT=public/img/arena/extras.bin: the game's, and extras-light.png
#       beside it (LM: the lightmap's size, BAKE_SAMPLES)
#
# Feet, the game's frame (as props.py's): x along the court from the left
# baseline, y across it from the far sideline (the table's), z up - written
# into Blender's with y turned round. Where the table, the chairs and the
# steps are is props.py's (its constants copied here: keep them the same).
import math
import os
import random
import struct
import sys
import time
import zlib

import bmesh
import bpy
import numpy as np
from mathutils import Vector

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-extras"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = [c for c in os.environ.get("PREVIEW", "").split(",") if c]
LM = int(os.environ.get("LM", "1024"))
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "128"))
ERA = os.environ.get("ERA", "modern")
CASTERS = [c for c in os.environ.get("CASTERS", "").split(",") if c]

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene
COURT_W = 94.0
COURT_H = 50.0

# THE MATERIALS, by number - props.py's MATS, the same table (props.ts
# PROP_MATERIALS): name, its color, roughness.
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
]
MAT = {m[0]: i for i, m in enumerate(MATS)}
PROUD = 0.03
STILL = 0


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


def part_of(side):
    """A bench's (its team's color on the "trim" faces): 1 + 16 x its side,
    still (as props.py part_of(side, STILL))."""
    return 1 + 16 * side


def G(p):
    """The game's point -> Blender's."""
    return Vector((p[0], -p[1], p[2]))


# THE MESH: all of it in one, each face with its material, its part and -
# once unwrapped - its place in the lightmap.
bm = bmesh.new()
UV = bm.loops.layers.uv.new("uv")
PART = bm.faces.layers.int.new("part")
COUNT = {"tris": 0}


def orient(faces, out):
    """Each face turned to face away from out(its middle) - a point inside
    what it is the skin of (or, given a way, along it)."""
    for f in faces:
        f.normal_update()
        m = f.calc_center_median()
        o = out(m)
        if f.normal.dot(m - o) < 0:
            f.normal_flip()


def put(tmp, mat, part, closed=True):
    """The pieces of tmp (a bmesh in Blender's frame) put into the mesh."""
    vmap = {v: bm.verts.new(v.co) for v in tmp.verts}
    new = []
    for f in tmp.faces:
        nf = bm.faces.new([vmap[v] for v in f.verts])
        nf.material_index = MAT[mat]
        nf[PART] = part
        nf.smooth = f.smooth
        new.append(nf)
    tmp.free()
    if closed:
        bmesh.ops.recalc_face_normals(bm, faces=new)
    return new


def box(lo, hi, mat, part=0, bevel=0.0, segs=1, turn=0.0, about=None):
    """A box, game frame lo..hi, its edges rounded off by bevel; turned by
    `turn` (radians, round z) about `about` (its middle)."""
    t = bmesh.new()
    bmesh.ops.create_cube(t, size=1.0)
    c = (Vector(lo) + Vector(hi)) / 2
    s = Vector(hi) - Vector(lo)
    for v in t.verts:
        v.co = Vector((v.co.x * s.x, v.co.y * s.y, v.co.z * s.z))
    if bevel > 0:
        bmesh.ops.bevel(t, geom=list(t.edges), offset=min(bevel, min(s) * 0.45), segments=segs, affect="EDGES", profile=0.5)
    a = Vector(about) if about is not None else c
    ca, sa = math.cos(turn), math.sin(turn)
    for v in t.verts:
        p = v.co + c - a
        p = Vector((p.x * ca - p.y * sa, p.x * sa + p.y * ca, p.z)) + a
        v.co = G(p)
    return put(t, mat, part)


def slab(o, u, v, t, mat, part=0, bevel=0.0):
    """A thin slab: its corner o, its two edges u and v, t thick (out of
    u x v) - game frame."""
    o, u, v = Vector(o), Vector(u), Vector(v)
    n = u.cross(v).normalized() * t
    tmp = bmesh.new()
    cs = [o, o + u, o + u + v, o + v]
    lo = [tmp.verts.new(G(c)) for c in cs]
    hi = [tmp.verts.new(G(c + n)) for c in cs]
    for i in range(4):
        j = (i + 1) % 4
        tmp.faces.new((lo[i], lo[j], hi[j], hi[i]))
    tmp.faces.new(lo[::-1])
    tmp.faces.new(hi)
    tmp.normal_update()
    bmesh.ops.recalc_face_normals(tmp, faces=tmp.faces)
    if bevel > 0:
        bmesh.ops.bevel(tmp, geom=list(tmp.edges), offset=bevel, segments=1, affect="EDGES", profile=0.5)
    return put(tmp, mat, part)


def rod(a, b, r, mat, part=0, n=8, caps=True):
    """A round bar from a to b (game frame)."""
    a, b = Vector(a), Vector(b)
    ax = (b - a).normalized()
    u = ax.cross(Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))).normalized()
    v = ax.cross(u)
    t = bmesh.new()
    ra, rb = [], []
    for i in range(n):
        an = 2 * math.pi * i / n
        o = (u * math.cos(an) + v * math.sin(an)) * r
        ra.append(t.verts.new(G(a + o)))
        rb.append(t.verts.new(G(b + o)))
    for i in range(n):
        j = (i + 1) % n
        t.faces.new((ra[i], ra[j], rb[j], rb[i])).smooth = True
    if caps:
        t.faces.new(ra[::-1])
        t.faces.new(rb)
        return put(t, mat, part)
    new = put(t, mat, part, closed=False)
    A, B = G(a), G(b)
    axis = (B - A).normalized()
    orient(new, lambda m: A + axis * (m - A).dot(axis))
    return new


def tube(pts, r, mat, part=0, n=6):
    """A bent bar through pts (game frame) - a cord, a microphone's neck, a
    carrier's handle: rings round each point, square to the way it goes."""
    P = [Vector(p) for p in pts]
    t = bmesh.new()
    rings = []
    for k, p in enumerate(P):
        d = (P[min(k + 1, len(P) - 1)] - P[max(k - 1, 0)]).normalized()
        u = d.cross(Vector((0, 0, 1)) if abs(d.z) < 0.9 else Vector((1, 0, 0))).normalized()
        v = d.cross(u)
        rings.append([t.verts.new(G(p + (u * math.cos(2 * math.pi * i / n) + v * math.sin(2 * math.pi * i / n)) * r)) for i in range(n)])
    for A, B in zip(rings, rings[1:]):
        for i in range(n):
            j = (i + 1) % n
            t.faces.new((A[i], A[j], B[j], B[i])).smooth = True
    t.faces.new(rings[0][::-1])
    t.faces.new(rings[-1])
    new = put(t, mat, part, closed=False)
    # (Out from the bar's line, nearest point of it.)
    GP = [G(p) for p in P]

    def nearest(m):
        best, bd = GP[0], 1e9
        for a, b in zip(GP, GP[1:]):
            ab = b - a
            s = max(0.0, min(1.0, (m - a).dot(ab) / max(ab.length_squared, 1e-9)))
            q = a + ab * s
            d = (m - q).length
            if d < bd:
                best, bd = q, d
        return best

    orient(new, nearest)
    return new


def lathe(cx, cy, z0, prof, mat, part=0, n=12, cap0=True, cap1=True, mats=None, turn=0.0):
    """Turned round an upright axis at (cx, cy), from z0: prof, the outline
    from the foot up - (r, z) each, z from z0 - its solid on its left as it
    goes (so a cup's outline runs up its outside, over its rim and down its
    inside); mats, if given, each band's material (between one point of
    the outline and the next). Each band faces the way the outline's own
    normal does; an end at r 0 closes to a point; otherwise closed at its
    foot (facing down) and its top (up) unless told not to."""
    t = bmesh.new()
    rings = []
    for r, z in prof:
        if r < 1e-6:
            rings.append([t.verts.new(G((cx, cy, z0 + z)))] * n)
            continue
        rings.append([t.verts.new(G((cx + r * math.cos(turn + 2 * math.pi * i / n), cy + r * math.sin(turn + 2 * math.pi * i / n), z0 + z))) for i in range(n)])
    out = []
    for k in range(len(prof) - 1):
        A, B = rings[k], rings[k + 1]
        (ra, za), (rb, zb) = prof[k], prof[k + 1]
        dz, dr = zb - za, rb - ra
        for i in range(n):
            j = (i + 1) % n
            vs = [A[i], A[j], B[j], B[i]]
            uniq = []
            for v in vs:
                if v not in uniq:
                    uniq.append(v)
            if len(uniq) < 3:
                continue
            f = t.faces.new(uniq)
            out.append((f, (dr, dz), mats[k] if mats else mat, i))
    caps = []
    if cap0 and prof[0][0] > 1e-6:
        caps.append((t.faces.new(rings[0][::-1]), -1, mats[0] if mats else mat))
    if cap1 and prof[-1][0] > 1e-6:
        caps.append((t.faces.new(rings[-1]), 1, mats[-1] if mats else mat))
    vmap = {v: bm.verts.new(v.co) for v in t.verts}
    new = []
    for f, (dr, dz), mm, i in out:
        nf = bm.faces.new([vmap[v] for v in f.verts])
        nf.material_index = MAT[mm]
        nf[PART] = part
        nf.smooth = True
        nf.normal_update()
        an = turn + 2 * math.pi * (i + 0.5) / n
        radial = G((math.cos(an), math.sin(an), 0)) - G((0, 0, 0))
        want = radial * dz + Vector((0, 0, -dr))
        if nf.normal.dot(want) < 0:
            nf.normal_flip()
        new.append(nf)
    for f, up, mm in caps:
        nf = bm.faces.new([vmap[v] for v in f.verts])
        nf.material_index = MAT[mm]
        nf[PART] = part
        nf.normal_update()
        if nf.normal.z * up < 0:
            nf.normal_flip()
        new.append(nf)
    t.free()
    return new


def quad(pts, mat, facing, part=0, uvs=None):
    """A flat face (game frame corners), turned to face `facing`."""
    vs = [bm.verts.new(G(p)) for p in pts]
    f = bm.faces.new(vs)
    f.material_index = MAT[mat]
    f[PART] = part
    f.normal_update()
    want = G(facing) - G((0, 0, 0))
    if f.normal.dot(want) < 0:
        f.normal_flip()
    if uvs is not None:
        by = dict(zip(vs, uvs))
        for loop in f.loops:
            loop[UV].uv = by[loop.vert]
    return f


def turned(cx, cy, an):
    """A point round (cx, cy) by an (radians): (dx, dy, z) -> game frame."""
    c, s = math.cos(an), math.sin(an)
    return lambda d: (cx + d[0] * c - d[1] * s, cy + d[0] * s + d[1] * c, d[2])


# ---- WHERE THINGS ARE (props.py's, the same) ----
TX0 = 32.5
TX1 = COURT_W - TX0
TY, TD, TH = -5.0, 2.2, 2.7
TABLE_SEATS = [42.6, 44.8, 49.2, 51.4]
FRONT_X = [x for x in ((TX0 + TX1) / 2 + (i - 6) * 2.2 for i in range(13)) if all(abs(s - x) > 0.5 for s in TABLE_SEATS)]
COUNTER_Y0, COUNTER_Y1, COUNTER_Z = -9.25, -10.05, 4.0
BACK_N = 12
BENCH_SEATS, SEAT_GAP, BENCH_END, BENCH_Y = 15, 2.0, 26.4, -8.6
BENCH_LEN = BENCH_SEATS * SEAT_GAP + 0.6
SEAT_Z = 1.45
STAFF_N, STAFF_Y, STAFF_Z = 12, BENCH_Y - 2.0, 0.6
COOLER_AT = (7, 8)
# The chair (props.py chair): its back's foot and top, how far it leans
# back, its back's faces (y) and half its width.
CH_YB = BENCH_Y + 0.3
CH_YF = BENCH_Y + 1.7
CH_LEAN = 0.12
CH_B0, CH_B1 = SEAT_Z + 0.8, SEAT_Z + 1.92
CH_FRONT = CH_YB - CH_LEAN
CH_BACK = CH_YB - 0.2 - CH_LEAN
CH_HW = 0.76


def bench_start(t):
    return BENCH_END - BENCH_LEN if t == 0 else COURT_W - BENCH_END


def chair_x(t, i):
    return bench_start(t) + 0.78 + i * SEAT_GAP


def staff_slot(t, k):
    x0, x1 = bench_start(t) + 1.5, bench_start(t) + BENCH_LEN - 1.5
    return x0 + (x1 - x0) * (k if t == 0 else STAFF_N - 1 - k) / (STAFF_N - 1)


# ---- A CUP: paper, its rim rolled, open; standing, or dropped on its side ----
CUP_R0, CUP_R1, CUP_H = 0.085, 0.12, 0.29


def cup(x, y, z, part=0, mat="paint", n=10, lying=None):
    prof = [(CUP_R0, 0.0), (CUP_R1, CUP_H), (CUP_R1 + 0.012, CUP_H + 0.006), (CUP_R1 - 0.008, CUP_H - 0.004), (CUP_R0 - 0.008, 0.012)]
    if lying is None:
        return lathe(x, y, z, prof, mat, part, n=n)
    # (On its side, its mouth toward `lying` (radians): made upright at the
    # foot of the world, its axis tipped down till its side lies along the
    # floor, then turned and moved there.)
    fs = lathe(0, 0, 0, prof, mat, part, n=n)
    vs = {v for f in fs for v in f.verts}
    tip = math.atan2(CUP_R1 - CUP_R0, CUP_H)
    phi = math.pi / 2 - tip
    c, s_ = math.cos(lying), math.sin(lying)
    for v in vs:
        p = Vector((v.co.x, -v.co.y, v.co.z))
        qx = p.x * math.cos(phi) + p.z * math.sin(phi)
        qz = -p.x * math.sin(phi) + p.z * math.cos(phi) + CUP_R0 * math.cos(tip)
        v.co = G((x + qx * c - p.y * s_, y + qx * s_ + p.y * c, z + qz))
    for f in fs:
        f.normal_update()
    return fs


def cup_sleeve(x, y, z, h, part=0, mat="paint", n=12, down=True):
    """Cups nested one in another, a sleeve of them standing (upside down -
    as they come out of the bag - or up)."""
    k = max(2, int(h / 0.045))
    prof = []
    for i in range(k + 1):
        zz = h * i / k
        r = CUP_R1 if down else CUP_R0
        # (Each cup's rim a little proud of the one inside it.)
        prof.append((r + (0.01 if i % 2 == 0 else 0.0), zz))
    if down:
        prof = [(CUP_R1 - 0.01, 0.0)] + prof + [(CUP_R0, h + CUP_H * 0.85)]
    else:
        prof = [(CUP_R0, 0.0), (CUP_R1, CUP_H * 0.85)] + [(r + (CUP_R1 - CUP_R0), zz + CUP_H * 0.85) for r, zz in prof] + [(CUP_R1 - 0.02, h + CUP_H * 0.85)]
    return lathe(x, y, z, prof, mat, part, n=n)


# ---- A SQUEEZE BOTTLE: its body nipped in at its waist, ribbed at the
# grip, its screw cap and the push-pull spout ----
SB_R, SB_H = 0.15, 0.78


def squeeze_bottle(x, y, z, part=0, n=10, cap="trim", body="bottle", lean=None):
    r = SB_R
    prof = [
        (r * 0.82, 0.0),
        (r, 0.05),
        (r, 0.3),
        (r * 0.86, 0.38),
        (r * 0.86, 0.46),
        (r, 0.54),
        (r, SB_H - 0.06),
        (r * 0.9, SB_H),
    ]
    fs = lathe(x, y, z, prof, body, part, n=n, cap1=False)
    # Its cap over the body's mouth, and the spout up out of it.
    fs += lathe(x, y, z + SB_H, [(r * 0.94, -0.01), (r * 0.96, 0.1), (r * 0.6, 0.15), (0.045, 0.2), (0.04, 0.27), (0.028, 0.29)], cap, part, n=n, cap0=False)
    return fs


# ---- A BOTTLE OF WATER: the plastic one, its label, its blue cap ----
def water_bottle(x, y, z, part=0, n=10):
    r = 0.11
    prof = [(r * 0.9, 0.0), (r, 0.03), (r, 0.18), (r * 0.94, 0.21), (r, 0.24), (r, 0.42), (r * 0.82, 0.52), (0.055, 0.6), (0.05, 0.63)]
    mats = ["bottle", "bottle", "bottle", "bottle", "paint", "bottle", "bottle", "bottle"]
    fs = lathe(x, y, z, prof, "bottle", part, n=n, mats=mats)
    fs += lathe(x, y, z + 0.63, [(0.058, 0.0), (0.058, 0.07)], "cap", part, n=n)
    return fs


# ---- A DRINKS COOLER: the ten-gallon drum, ribbed round its foot and its
# shoulder, a flat on its front where a maker's name would go (nothing on
# it); its lid screwed down, a ridge round its middle and the handle
# across its top; the grips moulded either side under the lid; the tap
# out of its front at the foot ----
COOLER_R, COOLER_H = 0.66, 1.62


def cooler(x, y, z, face=1.0, n=28):
    R, H = COOLER_R, COOLER_H
    prof = [
        (R - 0.06, 0.0),
        (R - 0.01, 0.02),
        (R, 0.08),
        (R + 0.025, 0.1),
        (R + 0.025, 0.17),
        (R, 0.19),
        (R - 0.015, 0.6),
        (R - 0.015, 1.18),
        (R, H - 0.3),
        (R + 0.025, H - 0.28),
        (R + 0.025, H - 0.2),
        (R + 0.005, H - 0.18),
        (R + 0.005, H - 0.06),
        (R - 0.03, H),
    ]
    lathe(x, y, z, prof, "cooler", 0, n=n, cap1=False)
    # The lid: its skirt down over the drum's neck, its top, the ridge, the
    # cap in its middle.
    lid = [
        (R + 0.03, H - 0.1),
        (R + 0.045, H - 0.07),
        (R + 0.045, H + 0.02),
        (R + 0.01, H + 0.05),
        (R - 0.18, H + 0.07),
        (R - 0.2, H + 0.11),
        (R - 0.26, H + 0.12),
        (0.17, H + 0.14),
        (0.17, H + 0.19),
        (0.0, H + 0.2),
    ]
    lathe(x, y, z, lid, "paint", 0, n=n, cap0=True, cap1=False)
    # (The handle over the lid, from side to side.)
    hz = z + H + 0.12
    tube([(x - 0.42, y, hz), (x - 0.36, y, hz + 0.1), (x - 0.2, y, hz + 0.17), (x + 0.2, y, hz + 0.17), (x + 0.36, y, hz + 0.1), (x + 0.42, y, hz)], 0.035, "paint", 0, n=6)
    # The grips either side, under the lid's skirt.
    for s in (-1, 1):
        box((x + s * (R - 0.02) - 0.06, y - 0.17, z + H - 0.42), (x + s * (R - 0.02) + 0.06, y + 0.17, z + H - 0.34), "cooler", 0, bevel=0.025, segs=1)
        box((x + s * (R + 0.04) - 0.03, y - 0.17, z + H - 0.42), (x + s * (R + 0.04) + 0.03, y + 0.17, z + H - 0.2), "cooler", 0, bevel=0.015, segs=1)
    # The tap: its body out of the drum's front, the button on top, the
    # spout down.
    fy = y + face * R
    box((x - 0.07, fy - face * 0.02, z + 0.26), (x + 0.07, fy + face * 0.13, z + 0.4), "paint", 0, bevel=0.03, segs=1)
    box((x - 0.05, fy + face * 0.02, z + 0.4), (x + 0.05, fy + face * 0.11, z + 0.46), "black", 0, bevel=0.015, segs=1)
    rod((x, fy + face * 0.1, z + 0.27), (x, fy + face * 0.1, z + 0.19), 0.028, "paint", 0, n=6)


def cooler_stand(x0, x1, y, z, h, part):
    """The black steel stand the coolers are up on: its top, its legs, the
    rails round their feet, a skirt in the team's color across its front."""
    d = 0.72
    box((x0, y - d, z + h - 0.07), (x1, y + d, z + h), "frame", part, bevel=0.02, segs=1)
    for xx in (x0 + 0.06, x1 - 0.06):
        for yy in (y - d + 0.06, y + d - 0.06):
            box((xx - 0.04, yy - 0.04, z), (xx + 0.04, yy + 0.04, z + h - 0.07), "frame", part)
    for zz in (z + 0.22,):
        box((x0 + 0.06, y - d + 0.03, zz), (x1 - 0.06, y - d + 0.09, zz + 0.05), "frame", part)
        box((x0 + 0.06, y + d - 0.09, zz), (x1 - 0.06, y + d - 0.03, zz + 0.05), "frame", part)
        box((x0 + 0.03, y - d + 0.06, zz), (x0 + 0.09, y + d - 0.06, zz + 0.05), "frame", part)
        box((x1 - 0.09, y - d + 0.06, zz), (x1 - 0.03, y + d - 0.06, zz + 0.05), "frame", part)
    # (Its skirt: hung off the front of its top, the team's.)
    slab((x0 + 0.02, y + d + 0.005, z + 0.5), (x1 - x0 - 0.04, 0, 0), (0, 0, h - 0.56), 0.02, "trim", part)


def carrier(x, y, z, an, part, bottles=6, n=8):
    """A carrier of squeeze bottles: its tray, two by three, the handle up
    over them; so many bottles in it."""
    W_, D_ = 0.98, 0.66
    T0 = turned(x, y, an)
    T = lambda d: (T0(d)[0], T0(d)[1], z + d[2])
    # (Its tray: a floor and low walls, the dividers between.)
    o = T((-W_ / 2, -D_ / 2, 0))
    u = Vector(T((W_ / 2, -D_ / 2, 0))) - Vector(o)
    v = Vector(T((-W_ / 2, D_ / 2, 0))) - Vector(o)
    slab(o, tuple(u), tuple(v), 0.04, "cooler", part)
    for a, b in (((-W_ / 2, -D_ / 2), (W_ / 2, -D_ / 2)), ((-W_ / 2, D_ / 2), (W_ / 2, D_ / 2)), ((-W_ / 2, -D_ / 2), (-W_ / 2, D_ / 2)), ((W_ / 2, -D_ / 2), (W_ / 2, D_ / 2))):
        tube([T((a[0], a[1], 0.05)), T((b[0], b[1], 0.05))], 0.025, "cooler", part, n=4)
        tube([T((a[0], a[1], 0.3)), T((b[0], b[1], 0.3))], 0.022, "cooler", part, n=4)
    for cx_ in (-W_ / 2, W_ / 2):
        for cy_ in (-D_ / 2, D_ / 2):
            tube([T((cx_, cy_, 0.02)), T((cx_, cy_, 0.32))], 0.022, "cooler", part, n=4)
    # (The handle, up from the middle of each long side.)
    tube([T((0, -D_ / 2, 0.3)), T((0, -D_ / 2 + 0.05, 0.75)), T((0, -0.15, 0.95)), T((0, 0.15, 0.95)), T((0, D_ / 2 - 0.05, 0.75)), T((0, D_ / 2, 0.3))], 0.03, "cooler", part, n=5)
    spots = [(-0.31, -0.165), (0.0, -0.165), (0.31, -0.165), (-0.31, 0.165), (0.0, 0.165), (0.31, 0.165)]
    for k in range(bottles):
        bx, by, _ = T((spots[k][0], spots[k][1], 0))
        squeeze_bottle(bx, by, z + 0.04, part, n=n)


def trash_bin(x, y, z, n=16):
    """A round bin for the cups, its bag folded over its rim, a cup or two
    in it showing."""
    R, H = 0.6, 2.1
    lathe(x, y, z, [(R - 0.06, 0.0), (R - 0.02, 0.04), (R, 0.12), (R, H - 0.1), (R + 0.03, H - 0.06), (R + 0.03, H), (R - 0.03, H), (R - 0.05, H - 0.12), (R - 0.05, 0.4)], "frame", 0, n=n, cap0=True, cap1=True)
    # (Its bag, folded down over the rim, black.)
    lathe(x, y, z, [(R + 0.035, H - 0.22), (R + 0.045, H - 0.08), (R + 0.04, H + 0.02), (R - 0.035, H + 0.03)], "black", 0, n=n, cap0=False, cap1=False)
    cup(x + 0.15, y - 0.1, z + 0.4, 0, lying=0.7, n=8)


def towel_folded(x, y, z, an, w=1.25, d=0.9, h=0.13, mat="towel", part=0):
    """A towel folded square: a soft slab, its edges rounded right off."""
    return box((x - w / 2, y - d / 2, z), (x + w / 2, y + d / 2, z + h), mat, part, bevel=h * 0.48, segs=2, turn=an, about=(x, y, z))


def towel_stack(x, y, z, k, part=0, seed=1, stripe=True):
    """Towels folded and stacked, each a little askew; the team's stripe
    showing along the folded edge of some."""
    rng = random.Random(seed)
    for i in range(k):
        an = (rng.random() - 0.5) * 0.12
        dx, dy = (rng.random() - 0.5) * 0.08, (rng.random() - 0.5) * 0.08
        towel_folded(x + dx, y + dy, z, an, part=part)
        if stripe and rng.random() < 0.6:
            T = turned(x + dx, y + dy, an)
            # (The stripe, round the folded edge toward the court.)
            o = Vector(T((-0.5, 0.45 + 0.006, z + 0.04)))
            u = Vector(T((0.5, 0.45 + 0.006, z + 0.04))) - o
            out = Vector(T((0, 1, 0))) - Vector(T((0, 0, 0)))
            quad([tuple(o), tuple(o + u), tuple(o + u + Vector((0, 0, 0.05))), tuple(o + Vector((0, 0, 0.05)))], "trim", tuple(out), part)
        z += 0.13 + 0.02


# ---- TOWELS OVER THE CHAIRS' BACKS: one let fall onto a chair's back as
# cloth (a few ways, each a little different), and that one put over the
# back of each chair it is on ----
TOWEL_W, TOWEL_L = 1.22, 2.3
TOWEL_NX, TOWEL_NY = 11, 27
# (The team's stripe across it this far in from each end - its rows.)
TOWEL_STRIPE = (2, 4)


def chair_back_collider():
    """The chair's back (at x 0) and its seat, as Blender objects the cloth
    falls onto."""
    t = bmesh.new()
    zs = CH_B0 + (CH_B1 - CH_B0) * 0.45
    pts = [(-CH_HW, CH_B0), (CH_HW, CH_B0), (CH_HW, zs)]
    for k in range(1, 12):
        an = math.pi * k / 12
        pts.append((CH_HW * math.cos(an), zs + (CH_B1 - zs) * math.sin(an)))
    pts.append((-CH_HW, zs))
    a = [t.verts.new(G((x, CH_BACK, z))) for x, z in pts]
    b = [t.verts.new(G((x, CH_FRONT, z))) for x, z in pts]
    n = len(pts)
    for i in range(n):
        j = (i + 1) % n
        t.faces.new((a[i], a[j], b[j], b[i]))
    t.faces.new(a[::-1])
    t.faces.new(b)
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    bmesh.ops.create_cube(t, size=1.0)
    seat = [v for v in t.verts if v not in a and v not in b]
    for v in seat:
        v.co = G((v.co.x * 1.44, (CH_YB + CH_YF) / 2 + v.co.y * (CH_YF - CH_YB), SEAT_Z - 0.1 + v.co.z * 0.2))
    me = bpy.data.meshes.new("chairCol")
    t.to_mesh(me)
    t.free()
    ob = bpy.data.objects.new("chairCol", me)
    scene.collection.objects.link(ob)
    ob.modifiers.new("col", "COLLISION")
    ob.collision.thickness_outer = 0.025
    ob.collision.cloth_friction = 8.0
    return ob


def drape(variant):
    """A towel let fall over the chair's back: where each of its points
    ends up (Blender's frame, the chair at x 0), and its faces."""
    rng = random.Random(100 + variant)
    t = bmesh.new()
    grid = []
    # (Laid flat a little over the chair's top, across it a little askew,
    # more of it behind than in front.)
    skew = (rng.random() - 0.5) * 0.35
    over = 0.25 + rng.random() * 0.25
    dx = (rng.random() - 0.5) * 0.2
    mid_y = (CH_FRONT + CH_BACK) / 2
    for j in range(TOWEL_NY + 1):
        row = []
        for i in range(TOWEL_NX + 1):
            u = -TOWEL_W / 2 + TOWEL_W * i / TOWEL_NX
            v = -TOWEL_L / 2 + TOWEL_L * j / TOWEL_NY - over
            x = dx + u * math.cos(skew) - v * math.sin(skew) * 0.15
            row.append(t.verts.new(G((x, mid_y + v, CH_B1 + 0.035 + (rng.random() - 0.5) * 0.004))))
        grid.append(row)
    for j in range(TOWEL_NY):
        for i in range(TOWEL_NX):
            t.faces.new((grid[j][i], grid[j][i + 1], grid[j + 1][i + 1], grid[j + 1][i]))
    me = bpy.data.meshes.new("towel")
    t.to_mesh(me)
    t.free()
    ob = bpy.data.objects.new("towel", me)
    scene.collection.objects.link(ob)
    # (Held where it lies on the top of the chair's back, in the middle of
    # it, so it hangs rather than slides off: as a towel thrown over one
    # stays where it lands.)
    held = ob.vertex_groups.new(name="held")
    top_y = sorted((-CH_BACK, -CH_FRONT))
    for i, v in enumerate(me.vertices):
        if top_y[0] - 0.02 <= v.co.y <= top_y[1] + 0.02 and abs(v.co.x - dx) < 0.07:
            held.add([i], 1.0, "REPLACE")
    cl = ob.modifiers.new("cloth", "CLOTH")
    st = cl.settings
    st.vertex_group_mass = "held"
    st.pin_stiffness = 1.0
    st.quality = 10
    st.mass = 0.4
    st.tension_stiffness = 20.0
    st.compression_stiffness = 20.0
    st.shear_stiffness = 10.0
    st.bending_stiffness = 0.6
    st.air_damping = 1.5
    cs = cl.collision_settings
    cs.use_collision = True
    cs.distance_min = 0.02
    cs.use_self_collision = True
    cs.self_distance_min = 0.015
    frames = 56
    cl.point_cache.frame_start = 1
    cl.point_cache.frame_end = frames
    scene.frame_start = 1
    scene.frame_end = frames
    for fr in range(1, frames + 1):
        scene.frame_set(fr)
    dg = bpy.context.evaluated_depsgraph_get()
    ev = ob.evaluated_get(dg)
    em = ev.to_mesh()
    pts = [v.co.copy() for v in em.vertices]
    faces = [tuple(p.vertices) for p in em.polygons]
    ev.to_mesh_clear()
    bpy.data.objects.remove(ob)
    bpy.data.meshes.remove(me)
    print("towel", variant, "hung; lowest", round(min(p.z for p in pts), 2), flush=True)
    return pts, faces


TOWELS = []


def towel_on(cx, t, variant):
    """A hung towel put on the chair at cx (the team's stripe across its
    ends), its faces out from the chair's back."""
    pts, faces = TOWELS[variant]
    tmp = bmesh.new()
    vs = [tmp.verts.new(Vector((p.x + cx, p.y, p.z))) for p in pts]
    rows = []
    for f in faces:
        tmp.faces.new([vs[i] for i in f])
        # (Its row along the towel, from its index.)
        rows.append(min(f) // (TOWEL_NX + 1))
    vmap = {v: bm.verts.new(v.co) for v in tmp.verts}
    new = []
    s0, s1 = TOWEL_STRIPE
    for f, row in zip(tmp.faces, rows):
        nf = bm.faces.new([vmap[v] for v in f.verts])
        striped = s0 <= row < s1 or TOWEL_NY - s1 <= row < TOWEL_NY - s0
        nf.material_index = MAT["trim" if striped else "towel"]
        nf[PART] = part_of(t)
        nf.smooth = True
        new.append(nf)
    tmp.free()
    # (Out from the chair's back: from a line through its middle, high up.)
    mid = G((cx, (CH_FRONT + CH_BACK) / 2, 0))
    orient(new, lambda m: Vector((min(max(m.x, cx - CH_HW * 0.5), cx + CH_HW * 0.5), mid.y, min(m.z, CH_B1 - 0.45))))
    return new


# ---- THE TABLE'S THINGS ----
def monitor(x, y, z, face=-1.0, w=1.6, h=0.95, base=True):
    """A flat screen on its stand, its screen toward `face` (along y) - the
    people at it: its thin frame, its back's housing, the neck down to its
    foot."""
    fy = y
    by = y - face * 0.07
    zb = z + 0.3
    # (Its screen's frame and face.)
    box((x - w / 2, min(fy, by), zb), (x + w / 2, max(fy, by), zb + h), "frame", 0, bevel=0.012)
    sy = fy + face * PROUD * 0.5
    quad([(x - w / 2 + 0.035, sy, zb + h - 0.035), (x + w / 2 - 0.035, sy, zb + h - 0.035), (x + w / 2 - 0.035, sy, zb + 0.07), (x - w / 2 + 0.035, sy, zb + 0.07)], "glow", (0, face, 0))
    # (The housing bulged out of its back, and the neck into it.)
    hy0, hy1 = sorted((by, by - face * 0.1))
    box((x - w * 0.3, hy0, zb + h * 0.2), (x + w * 0.3, hy1, zb + h * 0.75), "frame", 0, bevel=0.03)
    ny = by - face * 0.12
    box((x - 0.07, min(ny, ny - face * 0.07), z + 0.02), (x + 0.07, max(ny, ny - face * 0.07), zb + h * 0.5), "frame", 0, bevel=0.01)
    if base:
        f0, f1 = sorted((ny + face * 0.36, ny - face * 0.02))
        box((x - 0.34, f0, z), (x + 0.34, f1, z + 0.03), "frame", 0, bevel=0.012)


def keyboard(x, y, z, an=0.0):
    w, d = 1.42, 0.46
    box((x - w / 2, y - d / 2, z), (x + w / 2, y + d / 2, z + 0.05), "frame", 0, bevel=0.015, turn=an, about=(x, y, z))
    # (Its keys: five rows, a strip each - the space bar's short.)
    for k in range(5):
        yy = -d / 2 + 0.06 + k * 0.07
        x0, x1 = (-0.3, 0.3) if k == 0 else (-w / 2 + 0.05, w / 2 - 0.05)
        box((x + x0, y + yy, z + 0.05), (x + x1, y + yy + 0.052, z + 0.075), "black", 0, turn=an, about=(x, y, z))


def mouse(x, y, z):
    lathe(x, y, z, [(0.11, 0.0), (0.11, 0.025), (0.08, 0.06), (0.0, 0.075)], "frame", 0, n=8)


def laptop(x, y, z, face=-1.0, deep=0.72, w=1.04, open_=105.0, mat="lid"):
    """Open, its hinge at y, its keys toward `face` (the person at it), its
    lid up and back from them."""
    d0 = y + face * deep
    box((x - w / 2, min(y, d0), z), (x + w / 2, max(y, d0), z + 0.045), mat, 0, bevel=0.012)
    # (Its keys and pad, inset.)
    ky0, ky1 = sorted((y + face * 0.08, y + face * (deep * 0.55)))
    quad([(x - w / 2 + 0.07, ky0, z + 0.046), (x + w / 2 - 0.07, ky0, z + 0.046), (x + w / 2 - 0.07, ky1, z + 0.046), (x - w / 2 + 0.07, ky1, z + 0.046)], "black", (0, 0, 1))
    py0, py1 = sorted((y + face * (deep * 0.64), y + face * (deep * 0.92)))
    quad([(x - 0.2, py0, z + 0.046), (x + 0.2, py0, z + 0.046), (x + 0.2, py1, z + 0.046), (x - 0.2, py1, z + 0.046)], "frame", (0, 0, 1))
    # The lid: back from the hinge, tilted open_ degrees off the keys.
    tilt = math.radians(open_ - 90.0)
    lh = 0.68
    up = Vector((0, -face * math.sin(tilt), math.cos(tilt)))
    o = Vector((x - w / 2, y, z + 0.045))
    slab(tuple(o), (w, 0, 0), tuple(up * lh), 0.03 * -face, mat, 0, bevel=0.008)
    # (Its screen on the inside of the lid, toward the person at it.)
    n_in = Vector((0, face * math.cos(tilt), face * math.sin(tilt)))
    s0 = o + Vector((0.05, 0, 0)) + up * 0.05 + n_in * 0.004
    su, sv = Vector((w - 0.1, 0, 0)), up * (lh - 0.1)
    quad([tuple(s0 + sv), tuple(s0 + su + sv), tuple(s0 + su), tuple(s0)], "glow", tuple(n_in))


def papers(x, y, z, an, k=3, seed=0, clip=False):
    """A few sheets, each a little askew (on a clipboard, maybe)."""
    rng = random.Random(seed)
    if clip:
        box((x - 0.38, y - 0.5, z), (x + 0.38, y + 0.5, z + 0.02), "lid", 0, turn=an, about=(x, y, z))
        box((x - 0.14, y + 0.36, z + 0.02), (x + 0.14, y + 0.46, z + 0.06), "steel", 0, turn=an, about=(x, y, z), bevel=0.01)
        z += 0.02
    for i in range(k):
        a = an + (rng.random() - 0.5) * 0.25
        dx, dy = (rng.random() - 0.5) * 0.1, (rng.random() - 0.5) * 0.1
        z0 = z + 0.015 + 0.012 * i
        box((x + dx - 0.354, y + dy - 0.458, z0), (x + dx + 0.354, y + dy + 0.458, z0 + 0.01), "paint", 0, turn=a, about=(x + dx, y + dy, z0))


def phone(x, y, z, an):
    box((x - 0.12, y - 0.25, z), (x + 0.12, y + 0.25, z + 0.03), "black", 0, bevel=0.01, turn=an, about=(x, y, z))


def console(x, y, z, face=-1.0, w=1.3):
    """The clock's console: its sloped face of keys toward the one who runs
    it, its readout along its top, the big start-stop key; its switch on
    its cord beside it."""
    d = 0.8
    yf, yb = y + face * d / 2, y - face * d / 2
    t = bmesh.new()
    pts = []
    for xx in (x - w / 2, x + w / 2):
        pts.append([t.verts.new(G(p)) for p in ((xx, yf, z), (xx, yb, z), (xx, yb, z + 0.3), (xx, yf, z + 0.1))])
    a, b = pts
    for i in range(4):
        j = (i + 1) % 4
        t.faces.new((a[i], a[j], b[j], b[i]))
    t.faces.new(a)
    t.faces.new(b[::-1])
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    put(t, "metal", 0)
    # (Its sloped face: the readout up top, the keys in rows below.)
    slope = Vector((0, yb - yf, 0.2)).normalized()
    nrm = Vector((0, face * 0.2, 0.8 * 1.0)).normalized()
    base = Vector((x - w / 2 + 0.08, yf, z + 0.1)) + nrm * 0.006
    L = (Vector((0, yb - yf, 0.2))).length

    def on(u, v):
        return tuple(base + Vector((u, 0, 0)) + slope * v)

    quad([on(0, L * 0.92), on(w - 0.16, L * 0.92), on(w - 0.16, L * 0.72), on(0, L * 0.72)], "screenOff", tuple(nrm))
    for r in range(3):
        for c in range(6):
            u0 = 0.04 + c * (w - 0.24) / 6
            v0 = L * (0.12 + r * 0.18)
            quad([on(u0, v0 + 0.11), on(u0 + 0.13, v0 + 0.11), on(u0 + 0.13, v0), on(u0, v0)], "black", tuple(nrm))
    quad([on(w - 0.42, L * 0.5), on(w - 0.2, L * 0.5), on(w - 0.2, L * 0.15), on(w - 0.42, L * 0.15)], "bracket", tuple(nrm))
    # The hand switch and its cord.
    sx = x + w / 2 + 0.35
    box((sx - 0.09, y - 0.14, z), (sx + 0.09, y + 0.14, z + 0.12), "frame", 0, bevel=0.03)
    box((sx - 0.05, y - 0.05, z + 0.12), (sx + 0.05, y + 0.05, z + 0.16), "bracket", 0, bevel=0.01)
    tube([(sx - 0.09, y, z + 0.04), (sx - 0.2, y + 0.05, z + 0.02), (x + w / 2 - 0.02, yb, z + 0.08)], 0.012, "black", 0, n=4)


def microphone(x, y, z, face=-1.0):
    """The announcer's microphone: its heavy foot, its bending neck up and
    over toward him, its head."""
    lathe(x, y, z, [(0.2, 0.0), (0.2, 0.04), (0.15, 0.07), (0.04, 0.09), (0.035, 0.14)], "frame", 0, n=12)
    neck = [(x, y, z + 0.14), (x, y, z + 0.55), (x, y + face * 0.05, z + 0.85), (x, y + face * 0.2, z + 1.05), (x, y + face * 0.42, z + 1.12)]
    tube(neck, 0.022, "frame", 0, n=6)
    hx, hy, hz = neck[-1]
    rod((hx, hy, hz), (hx, hy + face * 0.32, hz - 0.08), 0.05, "black", 0, n=8)
    rod((hx, hy + face * 0.32, hz - 0.08), (hx, hy + face * 0.34, hz - 0.085), 0.056, "frame", 0, n=8)


def headset(x, y, z, an):
    """A headset laid down on the table: its band arched over, a cup at each
    end, the boom out of one, its cord."""
    T = turned(x, y, an)
    band = [T((0.36 * math.cos(math.pi * k / 8), 0.0, 0.03 + 0.28 * math.sin(math.pi * k / 8))) for k in range(9)]
    band = [(p[0], p[1], z + p[2]) for p in band]
    tube(band, 0.025, "black", 0, n=5)
    for s in (-1, 1):
        cx_, cy_, _ = T((s * 0.38, 0.0, 0))
        lathe(cx_, cy_, z, [(0.13, 0.0), (0.14, 0.04), (0.12, 0.09), (0.0, 0.1)], "black", 0, n=10)
    a = T((0.38, 0.05, 0.06))
    b = T((0.3, 0.35, 0.04))
    c = T((0.15, 0.48, 0.03))
    tube([(a[0], a[1], z + a[2]), (b[0], b[1], z + b[2]), (c[0], c[1], z + c[2])], 0.012, "frame", 0, n=4)


# ---- THE LAYOUT ----
# What is already on a surface (x0, y0, x1, y1 each), so nothing is put
# through anything else.
TAKEN = []


def claim(x0, y0, x1, y1, pad=0.03):
    """The patch x0..x1, y0..y1 kept for one thing, if nothing has it."""
    for a0, b0, a1, b1 in TAKEN:
        if x0 - pad < a1 and a0 < x1 + pad and y0 - pad < b1 and b0 < y1 + pad:
            return False
    TAKEN.append((x0, y0, x1, y1))
    return True


def around(x, y, r):
    return claim(x - r, y - r, x + r, y + r)


def bench_things(t, rng):
    """One bench's: towels over some of its chairs, bottles under some, a
    cup or two dropped by them."""
    P = part_of(t)
    for i in range(BENCH_SEATS):
        cx = chair_x(t, i)
        if rng.random() < 0.4:
            towel_on(cx, t, rng.randrange(len(TOWELS)))
        r = rng.random()
        # (Under its seat, between its legs, toward the back.)
        bx, by = cx + (rng.random() - 0.5) * 0.7, CH_YB + 0.4 + rng.random() * 0.25
        if r < 0.35:
            squeeze_bottle(bx, by, 0.0, P, n=8)
        elif r < 0.45:
            water_bottle(bx, by, 0.0, 0, n=8)
        if rng.random() < 0.15:
            cup(cx + (rng.random() - 0.5) * 1.0, CH_YB + 0.35 + rng.random() * 0.3, 0.0, 0, lying=rng.random() * 6.28, n=8)


def station(t, rng):
    """A bench's drinks: in its second row where two of its seats are, the
    coolers up on their stand, the tube of cups on its front and a sleeve
    of them on top, a carrier of bottles one side of it and the bin the
    other (toward the table); a cup or two about."""
    P = part_of(t)
    a, b = staff_slot(t, COOLER_AT[0]), staff_slot(t, COOLER_AT[1])
    mid = (a + b) / 2
    toward = 1 if t == 0 else -1
    h = 1.55
    half = 1.7
    cooler_stand(mid - half, mid + half, STAFF_Y, STAFF_Z, h, P)
    top = STAFF_Z + h
    for s in (-1, 1):
        cooler(mid + s * 0.75, STAFF_Y - 0.02, top, face=1.0)
    # The sleeve of cups on the stand's top at one end; a few taken out,
    # stood about.
    cup_sleeve(mid + toward * 1.5, STAFF_Y - 0.45, top, 1.0, 0, n=10)
    cup(mid - toward * 1.5, STAFF_Y + 0.5, top, 0, n=8)
    cup(mid, STAFF_Y + 0.56, top, 0, n=8)
    if rng.random() < 0.5:
        cup(mid - toward * 1.45, STAFF_Y - 0.35, top, 0, n=8)
    # The tube of cups on its front, the cups' mouths out of its foot.
    tx, ty = mid + toward * 1.45, STAFF_Y + 0.72 + 0.17
    rod((tx, ty, STAFF_Z + 0.48), (tx, ty, top - 0.12), 0.15, "cooler", P, n=10)
    box((tx - 0.05, ty - 0.17, top - 0.4), (tx + 0.05, ty - 0.12, top - 0.2), "frame", P)
    lathe(tx, ty, STAFF_Z + 0.33, [(CUP_R0, 0.0), (CUP_R1 + 0.01, 0.15), (0.0, 0.15)], "paint", 0, n=10)
    # (The bin toward the table, the carrier the other way.)
    trash_bin(mid + toward * 2.35, STAFF_Y + 0.1, STAFF_Z, n=14)
    carrier(mid - toward * 2.3, STAFF_Y + 0.05, STAFF_Z, 0.0, P, bottles=4 + rng.randrange(3))
    cup(mid + toward * 2.25, STAFF_Y + 0.92, STAFF_Z, 0, lying=rng.random() * 6.28, n=8)


def bench_end(t, rng):
    """Past the bench's end, on the floor beyond the baseline: a stack of
    towels and a carrier of bottles."""
    P = part_of(t)
    s = -1 if t == 0 else 1
    end = bench_start(t) if t == 0 else bench_start(t) + BENCH_LEN
    towel_stack(end + s * 1.15, BENCH_Y + 0.7, 0.0, 6, P, seed=7 + t)
    carrier(end + s * 1.05, BENCH_Y - 0.75, 0.0, 0.15 * s, P, bottles=6)


def table_things(rng):
    """On the table: at each seat a monitor (its keyboard and mouse) or a
    laptop; the consoles in front of the two who run the clocks; the
    announcer's microphone; papers, phones, bottles and cups between."""
    back = TY - TD
    seats = sorted(TABLE_SEATS + FRONT_X)
    last = ""
    for x in seats:
        xx = x + (rng.random() - 0.5) * 0.3
        if x in (TABLE_SEATS[1], TABLE_SEATS[2]):
            # (The clocks: the console, a monitor behind it.)
            monitor(xx, back + 1.25, TH, face=-1.0, w=1.4, h=0.82)
            claim(xx - 0.75, back + 1.0, xx + 0.75, back + 1.62)
            console(xx, back + 0.55, TH)
            claim(xx - 0.65, back + 0.15, xx + 1.1, back + 0.95)
            last = "console"
            continue
        kind = "monitor" if rng.random() < 0.55 and last != "monitor" else "laptop"
        last = kind
        if kind == "monitor":
            monitor(xx, back + 1.2, TH, face=-1.0)
            claim(xx - 0.82, back + 0.97, xx + 0.82, back + 1.6)
            kx = xx + (rng.random() - 0.5) * 0.2
            keyboard(kx, back + 0.45, TH, (rng.random() - 0.5) * 0.12)
            claim(kx - 0.74, back + 0.19, kx + 0.74, back + 0.71)
            mouse(xx + 0.92, back + 0.42, TH)
            claim(xx + 0.8, back + 0.3, xx + 1.04, back + 0.54)
        else:
            laptop(xx, back + 1.1, TH, face=-1.0, open_=100 + rng.random() * 15)
            claim(xx - 0.53, back + 0.37, xx + 0.53, back + 1.5)
        side = 1 if rng.random() < 0.5 else -1
        r = rng.random()
        bx, by = x + side * (1.0 + rng.random() * 0.08), back + 0.75 + rng.random() * 0.3
        if r < 0.35 and around(bx, by, 0.12):
            water_bottle(bx, by, TH, 0, n=10)
        elif r < 0.5 and around(bx, by, 0.13):
            cup(bx, by, TH, 0, n=10)
        if rng.random() < 0.45:
            px, py = x - side * 0.95, back + 0.55
            if claim(px - 0.45, py - 0.55, px + 0.45, py + 0.55, pad=-0.25):
                papers(px, py, TH, (rng.random() - 0.5) * 0.4, k=1 + rng.randrange(3), seed=int(x * 10), clip=rng.random() < 0.3)
        if rng.random() < 0.3:
            hx, hy = x + side * 0.8, back + 0.22
            if around(hx, hy, 0.25):
                phone(hx, hy, TH, (rng.random() - 0.5) * 0.6)
        if rng.random() < 0.2:
            hx, hy = x - side * 1.0, back + 1.35
            if around(hx, hy, 0.42):
                headset(hx, hy, TH, (rng.random() - 0.5) * 0.8)
    # The announcer's microphone, between the last of the four and the next
    # seat; papers in front of the first and the last of the four.
    mx, my = TABLE_SEATS[3] + 1.1, back + 0.85
    microphone(mx, my, TH)
    papers(TABLE_SEATS[0] - 0.3, back + 0.5, TH, 0.1, k=3, seed=5, clip=True)
    papers(TABLE_SEATS[3] - 0.35, back + 0.5, TH, -0.08, k=2, seed=6)


def counter_things(rng):
    """On the counter the second row works at: a laptop in front of most,
    a monitor or two, headsets, bottles."""
    step = (TX1 - TX0 - 2.6) / (BACK_N - 1)
    y0 = COUNTER_Y0 - 0.06
    for i in range(BACK_N):
        x = TX0 + 1.3 + i * step + (rng.random() - 0.5) * 0.3
        r = rng.random()
        if r < 0.62:
            laptop(x, y0, COUNTER_Z, face=-1.0, deep=0.62, w=0.98, open_=100 + rng.random() * 15)
        elif r < 0.78:
            monitor(x, y0 - 0.22, COUNTER_Z, face=-1.0, w=1.3, h=0.8)
        if rng.random() < 0.3:
            water_bottle(x + 0.68, COUNTER_Y0 - 0.45, COUNTER_Z, 0, n=8)
        elif r >= 0.78:
            headset(x, COUNTER_Y0 - 0.45, COUNTER_Z, (rng.random() - 0.5) * 0.6)


def table_ends():
    """A stack of towels on the floor at each end of the table."""
    towel_stack(TX0 - 0.8, -5.9, 0.0, 5, 0, seed=11, stripe=False)
    towel_stack(TX1 + 0.8, -5.9, 0.0, 5, 0, seed=12, stripe=False)


# ---- BUILT ----
if ERA == "modern":
    col = chair_back_collider()
    for k in range(3):
        TOWELS.append(drape(k))
    bpy.data.objects.remove(col)
    rng = random.Random(41)
    for t in (0, 1):
        bench_things(t, rng)
        station(t, rng)
        bench_end(t, rng)
    table_things(random.Random(23))
    counter_things(random.Random(29))
    table_ends()
else:
    raise SystemExit(f"no such era: {ERA}")

bm.normal_update()
me = bpy.data.meshes.new("extras")
bm.to_mesh(me)
bm.free()
props = bpy.data.objects.new("extras", me)
scene.collection.objects.link(props)
print("extras", len(me.vertices), "verts", sum(len(p.vertices) - 2 for p in me.polygons), "tris", flush=True)

TEAM = {"pad": os.environ.get("PAD", "#1d428a"), "print": os.environ.get("PAD", "#1d428a"), "trim": os.environ.get("PAD", "#1d428a")}
MATERIALS = []
for name, alb, rough in MATS:
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    b = nt.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(TEAM.get(name, alb))
    b.inputs["Roughness"].default_value = rough
    if name == "glow":
        b.inputs["Emission Color"].default_value = hexrgb("#9fb8d8")
        b.inputs["Emission Strength"].default_value = 1.5 if PREVIEW and not EXPORT else 0.0
    me.materials.append(m)
    MATERIALS.append(m)


# ---- THE TABLE AND THE CHAIRS, AS THE GAME HAS THEM (CASTERS): read out of
# their own files, there to shade these and be lit round them ----
def caster(path):
    with open(path, "rb") as f:
        data = f.read()
    magic, ver, nv, nsolid, nclear, unit, bmax, ib, lmsize = struct.unpack_from("<4sIIIIffII", data, 0)
    assert magic == b"PROP", path
    at = 36
    pos = np.frombuffer(data, dtype="<i2", count=nv * 4, offset=at).reshape(nv, 4)[:, :3].astype(np.float64) * unit
    at += nv * 8 + nv * 4 + nv * 4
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
    for m in MATERIALS:
        cm.materials.append(m)
    for poly, tri in zip(cm.polygons, idx):
        poly.material_index = int(mats[tri[0], 0])
    ob = bpy.data.objects.new(os.path.basename(path), cm)
    scene.collection.objects.link(ob)
    print("caster", path, len(idx), "tris", flush=True)
    return ob


for c in CASTERS:
    caster(c)


# ---- What lights it (props.py's, the same): the bowl's court lights, and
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


def room_slab(name, pts_list, mat):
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
room_slab("floor", [[(-60, -60, 0), (160, -60, 0), (160, 110, 0), (-60, 110, 0)]], hexmat("floorMat", "#9a7452"))
wall = hexmat("standsMat", "#16171b")
led = hexmat("ledMat", "#101014", "#c8d0ff", 0.9)
for (xa, ya), (xb, yb) in (((X0, Y0), (X1, Y0)), ((X1, Y0), (X1, Y1)), ((X1, Y1), (X0, Y1)), ((X0, Y1), (X0, Y0))):
    room_slab("led", [[(xa, ya, 0), (xb, yb, 0), (xb, yb, 3.6), (xa, ya, 3.6)]], led)
    dx, dy = xb - xa, yb - ya
    ln = math.hypot(dx, dy)
    ox, oy = dy / ln * 60, -dx / ln * 60
    room_slab("stands", [[(xa, ya, 3.6), (xb, yb, 3.6), (xb + ox, yb + oy, 50), (xa + ox, ya + oy, 50)]], wall)
room_slab("roof", [[(-80, -80, 130), (180, -80, 130), (180, 130, 130), (-80, 130, 130)]], wall)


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

# THE PICTURES (PREVIEW): game frame, at -> looking at, field of view.
CAMS = {
    # The left bench's drinks station from out on the floor, low.
    "station": ((19, 2, 4.5), (16, -10.5, 2.6), 45),
    # Along the left bench from out on the floor.
    "bench": ((14, 0, 5), (4, -8, 2), 55),
    # The bench's end past the baseline.
    "end": ((2, 0, 4.5), (-5, -8, 1), 55),
    # The scorer's table from out on the court, and close.
    "table": ((47, 18, 7), (47, -7, 3), 45),
    "tableClose": ((44, -1, 5.5), (46, -7, 3.2), 50),
    # From behind the table, over the crew's shoulders.
    "tableBack": ((45, -9.4, 7.2), (47, -5.5, 2.8), 55),
    # The main camera's way, high over the near side.
    "main": ((30, 120, 62), (30, -6, 2), 24),
    "tableMain": ((47, 120, 62), (47, -6, 2), 18),
    # The towels on the chairs, close.
    "towels": ((8, -3.5, 4.2), (4, -8.6, 3.0), 40),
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
        scene.render.filepath = os.path.join(OUT, f"extras-{name}.png")
        bpy.ops.render.render(write_still=True)
        print("rendered", name, flush=True)


# THE GAME'S (EXPORT): props.py's, the same file - the light baked into a
# picture of the light alone, the points and where each is in it (see
# props.ts parseProps).
def png(path, rgb):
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
    print("texel", round(texel, 4), "ft; covered", int(cov.sum()), flush=True)
    return o.astype(np.float32)


def weights(part):
    """Which bench a point is of (its team's color on its trim): 0 none, 1
    the left, 2 the right; nothing of it moves."""
    if part <= 0:
        return 0, 0, 0
    return (part - 1) // 16 + 1, 0, 0


def export_props(path):
    lm = me.uv_layers.new(name="lm")
    me.uv_layers.active = lm
    for o in scene.objects:
        o.select_set(o is props)
    bpy.context.view_layer.objects.active = props
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    t0 = time.time()
    bpy.ops.uv.smart_project(angle_limit=math.radians(66), island_margin=0.0, area_weight=0.0, correct_aspect=True, scale_to_bounds=False)
    bpy.ops.uv.pack_islands(rotate=True, margin_method="FRACTION", margin=3.0 / LM, shape_method="CONCAVE")
    bpy.ops.object.mode_set(mode="OBJECT")
    print("unwrapped", round(time.time() - t0, 1), "s", flush=True)

    img = bpy.data.images.new("light", LM, LM, alpha=False, float_buffer=True)
    for m in me.materials:
        n = m.node_tree.nodes.new("ShaderNodeTexImage")
        n.image = img
        m.node_tree.nodes.active = n
    scene.cycles.samples = SAMPLES
    scene.render.bake.margin = 3
    scene.render.bake.target = "IMAGE_TEXTURES"
    t0 = time.time()
    with bpy.context.temp_override(selected_objects=[props], selected_editable_objects=[props], active_object=props, object=props):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="IMAGE_TEXTURES", margin=3)
    print("baked", round(time.time() - t0, 1), "s", flush=True)
    a = np.zeros(LM * LM * 4, dtype=np.float32)
    img.pixels.foreach_get(a)
    light = a.reshape(LM, LM, 4)[::-1, :, :3]
    t0 = time.time()
    light = denoise(me, light)
    print("denoised", round(time.time() - t0, 1), "s", flush=True)
    bmax = float(np.percentile(light.max(axis=2), 99.7) * 1.15) or 1.0
    enc = np.clip(np.round(255 * np.sqrt(np.clip(light / bmax, 0, 1))), 0, 255).astype(np.uint8)
    light_path = path[: -len(".bin")] + "-light.png"
    png(light_path, enc)

    me.calc_loop_triangles()
    uvl = me.uv_layers["uv"].data
    lml = me.uv_layers["lm"].data
    parts = me.attributes["part"].data
    index, pos, uvs, lms, mats, solid = {}, [], [], [], [], []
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
                mats.append((mid, *weights(pt)))
            ids.append(index[k])
        solid.extend(reversed(ids))
    nv = len(pos)
    wide = nv > 65535
    POS = 256.0
    p = np.array(pos) * POS
    assert np.abs(p).max() < 32767, "too big for its units"
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIIffII", b"PROP", 1, nv, len(solid), 0, 1 / POS, bmax, 4 if wide else 2, LM))
        pts = np.zeros((nv, 4), dtype="<i2")
        pts[:, :3] = p.round()
        f.write(pts.tobytes())
        f.write((np.clip(np.array(uvs), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write((np.clip(np.array(lms), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write(np.array(mats, dtype=np.uint8).tobytes())
        ia = np.array(solid, dtype="<u4" if wide else "<u2")
        f.write(ia.tobytes())
        if ia.nbytes % 4:
            f.write(b"\0\0")
    print("wrote", path, "points", nv, "tris", len(solid) // 3, "bytes", os.path.getsize(path), "light", light_path, os.path.getsize(light_path), "bmax", round(bmax, 4), flush=True)


if EXPORT:
    export_props(EXPORT)
