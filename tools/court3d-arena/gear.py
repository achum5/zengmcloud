# A TOOL, not part of the game: the photographers' gear, modeled in Blender
# - the camera in their hands (a pro body with its grip built in, a 70-200
# on it, black or white, its hood on), and what they keep on the floor
# beside them along the baseline (a second body with a short zoom, the big
# white 400 sat on its foot, the bag, a laptop) - drawn on the graphics card
# among the men (see src/ui/views/LiveGame/court3d/gpu/gear.ts): each piece
# where its photographer is, the camera in his hands as he holds it.
#
# They move with the men (the camera comes up to his eye and down again),
# so no light is baked into a picture as the arena's props' is: each point
# keeps only how much of the light from all round it the rest of the piece
# leaves it (Cycles' ambient occlusion), and the building's lights are put on
# as the men's are, as it is drawn. What stands on the floor also takes the
# shade it leaves on the floor round it (a patch of floor under it, baked the
# same way, drawn see-through).
#
#   python runbpy.py tools/court3d-arena/gear.py -- <out dir>
#     PREVIEW=1: Cycles pictures of each piece
#     EXPORT=public/img/arena/gear.bin: the game's
#
# Feet. Each piece in its own frame: x forward (the way the lens points), y
# to its left, z up. A camera's origin is the middle of the lens mount, on
# the lens's axis; a piece on the floor stands on z = 0 round its origin.
import math
import os
import struct
import sys

import bmesh
import bpy
import numpy as np
from mathutils import Matrix, Vector

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-gear"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = os.environ.get("PREVIEW")
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "256"))

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

# THE MATERIALS, by number (as gear.ts GEAR_MATERIALS has them): name, its
# color (sRGB), roughness and metal for the pictures.
MATS = [
    ("body", "#1c1d20", 0.45, 0.0),
    ("rubber", "#111214", 0.8, 0.0),
    ("lensBlack", "#19191c", 0.4, 0.0),
    ("lensWhite", "#e4e2da", 0.3, 0.0),
    ("metal", "#9a9da4", 0.25, 1.0),
    ("glass", "#0b1322", 0.05, 0.0),
    ("screen", "#08090b", 0.1, 0.0),
    ("hoodIn", "#060607", 0.9, 0.0),
    ("nylon", "#202125", 0.85, 0.0),
    ("webbing", "#2c2d33", 0.9, 0.0),
    ("zip", "#5a5c61", 0.35, 1.0),
    ("alu", "#b4b6ba", 0.3, 1.0),
    ("keys", "#141518", 0.6, 0.0),
    ("glow", "#5d7fae", 0.2, 0.0),
    ("floor", "#9a7452", 0.5, 0.0),
]
MAT = {m[0]: i for i, m in enumerate(MATS)}
# (A picture laid on what it is on stands this far proud of it: a hair, but
# more than a few of the file's units - see export, POS.)
PROUD = 0.006


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


# ---- building a piece ---------------------------------------------------------


class Piece:
    """One piece's mesh as it is built: faces with their materials."""

    def __init__(self, name):
        self.name = name
        self.bm = bmesh.new()

    def take(self, t, mat, at=Matrix.Identity(4), smooth=False):
        """Everything in bmesh t, moved by `at`, made of `mat`."""
        vmap = {v: self.bm.verts.new(at @ v.co) for v in t.verts}
        for f in t.faces:
            nf = self.bm.faces.new([vmap[v] for v in f.verts])
            nf.material_index = MAT[mat]
            nf.smooth = smooth
        t.free()


def box(pc, lo, hi, mat, bevel=0.0, segs=2, smooth=False):
    t = bmesh.new()
    bmesh.ops.create_cube(t, size=1.0)
    c = (Vector(lo) + Vector(hi)) / 2
    s = Vector(hi) - Vector(lo)
    for v in t.verts:
        v.co = Vector((v.co.x * s.x, v.co.y * s.y, v.co.z * s.z)) + c
    if bevel > 0:
        bmesh.ops.bevel(t, geom=list(t.edges), offset=min(bevel, min(s) * 0.45), segments=segs, affect="EDGES", profile=0.5)
    pc.take(t, mat, smooth=smooth)


def lathe(pc, prof, mat, n=28, axis="x", at=Matrix.Identity(4), cap0=False, cap1=False, smooth=True, mats=None):
    """A surface turned round the x axis (or z) from `prof`: (along, radius)
    points in order; `mats` a material for each span between two of them."""
    t = bmesh.new()
    rings = []
    for a, r in prof:
        ring = []
        for k in range(n):
            th = 2 * math.pi * k / n
            if axis == "x":
                ring.append(t.verts.new((a, r * math.cos(th), r * math.sin(th))))
            else:
                ring.append(t.verts.new((r * math.cos(th), r * math.sin(th), a)))
        rings.append(ring)
    span_mat = []
    for i in range(len(rings) - 1):
        A, B = rings[i], rings[i + 1]
        for k in range(n):
            j = (k + 1) % n
            f = t.faces.new((A[k], A[j], B[j], B[k]))
            span_mat.append((f, mats[i] if mats else mat))
    caps = []
    if cap0:
        caps.append(t.faces.new(list(reversed(rings[0]))))
    if cap1:
        caps.append(t.faces.new(rings[-1]))
    t.normal_update()
    vmap = {v: pc.bm.verts.new(at @ v.co) for v in t.verts}
    for f, m in span_mat:
        nf = pc.bm.faces.new([vmap[v] for v in f.verts])
        nf.material_index = MAT[m]
        nf.smooth = smooth
    for f in caps:
        nf = pc.bm.faces.new([vmap[v] for v in f.verts])
        nf.material_index = MAT[mat]
        nf.smooth = False
    t.free()


def sgnpow(x, e):
    return math.copysign(abs(x) ** e, x)


def sq(pc, c, half, mat, e=(0.25, 0.25), nu=16, nv=10, at=Matrix.Identity(4), smooth=True):
    """A box rounded off (a superquadric) round `c`, `half` its half sizes:
    e[0] how round it is across its middle, e[1] up and down (0 a box, 1 an
    egg)."""
    t = bmesh.new()
    hx, hy, hz = half
    rings = []
    for j in range(1, nv):
        v = -math.pi / 2 + math.pi * j / nv
        ring = []
        for i in range(nu):
            u = -math.pi + 2 * math.pi * i / nu
            ring.append(
                t.verts.new(
                    (
                        c[0] + hx * sgnpow(math.cos(v), e[1]) * sgnpow(math.cos(u), e[0]),
                        c[1] + hy * sgnpow(math.cos(v), e[1]) * sgnpow(math.sin(u), e[0]),
                        c[2] + hz * sgnpow(math.sin(v), e[1]),
                    )
                )
            )
        rings.append(ring)
    bot = t.verts.new((c[0], c[1], c[2] - hz))
    top = t.verts.new((c[0], c[1], c[2] + hz))
    for i in range(nu):
        k = (i + 1) % nu
        t.faces.new((bot, rings[0][k], rings[0][i]))
        t.faces.new((top, rings[-1][i], rings[-1][k]))
    for A, B in zip(rings, rings[1:]):
        for i in range(nu):
            k = (i + 1) % nu
            t.faces.new((A[i], A[k], B[k], B[i]))
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    pc.take(t, mat, at=at, smooth=smooth)


def quad(pc, pts, mat):
    vs = [pc.bm.verts.new(p) for p in pts]
    f = pc.bm.faces.new(vs)
    f.material_index = MAT[mat]
    f.smooth = False


def moved(x, y, z):
    return Matrix.Translation((x, y, z))


# ---- the camera ---------------------------------------------------------------
#
# A pro body with the vertical grip built in (about 158 x 168 x 83 mm): the
# hand grip on its right (-y), the prism hump on top, the eyepiece behind it,
# the screen on the back; the lens mount on its front at the origin. Built
# twice: as it is seen up close (hi), and as it is from across the floor (lo).
BODY_BACK = -0.255
BODY_R = -0.245
BODY_L = 0.25
BODY_TOP = 0.15
BODY_BOTTOM = -0.37
# Where his hands hold it, and his eye to it (its frame): the right hand
# round the grip, the left palm up under the lens; the eyepiece.
GRIP_AT = (-0.02, -0.27, -0.03)
CRADLE_AT = (0.3, 0.0, -0.17)
EYE_AT = (BODY_BACK - 0.07, 0.0, 0.155)


def camera_body(pc, hi):
    nu, nv = (16, 10) if hi else (8, 6)
    # The body, the grip below built into it: one shell, its corners round.
    sq(pc, ((BODY_BACK - 0.0) / 2, (BODY_R + BODY_L) / 2, (BODY_TOP + BODY_BOTTOM) / 2), (-BODY_BACK / 2, (BODY_L - BODY_R) / 2, (BODY_TOP - BODY_BOTTOM) / 2), "body", e=(0.16, 0.16), nu=nu, nv=nv)
    # The hand grip, rubber, swelling out forward on its right; and the
    # vertical grip's, below it.
    gu, gv = (12, 8) if hi else (6, 4)
    sq(pc, (-0.02, -0.205, -0.02), (0.118, 0.082, 0.15), "rubber", e=(0.5, 0.45), nu=gu, nv=gv)
    sq(pc, (-0.03, -0.155, -0.29), (0.1, 0.105, 0.075), "rubber", e=(0.5, 0.5), nu=gu, nv=gv)
    # The prism hump, and the hot shoe on it.
    t = bmesh.new()
    vs = []
    for (x0, x1, y, z) in ((-0.215, -0.02, 0.115, BODY_TOP - 0.02), (-0.175, -0.06, 0.065, BODY_TOP + 0.12)):
        for xx, yy in ((x0, -y), (x1, -y), (x1, y), (x0, y)):
            vs.append(t.verts.new((xx, yy, z)))
    for i in range(4):
        j = (i + 1) % 4
        t.faces.new((vs[i], vs[j], vs[4 + j], vs[4 + i]))
    t.faces.new(vs[3::-1])
    t.faces.new(vs[4:8])
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    if hi:
        bmesh.ops.bevel(t, geom=list(t.edges), offset=0.016, segments=1, affect="EDGES", profile=0.5)
    pc.take(t, "body")
    # The eyepiece's rubber cup, its dark glass at the back.
    sq(pc, (BODY_BACK - 0.02, 0.0, 0.155), (0.04, 0.062, 0.068), "rubber", e=(0.35, 0.35), nu=gu, nv=gv)
    xg = BODY_BACK - 0.06 - PROUD
    quad(pc, [(xg, -0.035, 0.125), (xg, -0.035, 0.19), (xg, 0.035, 0.19), (xg, 0.035, 0.125)], "glass")
    # The screen on the back.
    xb = BODY_BACK - PROUD
    quad(pc, [(xb, -0.15, -0.13), (xb, -0.15, 0.07), (xb, 0.17, 0.07), (xb, 0.17, -0.13)], "screen")
    # The lens mount's bright ring.
    lathe(pc, [(0.0, 0.112), (0.02, 0.112), (0.02, 0.1)], "metal", n=24 if hi else 10)
    if not hi:
        return
    box(pc, (-0.155, -0.045, BODY_TOP + 0.115), (-0.08, 0.045, BODY_TOP + 0.14), "metal")
    # The screen on top of the grip's shoulder.
    zt = BODY_TOP - 0.004 + PROUD
    quad(pc, [(-0.2, -0.215, zt), (-0.08, -0.215, zt), (-0.08, -0.13, zt), (-0.2, -0.13, zt)], "screen")
    # The mode dial on its left shoulder, the shutter button on the grip,
    # the vertical grip's own, the dial by the thumb.
    lathe(pc, [(BODY_TOP - 0.01, 0.048), (BODY_TOP + 0.03, 0.048), (BODY_TOP + 0.03, 0.0)], "rubber", n=12, axis="z", at=moved(-0.13, 0.165, 0))
    lathe(pc, [(0.0, 0.028), (0.028, 0.028), (0.028, 0.0)], "metal", n=10, axis="z", at=moved(0.03, -0.2, 0.115))
    lathe(pc, [(0.0, 0.026), (0.022, 0.026), (0.022, 0.0)], "metal", n=10, axis="x", at=moved(0.065, -0.16, -0.27))
    lathe(pc, [(0.0, 0.045), (0.02, 0.045), (0.02, 0.0)], "rubber", n=12, axis="x", at=Matrix.Translation((BODY_BACK + 0.005, -0.19, 0.1)) @ Matrix.Rotation(math.pi, 4, "Z"))
    # The lens release by the mount; the strap's lugs either side, up high.
    lathe(pc, [(0.0, 0.022), (0.016, 0.022), (0.016, 0.0)], "metal", n=10, axis="x", at=moved(-0.005, 0.14, -0.04))
    for y in (BODY_R - 0.008, BODY_L + 0.008):
        box(pc, (-0.08, y - 0.012, 0.05), (-0.025, y + 0.012, 0.11), "metal")


def ribs(a0, a1, r_hi, r_lo, n):
    """A rubber ring's profile: ridges round it."""
    out = []
    step = (a1 - a0) / n
    for i in range(n):
        x = a0 + i * step
        out += [(x + step * 0.15, r_hi), (x + step * 0.65, r_hi), (x + step * 0.85, r_lo)]
    return out


class Profile:
    """A lens's outline along it, each span its material."""

    def __init__(self):
        self.pts, self.mats = [], []

    def go(self, points, m):
        for p in points:
            if self.pts:
                self.mats.append(m)
            self.pts.append(p)


def lens_70200(pc, white, hi):
    """The 70-200 f/2.8, about 89 mm across and 199 long, its hood on."""
    paint = "lensWhite" if white else "lensBlack"
    n = 22 if hi else 10
    P = Profile()
    P.go([(0.02, 0.0), (0.02, 0.1), (0.05, 0.128)], "lensBlack")
    P.go([(0.065, 0.14), (0.158, 0.143)], paint)
    P.go([(0.162, 0.152), (0.212, 0.152), (0.216, 0.143)], "lensBlack" if not white else paint)
    P.go([(0.25, 0.143)], paint)
    P.go(ribs(0.252, 0.37, 0.153, 0.147, 5) if hi else [(0.254, 0.152), (0.368, 0.152)], "rubber")
    P.go([(0.372, 0.146), (0.47, 0.146)], paint)
    P.go(ribs(0.472, 0.565, 0.153, 0.147, 4) if hi else [(0.474, 0.152), (0.563, 0.152)], "rubber")
    P.go([(0.567, 0.148), (0.68, 0.15)], paint)
    P.go([(0.682, 0.157), (0.7, 0.157)], "lensBlack")
    # The hood, round, out from the front, its dark inside back down to the
    # glass, curved.
    P.go([(0.72, 0.168), (0.975, 0.192), (0.985, 0.186)], "lensBlack")
    P.go([(0.975, 0.181), (0.715, 0.155), (0.705, 0.13)], "hoodIn")
    P.go([(0.71, 0.09), (0.714, 0.0)], "glass")
    lathe(pc, P.pts, paint, n=n, mats=P.mats)
    # The tripod collar's foot, down under it.
    box(pc, (0.17, -0.032, -0.25), (0.205, 0.032, -0.13), "lensBlack")
    box(pc, (0.11, -0.048, -0.272), (0.265, 0.048, -0.245), "lensBlack")
    if hi:
        # The switches on its left side.
        sq(pc, (0.42, 0.14, 0.005), (0.04, 0.02, 0.045), paint, e=(0.3, 0.3), nu=8, nv=6)
        for k, z in enumerate((-0.02, 0.005, 0.03)):
            box(pc, (0.4 + 0.015 * k, 0.158, z - 0.006), (0.415 + 0.015 * k, 0.164, z + 0.006), "lensBlack")


def lens_2470(pc, hi=True):
    """A 24-70 f/2.8, short and fat, its petal hood on (round here)."""
    P = Profile()
    P.go([(0.02, 0.0), (0.02, 0.1), (0.045, 0.125)], "lensBlack")
    P.go([(0.05, 0.135), (0.1, 0.138)], "lensBlack")
    P.go(ribs(0.1, 0.19, 0.148, 0.142, 4) if hi else [(0.102, 0.147), (0.188, 0.147)], "rubber")
    P.go([(0.192, 0.143), (0.25, 0.145)], "lensBlack")
    P.go(ribs(0.252, 0.31, 0.15, 0.145, 3) if hi else [(0.254, 0.149), (0.308, 0.149)], "rubber")
    P.go([(0.312, 0.146), (0.35, 0.148)], "lensBlack")
    P.go([(0.36, 0.156), (0.48, 0.182), (0.485, 0.178)], "lensBlack")
    P.go([(0.48, 0.173), (0.36, 0.146), (0.358, 0.12)], "hoodIn")
    P.go([(0.362, 0.07), (0.365, 0.0)], "glass")
    lathe(pc, P.pts, "lensBlack", n=20 if hi else 10, mats=P.mats)


def lens_400(pc, hi=True):
    """The big white 400 f/2.8 (about 163 mm across), its long hood on."""
    P = Profile()
    P.go([(0.02, 0.0), (0.02, 0.1), (0.05, 0.13)], "lensBlack")
    P.go([(0.08, 0.15), (0.22, 0.18)], "lensWhite")
    P.go([(0.24, 0.2), (0.33, 0.205)], "lensWhite")
    P.go([(0.335, 0.215), (0.43, 0.215), (0.432, 0.205)], "lensBlack")
    P.go([(0.5, 0.21), (0.62, 0.23)], "lensWhite")
    P.go(ribs(0.62, 0.76, 0.245, 0.237, 5) if hi else [(0.622, 0.243), (0.758, 0.243)], "rubber")
    P.go([(0.765, 0.24), (0.95, 0.262), (1.13, 0.268)], "lensWhite")
    P.go([(1.135, 0.272), (1.155, 0.272)], "lensBlack")
    P.go([(1.17, 0.285), (1.615, 0.31), (1.625, 0.304)], "lensBlack")
    P.go([(1.615, 0.298), (1.165, 0.27), (1.16, 0.24)], "hoodIn")
    P.go([(1.165, 0.15), (1.17, 0.0)], "glass")
    lathe(pc, P.pts, "lensWhite", n=28 if hi else 12, mats=P.mats)
    # The collar's foot, long and flat under it (it stands on it).
    box(pc, (0.35, -0.05, -0.43), (0.415, 0.05, -0.2), "lensBlack", bevel=0.012, segs=1)
    box(pc, (0.2, -0.065, -0.47), (0.56, 0.065, -0.425), "lensBlack", bevel=0.01, segs=1)


def camera(name, lens, hi=True):
    pc = Piece(name)
    camera_body(pc, hi)
    lens(pc, hi)
    return pc


# ---- on the floor ---------------------------------------------------------------


def bag(hi=True):
    """A camera backpack laid on its back: soft, padded; the lid's zip round
    it, the pocket on its front, the handle at its top end, the webbing."""
    pc = Piece("bag" if hi else "bagLo")
    L, W, H = 1.5, 0.98, 0.5
    n = 20 if hi else 12
    sq(pc, (0, 0, H / 2), (L / 2, W / 2, H / 2), "nylon", e=(0.22, 0.3), nu=n, nv=10 if hi else 6)
    # The lid's zip, all round it just under its top: a band a hair out.
    zh = H * 0.78
    sq(pc, (0, 0, zh), (L / 2 + 0.004, W / 2 + 0.004, 0.012), "zip", e=(0.22, 0.5), nu=n, nv=3)
    # The front pocket, padded, on the lid; its zip.
    sq(pc, (-0.05, 0, H - 0.01), (0.42, 0.34, 0.07), "nylon", e=(0.3, 0.4), nu=14 if hi else 8, nv=6 if hi else 4)
    sq(pc, (-0.05, 0, H + 0.035), (0.422, 0.342, 0.008), "zip", e=(0.3, 0.5), nu=14 if hi else 8, nv=3)
    # Webbing across it, end to end; the pullers.
    for y in (-0.26, 0.26):
        box(pc, (-L / 2 + 0.12, y - 0.035, H - 0.02), (L / 2 - 0.12, y + 0.035, H + 0.006), "webbing")
    for x in (-0.36, 0.25):
        box(pc, (x, -0.35, H + 0.03), (x + 0.07, -0.37, H + 0.045), "zip")
    # The handle at its top end, a loop of webbing.
    t = bmesh.new()
    pts = [(L / 2 - 0.06, -0.13, H - 0.08), (L / 2 + 0.03, -0.11, H - 0.02), (L / 2 + 0.05, 0.0, H + 0.0), (L / 2 + 0.03, 0.11, H - 0.02), (L / 2 - 0.06, 0.13, H - 0.08)]
    for (a, b) in zip(pts, pts[1:]):
        r = bmesh.ops.create_cube(t, size=1.0)
        d = Vector(b) - Vector(a)
        mid = (Vector(a) + Vector(b)) / 2
        rot = d.to_track_quat("X", "Z").to_matrix().to_4x4()
        for v in r["verts"]:
            v.co = mid + (rot @ Vector((v.co.x * d.length * 1.15, v.co.y * 0.08, v.co.z * 0.02)))
    pc.take(t, "webbing")
    return pc


def laptop(name="laptop"):
    """A laptop open on the floor, its screen lit, toward whoever is in
    front of it (+x)."""
    pc = Piece(name)
    D, W, T = 0.72, 1.02, 0.05
    box(pc, (-D / 2, -W / 2, 0.0), (D / 2, W / 2, T), "alu", bevel=0.015, segs=1)
    zt = T + PROUD
    quad(pc, [(-D / 2 + 0.06, -W / 2 + 0.06, zt), (D / 2 - 0.26, -W / 2 + 0.06, zt), (D / 2 - 0.26, W / 2 - 0.06, zt), (-D / 2 + 0.06, W / 2 - 0.06, zt)], "keys")
    quad(pc, [(D / 2 - 0.22, -0.18, zt), (D / 2 - 0.06, -0.18, zt), (D / 2 - 0.06, 0.18, zt), (D / 2 - 0.22, 0.18, zt)], "keys")
    # The lid up at the back edge, tipped back a little past upright; the
    # screen on its inside, toward the front.
    lid = Matrix.Translation((-D / 2 + 0.02, 0, T)) @ Matrix.Rotation(math.radians(-18), 4, "Y")
    t = bmesh.new()
    bmesh.ops.create_cube(t, size=1.0)
    for v in t.verts:
        v.co = Vector((v.co.x * 0.028 - 0.014, v.co.y * W, v.co.z * 0.68 + 0.34))
    bmesh.ops.bevel(t, geom=list(t.edges), offset=0.01, segments=1, affect="EDGES", profile=0.5)
    pc.take(t, "alu", at=lid)
    t = bmesh.new()
    for p in ((PROUD, -W / 2 + 0.05, 0.05), (PROUD, W / 2 - 0.05, 0.05), (PROUD, W / 2 - 0.05, 0.64), (PROUD, -W / 2 + 0.05, 0.64)):
        t.verts.new(p)
    t.faces.new(list(t.verts))
    pc.take(t, "glow", at=lid)
    return pc


def on_floor(pc, lift):
    """A piece stood on the floor: lifted so its lowest point is on it."""
    for v in pc.bm.verts:
        v.co.z += lift


# ---- the pieces ----------------------------------------------------------------
#
# In his hands: black or white, each up close and from across the floor. On
# the floor: the second body laid on its side, its short zoom on; the big
# white stood on its foot, a body on the back of it; the bag; the laptop.
PIECES = [
    (camera("camBlack", lambda pc, hi: lens_70200(pc, False, hi)), False),
    (camera("camWhite", lambda pc, hi: lens_70200(pc, True, hi)), False),
    (camera("camBlackLo", lambda pc, hi: lens_70200(pc, False, hi), hi=False), False),
    (camera("camWhiteLo", lambda pc, hi: lens_70200(pc, True, hi), hi=False), False),
]
# (Each on the floor twice: up close, and from across it - "Lo".)
for hi in (True, False):
    lo = "" if hi else "Lo"
    wide_floor = camera("floorWide" + lo, lens_2470, hi=hi)
    for v in wide_floor.bm.verts:
        # (On its left side, its left down.)
        v.co = Vector((v.co.x, -v.co.z, v.co.y))
    on_floor(wide_floor, BODY_L + 0.012)
    big = camera("floorBig" + lo, lens_400, hi=hi)
    on_floor(big, 0.47)
    PIECES += [(wide_floor, True), (big, True), (bag(hi), True), (laptop("laptop" + lo), True)]


def objects():
    """Each piece made a Blender object, spaced out so none shades another."""
    out = []
    for i, (pc, floor) in enumerate(PIECES):
        pc.bm.normal_update()
        me = bpy.data.meshes.new(pc.name)
        pc.bm.to_mesh(me)
        pc.bm.free()
        ob = bpy.data.objects.new(pc.name, me)
        ob.location = (i * 8.0, 0, 0 if floor else 3.0)
        scene.collection.objects.link(ob)
        me.set_sharp_from_angle(angle=math.radians(40))
        out.append((ob, floor))
    return out


MAT_OBJS = []
for name, alb, rough, metal in MATS:
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(alb)
    b.inputs["Roughness"].default_value = rough
    b.inputs["Metallic"].default_value = metal
    if name == "glow":
        b.inputs["Emission Color"].default_value = hexrgb(alb)
        b.inputs["Emission Strength"].default_value = 2.0
    MAT_OBJS.append(m)

OBJS = objects()
for ob, _ in OBJS:
    for m in MAT_OBJS:
        ob.data.materials.append(m)
    tris = sum(len(p.vertices) - 2 for p in ob.data.polygons)
    print(ob.name, len(ob.data.vertices), "verts", tris, "tris")

# The floor under each piece that stands on it (its shade on it baked too).
FLOOR_R = {"floorWide": 1.0, "floorBig": 1.4, "bag": 1.3, "laptop": 1.0}
FLOOR_N = 14
FLOOR_N_LO = 6


def floor_patch(ob):
    """A grid of the floor round a piece, at its feet."""
    me = ob.data
    xs = [v.co.x for v in me.vertices]
    ys = [v.co.y for v in me.vertices]
    lo = ob.name.endswith("Lo")
    m = FLOOR_R[ob.name.removesuffix("Lo")] * 0.4
    n = FLOOR_N_LO if lo else FLOOR_N
    x0, x1, y0, y1 = min(xs) - m, max(xs) + m, min(ys) - m, max(ys) + m
    pm = bpy.data.meshes.new(ob.name + "Floor")
    vs, fs = [], []
    for j in range(n + 1):
        for i in range(n + 1):
            vs.append((x0 + (x1 - x0) * i / n, y0 + (y1 - y0) * j / n, 0.0))
    for j in range(n):
        for i in range(n):
            a = j * (n + 1) + i
            fs.append((a, a + 1, a + n + 2, a + n + 1))
    pm.from_pydata(vs, [], fs)
    po = bpy.data.objects.new(ob.name + "Floor", pm)
    po.location = ob.location
    scene.collection.objects.link(po)
    for mm in MAT_OBJS:
        pm.materials.append(mm)
    for p in pm.polygons:
        p.material_index = MAT["floor"]
    return po


FLOORS = {ob.name: floor_patch(ob) for ob, floor in OBJS if floor}

# ---- the light for the pictures: a broadcast's, over the floor ----
world = bpy.data.worlds.new("world")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.05, 0.05, 0.055, 1)
world.node_tree.nodes["Background"].inputs["Strength"].default_value = 1.0
scene.world = world
world.light_settings.distance = 0.6
scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
scene.view_settings.view_transform = "AgX"


def add_light(name, kind, at, aim, power, size=1.0):
    ld = bpy.data.lights.new(name, kind)
    ld.energy = power
    if kind == "AREA":
        ld.size = size
    ob = bpy.data.objects.new(name, ld)
    ob.location = Vector(at)
    d = Vector(aim) - ob.location
    ob.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(ob)


if PREVIEW:
    add_light("key", "AREA", (20, -14, 30), (20, 0, 0), 60000, 14)
    add_light("fill", "AREA", (20, 16, 12), (20, 0, 1), 9000, 10)
    ground = bpy.data.meshes.new("ground")
    ground.from_pydata([(-20, -20, -0.001), (80, -20, -0.001), (80, 20, -0.001), (-20, 20, -0.001)], [], [(0, 1, 2, 3)])
    ground.materials.append(MAT_OBJS[MAT["floor"]])
    g = bpy.data.objects.new("ground", ground)
    scene.collection.objects.link(g)
    scene.cycles.samples = int(os.environ.get("SAMPLES", "64"))
    scene.cycles.use_denoising = True
    scene.render.resolution_x = 900
    scene.render.resolution_y = 600
    for ob, floor in OBJS:
        c = bpy.data.cameras.new("c" + ob.name)
        c.angle = math.radians(32)
        co = bpy.data.objects.new("c" + ob.name, c)
        mid = ob.location + Vector((0.3, 0, 0.15 if not floor else 0.3))
        co.location = mid + Vector((-2.6, -3.2, 1.6 if floor else 1.0)) * (1.25 if ob.name == "floorBig" else 1.0)
        d = mid - co.location
        co.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
        scene.collection.objects.link(co)
        scene.camera = co
        scene.render.filepath = os.path.join(OUT, f"gear-{ob.name}.png")
        bpy.ops.render.render(write_still=True)
        print("rendered", ob.name)


# ---- THE GAME'S (EXPORT) -------------------------------------------------------
#
# How much of the light from all round each corner of each face the rest of
# its piece (and the floor, for what stands on it) leaves it: Cycles' ambient
# occlusion, baked onto the corners.
#
# The file (see gear.ts), little-endian:
#   header: "GEAR", version, pieces, points, indices (u32 each); feet a unit
#     of position (f32)
#   each piece: its name (16 bytes), its first index and how many, its
#     floor's first index and how many (u32 each); where the right hand
#     grips it, the left cradles it, the eye is to it (3 f32 each, its own
#     frame)
#   points: x, y, z (i16 each, in units), its material (u8: GEAR_MATERIALS,
#     255 the floor round it), its light (u8: how much of it is left it -
#     the floor's, how much of its shade is on it); its normal (i8 x 3) and
#     a pad
#   indices: u16, padded to 4
def bake_ao(ob):
    me = ob.data
    attr = me.color_attributes.new("ao", "FLOAT_COLOR", "CORNER")
    me.color_attributes.active_color = attr
    for o in scene.objects:
        o.select_set(o is ob)
    bpy.context.view_layer.objects.active = ob
    with bpy.context.temp_override(selected_objects=[ob], selected_editable_objects=[ob], active_object=ob, object=ob):
        bpy.ops.object.bake(type="AO", target="VERTEX_COLORS")
    vals = np.zeros(len(me.loops) * 4, dtype=np.float32)
    attr.data.foreach_get("color", vals)
    return vals.reshape(-1, 4)[:, 0]


def export(path):
    scene.cycles.samples = SAMPLES
    POS = 1024.0
    pts, idx, table = [], [], []
    for ob, floor in OBJS:
        ao = bake_ao(ob)
        me = ob.data
        me.calc_loop_triangles()
        cn = me.corner_normals
        index = {}
        first = len(idx)
        for tri in me.loop_triangles:
            mid = me.polygons[tri.polygon_index].material_index
            ids = []
            for li in tri.loops:
                vi = me.loops[li].vertex_index
                n = cn[li].vector
                a = int(round(255 * max(0.0, min(1.0, ao[li]))))
                k = (vi, round(n.x, 3), round(n.y, 3), round(n.z, 3), mid, a // 4)
                if k not in index:
                    index[k] = len(pts)
                    co = me.vertices[vi].co
                    pts.append((co.x, co.y, co.z, mid, a, n.x, n.y, n.z))
                ids.append(index[k])
            idx.extend(ids)
        count = len(idx) - first
        ffirst, fcount = len(idx), 0
        if floor:
            po = FLOORS[ob.name]
            # (The floor's own shade, under it: how much it leaves it, the
            # floor alone - its patch baked with the piece over it.)
            fao = bake_ao(po)
            pm = po.data
            pm.calc_loop_triangles()
            seen = {}
            for tri in pm.loop_triangles:
                for li in tri.loops:
                    vi = pm.loops[li].vertex_index
                    if vi not in seen:
                        seen[vi] = len(pts)
                        co = pm.vertices[vi].co
                        dark = 1.0 - max(0.0, min(1.0, fao[li]))
                        pts.append((co.x, co.y, 0.0, 255, int(round(255 * dark)), 0.0, 0.0, 1.0))
                    idx.append(seen[vi])
            fcount = len(idx) - ffirst
        grip = GRIP_AT if not floor else (0, 0, 0)
        cradle = CRADLE_AT if not floor else (0, 0, 0)
        eye = EYE_AT if not floor else (0, 0, 0)
        table.append((ob.name, first, count, ffirst, fcount, grip, cradle, eye))
        print(ob.name, "tris", count // 3, "floor tris", fcount // 3)
    p = np.array([q[:3] for q in pts]) * POS
    assert np.abs(p).max() < 32767, "too big for its units"
    assert len(pts) < 65536
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIIf", b"GEAR", 1, len(table), len(pts), len(idx), 1 / POS))
        for name, first, count, ffirst, fcount, grip, cradle, eye in table:
            f.write(struct.pack("<16sIIII9f", name.encode()[:16], first, count, ffirst, fcount, *grip, *cradle, *eye))
        rec = np.zeros(len(pts), dtype=[("p", "<i2", 3), ("m", "u1"), ("a", "u1"), ("n", "i1", 3), ("pad", "i1")])
        rec["p"] = p.round()
        rec["m"] = [q[3] for q in pts]
        rec["a"] = [q[4] for q in pts]
        rec["n"] = np.clip(np.round(np.array([q[5:8] for q in pts]) * 127), -127, 127)
        f.write(rec.tobytes())
        ia = np.array(idx, dtype="<u2")
        f.write(ia.tobytes())
        if ia.nbytes % 4:
            f.write(b"\0\0")
    print("wrote", path, "points", len(pts), "tris", len(idx) // 3, "bytes", os.path.getsize(path))


if EXPORT:
    export(EXPORT)
