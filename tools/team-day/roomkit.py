# A TOOL, not part of the game: what every room of the team's day in 3D is
# built with (see plane.py, locker.py, gym.py, warroom.py, and
# src/ui/views/LiveGame/court3d/teamDay/room.ts for how the game draws
# them). One room a run: importing this starts Blender empty, with one mesh
# to build the room into.
#
# Each room is built in Blender in feet, its light baked by Cycles into a
# picture of the light alone - the lightmap: no colors in it, so the team's
# colors go on when the game draws it. Its own lights in the left half, the
# team-colored ones (a cove, an LED strip - "cove" lights) in the right,
# white - or, in a room with none, no right half.
#
# Feet, Blender's frame: x, y along the floor, z up. The game's y is this
# turned round (its frame is left-handed).
import gzip
import hashlib
import math
import os
import struct
import sys
import time

import bmesh
import bpy
import numpy as np
from mathutils import Matrix, Vector

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import onelight  # noqa: E402
import roomfile  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/team-day-room"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = [c for c in os.environ.get("PREVIEW", "").split(",") if c]
LM = int(os.environ.get("LM", "1024"))
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "96"))

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

# THE MATERIALS, by number, as the room's script gives them (set_materials):
# (name, albedo, roughness, emission (color, strength) or None). The names
# go in the file; the game has each one's color by its name (room.ts).
MATS = []
MAT_ID = {}


def set_materials(mats):
    MATS[:] = mats
    MAT_ID.clear()
    MAT_ID.update({m[0]: i for i, m in enumerate(mats)})


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


# THE MESH: all of it in one, each face with its material, its own uv (a
# logo's, a picture's) and - once it is unwrapped - the lightmap's.
bm = bmesh.new()
UV = bm.loops.layers.uv.new("uv")
GROUP = bm.faces.layers.int.new("group")
# (Where a face's corners go on the lightmap's own piece, in feet, and which
# piece that is, if it is laid out by hand: see `laid`.)
LAID = bm.loops.layers.float_vector.new("laid")
_pieces_laid = [0]
# (A face that lends its light to what lies on it, by number; and which one
# a face has its light of: see `lends`.)
HOST = bm.faces.layers.int.new("host")
LENT = bm.faces.layers.int.new("lent")
_hosts = [0]


class group:
    """What is built inside is one of the room's groups (1 to 31): things
    the game can leave out, a group at a time (what a man has in his stall,
    when the stall is nobody's). A point's group is in its eighth byte."""

    def __init__(self, n):
        assert 1 <= n <= 31
        self.n = n

    def __enter__(self):
        for f in bm.faces:
            if f[GROUP] == 0:
                f[GROUP] = -1

    def __exit__(self, *a):
        for f in bm.faces:
            if f[GROUP] == 0:
                f[GROUP] = self.n


def face(pts, mat, toward=None, normal=None, uvs=None):
    """A face of the points (each a 3-tuple), turned to face `toward` (a
    point) or along `normal`."""
    vs = [bm.verts.new(p) for p in pts]
    f = bm.faces.new(vs)
    f.material_index = MAT_ID[mat]
    f.normal_update()
    want = None
    if normal is not None:
        want = Vector(normal)
    elif toward is not None:
        c = sum((Vector(p) for p in pts), Vector()) / len(pts)
        want = Vector(toward) - c
    if want is not None and f.normal.dot(want) < 0:
        f.normal_flip()
    if uvs is not None:
        by = dict(zip(vs, uvs))
        for loop in f.loops:
            loop[UV].uv = by[loop.vert]
    return f


def new_laid():
    """A piece of the lightmap laid out by hand (see `laid`): its number."""
    _pieces_laid[0] += 1
    return _pieces_laid[0]


def laid(f, piece, at):
    """The face's place on a piece of the lightmap of its own, `at`
    where on it, in feet, each of its corners in the room is. What is round
    and small - a window's bezel - is cut to slivers by the unwrap, a texel
    wide, and its light with it; laid out whole it is one."""
    for loop in f.loops:
        u, v = at[min(at, key=lambda co: (Vector(co) - loop.vert.co).length_squared)]
        loop[LAID] = (u, v, piece)


def lends(f):
    """THIN THINGS ON A FLAT ONE - a stripe on a floor, a line of molding, a
    picture on a wall - have less than a texel of the lightmap to themselves
    and leave the dark they lie on in the face under them. So the face lends
    them its own light: they are not in the bake at all, and take what falls
    on the face where they are. Gives its number, for `on`."""
    _hosts[0] += 1
    f[HOST] = _hosts[0]
    return _hosts[0]


def on(host, *faces):
    """Faces lying on that one, lit as it is there."""
    for f in faces:
        f[LENT] = host


def set_uvs(f, by_vert):
    for loop in f.loops:
        loop[UV].uv = by_vert(loop.vert.co)


def box(c, size, mat, rot=None, bevel=0.0, segments=3, mats=None):
    """A box of `size` (x, y, z) about `c`, turned by `rot` (a 3x3 Matrix),
    its edges rounded by `bevel` - `mats` by side (top, bottom, side) if
    they differ."""
    m = Matrix.Translation(Vector(c))
    if rot is not None:
        m = m @ rot.to_4x4()
    m = m @ Matrix.Diagonal((size[0], size[1], size[2], 1.0))
    made = bmesh.ops.create_cube(bm, size=1.0, matrix=m)
    vs = made["verts"]
    # (In the order they were made, so the same mesh comes of every run:
    # the baked light is kept by a stamp of it - see export_room.)
    fs = list(dict.fromkeys(f for v in vs for f in v.link_faces))
    up = (rot or Matrix.Identity(3)) @ Vector((0, 0, 1))
    for f in fs:
        f.normal_update()
        if mats:
            d = f.normal.dot(up)
            f.material_index = MAT_ID[mats.get("top" if d > 0.7 else "bottom" if d < -0.7 else "side", mat)]
        else:
            f.material_index = MAT_ID[mat]
    if bevel > 0:
        es = list(dict.fromkeys(e for f in fs for e in f.edges))
        out = bmesh.ops.bevel(
            bm,
            geom=es + vs,
            offset=bevel,
            offset_type="OFFSET",
            segments=segments,
            profile=0.5,
            affect="EDGES",
            clamp_overlap=True,
        )
        for f in out.get("faces", []):
            f.normal_update()
            if mats:
                d = f.normal.dot(up)
                f.material_index = MAT_ID[mats.get("top" if d > 0.5 else "bottom" if d < -0.5 else "side", mat)]
            else:
                f.material_index = MAT_ID[mat]
    return vs


def cylinder(c, r, h, mat, n=16, axis=(0, 0, 1), cap=True, r2=None):
    a = Vector(axis).normalized()
    rot = a.to_track_quat("Z", "Y").to_matrix().to_4x4()
    m = Matrix.Translation(Vector(c)) @ rot
    made = bmesh.ops.create_cone(bm, cap_ends=cap, segments=n, radius1=r, radius2=r if r2 is None else r2, depth=h, matrix=m)
    for f in {f for v in made["verts"] for f in v.link_faces}:
        f.material_index = MAT_ID[mat]
    return made["verts"]


def ring(c, r0, r1, mat, n=20, normal=(0, 0, -1)):
    """A flat ring (a disc if r0 is 0) about c, facing `normal`."""
    nrm = Vector(normal).normalized()
    a = nrm.orthogonal().normalized()
    b = nrm.cross(a)
    C = Vector(c)
    for i in range(n):
        t0, t1 = 2 * math.pi * i / n, 2 * math.pi * (i + 1) / n
        p = lambda r, t: tuple(C + a * (r * math.cos(t)) + b * (r * math.sin(t)))
        if r0 <= 0:
            face([tuple(C), p(r1, t0), p(r1, t1)], mat, normal=nrm)
        else:
            face([p(r0, t0), p(r1, t0), p(r1, t1), p(r0, t1)], mat, normal=nrm)


def tube(pts, r, mat, n=8):
    """A round bar through the points (a hanger rod, a chair's arm)."""
    for a, b in zip(pts, pts[1:]):
        A, B = Vector(a), Vector(b)
        d = B - A
        cylinder(tuple((A + B) / 2), r, d.length, mat, n=n, axis=tuple(d), cap=False)


def rounded_rect(cx, cz, w, h, r, n=6):
    """Its edge (x, z), counterclockwise, n points a corner."""
    pts = []
    corners = [(cx + w / 2 - r, cz + h / 2 - r, 0), (cx - w / 2 + r, cz + h / 2 - r, 90), (cx - w / 2 + r, cz - h / 2 + r, 180), (cx + w / 2 - r, cz - h / 2 + r, 270)]
    for x, z, a0 in corners:
        for i in range(n):
            t = math.radians(a0 + 90 * i / (n - 1))
            pts.append((x + r * math.cos(t), z + r * math.sin(t)))
    return pts


def facing(n, up=(0, 0, 1)):
    """The turn that puts z along n and y up it (as near as it can be)."""
    z = Vector(n).normalized()
    x = Vector(up).cross(z).normalized()
    return Matrix((x, z.cross(x), z)).transposed()


# THINGS THAT ARE NOT BOXES: a skin over a row of rings, a shape turned round
# an axis, a stuffed pad, a cloth hung over something, and what a team
# leaves lying about - its shoes, its bags, its tape.
def loft(rings, mat, caps=(True, True), closed=True, mats=None, mat_of=None):
    """A skin over `rings` (each as many points, one after the next in the
    same order), its ends closed or not; `mats`: a material for each band;
    `mat_of(k, i)`: for each face of it, the i-th round band k."""
    vs = [[bm.verts.new(tuple(p)) for p in r] for r in rings]
    n = len(vs[0])
    made = []
    for k, (a, b) in enumerate(zip(vs, vs[1:])):
        for i in range(n if closed else n - 1):
            j = (i + 1) % n
            f = bm.faces.new((a[i], a[j], b[j], b[i]))
            f.material_index = MAT_ID[mat_of(k, i) if mat_of else mats[k] if mats else mat]
            made.append(f)
    for ring_, on in ((vs[0], caps[0]), (vs[-1], caps[1])):
        if on:
            f = bm.faces.new(ring_)
            f.material_index = MAT_ID[mat]
            made.append(f)
    if closed and all(caps):
        bmesh.ops.recalc_face_normals(bm, faces=made)
    return made


def lathe(c, profile, mat, n=16, axis=(0, 0, 1), mats=None, caps=(True, True)):
    """A shape turned round an axis through c: `profile`, (how far out, how
    far up) from its foot to its top; `mats`, each band's own."""
    A = Vector(axis).normalized()
    a = A.orthogonal().normalized()
    b = A.cross(a)
    C = Vector(c)
    rings = [[C + A * z + (a * math.cos(t) + b * math.sin(t)) * max(r, 1e-3) for t in (2 * math.pi * i / n for i in range(n))] for r, z in profile]
    return loft(rings, mat, caps=caps, mats=mats)


def torus(c, r0, r1, mat, n=24, m=6, normal=(0, 0, 1)):
    """A ring r0 across to its middle, r1 thick."""
    return lathe(c, [(r0 + r1 * math.cos(t), r1 * math.sin(t)) for t in (2 * math.pi * k / m for k in range(m + 1))], mat, n=n, axis=normal, caps=(False, False))


def pad(c, size, mat, rot=None, r=0.12, puff=0.08, corner=3, piping=None, back=False, flat=0.12):
    """A stuffed pad: a box of `size` with round edges (`r`), its top drawn
    up by `puff` in the middle (its back too: `back`), as much of it as
    `flat` level there; a bead round its seam."""
    w, d, h = size
    M = rot or Matrix.Identity(3)
    C = Vector(c)
    r = min(r, w / 2.1, d / 2.1)
    e = min(r, h / 2) * 0.96

    def edge(inset, z):
        # (Over its edge, rounder the further in: no crease to its corners.)
        rr = max(r - inset, 0.004) if inset <= e else min(min(w, d) / 2 - inset, r + inset * 0.9) * 0.98
        return [C + M @ Vector((x, y, z)) for x, y in rounded_rect(0, 0, w - 2 * inset, d - 2 * inset, rr, n=corner)]

    m = min(w, d) / 2
    top = [(0.0, h / 2 - e), (e * 0.3, h / 2 - e * 0.3), (e, h / 2)]
    top += [(e + (m - e) * (1 - flat) * k, h / 2 + puff * math.sin(math.pi / 2 * k)) for k in ((0.35, 0.7, 1) if puff > 0.03 else (0.6,))]
    low = [(i, -z) for i, z in (top if back else top[:3])]
    made = loft([edge(i, z) for i, z in reversed(low)] + [edge(i, z) for i, z in top], mat)
    if piping:
        pts = edge(-0.01, h / 2 - e)
        tube([tuple(p) for p in pts + pts[:1]], 0.022, piping, n=5)
    return made


def pad_face(c, size, mat, rot=None, r=None):
    """A flat picture of the logo on a pad's top, over its middle."""
    M = rot or Matrix.Identity(3)
    C = Vector(c)
    return panel(tuple(C), tuple(M @ Vector((0, 0, 1))), tuple(M @ Vector((0, 1, 0))), size[0], size[1], mat, r, logo=r is None)


def seat_back(at, W, rows, front, mat, mat_of=None):
    """A seat's back, stuffed: `front`, its face from one side to the other
    (how far across, of its half width W; how far out), laid row over row -
    `rows`, (how high, how far out, how wide, how thick, how deep its shape
    is there) - and closed behind. `at(u, v, z)`: its own frame (out of its
    face, across, up). mat_of(k, i): between rows k and k + 1, the i-th
    strip across, the last four its back."""
    return loft([[at(u + d * deep, v * W * wide, z) for v, d in front] + [at(u - thick, W * wide * 0.86, z), at(u - thick - 0.03, 0, z), at(u - thick, -W * wide * 0.86, z)] for z, u, wide, thick, deep in rows], mat, mat_of=mat_of)


def seat_pan(at, W, rows, top, mat, mat_of=None):
    """Its cushion: `top`, its shape across; `rows` from its back to its
    front, (how far forward, how high, how far down it goes)."""
    return loft([[at(u, v * W, z0 + z) for v, z in top] + [at(u, W * 0.9, z0 + low), at(u, -W * 0.9, z0 + low)] for u, z0, low in rows], mat, mat_of=mat_of)


def folded(c, size, mat, rot=None, folds=2):
    """A towel or a shirt folded: a soft slab, its fold round at the front."""
    w, d, h = size
    M = rot or Matrix.Identity(3)
    C = Vector(c)
    each = h / folds
    for k in range(folds):
        z = -h / 2 + each * (k + 0.5)
        prof = [(-d / 2, -each * 0.46), (d * 0.42, -each * 0.48), (d / 2, -each * 0.22), (d / 2, each * 0.22), (d * 0.42, each * 0.48), (-d / 2, each * 0.46)]
        loft([[C + M @ Vector((x, y * k_, z + zz)) for y, zz in prof] for x, k_ in ((-w / 2, 0.97), (w / 2, 0.97))], mat)


def tape_roll(c, mat, r=0.13, h=0.13, axis=(0, 0, 1), n=12):
    """A roll of athletic tape: its hole, its wound side."""
    lathe(c, [(r * 0.5, 0), (r, 0), (r, h), (r * 0.5, h), (r * 0.5, 0)], mat, n=n, axis=axis, caps=(False, False))


def shoe(c, yaw, mat, sole="soleWhite", size=1.0, accent=None, left=False):
    """A basketball shoe (its toe along yaw, its heel at c): the sole, the
    upper drawn in from the toe to its collar, its tongue."""
    R = Matrix.Rotation(yaw, 3, "Z") @ Matrix.Scale(size, 3)
    C = Vector(c)
    side = -1 if left else 1
    # (Along it: how far, how wide each side of its line, how high, the
    # line's own bend.)
    shape = [(-0.02, 0.10, 0.36), (0.08, 0.145, 0.47), (0.26, 0.15, 0.44), (0.42, 0.155, 0.33), (0.6, 0.175, 0.245), (0.8, 0.18, 0.19), (0.94, 0.15, 0.15), (1.02, 0.07, 0.10)]

    def cut(x, w, z0, z1, top):
        bend = 0.05 * side * math.sin(min(1, max(0, x)) * math.pi * 0.9)
        prof = [(-1, 0), (-1.02, 0.3), (-0.86, 0.72), (-top, 1), (top, 1), (0.86, 0.72), (1.02, 0.3), (1, 0)]
        return [C + R @ Vector((x, bend + w * a, z0 + (z1 - z0) * b)) for a, b in prof]

    loft([cut(x * 1.0, w * 1.06, 0.0, 0.1, 0.98) for x, w, _ in shape], sole)
    top = [0.45, 0.42, 0.4, 0.42, 0.5, 0.5, 0.45, 0.4]
    ms = [mat] * 7
    if accent:
        ms[0] = ms[4] = accent
    loft([cut(x, w, 0.09, h, t) for (x, w, h), t in zip(shape, top)], mat, mats=ms)
    # (The hole for his foot, dark, and the tongue up out of it.)
    face([tuple(C + R @ Vector(p)) for p in ((0.03, -0.055, 0.46), (0.3, -0.06, 0.44), (0.3, 0.06, 0.44), (0.03, 0.055, 0.46))], "soleDark", normal=(0, 0, 1))
    loft([[C + R @ Vector((x, y, z)) for y in (-0.055, 0.055)] + [C + R @ Vector((x + 0.03, y, z)) for y in (0.055, -0.055)] for x, z in ((0.44, 0.33), (0.31, 0.47), (0.27, 0.55))], mat)


def shoes(c, yaw, mat, gap=0.36, **how):
    """A pair, side by side, one a little ahead of the other."""
    R = Matrix.Rotation(yaw, 3, "Z")
    C = Vector(c)
    for s in (-1, 1):
        shoe(tuple(C + R @ Vector((0.05 * s, s * gap / 2, 0))), yaw + 0.09 * s, mat, left=s > 0, **how)


def duffel(c, yaw, mat, strap, size=(2.0, 1.0, 0.95), end=None):
    """A soft bag lying full, its straps over it, a zip along its top."""
    R = Matrix.Rotation(yaw, 3, "Z")
    C = Vector(c)
    l, w, h = size
    n = 12

    def ring_(x, k):
        out = []
        for i in range(n):
            t = 2 * math.pi * (i + 0.5) / n
            y, z = math.cos(t), math.sin(t)
            # (Square under, round over: it lies on the floor.)
            y = math.copysign(abs(y) ** 0.75, y)
            z = math.copysign(abs(z) ** (0.45 if z < 0 else 0.85), z)
            out.append(C + R @ Vector((x, y * w / 2 * k, h / 2 + z * h / 2 * (k if z > 0 else 1.0))))
        return out

    loft([ring_(x * l / 2, k) for x, k in ((-1.0, 0.8), (-0.93, 0.95), (-0.5, 1.03), (0, 0.97), (0.5, 1.03), (0.93, 0.95), (1.0, 0.8))], mat, mats=[end or mat] + [mat] * 4 + [end or mat])
    for x in (-0.24, 0.24):
        pts = []
        for i in range(9):
            t = math.pi * (0.02 + 0.96 * i / 8)
            pts.append(tuple(C + R @ Vector((x * l, math.cos(t) * w * 0.52, h * (0.5 + 0.53 * math.sin(t))))))
        for a, b in zip(pts, pts[1:]):
            A, B = Vector(a), Vector(b)
            X = R @ Vector((0.06, 0, 0))
            face([tuple(A - X), tuple(A + X), tuple(B + X), tuple(B - X)], strap, toward=tuple(2 * (A + B) / 2 - C))
    loop_ = [tuple(C + R @ Vector((-0.24 * l + 0.48 * l * i / 6, 0.16 * w, h + 0.03 + 0.3 * math.sin(math.pi * i / 6)))) for i in range(7)]
    tube(loop_, 0.03, strap, n=5)
    tube([tuple(C + R @ Vector((x * l, 0, h * 1.0))) for x in (-0.42, 0.42)], 0.018, "zip", n=4)


def pull(c, out, along, mat, long=0.42, reach=0.09, r=0.022):
    """A bent bar to pull a door or a drawer by: off the face along `out`,
    its length along `along`."""
    C, O, A = Vector(c), Vector(out).normalized() * reach, Vector(along).normalized() * long / 2
    tube([tuple(C - A), tuple(C - A + O), tuple(C + A + O), tuple(C + A)], r, mat, n=5)


# THE PICTURES IN IT, painted by the game when it draws it: a nameplate, a
# jersey on its hanger, a board on the wall - each a slot of the room's
# atlas (ATLAS px), its kind and which one of them it is. A face of the
# "pic" material shows its slot's picture: picture(f, slot, corners).
ATLAS = [2048, 1024]
SLOTS = []
_shelf = {"x": 0, "y": 0, "h": 0}


def slot(kind, index, w, h):
    """A place in the atlas w x h px for a picture of this kind (its
    index-th): shelves left to right, top to bottom."""
    s = _shelf
    if s["x"] + w > ATLAS[0]:
        s["x"], s["y"], s["h"] = 0, s["y"] + s["h"] + 2, 0
    assert s["y"] + h <= ATLAS[1], "the atlas is full"
    r = {"kind": kind, "index": index, "x": s["x"], "y": s["y"], "w": w, "h": h}
    s["x"] += w + 2
    s["h"] = max(s["h"], h)
    SLOTS.append(r)
    return r


PIC_KINDS = ["nameplate", "jersey", "board", "banner", "screen", "plate", "sheet", "backdrop", "skirt", "mural"]


def picture(f, r, at):
    """Face f shows slot r: `at(co)` is where a point of it is on the
    picture, (0, 0) its top left to (1, 1) its bottom right."""
    W, H = ATLAS

    def uv(co):
        s, t = at(co)
        return ((r["x"] + s * r["w"]) / W, 1 - (r["y"] + t * r["h"]) / H)

    set_uvs(f, uv)

# A ROOM WITH WALLS (a gym, an office - built in the game's own feet: x, and
# the game's y across, which is Blender's turned round).
def P(x, gy, z):
    """Blender's place for a point of the game's (its y turned round)."""
    return (x, -gy, z)


def beam(a, b, w, mat, h=None, ends=True):
    """A square bar w across (h high, if not) from a to b, its ends closed
    or - where they are in what it is joined to - not."""
    A, B = Vector(a), Vector(b)
    d = B - A
    rot = d.to_track_quat("X", "Z").to_matrix()
    if ends:
        box(tuple((A + B) / 2), (d.length, w, h or w), mat, rot=rot)
        return
    y, z = rot @ Vector((0, w / 2, 0)), rot @ Vector((0, 0, (h or w) / 2))
    c = [y + z, z - y, -y - z, y - z]
    for i in range(4):
        p, q = c[i], c[(i + 1) % 4]
        face([tuple(A + p), tuple(B + p), tuple(B + q), tuple(A + q)], mat, normal=tuple(p + q))


class Run:
    """A wall, from a to b (x, the game's y), `inside` a point of the room
    it is a wall of: `at` so far out from it into the room, so far along it
    from its middle (to the right, seen from inside), so high."""

    def __init__(self, a, b, inside=(0.0, 0.0)):
        A, B = Vector((a[0], -a[1], 0)), Vector((b[0], -b[1], 0))
        self.L = (B - A).length
        self.mid = (A + B) / 2
        d = (B - A).normalized()
        n = Vector((-d.y, d.x, 0))
        if n.dot(Vector((inside[0], -inside[1], 0)) - self.mid) < 0:
            n = -n
        self.N = n
        self.D = Vector((0, 0, 1)).cross(n)
        self.R = Matrix((self.N, self.D, Vector((0, 0, 1)))).transposed()
        self.angle = math.atan2(n.y, n.x)

    def at(self, u, v, z):
        return tuple(self.mid + self.N * u + self.D * v + Vector((0, 0, z)))

    def quad(self, u, v0, v1, z0, z1, mat):
        return face([self.at(u, v0, z0), self.at(u, v1, z0), self.at(u, v1, z1), self.at(u, v0, z1)], mat, normal=tuple(self.N))

    def pic(self, u, v, z, w, h, mat, r):
        """A picture w x h on it, its middle at (v, z): slot r."""
        f = self.quad(u, v - w / 2, v + w / 2, z - h / 2, z + h / 2, mat)
        base = Vector(self.at(u, v, z))

        def at(co):
            p = Vector(co) - base
            return ((p.dot(self.D) + w / 2) / w, (h / 2 - p.z) / h)

        if r is None:
            # (The logo: all of it, the right way up.)
            set_uvs(f, lambda co: (at(co)[0], 1 - at(co)[1]))
        else:
            picture(f, r, at)
        return f


# ---- what several rooms have in them -------------------------------------
def panel(c, n, up, w, h, mat, r=None, logo=False):
    """A flat picture w x h about c, facing along n, `up` its top's way:
    slot r of the atlas on it (or all of the logo), the right way round for
    whoever looks at it."""
    C, N, U = Vector(c), Vector(n).normalized(), Vector(up).normalized()
    R_ = (-N).cross(U).normalized()
    tl, tr = C - R_ * (w / 2) + U * (h / 2), C + R_ * (w / 2) + U * (h / 2)
    br, bl = C + R_ * (w / 2) - U * (h / 2), C - R_ * (w / 2) - U * (h / 2)
    st = [(0, 0), (1, 0), (1, 1), (0, 1)]
    if logo or r is None:
        uvs = [(s, 1 - t) for s, t in st]
    else:
        W_, H_ = ATLAS
        uvs = [((r["x"] + s * r["w"]) / W_, 1 - (r["y"] + t * r["h"]) / H_) for s, t in st]
    return face([tuple(tl), tuple(tr), tuple(br), tuple(bl)], mat, normal=tuple(N), uvs=uvs)


def bottle(c, h=0.62, r=0.105):
    C = Vector(c)
    cylinder(tuple(C + Vector((0, 0, h * 0.4))), r, h * 0.8, "bottle", n=8)
    cylinder(tuple(C + Vector((0, 0, h * 0.86))), r * 0.5, h * 0.12, "bottle", n=8, r2=r * 0.42)
    cylinder(tuple(C + Vector((0, 0, h * 0.96))), r * 0.45, h * 0.08, "bottleCap", n=8)


def water_bottle(c, label="label", h=0.66, r=0.105, turn=0.0):
    """A half-litre bottle of water stood at c: its foot, waist and rounded
    shoulder, a paper label round the middle of it, its cap on."""
    prof = [(0.8, 0), (1, 0.03), (0.98, 0.29), (0.955, 0.32), (0.955, 0.6), (1, 0.65), (0.94, 0.76), (0.68, 0.86), (0.35, 0.93)]
    mats = ["bottle"] * (len(prof) - 1)
    mats[3] = label
    lathe(c, [(r * a, h * z) for a, z in prof], "bottle", n=12, mats=mats)
    lathe(tuple(Vector(c) + Vector((0, 0, h * 0.925))), [(r * 0.42, 0), (r * 0.4, h * 0.07)], "bottleCap", n=10)


def table_mic(c, toward, neck=0.42):
    """A hand microphone in a clip on a table stand at c, tipped up toward a
    point (the chin of whoever is at it): the stand's weighted foot, the
    team's flag round the microphone under its ball of mesh."""
    C = Vector(c)
    lathe(c, [(0.225, 0), (0.22, 0.03), (0.17, 0.055), (0.03, 0.1)], "mic", n=18)
    top = C + Vector((0, 0, neck))
    d = (Vector(toward) - top).normalized()
    side = d.cross(Vector((0, 0, 1))).normalized()
    up = side.cross(d).normalized()
    tube([tuple(C + Vector((0, 0, 0.08))), tuple(top - Vector((0, 0, 0.06)))], 0.02, "steel", n=6)
    # The clip it sits in, and the microphone itself, from its tail.
    box(tuple(top - up * 0.03), (0.16, 0.11, 0.1), "mic", rot=Matrix((d, side, up)).transposed(), bevel=0.02, segments=1)
    tail = top - d * 0.16 + up * 0.03
    lathe(tuple(tail), [(0.03, 0), (0.042, 0.02), (0.045, 0.2), (0.062, 0.53)], "mic", n=10, axis=tuple(d))
    lathe(tuple(tail + d * 0.53), [(0.066, 0), (0.088, 0.045), (0.09, 0.09), (0.07, 0.147), (0.035, 0.176)], "grilleMic", n=12, axis=tuple(d))
    # Its flag: square on to the microphone, the logo on its four faces.
    fc = tail + d * 0.36
    W, L = 0.2, 0.2
    R = Matrix((d, side, up)).transposed()
    box(tuple(fc), (L, W, W), "micFlag", rot=R, bevel=0.018, segments=1)
    for n in (up, -up):
        panel(tuple(fc + n * (W / 2 + 0.002)), tuple(n), tuple(d), 0.17, 0.17, "micFlag", None, logo=True)
    for n in (side, -side):
        panel(tuple(fc + n * (W / 2 + 0.002)), tuple(n), tuple(d), 0.17, 0.17, "micFlag", None, logo=True)


def left_recording(at, rng, spread, n):
    """The reporters' phones and recorders, left on a table recording: `n`
    of them round `at` (its top), `spread` either way."""
    kept = []
    for _ in range(n * 12):
        if len(kept) == n:
            break
        x, y = rng.uniform(-spread[0], spread[0]), rng.uniform(-spread[1], spread[1])
        if any(abs(x - a) < 0.34 and abs(y - b) < 0.5 for a, b in kept):
            continue
        kept.append((x, y))
        R = Matrix.Rotation(math.pi / 2 + rng.uniform(-0.6, 0.6), 3, "Z")
        c = Vector(at) + Vector((x, y, 0))
        if rng.random() < 0.3:
            box(tuple(c + Vector((0, 0, 0.03))), (0.36, 0.13, 0.06), "recorder", rot=R, bevel=0.015, segments=1)
            box(tuple(c + R @ Vector((0.05, 0, 0.061))), (0.13, 0.09, 0.004), "phoneGlass", rot=R)
        else:
            box(tuple(c + Vector((0, 0, 0.014))), (0.49, 0.24, 0.028), "phone", rot=R, bevel=0.01, segments=1)
            box(tuple(c + Vector((0, 0, 0.0285))), (0.455, 0.21, 0.004), "phoneGlass", rot=R)


def cup(c, lid=True):
    C = Vector(c)
    cylinder(tuple(C + Vector((0, 0, 0.21))), 0.115, 0.42, "cup", n=10, r2=0.15)
    if lid:
        cylinder(tuple(C + Vector((0, 0, 0.44))), 0.155, 0.05, "cupLid", n=10)


def exec_chair(x, gy, yaw, rng, spots, seat_z=1.6, z0=0.0, kind="chair"):
    """A high-backed leather chair on five casters, turned `yaw` (Blender's:
    0 along x), whoever sits in it over (x, gy) - on a floor z0 high (a
    riser's): his spot of `kind` added to `spots`."""
    SEAT_Z = seat_z
    c = Vector(P(x, gy, z0))
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(c + R @ Vector((a, b, z)))
    spin = rng.uniform(0, 2 * math.pi)
    for k in range(5):
        a = spin + k * 2 * math.pi / 5
        d = Vector((math.cos(a), math.sin(a), 0))
        hub = c + R @ Vector((0.05, 0, 0))
        tube([tuple(hub + Vector((0, 0, 0.34))), tuple(hub + d * 1.05 + Vector((0, 0, 0.22)))], 0.055, "chairFrame", n=6)
        cylinder(tuple(hub + d * 1.05 + Vector((0, 0, 0.1))), 0.1, 0.1, "caster", n=8, axis=(d.y, -d.x, 0))
    cylinder(L(0.05, 0, 0.8), 0.07, 0.95, "chairFrame", n=8)
    box(L(0.05, 0, 1.22), (0.8, 0.9, 0.12), "caster", rot=R)
    box(L(0.1, 0, SEAT_Z - 0.16), (1.65, 1.62, 0.32), "chair", rot=R, bevel=0.1, segments=2)
    # The back, leant back: two pads of it, the top one the head's.
    tilt = R @ Matrix.Rotation(-math.radians(13), 3, "Y")
    B = lambda a, b, z: tuple(c + R @ Vector((-0.74, 0, SEAT_Z - 0.05)) + tilt @ Vector((a, b, z)))
    box(B(0, 0, 0.95), (0.28, 1.62, 1.75), "chair", rot=tilt, bevel=0.1, segments=2)
    box(B(0.02, 0, 2.08), (0.3, 1.5, 0.62), "chair", rot=tilt, bevel=0.12, segments=2)
    box(B(-0.1, 0, 0.1), (0.12, 0.5, 0.6), "caster", rot=tilt)
    # Its arms: a loop of metal each side, a pad on top.
    for y in (-0.9, 0.9):
        tube([L(-0.35, y, SEAT_Z - 0.2), L(-0.3, y, SEAT_Z + 0.62), L(0.5, y, SEAT_Z + 0.62), L(0.55, y, SEAT_Z - 0.2)], 0.045, "chairFrame", n=6)
        box(L(0.1, y, SEAT_Z + 0.68), (0.95, 0.2, 0.08), "chair", rot=R, bevel=0.03, segments=1)
    spots.append({"x": c.x, "y": c.y, "z": z0 + SEAT_Z, "angle": yaw, "kind": kind})
    return c, R


def folding_chair(c, yaw, seat_z=1.6, corner=4, n=6):
    """A padded folding chair (its seat over c, facing along yaw): a frame of
    two hoops crossed, its seat and its back vinyl, stuffed. (`corner`, `n`:
    how round its pads' corners and its pipes are - less where there are rows
    of them, seen from further off; no corner, plain blocks.)"""
    C = Vector(c)
    R = Matrix.Rotation(yaw, 3, "Z")
    P = lambda x, y, z: tuple(C + R @ Vector((x, y, z + seat_z - 1.6)))
    G = lambda x, y, z: tuple(C + R @ Vector((x, y, z)))
    # (The back's hoop, down to the front feet; the seat's, down to the
    # back ones; a bar across each at the floor.)
    for y in (-0.7, 0.7):
        tube([G(0.82, y, 0.03), P(-0.52, y, 1.62), P(-0.72, y, 2.3), P(-0.86, y, 2.86), P(-0.89, y * 0.84, 3.05)], 0.045, "chairFrame", n=n)
        tube([G(-0.88, y * 0.88, 0.03), P(0.5, y * 0.88, 1.42)], 0.045, "chairFrame", n=n)
    tube([P(-0.89, -0.59, 3.05), P(-0.89, 0.59, 3.05)], 0.045, "chairFrame", n=n)
    tube([G(0.72, -0.7, 0.15), G(0.72, 0.7, 0.15)], 0.03, "chairFrame", n=min(n, 5))
    tube([G(-0.76, -0.62, 0.15), G(-0.76, 0.62, 0.15)], 0.03, "chairFrame", n=min(n, 5))
    up = R @ Vector((-0.24, 0, 1))
    if not corner:
        box(P(0.02, 0, 1.49), (1.42, 1.3, 0.17), "chair", rot=R, bevel=0.05, segments=1)
        box(P(-0.72, 0, 2.55), (1.36, 0.92, 0.15), "chair", rot=facing(R @ Vector((1, 0, 0.24)), up), bevel=0.05, segments=1)
        return
    pad(P(0.02, 0, 1.49), (1.42, 1.3, 0.17), "chair", rot=R, r=0.2, puff=0.04 if corner > 3 else 0.03, corner=corner)
    pad(P(-0.72, 0, 2.55), (1.36, 0.92, 0.15), "chair", rot=facing(R @ Vector((1, 0, 0.24)), up), r=0.16, puff=0.05 if corner > 3 else 0.03, corner=corner, back=corner > 3)


def finish(name):
    """The mesh, made one object: its pieces' points where they meet made
    one, so the lightmap's islands are whole walls, not each face alone."""
    bmesh.ops.remove_doubles(bm, verts=bm.verts, dist=0.002)
    bm.normal_update()
    me = bpy.data.meshes.new(name)
    bm.to_mesh(me)
    bm.free()
    # (Smooth where the game draws it smooth: the light baked on it would
    # show its faces otherwise. See roomfile.py corner_ways.)
    me.calc_loop_triangles()
    lt = me.loop_triangles
    tris = np.zeros(len(lt) * 3, dtype=np.int32)
    lt.foreach_get("vertices", tris)
    loops = np.zeros(len(lt) * 3, dtype=np.int32)
    lt.foreach_get("loops", loops)
    co = np.zeros(len(me.vertices) * 3, dtype=np.float32)
    me.vertices.foreach_get("co", co)
    ways = roomfile.corner_ways(np.round(co.reshape(-1, 3) * 4096).astype(np.int64), tris.reshape(-1, 3))
    of = np.zeros((len(me.loops), 3))
    np.add.at(of, loops, ways.reshape(-1, 3))
    of /= np.maximum(np.linalg.norm(of, axis=1), 1e-9)[:, None]
    me.polygons.foreach_set("use_smooth", np.ones(len(me.polygons), dtype=bool))
    # (Blender keeps one way for all of a point's corners but where a sharp
    # edge parts them: every edge the two faces at it don't agree along is
    # one, or a floor is lit as half a wall.)
    n = len(me.loops)
    edge, vert = np.zeros(n, dtype=np.int32), np.zeros(n, dtype=np.int32)
    me.loops.foreach_get("edge_index", edge)
    me.loops.foreach_get("vertex_index", vert)
    after = np.arange(1, n + 1)
    starts = np.zeros(len(me.polygons), dtype=np.int32)
    totals = np.zeros(len(me.polygons), dtype=np.int32)
    me.polygons.foreach_get("loop_start", starts)
    me.polygons.foreach_get("loop_total", totals)
    after[starts + totals - 1] = starts
    # (Each edge's way at its lower end and its higher, from each face.)
    low = np.where((vert < vert[after])[:, None], of, of[after])
    high = np.where((vert < vert[after])[:, None], of[after], of)
    by = np.argsort(edge, kind="stable")
    e = edge[by]
    first = np.flatnonzero(np.r_[True, e[1:] != e[:-1]])
    count = np.diff(np.r_[first, n])
    sharp = np.ones(len(me.edges), dtype=bool)
    two = first[count == 2]
    p, q = by[two], by[two + 1]
    alike = np.minimum((low[p] * low[q]).sum(axis=1), (high[p] * high[q]).sum(axis=1)) > 0.9998
    sharp[e[two]] = ~alike
    me.edges.foreach_set("use_edge_sharp", sharp)
    me.normals_split_custom_set(of.tolist())
    obj = bpy.data.objects.new(name, me)
    scene.collection.objects.link(obj)
    print(name, len(me.vertices), "verts", sum(len(p.vertices) - 2 for p in me.polygons), "tris")
    return obj


def materials(obj, team=None):
    """Blender's materials for it: a team's colors (`team`, by name) on
    what is the team's, for the pictures."""
    team = team or {}
    for name, alb, rough, emit in MATS:
        m = bpy.data.materials.new(name)
        m.use_nodes = True
        nt = m.node_tree
        b = nt.nodes["Principled BSDF"]
        b.inputs["Base Color"].default_value = hexrgb(team.get(name, alb) if PREVIEW else alb)
        b.inputs["Roughness"].default_value = rough
        if emit:
            col = team.get(name, emit[0]) if name in team else emit[0]
            b.inputs["Emission Color"].default_value = hexrgb(col)
            b.inputs["Emission Strength"].default_value = emit[1] if PREVIEW else 0.0
        obj.data.materials.append(m)


# THE LIGHTS. (Blender takes a unit for a meter, and these are feet: a
# light's power goes as the square of the distances it lights.)
FT2 = (1 / 0.3048) ** 2
COVE = []


def area(name, at, size, power, color, rot, cove=False):
    power *= FT2
    l = bpy.data.lights.new(name, "AREA")
    l.shape = "RECTANGLE"
    l.size, l.size_y = size
    l.energy = power
    l.color = color
    o = bpy.data.objects.new(name, l)
    o.location = at
    o.rotation_euler = rot
    scene.collection.objects.link(o)
    if cove:
        COVE.append(o)
    return o


def spot(name, at, power, size_deg, color, blend=0.6, radius=0.05, cove=False, rot=None):
    power *= FT2
    l = bpy.data.lights.new(name, "SPOT")
    l.energy = power
    l.spot_size = math.radians(size_deg)
    l.spot_blend = blend
    l.color = color
    l.shadow_soft_size = radius
    o = bpy.data.objects.new(name, l)
    o.location = at
    if rot is not None:
        o.rotation_euler = rot
    scene.collection.objects.link(o)
    if cove:
        COVE.append(o)
    return o


def point(name, at, power, color, radius=0.1, cove=False):
    power *= FT2
    l = bpy.data.lights.new(name, "POINT")
    l.energy = power
    l.color = color
    l.shadow_soft_size = radius
    o = bpy.data.objects.new(name, l)
    o.location = at
    scene.collection.objects.link(o)
    if cove:
        COVE.append(o)
    return o


def world(color, strength=1.0):
    w = bpy.data.worlds.new("world")
    w.use_nodes = True
    w.node_tree.nodes["Background"].inputs["Color"].default_value = (*color, 1)
    w.node_tree.nodes["Background"].inputs["Strength"].default_value = strength
    scene.world = w
    scene.render.engine = "CYCLES"
    scene.cycles.device = "CPU"
    scene.view_settings.view_transform = "AgX"
    try:
        scene.view_settings.look = "AgX - Medium High Contrast"
    except Exception:
        pass


# THE PICTURES, to put by the photos: name -> (at, look at, field of view).
def previews(cams, prefix):
    if not PREVIEW:
        return
    scene.cycles.samples = int(os.environ.get("SAMPLES", "48"))
    try:
        scene.cycles.use_denoising = True
    except Exception:
        pass
    scene.render.resolution_x = int(os.environ.get("W", "960"))
    scene.render.resolution_y = int(os.environ.get("H", "540"))
    scene.view_settings.exposure = float(os.environ.get("EXPOSE", "0"))
    for name in PREVIEW:
        at, look, fov = cams[name]
        c = bpy.data.cameras.new(name)
        c.angle = math.radians(fov)
        c.clip_start = 0.1
        o = bpy.data.objects.new(name, c)
        o.location = at
        d = Vector(look) - Vector(at)
        o.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
        scene.collection.objects.link(o)
        scene.camera = o
        scene.render.filepath = os.path.join(OUT, f"{prefix}-{name}.png")
        t0 = time.time()
        bpy.ops.render.render(write_still=True)
        print("rendered", name, round(time.time() - t0, 1), "s")


def guides(me):
    """Where each texel of the lightmap is in the room, and which way it
    faces there (and whether it is on it at all): each triangle laid down
    on the lightmap, as the bake had it (its texels' middles inside it)."""
    pos = np.zeros((LM, LM, 3), dtype=np.float32)
    nrm = np.zeros((LM, LM, 3), dtype=np.float32)
    cov = np.zeros((LM, LM), dtype=bool)
    me.calc_loop_triangles()
    lml = me.uv_layers["lm"].data
    for tri in me.loop_triangles:
        P = np.array([me.vertices[me.loops[li].vertex_index].co for li in tri.loops], dtype=np.float64)
        # (Rows down the picture, as pixels() has them.)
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


def denoise(me, layers, R=5):
    """The bake's grain smoothed out: each texel the mean of those round it
    on the lightmap that are near it in the room and face the same way -
    never across from one piece to another, or round a corner."""
    pos, nrm, cov = guides(me)
    # (How far apart two texels' middles are in the room, about.)
    area3 = sum(p.area for p in me.polygons)
    texel = math.sqrt(area3 / max(1, cov.sum()))
    sp, ss = 2.5 * texel, R / 2.0
    pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
    P, Nn, C = pad(pos), pad(nrm), pad(cov.astype(np.float32))
    Ls = [pad(L) for L in layers]
    acc = [np.zeros_like(L) for L in layers]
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
            for a, L in zip(acc, Ls):
                a += w[..., None] * L[sl]
    out = []
    for a, L in zip(acc, layers):
        o = np.where(cov[..., None], a / np.maximum(wsum, 1e-6)[..., None], 0)
        # Its margins again: each texel off the room the mean of those on
        # it next to it, a ring at a time.
        have = cov.copy()
        for _ in range(6):
            s = np.zeros_like(o)
            n = np.zeros((LM, LM), dtype=np.float32)
            for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1), (-1, -1), (-1, 1), (1, -1), (1, 1)):
                sh = np.roll(np.roll(o * have[..., None], dy, axis=0), dx, axis=1)
                hn = np.roll(np.roll(have, dy, axis=0), dx, axis=1)
                s += sh
                n += hn
            grow = (~have) & (n > 0)
            o[grow] = s[grow] / n[grow][..., None]
            have |= grow
        out.append(o.astype(np.float32))
    print("texel", round(texel, 3), "ft; covered", int(cov.sum()))
    return out


def laid_down(me, which):
    """Each triangle's corners, the way it faces at each, and where each is
    on the lightmap (in texels, its rows down) - of the faces said."""
    me.calc_loop_triangles()
    n = len(me.loop_triangles)
    corners, points = np.empty(n * 3, dtype=np.int64), np.empty(n * 3, dtype=np.int64)
    me.loop_triangles.foreach_get("loops", corners)
    me.loop_triangles.foreach_get("vertices", points)
    co, lm = np.empty(len(me.vertices) * 3), np.empty(len(me.loops) * 2)
    me.vertices.foreach_get("co", co)
    me.uv_layers["lm"].data.foreach_get("uv", lm)
    co, lm = co.reshape(-1, 3), lm.reshape(-1, 2)
    ways = roomfile.corner_ways(np.round(co * 4096).astype(np.int64), points.reshape(-1, 3))
    at = np.stack([lm[:, 0], 1 - lm[:, 1]], 1) * LM - 0.5
    of = np.empty(n, dtype=np.int64)
    me.loop_triangles.foreach_get("polygon_index", of)
    keep = which[of]
    return co[points].reshape(n, 3, 3)[keep], ways[keep], at[corners].reshape(n, 3, 2)[keep]


def webp(path, rgb, quality=90):
    """The lightmap as a picture the game fetches (lossy: light is smooth)."""
    from PIL import Image

    Image.fromarray(rgb, "RGB").save(path, quality=quality, method=6)


# THE GAME'S ROOM (EXPORT): the room's light baked into a picture - the light
# alone, no colors - its own lights in one half, the cove's in the other
# (white: the team's color is the game's to give it), and the room itself
# with where each point of it is in that picture. Gzipped.
#
# The file (see room.ts), little-endian:
#   header: "ROOM", version (2), points, indices, spots (u32 each); feet a
#     unit of position, the brightest light, the brightest of the cove's
#     (f32 each); bytes an index, the lightmap's size, anchors, materials,
#     slots, the atlas's width and height (u32 each)
#   anchors (f32 each: the room's own measures)
#   materials: their names, each ended by a 0, padded to 4
#   points: x, y, z (i16 each, in units), its material (u8) and a pad; u, v
#     (u16 each: the logo's or the picture's); its place in the lightmap
#     (u16 each)
#   indices: triangles, padded to 4
#   spots: x, y, z (i16 each, in units), the way it faces (i16: -32767..32767
#     for -pi..pi); then what each is (u8: its kind's number) and pads
#   slots: kind (u8: PIC_KINDS), index (u8), a pad (u16); x, y, w, h (u16
#     each, px of the atlas)
def export_room(obj, path, spots=(), spot_kinds=(), anchors=(), ghost_from=0, fine=None):
    """`ghost_from`: the groups from that one on (what is in a stall the
    game may leave empty - see `group`) cast no shadow in the bake and stop
    no light, so nothing of them is left on the wall when they are hidden.
    What lies on a face that lends it its light (`lends`) is a ghost too.
    `fine`: how many times as fine as the rest the light is kept on a piece
    of it, by its middle (Blender's): a hall's far stands less than what the
    cameras come up to."""
    me = obj.data
    lm = me.uv_layers.new(name="lm")
    me.uv_layers.active = lm
    bpy.context.view_layer.objects.active = obj
    obj.select_set(True)
    lent = np.zeros(len(me.polygons), dtype=np.int32)
    me.attributes["lent"].data.foreach_get("value", lent)
    # (Out of sight of the unwrap: they have no place of their own on it.)
    me.polygons.foreach_set("hide", lent > 0)
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    t0 = time.time()
    bpy.ops.uv.smart_project(angle_limit=math.radians(66), island_margin=0.0, area_weight=0.0, correct_aspect=True, scale_to_bounds=False)
    bpy.ops.object.mode_set(mode="OBJECT")
    if _pieces_laid[0]:
        # (As big as the rest are, a foot of it.)
        uvs, own = np.zeros(len(me.loops) * 2, dtype=np.float32), np.zeros(len(me.loops) * 3, dtype=np.float32)
        me.uv_layers.active.data.foreach_get("uv", uvs)
        me.attributes["laid"].data.foreach_get("vector", own)
        uvs, own = uvs.reshape(-1, 2), own.reshape(-1, 3)
        flat = 0.0
        shown = [p for p in me.polygons if not lent[p.index]]
        for p in shown:
            q = uvs[list(p.loop_indices)]
            r = np.roll(q, -1, axis=0)
            flat += abs((q[:, 0] * r[:, 1] - r[:, 0] * q[:, 1]).sum()) / 2
        foot = math.sqrt(flat / sum(p.area for p in shown))
        on = own[:, 2] > 0
        # (Each a good way off from the next, or they are one.)
        uvs[on] = (own[on, :2] + own[on, 2:] * (100, 0)) * foot
        me.uv_layers.active.data.foreach_set("uv", uvs.reshape(-1))
    if fine:
        from bpy_extras import mesh_utils

        uv = me.uv_layers.active.data
        for isl in mesh_utils.mesh_linked_uv_islands(me):
            polys = [me.polygons[i] for i in isl]
            if lent[polys[0].index]:
                continue
            area = sum(p.area for p in polys) or 1e-9
            k = fine(sum((p.center * p.area for p in polys), Vector()) / area)
            if k == 1:
                continue
            loops = [i for p in polys for i in p.loop_indices]
            c = sum((uv[i].uv for i in loops), Vector((0, 0))) / len(loops)
            for i in loops:
                uv[i].uv = c + (uv[i].uv - c) * k
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    # (Packed close - a few texels between pieces, not a few round each of
    # thousands - so the light has as many texels as it can.)
    bpy.ops.uv.pack_islands(rotate=True, margin_method="FRACTION", margin=2.5 / LM, shape_method="CONCAVE")
    bpy.ops.object.mode_set(mode="OBJECT")
    # (Asked for again: the edit just now made the mesh's layers afresh.)
    lm = me.uv_layers["lm"]
    me.polygons.foreach_set("hide", np.zeros(len(me.polygons), dtype=bool))
    is_lent = np.zeros(len(me.loops), dtype=bool)
    for i in np.flatnonzero(lent):
        is_lent[list(me.polygons[i].loop_indices)] = True
    if lent.any():
        uvs = np.zeros(len(me.loops) * 2, dtype=np.float32)
        lm.data.foreach_get("uv", uvs)
        uvs.reshape(-1, 2)[is_lent] = -5.0
        lm.data.foreach_set("uv", uvs)
    print("unwrapped", round(time.time() - t0, 1), "s")

    imgs = {k: bpy.data.images.new(k, LM, LM, alpha=False, float_buffer=True) for k in ("base", "cove")}
    nodes = []
    for m in me.materials:
        n = m.node_tree.nodes.new("ShaderNodeTexImage")
        m.node_tree.nodes.active = n
        nodes.append(n)

    scene.cycles.samples = SAMPLES
    scene.render.bake.margin = 3
    scene.render.bake.target = "IMAGE_TEXTURES"
    lights = [o for o in scene.objects if o.type == "LIGHT"]
    bg = scene.world.node_tree.nodes["Background"].inputs["Strength"]
    fill = bg.default_value
    keys = ("base", "cove") if COVE else ("base",)

    # THE LIGHT KEPT from the last run (in OUT), if nothing it was baked
    # from has changed - the mesh, the materials, the lights: a spot moved or
    # a picture's slot changed is written out again without the ten minutes
    # of baking.
    def stamp():
        h = hashlib.sha256()

        def got(items, attr, n, kind):
            a = np.zeros(len(items) * n, dtype=kind)
            items.foreach_get(attr, a)
            h.update(a.tobytes())

        got(me.vertices, "co", 3, np.float32)
        got(me.loops, "vertex_index", 1, np.int32)
        got(me.polygons, "loop_total", 1, np.int32)
        got(me.polygons, "material_index", 1, np.int32)
        if lent.any():
            h.update(lent.tobytes())
        said = [repr(MATS), LM, SAMPLES, ghost_from, round(fill, 6), tuple(round(c, 5) for c in scene.world.node_tree.nodes["Background"].inputs["Color"].default_value)]
        for o in sorted(lights, key=lambda o: o.name):
            d = o.data
            said.append((o.name, o in COVE, d.type, round(d.energy, 5), tuple(round(c, 5) for c in d.color), tuple(round(c, 5) for c in o.location), tuple(round(c, 5) for c in o.rotation_euler), round(getattr(d, "size", 0.0), 5), round(getattr(d, "size_y", 0.0), 5), round(getattr(d, "spot_size", 0.0), 5), round(getattr(d, "spot_blend", 0.0), 5), round(getattr(d, "shadow_soft_size", 0.0), 5), getattr(d, "shape", "")))
        h.update(repr(said).encode())
        return h.hexdigest()

    kept_path = os.path.join(OUT, "light-kept.npz")
    key_now = stamp()
    kept = None
    if os.path.exists(kept_path) and not os.environ.get("REBAKE"):
        with np.load(kept_path) as z:
            if str(z["stamp"]) == key_now:
                # (And where each face was on it: it isn't laid out the same
                # way twice.)
                kept = (z["base"], z["cove"])
                lm.data.foreach_set("uv", z["lm"])
    if kept is not None:
        base, cove = kept
        print("light kept from the last run")
    else:
        # (A ghost: there for the camera - for the bake of its own faces -
        # and for no other ray.)
        was, ghost = [], {}
        if ghost_from or lent.any():
            group_of = me.attributes["group"].data
            for p in me.polygons:
                if not lent[p.index] and not (ghost_from and group_of[p.index].value >= ghost_from):
                    continue
                was.append((p.index, p.material_index))
                if p.material_index not in ghost:
                    m = me.materials[p.material_index].copy()
                    nt = m.node_tree
                    lit = nt.nodes["Material Output"].inputs["Surface"].links[0].from_socket
                    path_ = nt.nodes.new("ShaderNodeLightPath")
                    clear = nt.nodes.new("ShaderNodeBsdfTransparent")
                    mix = nt.nodes.new("ShaderNodeMixShader")
                    nt.links.new(path_.outputs["Is Camera Ray"], mix.inputs[0])
                    nt.links.new(clear.outputs[0], mix.inputs[1])
                    nt.links.new(lit, mix.inputs[2])
                    nt.links.new(mix.outputs[0], nt.nodes["Material Output"].inputs["Surface"])
                    n = next(n for n in nt.nodes if n.type == "TEX_IMAGE")
                    nt.nodes.active = n
                    nodes.append(n)
                    me.materials.append(m)
                    ghost[p.material_index] = len(me.materials) - 1
                p.material_index = ghost[p.material_index]
            print("ghosts", len(was), "faces of", len(ghost), "materials")
        for key in keys:
            for o in lights:
                o.hide_render = (o in COVE) != (key == "cove")
            bg.default_value = fill if key == "base" else 0.0
            for n in nodes:
                n.image = imgs[key]
            t0 = time.time()
            with bpy.context.temp_override(selected_objects=[obj], selected_editable_objects=[obj], active_object=obj, object=obj):
                bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="IMAGE_TEXTURES", margin=3)
            print("baked", key, round(time.time() - t0, 1), "s")
        for i, mid in was:
            me.polygons[i].material_index = mid
        for _ in ghost:
            me.materials.pop(index=len(me.materials) - 1)

        def pixels(img):
            a = np.zeros(LM * LM * 4, dtype=np.float32)
            img.pixels.foreach_get(a)
            # (Blender's rows run up the picture.)
            return a.reshape(LM, LM, 4)[::-1, :, :3]

        base = pixels(imgs["base"])
        cove = pixels(imgs["cove"]) if COVE else np.zeros_like(base)
        t0 = time.time()
        base, cove = denoise(me, [base, cove])
        print("denoised", round(time.time() - t0, 1), "s")
        laid = np.empty(len(me.loops) * 2, dtype=np.float32)
        lm.data.foreach_get("uv", laid)
        np.savez_compressed(kept_path, stamp=key_now, lm=laid, base=base.astype(np.float16), cove=cove.astype(np.float16))
        base, cove = base.astype(np.float16).astype(np.float32), cove.astype(np.float16).astype(np.float32)
    bmax = float(np.percentile(base.max(axis=2), 99.7) * 1.15) or 1.0
    cmax = float(np.percentile(cove.mean(axis=2), 99.7) * 1.15) or 1.0
    seen = [np.sqrt(np.clip(base / bmax, 0, 1))]
    if COVE:
        seen.append(np.sqrt(np.clip(cove.mean(axis=2, keepdims=True).repeat(3, axis=2) / cmax, 0, 1)))
    else:
        cmax = 0.0
    seen = onelight.one(*laid_down(me, lent == 0), seen)
    pic = np.clip(np.round(255 * np.concatenate(seen, axis=1)), 0, 255).astype(np.uint8)
    stem = path[: -len(".bin.gz")] if path.endswith(".bin.gz") else path[: -len(".bin")]
    light_path = stem + "-light.webp"
    webp(light_path, pic)
    if lent.any():
        # (What lies on a face: where on the light it is, by how the face
        # itself is laid there.)
        hosts = np.zeros(len(me.polygons), dtype=np.int32)
        me.attributes["host"].data.foreach_get("value", hosts)
        where = lambda p: np.array([me.vertices[v].co[:] for v in p.vertices])
        way = {}
        for i in np.flatnonzero(hosts):
            p = me.polygons[i]
            q = where(p)
            u = np.array([lm.data[k].uv[:] for k in p.loop_indices])
            way[hosts[i]] = (q.mean(axis=0), u.mean(axis=0), np.linalg.lstsq(q - q.mean(axis=0), u - u.mean(axis=0), rcond=1e-4)[0])
        for i in np.flatnonzero(lent):
            p = me.polygons[i]
            q0, u0, M = way[lent[i]]
            for k, u in zip(p.loop_indices, (where(p) - q0) @ M + u0):
                lm.data[k].uv = u
        print("lent their light", int((lent > 0).sum()), "faces, by", len(way))

    me.calc_loop_triangles()
    uvl = me.uv_layers["uv"].data
    lml = me.uv_layers["lm"].data
    index, pos, uvs, lms, mats, groups, idx = {}, [], [], [], [], [], []
    group_of = me.attributes["group"].data
    # (What lies on a face before the face, the topmost first: what is under
    # it is then not worked out, only to be drawn over.)
    for tri in sorted(me.loop_triangles, key=lambda t: -t.polygon_index if lent[t.polygon_index] else 1):
        mid = me.polygons[tri.polygon_index].material_index
        grp = max(0, group_of[tri.polygon_index].value)
        ids = []
        for li in tri.loops:
            vi = me.loops[li].vertex_index
            uv = tuple(round(c, 5) for c in uvl[li].uv)
            luv = tuple(round(c, 6) for c in lml[li].uv)
            k = (vi, uv, luv, mid, grp)
            if k not in index:
                index[k] = len(pos)
                co = me.vertices[vi].co
                pos.append((co.x, -co.y, co.z))
                uvs.append((uv[0], 1 - uv[1]))
                lms.append((luv[0], 1 - luv[1]))
                mats.append(mid)
                groups.append(grp)
            ids.append(index[k])
        idx += list(reversed(ids))
    nv = len(pos)
    wide = nv > 65535
    # (As fine as the room's size lets it be: a sheet of paper on a table,
    # a plate on a wall - a hundredth of a foot off what it is on - is
    # still off it, not in it, flashing through it as the camera moves.)
    POS = 4096.0
    while np.abs(np.array(pos)).max() * POS >= 32767:
        POS /= 2
    p = np.array(pos) * POS
    names = b"".join(m[0].encode() + b"\0" for m in MATS)
    names += b"\0" * (-len(names) % 4)
    out = bytearray()
    out += struct.pack("<4sIIIIfffIIIIIII", b"ROOM", 2, nv, len(idx), len(spots), 1 / POS, bmax, cmax, 4 if wide else 2, LM, len(anchors), len(MATS), len(SLOTS), ATLAS[0], ATLAS[1])
    out += struct.pack(f"<{len(anchors)}f", *anchors)
    out += names
    pts = np.zeros((nv, 4), dtype="<i2")
    pts[:, :3] = p.round()
    pb = pts.view(np.uint8).reshape(nv, 8)
    pb[:, 6] = mats
    pb[:, 7] = groups
    out += pb.tobytes()
    out += (np.clip(np.array(uvs), 0, 1) * 65535).round().astype("<u2").tobytes()
    out += (np.clip(np.array(lms), 0, 1) * 65535).round().astype("<u2").tobytes()
    ia = np.array(idx, dtype="<u4" if wide else "<u2")
    out += ia.tobytes()
    if ia.nbytes % 4:
        out += b"\0\0"
    if spots:
        # (Its angle -pi..pi, turned round with the frame.)
        wrap = lambda a: math.atan2(math.sin(a), math.cos(a))
        sp = np.array([(round(s["x"] * POS), round(-s["y"] * POS), round(s["z"] * POS), round(-wrap(s["angle"]) / math.pi * 32767)) for s in spots], dtype="<i2")
        out += sp.tobytes()
        sk = np.zeros((len(spots), 4), dtype=np.uint8)
        sk[:, 0] = [spot_kinds.index(s["kind"]) for s in spots]
        out += sk.tobytes()
    for s in SLOTS:
        out += struct.pack("<BBHHHHH", PIC_KINDS.index(s["kind"]), s["index"], 0, s["x"], s["y"], s["w"], s["h"])
    out = roomfile.ready(bytes(out))
    roomfile.kept(path, out)
    print("wrote", path, "points", nv, "tris", len(idx) // 3, "bytes", len(out), "gzipped", os.path.getsize(path), "light", light_path, os.path.getsize(light_path), "bmax", round(bmax, 4), "cmax", round(cmax, 4))
