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
# white.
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


def beam(a, b, w, mat, h=None):
    """A square bar w across (h high, if not) from a to b."""
    A, B = Vector(a), Vector(b)
    d = B - A
    rot = d.to_track_quat("X", "Z").to_matrix()
    box(tuple((A + B) / 2), (d.length, w, h or w), mat, rot=rot)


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


def finish(name):
    """The mesh, made one object: its pieces' points where they meet made
    one, so the lightmap's islands are whole walls, not each face alone."""
    bmesh.ops.remove_doubles(bm, verts=bm.verts, dist=0.002)
    bm.normal_update()
    me = bpy.data.meshes.new(name)
    bm.to_mesh(me)
    bm.free()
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
    `fine`: how many times as fine as the rest the light is kept on a piece
    of it, by its middle (Blender's): a hall's far stands less than what the
    cameras come up to."""
    me = obj.data
    lm = me.uv_layers.new(name="lm")
    me.uv_layers.active = lm
    bpy.context.view_layer.objects.active = obj
    obj.select_set(True)
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    t0 = time.time()
    bpy.ops.uv.smart_project(angle_limit=math.radians(66), island_margin=0.0, area_weight=0.0, correct_aspect=True, scale_to_bounds=False)
    if fine:
        bpy.ops.object.mode_set(mode="OBJECT")
        from bpy_extras import mesh_utils

        uv = me.uv_layers.active.data
        for isl in mesh_utils.mesh_linked_uv_islands(me):
            polys = [me.polygons[i] for i in isl]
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
    # from has changed - the mesh, where each face is in the lightmap, the
    # materials, the lights: a spot moved or a picture's slot changed is
    # written out again without the ten minutes of baking.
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
        got(lm.data, "uv", 2, np.float32)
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
                kept = (z["base"], z["cove"])
    if kept is not None:
        base, cove = kept
        print("light kept from the last run")
    else:
        # (A ghost: there for the camera - for the bake of its own faces -
        # and for no other ray.)
        was, ghost = [], {}
        if ghost_from:
            group_of = me.attributes["group"].data
            for p in me.polygons:
                if group_of[p.index].value < ghost_from:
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
        np.savez_compressed(kept_path, stamp=key_now, base=base.astype(np.float16), cove=cove.astype(np.float16))
        base, cove = base.astype(np.float16).astype(np.float32), cove.astype(np.float16).astype(np.float32)
    bmax = float(np.percentile(base.max(axis=2), 99.7) * 1.15) or 1.0
    cmax = float(np.percentile(cove.mean(axis=2), 99.7) * 1.15) or 1.0
    enc = lambda v, top: np.clip(np.round(255 * np.sqrt(np.clip(v / top, 0, 1))), 0, 255).astype(np.uint8)
    pic = np.zeros((LM, 2 * LM, 3), dtype=np.uint8)
    pic[:, :LM] = enc(base, bmax)
    pic[:, LM:] = enc(cove.mean(axis=2, keepdims=True).repeat(3, axis=2), cmax)
    stem = path[: -len(".bin.gz")] if path.endswith(".bin.gz") else path[: -len(".bin")]
    light_path = stem + "-light.webp"
    webp(light_path, pic)

    me.calc_loop_triangles()
    uvl = me.uv_layers["uv"].data
    lml = me.uv_layers["lm"].data
    index, pos, uvs, lms, mats, groups, idx = {}, [], [], [], [], [], []
    group_of = me.attributes["group"].data
    for tri in me.loop_triangles:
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
    with gzip.open(path, "wb", compresslevel=9) as f:
        f.write(bytes(out))
    print("wrote", path, "points", nv, "tris", len(idx) // 3, "bytes", len(out), "gzipped", os.path.getsize(path), "light", light_path, os.path.getsize(light_path), "bmax", round(bmax, 4), "cmax", round(cmax, 4))
