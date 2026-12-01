# A TOOL, not part of the game: the net under each rim, modeled in Blender -
# twelve loops of cord round the rim, down from each a cord either way to
# the knots of the row under it, row after row of diamonds narrowing to its
# foot - drawn on the graphics card (see
# src/ui/views/LiveGame/court3d/gpu/net.ts) under the rim built with the
# basket (props.py).
#
# The net moves: it whips up after a make, sways, a dunk yanks it, the ball
# goes down through it and it goes round the ball (see netShape.ts). So it
# is written as the game moves it: its knots (each row of them round the
# rim, as they hang at rest), and each point of its cords on the knots - the
# two its cord runs between and how far along, and how far off that line
# it is (along the cord, across it, out of the net), in a frame the game
# makes again from wherever the knots are. No light is baked into a
# picture: each point keeps how much of the light from all round it the
# rest of the net and the rim leave it (Cycles' ambient occlusion), and the
# building's lights are put on as the men's are, as it is drawn.
#
#   python runbpy.py tools/court3d-arena/net.py <out dir>
#     PREVIEW=1: a Cycles picture of it under its rim
#     EXPORT=public/img/arena/net.bin: the game's
#
# Feet, round the middle of the rim: x, y across, z up (the rim's tube's
# middle at z = 0).
import math
import os
import struct
import sys

import bmesh
import bpy
import numpy as np
from mathutils import Vector

argv = [a for a in sys.argv[sys.argv.index("--") + 1 :] if a != "--"] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-net"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = os.environ.get("PREVIEW")
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "256"))

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

# The rim (as geometry.ts RIM_R has it; props.py builds it): its tube's
# middle this far round, the tube this thick. The net: so many loops round
# it, so many rows of knots under them, this long from the rim's foot to
# its own, this wide at its foot (a share of the rim's), its cord this
# thick (its radius), a knot this big.
RIM_R, RIM_T = 0.75, 0.028
COLS, ROWS = 12, 6
LENGTH = 1.5
FOOT = 0.6
CORD = 0.011
KNOT = 0.02
# How the net narrows, row by row: its radius a share of the rim's down it
# (t from 0 at the rim to 1 at its foot) - quickly at first, then hanging
# nearly straight; and how far down each row is (a share of LENGTH): the
# top rows' diamonds longer, as a real net's.
def radius(t):
    return RIM_R * (1 - (1 - FOOT) * (1.6 * t - 0.6 * t * t))


def drop(t):
    return LENGTH * (0.75 * t + 0.25 * t * t)


TOP = -(RIM_T + CORD)


def knot_at(r, i):
    t = r / ROWS
    a = (i + 0.5 * (r % 2)) * 2 * math.pi / COLS
    rr = RIM_R if r == 0 else radius(t)
    return Vector((rr * math.cos(a), rr * math.sin(a), TOP - drop(t)))


KNOTS = [knot_at(r, i) for r in range(ROWS + 1) for i in range(COLS)]


def kid(r, i):
    return r * COLS + (i % COLS)


# Each point: its knots (a, b), how far from a to b, where it is, its
# normal - kept as built, written off its knots' frame at the end.
PTS = []
TRIS = []


def frame(a, b, f):
    """The frame the game makes for a point between knots a and b: along
    the cord (down, at a knot), across it, out of the net."""
    ka, kb = KNOTS[a], KNOTS[b]
    c = ka.lerp(kb, f)
    d = Vector((0, 0, -1)) if a == b else (kb - ka).normalized()
    e = Vector((c.x, c.y, 0))
    e = e.normalized() if e.length > 1e-6 else Vector((1, 0, 0))
    n1 = e.cross(d).normalized()
    n2 = d.cross(n1)
    return c, d, n1, n2


def point(a, b, f, p, n):
    PTS.append((a, b, f, Vector(p), Vector(n)))
    return len(PTS) - 1


def tube(a, b, sides=5, r=CORD):
    """A cord from knot a to knot b: a ring of points round each end -
    where it comes out of the knot."""
    rings = []
    e = KNOT * 0.8 / (KNOTS[b] - KNOTS[a]).length
    for f in (e, 1.0 - e):
        c, d, n1, n2 = frame(a, b, f)
        ring = []
        for s in range(sides):
            th = 2 * math.pi * s / sides
            n = n1 * math.cos(th) + n2 * math.sin(th)
            ring.append(point(a, b, f, c + n * r, n))
        rings.append(ring)
    for s in range(sides):
        s1 = (s + 1) % sides
        p, q = rings[0], rings[1]
        TRIS.append((p[s], q[s], q[s1]))
        TRIS.append((p[s], q[s1], p[s1]))


def knot_bump(k):
    """A knot: a little lump of cord, round the knot."""
    c = KNOTS[k]
    ax = [Vector((1, 0, 0)), Vector((-1, 0, 0)), Vector((0, 1, 0)), Vector((0, -1, 0)), Vector((0, 0, 1)), Vector((0, 0, -1))]
    ids = [point(k, k, 0.0, c + v * KNOT * (0.8 if v.z else 1.0), v) for v in ax]
    for a_, b_ in ((0, 2), (2, 1), (1, 3), (3, 0)):
        TRIS.append((ids[a_], ids[b_], ids[4]))
        TRIS.append((ids[b_], ids[a_], ids[5]))


def loop(i, sides=5, n=10):
    """The loop round the rim at knot (0, i): a ring of cord round the
    rim's tube, its foot at the knot."""
    k = kid(0, i)
    a = 2 * math.pi * i / COLS
    out = Vector((math.cos(a), math.sin(a), 0))
    along = Vector((-math.sin(a), math.cos(a), 0))
    mid = out * RIM_R
    lr = RIM_T + CORD + 0.004
    rings = []
    for j in range(n + 1):
        th = -math.pi / 2 + 2 * math.pi * j / n
        c = mid + out * (lr * math.cos(th)) + Vector((0, 0, lr * math.sin(th)))
        tdir = (out * (-math.sin(th)) + Vector((0, 0, math.cos(th)))).normalized()
        u1 = along
        u2 = tdir.cross(u1).normalized()
        ring = []
        for s in range(sides):
            ph = 2 * math.pi * s / sides
            nn = u1 * math.cos(ph) + u2 * math.sin(ph)
            ring.append(point(k, k, 0.0, c + nn * CORD, nn))
        rings.append(ring)
    for j in range(n):
        for s in range(sides):
            s1 = (s + 1) % sides
            p, q = rings[j], rings[j + 1]
            TRIS.append((p[s], q[s], q[s1]))
            TRIS.append((p[s], q[s1], p[s1]))


for i in range(COLS):
    loop(i)
for r in range(ROWS):
    for i in range(COLS):
        # (Down from each knot to the two under it, either side: the row
        # under an even row is half a step round, the other way under an
        # odd one.)
        a = kid(r, i)
        if r % 2 == 0:
            tube(a, kid(r + 1, i - 1))
            tube(a, kid(r + 1, i))
        else:
            tube(a, kid(r + 1, i))
            tube(a, kid(r + 1, i + 1))
for k in range(COLS, len(KNOTS)):
    knot_bump(k)

# (Each triangle wound to face out, the way its points' normals do.)
for j, (p0, p1, p2) in enumerate(TRIS):
    a_, b_, c_ = PTS[p0][3], PTS[p1][3], PTS[p2][3]
    if (b_ - a_).cross(c_ - a_).dot(PTS[p0][4] + PTS[p1][4] + PTS[p2][4]) < 0:
        TRIS[j] = (p0, p2, p1)

# ---- In Blender: the net as built, the rim over it (for its shade). ------------
me = bpy.data.meshes.new("net")
me.from_pydata([tuple(p[3]) for p in PTS], [], TRIS)
me.update()
net = bpy.data.objects.new("net", me)
scene.collection.objects.link(net)
for poly in me.polygons:
    poly.use_smooth = True
bpy.ops.mesh.primitive_torus_add(major_radius=RIM_R, minor_radius=RIM_T, major_segments=64, minor_segments=12, location=(0, 0, 0))
rim = bpy.context.active_object
rim.name = "rim"


def mat(name, color, rough):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = color
    b.inputs["Roughness"].default_value = rough
    return m


net.data.materials.append(mat("cord", (0.92, 0.92, 0.9, 1), 0.85))
rim.data.materials.append(mat("rim", (0.75, 0.12, 0.02, 1), 0.4))
scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
# (Its shade from what is near it - the rim, the cords round it - not from
# the far side of the net, a foot and more off.)
world = bpy.data.worlds.new("world")
scene.world = world
world.light_settings.distance = 0.3


def bake_ao(ob):
    me = ob.data
    attr = me.color_attributes.new("ao", "FLOAT_COLOR", "POINT")
    me.color_attributes.active_color = attr
    for o in scene.objects:
        o.select_set(o is ob)
    bpy.context.view_layer.objects.active = ob
    with bpy.context.temp_override(selected_objects=[ob], selected_editable_objects=[ob], active_object=ob, object=ob):
        bpy.ops.object.bake(type="AO", target="VERTEX_COLORS")
    vals = np.zeros(len(me.vertices) * 4, dtype=np.float32)
    attr.data.foreach_get("color", vals)
    return vals.reshape(-1, 4)[:, 0]


# ---- THE GAME'S (EXPORT) -------------------------------------------------------
#
# The file (see net.ts), little-endian:
#   header: "NET\0", version, knots, points, indices (u32 each); cols, rows
#     (u32 each); feet a unit of the points' offsets (f32)
#   knots: x, y, z at rest (f32 each, feet round the rim's middle), row by
#     row from the rim's down, each row round from +x toward +y
#   points: its knots (u16 each), how far from the first to the second (u8,
#     of 255), its light (u8: how much of it is left it); where it is off
#     the line between them - along it, across it, out of the net (i16 each,
#     in units) - and its normal the same way (i8 x 3) and a pad
#   indices: u16, padded to 4
def export(path):
    scene.cycles.samples = SAMPLES
    ao = bake_ao(net)
    UNIT = 1 / 4096
    rec = np.zeros(len(PTS), dtype=[("k", "<u2", 2), ("f", "u1"), ("a", "u1"), ("o", "<i2", 3), ("n", "i1", 3), ("pad", "i1")])
    for j, (a, b, f, p, n) in enumerate(PTS):
        c, d, n1, n2 = frame(a, b, f)
        off = p - c
        o = [off.dot(d), off.dot(n1), off.dot(n2)]
        nn = [n.dot(d), n.dot(n1), n.dot(n2)]
        rec["k"][j] = (a, b)
        rec["f"][j] = round(255 * f)
        rec["a"][j] = round(255 * max(0.0, min(1.0, float(ao[j]))))
        rec["o"][j] = [round(v / UNIT) for v in o]
        rec["n"][j] = [max(-127, min(127, round(127 * v))) for v in nn]
    assert np.abs(rec["o"].astype(np.int32)).max() < 32767
    idx = np.array(TRIS, dtype="<u2").reshape(-1)
    with open(path, "wb") as fh:
        fh.write(struct.pack("<4sIIIIIIf", b"NET\0", 1, len(KNOTS), len(PTS), len(idx), COLS, ROWS, UNIT))
        fh.write(np.array([tuple(k) for k in KNOTS], dtype="<f4").tobytes())
        fh.write(rec.tobytes())
        fh.write(idx.tobytes())
        if idx.nbytes % 4:
            fh.write(b"\0\0")
    print("wrote", path, "knots", len(KNOTS), "points", len(PTS), "tris", len(TRIS), "bytes", os.path.getsize(path), "ao", round(float(ao.min()), 2), round(float(ao.mean()), 2))


if EXPORT:
    export(EXPORT)

if PREVIEW:
    w = scene.world
    w.use_nodes = True
    w.node_tree.nodes["Background"].inputs["Color"].default_value = (0.2, 0.2, 0.22, 1)
    sun = bpy.data.lights.new("sun", "SUN")
    sun.energy = 3
    so = bpy.data.objects.new("sun", sun)
    so.rotation_euler = (0.5, 0.2, 0.3)
    scene.collection.objects.link(so)
    cam = bpy.data.cameras.new("cam")
    cam.lens = 60
    co = bpy.data.objects.new("cam", cam)
    co.location = (3.0, -2.25, -0.35)
    co.rotation_euler = (math.radians(84), 0, math.radians(53))
    scene.collection.objects.link(co)
    scene.camera = co
    scene.cycles.samples = 64
    scene.render.resolution_x, scene.render.resolution_y = 800, 800
    scene.render.filepath = os.path.join(OUT, "net-preview.png")
    bpy.ops.render.render(write_still=True)
    print("preview", scene.render.filepath)
