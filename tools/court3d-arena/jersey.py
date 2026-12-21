# A TOOL, not part of the game: a jersey held up by its shoulders, for the
# press conferences (see src/ui/views/LiveGame/court3d/gpu/hung.ts, which
# draws it, and hungJersey.ts, which paints it): sewn from its back and its
# front, and let hang from the two hands that have it by Blender's cloth -
# its neck sagging between them, its sides falling away and in, folds down
# from where it is held.
#
#   python runbpy.py tools/court3d-arena/jersey.py -- <out dir>
#     EXPORT=public/img/arena/jersey.bin: the game's (bump its v in hung.ts)
#     RENDER=<png>: a look at it (OMP_NUM_THREADS=1: the same each time)
#
# In feet: x across it as whoever it is held up to sees its back, y toward
# them, z up; its middle between the two hands, where they have it.
#
# The file, little-endian:
#   header: "HUNG", version (u32), points, indices fine, indices coarse (u32
#     each), feet a unit of position (f32), feet between the hands (f32)
#   points (16 bytes each): x, y, z (i16, in units), a pad (i16); u, v (u16:
#     where on the jersey laid flat, across and down); its normal (i8 x 3);
#     how much of the light round it reaches it (u8: the lowest bit, its
#     front panel or its back)
#   indices (u16): fine, then coarse, padded to 4
import bpy, bmesh, math, os, struct, sys
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

# THE JERSEY LAID FLAT (see hungJersey.ts FLAT: the same): how wide and long
# (feet); where its straps are across its top (their middles, half their
# width); how deep the back of its neck and the front, how far down its
# armholes go (of its length).
W, L = 1.92, 2.55
STRAPS = (0.245, 0.755)
STRAP = 0.066
NECK_BACK, NECK_FRONT = 0.062, 0.2
PIT = 0.36

NC, NR = 48, 48
rnd = np.random.default_rng(11)


def bez(p0, p1, p2, p3, n=400):
    t = np.linspace(0, 1, n)[:, None]
    p0, p1, p2, p3 = map(np.asarray, (p0, p1, p2, p3))
    return (1 - t) ** 3 * p0 + 3 * (1 - t) ** 2 * t * p1 + 3 * (1 - t) * t**2 * p2 + t**3 * p3


ARM = bez((STRAPS[1] + STRAP, 0), (STRAPS[1] + STRAP + 0.0, 0.2), (0.93, PIT - 0.03), (1.0, PIT))


def top(u, neck):
    """How far down its edge is (of its length), `u` across it."""
    x = max(u, 1 - u)
    if x >= STRAPS[1] + STRAP:
        return float(np.interp(x, ARM[:, 0], ARM[:, 1]))
    if x > STRAPS[1] - STRAP:
        return 0.0
    k = (x - 0.5) / (STRAPS[1] - STRAP - 0.5)
    return neck * (1 - k**2.4) ** (1 / 1.6)


# Its columns: one each edge of the straps, the rest evenly between.
edges = [0, STRAPS[0] - STRAP, STRAPS[0] + STRAP, STRAPS[1] - STRAP, STRAPS[1] + STRAP, 1]
per = [9, 6, 18, 6, 9]
cols = [0.0]
for a, b, n in zip(edges, edges[1:], per):
    s = np.linspace(a, b, n + 1)[1:]
    if a == 0 or b == 1:
        # (Closer together where the armhole is steep.)
        k = np.linspace(0, 1, n + 1)[1:]
        s = a + (b - a) * (1 - (1 - k) ** 1.5 if a == 0 else k**1.5)
    cols += list(s)
assert len(cols) == NC + 1

vs, uv, panel = [], [], []
for side in (0, 1):
    for i, u in enumerate(cols):
        t = top(u, NECK_BACK if side == 0 else NECK_FRONT)
        for j in range(NR + 1):
            v = t + (1 - t) * (j / NR)
            x = (u - 0.5) * W
            bulge = 0.1 * (1 - (2 * u - 1) ** 2) * min(1, v / 0.12)
            y = (0.012 + bulge) * (1 if side == 0 else -1) + 0.003 * rnd.standard_normal()
            vs.append((x, y, -v * L))
            uv.append((u, v))
            panel.append(side)
at = lambda side, i, j: side * (NC + 1) * (NR + 1) + i * (NR + 1) + j
fs = []
for side in (0, 1):
    for i in range(NC):
        for j in range(NR):
            q = (at(side, i, j), at(side, i, j + 1), at(side, i + 1, j + 1), at(side, i + 1, j))
            fs.append(q if side == 0 else q[::-1])
# Sewn: down its sides from its armholes, along the tops of its straps.
sew = {}
for i, u in enumerate(cols):
    if i in (0, NC):
        for j in range(NR + 1):
            sew[at(1, i, j)] = at(0, i, j)
    elif top(u, 0) == 0 and min(abs(u - s) for s in STRAPS) <= STRAP + 1e-9:
        sew[at(1, i, 0)] = at(0, i, 0)
for a, b in sew.items():
    m = (vs[a][0], 0.0, vs[a][2])
    vs[a] = vs[b] = m
ids = np.arange(len(vs))
for a, b in sew.items():
    ids[a] = b
keep = np.unique(ids)
new = {int(k): n for n, k in enumerate(keep)}
sim_v = [vs[k] for k in keep]
sim_f = [tuple(new[int(ids[k])] for k in f) for f in fs]

scene = bpy.context.scene
for o in list(bpy.data.objects):
    bpy.data.objects.remove(o)
me = bpy.data.meshes.new("jersey")
me.from_pydata(sim_v, [], sim_f)
ob = bpy.data.objects.new("jersey", me)
scene.collection.objects.link(ob)

# WHERE IT IS HELD: pinched at the outer top corner of each strap - the
# cloth there gathered a little into the hand - and the hands brought a
# little closer together than it is wide, so its neck sags between them.
HELD_U = STRAP * 0.95
pin = ob.vertex_groups.new(name="pin")
hooks = []
for s, way in ((0, -1), (1, 1)):
    corner = np.array(((STRAPS[s] + way * STRAP * 0.62 - 0.5) * W, 0, 0))
    near = [
        n
        for n, p in enumerate(sim_v)
        if abs(p[0] - corner[0]) < HELD_U * W * 0.55 and p[2] > -0.075
    ]
    pin.add(near, 1.0, "REPLACE")
    hooks.append((near, corner, way))
SPAN0 = hooks[1][1][0] - hooks[0][1][0]
CLOSER = 0.05
ob.shape_key_add(name="Basis")
k = ob.shape_key_add(name="held")
for near, corner, way in hooks:
    for n in near:
        p = np.array(sim_v[n])
        d = p - corner
        # (Gathered, and turned in a little the way a hand has it.)
        d[0] *= 0.72
        d[1] += 0.03 * math.sin(d[0] * 60) * 0.5
        q = corner + d + np.array((-way * CLOSER / 2, 0, 0))
        q[2] += 0.10 * way * (p[0] - corner[0])
        k.data[n].co = q
k.value = 0
k.keyframe_insert("value", frame=1)
k.value = 1
k.keyframe_insert("value", frame=12)

cl = ob.modifiers.new("cloth", "CLOTH")
st = cl.settings
st.quality = 12
st.mass = 0.12
st.air_damping = 1
st.tension_stiffness = 40
st.compression_stiffness = 40
st.shear_stiffness = 60
st.bending_stiffness = 110
st.vertex_group_mass = "pin"
co = cl.collision_settings
co.use_self_collision = True
co.self_distance_min = 0.012
co.distance_min = 0.01
co.collision_quality = 3
scene.gravity = (0, 0, -32.2)
FR = int(os.environ.get("FRAMES", "90"))
cl.point_cache.frame_start = 1
cl.point_cache.frame_end = FR
AIR = float(os.environ.get("AIR", "3"))
# (A breath of air as it settles: no two sides of it the same.)
w = bpy.data.objects.new("air", None)
scene.collection.objects.link(w)
w.location = (1.5, 3, -1)
bpy.context.view_layer.objects.active = w
w.select_set(True)
bpy.ops.object.forcefield_toggle()
w.field.type = "TURBULENCE"
w.field.size = 1.1
w.field.seed = int(os.environ.get("SEED", "2"))
w.field.noise = 1
for f, s in ((1, AIR), (30, AIR), (50, 0)):
    w.field.strength = s
    w.field.keyframe_insert("strength", frame=f)
for f in range(1, FR + 1):
    scene.frame_set(f)
dg = bpy.context.evaluated_depsgraph_get()
done = ob.evaluated_get(dg).to_mesh()
P = np.array([v.co[:] for v in done.vertices])
print("bounds", P.min(0), P.max(0), "span", SPAN0 - CLOSER)

# Evened out a little (the solver's own noise, not its folds).
nb = [[] for _ in range(len(P))]
for a, b in {tuple(sorted(e.vertices)) for e in done.edges}:
    nb[a].append(b)
    nb[b].append(a)
for _ in range(2):
    P = np.array([0.5 * P[i] + 0.5 * P[nb[i]].mean(0) if len(nb[i]) >= 4 else P[i] for i in range(len(P))])

# (Held taut between two hands it hangs flatter than two strings would have
# it.)
P[:, 1] *= 0.55

tris = [(f[0], f[1], f[2]) for f in sim_f] + [(f[0], f[2], f[3]) for f in sim_f]
bvh = BVHTree.FromPolygons([tuple(p) for p in P], tris)
# Each point's normal, out of its own panel's side; how much of what is
# round it it sees (from in front: the lights are over and before it).
full = P[[new[int(ids[k])] for k in range(len(vs))]]
N = np.zeros_like(full)
for f in fs:
    a, b, c, d = (full[k] for k in f)
    n = np.cross(c - a, d - b)
    for kk in f:
        N[kk] += n
N /= np.linalg.norm(N, axis=1, keepdims=True) + 1e-9
if N[: len(N) // 2, 1].mean() < 0:
    N = -N
dirs = rnd.standard_normal((72, 3))
dirs /= np.linalg.norm(dirs, axis=1, keepdims=True)
light = np.zeros(len(full))
for k in range(len(full)):
    n = Vector(N[k])
    o = Vector(full[k]) + n * 0.01
    got = tot = 0.0
    for d in dirs:
        d = Vector(d)
        c = d.dot(n)
        if c < 0:
            d, c = -d, -c
        tot += c
        if bvh.ray_cast(o, d, 1.2)[0] is None:
            got += c
    light[k] = got / tot
print("light", light.min(), light.mean())

H = SPAN0 - CLOSER
UNIT = 1 / 4096
name = os.environ.get("EXPORT")
if name:
    fine, coarse = [], []
    for step, out, sides in ((1, fine, ((0, 1), (1, 2))), (2, coarse, ((0, 2), (1, 4)))):
        for side, s in sides:
            for i in range(0, NC, s):
                for j in range(0, NR, s):
                    q = (at(side, i, j), at(side, i, j + s), at(side, i + s, j + s), at(side, i + s, j))
                    q = q if side == 0 else q[::-1]
                    out += [q[0], q[1], q[2], q[0], q[2], q[3]]
    b = struct.pack("<4sIIIIff", b"HUNG", 1, len(full), len(fine), len(coarse), UNIT, H)
    for k in range(len(full)):
        p = np.round(full[k] / UNIT).astype(int)
        n = np.round(N[k] * 127).astype(int)
        a = int(round(light[k] * 127)) * 2 + panel[k]
        b += struct.pack("<hhhhHHbbbB", *p, 0, int(uv[k][0] * 65535), int(uv[k][1] * 65535), *n, a)
    b += np.array(fine + coarse, np.uint16).tobytes()
    b += b"\0" * (-len(b) % 4)
    open(name, "wb").write(b)
    print("wrote", name, len(b), "bytes", len(full), "points", len(fine) // 3, len(coarse) // 3, "faces")

png = os.environ.get("RENDER")
if png:
    m2 = bpy.data.meshes.new("done")
    m2.from_pydata([tuple(p) for p in P], [], sim_f)
    m2.polygons.foreach_set("use_smooth", [True] * len(sim_f))
    o2 = bpy.data.objects.new("done", m2)
    scene.collection.objects.link(o2)
    ob.hide_render = True
    mat = bpy.data.materials.new("m")
    mat.use_nodes = True
    mat.node_tree.nodes["Principled BSDF"].inputs["Base Color"].default_value = (0.05, 0.25, 0.3, 1)
    mat.node_tree.nodes["Principled BSDF"].inputs["Roughness"].default_value = 0.85
    m2.materials.append(mat)
    for loc, e, s in (((-2, 5, 3), 260, 1.5), ((4, 4, 1), 60, 2)):
        ld = bpy.data.lights.new("l", "AREA")
        ld.energy = e
        ld.size = s
        lo = bpy.data.objects.new("l", ld)
        lo.location = loc
        lo.rotation_euler = (Vector((0, 0, -1.2)) - Vector(loc)).to_track_quat("-Z", "Y").to_euler()
        scene.collection.objects.link(lo)
    cam = bpy.data.cameras.new("c")
    cam.lens = 60
    co2 = bpy.data.objects.new("c", cam)
    co2.location = (0.9, 6, -0.6)
    co2.rotation_euler = (Vector((0, 0, -1.2)) - co2.location).to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(co2)
    scene.camera = co2
    scene.world = bpy.data.worlds.new("w")
    scene.world.use_nodes = True
    scene.world.node_tree.nodes["Background"].inputs[0].default_value = (0.4, 0.4, 0.42, 1)
    scene.render.engine = "CYCLES"
    scene.cycles.samples = 24
    scene.render.resolution_x = 520
    scene.render.resolution_y = 640
    scene.render.filepath = png
    bpy.ops.render.render(write_still=True)
