# A TOOL, not part of the game: the banners hung in the rafters, made in
# Blender - each a cloth banner (the game's banner shape: a sleeve across
# its top, a field under it, a notched tail) let hang in Blender's cloth
# simulation from a pole through its sleeve, the pole on two cables up to
# the roof's steel - drawn on the graphics card (see
# src/ui/views/LiveGame/court3d/bowlGl.ts) with what is on each painted by
# the game, as the league's titles and retired numbers are (see
# arena.ts paintBanners), onto the cloth as it hangs.
#
# A few of them, each hung a little differently (its own slack, its own
# draught), so a row of them is not one banner over and over. The cloth's
# shade from its own folds and the pole (Cycles' ambient occlusion) is kept
# on each of its points; the building's light is put on as it is drawn.
#
#   python runbpy.py tools/court3d-arena/banners.py <out dir>
#     PREVIEW=1: a Cycles picture of them
#     EXPORT=public/img/arena/banners.bin: the game's
#
# Feet, round the middle of the pole: x along it, y out of the banner's face,
# z up. Simulated in meters.
import math
import os
import random
import struct
import sys

import bpy
import numpy as np
from mathutils import Vector

argv = [a for a in sys.argv[sys.argv.index("--") + 1 :] if a != "--"] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-banners"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = os.environ.get("PREVIEW")
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "128"))
FRAMES = int(os.environ.get("FRAMES", "90"))

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene
FT = 0.3048

# The banner as the game paints one (see arena.ts, ChampionshipBanner): in
# its own units, its sleeve across the top from (9, 16) to (173, 32), the
# field under it from x 12 to 170 down to 222.9 at its sides and 247 at the
# tail's point. This many feet a unit (6 ft across the sleeve).
U0X, U1X, U0Y, U1Y = 9.0, 173.0, 16.0, 247.0
SLEEVE_Y = 32.0
FT_UNIT = 6.0 / (U1X - U0X)
W = (U1X - U0X) * FT_UNIT
H = (U1Y - U0Y) * FT_UNIT
# The pole: through the sleeve, out past it either side, a knob on each
# end; the cables from it this far either side of its middle (the units
# the game's picture hangs them at).
POLE_R = 0.07
POLE_HALF = W / 2 + 0.3
KNOB_R = 0.12
CABLE_X = (167.0 - 91.0) * FT_UNIT
CABLE_R = 0.018
# (Built this long for its shade; the game stretches its top up to the
# steel.)
CABLE_BUILT = 6.0
# The cloth: so many points across and down.
NX, NY = 22, 30
VARIANTS = int(os.environ.get("VARIANTS", "3"))


def inside(ux, uy):
    """Whether a point (units) is on the banner."""
    if uy <= SLEEVE_Y:
        return U0X - 0.01 <= ux <= U1X + 0.01
    if ux < 12 - 0.01 or ux > 170 + 0.01:
        return False
    # (The tail: from (12, 222.9) and (170, 222.9) down to (91, 247).)
    edge = 222.9 + (247 - 222.9) * (1 - abs(ux - 91) / 79)
    return uy <= edge + 0.01


def to_ft(ux, uy):
    """Where a point of the banner (units) hangs flat (feet): its sleeve's
    top on the pole's top."""
    return ((ux - (U0X + U1X) / 2) * FT_UNIT, -(uy - U0Y) * FT_UNIT + POLE_R)


# ---- The cloth ----------------------------------------------------------------
UX = np.linspace(U0X, U1X, NX + 1)
UY = np.linspace(U0Y, U1Y, NY + 1)


def grid_faces():
    """The cells of the grid that are any of them on the banner."""
    faces = []
    for j in range(NY):
        for i in range(NX):
            c = [(UX[i], UY[j]), (UX[i + 1], UY[j]), (UX[i + 1], UY[j + 1]), (UX[i], UY[j + 1])]
            mids = c + [((UX[i] + UX[i + 1]) / 2, (UY[j] + UY[j + 1]) / 2)]
            if any(inside(x, y) for x, y in mids):
                faces.append((j * (NX + 1) + i, j * (NX + 1) + i + 1, (j + 1) * (NX + 1) + i + 1, (j + 1) * (NX + 1) + i))
    used = sorted({k for f in faces for k in f})
    remap = {k: n for n, k in enumerate(used)}
    return used, [tuple(remap[k] for k in f) for f in faces]


USED, FACES = grid_faces()


def cloth(seed):
    """One banner let hang: flat but for a little slack in folds down it
    (its own), its sleeve held on the pole, a draught on it (its own)."""
    rnd = random.Random(seed)
    # Folds: a few soft waves across it, slack it hangs out of.
    waves = [(rnd.uniform(1.5, 3.5), rnd.uniform(0, 2 * math.pi), rnd.uniform(0.08, 0.15)) for _ in range(3)]
    verts, uvs, pin = [], [], []
    for k in USED:
        j, i = divmod(k, NX + 1)
        ux, uy = UX[i], UY[j]
        x, z = to_ft(ux, uy)
        held = uy <= SLEEVE_Y + 0.01
        y = POLE_R + 0.012
        if not held:
            # (The folds grow in from the sleeve.)
            grow = min(1.0, (uy - SLEEVE_Y) / 40)
            y += grow * sum(a * math.sin(2 * math.pi * f * (ux - U0X) / (U1X - U0X) + p) for f, p, a in waves)
        verts.append(Vector((x * FT, y * FT, z * FT)))
        uvs.append(((ux - U0X) / (U1X - U0X), (uy - U0Y) / (U1Y - U0Y)))
        pin.append(1.0 if held else 0.0)
    me = bpy.data.meshes.new(f"banner{seed}")
    me.from_pydata([tuple(v) for v in verts], [], FACES)
    me.update()
    ob = bpy.data.objects.new(f"banner{seed}", me)
    scene.collection.objects.link(ob)
    for poly in me.polygons:
        poly.use_smooth = True
    vg = ob.vertex_groups.new(name="pin")
    for n, w in enumerate(pin):
        if w > 0:
            vg.add([n], 1.0, "REPLACE")
    mod = ob.modifiers.new("cloth", "CLOTH")
    s = mod.settings
    # Heavy banner cloth (a felt or twill, sewn): stiff to bend, not to
    # stretch, a little air on it.
    s.quality = 10
    s.mass = 0.45
    s.tension_stiffness = 40
    s.compression_stiffness = 40
    s.shear_stiffness = 20
    s.bending_stiffness = 4.0
    s.air_damping = 2.0
    s.vertex_group_mass = "pin"
    s.pin_stiffness = 1.0
    mod.point_cache.frame_start = 1
    mod.point_cache.frame_end = FRAMES
    return ob, uvs, rnd


def settle(ob, rnd):
    # Its own draught: a breath of air across the building on it.
    bpy.ops.object.effector_add(type="WIND")
    wind = bpy.context.active_object
    wind.field.strength = rnd.uniform(0.4, 0.8)
    wind.field.noise = rnd.uniform(0.5, 1.2)
    wind.field.seed = rnd.randint(1, 100)
    a = rnd.uniform(-0.6, 0.6)
    wind.rotation_euler = (math.radians(90), 0, a)
    wind.location = (ob.location.x, -3, 0)
    scene.frame_start, scene.frame_end = 1, FRAMES
    for f in range(1, FRAMES + 1):
        scene.frame_set(f)
    dg = bpy.context.evaluated_depsgraph_get()
    ev = ob.evaluated_get(dg)
    m = ev.to_mesh()
    pts = [Vector(v.co) / FT for v in m.vertices]
    ev.to_mesh_clear()
    bpy.data.objects.remove(wind)
    return pts


BANNERS = []
for v in range(VARIANTS):
    ob, uvs, rnd = cloth(11 + v * 7)
    ob.location.x = 0
    pts = settle(ob, rnd)
    BANNERS.append((ob, uvs, pts))
    # (Each by itself: hidden while the next hangs.)
    ob.hide_viewport = True
    ob.hide_render = True
    print("hung", ob.name, "lowest", round(min(p.z for p in pts), 2), "deepest", round(max(abs(p.y) for p in pts), 2))

# Each banner as it hangs, a mesh of its own (no cloth on it now), for its
# shade and the game's.
HUNG = []
for n, (ob, uvs, pts) in enumerate(BANNERS):
    me = bpy.data.meshes.new(f"hung{n}")
    me.from_pydata([tuple(p) for p in pts], [], FACES)
    me.update()
    for poly in me.polygons:
        poly.use_smooth = True
    h = bpy.data.objects.new(f"hung{n}", me)
    scene.collection.objects.link(h)
    HUNG.append((h, uvs))


# ---- The pole, its knobs, the cables --------------------------------------------
# Each point: where it is, the middle of the rod it is on (the game keeps
# a rod at least a pixel wide round it), its normal, whether the game
# stretches it up to the steel.
HW_PTS = []
HW_TRIS = []


def rod(a, b, r, sides, stretch_top=False):
    a, b = Vector(a), Vector(b)
    d = (b - a).normalized()
    up = Vector((0, 0, 1)) if abs(d.z) < 0.9 else Vector((1, 0, 0))
    n1 = d.cross(up).normalized()
    n2 = d.cross(n1)
    rings = []
    for end, c in ((0, a), (1, b)):
        ring = []
        for s in range(sides):
            th = 2 * math.pi * s / sides
            n = n1 * math.cos(th) + n2 * math.sin(th)
            HW_PTS.append((c + n * r, c, n, 1 if (stretch_top and end == 1) else 0))
            ring.append(len(HW_PTS) - 1)
        rings.append(ring)
    for s in range(sides):
        s1 = (s + 1) % sides
        p, q = rings
        HW_TRIS.append((p[s], q[s], q[s1]))
        HW_TRIS.append((p[s], q[s1], p[s1]))


def knob(c, r, n=6):
    c = Vector(c)
    rings = []
    for j in range(1, n):
        ph = math.pi * j / n
        ring = []
        for s in range(2 * n):
            th = 2 * math.pi * s / (2 * n)
            nn = Vector((math.cos(ph), math.sin(ph) * math.cos(th), math.sin(ph) * math.sin(th)))
            HW_PTS.append((c + nn * r, c, nn, 0))
            ring.append(len(HW_PTS) - 1)
        rings.append(ring)
    for cap, sign in ((rings[0], 1), (rings[-1], -1)):
        nn = Vector((sign, 0, 0))
        HW_PTS.append((c + nn * r, c, nn, 0))
        tip = len(HW_PTS) - 1
        for s in range(2 * n):
            HW_TRIS.append((tip, cap[s], cap[(s + 1) % (2 * n)]))
    for j in range(len(rings) - 1):
        for s in range(2 * n):
            s1 = (s + 1) % (2 * n)
            p, q = rings[j], rings[j + 1]
            HW_TRIS.append((p[s], q[s], q[s1]))
            HW_TRIS.append((p[s], q[s1], p[s1]))


rod((-POLE_HALF, 0, 0), (POLE_HALF, 0, 0), POLE_R, 8)
knob((-POLE_HALF - KNOB_R * 0.7, 0, 0), KNOB_R)
knob((POLE_HALF + KNOB_R * 0.7, 0, 0), KNOB_R)
for x in (-CABLE_X, CABLE_X):
    rod((x, 0, POLE_R * 0.5), (x, 0, CABLE_BUILT), CABLE_R, 5, stretch_top=True)
# (Each triangle wound to face out, the way its points' normals do.)
for j, (p0, p1, p2) in enumerate(HW_TRIS):
    a_, b_, c_ = HW_PTS[p0][0], HW_PTS[p1][0], HW_PTS[p2][0]
    if (b_ - a_).cross(c_ - a_).dot(HW_PTS[p0][2] + HW_PTS[p1][2] + HW_PTS[p2][2]) < 0:
        HW_TRIS[j] = (p0, p2, p1)
hme = bpy.data.meshes.new("pole")
hme.from_pydata([tuple(p[0]) for p in HW_PTS], [], HW_TRIS)
hme.update()
for poly in hme.polygons:
    poly.use_smooth = True
pole = bpy.data.objects.new("pole", hme)
scene.collection.objects.link(pole)


def mat(name, color, rough, metal=0.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = color
    b.inputs["Roughness"].default_value = rough
    b.inputs["Metallic"].default_value = metal
    return m


CLOTH_MAT = mat("cloth", (0.5, 0.08, 0.1, 1), 0.9)
pole.data.materials.append(mat("pole", (0.6, 0.6, 0.62, 1), 0.35, 1.0))
for h, uvs in HUNG:
    h.data.materials.append(CLOTH_MAT)
    uv = h.data.uv_layers.new(name="uv")
    for loop in h.data.loops:
        u, v = uvs[loop.vertex_index]
        uv.data[loop.index].uv = (u, 1 - v)

scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
world = bpy.data.worlds.new("world")
scene.world = world
# (Its shade from its own folds and the pole, not from the next banner.)
world.light_settings.distance = 0.6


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
# The file (see bannerData.ts), little-endian:
#   header: "BNR\0", version, variants, cloth points, cloth indices,
#     hardware points, hardware indices (u32 each); the banner's width and
#     height (f32 each, feet)
#   each variant's cloth points: x, y, z (f32 each, feet round the pole's
#     middle), its normal (i8 x 3) and its light (u8: how much of it is left
#     it), where it is on the banner's picture (u16 x 2: across, down)
#   the cloth's indices (u16, all the variants the same), padded to 4
#   the hardware's points: x, y, z, the middle of its rod x, y, z (f32
#     each), its normal (i8 x 3), whether it stretches up to the steel (u8)
#   the hardware's indices (u16), padded to 4
def export(path):
    scene.cycles.samples = SAMPLES
    for h, _ in HUNG:
        h.hide_render = False
    pole.hide_render = False
    cloth_recs = []
    for n, (h, uvs) in enumerate(HUNG):
        # (Each with the pole, by itself.)
        for o, _ in HUNG:
            o.hide_render = o is not h
        ao = bake_ao(h)
        h.data.calc_normals_split() if hasattr(h.data, "calc_normals_split") else None
        rec = np.zeros(len(h.data.vertices), dtype=[("p", "<f4", 3), ("n", "i1", 3), ("a", "u1"), ("uv", "<u2", 2)])
        for k, v in enumerate(h.data.vertices):
            nn = v.normal
            # (Its face's way: out of the banner, toward +y.)
            if nn.y < 0 and abs(nn.y) > 0.5:
                nn = -nn
            rec["p"][k] = tuple(v.co)
            rec["n"][k] = [max(-127, min(127, round(127 * c))) for c in nn]
            rec["a"][k] = round(255 * max(0.0, min(1.0, float(ao[k]))))
            u, vv = uvs[k]
            rec["uv"][k] = (round(65535 * u), round(65535 * vv))
        cloth_recs.append(rec)
        print("variant", n, "ao", round(float(ao.min()), 2), round(float(ao.mean()), 2))
    idx = np.array([t for f in FACES for t in ((f[0], f[1], f[2]), (f[0], f[2], f[3]))], dtype="<u2").reshape(-1)
    hw = np.zeros(len(HW_PTS), dtype=[("p", "<f4", 3), ("c", "<f4", 3), ("n", "i1", 3), ("s", "u1")])
    for k, (p, c, n, s) in enumerate(HW_PTS):
        hw["p"][k] = tuple(p)
        hw["c"][k] = tuple(c)
        hw["n"][k] = [max(-127, min(127, round(127 * v))) for v in n]
        hw["s"][k] = 255 if s else 0
    hidx = np.array(HW_TRIS, dtype="<u2").reshape(-1)
    with open(path, "wb") as fh:
        fh.write(struct.pack("<4sIIIIIIff", b"BNR\0", 1, len(HUNG), len(USED), len(idx), len(HW_PTS), len(hidx), W, H))
        for rec in cloth_recs:
            fh.write(rec.tobytes())
        fh.write(idx.tobytes())
        if idx.nbytes % 4:
            fh.write(b"\0\0")
        fh.write(hw.tobytes())
        fh.write(hidx.tobytes())
        if hidx.nbytes % 4:
            fh.write(b"\0\0")
    print("wrote", path, "variants", len(HUNG), "points", len(USED), "tris", len(idx) // 3, "hardware", len(HW_PTS), len(hidx) // 3, "bytes", os.path.getsize(path))


if EXPORT:
    export(EXPORT)

if PREVIEW:
    # Side by side, under a light from below and in front (the court's).
    for n, (h, _) in enumerate(HUNG):
        h.hide_render = False
        h.location.x = (n - (len(HUNG) - 1) / 2) * 7.5
    pole.hide_render = True
    for n, (h, _) in enumerate(HUNG):
        p = bpy.data.objects.new(f"pole{n}", hme)
        p.location.x = h.location.x
        scene.collection.objects.link(p)
    # A picture on them: stripes, to see the cloth's folds by.
    tex = bpy.data.images.new("check", 256, 256)
    px = np.zeros((256, 256, 4), dtype=np.float32)
    yy, xx = np.mgrid[0:256, 0:256]
    on = ((xx // 32 + yy // 32) % 2) == 0
    px[..., 0] = np.where(on, 0.55, 0.05)
    px[..., 1] = np.where(on, 0.06, 0.25)
    px[..., 2] = np.where(on, 0.08, 0.1)
    px[..., 3] = 1
    tex.pixels = px.reshape(-1)
    nt = CLOTH_MAT.node_tree
    ti = nt.nodes.new("ShaderNodeTexImage")
    ti.image = tex
    nt.links.new(ti.outputs["Color"], nt.nodes["Principled BSDF"].inputs["Base Color"])
    w = scene.world
    w.use_nodes = True
    w.node_tree.nodes["Background"].inputs["Color"].default_value = (0.08, 0.08, 0.09, 1)
    for loc, en in (((0, 30, -25), 6000), ((-30, 8, 4), 5000)):
        L = bpy.data.lights.new("l", "POINT")
        L.energy = en
        L.shadow_soft_size = 3
        lo = bpy.data.objects.new("l", L)
        lo.location = loc
        scene.collection.objects.link(lo)
    cam = bpy.data.cameras.new("cam")
    cam.lens = 40
    co = bpy.data.objects.new("cam", cam)
    co.location = (6, 26, -9)
    d = Vector((0, 0, -4.5)) - co.location
    co.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(co)
    scene.camera = co
    scene.cycles.samples = 48
    scene.render.resolution_x, scene.render.resolution_y = 1000, 600
    scene.render.filepath = os.path.join(OUT, "banners-preview.png")
    bpy.ops.render.render(write_still=True)
    print("preview", scene.render.filepath)
