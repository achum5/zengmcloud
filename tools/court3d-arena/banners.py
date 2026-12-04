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

# THE SHAPES (see src/common/realBanners.ts, BANNER_SHAPES and
# bannerOutline, written out for this by tools/court3d-arena/bannerShapes.ts):
# each cut as cloth to its outline, in its units - 100 across, (0, 0) its top
# left corner, its sleeve the top so many units - so many feet across.
import json

SHAPES_JSON = os.environ.get("SHAPES") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "banner-shapes.json")
with open(SHAPES_JSON) as fh:
    SPEC = json.load(fh)
SLEEVE = SPEC["sleeve"]
ONLY = [s for s in os.environ.get("ONLY", "").split(",") if s]
SHAPE_KEYS = [k for k in SPEC["shapes"] if not ONLY or k in ONLY]
# The pole: through the sleeve, out past it either side, a knob on each
# end; the cables from it this far either side of its middle (of its width).
POLE_R = 0.07
KNOB_R = 0.12
CABLE_AT = (167.0 - 91.0) / 164.0
CABLE_R = 0.018
# (Built this long for its shade; the game stretches its top up to the
# steel.)
CABLE_BUILT = 6.0
VARIANTS = int(os.environ.get("VARIANTS", "2"))


class Shape:
    def __init__(self, key):
        d = SPEC["shapes"][key]
        self.key = key
        self.ft = d["ft"]
        self.aspect = d["aspect"]
        self.outline = [tuple(p) for p in d["outline"]]
        self.H = 100.0 * self.aspect
        self.unit = self.ft / 100.0
        self.W = self.ft
        self.Hft = self.H * self.unit
        # (The game's own banner: its sleeve the old bar, 16 units of 164.)
        self.sleeve = 16 * 100 / 164 if key == "notch" else SLEEVE
        # The cloth: a point every few units, across and down.
        self.nx = 24 if self.ft > 8 else 20
        cell = 100.0 / self.nx
        self.ny = max(6, int(math.ceil(self.H / cell)))
        self.UX = np.linspace(0, 100, self.nx + 1)
        self.UY = np.linspace(0, self.H, self.ny + 1)
        self.pin_y = max(self.sleeve, self.UY[1]) + 0.01
        self.used, self.faces = self.grid_faces()

    def inside(self, ux, uy, slack=0.01):
        """Whether a point (units) is on the banner (its outline, a hair
        out)."""
        pts = self.outline
        n = len(pts)
        hit = False
        for k in range(n):
            (x0, y0), (x1, y1) = pts[k], pts[(k + 1) % n]
            if (y0 > uy) != (y1 > uy):
                x = x0 + (uy - y0) * (x1 - x0) / (y1 - y0)
                if ux < x:
                    hit = not hit
        if hit:
            return True
        # (On its edge.)
        for k in range(n):
            (x0, y0), (x1, y1) = pts[k], pts[(k + 1) % n]
            dx, dy = x1 - x0, y1 - y0
            L = dx * dx + dy * dy
            t = 0 if L == 0 else max(0, min(1, ((ux - x0) * dx + (uy - y0) * dy) / L))
            if math.hypot(ux - x0 - t * dx, uy - y0 - t * dy) <= slack:
                return True
        return False

    def to_ft(self, ux, uy):
        """Where a point of the banner (units) hangs flat (feet): its
        sleeve's top on the pole's top."""
        return ((ux - 50) * self.unit, -uy * self.unit + POLE_R)

    def grid_faces(self):
        """The cells of the grid that are any of them on the banner."""
        UX, UY, NX = self.UX, self.UY, self.nx
        faces = []
        for j in range(self.ny):
            for i in range(NX):
                c = [(UX[i], UY[j]), (UX[i + 1], UY[j]), (UX[i + 1], UY[j + 1]), (UX[i], UY[j + 1])]
                mids = c + [((UX[i] + UX[i + 1]) / 2, (UY[j] + UY[j + 1]) / 2)]
                # (Corners a cell's width in from its edges too, so a thin
                # point of it - a strap - is not lost.)
                for fx in (0.25, 0.75):
                    for fy in (0.25, 0.75):
                        mids.append((UX[i] + fx * (UX[i + 1] - UX[i]), UY[j] + fy * (UY[j + 1] - UY[j])))
                if any(self.inside(x, y) for x, y in mids):
                    faces.append((j * (NX + 1) + i, j * (NX + 1) + i + 1, (j + 1) * (NX + 1) + i + 1, (j + 1) * (NX + 1) + i))
        used = sorted({k for f in faces for k in f})
        remap = {k: n for n, k in enumerate(used)}
        return used, [tuple(remap[k] for k in f) for f in faces]


SHAPES = [Shape(k) for k in SHAPE_KEYS]


# ---- The cloth ----------------------------------------------------------------
def cloth(sh, seed):
    """One banner let hang: flat but for a little slack in folds down it
    (its own), its sleeve held on the pole, a draught on it (its own)."""
    rnd = random.Random(seed)
    # Folds: a few soft waves across it, slack it hangs out of (as deep on
    # a big one as a small).
    waves = [(rnd.uniform(1.5, 3.5), rnd.uniform(0, 2 * math.pi), rnd.uniform(0.08, 0.15) * sh.ft / 6) for _ in range(3)]
    verts, uvs, pin = [], [], []
    for k in sh.used:
        j, i = divmod(k, sh.nx + 1)
        ux, uy = sh.UX[i], sh.UY[j]
        x, z = sh.to_ft(ux, uy)
        held = uy <= sh.pin_y and sh.inside(ux, uy, slack=100 / sh.nx * 0.6)
        y = POLE_R + 0.012
        if not held:
            # (The folds grow in from the sleeve.)
            grow = min(1.0, max(0.0, uy - sh.sleeve) / 25)
            y += grow * sum(a * math.sin(2 * math.pi * f * ux / 100 + p) for f, p, a in waves)
        verts.append(Vector((x * FT, y * FT, z * FT)))
        uvs.append((ux / 100, uy / sh.H))
        pin.append(1.0 if held else 0.0)
    me = bpy.data.meshes.new(f"{sh.key}{seed}")
    me.from_pydata([tuple(v) for v in verts], [], sh.faces)
    me.update()
    ob = bpy.data.objects.new(f"{sh.key}{seed}", me)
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


# Each shape's banners as they hang, a mesh of its own each (no cloth on it
# now), for its shade and the game's.
for sh in SHAPES:
    sh.hung = []
    for v in range(VARIANTS):
        ob, uvs, rnd = cloth(sh, 11 + v * 7)
        pts = settle(ob, rnd)
        bpy.data.objects.remove(ob)
        me = bpy.data.meshes.new(f"hung-{sh.key}{v}")
        me.from_pydata([tuple(p) for p in pts], [], sh.faces)
        me.update()
        for poly in me.polygons:
            poly.use_smooth = True
        h = bpy.data.objects.new(f"hung-{sh.key}{v}", me)
        scene.collection.objects.link(h)
        h.hide_render = True
        sh.hung.append((h, uvs))
        print("hung", sh.key, v, "points", len(pts), "lowest", round(min(p.z for p in pts), 2), "deepest", round(max(abs(p.y) for p in pts), 2), flush=True)


# ---- The pole, its knobs, the cables --------------------------------------------
# Each point: where it is, the middle of the rod it is on (the game keeps
# a rod at least a pixel wide round it), its normal, whether the game
# stretches it up to the steel.


def rod(HW_PTS, HW_TRIS, a, b, r, sides, stretch_top=False):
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


def knob(HW_PTS, HW_TRIS, c, r, n=6):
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


def hardware(sh):
    """A shape's pole (as long as it is wide), its knobs, its cables."""
    HW_PTS, HW_TRIS = [], []
    half = sh.W / 2 + 0.3
    rod(HW_PTS, HW_TRIS, (-half, 0, 0), (half, 0, 0), POLE_R, 8)
    knob(HW_PTS, HW_TRIS, (-half - KNOB_R * 0.7, 0, 0), KNOB_R)
    knob(HW_PTS, HW_TRIS, (half + KNOB_R * 0.7, 0, 0), KNOB_R)
    for x in (-CABLE_AT * sh.W, CABLE_AT * sh.W):
        rod(HW_PTS, HW_TRIS, (x, 0, POLE_R * 0.5), (x, 0, CABLE_BUILT), CABLE_R, 5, stretch_top=True)
    # (Each triangle wound to face out, the way its points' normals do.)
    for j, (p0, p1, p2) in enumerate(HW_TRIS):
        a_, b_, c_ = HW_PTS[p0][0], HW_PTS[p1][0], HW_PTS[p2][0]
        if (b_ - a_).cross(c_ - a_).dot(HW_PTS[p0][2] + HW_PTS[p1][2] + HW_PTS[p2][2]) < 0:
            HW_TRIS[j] = (p0, p2, p1)
    me = bpy.data.meshes.new(f"pole-{sh.key}")
    me.from_pydata([tuple(p[0]) for p in HW_PTS], [], HW_TRIS)
    me.update()
    for poly in me.polygons:
        poly.use_smooth = True
    ob = bpy.data.objects.new(f"pole-{sh.key}", me)
    scene.collection.objects.link(ob)
    ob.hide_render = True
    sh.hw_pts, sh.hw_tris, sh.pole = HW_PTS, HW_TRIS, ob


for sh in SHAPES:
    hardware(sh)


def mat(name, color, rough, metal=0.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = color
    b.inputs["Roughness"].default_value = rough
    b.inputs["Metallic"].default_value = metal
    return m


CLOTH_MAT = mat("cloth", (0.5, 0.08, 0.1, 1), 0.9)
POLE_MAT = mat("pole", (0.6, 0.6, 0.62, 1), 0.35, 1.0)
for sh in SHAPES:
    sh.pole.data.materials.append(POLE_MAT)
    for h, uvs in sh.hung:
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
#   header: "BNR\0", version (2), shapes (u32 each)
#   each shape (40 bytes): its name (12 bytes, ASCII, 0-padded), variants,
#     cloth points, cloth indices, hardware points, hardware indices (u32
#     each); its width and height (f32 each, feet)
#   then each shape's, in order:
#     each variant's cloth points: x, y, z (f32 each, feet round the pole's
#       middle), its normal (i8 x 3) and its light (u8: how much of it is
#       left it), where it is on the banner's picture (u16 x 2: across, down)
#     the cloth's indices (u16, all the variants the same), padded to 4
#     the hardware's points: x, y, z, the middle of its rod x, y, z (f32
#       each), its normal (i8 x 3), whether it stretches up to the steel (u8)
#     the hardware's indices (u16), padded to 4
def export(path):
    scene.cycles.samples = SAMPLES
    blocks = []
    heads = []
    for sh in SHAPES:
        for o in scene.objects:
            o.hide_render = True
        sh.pole.hide_render = False
        cloth_recs = []
        for n, (h, uvs) in enumerate(sh.hung):
            # (Each with its pole, by itself.)
            for o, _ in sh.hung:
                o.hide_render = o is not h
            ao = bake_ao(h)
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
                rec["uv"][k] = (round(65535 * min(1, max(0, u))), round(65535 * min(1, max(0, vv))))
            cloth_recs.append(rec)
            print("shape", sh.key, "variant", n, "ao", round(float(ao.min()), 2), round(float(ao.mean()), 2), flush=True)
        idx = np.array([t for f in sh.faces for t in ((f[0], f[1], f[2]), (f[0], f[2], f[3]))], dtype="<u2").reshape(-1)
        hw = np.zeros(len(sh.hw_pts), dtype=[("p", "<f4", 3), ("c", "<f4", 3), ("n", "i1", 3), ("s", "u1")])
        for k, (p, c, n, st) in enumerate(sh.hw_pts):
            hw["p"][k] = tuple(p)
            hw["c"][k] = tuple(c)
            hw["n"][k] = [max(-127, min(127, round(127 * v))) for v in n]
            hw["s"][k] = 255 if st else 0
        hidx = np.array(sh.hw_tris, dtype="<u2").reshape(-1)
        heads.append(struct.pack("<12sIIIIIff", sh.key.encode("ascii"), len(sh.hung), len(sh.used), len(idx), len(sh.hw_pts), len(hidx), sh.W, sh.Hft))
        out = b"".join(r.tobytes() for r in cloth_recs) + idx.tobytes()
        if idx.nbytes % 4:
            out += b"\0\0"
        out += hw.tobytes() + hidx.tobytes()
        if hidx.nbytes % 4:
            out += b"\0\0"
        blocks.append(out)
    with open(path, "wb") as fh:
        fh.write(struct.pack("<4sII", b"BNR\0", 2, len(SHAPES)))
        for h in heads:
            fh.write(h)
        for b in blocks:
            fh.write(b)
    print("wrote", path, "shapes", len(SHAPES), "bytes", os.path.getsize(path))


if EXPORT:
    export(EXPORT)

if PREVIEW:
    # Side by side, under a light from below and in front (the court's).
    for o in scene.objects:
        o.hide_render = True
    x = 0.0
    placed = []
    for sh in SHAPES:
        h, _ = sh.hung[0]
        x += sh.W / 2
        h.hide_render = False
        h.location.x = x
        p = bpy.data.objects.new(f"pole-shown-{sh.key}", sh.pole.data)
        p.location.x = x
        scene.collection.objects.link(p)
        x += sh.W / 2 + 1.5
    for o in scene.objects:
        if not o.hide_render:
            o.location.x -= x / 2
    # A picture on them: squares, to see the cloth's folds by.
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
    for loc, en in (((0, 40, -25), 12000), ((-40, 8, 4), 8000)):
        L = bpy.data.lights.new("l", "POINT")
        L.energy = en
        L.shadow_soft_size = 3
        lo = bpy.data.objects.new("l", L)
        lo.location = loc
        scene.collection.objects.link(lo)
    cam = bpy.data.cameras.new("cam")
    cam.lens = 30
    co = bpy.data.objects.new("cam", cam)
    co.location = (4, 52, -10)
    d = Vector((0, 0, -6)) - co.location
    co.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(co)
    scene.camera = co
    scene.cycles.samples = 32
    scene.render.resolution_x, scene.render.resolution_y = 1600, 600
    scene.render.filepath = os.path.join(OUT, "banners-preview.png")
    bpy.ops.render.render(write_still=True)
    print("preview", scene.render.filepath)
