# A TOOL, not part of the game: THE GAME BALL, modeled in Blender - its
# channels cut into it as they are on a real ball (the black rubber at the
# bottom, the leather's edge rolled down into it), its eight panels each
# cut from its own piece of leather (a shade apart), the leather mottled
# and pebbled - and what the game needs of it baked by Cycles onto the six
# faces of a cube round it (see src/ui/views/LiveGame/court3d/gpu/ballMap.ts):
# which way the surface faces where the channels bend it (less the ball's
# own round), and how much of the leather shows there and how light it is
# (the rubber none; a panel a shade lighter or darker; less down in a
# channel, where little light gets).
#
# Not here: the pebbles - each a couple of millimetres across, too fine for
# the cube; the game raises them itself as the same pebbles (see
# gameBall.ts PEBBLE_K), where the ball is near enough to show them - the
# leather's color (the season's, the game's: see gameBall.ts BALL_ERAS),
# and the maker's print (painted as the game draws: gameBall.ts paintPrint).
#
#   python runbpy.py tools/court3d-ball/ball.py -- <out dir>
#     EXPORT=public/img/ball/ball.bin: the game's (bump BALL_MAP_V in
#       gpu/ballMap.ts after it is run again); N: each face's size
#       (texels), SUB: the mesh's quads along each face's edge
#     PREVIEW=today,1975,1950: Cycles pictures of it in that season's
#       leather (SAMPLES, W)
#
# The ball's own frame (gameBall.ts): x out through the middle of the
# printed side, y square to the channel round its middle, z = x cross y -
# Blender's x, y and z as they are (so a normal baked in the object's
# space is one in the ball's). Metres.
import math
import os
import struct
import sys
import time
import zlib

import bpy
import numpy as np

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-ball"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = [c for c in os.environ.get("PREVIEW", "").split(",") if c]
N = int(os.environ.get("N", "256"))
SUB = int(os.environ.get("SUB", "384"))
SAMPLES = int(os.environ.get("SAMPLES", "96"))
PW = int(os.environ.get("W", "720"))

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

# THE BALL'S MEASURES. Size 7, 29.5 inches round; the channels' layout as
# gameBall.ts has it (CURVE_NEAR, CURVE_OUT): one round the middle, one at
# right angles to it, and a curved one ringing each end of x, crossing
# only the middle one. Millimetres: the rubber at a channel's bottom, half
# its width; the leather's rolled edge, across, down to it; how deep it is.
R_MM = 29.5 * 25.4 / (2 * math.pi)
R = R_MM / 1000
CURVE_NEAR = 0.84
CURVE_OUT = 0.52
RUBBER_HALF = 2.0
WALL = 1.7
DEPTH = 1.5
# The pebbles: a cell of them this many millimetres across, so high (as
# gameBall.ts PEBBLE_K, PEBBLE_H have them).
PEBBLE = 2.0
PEBBLE_H = 0.2

# The leather by season (sRGB, as gameBall.ts BALL_ERAS: kept the same),
# the rubber, and each panel's own shade of it (a seeded draw: the same
# every run).
ERAS = {
    "today": "#a05226",
    "1990": "#9e5c30",
    "1975": "#925630",
    "1950": "#7c4226",
}
RUBBER = "#1b1512"
PANEL_TONES = np.random.default_rng(29).uniform(-0.045, 0.045, 8)


def lin(h):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    return [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]


# THE CUBE ROUND IT, as the graphics card has one: each face's direction
# out for its (sc, tc) from -1 to 1 (+x, -x, +y, -y, +z, -z), laid out on
# the bake's picture three across and two up.
def face_dir(f, sc, tc):
    one = np.ones_like(sc)
    return [
        (one, -tc, -sc),
        (-one, -tc, sc),
        (sc, one, tc),
        (sc, -one, -tc),
        (sc, -tc, one),
        (-sc, -tc, -one),
    ][f]


def unit(x, y, z):
    l = np.sqrt(x * x + y * y + z * z)
    return x / l, y / l, z / l


def channel_distance(x, y, z):
    """How far (radians over the ball) a point on it is from the nearest
    channel, and which of the eight panels it is on (gameBall.ts
    channelDistance)."""
    ax = np.abs(x)
    rho = np.arccos(np.minimum(1.0, ax))
    phi = np.arctan2(np.abs(y), np.abs(z))
    c = np.cos(phi)
    want = CURVE_NEAR + CURVE_OUT * c * c
    slope = (CURVE_OUT * np.sin(2 * phi)) / np.maximum(0.2, np.sin(rho))
    curved = np.abs(rho - want) / np.sqrt(1 + slope * slope)
    d = np.minimum(np.minimum(np.arcsin(np.minimum(1.0, np.abs(y))), np.arcsin(np.minimum(1.0, ax))), curved)
    panel = (x > 0) * 4 + (y > 0) * 2 + (rho < want) * 1
    return d, panel


def depth_at(d_mm):
    """How far below the panels the surface is (mm), this far from a
    channel's middle: the rubber flat at the bottom, the leather's edge
    rolling up out of it to the panel."""
    t = np.clip((d_mm - (RUBBER_HALF - 0.35)) / (WALL + 0.35), 0.0, 1.0)
    s = t * t * t * (t * (t * 6 - 15) + 10)
    return DEPTH * (1 - s)


def leather_at(d_mm):
    """How much of it is leather (0: the rubber), a little soft."""
    return np.clip((d_mm - RUBBER_HALF) / 0.3 + 0.5, 0.0, 1.0)


# THE MESH: the cube's faces bent round onto the ball, each grid of SUB x
# SUB evenly spread by angle, the points the faces share made one.
t0 = time.time()
a = np.tan(np.linspace(-1, 1, SUB + 1) * math.pi / 4)
SC, TC = np.meshgrid(a, a)
pts, uvs = [], []
for f in range(6):
    pts.append(np.stack(unit(*face_dir(f, SC, TC)), axis=-1).reshape(-1, 3))
    col, row = f % 3, f // 3
    uvs.append(np.stack([(col + (SC + 1) / 2) / 3, (row + (TC + 1) / 2) / 2], axis=-1).reshape(-1, 2))
pts = np.concatenate(pts)
uvs = np.concatenate(uvs)
key = np.round(pts * 1e7).astype(np.int64)
uniq, first, inv = np.unique(key, axis=0, return_index=True, return_inverse=True)
inv = inv.reshape(-1)
P = pts[first]
d, panel = channel_distance(P[:, 0], P[:, 1], P[:, 2])
d_mm = d * R_MM
V = P * (R - depth_at(d_mm)[:, None] / 1000)
quads = []
per = (SUB + 1) ** 2
for f in range(6):
    i = np.arange(SUB)
    I, J = np.meshgrid(i, i)
    o = f * per
    q = np.stack([o + J * (SUB + 1) + I, o + J * (SUB + 1) + I + 1, o + (J + 1) * (SUB + 1) + I + 1, o + (J + 1) * (SUB + 1) + I], axis=-1).reshape(-1, 4)
    # (Round the same way out on every face: the cube's own faces go
    # round both ways, three of each.)
    a0, a1, a2 = pts[q[:, 0]], pts[q[:, 1]], pts[q[:, 3]]
    out = (np.cross(a1 - a0, a2 - a0) * a0).sum(axis=1)
    q[out < 0] = q[out < 0][:, ::-1]
    quads.append(q)
quads = np.concatenate(quads)
loop_uv = uvs[quads.reshape(-1)]
loop_v = inv[quads.reshape(-1)]
me = bpy.data.meshes.new("ball")
me.vertices.add(len(V))
me.vertices.foreach_set("co", V.reshape(-1).astype(np.float32))
me.loops.add(len(loop_v))
me.loops.foreach_set("vertex_index", loop_v.astype(np.int32))
me.polygons.add(len(quads))
me.polygons.foreach_set("loop_start", (np.arange(len(quads)) * 4).astype(np.int32))
me.polygons.foreach_set("loop_total", np.full(len(quads), 4, dtype=np.int32))
me.update(calc_edges=True)
me.validate()
me.polygons.foreach_set("use_smooth", np.ones(len(quads), dtype=bool))
uvl = me.uv_layers.new(name="cube")
uvl.data.foreach_set("uv", loop_uv.reshape(-1).astype(np.float32))
for name, values in (("leather", leather_at(d_mm)), ("tone", 1 + PANEL_TONES[panel])):
    at = me.attributes.new(name, "FLOAT", "POINT")
    at.data.foreach_set("value", values.astype(np.float32))
me.update()
ball = bpy.data.objects.new("ball", me)
scene.collection.objects.link(ball)
print("mesh", len(V), "points", len(quads), "faces", round(time.time() - t0, 1), "s")

# THE MATERIAL: the leather (its season's color, its panel's shade,
# mottled; pebbled, its sheen soft) and the rubber in the channels.
mat = bpy.data.materials.new("ball")
mat.use_nodes = True
nt = mat.node_tree
nt.nodes.clear()
node = nt.nodes.new
link = nt.links.new
outn = node("ShaderNodeOutputMaterial")
mix = node("ShaderNodeMixShader")
link(mix.outputs[0], outn.inputs["Surface"])
leather_w = node("ShaderNodeAttribute")
leather_w.attribute_name = "leather"
link(leather_w.outputs["Fac"], mix.inputs[0])
rub = node("ShaderNodeBsdfPrincipled")
rub.inputs["Base Color"].default_value = (*lin(RUBBER), 1)
rub.inputs["Roughness"].default_value = 0.62
link(rub.outputs[0], mix.inputs[1])
lea = node("ShaderNodeBsdfPrincipled")
lea.inputs["Roughness"].default_value = 0.48
link(lea.outputs[0], mix.inputs[2])
base = node("ShaderNodeRGB")
tone = node("ShaderNodeAttribute")
tone.attribute_name = "tone"
coords = node("ShaderNodeTexCoord")
mottle = node("ShaderNodeTexNoise")
mottle.inputs["Scale"].default_value = 30.0
mottle.inputs["Detail"].default_value = 6.0
mottle.inputs["Roughness"].default_value = 0.55
link(coords.outputs["Object"], mottle.inputs["Vector"])
mrange = node("ShaderNodeMapRange")
mrange.inputs["From Min"].default_value = 0.3
mrange.inputs["From Max"].default_value = 0.7
mrange.inputs["To Min"].default_value = 0.955
mrange.inputs["To Max"].default_value = 1.045
link(mottle.outputs["Fac"], mrange.inputs["Value"])
shade = node("ShaderNodeMath")
shade.operation = "MULTIPLY"
link(tone.outputs["Fac"], shade.inputs[0])
link(mrange.outputs["Result"], shade.inputs[1])
color = node("ShaderNodeVectorMath")
color.operation = "SCALE"
link(base.outputs[0], color.inputs[0])
link(shade.outputs[0], color.inputs["Scale"])
link(color.outputs[0], lea.inputs["Base Color"])
# The pebbles: a dome in each cell, a crease between them.
cells = node("ShaderNodeTexVoronoi")
cells.voronoi_dimensions = "3D"
cells.feature = "F1"
cells.inputs["Scale"].default_value = 1000 / PEBBLE
link(coords.outputs["Object"], cells.inputs["Vector"])
dome = node("ShaderNodeMapRange")
dome.interpolation_type = "SMOOTHSTEP"
dome.inputs["From Min"].default_value = 0.62
dome.inputs["From Max"].default_value = 0.2
link(cells.outputs["Distance"], dome.inputs["Value"])
bump = node("ShaderNodeBump")
bump.inputs["Distance"].default_value = PEBBLE_H / 1000
link(dome.outputs["Result"], bump.inputs["Height"])
link(bump.outputs["Normal"], lea.inputs["Normal"])
me.materials.append(mat)


def season(era):
    base.outputs[0].default_value = (*lin(ERAS[era]), 1)


season("today")


# THE BAKE: onto a picture three faces across and two up, N each.
def bake(kind, **kw):
    img = bpy.data.images.new(kind, 3 * N, 2 * N, alpha=True, float_buffer=True)
    img.colorspace_settings.name = "Non-Color"
    tex = nt.nodes.new("ShaderNodeTexImage")
    tex.image = img
    nt.nodes.active = tex
    for o in scene.objects:
        o.select_set(o is ball)
    t0 = time.time()
    with bpy.context.temp_override(selected_objects=[ball], selected_editable_objects=[ball], active_object=ball, object=ball):
        bpy.ops.object.bake(type=kind, target="IMAGE_TEXTURES", margin=2, **kw)
    print("baked", kind, round(time.time() - t0, 1), "s")
    px = np.zeros(3 * N * 2 * N * 4, dtype=np.float32)
    img.pixels.foreach_get(px)
    nt.nodes.remove(tex)
    return px.reshape(2 * N, 3 * N, 4)


def faces_of(atlas):
    """The six faces out of the bake's picture: each [t][s], t and s from
    0 to N - 1 as the card has them (a face's first row is its t = 0)."""
    return [atlas[(f // 3) * N : (f // 3 + 1) * N, (f % 3) * N : (f % 3 + 1) * N] for f in range(6)]


def texel_dirs(f):
    c = (np.arange(N) + 0.5) / N * 2 - 1
    S, T = np.meshgrid(c, c)
    return np.stack(unit(*face_dir(f, S, T)), axis=-1)


def png(path, rgba):
    h, w, ch = rgba.shape
    raw = b"".join(b"\x00" + rgba[y].tobytes() for y in range(h))

    def chunk(t, d):
        c = struct.pack(">I", len(d)) + t + d
        return c + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)

    with open(path, "wb") as fh:
        fh.write(b"\x89PNG\r\n\x1a\n")
        fh.write(chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 6 if ch == 4 else 2, 0, 0, 0)))
        fh.write(chunk(b"IDAT", zlib.compress(raw, 9)))
        fh.write(chunk(b"IEND", b""))


def filtered(rows):
    """Rows of bytes (each 4 a texel) filtered as a PNG's are, each the way
    that leaves least to store: a filter byte, then the row."""
    a = rows.astype(np.int32)
    left = np.zeros_like(a)
    left[:, 4:] = a[:, :-4]
    up = np.zeros_like(a)
    up[1:] = a[:-1]
    ul = np.zeros_like(a)
    ul[1:, 4:] = a[:-1, :-4]
    g = left + up - ul
    pa, pb, pc = np.abs(g - left), np.abs(g - up), np.abs(g - ul)
    paeth = np.where((pa <= pb) & (pa <= pc), left, np.where(pb <= pc, up, ul))
    ways = [((a - b) % 256).astype(np.uint8) for b in (0, left, up, (left + up) // 2, paeth)]
    cost = np.stack([np.abs(w.astype(np.int8).astype(np.int32)).sum(axis=1) for w in ways])
    best = cost.argmin(axis=0)
    return b"".join(bytes([int(best[y])]) + ways[best[y]][y].tobytes() for y in range(a.shape[0]))


def export(path):
    scene.render.engine = "CYCLES"
    scene.cycles.device = "CPU"
    scene.cycles.samples = 16
    bump.inputs["Strength"].default_value = 0.0
    nrm = faces_of(bake("NORMAL", normal_space="OBJECT"))
    scene.cycles.samples = 64
    scene.world = scene.world or bpy.data.worlds.new("w")
    scene.world.light_settings.distance = 0.006
    ao = faces_of(bake("AO"))
    scene.cycles.samples = 16
    alb = faces_of(bake("DIFFUSE", pass_filter={"COLOR"}))
    bump.inputs["Strength"].default_value = 1.0
    lum = lambda c: 0.2126 * c[..., 0] + 0.7152 * c[..., 1] + 0.0722 * c[..., 2]
    lr = lum(np.array(lin(RUBBER)))
    # (The bake's own light round open leather, its brightest: the cube's
    # far corners see a little less of it - taken as none.)
    ao_open = float(np.percentile(np.concatenate([a[..., 0].ravel() for a in ao]), 90)) or 1.0
    ll = lum(np.array(lin(ERAS["today"])))
    # (The panels' own leather a share of 1 on the whole, whatever the bake
    # took off it for the sheen.)
    ws = np.concatenate([((lum(a[..., :3]) - lr) / (ll - lr)).ravel() for a in alb])
    w_open = float(np.median(ws[ws > 0.5])) or 1.0
    out = []
    for f in range(6):
        p = texel_dirs(f)
        n = nrm[f][..., :3] * 2 - 1
        n /= np.maximum(1e-6, np.linalg.norm(n, axis=-1, keepdims=True))
        dev = np.clip(np.round(((n - p) * 0.5 + 0.5) * 255), 0, 255)
        # How much of the leather, 0.8 a panel's own: mixed from the rubber
        # to it as the game mixes their colors.
        w = (lum(alb[f][..., :3]) - lr) / (ll - lr) / w_open
        w *= 1 - 0.55 * (1 - np.clip(ao[f][..., 0] / ao_open, 0, 1))
        A = np.clip(np.round(w * 0.8 * 255), 0, 255)
        out.append(np.concatenate([dev, A[..., None]], axis=-1).astype(np.uint8))
    stack = np.concatenate(out)
    data = filtered(stack.reshape(6 * N, N * 4))
    blob = b"BALL" + struct.pack("<BBH", 1, 0, N) + zlib.compress(data, 9)
    with open(path, "wb") as fh:
        fh.write(blob)
    print("wrote", path, len(blob), "bytes")
    # (To look at: the leather's share, the bend.)
    png(os.path.join(OUT, "ball-leather.png"), np.repeat(np.concatenate([np.concatenate(out[r * 3 : r * 3 + 3], axis=1) for r in (1, 0)])[..., 3:], 3, axis=-1))
    png(os.path.join(OUT, "ball-bend.png"), np.concatenate([np.concatenate(out[r * 3 : r * 3 + 3], axis=1) for r in (1, 0)])[..., :3].copy())


# THE PICTURES: as the arena's lights light it - rows of them high over the
# floor, toward the camera's side; the floor's warm light from under it;
# the bowl dark round it - seen from a courtside camera's height.
def previews():
    scene.render.engine = "CYCLES"
    scene.cycles.device = "CPU"
    scene.cycles.samples = SAMPLES
    scene.cycles.use_denoising = True
    scene.render.resolution_x = PW
    scene.render.resolution_y = PW
    scene.view_settings.view_transform = "Standard"
    w = bpy.data.worlds.new("bowl")
    w.use_nodes = True
    w.node_tree.nodes["Background"].inputs["Color"].default_value = (0.035, 0.032, 0.03, 1)
    w.node_tree.nodes["Background"].inputs["Strength"].default_value = 1.0
    scene.world = w
    floor = bpy.data.meshes.new("floor")
    s = 3.0
    floor.from_pydata([(-s, -s, -R), (s, -s, -R), (s, s, -R), (-s, s, -R)], [], [(0, 1, 2, 3)])
    fo = bpy.data.objects.new("floor", floor)
    scene.collection.objects.link(fo)
    fm = bpy.data.materials.new("wood")
    fm.use_nodes = True
    fb = fm.node_tree.nodes["Principled BSDF"]
    fb.inputs["Base Color"].default_value = (*lin("#c9965c"), 1)
    fb.inputs["Roughness"].default_value = 0.3
    floor.materials.append(fm)
    for i, (x, y) in enumerate([(-1.2, -1.0), (0.0, -1.0), (1.2, -1.0), (-1.2, 0.6), (0.0, 0.6), (1.2, 0.6)]):
        ld = bpy.data.lights.new(f"row{i}", "AREA")
        ld.shape = "RECTANGLE"
        ld.size, ld.size_y = 1.6, 0.5
        ld.energy = 30 if y < 0 else 18
        lo = bpy.data.objects.new(f"row{i}", ld)
        lo.location = (x, y, 4.0)
        scene.collection.objects.link(lo)
    cam = bpy.data.cameras.new("cam")
    cam.lens = 85
    co = bpy.data.objects.new("cam", cam)
    scene.collection.objects.link(co)
    scene.camera = co
    co.location = (0.0, -1.25, 0.55)
    look = np.array([0, 0, 0]) - np.array(co.location)
    co.rotation_euler = (math.pi / 2 - math.atan2(-look[2], math.hypot(look[0], look[1])), 0, 0)
    # (The printed side turned a little off the camera, as HELD has it.)
    ball.rotation_euler = (0.0, 0.0, -math.pi / 2 + 0.35)
    for era in PREVIEW:
        season(era)
        scene.render.filepath = os.path.join(OUT, f"ball-{era}.png")
        t0 = time.time()
        bpy.ops.render.render(write_still=True)
        print("rendered", era, round(time.time() - t0, 1), "s")


if EXPORT:
    export(EXPORT)
if PREVIEW:
    previews()
