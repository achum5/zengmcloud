# A TOOL, not part of the game: what the shiny things in the arena shine
# with - the building all round as it is seen from the middle of the floor
# (the court lights' banks overhead, the boards lit along the front of the
# stands and round their upper deck, the stands dark, the floor), rendered
# by Cycles and then blurred as rougher and rougher surfaces would show it
# (GGX), each blur a smaller picture: the card reads the one as rough as
# what it draws (see src/ui/views/LiveGame/court3d/gpu/shine.ts).
#
#   python runbpy.py tools/court3d-arena/shine.py -- public/img/arena/shine.bin
#     W=128 (across the sharpest; half as high), SAMPLES
#     PICTURE=<png>: a look at it
#
# The file, little-endian: "SHIN", version, W, how many pictures (u32 each),
# the brightest light (f32); then each picture, W x W/2, W/2 x W/4, ...:
# RGB and a pad (u8 each), the cube root of the light of the brightest.
# Across: all the way round, from down the court's x; its top row straight
# up. (The game's frame: y runs the other way from Blender's.)
import math
import os
import struct
import sys

import bpy
import numpy as np

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/shine.bin"
W = int(os.environ.get("W", "128"))
SAMPLES = int(os.environ.get("SAMPLES", "64"))
PICTURE = os.environ.get("PICTURE")
COURT_W = 94.0
# How rough each picture is.
ROUGH = [0.08, 0.2, 0.36, 0.55, 0.8]

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene


def hexrgb(h):
    c = [int(h.lstrip("#")[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    return (*[x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c], 1.0)


def mat(name, color, emit=None, strength=0.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(color)
    b.inputs["Roughness"].default_value = 0.8
    if emit:
        b.inputs["Emission Color"].default_value = hexrgb(emit)
        b.inputs["Emission Strength"].default_value = strength
    return m


def faces(name, polys, m):
    me = bpy.data.meshes.new(name)
    vs, fs = [], []
    for p in polys:
        fs.append(list(range(len(vs), len(vs) + len(p))))
        vs += [(x, -y, z) for x, y, z in p]
    me.from_pydata(vs, [], fs)
    me.materials.append(m)
    o = bpy.data.objects.new(name, me)
    scene.collection.objects.link(o)


# The building (as props.py bakes them in): the floor lit, the stands raked
# back dark, the boards along their front and round the upper deck, the
# lights over the court in their ring.
X0, X1, Y0, Y1 = -13.0, COURT_W + 13.0, -12.0, 62.0
SIDES = (((X0, Y0), (X1, Y0)), ((X1, Y0), (X1, Y1)), ((X1, Y1), (X0, Y1)), ((X0, Y1), (X0, Y0)))
faces("floor", [[(X0, Y0, 0), (X1, Y0, 0), (X1, Y1, 0), (X0, Y1, 0)]], mat("floor", "#9a7452", "#b98d64", 0.9))
stands = mat("stands", "#16171b", "#2a2a30", 0.35)
led = mat("led", "#101014", "#c8d0ff", 1.6)
crowd = mat("crowd", "#16171b", "#8a7f78", 0.5)
rng = np.random.default_rng(7)
for (xa, ya), (xb, yb) in SIDES:
    dx, dy = xb - xa, yb - ya
    ln = math.hypot(dx, dy)
    ux, uy, ox, oy = dx / ln, dy / ln, dy / ln, -dx / ln

    def at(along, back, z):
        return (xa + ux * along + ox * back, ya + uy * along + oy * back, z)

    faces("boards", [[at(0, 0, 0), at(ln, 0, 0), at(ln, 0, 3.6), at(0, 0, 3.6)]], led)
    faces("low", [[at(-20, 0, 3.6), at(ln + 20, 0, 3.6), at(ln + 40, 34, 26), at(-40, 34, 26)]], stands)
    faces("ribbon", [[at(-40, 34, 27), at(ln + 40, 34, 27), at(ln + 40, 34, 30), at(-40, 34, 30)]], led)
    faces("up", [[at(-40, 34, 30), at(ln + 40, 34, 30), at(ln + 80, 74, 66), at(-80, 74, 66)]], stands)
    # (The people in them, bright here and there.)
    specks = []
    for _ in range(700):
        a, t = rng.uniform(-20, ln + 20), rng.uniform(0.02, 0.98)
        b, z = 34 * t - 0.4, 3.6 + 22.4 * t
        specks.append([at(a, b, z), at(a + 1.5, b, z), at(a + 1.5, b, z + 2.2), at(a, b, z + 2.2)])
    faces("crowd", specks, crowd)
CW = (-22.0, COURT_W + 22.0, -26.0, 76.0)
lamps = []
for (xa, ya), (xb, yb) in (((CW[0], CW[2]), (CW[1], CW[2])), ((CW[1], CW[2]), (CW[1], CW[3])), ((CW[1], CW[3]), (CW[0], CW[3])), ((CW[0], CW[3]), (CW[0], CW[2]))):
    n = int(math.hypot(xb - xa, yb - ya) / 9)
    for k in range(n):
        t = (k + 0.5) / n
        x, y = xa + (xb - xa) * t, ya + (yb - ya) * t
        lamps.append([(x - 2.6, y - 2.6, 96), (x + 2.6, y - 2.6, 96), (x + 2.6, y + 2.6, 96), (x - 2.6, y + 2.6, 96)])
faces("lamps", lamps, mat("lamp", "#000000", "#fff6ea", float(os.environ.get("LAMP", "110"))))

world = bpy.data.worlds.new("world")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.004, 0.004, 0.005, 1)
scene.world = world
cam = bpy.data.cameras.new("round")
cam.type = "PANO"
cam.panorama_type = "EQUIRECTANGULAR"
o = bpy.data.objects.new("round", cam)
o.location = (COURT_W / 2, -25.0, 7.0)
# (Its middle down the court's x, level.)

o.rotation_euler = (math.pi / 2, 0, -math.pi / 2)
scene.collection.objects.link(o)
scene.camera = o
scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
scene.cycles.samples = SAMPLES
scene.render.resolution_x, scene.render.resolution_y = 512, 256
scene.render.image_settings.file_format = "OPEN_EXR"
scene.render.filepath = OUT + ".exr"
bpy.ops.render.render(write_still=True)
im = bpy.data.images.load(OUT + ".exr")
im.colorspace_settings.name = "Non-Color"
a = np.zeros(512 * 256 * 4, dtype=np.float32)
im.pixels.foreach_get(a)
sky = a.reshape(256, 512, 4)[::-1, :, :3].astype(np.float64)
os.remove(OUT + ".exr")


def ways(w, h):
    """The way each texel looks, the game's frame (across from -x round by
    way of its near side, y up the picture's middle: see shine.ts)."""
    az = ((np.arange(w) + 0.5) / w - 0.5) * 2 * math.pi
    el = (0.5 - (np.arange(h) + 0.5) / h) * math.pi
    az, el = np.meshgrid(az, el)
    return np.stack([np.cos(el) * np.cos(az), np.cos(el) * np.sin(az), np.sin(el)], axis=-1), np.cos(el)


src, area = ways(512, 256)
S, A, L = src.reshape(-1, 3), area.reshape(-1), sky.reshape(-1, 3)
levels = []
w = W
for rough in ROUGH:
    h = w // 2
    d, _ = ways(w, h)
    d = d.reshape(-1, 3)
    al2 = rough**4
    out = np.zeros((len(d), 3))
    for i in range(0, len(d), 512):
        # (Seen square on: n = v, the half way between it and each light.)
        c = np.clip(d[i : i + 512] @ S.T, -1, 1)
        nh2 = (1 + c) / 2
        D = al2 / (nh2 * (al2 - 1) + 1) ** 2
        # (No sharper than a texel of what it is made from.)
        wt = np.where(c > 0, D * c, 0) * A
        out[i : i + 512] = (wt @ L) / np.maximum(wt.sum(axis=1), 1e-12)[:, None]
    levels.append(out.reshape(h, w, 3))
    w //= 2
bmax = float(np.percentile(levels[0], 99.95))
with open(OUT, "wb") as f:
    f.write(struct.pack("<4sIIIf", b"SHIN", 1, W, len(levels), bmax))
    for lv in levels:
        e = np.zeros(lv.shape[:2] + (4,), dtype=np.uint8)
        e[..., :3] = np.round(255 * np.cbrt(np.clip(lv / bmax, 0, 1)))
        e[..., 3] = 255
        f.write(e.tobytes())
print("wrote", OUT, os.path.getsize(OUT), "brightest", round(bmax, 2), "means", [round(float(x.mean()), 3) for x in levels])
if PICTURE:
    from PIL import Image

    rows = [np.clip(np.sqrt(lv / 2.0) * 255, 0, 255).astype(np.uint8) for lv in levels]
    sheet = Image.new("RGB", (512, 256 * len(rows)))
    for k, r in enumerate(rows):
        sheet.paste(Image.fromarray(r).resize((512, 256), 0), (0, 256 * k))
    sheet.save(PICTURE)
