# (THE CROWD'S PICTURES ARE fansPeople.py'S NOW: this makes the plainer
# people SET=courtside asks for, that tools/team-day/draft_people.py uses.)
#
# A TOOL, not part of the game: the crowd's pictures - real 3D people,
# rendered by Cycles in Blender, for the fans in the bowl's seats (see
# src/ui/views/LiveGame/court3d/bowlFans.ts, bowlGl.ts).
#
# Each fan is the players' own body (built in Blender: tools/court3d-body
# classic.py) posed as the game poses him (sat, up with his arms high,
# waving, clapping, stood - dumped by fanPeople.tool.test.ts), dressed in
# what is made as cloth to go on him (an official's shirt worn as a
# T-shirt, a coach's quarter-zip and suit, his team's jersey; trousers), a
# head, hair, a cap, a towel, a phone made here - rendered from in front, lit
# as the stands are.
#
# Not in his colors: each part of him (REGIONS) is rendered as how much of
# each pixel it covers and the light on it there, so the game puts each
# fan's own colors on him (his team's shirt, his skin, his hair) - a few
# dozen people, a few hundred fans. Three pictures, three numbers a pixel
# each (see bowlFanModels.ts): how much of the pixel is him, then each
# part's share of it times the light on it (over SHADE_MAX).
#
#   COURT3D_FANS_OUT=fans.json npx vitest run --project basketball \
#     src/ui/views/LiveGame/court3d/fanPeople.tool.test.ts
#   python runbpy.py tools/court3d-arena/fans.py fans.json <out dir>
#     PREVIEW=1: a few of them in colors (look*.png), nothing else
#     EXPORT=public/img/arena: fans-0.png .. fans-2.png there, and
#       src/ui/views/LiveGame/court3d/bowlFanModels.ts (MODELS_TS; prettier
#       it after); KEPT=1 lays out again what was last rendered in <out dir>
#     FACES=heads.json: each model's head a player's (fanHeads.check.browser.ts
#       writes it) - not the plain head made here
#     KEEP_SIZE=1: every cell as big as it is in MODELS_TS now (the sheet,
#       and the game's copies of it, the same size)
#
# Feet, his own frame: f forward, s his left, u up - into Blender's with
# f toward -y (he faces the camera, down -y), s along +x, u up.
import json
import math
import os
import random
import struct
import sys
import zlib

import bmesh
import bpy
import numpy as np
from mathutils import Matrix, Vector

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else sys.argv[1:]
SRC = argv[0]
OUT = argv[1] if len(argv) > 1 else "/tmp/court3d-fans"
os.makedirs(OUT, exist_ok=True)
PREVIEW = os.environ.get("PREVIEW") == "1"
EXPORT = os.environ.get("EXPORT")
MODELS_TS = os.environ.get(
    "MODELS_TS",
    "tools/team-day/draft-people/courtsideFanSheet.ts"
    if os.environ.get("SET") == "courtside"
    else "src/ui/views/LiveGame/court3d/bowlFanModels.ts",
)
SAMPLES = int(os.environ.get("SAMPLES", "96"))
# The pictures' px to a foot (rendered at twice it, and brought down).
PX = int(os.environ.get("PX", "12" if os.environ.get("SET") == "courtside" else "16"))

# (And laid out at this many: as big as the game ever draws them - bowlGl.ts
# bakeLayout. No bigger: a phone holds all three pictures while it puts its
# crowd together.)
LAY_PX = int(os.environ.get("LAY_PX", "12"))

D = json.load(open(SRC))
TRIS = np.array(D["tris"], dtype=np.int64).reshape(-1, 3)
KIND = np.array(D["kind"], dtype=np.int64)
WEAR = np.array(D["wear"], dtype=np.int64)
FACE = np.array(D["face"], dtype=np.int64).reshape(-1, 4)
KINDS = D["kinds"]
BONES = D["bones"]
# Which garment each point is of (-1 none: his body) - see meshBody.ts
# garbOf, staffWear.ts STAFF_GARB.
GARB = np.where((FACE[:, 1] == 0) & (FACE[:, 0] >= 16 * 8), FACE[:, 0] // 8, -1)
FGARB = GARB[TRIS[:, 0]]
# (Faces past the end of one's `shown` - joined on after it: see
# meshBody.ts - not in it, as the game has them.)
SHOWN = {s["cloth"]: np.pad(np.array(s["shown"], dtype=bool), (0, len(TRIS) - len(s["shown"]))) for s in D["staff"]}
G_JERSEY, G_SHORTS, G_THIGH, G_TEE = 16, 17, 18, 19
G_TROUSERS, G_REFSHIRT, G_JACKET, G_ZIP, G_COLLAR = 24, 25, 26, 27, 28
K = {name: i for i, name in enumerate(KINDS)}
SKIN_KINDS = {K[k] for k in ("foreL", "foreR", "neck", "upperL", "upperR", "torso", "handR", "handL")}
SHOE_KINDS = {K["shoeL"], K["shoeR"]}
# (A shoe's sole - meshBody.ts SHOE_PARTS - its point's part, x 8.)
SOLE = 1
# His jersey's trim: so far in from its neck and armholes (heights x 100000
# - garments.py).
TRIM = 1300

# THE PARTS OF HIM, each its own color in the game (bowlFanModels.ts).
REGIONS = ["skin", "top", "top2", "pants", "hair", "shoes", "cap", "extra"]
# His materials: which part each is of, how much of the light it sends back
# (as rendered, over a plain one's), how rough, its sheen, how much light
# goes in under it.
MATDEF = {
    "skin": ("skin", 1.0, 0.5, 0.0, 0.12),
    "eye": ("skin", 0.08, 0.25, 0.0, 0.0),
    "lip": ("skin", 0.62, 0.45, 0.0, 0.0),
    "top": ("top", 1.0, 0.85, 0.3, 0.0),
    "top2": ("top2", 1.0, 0.8, 0.2, 0.0),
    "pants": ("pants", 1.0, 0.85, 0.2, 0.0),
    "hair": ("hair", 1.0, 0.55, 0.0, 0.0),
    "brow": ("hair", 1.0, 0.7, 0.0, 0.0),
    "shoes": ("shoes", 1.0, 0.5, 0.0, 0.0),
    "sole": ("shoes", 1.45, 0.6, 0.0, 0.0),
    "cap": ("cap", 1.0, 0.7, 0.2, 0.0),
    "extra": ("extra", 1.0, 0.75, 0.25, 0.0),
    "phone": ("extra", 1.0, 0.25, 0.0, 0.0),
    "screen": ("extra", 2.2, 0.2, 0.0, 0.0),
    "headset": ("extra", 1.0, 0.4, 0.0, 0.0),
}
MATS = list(MATDEF)
# The grey a plain one is rendered (its light then over it: the light).
GREY = 0.5


def mat(name):
    return bpy.data.materials.get(name) or bpy.data.materials.new(name)


def set_pass(mode, look=None):
    """Every material as this pass has it: "shade" (grey, lit), "cover0" ..
    "cover2" (each part glowing in its own channel, three parts a pass), or
    "look" (in the colors of `look`)."""
    face_pass(mode, look)
    for name, (region, alb, rough, sheen, sss) in MATDEF.items():
        m = mat(name)
        m.use_nodes = True
        nt = m.node_tree
        nt.nodes.clear()
        out = nt.nodes.new("ShaderNodeOutputMaterial")
        if mode.startswith("cover"):
            k = int(mode[5:])
            r = REGIONS.index(region)
            c = [0.0, 0.0, 0.0]
            if r // 3 == k:
                c[r % 3] = 1.0
            em = nt.nodes.new("ShaderNodeEmission")
            em.inputs["Color"].default_value = (*c, 1)
            em.inputs["Strength"].default_value = 1.0
            nt.links.new(em.outputs[0], out.inputs[0])
            continue
        b = nt.nodes.new("ShaderNodeBsdfPrincipled")
        if mode == "shade":
            g = min(1.0, GREY * alb)
            col = (g, g, g)
        else:
            base = srgb(look[region])
            col = tuple(min(1.0, x * alb) for x in base)
        b.inputs["Base Color"].default_value = (*col, 1)
        b.inputs["Roughness"].default_value = rough
        if sheen:
            b.inputs["Sheen Weight"].default_value = sheen
        if sss:
            b.inputs["Subsurface Weight"].default_value = sss
            b.inputs["Subsurface Radius"].default_value = (0.03, 0.012, 0.008)
        nt.links.new(b.outputs[0], out.inputs[0])


def srgb(h):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    return tuple(x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c)


def smooth(a, b, x):
    t = min(1.0, max(0.0, (x - a) / (b - a)))
    return t * t * (3 - 2 * t)


def bump(x, c, w):
    return math.exp(-(((x - c) / w) ** 2))


def to_b(p):
    """His frame (f, s, u) into Blender's."""
    return Vector((p[1], -p[0], p[2]))


def frame_b(B, name):
    i = BONES.index(name)
    h, a, f, s = (np.array(B[i][j * 3 : j * 3 + 3]) for j in range(4))
    return to_b(h), to_b(a), to_b(f), to_b(s)


def link(ob, parent=None):
    bpy.context.scene.collection.objects.link(ob)
    if parent is not None:
        ob.parent = parent
    return ob


def mesh_object(name, bm, matname, smooth_all=True):
    me = bpy.data.meshes.new(name)
    bm.to_mesh(me)
    bm.free()
    me.materials.append(mat(matname))
    if smooth_all:
        me.polygons.foreach_set("use_smooth", [True] * len(me.polygons))
    return bpy.data.objects.new(name, me)


# HIS BODY, in what he wears.
def outfit_faces(outfit):
    """Which faces of the mesh he is drawn with in it, and each one's
    material (MATDEF)."""
    if outfit in ("tee", "zip", "suit"):
        keep = SHOWN[{"tee": "ref", "zip": "quarterZip", "suit": "suit"}[outfit]].copy()
    else:
        # His jersey over his own skin, or a T-shirt under it: the uniform's
        # faces, trousers for his shorts.
        tee = outfit == "jerseyTee"
        keep = SHOWN["ref"] & (FGARB == -1)
        keep |= WEAR == (4 if tee else 5)
        keep |= FGARB == G_JERSEY
        keep |= FGARB == G_TROUSERS
        # (His upper arms all there: no sleeve over them.)
        keep |= (WEAR == 0) & np.isin(KIND, [K["upperL"], K["upperR"]])
    faces = np.nonzero(keep)[0]
    out = []
    for t in faces:
        g = FGARB[t]
        k = KIND[t]
        if g == G_JERSEY:
            # (Its trim, round its neck and armholes, in his team's other
            # color.)
            edge = FACE[TRIS[t], 2].min()
            m = "top2" if edge < TRIM else "top"
        elif g == G_TEE and outfit == "jerseyTee":
            m = "top2"
        elif g in (G_REFSHIRT, G_ZIP, G_JACKET, G_TEE):
            m = "top"
        elif g == G_COLLAR:
            m = "top2"
        elif g in (G_TROUSERS, G_SHORTS, G_THIGH):
            m = "pants"
        elif k in SHOE_KINDS:
            m = "sole" if (FACE[TRIS[t], 0] // 8 == SOLE).all() else "shoes"
        elif outfit == "suit" and k == K["torso"] and WEAR[t] == 1:
            # (His shirt front, in the V of his jacket.)
            m = "top2"
        elif k in SKIN_KINDS:
            m = "skin"
        else:
            m = "pants"
        out.append(MATS.index(m))
    return faces, np.array(out)


def body_object(name, pose, outfit):
    P = np.array(pose["kit"] + pose["cloth"], dtype=np.float64).reshape(-1, 3)
    # (The players' neck is as thick as their head is big: a fan's not so.)
    h, a, _, _ = frame_b(pose["bones"], "head")
    neck = np.unique(TRIS[KIND == K["neck"]])
    ha = np.array([a.y * -1, a.x, a.z])  # (back into his frame)
    hh_ = np.array([-h.y, h.x, h.z])
    along = (P[neck] - hh_) @ ha
    lo, hi = along.min(), along.max()
    for j, i in enumerate(neck):
        t = smooth(lo, lo + 0.45 * (hi - lo), along[j])
        foot = hh_ + ha * along[j]
        P[i] = foot + (P[i] - foot) * (1 - 0.22 * t)
    faces, mats = outfit_faces(outfit)
    used = np.unique(TRIS[faces])
    remap = -np.ones(len(P), dtype=np.int64)
    remap[used] = np.arange(len(used))
    me = bpy.data.meshes.new(name)
    me.from_pydata([(p[1], -p[0], p[2]) for p in P[used]], [], [tuple(remap[TRIS[t]]) for t in faces])
    for m in MATS:
        me.materials.append(mat(m))
    me.polygons.foreach_set("material_index", [int(m) for m in mats])
    me.polygons.foreach_set("use_smooth", [True] * len(faces))
    me.validate()
    return link(bpy.data.objects.new(name, me))


# HIS HEAD: made here - a skull, a face on it (brow, eyes sunk under it, a
# nose, cheekbones, a jaw and chin), ears; so tall (crown to chin), as wide
# and as deep as a real head is for that.
HEAD_W = 0.66
HEAD_D = 0.86
# His chin over the foot of his neck (of his height).
CHIN = 0.058


def head_shape(d, hh):
    """A point of the unit sphere (x his left, y his back, z up) out onto his
    head's surface (feet)."""
    x, y, z = d
    w = HEAD_W * hh / 2
    dp = HEAD_D * hh / 2
    t = hh / 2
    # The skull round, the face below it narrowed to the jaw and chin.
    sx = w * (1 - 0.30 * smooth(-0.05, -0.95, z) - 0.06 * smooth(0.5, 1.0, z))
    sy = dp * (1 - 0.05 * smooth(0.6, 1.0, z))
    sz = t
    # (The back of his head over his neck, in under his skull.)
    if y > 0:
        sy *= 1 - 0.28 * smooth(-0.15, -0.9, z)
    # (His face flatter than his skull.)
    if y < 0:
        sy *= 1 - 0.12 * smooth(0.3, 0.9, -y) * smooth(-0.9, 0.2, z) * (1 - smooth(0.3, 0.8, abs(x)))
    px, py, pz = x * sx, y * sy, z * sz
    if y < 0:
        f = -y
        ax = abs(x)
        # Brow.
        py -= 0.018 * hh * bump(ax, 0.0, 0.42) * bump(z, 0.28, 0.1) * f
        # Eyes sunk under it.
        py += 0.035 * hh * bump(ax, 0.3, 0.13) * bump(z, 0.12, 0.1) * f
        # Nose: a ridge down the middle, out most at its tip.
        nose = bump(x, 0.0, 0.07 + 0.08 * smooth(0.2, -0.25, z)) * smooth(0.25, 0.0, z) * smooth(-0.34, -0.2, z)
        py -= 0.13 * hh * nose * (0.4 + 0.6 * smooth(0.2, -0.22, z)) * f
        # Cheekbones; the mouth a little in; the chin forward.
        py -= 0.02 * hh * bump(ax, 0.48, 0.16) * bump(z, -0.02, 0.15) * f
        py += 0.012 * hh * bump(x, 0.0, 0.2) * bump(z, -0.46, 0.05) * f
        py -= 0.02 * hh * bump(x, 0.0, 0.25) * bump(z, -0.82, 0.12) * f
    return Vector((px, py, pz))


def sphere(name, r, at, matname, parent, segs=(12, 8), turn=(0.0, 0.0, 0.0)):
    bm = bmesh.new()
    bmesh.ops.create_uvsphere(bm, u_segments=segs[0], v_segments=segs[1], radius=1.0)
    for v in bm.verts:
        v.co = Vector((v.co.x * r[0], v.co.y * r[1], v.co.z * r[2]))
    ob = mesh_object(name, bm, matname)
    ob.location = at
    ob.rotation_euler = turn
    return link(ob, parent)


def head_object(name, hh):
    bm = bmesh.new()
    bmesh.ops.create_uvsphere(bm, u_segments=40, v_segments=28, radius=1.0)
    for v in bm.verts:
        d = v.co.normalized()
        v.co = head_shape((d.x, d.y, d.z), hh)
    ob = link(mesh_object(name, bm, "skin"))
    for side in (-1, 1):
        sphere(f"{name}-ear", (0.035 * hh, 0.1 * hh, 0.16 * hh), Vector((side * HEAD_W * hh * 0.49, 0.02 * hh, 0.02 * hh)), "skin", ob, turn=(0, side * 0.25, 0))
        # His eyes (dark, at the front of their sockets), brows (his hair's
        # color) over them.
        sphere(f"{name}-eye", (0.036 * hh, 0.02 * hh, 0.018 * hh), head_shape((side * 0.3, -0.95, 0.1), hh) + Vector((0, 0.008 * hh, 0)), "eye", ob)
        sphere(f"{name}-brow", (0.05 * hh, 0.015 * hh, 0.011 * hh), head_shape((side * 0.3, -0.95, 0.25), hh) + Vector((0, 0.004 * hh, 0)), "brow", ob, turn=(0, side * -0.15, 0))
    sphere(f"{name}-lips", (0.07 * hh, 0.02 * hh, 0.016 * hh), head_shape((0.0, -0.96, -0.47), hh) + Vector((0, 0.006 * hh, 0)), "lip", ob)
    return ob


# HIS HAIR: the top of his head again, a little out from it, down to his
# hairline - or none (bald); long down his back, some; a bun, some.
HAIRS = ["short", "buzz", "bald", "curly", "long", "bun"]


def hair_object(name, hh, style, parent):
    if style == "bald":
        return
    bm = bmesh.new()
    bmesh.ops.create_uvsphere(bm, u_segments=40, v_segments=28, radius=1.0)
    thick = {"buzz": 0.012, "short": 0.035, "long": 0.04, "bun": 0.03, "curly": 0.09}[style]
    kill = []
    for v in bm.verts:
        d = v.co.normalized()
        # The hairline: high over his forehead, down over his temples to
        # above his ears, to his nape behind.
        back = max(0.0, d.y)
        line = 0.5 - 0.95 * smooth(-0.6, 0.9, d.y)
        if style in ("long", "bun"):
            line = 0.45 - 1.1 * smooth(-0.5, 0.6, d.y)
        if d.z < line:
            kill.append(v)
        out = head_shape((d.x, d.y, d.z), hh)
        v.co = out + out.normalized() * thick * hh * (1 + 0.3 * back)
    bmesh.ops.delete(bm, geom=kill, context="VERTS")
    ob = link(mesh_object(name, bm, "hair"), parent)
    ob.modifiers.new("solid", "SOLIDIFY").thickness = 0.02 * hh
    if style == "long":
        # Down his back past his shoulders, and over them in front a little.
        bm = bmesh.new()
        bmesh.ops.create_cube(bm, size=1.0)
        for v in bm.verts:
            v.co = Vector((v.co.x * HEAD_W * hh * 1.05, v.co.y * 0.3 * hh + 0.25 * hh, v.co.z * 0.85 * hh - 0.42 * hh))
        o2 = link(mesh_object(name + "-back", bm, "hair", False), ob)
        o2.modifiers.new("bev", "BEVEL").width = 0.12 * hh
        for side in (-1, 1):
            sphere(f"{name}-side", (0.07 * hh, 0.14 * hh, 0.42 * hh), Vector((side * HEAD_W * hh * 0.47, 0.06 * hh, -0.28 * hh)), "hair", ob)
    if style == "bun":
        sphere(f"{name}-bun", (0.2 * hh, 0.2 * hh, 0.18 * hh), Vector((0, 0.42 * hh, 0.3 * hh)), "hair", ob, (16, 10))


# HIS CAP: a crown over the top of his head down to a band round it (over
# his brow in front, his ears, low behind), its peak out over his eyes.
def cap_object(name, hh, parent):
    def band(y):
        return 0.36 - 0.42 * smooth(-0.9, 0.9, y)

    bm = bmesh.new()
    bmesh.ops.create_uvsphere(bm, u_segments=36, v_segments=24, radius=1.0)
    kill = []
    for v in bm.verts:
        d = v.co.normalized()
        if d.z < band(d.y):
            kill.append(v)
        out = head_shape((d.x, d.y, d.z), hh)
        v.co = out + out.normalized() * 0.055 * hh
    bmesh.ops.delete(bm, geom=kill, context="VERTS")
    ob = link(mesh_object(name, bm, "cap"), parent)
    ob.modifiers.new("solid", "SOLIDIFY").thickness = 0.02 * hh
    # The peak: out from the front of the band, round at its edge, curved
    # down a little at its sides.
    bm = bmesh.new()
    ring_in, ring_out = [], []
    n = 16
    for k in range(n + 1):
        th = -1.05 + 2.1 * k / n
        x, y = math.sin(th), -math.cos(th)
        z = band(y) + 0.01
        d = Vector((x * math.sqrt(max(0.0, 1 - z * z)), y * math.sqrt(max(0.0, 1 - z * z)), z))
        inner = head_shape((d.x, d.y, d.z), hh)
        inner = inner + inner.normalized() * 0.055 * hh
        reach = 0.48 * hh * max(0.0, math.cos(th * 1.48)) ** 0.6
        out = inner + Vector((0.0, -reach, -0.07 * hh * (reach / (0.48 * hh)) - 0.03 * hh * abs(x)))
        ring_in.append(bm.verts.new(inner))
        ring_out.append(bm.verts.new(out))
    for k in range(n):
        bm.faces.new((ring_in[k], ring_in[k + 1], ring_out[k + 1], ring_out[k]))
    peak = link(mesh_object(name + "-peak", bm, "cap"), parent)
    peak.modifiers.new("solid", "SOLIDIFY").thickness = 0.025 * hh


# HIS HEAD, A PLAYER'S (FACES=heads.json, from fanHeads.check.browser.ts): a
# faces.js face built with depth as the game builds a player's head (see
# faces.ts loadHeadDeep) - his face's shape and his hair's, its drawing
# on it - one for each of the MODELS. His colors are the fan's own, as
# the rest of him: the face was drawn red for his skin, blue for his hair
# (SKIN, HAIR there), grey and white for neither (his eyes' whites, his
# teeth) - each point of the head how much of it is his skin, how much his
# hair, and how light it is drawn there (over his skin's or hair's own).
FACES = os.environ.get("FACES")
HEADS = []
if FACES:
    import base64

    def _arr(b, dt, n=None):
        a = np.frombuffer(base64.b64decode(b), dtype=dt)
        return a.reshape(-1, n) if n else a

    for h in json.load(open(FACES)):
        HEADS.append(
            {
                "who": h["who"],
                "P": _arr(h["points"], np.float32, 11).astype(np.float64),
                "idx": _arr(h["idx"], np.uint16, 3).astype(np.int64),
                "E": _arr(h["ears"]["points"], np.float32, 11).astype(np.float64),
                "eidx": _arr(h["ears"]["idx"], np.uint16, 3).astype(np.int64),
                "pic": _arr(h["pic"]["data"], np.uint8).reshape(h["pic"]["h"], h["pic"]["w"], 4).astype(np.float64) / 255,
            }
        )
# (Red and blue as they are drawn: SKIN, HAIR in fanHeads.check.browser.ts.)
FACE_INK = 0xE0 / 255
# (Grey and white drawn on him: so light, over his skin's own - his eyes'
# whites lighter than his skin, a little.)
FACE_GREY = 0.6
# (As dark as anything drawn on him is - a line, his pupils.)
FACE_DARK = 0.08
# The faces.js head's own size: crown to chin, its units.
FACE_TALL = 400.0
# Each head's points (by object name): their share of each part, and how
# light each is (see face_pass).
FACE_POINTS = {}


def _box3(pic):
    """The picture a little softened (each texel and the 8 round it): a
    point of the head stands for a few texels of it."""
    p = np.pad(pic, ((1, 1), (1, 1), (0, 0)), mode="edge")
    h, w = pic.shape[:2]
    return sum(p[dy : dy + h, dx : dx + w] for dy in range(3) for dx in range(3)) / 9


def _sample(pic, u, v):
    """The picture at (u, v) (0 - 1, its first row at v 0), between texels."""
    h, w = pic.shape[:2]
    x = np.clip(u * w - 0.5, 0, w - 1)
    y = np.clip(v * h - 0.5, 0, h - 1)
    x0 = np.floor(x).astype(int)
    y0 = np.floor(y).astype(int)
    x1 = np.minimum(x0 + 1, w - 1)
    y1 = np.minimum(y0 + 1, h - 1)
    fx = (x - x0)[:, None]
    fy = (y - y0)[:, None]
    return (pic[y0, x0] * (1 - fx) + pic[y0, x1] * fx) * (1 - fy) + (pic[y1, x0] * (1 - fx) + pic[y1, x1] * fx) * fy


def _sm(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1)
    return t * t * (3 - 2 * t)


def face_colors(P, pic):
    """Each point's color off the picture, as the game's head shader reads
    it (gpu/heads3d.ts FRAG): the front of him off his face's drawing, his
    sides and back off the back of his head's, his ears and his face's
    parts as drawn."""
    vb = P[:, 10]
    front = _sm(0.35, 0.75, P[:, 5])
    behind = (vb >= 0.5).astype(float)
    back = np.maximum(vb - behind, 0)[:, None]
    face = _sample(pic, P[:, 6], P[:, 7])
    side = _sample(pic, P[:, 8], P[:, 9] + 0.5)
    rear = _sample(pic, P[:, 8], P[:, 9])
    t = side + (face - side) * front[:, None]
    t = t + (rear - t) * back
    ear = vb < -0.5
    t[ear] = face[ear]
    part = np.abs(vb + 0.6) < 0.1
    t[part] = face[part] * (1 - P[part, 8])[:, None]
    t[part, 3] = 1.0
    return t


def face_shares(t):
    """Each point's color into his skin's share of it, his hair's, and how
    light it is (over his skin's or his hair's own color)."""
    r, g, b, a = t[:, 0], t[:, 1], t[:, 2], t[:, 3]
    skin = np.maximum(r - g, 0) / FACE_INK
    hair = np.maximum(b - g, 0) / FACE_INK
    grey = g / FACE_GREY
    tot = skin + hair + grey
    dark = tot < 0.05
    sk = np.where(dark, (a > 0.75).astype(float), (skin + grey) / np.maximum(tot, 1e-6))
    light = np.clip(tot, FACE_DARK, 1.6)
    return sk, 1 - sk, light


def faces_head_object(name, m, hh):
    """The m-th of HEADS, so big (crown to chin, feet): his left x, his
    back y, up z, round the middle of his face."""
    H = HEADS[m]
    pic = _box3(H["pic"])
    k = hh / FACE_TALL
    verts, tris, cols = [], [], []
    for P, idx in ((H["P"], H["idx"]), (H["E"], H["eidx"])):
        base = len(verts)
        verts += [(p[0] * k, -p[2] * k, -p[1] * k) for p in P]
        tris += [tuple(int(i) + base for i in t) for t in idx]
        cols.append(face_colors(P, pic))
    me = bpy.data.meshes.new(name)
    me.from_pydata(verts, [], tris)
    me.validate()
    me.materials.append(mat("face"))
    me.polygons.foreach_set("use_smooth", [True] * len(me.polygons))
    sk, hr, light = face_shares(np.concatenate(cols))
    FACE_POINTS[name] = (sk, hr, light)
    for an in ("light", "cov0", "cov1", "lookc"):
        me.color_attributes.new(an, "FLOAT_COLOR", "POINT")
    one = np.ones_like(sk)
    zero = np.zeros_like(sk)
    lit = np.minimum(1.0, GREY * light)

    def put(an, rgb):
        me.color_attributes[an].data.foreach_set("color", np.stack(list(rgb) + [one], -1).ravel().astype(np.float32))

    put("light", (lit, lit, lit))
    # (Skin is FAN_PARTS 0 - the first pass, its red; hair is 4 - the
    # second pass, its green.)
    put("cov0", (sk, zero, zero))
    put("cov1", (zero, hr, zero))
    return link(bpy.data.objects.new(name, me))


def face_fit(m):
    """The m-th head's skull as wide and as deep as so much of its height
    (for a cap on it: see cap_object, head_shape)."""
    P = HEADS[m]["P"]
    band = (P[:, 1] > -150) & (P[:, 1] < -60)
    return float(np.ptp(P[band, 0]) / FACE_TALL), float(np.ptp(P[band, 2]) / FACE_TALL)


def face_pass(mode, look=None):
    """The heads' material as this pass has it (see set_pass)."""
    m = mat("face")
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    out = nt.nodes.new("ShaderNodeOutputMaterial")
    at = nt.nodes.new("ShaderNodeAttribute")
    if mode.startswith("cover"):
        k = int(mode[5:])
        em = nt.nodes.new("ShaderNodeEmission")
        if k < 2:
            at.attribute_name = f"cov{k}"
            nt.links.new(at.outputs["Color"], em.inputs["Color"])
        else:
            em.inputs["Color"].default_value = (0, 0, 0, 1)
        nt.links.new(em.outputs[0], out.inputs[0])
        return
    if mode == "look":
        sc_, hc_ = srgb(look["skin"]), srgb(look["hair"])
        for name, (sk, hr, light) in FACE_POINTS.items():
            ob = bpy.data.objects.get(name)
            if ob is None:
                continue
            c = [np.minimum(1.0, (sk * sc_[i] + hr * hc_[i]) * light) for i in range(3)]
            ob.data.color_attributes["lookc"].data.foreach_set("color", np.stack(c + [np.ones_like(sk)], -1).ravel().astype(np.float32))
    at.attribute_name = "light" if mode == "shade" else "lookc"
    b = nt.nodes.new("ShaderNodeBsdfPrincipled")
    nt.links.new(at.outputs["Color"], b.inputs["Base Color"])
    b.inputs["Roughness"].default_value = 0.5
    b.inputs["Subsurface Weight"].default_value = 0.1
    b.inputs["Subsurface Radius"].default_value = (0.03, 0.012, 0.008)
    nt.links.new(b.outputs[0], out.inputs[0])


def place_head(pose, ob, hh):
    """His head on his neck: as his head's bone is turned, bowed as his pose
    has it, his chin over the foot of his neck."""
    h, a, f, _ = frame_b(pose["bones"], "head")
    a = a.normalized()
    f = (f - a * f.dot(a)).normalized()
    P = np.array(pose["kit"], dtype=np.float64).reshape(-1, 3)
    neck = np.unique(TRIS[KIND == K["neck"]])
    low = min(to_b(P[i]).dot(a) for i in neck)
    base = h + a * (low - h.dot(a))
    at = base + a * (CHIN * pose["H"] + 0.5 * hh) - f * 0.04 * hh
    # (Bowed: forward and down, round the top of his neck.)
    bow = math.radians(pose.get("nod", 0.0)) * 0.8
    pivot = base + a * (CHIN * pose["H"])
    a2 = a * math.cos(bow) + f * math.sin(bow)
    f2 = f * math.cos(bow) - a * math.sin(bow)
    at = pivot + (at - pivot).dot(a) * a2 + (at - pivot).dot(f) * f2
    left = a2.cross(f2) * -1
    # (Blender's x his left, y his back, z up, in the head's own.)
    M = Matrix((left, -f2, a2)).transposed().to_4x4()
    M.translation = at
    ob.matrix_world = M


def hand_b(pose, side):
    """His hand (0 his right, 1 his left): its wrist end and fingertips."""
    v = pose["hands"][side]
    return to_b(v[:3]), to_b(v[3:])


# A TOWEL in his right hand: hung from it, or swung out from it.
def towel_object(name, pose, swung):
    end, tip = hand_b(pose, 0)
    grip = end + (tip - end) * 0.6
    if swung:
        down = Vector((-0.55, -0.15, 0.8)).normalized()
    else:
        down = Vector((-0.12, 0.05, -1.0)).normalized()
    across = Vector((0, -1, 0)).cross(down).normalized()
    bm = bmesh.new()
    rows, cols = 6, 4
    vs = []
    for i in range(rows + 1):
        row = []
        for j in range(cols + 1):
            t = i / rows
            s = j / cols - 0.5
            # (Gathered in his fist at the top, open below; curled a little.)
            wide = 1.05 * (0.25 + 0.75 * smooth(0.0, 0.35, t))
            p = grip + down * ((1.2 if swung else 1.45) * t) + across * (s * wide)
            p += Vector((0, 0.12 * math.sin(t * 2.4) * (1 - abs(s)), 0))
            row.append(bm.verts.new(p))
        vs.append(row)
    for i in range(rows):
        for j in range(cols):
            bm.faces.new((vs[i][j], vs[i][j + 1], vs[i + 1][j + 1], vs[i + 1][j]))
    ob = link(mesh_object(name, bm, "extra"))
    ob.modifiers.new("solid", "SOLIDIFY").thickness = 0.03


# HIS PHONE, held low in both hands, its screen up at him.
def phone_object(name, pose):
    (eR, tR), (eL, tL) = hand_b(pose, 0), hand_b(pose, 1)
    mid = (eR + tR + eL + tL) / 4
    bm = bmesh.new()
    bmesh.ops.create_cube(bm, size=1.0)
    for v in bm.verts:
        v.co = Vector((v.co.x * 0.24, v.co.y * 0.035, v.co.z * 0.48))
    ob = link(mesh_object(name, bm, "phone", False))
    ob.location = mid + Vector((0, -0.08, 0.05))
    ob.rotation_euler = (math.radians(-55), 0, 0)
    bm = bmesh.new()
    bmesh.ops.create_grid(bm, x_segments=1, y_segments=1, size=0.5)
    for v in bm.verts:
        v.co = Vector((v.co.x * 0.4, -0.019, v.co.y * 0.88))
    sc = link(mesh_object(name + "-screen", bm, "screen", False), ob)
    sc.rotation_euler = (math.radians(90), 0, 0)
    sc.location = Vector((0, -0.019, 0))
    return ob


# A HEADSET (the scorer's table's people: SET=courtside "satHeadset"): its
# band over the top of his head, a cup over each ear, its microphone round
# from his left one to the corner of his mouth.
def tube(bm, pts, r, ref, segs=6):
    rings = []
    for i, p in enumerate(pts):
        t = (pts[min(i + 1, len(pts) - 1)] - pts[max(i - 1, 0)]).normalized()
        a = t.cross(ref).normalized()
        b = t.cross(a)
        rings.append([bm.verts.new(p + (a * math.cos(2 * math.pi * k / segs) + b * math.sin(2 * math.pi * k / segs)) * r) for k in range(segs)])
    for i in range(len(rings) - 1):
        for k in range(segs):
            bm.faces.new((rings[i][k], rings[i][(k + 1) % segs], rings[i + 1][(k + 1) % segs], rings[i + 1][k]))


def headset_object(name, hh, parent):
    ear = HEAD_W * hh * 0.49
    bm = bmesh.new()
    n = 20
    vs = []
    for k in range(n + 1):
        th = (k / n - 0.5) * math.pi * 0.97
        d = Vector((math.sin(th), 0.04, math.cos(th))).normalized()
        p = head_shape((d.x, d.y, d.z), hh)
        p = p + p.normalized() * 0.075 * hh
        vs.append((bm.verts.new(p + Vector((0, -0.05 * hh, 0))), bm.verts.new(p + Vector((0, 0.05 * hh, 0)))))
    for k in range(n):
        bm.faces.new((vs[k][0], vs[k + 1][0], vs[k + 1][1], vs[k][1]))
    band = link(mesh_object(name, bm, "headset"), parent)
    band.modifiers.new("solid", "SOLIDIFY").thickness = 0.03 * hh
    for side in (-1, 1):
        sphere(f"{name}-cup", (0.07 * hh, 0.13 * hh, 0.15 * hh), Vector((side * (ear + 0.05 * hh), 0.02 * hh, 0.0)), "headset", parent, segs=(16, 10))
    # (The boom: out of the front of his left cup, round and down to his
    # mouth's corner, a little out from his cheek.)
    a = Vector((ear + 0.09 * hh, -0.08 * hh, -0.04 * hh))
    m = head_shape((0.22, -0.95, -0.47), hh) + Vector((0.0, -0.07 * hh, 0.0))
    c = Vector((ear * 1.05, -0.55 * hh * HEAD_D, -0.42 * hh))
    pts = [a * (1 - t) ** 2 + c * 2 * t * (1 - t) + m * t * t for t in (k / 12 for k in range(13))]
    bm = bmesh.new()
    tube(bm, pts, 0.017 * hh, Vector((0, 0, 1)))
    link(mesh_object(name + "-boom", bm, "headset"), parent)
    sphere(f"{name}-mic", (0.04 * hh, 0.035 * hh, 0.03 * hh), m, "headset", parent)


# WHO THE CROWD IS: so many people, each a build, what he wears, his hair,
# a cap or not - each rendered in every one of the CELLS.
BUILDS = ["man", "big", "slight", "kid"]
OUTFITS = ["tee", "jersey", "jerseyTee", "zip", "suit"]
MODELS = [
    ("man", "tee", "short", False),
    ("man", "tee", "buzz", False),
    ("man", "tee", "bald", False),
    ("man", "tee", "curly", False),
    ("big", "tee", "short", False),
    ("big", "tee", "bald", False),
    ("slight", "tee", "long", False),
    ("slight", "tee", "bun", False),
    ("slight", "tee", "short", False),
    ("man", "tee", "short", True),
    ("big", "tee", "buzz", True),
    ("man", "jersey", "short", False),
    ("man", "jersey", "buzz", False),
    ("big", "jersey", "bald", False),
    ("man", "jersey", "curly", True),
    ("slight", "jersey", "long", False),
    ("man", "jerseyTee", "short", False),
    ("big", "jerseyTee", "short", True),
    ("slight", "jerseyTee", "bun", False),
    ("man", "zip", "short", False),
    ("big", "zip", "bald", False),
    ("man", "zip", "curly", False),
    ("slight", "zip", "long", False),
    ("man", "zip", "buzz", True),
    ("man", "suit", "short", False),
    ("big", "suit", "bald", False),
    ("kid", "tee", "short", False),
    ("kid", "tee", "long", False),
    ("kid", "jersey", "short", False),
    ("kid", "jersey", "short", True),
]
# Each picture of him: what the game calls it (bowlFans.ts FAN_POSES, then
# those with a towel and a phone), and the poses (fanPeople.tool.test.ts) it
# is drawn from, a model at a time round them.
CELLS = [
    # (A fist up now and then, as the painted fans have it - a tenth.)
    ("sat", ["sat", "satLean", "sat", "satHead", "sat", "satLean", "sat", "sat", "satLean", "satFist"]),
    # (Up: his arms high. Waving them: out wide in a V, as the painted fans
    # do - not one arm up and out, a frozen wave that reads as something
    # else.)
    ("up", ["up", "upFist", "up"]),
    ("wave", ["upV", "upVB"]),
    ("clap", ["clap", "clapOpen"]),
    # (Hands on his head, a quarter of them, as the painted fans have it.)
    ("still", ["still", "stillHead", "still", "still", "stillHead", "still", "still", "stillClap"]),
    ("upTowel", ["up"]),
    ("waveTowel", ["towel"]),
    ("satPhone", ["satPhone"]),
]
SAT = {"sat", "satLean", "satFist", "satHead", "clap", "clapOpen", "satPhone"}
# SAT, HE IS SEEN FROM MORE THAN IN FRONT: his thighs and shins are out in
# front of him, over the step - that is what fills the room between two rows
# - and a picture from in front, down to his lap, has none of it. So his sat
# pictures go down to his feet, and are rendered from three ways round him:
# in front, half way to his side ("...45") and off it ("...90": the stands
# behind a basket from the side of the floor) - seen the other way round for
# his other side (bowlGl.ts turns to the one the camera is nearest).
TURNS = {"45": 45, "90": 84}
CELLS += [
    ("sat45", dict(CELLS)["sat"]),
    ("sat90", dict(CELLS)["sat"]),
    ("clap45", ["clap", "clapOpen"]),
    ("satPhone45", ["satPhone"]),
    ("satPhone90", ["satPhone"]),
]


def turn_of(cell):
    return TURNS.get(cell[-2:], 0)


# The picture's bottom so far under his seat's pan (bowlFans.ts FAN_CELL);
# his seat's pan so high off the step he stands on (bowl.py's seats).
UNDER = 0.3
# (Sat: to under his feet, seen from over them.)
UNDER_SAT = 1.925
PAN = 1.45
# (Sat: how far out in front of him his hips still are, his knees and feet
# further.)
HIPS = 0.25
# Rendered over this much (feet across, up from UNDER under the pan), then
# cut down to what any of them takes up.
FRAME_W, FRAME_H = 6.0, 8.25
# Seen from a little above (the cameras are mostly up over the floor).
ELEV = math.radians(8)
ELEV_SAT = math.radians(16)
# THE PEOPLE IN THE SEATS ON THE FLOOR (SET=courtside: arena.ts
# courtsideFor): the same people in the same ways, the picture down to the
# floor (its bottom so far under his chair's seat: arena.ts BUILT_SEAT) and
# seen from further above (the broadcast's camera, up over the floor) -
# and each from behind as well (along the near sideline, the broadcast's
# camera behind them: "...Back").
SET = os.environ.get("SET", "bowl")
if SET == "courtside":
    UNDER = 1.45
    FRAME_H = 7.2
    ELEV = math.radians(18)
    CELLS = [(cell, names) for cell, names in CELLS if not turn_of(cell)]
    CELLS = CELLS + [(cell + "Back", names) for cell, names in CELLS]
    # (And the scorer's table's - sat with a headset on, or without, his
    # hands down at his work: scorersTable.ts.)
    CELLS = CELLS + [("satHeadset", ["sat", "satLean", "sat"]), ("satTable", ["sat", "satLean", "sat"])]
    UNDER_SAT = UNDER
    ELEV_SAT = ELEV
ELEV_BACK = math.radians(28)


def under_of(cell):
    """How far under his seat's pan a cell's picture starts."""
    return UNDER_SAT if cell.startswith(("sat", "clap")) else UNDER


def person(model, pose, cell, seed):
    build, outfit, hair, cap = model
    cell = cell.removesuffix("Back").removesuffix("45").removesuffix("90")
    rng = random.Random(seed)
    body_object("body", pose, outfit)
    hh = pose["H"] * (0.168 if build == "kid" else 0.142) * (1 + 0.04 * (rng.random() - 0.5))
    if HEADS:
        global HEAD_W, HEAD_D
        head = faces_head_object("head", MODELS.index(model), hh)
        was = HEAD_W, HEAD_D
        HEAD_W, HEAD_D = face_fit(MODELS.index(model))
        if cap:
            cap_object("cap", hh, head)
        if cell == "satHeadset":
            headset_object("headset", hh, head)
        HEAD_W, HEAD_D = was
    else:
        head = head_object("head", hh)
        hair_object("hair", hh, "short" if cap and hair in ("curly",) else hair, head)
    if cap and not HEADS:
        cap_object("cap", hh, head)
    if cell == "satHeadset" and not HEADS:
        headset_object("headset", hh, head)
    place_head(pose, head, hh)
    if cell == "upTowel":
        towel_object("towel", pose, False)
    elif cell == "waveTowel":
        towel_object("towel", pose, True)
    elif cell == "satPhone":
        phone_object("phone", pose)
    P = np.array(pose["kit"] + pose["cloth"], dtype=np.float64).reshape(-1, 3)
    if pose["name"] not in SAT:
        return PAN
    # (Sat: the seat of his trousers on the seat's pan - under his hips, not
    # his cuffs down at his feet.)
    return P[(GARB == G_TROUSERS) & (P[:, 0] < HIPS), 2].min()


def clear_people():
    for o in list(bpy.data.objects):
        if o.type in ("MESH", "CAMERA"):
            bpy.data.objects.remove(o)
    for m in list(bpy.data.meshes):
        if m.users == 0:
            bpy.data.meshes.remove(m)
    bpy.context.view_layer.update()


def scene_setup():
    sc = bpy.context.scene
    sc.render.engine = "CYCLES"
    sc.cycles.device = "CPU"
    sc.cycles.max_bounces = 4
    sc.render.film_transparent = True
    sc.render.resolution_percentage = 100
    w = bpy.data.worlds.new("w")
    w.use_nodes = True
    w.node_tree.nodes["Background"].inputs["Color"].default_value = (0.05, 0.05, 0.055, 1)
    sc.world = w
    # The building's lights, out over the court in front of him and up high;
    # the floor's light back up at him, warm.
    for name, at, energy, size, color in (
        ("key", (0, -40, 45), 9000, 30, (1.0, 0.97, 0.93)),
        ("floor", (0, -30, -8), 1200, 30, (1.0, 0.85, 0.65)),
    ):
        lamp = bpy.data.lights.new(name, "AREA")
        lamp.energy = energy
        lamp.size = size
        lamp.color = color
        lo = bpy.data.objects.new(name, lamp)
        lo.location = Vector(at)
        lo.rotation_euler = (Vector((0, 0, 3)) - lo.location).to_track_quat("-Z", "Y").to_euler()
        sc.collection.objects.link(lo)
    return sc


def camera(sc, pan, cell):
    back = cell.endswith("Back")
    c = bpy.data.cameras.new("cam")
    c.type = "ORTHO"
    c.ortho_scale = max(FRAME_W, FRAME_H)
    o = bpy.data.objects.new("cam", c)
    # (The frame from as far down as any cell's picture goes.)
    mid = Vector((0, 0, pan - UNDER_SAT + FRAME_H / 2))
    e = ELEV_BACK if back else ELEV_SAT if cell.startswith(("sat", "clap")) else ELEV
    a = math.radians(turn_of(cell))
    d = Vector((math.sin(a) * math.cos(e), (1 if back else -1) * math.cos(a) * math.cos(e), math.sin(e)))
    # (The building's lights on the side he is seen from.)
    for lo in sc.objects:
        if lo.type == "LIGHT":
            lo.location.y = abs(lo.location.y) * (1 if back else -1)
            lo.rotation_euler = (Vector((0, 0, 3)) - lo.location).to_track_quat("-Z", "Y").to_euler()
    o.location = mid + d * 40
    o.rotation_euler = (-d).to_track_quat("-Z", "Y").to_euler()
    sc.collection.objects.link(o)
    sc.camera = o


def render_to(sc, path):
    sc.render.filepath = path
    bpy.ops.render.render(write_still=True)
    img = bpy.data.images.load(path)
    w, h = img.size
    px = np.empty(w * h * 4, dtype=np.float32)
    img.pixels.foreach_get(px)
    bpy.data.images.remove(img)
    # (Blender's rows from the bottom up.)
    return px.reshape(h, w, 4)[::-1]


def passes(sc, res):
    """Him as rendered: how much of each pixel he covers, and each part's
    share of it times the light on it there (H x W x 1 + len(REGIONS))."""
    sc.render.resolution_x = int(FRAME_W * res)
    sc.render.resolution_y = int(FRAME_H * res)
    sc.render.image_settings.file_format = "OPEN_EXR"
    sc.render.image_settings.color_depth = "32"
    sc.view_settings.view_transform = "Standard"
    sc.view_settings.look = "None"
    sc.view_settings.exposure = 0.0
    tmp = os.path.join(OUT, "pass.exr")
    set_pass("shade")
    sc.cycles.samples = SAMPLES
    sc.cycles.use_denoising = True
    lit = render_to(sc, tmp)
    sc.cycles.samples = 24
    sc.cycles.use_denoising = False
    cov = []
    for k in range(3):
        set_pass(f"cover{k}")
        cov.append(render_to(sc, tmp))
    alpha = np.clip(cov[0][..., 3], 0, 1)
    light = (0.2126 * lit[..., 0] + 0.7152 * lit[..., 1] + 0.0722 * lit[..., 2]) / np.maximum(lit[..., 3], 1e-4) / GREY
    out = np.zeros(alpha.shape + (1 + len(REGIONS),), dtype=np.float32)
    out[..., 0] = alpha
    for r in range(len(REGIONS)):
        out[..., 1 + r] = np.clip(cov[r // 3][..., r % 3], 0, 1) * light
    return out


def down2(a):
    h, w = a.shape[0] // 2 * 2, a.shape[1] // 2 * 2
    a = a[:h, :w]
    return (a[0::2, 0::2] + a[1::2, 0::2] + a[0::2, 1::2] + a[1::2, 1::2]) / 4


def smaller(a, k):
    """A picture at k (under 1) of its size: each pixel all it covers."""
    for axis in (0, 1):
        n = a.shape[axis]
        to = round(n * k)
        edge = np.arange(to + 1) * n / to
        at = np.arange(n)
        w = np.clip(np.minimum(edge[1:, None], at + 1) - np.maximum(edge[:-1, None], at), 0, None) * to / n
        a = np.moveaxis(np.tensordot(w.astype(np.float32), a, (1, axis)), 0, axis)
    return a


def png(path, rgb):
    """An RGB picture (8 bits), each row filtered as compresses best."""
    h, w, _ = rgb.shape
    a = rgb.astype(np.int16)
    sub = a.copy()
    sub[:, 1:] -= a[:, :-1]
    up = a.copy()
    up[1:] -= a[:-1]
    rows = []
    for y in range(h):
        best = min(
            ((0, a[y]), (1, sub[y]), (2, up[y])),
            key=lambda t: int(np.abs(((t[1] + 128) % 256) - 128).sum()),
        )
        rows.append(bytes([best[0]]) + (best[1] % 256).astype(np.uint8).tobytes())
    raw = b"".join(rows)

    def chunk(t, d):
        c = struct.pack(">I", len(d)) + t + d
        return c + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)

    with open(path, "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\n")
        f.write(chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)))
        f.write(chunk(b"IDAT", zlib.compress(raw, 9)))
        f.write(chunk(b"IEND", b""))


POSES = {(p["build"], p["name"]): p for p in D["poses"]}
# (A few of them only, to try it: FEW=3.)
if os.environ.get("FEW"):
    MODELS = MODELS[: int(os.environ["FEW"])]

if PREVIEW:
    sc = scene_setup()
    sc.cycles.samples = SAMPLES
    sc.cycles.use_denoising = True
    sc.view_settings.view_transform = "AgX"
    res = int(os.environ.get("PREVIEW_PX", "40"))
    sc.render.resolution_x = int(FRAME_W * res)
    sc.render.resolution_y = int(FRAME_H * res)
    looks = [
        (0, "sat", {"skin": "#d3a07e", "top": "#2b5fb3", "top2": "#f2f2f2", "pants": "#20242c", "hair": "#1e1612", "shoes": "#e8e8e8", "cap": "#2b5fb3", "extra": "#f4f4f4"}),
        (11, "clap", {"skin": "#8d5a3b", "top": "#0e6b3a", "top2": "#f2c14e", "pants": "#2a3140", "hair": "#120d0a", "shoes": "#1a1a1d", "cap": "#0e6b3a", "extra": "#f4f4f4"}),
        (20, "upTowel", {"skin": "#c98e6b", "top": "#5a5f66", "top2": "#f2f2f2", "pants": "#1c2230", "hair": "#120d0a", "shoes": "#1a1a1d", "cap": "#0e6b3a", "extra": "#f4f4f4"}),
        (6, "waveTowel", {"skin": "#e8c0a0", "top": "#c8102e", "top2": "#f2f2f2", "pants": "#3b4a63", "hair": "#6b4423", "shoes": "#e8e8e8", "cap": "#0e6b3a", "extra": "#c8102e"}),
        (24, "still", {"skin": "#6b4430", "top": "#2a2d35", "top2": "#f2f2f2", "pants": "#2a2d35", "hair": "#120d0a", "shoes": "#1a1a1d", "cap": "#0e6b3a", "extra": "#f4f4f4"}),
        (9, "satPhone", {"skin": "#e0b090", "top": "#f2c14e", "top2": "#1d2b44", "pants": "#1d2b44", "hair": "#3a2a1a", "shoes": "#e8e8e8", "cap": "#1d2b44", "extra": "#16171b"}),
        (29, "up", {"skin": "#a36b4f", "top": "#1d428a", "top2": "#ffc72c", "pants": "#2a3140", "hair": "#120d0a", "shoes": "#e8e8e8", "cap": "#ffc72c", "extra": "#f4f4f4"}),
        (17, "wave", {"skin": "#f0c8a8", "top": "#552583", "top2": "#fdb927", "pants": "#3b4a63", "hair": "#b08850", "shoes": "#e8e8e8", "cap": "#552583", "extra": "#f4f4f4"}),
    ]
    # (LOOKMODELS=0-29: those models instead, in the looks' colors in turn.)
    if os.environ.get("LOOKMODELS"):
        a, b = (int(x) for x in os.environ["LOOKMODELS"].split("-"))
        looks = [(m, looks[m % len(looks)][1], looks[m % len(looks)][2]) for m in range(a, b + 1)]
    # (LOOKCELL=satHeadset: all of them in that one.)
    if os.environ.get("LOOKCELL"):
        looks = [(m, os.environ["LOOKCELL"], look) for m, _, look in looks]
    for i, (m, cell, look) in enumerate(looks):
        clear_people()
        model = MODELS[m]
        names = dict(CELLS)[cell]
        pose = POSES[(model[0], names[i % len(names)])]
        pan = person(model, pose, cell, i)
        camera(sc, pan, cell)
        set_pass("look", look)
        sc.render.filepath = os.path.join(OUT, f"look{m if os.environ.get('LOOKMODELS') else i}.png")
        bpy.ops.render.render(write_still=True)
        print("rendered", sc.render.filepath)

if EXPORT:
    # Every model in every cell, rendered over the whole frame (kept in
    # OUT/got.npz: KEPT=1 lays them out again without rendering them).
    # (PART=0/4 .. 3/4: a share of them each, four at a time - then KEPT=1
    # puts them together.)
    kept = os.path.join(OUT, "got.npz")
    PART = [int(v) for v in os.environ["PART"].split("/")] if os.environ.get("PART") else None
    got = {}
    # (REDO=sat,still: those cells rendered again, the rest as kept.)
    redo = [c for c, (cell, _) in enumerate(CELLS) if cell in os.environ.get("REDO", "").split(",")]
    if os.environ.get("KEPT") == "1" or redo:
        for f in [kept] + [os.path.join(OUT, f"got-{k}.npz") for k in range(16)]:
            if os.path.exists(f):
                z = np.load(f)
                got.update({tuple(int(v) for v in k.split("_")): z[k] for k in z.files})
    if os.environ.get("KEPT") != "1":
        sc = scene_setup()
        res = PX * 2
        for c, (cell, names) in enumerate(CELLS):
            if redo and c not in redo:
                continue
            for m, model in enumerate(MODELS):
                if PART and (c * len(MODELS) + m) % PART[1] != PART[0]:
                    continue
                clear_people()
                pose = POSES[(model[0], names[m % len(names)])]
                pan = person(model, pose, cell, m * 31 + c)
                camera(sc, pan, cell)
                got[(c, m)] = down2(passes(sc, res))
                print("cell", cell, "model", m, flush=True)
        if PART:
            np.savez(os.path.join(OUT, f"got-{PART[0]}.npz"), **{f"{c}_{m}": g for (c, m), g in got.items()})
            sys.exit(0)
        np.savez(kept, **{f"{c}_{m}": g for (c, m), g in got.items()})
    if LAY_PX < PX:
        got = {k: smaller(g, LAY_PX / PX) for k, g in got.items()}
        PX = LAY_PX
    # The light: its brightest (but for the odd highlight) at 1.
    every = np.concatenate([g[..., 1:].sum(-1)[g[..., 0] > 0.9] / g[..., 0][g[..., 0] > 0.9] for g in got.values()])
    norm = 1.0 / float(np.percentile(every, 97))
    SHADE_MAX = 2.0
    # Each cell cut down to what any model in it takes up (across, round
    # his middle; up from the bottom of the frame).
    H0, W0 = next(iter(got.values())).shape[:2]
    # (KEEP_SIZE=1: each cell as big as it is on the sheet now - MODELS_TS -
    # so the sheet, and what the game makes of it on the graphics card, are
    # the same size as they were.)
    SAME = {}
    if os.environ.get("KEEP_SIZE") == "1":
        import re

        for m_ in re.finditer(r'cell: "(\w+)",\s*x: \d+,\s*top: \d+,\s*wPx: (\d+),\s*hPx: (\d+),\s*cols: \d+,\s*left: (-?[\d.]+)', open(MODELS_TS).read()):
            SAME[m_.group(1)] = {"wPx": int(m_.group(2)), "hPx": int(m_.group(3)), "left": float(m_.group(4))}
        print("kept sizes of", len(SAME), "cells", flush=True)
    blocks = []
    for c, (cell, _) in enumerate(CELLS):
        cover = np.zeros((H0, W0), dtype=bool)
        for m in range(len(MODELS)):
            cover |= got[(c, m)][..., 0] > 0.004
        ys, xs = np.nonzero(cover)
        half = min(W0 // 2, int(max(W0 / 2 - xs.min(), xs.max() + 1 - W0 / 2)) + 2)
        # (Its foot: the frame's, or as far over it as his picture starts.)
        foot = H0 - round((UNDER_SAT - under_of(cell)) * PX)
        if xs.min() == 0 or xs.max() == W0 - 1 or ys.min() == 0 or (foot == H0 and ys.max() == H0 - 1):
            print("WARNING: cell", cell, "touches the frame's edge", flush=True)
        top = max(0, ys.min() - 2)
        x0 = int(W0 / 2 - half)
        if cell in SAME:
            # (As big as the sheet's cell was: KEEP_SIZE - what of him is
            # outside it, said.)
            o = SAME[cell]
            x0 = int(round(W0 / 2 + o["left"] * PX))
            top = foot - o["hPx"]
            half = o["wPx"] // 2
            out = cover.copy()
            out[top:foot, x0 : x0 + o["wPx"]] = False
            if out.any():
                print("WARNING: cell", cell, "has", int(out.sum()), "px outside its kept size", flush=True)
            blocks.append({"cell": cell, "x0": x0, "y0": top, "w": o["wPx"], "h": o["hPx"]})
            continue
        wide = 2 * half
        if turn_of(cell):
            # (Off to one side of his middle: his knees out in front.)
            x0 = max(0, int(xs.min()) - 2)
            wide = min(W0, int(xs.max()) + 3) - x0
        blocks.append({"cell": cell, "x0": x0, "y0": top, "w": wide, "h": foot - top})
    # Laid out a cell at a time - its models in a block, so many rows of
    # them - and the blocks in shelves across the picture: as short a
    # picture as it comes to, of a few thousand ways to cut them.
    WIDE = 2048
    GAP = 4
    N = len(MODELS)

    def shelve(rows):
        dims = []
        for b, r in zip(blocks, rows):
            cols = -(-N // r)
            r = -(-N // cols)
            dims.append((cols, cols * (b["w"] + GAP), r * (b["h"] + GAP)))
        if max(d[1] for d in dims) > WIDE + GAP:
            return None
        order = sorted(range(len(blocks)), key=lambda k: -dims[k][2])
        x = y = shelf = 0
        at = {}
        for k in order:
            cols, bw, bh = dims[k]
            if x + bw > WIDE + GAP:
                y += shelf
                x = shelf = 0
            at[k] = (x, y, cols)
            x += bw
            shelf = max(shelf, bh)
        return y + shelf, at

    rng = random.Random(7)
    tries = [[r] * len(blocks) for r in range(1, 9)]
    tries += [[rng.randint(1, 8) for _ in blocks] for _ in range(20000)]
    best = None
    for rows in tries:
        got_ = shelve(rows)
        if got_ and (best is None or got_[0] < best[0]):
            best = got_
    TALL, at = best
    TALL -= GAP
    for k, b in enumerate(blocks):
        b["x"], b["at"], b["cols"] = at[k]
    sheet = np.zeros((TALL, WIDE, 9), dtype=np.float32)
    for (c, m), g in got.items():
        b = blocks[c]
        px_ = b["x"] + (m % b["cols"]) * (b["w"] + GAP)
        py_ = b["at"] + (m // b["cols"]) * (b["h"] + GAP)
        piece = g[b["y0"] : b["y0"] + b["h"], b["x0"] : b["x0"] + b["w"]].copy()
        piece[..., 1:] *= norm / SHADE_MAX
        sheet[py_ : py_ + b["h"], px_ : px_ + b["w"]] = piece
    q = np.clip(np.round(sheet * 255), 0, 255).astype(np.uint8)
    os.makedirs(EXPORT, exist_ok=True)
    for k in range(3):
        png(os.path.join(EXPORT, f"{'courtside' if SET == 'courtside' else 'fans'}-{k}.png"), np.ascontiguousarray(q[..., 3 * k : 3 * k + 3]))
    # (Their version, for the game to ask for them by: from what is in them.)
    ver = "%08x" % (zlib.crc32(q.tobytes()) & 0xFFFFFFFF)
    # For the game (bowlFanModels.ts): each cell's place (px: its block's
    # left and top, a model's width and height, so many across) and size
    # (feet: its left edge from his middle, its width, its height up from
    # UNDER under his seat's pan); and who each model is.
    cells = ",\n".join(
        f'\t\t{{ cell: "{b["cell"]}", x: {b["x"]}, top: {b["at"]}, wPx: {b["w"]}, hPx: {b["h"]}, cols: {b["cols"]}, '
        f'left: {(b["x0"] - W0 / 2) / PX:.4f}, w: {b["w"] / PX:.4f}, h: {b["h"] / PX:.4f}, under: {under_of(b["cell"])} }}'
        for b in blocks
    )
    models = ",\n".join(
        f'\t{{ build: "{bu}", outfit: "{o}", hair: "{h}", cap: {"true" if cap else "false"} }}' for bu, o, h, cap in MODELS
    )
    ts = f"""// MADE BY tools/court3d-arena/fans.py (EXPORT) - don't edit: run it again.
//
// The crowd's pictures (public/img/arena/fans-0.png .. fans-2.png): real 3D
// people, rendered in Blender, a cell for each way a fan is (bowlFans.ts
// FAN_POSES, then up with a towel, waving one, sat with his phone; sat, from
// half way round to his side and off it: ...45, ...90), a
// picture of each model in each. Three numbers a pixel in each picture:
// how much of the pixel is him, then for each part of him (FAN_PARTS) its
// share of the pixel times the light on it there (over shadeMax).
export const FAN_PARTS = [
\t"skin",
\t"top",
\t"top2",
\t"pants",
\t"hair",
\t"shoes",
\t"cap",
\t"extra",
] as const;
export type FanModel = {{
\tbuild: "man" | "big" | "slight" | "kid";
\toutfit: "tee" | "jersey" | "jerseyTee" | "zip" | "suit";
\thair: "short" | "buzz" | "bald" | "curly" | "long" | "bun";
\tcap: boolean;
}};
export const FAN_MODELS: readonly FanModel[] = [
{models},
];
export const FAN_SHEET = {{
\tsize: [{WIDE}, {TALL}],
\tversion: "{ver}",
\tgap: {GAP},
\tpx: {PX},
\tshadeMax: {SHADE_MAX},
\tcells: [
{cells},
\t],
\tmodels: FAN_MODELS,
}} as const;
"""
    if SET == "courtside":
        ts = f"""// MADE BY tools/court3d-arena/fans.py (SET=courtside EXPORT) - don't edit:
// run it again.
//
// The people of draft night's stands and far tables (courtside-0.png ..
// courtside-2.png beside this: see draft_people.py): the crowd's people
// (bowlFanModels.ts FAN_MODELS, the same numbers a pixel), each down to the
// floor - his chair's seat `under` over the bottom of his picture - in each
// way he is, from in front and (...Back) from behind.
export const COURTSIDE_SHEET = {{
\tsize: [{WIDE}, {TALL}],
\tversion: "{ver}",
\tgap: {GAP},
\tpx: {PX},
\tunder: {UNDER},
\tshadeMax: {SHADE_MAX},
\tcells: [
{cells},
\t],
}} as const;
"""
    with open(MODELS_TS, "w") as f:
        f.write(ts)
    print("sheet", WIDE, "x", TALL, "norm", norm, "->", EXPORT)
