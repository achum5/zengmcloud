# A TOOL, not part of the game: what the men on the bench pick up, modeled in
# Blender - a squeeze bottle (its body in the team's color, a white cap and
# pull-up spout) brought up to drink from, and a towel hanging from his
# fist, to wipe his face with or swing over his head - drawn on the graphics
# card among the men (see src/ui/views/LiveGame/court3d/gpu/gear.ts, its
# "held" set): each in his hand as his hand has it (see benchHeld.ts). And
# what a man holds up in both hands to look at (see inHands.ts): his phone,
# his hand of cards. And the coach's board, on his knee in the huddle, a play
# half drawn on it. And the cap a draft pick is handed.
#
# They move with the men, so no light is baked into a picture as the arena's
# props' is: each point keeps only how much of the light from all round it
# the rest of the piece leaves it (Cycles' ambient occlusion), and the
# building's lights are put on as the men's are, as it is drawn. Made of the
# photographers' gear's materials (gear.py) and four more of its own: the
# team's color, as cloth and as plastic (each one's color its man's team's,
# as it is drawn), white plastic, and the blue of a card's back (the
# plane's deck: tools/team-day/plane.py).
#
#   python runbpy.py tools/court3d-arena/held.py -- <out dir>
#     TORSO=torso.json: the typical man's shoulders, for the towel worn
#       round his neck to be hung over (benchWorn.tool.test.ts writes it:
#       COURT3D_TORSO_OUT=torso.json) - needed
#     PREVIEW=1: Cycles pictures of each piece
#     EXPORT=public/img/arena/held.bin: the game's
#     ONLY=cap,capBack KEEP=public/img/arena/held.bin: only these pieces built, the
#       rest of them kept as that file has them
#
# Feet. Each piece in its own frame: x forward, y to its left, z up. The
# bottle's origin is where his hand closes round it, its spout up the z axis;
# the towel's is his fist, the towel hanging from it down the z axis, across
# the y.
import json
import math
import os
import struct
import sys

import bmesh
import bpy
import numpy as np
from mathutils import Matrix, Vector

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-held"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = os.environ.get("PREVIEW")
TORSO = os.environ.get("TORSO")
ONLY = [x for x in os.environ.get("ONLY", "").split(",") if x]
KEEP = os.environ.get("KEEP")
if ONLY and EXPORT and not KEEP:
    sys.exit("KEEP=held.bin is needed with ONLY: the rest of the pieces")
if not TORSO and (not ONLY or "worn" in ONLY):
    sys.exit("TORSO=torso.json is needed (see benchWorn.tool.test.ts)")
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "256"))
bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

# THE MATERIALS, by number (as gear.ts GEAR_MATERIALS has them - gear.py's,
# then the three of these): name, its color (sRGB), roughness and metal for
# the pictures. (The team's two drawn its own color - here a blue.)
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
    ("own", "#2456a8", 0.9, 0.0),
    ("ownHard", "#2456a8", 0.3, 0.0),
    ("white", "#e8e8e4", 0.35, 0.0),
    ("cardBack", "#2f4f9a", 0.45, 0.0),
]
MAT = {m[0]: i for i, m in enumerate(MATS)}


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


class Piece:
    """One piece's mesh as it is built: faces with their materials."""

    def __init__(self, name):
        self.name = name
        self.bm = bmesh.new()

    def take(self, t, mat, at=Matrix.Identity(4), smooth=False):
        vmap = {v: self.bm.verts.new(at @ v.co) for v in t.verts}
        for f in t.faces:
            nf = self.bm.faces.new([vmap[v] for v in f.verts])
            nf.material_index = MAT[mat]
            nf.smooth = smooth
        t.free()


def lathe(pc, prof, mats, n=20, cap0=False, cap1=False):
    """A surface turned round the z axis from `prof`: (height, radius)
    points in order, `mats` the material of each span between two."""
    t = bmesh.new()
    rings = []
    for z, r in prof:
        rings.append([t.verts.new((r * math.cos(2 * math.pi * k / n), r * math.sin(2 * math.pi * k / n), z)) for k in range(n)])
    faces = []
    for i in range(len(rings) - 1):
        A, B = rings[i], rings[i + 1]
        for k in range(n):
            j = (k + 1) % n
            faces.append((t.faces.new((A[k], A[j], B[j], B[k])), mats[i]))
    if cap0:
        faces.append((t.faces.new(list(reversed(rings[0]))), mats[0]))
    if cap1:
        faces.append((t.faces.new(rings[-1]), mats[-1]))
    t.normal_update()
    vmap = {v: pc.bm.verts.new(v.co) for v in t.verts}
    for f, m in faces:
        nf = pc.bm.faces.new([vmap[v] for v in f.verts])
        nf.material_index = MAT[m]
        nf.smooth = len(f.verts) == 4
    t.free()


# ---- the squeeze bottle -----------------------------------------------------------
#
# A sports squeeze bottle (about 10 in tall with its spout, 3 in round): its
# body pinched in a little where it is held, rounded over at the shoulder,
# a white screw cap with a pull-up spout. Its origin where the hand goes
# round it; its foot and its spout's tip.
BOTTLE_FOOT = -0.36
BOTTLE_TIP = 0.43


def bottle():
    pc = Piece("bottle")
    R = 0.125
    prof = [
        (BOTTLE_FOOT, 0.0),
        (BOTTLE_FOOT, R * 0.86),
        (BOTTLE_FOOT + 0.012, R * 0.97),
        (BOTTLE_FOOT + 0.04, R),
        (-0.16, R),
        (-0.08, R * 0.93),
        (0.06, R * 0.93),
        (0.14, R),
        (0.24, R),
        (0.275, R * 0.9),
        (0.3, R * 0.74),
        (0.312, R * 0.74),
        # (The cap: a ring stood proud, ridged round in the picture only.)
        (0.312, R * 0.8),
        (0.37, R * 0.8),
        (0.378, R * 0.6),
        (0.378, 0.034),
        # (The spout, pulled up.)
        (0.4, 0.03),
        (0.418, 0.022),
        (BOTTLE_TIP, 0.012),
        (BOTTLE_TIP, 0.0),
    ]
    mats = ["ownHard"] * 11 + ["white"] * 8
    lathe(pc, prof, mats, n=20)
    return pc


# ---- the towel ---------------------------------------------------------------------
#
# A bench towel (about 1 ft by 1 1/2 hanging) held up by the middle of one
# end in his fist: gathered there into folds, spreading out down it to its
# full width, its foot hanging a little uneven; and the gather in his fist.
TOWEL_W = 1.05
TOWEL_L = 1.5


def towel():
    """Hung from his fist and let fall (Blender's cloth): a sheet the towel's
    size, its top edge gathered up into his fist, the rest left to drop and
    fold as it will, still."""
    NU, NV = 16, 24
    vs, fs = [], []
    rnd = np.random.default_rng(7)
    for j in range(NV + 1):
        v = j / NV
        # (Gathered at the top, out to its width a third of the way down.)
        g = 0.08 + 0.92 * min(1.0, v / 0.33) ** 0.8
        for i in range(NU + 1):
            u = i / NU * 2 - 1
            vs.append((0.004 * rnd.standard_normal() + 0.04 * math.sin(u * 7.0) * (1 - v), u * TOWEL_W / 2 * g, -TOWEL_L * v))
    for j in range(NV):
        for i in range(NU):
            a = j * (NU + 1) + i
            fs.append((a, a + 1, a + NU + 2, a + NU + 1))
    me = bpy.data.meshes.new("towelSim")
    me.from_pydata(vs, [], fs)
    ob = bpy.data.objects.new("towelSim", me)
    scene.collection.objects.link(ob)
    pin = ob.vertex_groups.new(name="pin")
    pin.add(list(range(NU + 1)), 1.0, "REPLACE")
    cl = ob.modifiers.new("cloth", "CLOTH")
    st = cl.settings
    st.quality = 10
    st.mass = 0.15
    st.air_damping = 2.0
    st.tension_stiffness = 30
    st.compression_stiffness = 30
    st.bending_stiffness = 1.5
    st.vertex_group_mass = "pin"
    st.effector_weights.gravity = 1.0
    # (In feet: the world's gravity as feet a second, a second.)
    scene.gravity = (0, 0, -32.2)
    cl.point_cache.frame_start = 1
    cl.point_cache.frame_end = 90
    for f in range(1, 91):
        scene.frame_set(f)
    dg = bpy.context.evaluated_depsgraph_get()
    done = ob.evaluated_get(dg).to_mesh()
    t = bmesh.new()
    t.from_mesh(done)
    ob.evaluated_get(dg).to_mesh_clear()
    bpy.data.objects.remove(ob)
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    pc = Piece("towel")
    pc.take(t, "own", smooth=True)
    # The gather in his fist: a bunch of it.
    k = bmesh.new()
    bmesh.ops.create_uvsphere(k, u_segments=10, v_segments=7, radius=1.0)
    for vv in k.verts:
        vv.co = Vector((vv.co.x * 0.06, vv.co.y * 0.07, vv.co.z * 0.09 - 0.03))
    pc.take(k, "own", smooth=True)
    return pc


# ---- the towel round his neck -------------------------------------------------------
#
# Just off the floor, a towel round his neck (see benchHeld.ts wornBy): a
# bath towel folded lengthwise (WORN_W wide, WORN_L long), hung as cloth
# over the typical man's shoulders - his body as the game poses it, his
# uniform on (TORSO) - its middle round the back of his neck, sloped down
# off it over his shoulders (held there: a towel stays put where it is
# laid), its ends let fall down his chest. Its frame his chest's, from the
# middle of his shoulders (see benchHeld.ts chestFrame): x forward, y to his
# left, z up his spine.
WORN_W = 0.42
WORN_L = 4.0
WORN_THICK = 0.035


def worn():
    d = json.load(open(TORSO))
    P = np.array(d["P"]).reshape(-1, 3)
    T = np.array(d["tris"]).reshape(-1, 3)
    me = bpy.data.meshes.new("torso")
    me.from_pydata(P.tolist(), [], T.tolist())
    me.update()
    body = bpy.data.objects.new("torso", me)
    scene.collection.objects.link(body)
    body.modifiers.new("col", "COLLISION")
    body.collision.thickness_outer = 0.04
    body.collision.cloth_friction = 30
    # (Round his neck: its inside edge so far out from his spine and so
    # high, sloped down off it at so many degrees - from so far round in
    # front of him on one side, round the back, to as far on the other; its
    # ends from there forward over his chest, in to so far either side of
    # his middle; behind his neck, so far round either way, held.)
    r_in, u_in, slope = 0.3, 0.72, math.radians(45)
    a0 = math.radians(75)
    a1 = 2 * math.pi - a0
    ends_in = 0.3
    held_round = math.radians(30)
    rmid = r_in + WORN_W / 2 * math.cos(slope)
    umid = u_in - WORN_W / 2 * math.sin(slope)
    NA = 40
    arc = [(rmid * math.cos(a0 + (a1 - a0) * k / NA), rmid * math.sin(a0 + (a1 - a0) * k / NA)) for k in range(NA + 1)]
    arc_l = sum(math.dist(arc[i], arc[i + 1]) for i in range(NA))
    end_l = (WORN_L - arc_l) / 2

    def band(t):
        """Its middle line so far along it: where, which way across it, and
        whether held."""
        if t < end_l:
            x0, y0 = arc[0]
            k = (end_l - t) / end_l
            return (x0 + end_l - t, y0 + (ends_in - y0) * k, umid), (0, 1, 0), False
        t2 = t - end_l
        if t2 <= arc_l:
            acc = 0.0
            for i in range(NA):
                seg = math.dist(arc[i], arc[i + 1])
                if acc + seg >= t2 or i == NA - 1:
                    th = a0 + (a1 - a0) * (i + min(1.0, (t2 - acc) / seg)) / NA
                    n = (math.cos(th) * math.cos(slope), math.sin(th) * math.cos(slope), -math.sin(slope))
                    return (rmid * math.cos(th), rmid * math.sin(th), umid), n, abs(th - math.pi) < held_round
                acc += seg
        t3 = t2 - arc_l
        x0, y0 = arc[-1]
        k = t3 / end_l
        return (x0 + t3, y0 + (-ends_in - y0) * k, umid), (0, -1, 0), False

    NU, NV = 6, 90
    vs, fs, held = [], [], []
    rnd = np.random.default_rng(3)
    for j in range(NV + 1):
        c, n, hold = band(WORN_L * j / NV)
        for i in range(NU + 1):
            w = (i / NU - 0.5) * WORN_W
            if hold:
                held.append(len(vs))
            vs.append((c[0] + n[0] * w + 0.003 * rnd.standard_normal(), c[1] + n[1] * w, c[2] + n[2] * w + 0.003 * rnd.standard_normal()))
    for j in range(NV):
        for i in range(NU):
            a = j * (NU + 1) + i
            fs.append((a, a + 1, a + NU + 2, a + NU + 1))
    me = bpy.data.meshes.new("wornSim")
    me.from_pydata(vs, [], fs)
    ob = bpy.data.objects.new("wornSim", me)
    scene.collection.objects.link(ob)
    pin = ob.vertex_groups.new(name="pin")
    pin.add(held, 1.0, "REPLACE")
    cl = ob.modifiers.new("cloth", "CLOTH")
    st = cl.settings
    st.quality = 12
    st.mass = 0.2
    st.air_damping = 3.0
    st.tension_stiffness = 40
    st.compression_stiffness = 40
    st.bending_stiffness = 2.0
    st.vertex_group_mass = "pin"
    cl.collision_settings.distance_min = 0.02
    cl.collision_settings.collision_quality = 4
    scene.gravity = (0, 0, -32.2)
    cl.point_cache.frame_start = 1
    cl.point_cache.frame_end = 200
    for f in range(1, 201):
        scene.frame_set(f)
    dg = bpy.context.evaluated_depsgraph_get()
    done = ob.evaluated_get(dg).to_mesh()
    t = bmesh.new()
    t.from_mesh(done)
    ob.evaluated_get(dg).to_mesh_clear()
    bpy.data.objects.remove(ob)
    bpy.data.objects.remove(body)
    # (The cloth can burst - another Blender's solver, a torso written out
    # differently: never exported so.)
    reach = max(e.calc_length() for e in t.edges)
    assert reach < 0.5, f"the towel came apart: an edge of it {reach:.1f} ft"
    # (As thick as a folded towel.)
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    ret = bmesh.ops.solidify(t, geom=t.faces[:], thickness=WORN_THICK)
    del ret
    bmesh.ops.recalc_face_normals(t, faces=t.faces)
    pc = Piece("towelWorn")
    pc.take(t, "own", smooth=True)
    return pc


# ---- held up in both hands to look at -----------------------------------------
#
# What a man holds up in front of him in both hands, its face to his eyes
# (see inHands.ts): his phone, his hand of cards. Each in its own frame: x
# up its length from its middle, y to its left, z out of its face - his
# hands round the sides of its foot.


def slab(pc, outline, z0, z1, mats, bevel=0.0):
    """A flat piece cut out of `outline` ((x, y) round it, counterclockwise
    seen from its face): from z0 (its back) to z1 (its face), its edges
    rounded off `bevel`; `mats` its back, its sides, its face. Its face's
    first index, so it can be cut into."""
    cx = sum(p[0] for p in outline) / len(outline)
    cy = sum(p[1] for p in outline) / len(outline)

    def ring(z, inset):
        out = []
        for x, y in outline:
            dx, dy = x - cx, y - cy
            d = math.hypot(dx, dy) or 1
            out.append(pc.bm.verts.new((x - dx / d * inset, y - dy / d * inset, z)))
        return out

    b = bevel
    rings = [ring(z0, b), ring(z0 + b, 0)] if b else [ring(z0, 0)]
    rings += [ring(z1 - b, 0), ring(z1, b)] if b else [ring(z1, 0)]
    back = pc.bm.faces.new(list(reversed(rings[0])))
    back.material_index = MAT[mats[0]]
    n = len(outline)
    for A, B in zip(rings, rings[1:]):
        for k in range(n):
            j = (k + 1) % n
            f = pc.bm.faces.new((A[k], A[j], B[j], B[k]))
            f.material_index = MAT[mats[1]]
    face = pc.bm.faces.new(rings[-1])
    face.material_index = MAT[mats[2]]
    return face


def rounded(w, h, r, seg=5, at=(0.0, 0.0), turn=0.0):
    """A rounded rectangle w (along x) by h (along y), its corners r round,
    turned `turn` (radians) about `at` its middle: counterclockwise."""
    pts = []
    for cxs, cys, a0 in ((1, 1, 0), (-1, 1, 90), (-1, -1, 180), (1, -1, 270)):
        ox, oy = cxs * (w / 2 - r), cys * (h / 2 - r)
        for k in range(seg + 1):
            a = math.radians(a0 + 90 * k / seg)
            pts.append((ox + r * math.cos(a), oy + r * math.sin(a)))
    c, sn = math.cos(turn), math.sin(turn)
    return [(at[0] + x * c - y * sn, at[1] + x * sn + y * c) for x, y in pts]


# A phone (about 6 in by 3, a third of an inch thick): its face black glass,
# lit, round a thin black edge; its sides metal; its back dark, the cameras
# in a raised square at its top corner.
PHONE_L, PHONE_W, PHONE_T = 0.5, 0.24, 0.03


def phone():
    pc = Piece("phone")
    face = slab(pc, rounded(PHONE_L, PHONE_W, 0.036, 6), -PHONE_T / 2, PHONE_T / 2, ("body", "alu", "screen"), bevel=0.004)
    # (Its lit screen, inside the black edge round it.)
    r = bmesh.ops.inset_region(pc.bm, faces=[face], thickness=0.011, use_even_offset=True)
    del r
    face.material_index = MAT["glow"]
    # (The cameras' square, at the top of its back, on its left seen from
    # behind - and its two lenses.)
    bump = rounded(0.1, 0.1, 0.022, 4, at=(PHONE_L / 2 - 0.065, -(PHONE_W / 2 - 0.065)))
    slab(pc, bump, -PHONE_T / 2 - 0.007, -PHONE_T / 2 + 0.001, ("glass", "body", "body"))
    for dx, dy in ((0.022, 0.0), (-0.022, 0.0)):
        cx, cy = PHONE_L / 2 - 0.065 + dx, -(PHONE_W / 2 - 0.065) + dy
        lens = [(cx + 0.016 * math.cos(2 * math.pi * k / 12), cy - 0.016 * math.sin(2 * math.pi * k / 12)) for k in range(12)]
        slab(pc, lens, -PHONE_T / 2 - 0.011, -PHONE_T / 2 - 0.006, ("lensBlack", "metal", "metal"))
    bmesh.ops.recalc_face_normals(pc.bm, faces=pc.bm.faces[:])
    return pc


# His hand of cards (each 2 1/2 in by 3 1/2): seven of them fanned from a
# point low between his hands, each a little in front of the one to its
# left (seen from his eyes), their backs blue.
CARD_L, CARD_W, CARD_T = 0.29, 0.208, 0.003
# (Each this far in front of the last - clear of it at the file's fineness,
# 1/1024 ft, so the two never show through each other.)
CARD_STEP = 0.009
FAN_AT, FAN_EACH, FAN_N = -0.02, math.radians(12), 7


def cards():
    pc = Piece("cards")
    for i in range(FAN_N):
        k = i - (FAN_N - 1) / 2
        a = k * FAN_EACH
        mid = (0.115, 0.0)
        at = (FAN_AT + mid[0] * math.cos(a), mid[0] * math.sin(a))
        z = -k * CARD_STEP
        slab(pc, rounded(CARD_L, CARD_W, 0.016, 3, at=at, turn=a), z - CARD_T / 2, z + CARD_T / 2, ("cardBack", "white", "white"))
    bmesh.ops.recalc_face_normals(pc.bm, faces=pc.bm.faces[:])
    return pc


# The coach's board (15 in by 10): white, a dark edge round it, half a court
# marked out on it - the baseline at the far end from him, for the men
# looking at it from there - and the play he is drawing: his men in the
# team's color, theirs in dark crosses, the runs he wants. Its frame: x up
# its length from its middle, y to its left, z out of its face.
BOARD_L, BOARD_W, BOARD_T = 1.25, 0.84, 0.03
INK = 0.006


def board():
    pc = Piece("board")
    slab(pc, rounded(BOARD_L, BOARD_W, 0.05, 4), -BOARD_T / 2, BOARD_T / 2 - 0.004, ("body", "body", "body"), bevel=0.004)
    slab(pc, rounded(BOARD_L - 0.05, BOARD_W - 0.05, 0.035, 4), BOARD_T / 2 - 0.006, BOARD_T / 2, ("white", "white", "white"))
    top = BOARD_T / 2

    def line(pts, mat, w=0.016, z=INK):
        """Drawn from point to point, so wide, just proud of its face."""
        for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
            d = math.hypot(x1 - x0, y1 - y0) or 1
            nx, ny = -(y1 - y0) / d * w / 2, (x1 - x0) / d * w / 2
            f = pc.bm.faces.new([pc.bm.verts.new((x, y, top + z)) for x, y in ((x0 - nx, y0 - ny), (x1 - nx, y1 - ny), (x1 + nx, y1 + ny), (x0 + nx, y0 + ny))])
            f.material_index = MAT[mat]

    def arc(cx, cy, r, a0, a1, n=12):
        return [(cx + r * math.cos(math.radians(a0 + (a1 - a0) * k / n)), cy + r * math.sin(math.radians(a0 + (a1 - a0) * k / n))) for k in range(n + 1)]

    # (Half a court as wide as fits: 50 ft across it, so big a foot.)
    ft = (BOARD_W - 0.14) / 50
    base = BOARD_L / 2 - 0.11
    at = lambda d, a: (base - d * ft, a * ft)
    line([at(47, -25), at(0, -25), at(0, 25), at(47, 25), at(47, -25)], "body")
    line([at(0, -8), at(19, -8), at(19, 8), at(0, 8)], "body")
    line([(x, y) for x, y in arc(*at(19, 0), 6 * ft, 90, 270)], "body", 0.009)
    line([at(0, -22), at(14, -22), *[(base - 5.25 * ft + x, y) for x, y in arc(0, 0, 23.75 * ft, 248, 112, 16)], at(14, 22), at(0, 22)], "body")
    line(arc(*at(5.25, 0), 1.2 * ft, 0, 360, 8), "body", 0.014)
    # (The five of his, and who is on them; the ball handler's drive off the
    # screen, a cut to the corner.)
    for d, a in ((29, 3), (24, -3), (20, 18), (4, -20), (8, 10)):
        line(arc(*at(d, a), 1.7 * ft, 0, 360, 8), "ownHard", 0.02)
    for d, a in ((26, 6), (17, 14), (6, -15), (10, 5)):
        line([at(d - 1.4, a - 1.4), at(d + 1.4, a + 1.4)], "body", 0.018)
        line([at(d - 1.4, a + 1.4), at(d + 1.4, a - 1.4)], "body", 0.018, INK + 0.002)
    line([at(27, 1), at(22, -7), at(13, -6), at(8, -2)], "ownHard", 0.024, INK + 0.003)
    line([at(10.5, -5), at(8, -2), at(12, -1.5)], "ownHard", 0.024, INK + 0.005)
    line([at(18, 19.5), at(9, 22.5), at(4, 21)], "ownHard", 0.024, INK + 0.003)
    # (Its face up: every line's.)
    pc.bm.normal_update()
    for f in pc.bm.faces:
        if len(f.verts) == 4 and all(v.co.z > top + INK / 2 for v in f.verts) and f.normal.z < 0:
            f.normal_flip()
    return pc


# THE DRAFT CAP, in his hands before it is on his head (on it, it is his
# head's own: see capGeo.ts): a structured crown - its front in the team's
# color, stood up over the brow, its panels behind in its other (a piece of
# their own: each piece has the one color), a button on top - and a long
# peak curved down at its sides. As big as the heads are. Its frame: x out along its peak, y to its left, z up; its origin the
# middle of its band.
CAP_R = (0.46, 0.4)
CAP_H = 0.45
CAP_ROUND, CAP_RINGS = 20, 5
PEAK_L, PEAK_ROUND, PEAK_T = 0.36, 1.18, 0.018


def cap(back=False):
    pc = Piece("capBack" if back else "cap")
    bm = pc.bm

    def crown(a, v, inset=0.0):
        # (Up its side, steep at first - the front standing a little prouder
        # than the back - then over to the top.)
        out = math.cos(v * math.pi / 2) ** 0.62 - inset
        lift = CAP_H * math.sin(v * math.pi / 2) ** 0.9
        front = 0.5 + 0.5 * math.cos(a)
        return ((CAP_R[0] * (1 + 0.05 * v * front)) * math.cos(a) * out, CAP_R[1] * math.sin(a) * out, lift * (0.93 + 0.07 * front))

    rings = []
    for j in range(CAP_RINGS):
        v = j / CAP_RINGS
        rings.append([bm.verts.new(crown(2 * math.pi * k / CAP_ROUND, v)) for k in range(CAP_ROUND)])
    top = bm.verts.new((0, 0, CAP_H * 0.965))

    def front(k):
        a = 2 * math.pi * (k + 0.5) / CAP_ROUND
        return math.cos(a) > -0.05

    def face(vs, mat):
        f = bm.faces.new(vs)
        f.material_index = MAT[mat]
        f.smooth = True

    for j in range(CAP_RINGS - 1):
        for k in range(CAP_ROUND):
            n = (k + 1) % CAP_ROUND
            if front(k) != back:
                face((rings[j][k], rings[j][n], rings[j + 1][n], rings[j + 1][k]), "own")
    for k in range(CAP_ROUND):
        if front(k) != back:
            face((rings[-1][k], rings[-1][(k + 1) % CAP_ROUND], top), "own")
    if back:
        bmesh.ops.delete(bm, geom=[v for v in bm.verts if not v.link_faces], context="VERTS")
        return pc
    # (Its button.)
    b = bmesh.new()
    bmesh.ops.create_uvsphere(b, u_segments=8, v_segments=4, radius=0.026)
    pc.take(b, "own", Matrix.Translation((0, 0, CAP_H * 0.965)) @ Matrix.Diagonal((1, 1, 0.55, 1)), smooth=True)
    # The peak: out from the band round its front, curved down at its sides,
    # its top and its underside.
    N, M = 12, 3
    for z, flip in ((0.0, False), (-PEAK_T, True)):
        grid = []
        for i in range(N + 1):
            t = i / N * 2 - 1
            a = t * PEAK_ROUND
            x0, y0 = CAP_R[0] * math.cos(a) * 0.985, CAP_R[1] * math.sin(a) * 0.985
            long = PEAK_L * math.cos(t * math.pi / 2) ** 0.7 if abs(t) < 1 else 0.0
            row = []
            for m in range(M + 1):
                w = m / M
                row.append(bm.verts.new((x0 + long * w, y0 * (1 + 0.03 * w), 0.012 + z - (0.05 * w * w + 0.11 * (y0 / CAP_R[1]) ** 2 * w) * long / PEAK_L)))
            grid.append(row)
        for i in range(N):
            for m in range(M):
                q = (grid[i][m], grid[i][m + 1], grid[i + 1][m + 1], grid[i + 1][m])
                if (grid[i][m].co - grid[i][m + 1].co).length < 1e-5 and (grid[i + 1][m].co - grid[i + 1][m + 1].co).length < 1e-5:
                    continue
                face(q[::-1] if flip else q, "own")
        if z == 0.0:
            rim = [g[M] for g in grid]
        else:
            for i in range(N):
                face((rim[i], grid[i][M], grid[i + 1][M], rim[i + 1]), "own")
    bmesh.ops.delete(bm, geom=[v for v in bm.verts if not v.link_faces], context="VERTS")
    bmesh.ops.remove_doubles(bm, verts=bm.verts[:], dist=1e-5)
    bmesh.ops.dissolve_degenerate(bm, dist=1e-5, edges=bm.edges[:])
    return pc


# Each piece: where his right hand holds it, where it stands on the floor
# (its foot), and its business end (the spout's tip) - its own frame.
PIECES = [
    ("bottle", bottle, (0, 0, 0), (0, 0, BOTTLE_FOOT), (0, 0, BOTTLE_TIP)),
    ("towel", towel, (0, 0, 0), (0, 0, -TOWEL_L), (0, 0, 0)),
    ("worn", worn, (0, 0, 0), (0, 0, -1.0), (0, 0, 0)),
    ("phone", phone, (0, 0, 0), (-PHONE_L / 2, 0, 0), (PHONE_L / 2, 0, 0)),
    ("cards", cards, (0, 0, 0), (FAN_AT, 0, 0), (FAN_AT + CARD_L, 0, 0)),
    ("board", board, (0, 0, 0), (-BOARD_L / 2, 0, 0), (BOARD_L / 2, 0, 0)),
    ("cap", cap, (0, 0, 0), (-CAP_R[0], 0, 0), (CAP_R[0] + PEAK_L, 0, 0)),
    ("capBack", lambda: cap(back=True), (0, 0, 0), (-CAP_R[0], 0, 0), (0, 0, 0)),
]


def objects():
    out = []
    for i, (name, make, grip, foot, tip) in enumerate(PIECES):
        if ONLY and name not in ONLY:
            continue
        pc = make()
        pc.bm.normal_update()
        me = bpy.data.meshes.new(pc.name)
        pc.bm.to_mesh(me)
        pc.bm.free()
        ob = bpy.data.objects.new(pc.name, me)
        ob.location = (i * 6.0, 0, 3.0)
        scene.collection.objects.link(ob)
        me.set_sharp_from_angle(angle=math.radians(50))
        out.append((ob, grip, foot, tip))
    return out


MAT_OBJS = []
for name, alb, rough, metal in MATS:
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(alb)
    b.inputs["Roughness"].default_value = rough
    b.inputs["Metallic"].default_value = metal
    MAT_OBJS.append(m)

OBJS = objects()
for ob, *_ in OBJS:
    for m in MAT_OBJS:
        ob.data.materials.append(m)
    tris = sum(len(p.vertices) - 2 for p in ob.data.polygons)
    print(ob.name, len(ob.data.vertices), "verts", tris, "tris")

world = bpy.data.worlds.new("world")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.05, 0.05, 0.055, 1)
world.node_tree.nodes["Background"].inputs["Strength"].default_value = 1.0
scene.world = world
world.light_settings.distance = 0.4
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
    add_light("key", "AREA", (6, -14, 22), (6, 0, 2), 30000, 12)
    add_light("fill", "AREA", (6, 14, 10), (6, 0, 2), 6000, 10)
    scene.cycles.samples = int(os.environ.get("SAMPLES", "64"))
    scene.cycles.use_denoising = True
    scene.render.resolution_x = 700
    scene.render.resolution_y = 700
    for ob, *_ in OBJS:
        c = bpy.data.cameras.new("c" + ob.name)
        c.angle = math.radians(30)
        co = bpy.data.objects.new("c" + ob.name, c)
        mid = ob.location + Vector((0, 0, -0.65 if ob.name == "towel" else 0.0))
        co.location = mid + Vector((3.2, -2.2, 1.0)) * (1.2 if ob.name == "towel" else 0.7)
        d = mid - co.location
        co.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
        scene.collection.objects.link(co)
        scene.camera = co
        scene.render.filepath = os.path.join(OUT, f"held-{ob.name}.png")
        bpy.ops.render.render(write_still=True)
        print("rendered", ob.name)


# ---- THE GAME'S (EXPORT) -------------------------------------------------------
#
# How much of the light from all round each corner of each face the rest of
# its piece leaves it: Cycles' ambient occlusion, baked onto the corners. The
# file as gear.py's (see gear.ts), none of it with a floor round it.
# (Cards stacked in a fan hide each other's corners, where the light is
# kept: their faces, between, left as lit as the open air. And the lines
# on the board, its face.)
OPEN_AIR = {"cards": 0.92, "board": 0.95}


def bake_ao(ob):
    me = ob.data
    if ob.name in OPEN_AIR:
        return np.full(len(me.loops), OPEN_AIR[ob.name], dtype=np.float32)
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


def kept(path):
    """The pieces of a file as it has them, but those built again: name,
    where it is held and stands, its points and its faces' corners in them."""
    d = open(path, "rb").read()
    _, _, n, points, indices, unit = struct.unpack_from("<4sIIIIf", d, 0)
    assert unit == 1 / 1024
    at = 24
    rows = []
    for _ in range(n):
        rows.append(struct.unpack_from("<16sIIII9f", d, at))
        at += 68
    pts = [d[at + 12 * i : at + 12 * i + 12] for i in range(points)]
    idx = np.frombuffer(d, "<u2", indices, at + 12 * points)
    out = []
    for name, first, count, _, fcount, *v in rows:
        assert fcount == 0
        name = name.rstrip(b"\0").decode()
        if name in ONLY:
            continue
        own, corners = np.unique(idx[first : first + count], return_inverse=True)
        out.append((name, v, [pts[i] for i in own], corners))
    return out


def export(path):
    old = kept(KEEP) if ONLY else []
    scene.cycles.samples = SAMPLES
    POS = 1024.0
    pts, idx, table = [], [], []
    for ob, grip, foot, tip in OBJS:
        ao = bake_ao(ob)
        me = ob.data
        me.calc_loop_triangles()
        cn = me.corner_normals
        index = {}
        first = len(idx)
        for tri in me.loop_triangles:
            mid = me.polygons[tri.polygon_index].material_index
            for li in tri.loops:
                vi = me.loops[li].vertex_index
                n = cn[li].vector
                a = int(round(255 * max(0.0, min(1.0, ao[li]))))
                k = (vi, round(n.x, 3), round(n.y, 3), round(n.z, 3), mid, a // 4)
                if k not in index:
                    index[k] = len(pts)
                    co = me.vertices[vi].co
                    pts.append((co.x, co.y, co.z, mid, a, n.x, n.y, n.z))
                idx.append(index[k])
        count = len(idx) - first
        table.append((ob.name, first, count, len(idx), 0, grip, foot, tip))
        print(ob.name, "tris", count // 3)
    # (Those kept go first, as they were.)
    before = b"".join(b"".join(q) for _, _, q, _ in old)
    held, corners, n0 = [], [], 0
    for name, v, q, c in old:
        held.append((name, len(corners), len(c), v))
        corners += [int(x) + n0 for x in c]
        n0 += len(q)
    idx = corners + [i + n0 for i in idx]
    table = [(name, first, count, len(idx), 0, v[:3], v[3:6], v[6:]) for name, first, count, v in held] + [
        (name, first + len(corners), count, len(idx), 0, grip, foot, tip) for name, first, count, _, _, grip, foot, tip in table
    ]
    p = np.array([q[:3] for q in pts]) * POS
    assert np.abs(p).max() < 32767, "too big for its units"
    assert n0 + len(pts) < 65536
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIIf", b"GEAR", 1, len(table), n0 + len(pts), len(idx), 1 / POS))
        for name, first, count, ffirst, fcount, grip, foot, tip in table:
            f.write(struct.pack("<16sIIII9f", name.encode()[:16], first, count, ffirst, fcount, *grip, *foot, *tip))
        rec = np.zeros(len(pts), dtype=[("p", "<i2", 3), ("m", "u1"), ("a", "u1"), ("n", "i1", 3), ("pad", "i1")])
        rec["p"] = p.round()
        rec["m"] = [q[3] for q in pts]
        rec["a"] = [q[4] for q in pts]
        rec["n"] = np.clip(np.round(np.array([q[5:8] for q in pts]) * 127), -127, 127)
        f.write(before)
        f.write(rec.tobytes())
        ia = np.array(idx, dtype="<u2")
        f.write(ia.tobytes())
        if ia.nbytes % 4:
            f.write(b"\0\0")
    print("wrote", path, "points", n0 + len(pts), "tris", len(idx) // 3, "bytes", os.path.getsize(path))


if EXPORT:
    export(EXPORT)
