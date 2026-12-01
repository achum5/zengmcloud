# A TOOL, not part of the game (a pilot): the whole bowl of an NBA arena
# built in Blender - the lower bowl's rows with their aisles and tunnels,
# two levels of suites with a ribbon board along the front of each, the
# upper deck, the catwalk ring of court lights and the roof trusses - lit
# the way a building is on a game night, the fans in their seats, and
# rendered from the game's own cameras.
#
#   blender -b --factory-startup --python tools/court3d-arena/bowl.py -- \
#     <assets dir> <out dir> [cams,...] [scale] [samples]
#
# (The assets: the game's cameras, the stands' boards, the court and an
# atlas of the fans, pulled from a game in the browser. Lights from the
# environment: COURT_POWER, HOUSE_POWER, EXPOSURE, CONCOURSE, TUNNEL,
# STEP, TWALL.)
#
# Feet. Built in the game's frame (x along the court from the left
# baseline, y across it from the far sideline, z up) and written into
# Blender's with y turned round (the game's frame is left-handed).
import json
import math
import os
import random
import sys

import bpy
import numpy as np
from mathutils import Matrix, Vector

argv = sys.argv[sys.argv.index("--") + 1 :]
ASSETS = argv[0]
OUT = argv[1]
CAMS = argv[2].split(",") if len(argv) > 2 and argv[2] else []
SCALE = float(argv[3]) if len(argv) > 3 else 2
SAMPLES = int(argv[4]) if len(argv) > 4 else 64
# EXPORT=<file>: no pictures - the bowl's shell, its light baked into it
# and the seats, written for the game (see export_bowl and bowlGl.ts).
EXPORT = os.environ.get("EXPORT")
os.makedirs(OUT, exist_ok=True)
_info = os.path.join(ASSETS, "info.json")
INFO = json.load(open(_info)) if os.path.exists(_info) else {"apron": "#1d2a44"}
rng = random.Random(7)

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

COURT_W = 94.0
# The front of the stands all the way round: the LED wall behind the far
# sideline (y -12), the near one (62), and behind each baseline (13 back).
X0, X1, Y0, Y1 = -13.0, COURT_W + 13.0, -12.0, 62.0
RC = 8.0


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    # sRGB to linear.
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


# THE PATH round the front of the stands: straight along each side and
# end, round each corner. u is the distance along it (from the far left
# corner's end, along the far side); every point has its way out from the
# floor.
SEGS = []  # (kind, length, data)
SEGS.append(("line", X1 - X0 - 2 * RC, ((X0 + RC, Y0), (1, 0))))
SEGS.append(("arc", RC * math.pi / 2, ((X1 - RC, Y0 + RC), -math.pi / 2)))
SEGS.append(("line", Y1 - Y0 - 2 * RC, ((X1, Y0 + RC), (0, 1))))
SEGS.append(("arc", RC * math.pi / 2, ((X1 - RC, Y1 - RC), 0.0)))
SEGS.append(("line", X1 - X0 - 2 * RC, ((X1 - RC, Y1), (-1, 0))))
SEGS.append(("arc", RC * math.pi / 2, ((X0 + RC, Y1 - RC), math.pi / 2)))
SEGS.append(("line", Y1 - Y0 - 2 * RC, ((X0, Y1 - RC), (0, -1))))
SEGS.append(("arc", RC * math.pi / 2, ((X0 + RC, Y0 + RC), math.pi)))
SEG_U = []
_u = 0.0
for s in SEGS:
    SEG_U.append(_u)
    _u += s[1]
L = _u


def base(u):
    u = u % L
    for i, s in enumerate(SEGS):
        u0 = SEG_U[i]
        if u < u0 + s[1] or i == len(SEGS) - 1:
            t = u - u0
            if s[0] == "line":
                (px, py), (dx, dy) = s[2]
                return (px + dx * t, py + dy * t), (dy, -dx), False
            (cx, cy), a0 = s[2]
            a = a0 + t / RC
            n = (math.cos(a), math.sin(a))
            return (cx + RC * n[0], cy + RC * n[1]), n, True


def P(u, d, z):
    (px, py), (nx, ny), _ = base(u)
    return (px + nx * d, py + ny * d, z)


def corner_us():
    out = []
    for i, s in enumerate(SEGS):
        if s[0] == "arc":
            for k in range(1, 12):
                out.append(SEG_U[i] + s[1] * k / 12)
    return out


def u_of_x_far(x):
    return x - (X0 + RC)


def u_of_x_near(x):
    return SEG_U[4] + (X1 - RC - x)


def u_of_y_left(y):
    return SEG_U[6] + (Y1 - RC - y)


def u_of_y_right(y):
    return SEG_U[2] + (y - (Y0 + RC))


# Aisles: round the floor every section (26 ft or so along the sides,
# either side of the middle), and one down the middle of each corner.
AISLES = []
for x in (8, 34, 60, 86):
    AISLES += [u_of_x_far(x), u_of_x_near(x)]
for y in (0, 25, 50):
    AISLES += [u_of_y_left(y), u_of_y_right(y)]
for i, s in enumerate(SEGS):
    if s[0] == "arc":
        AISLES.append(SEG_U[i] + s[1] / 2)
AISLES.sort()
AW = 3.4
# Tunnels into the lower bowl, each on an aisle.
TUNNELS = [u_of_x_far(8), u_of_x_far(86), u_of_x_near(8), u_of_x_near(86), u_of_y_left(25), u_of_y_right(25)]
TW = 9.0

# THE LOWER BOWL: the LED wall, then the rows.
WALL_H = 3.6
CAP = 0.9
LR = 20
RD = 2.85
D = [CAP + r * RD for r in range(LR + 1)]
Z = [1.9]
for r in range(1, LR):
    Z.append(Z[-1] + 1.12 + 0.034 * r)
ZW = Z[-1] + 1.4  # the walkway round the top of it
T_ROW0, T_ROW1 = 8, 13  # a tunnel comes up through these rows
# THE SUITES: two levels, each a ribbon board along the slab over it.
DB = D[LR] + 5.0  # the front of the balconies
SUITE_DEPTH = 14.0
SUITE_W = 15.5


def suite_level(zb):
    za = zb + 1.0
    zb2 = za + 1.4
    return {"zb": zb, "za": za, "zb2": zb2, "dg": DB + 6.5, "zc": zb2 + 9.5}


SL1 = suite_level(ZW)
SL2 = suite_level(SL1["zc"] + 4.2)
ZU = SL2["zc"] + 4.2
# THE UPPER DECK.
UR = 18
URD = 2.75
UD = [DB + 0.8 + r * URD for r in range(UR + 1)]
UZ = [ZU + 1.0]
for r in range(1, UR):
    UZ.append(UZ[-1] + 1.75 + 0.02 * r)
ZROOF = UZ[-1] + 36

print("lower top", round(Z[-1], 1), "suites", round(SL1["zb"], 1), round(SL2["zb"], 1), "upper", round(ZU, 1), round(UZ[-1], 1), "path", round(L, 1))


# MESHES, gathered by material.
class Acc:
    def __init__(self):
        self.v = []
        self.f = []
        self.uv = []

    def poly(self, pts, uvs=None):
        i = len(self.v)
        self.v += pts
        self.f.append(list(range(i, i + len(pts))))
        self.uv += uvs or [(0, 0)] * len(pts)


ACC = {}


def acc(name):
    if name not in ACC:
        ACC[name] = Acc()
    return ACC[name]


def to_blender(name, a, mat):
    me = bpy.data.meshes.new(name)
    verts = [(x, -y, z) for (x, y, z) in a.v]
    faces = [list(reversed(f)) for f in a.f]
    me.from_pydata(verts, [], faces)
    uvl = me.uv_layers.new(name="uv")
    # Corners in the reversed order.
    flat = []
    for f in a.f:
        for vi in reversed(f):
            flat += a.uv[vi]
    uvl.data.foreach_set("uv", flat)
    me.materials.append(mat)
    ob = bpy.data.objects.new(name, me)
    scene.collection.objects.link(ob)
    return ob


# MATERIALS.
def mat_diffuse(name, color, rough=1.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = color
    b.inputs["Roughness"].default_value = rough
    b.inputs["Specular IOR Level"].default_value = 0.0
    return m


def mat_emit(name, color, strength):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    e = nt.nodes.new("ShaderNodeEmission")
    e.inputs["Color"].default_value = color
    e.inputs["Strength"].default_value = strength
    nt.links.new(e.outputs[0], o.inputs[0])
    return m


def mat_image_emit(name, path, strength, closest=True):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    e = nt.nodes.new("ShaderNodeEmission")
    t = nt.nodes.new("ShaderNodeTexImage")
    t.image = bpy.data.images.load(path)
    t.interpolation = "Closest" if closest else "Linear"
    t.extension = "EXTEND"
    e.inputs["Strength"].default_value = strength
    nt.links.new(t.outputs["Color"], e.inputs["Color"])
    nt.links.new(e.outputs[0], o.inputs[0])
    return m


def mat_image_diffuse(name, path, closest=True, alpha=False):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    d = nt.nodes.new("ShaderNodeBsdfDiffuse")
    t = nt.nodes.new("ShaderNodeTexImage")
    t.image = bpy.data.images.load(path)
    t.interpolation = "Closest" if closest else "Linear"
    t.extension = "EXTEND"
    nt.links.new(t.outputs["Color"], d.inputs["Color"])
    if alpha:
        tr = nt.nodes.new("ShaderNodeBsdfTransparent")
        mx = nt.nodes.new("ShaderNodeMixShader")
        nt.links.new(t.outputs["Alpha"], mx.inputs["Fac"])
        nt.links.new(tr.outputs[0], mx.inputs[1])
        nt.links.new(d.outputs[0], mx.inputs[2])
        nt.links.new(mx.outputs[0], o.inputs[0])
    else:
        nt.links.new(d.outputs[0], o.inputs[0])
    return m


def mat_glass(name, color=(0.6, 0.7, 0.75, 1), strength=0.12):
    # A pane: mostly see-through, a little of the room's light in it.
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new("ShaderNodeOutputMaterial")
    tr = nt.nodes.new("ShaderNodeBsdfTransparent")
    tr.inputs["Color"].default_value = (0.82, 0.86, 0.88, 1)
    d = nt.nodes.new("ShaderNodeBsdfDiffuse")
    d.inputs["Color"].default_value = color
    mx = nt.nodes.new("ShaderNodeMixShader")
    mx.inputs["Fac"].default_value = strength
    nt.links.new(tr.outputs[0], mx.inputs[1])
    nt.links.new(d.outputs[0], mx.inputs[2])
    nt.links.new(mx.outputs[0], o.inputs[0])
    return m


APRON = INFO["apron"]
MATS = {
    "concrete": mat_diffuse("concrete", hexrgb("#3a3b40")),
    "tread": mat_diffuse("tread", hexrgb("#2b2c31")),
    "riser": mat_diffuse("riser", hexrgb("#1c1d21")),
    "black": mat_diffuse("black", hexrgb("#0d0e11")),
    "fascia": mat_diffuse("fascia", hexrgb("#15161a")),
    "seat": mat_diffuse("seat", hexrgb("#24262c"), 0.7),
    "suiteWall": mat_diffuse("suiteWall", hexrgb("#b89a74")),
    "suiteFloor": mat_diffuse("suiteFloor", hexrgb("#6a5847")),
    "suiteCeil": mat_diffuse("suiteCeil", hexrgb("#d8d0c4")),
    "suiteLight": mat_emit("suiteLight", (1.0, 0.72, 0.45, 1), float(os.environ.get("SUITE_POWER", "2.0"))),
    "suiteAccent": mat_diffuse("suiteAccent", hexrgb("#7a2b25")),
    "counter": mat_diffuse("counter", hexrgb("#3b2a20")),
    "counterTop": mat_diffuse("counterTop", hexrgb("#cfc8bb")),
    "tv": mat_emit("tv", (0.45, 0.58, 0.8, 1), float(os.environ.get("TV", "0.4"))),
    "mullion": mat_diffuse("mullion", hexrgb("#1a1b1f")),
    "glass": mat_glass("glass"),
    "rail": mat_glass("rail", strength=0.2),
    "floor": mat_diffuse("floor", hexrgb("#241e18")),
    "apron": mat_diffuse("apron", hexrgb(APRON)),
    "stepLight": mat_emit("stepLight", (1.0, 0.78, 0.5, 1), float(os.environ.get("STEP", "1.0"))),
    "tunnelLight": mat_emit("tunnelLight", (1.0, 0.8, 0.6, 1), float(os.environ.get("TUNNEL", "0.6"))),
    "concourse": mat_emit("concourse", (1.0, 0.8, 0.58, 1), float(os.environ.get("CONCOURSE", "0.35"))),
    "tunnelWall": mat_diffuse("tunnelWall", hexrgb(os.environ.get("TWALL", "#24221f"))),
    "roof": mat_diffuse("roof", hexrgb("#08080a")),
    "steel": mat_diffuse("steel", hexrgb("#2c2e33")),
    "fixture": mat_emit("fixture", (1.0, 0.97, 0.92, 1), 60.0),
    "portal": mat_emit("portal", (1.0, 0.82, 0.62, 1), float(os.environ.get("PORTAL", "0.8"))),
    "banner0": mat_diffuse("banner0", hexrgb("#1f2a44")),
    "banner1": mat_diffuse("banner1", hexrgb("#1aa39a")),
}
for k in ("ribbon", "wall", "end", "court"):
    p = os.path.join(ASSETS, k + ".png")
    if os.path.exists(p):
        if k == "court":
            MATS[k] = mat_image_diffuse(k, p, closest=True)
        else:
            MATS[k] = mat_image_emit(k, p, 2.2)
MATS["seatm"] = MATS["seat"]
if EXPORT:
    # (The boards lit, for the light they throw on what is round them.)
    MATS["ribbon"] = mat_emit("ribbon", (0.55, 0.6, 0.75, 1), 1.0)
    MATS["wall"] = mat_emit("wall", (0.55, 0.6, 0.75, 1), 1.0)
else:
    MATS["fans"] = mat_image_diffuse("fans", os.path.join(ASSETS, "atlas.png"), closest=True, alpha=True)


def band(name, us, d0, z0, d1, z1, period=None):
    # A strip along the path: from (d0, z0) to (d1, z1) in section, at
    # each of the us - a picture laid along it once every `period` feet,
    # its middle at the middle of the far side and its ends meeting out
    # of sight, behind the near side (see board_u).
    a = acc(name)
    for i in range(len(us) - 1):
        ua, ub = us[i], us[i + 1]
        pts = [P(ua, d0, z0), P(ub, d0, z0), P(ub, d1, z1), P(ua, d1, z1)]
        uvs = None
        if period:
            ta = board_u(ua)
            tb = ta + (ub - ua)
            k = math.floor(ta / period + 1e-9)
            s0, s1 = ta / period - k, tb / period - k
            uvs = [(s0, 0), (s1, 0), (s1, 1), (s0, 1)]
        a.poly(pts, uvs)


def samples(u0, u1, step=4.0, extra=()):
    pts = {u0, u1}
    n = max(1, int(math.ceil((u1 - u0) / step)))
    for k in range(n + 1):
        pts.add(u0 + (u1 - u0) * k / n)
    for c in corner_us() + [s for s in SEG_U] + list(extra):
        if u0 < c < u1:
            pts.add(c)
    return sorted(pts)


# The boards' pictures (the game's LED wall and ribbon, each 174 ft of it -
# see arena.ts LED_WALL), laid round from behind the middle of the near
# side, so the middle of each is at the middle of the far side.
BOARD_P = 174.0
BOARD_SEAM = u_of_x_near(COURT_W / 2)
BOARD_PHASE = BOARD_P / 2 - ((u_of_x_far(COURT_W / 2) - BOARD_SEAM) % L)


def board_u(u):
    # (A strip's quads each start at one of the samples - the seam among
    # them - so none runs over it.)
    return (u - BOARD_SEAM) % L + BOARD_PHASE


BOARD_CUTS = [BOARD_SEAM] + [
    (BOARD_SEAM + k * BOARD_P - BOARD_PHASE) % L for k in range(-3, 4) if 0 < k * BOARD_P - BOARD_PHASE < L
]
ALL = samples(0, L, 4.0)
WALL_ALL = samples(0, L, 4.0, extra=BOARD_CUTS)
RIB_ALL = WALL_ALL


def cut(us, holes):
    # The us split round holes (u, half width): the runs between them.
    pts = set(us)
    for c, hw in holes:
        pts.add(c - hw)
        pts.add(c + hw)
    pts = sorted(p for p in pts if us[0] <= p <= us[-1])
    inside = lambda m: any(c - hw < m < c + hw for c, hw in holes)
    runs, run = [], [pts[0]]
    for a, b in zip(pts, pts[1:]):
        if inside((a + b) / 2):
            if len(run) > 1:
                runs.append(run)
            run = [b]
        else:
            run.append(b)
    if len(run) > 1:
        runs.append(run)
    return runs


# ---- The lower bowl ----
# The LED wall and its cap.
band("wall", WALL_ALL, 0, 0.0, 0, WALL_H, period=BOARD_P)
band("black", ALL, 0, WALL_H, CAP, WALL_H)
band("riser", ALL, CAP, WALL_H, CAP, Z[0])
tunnel_holes = [(t, TW / 2) for t in TUNNELS]
for r in range(LR):
    holes = tunnel_holes if T_ROW0 <= r < T_ROW1 else []
    runs = cut(ALL, holes) if holes else [ALL]
    for run in runs:
        band("tread", run, D[r], Z[r], D[r + 1], Z[r])
        if r + 1 < LR:
            band("riser", run, D[r + 1], Z[r], D[r + 1], Z[r + 1])
# The riser up to the walkway, its glass rail, the walkway.
band("riser", ALL, D[LR], Z[-1], D[LR], ZW)
band("rail", ALL, D[LR], ZW, D[LR], ZW + 3.0)
band("concrete", ALL, D[LR], ZW, DB, ZW)


# The tunnels: a trench up through rows 8-12, under the rows over it to
# the lit concourse.
def side_poly(name, u, pts_dz):
    acc(name).poly([P(u, d, z) for d, z in pts_dz])


ZT = Z[T_ROW0 - 1]
DT0 = D[T_ROW0]
DT1 = D[T_ROW1]
DBACK = DT1 + 14
ZCEIL = Z[T_ROW1] - 0.5
for t in TUNNELS:
    us = [t - TW / 2, t + TW / 2]
    band("tunnelFloor", us, DT0, ZT, DBACK, ZT)
    band("tunnelWall", us, DT1, ZCEIL, DBACK, ZCEIL)
    band("concourse", us, DBACK, ZT, DBACK, ZCEIL)
    for s in us:
        for r in range(T_ROW0, T_ROW1):
            side_poly("tunnelWall", s, [(D[r], ZT), (D[r + 1], ZT), (D[r + 1], Z[r]), (D[r], Z[r])])
            # (A dark handrail along its side - glass here, stacked row on
            # row and lit side-on, went white.)
            side_poly("riser", s, [(D[r], Z[r] + 2.9), (D[r + 1], Z[r] + 2.9), (D[r + 1], Z[r] + 3.2), (D[r], Z[r] + 3.2)])
        side_poly("tunnelWall", s, [(DT1, ZT), (DBACK, ZT), (DBACK, ZCEIL), (DT1, ZCEIL)])
    # Its face over the mouth: the riser of row 13 down to the ceiling.
    band("riser", us, DT1, ZCEIL, DT1, Z[T_ROW1])
    # A light strip down its ceiling.
    band("tunnelLight", [t - 0.6, t + 0.6], DT1 + 4, ZCEIL - 0.05, DBACK - 1, ZCEIL - 0.05)
acc("tunnelFloor")
MATS["tunnelFloor"] = MATS["concrete"]


# Aisles: a step halfway up each row, and a light on each step.
def arc_us(u, hw):
    return [u - hw, u + hw]


for a in AISLES:
    for r in range(LR - 1):
        if T_ROW0 <= r < T_ROW1 and any(abs(a - t) < TW for t in TUNNELS):
            continue
        rise = Z[r + 1] - Z[r]
        dm = D[r] + RD * 0.5 + 0.2
        us = arc_us(a, AW / 2)
        band("concrete", us, dm, Z[r] + rise / 2, D[r + 1], Z[r] + rise / 2)
        band("riser", us, dm, Z[r], dm, Z[r] + rise / 2)
        band("stepLight", [a - 0.2, a + 0.2], dm - 0.02, Z[r] + 0.05, dm - 0.02, Z[r] + 0.25)
        band("stepLight", [a - 0.2, a + 0.2], D[r + 1] - 0.02, Z[r] + rise / 2 + 0.05, D[r + 1] - 0.02, Z[r] + rise / 2 + 0.25)


# ---- The suites ----
# Along a row as far out as `d`: each u, how far along it is there (feet) -
# round the corners a foot of u is many feet of a row far back.
_US = np.arange(0.0, L + 0.25, 0.25)


def run_at(d):
    pts = np.array([P(u, d, 0)[:2] for u in _US])
    s = np.concatenate([[0.0], np.cumsum(np.hypot(*(pts[1:] - pts[:-1]).T))])
    return s


def u_at(run, s):
    return float(np.interp(s, run, _US))


def feet_to_u(u, d, ft):
    # So many feet along a row as far out as d, at u, in u.
    a, b = P(u - 0.05, d, 0), P(u + 0.05, d, 0)
    return ft * 0.1 / max(1e-6, math.hypot(b[0] - a[0], b[1] - a[1]))


def strip(name, run, s0, s1, d0, z0, d1, z1):
    # A band from s0 to s1 feet along a row (`run` at its depth): its
    # points every 4 feet and at the corners' samples.
    u0, u1 = u_at(run, s0), u_at(run, s1)
    band(name, samples(u0, u1, 4.0), d0, z0, d1, z1)


def bands(name, us, d0, z0, d1, z1, n):
    # A band in n strips across it (its light baked at each, not only at
    # its edges).
    for k in range(n):
        a, b = k / n, (k + 1) / n
        band(name, us, d0 + (d1 - d0) * a, z0 + (z1 - z0) * a, d0 + (d1 - d0) * b, z0 + (z1 - z0) * b)


SUITE_ROOMS = []  # (upper level, s0, s1 along the glass, accent, lights)
SRNG = random.Random(11)
SUITE_LAMPS = []  # (x, y, z, how much of it is on)


def suites(sl, ribbon_mat):
    zb, za, zb2, dg, zc = sl["zb"], sl["za"], sl["zb2"], sl["dg"], sl["zc"]
    db = dg + SUITE_DEPTH
    # The balcony's front, its two rows of seats, the glass of the rooms.
    band("fascia", ALL, DB, zb, DB, za + 1.3)
    band("rail", ALL, DB, za + 1.3, DB, za + 3.6)
    band("tread", ALL, DB, za, DB + 3.0, za)
    band("riser", ALL, DB + 3.0, za, DB + 3.0, zb2)
    band("tread", ALL, DB + 3.0, zb2, dg, zb2)
    band("glass", ALL, dg, zb2, dg, zc)
    # Inside: the floor, the ceiling (each in strips, so the pools of the
    # lights over them show).
    # (A band out from the floor faces down, one up a wall faces away from
    # the floor: the room's floor, counter and walls are laid the other way,
    # to face into it, lit from in it.)
    bands("suiteFloor", ALL, db, zb2, dg, zb2, 4)
    bands("suiteCeil", ALL, dg, zc, db, zc, 4)
    # The slab over them, its soffit out over the balcony, and its face -
    # the ribbon board.
    band("fascia", ALL, DB, zc, dg, zc)
    band(ribbon_mat, RIB_ALL, DB, zc + 0.4, DB, zc + 3.8, period=BOARD_P)
    band("fascia", ALL, DB, zc, DB, zc + 0.4)
    band("fascia", ALL, DB, zc + 3.8, DB, zc + 4.2)
    # Each room as wide as a real one at the glass (round the corners
    # too): the walls between, frames up the glass, its back wall (a color
    # of its own in some), the counter along it and a TV over that, the
    # lights in its ceiling (a few rooms with only half of them on).
    glass = run_at(dg)
    back = run_at(db)
    n = max(1, int(round(glass[-1] / SUITE_W)))
    w = glass[-1] / n
    for k in range(n):
        s0, s1 = k * w, (k + 1) * w
        u0, u1 = u_at(glass, s0), u_at(glass, s1)
        side_poly("suiteWall", u0, [(dg, zb2), (db, zb2), (db, zc), (dg, zc)])
        strip("mullion", glass, s0 - 0.25, s0 + 0.25, dg - 0.05, zb2, dg - 0.05, zc)
        strip("mullion", glass, (s0 + s1) / 2 - 0.12, (s0 + s1) / 2 + 0.12, dg - 0.05, zb2, dg - 0.05, zc)
        # (The rail across the glass at the height of a hand.)
        strip("mullion", glass, s0, s1, dg - 0.06, zb2 + 3.4, dg - 0.06, zb2 + 3.6)
        accent = SRNG.random() < 0.22
        bands("suiteAccent" if accent else "suiteWall", samples(u0, u1, 4.0), db, zc, db, zb2, 3)
        # The counter along the back wall, 3.2 ft high, 2 deep; its top.
        b0, b1 = back[0] + (s0 / glass[-1]) * back[-1], back[0] + (s1 / glass[-1]) * back[-1]
        strip("counter", back, b0 + 1.0, b1 - 1.0, db - 2.0, zb2 + 3.2, db - 2.0, zb2)
        strip("counterTop", back, b0 + 1.0, b1 - 1.0, db, zb2 + 3.2, db - 2.0, zb2 + 3.2)
        # The TV over it.
        bm = (b0 + b1) / 2
        strip("tv", back, bm - 1.9, bm + 1.9, db - 0.06, zb2 + 7.0, db - 0.06, zb2 + 4.9)
        # Its lights: two rows of downlights.
        half = SRNG.random() < 0.12
        lit = 0
        for row, dd in enumerate((dg + 3.5, dg + 8.5)):
            for j in range(4):
                if half and (j + row) % 2:
                    continue
                uc = u_at(glass, s0 + w * (j + 0.5) / 4)
                du = feet_to_u(uc, dd, 0.35)
                band("suiteLight", [uc - du, uc + du], dd - 0.35, zc - 0.05, dd + 0.35, zc - 0.05)
                lit += 1
        SUITE_ROOMS.append((sl is SL2, s0, s1, accent, lit))
        # (For the bake: the light of its downlights, a panel under its
        # ceiling shining down.)
        um = u_at(glass, (s0 + s1) / 2)
        x, y, _ = P(um, dg + SUITE_DEPTH / 2, 0)
        SUITE_LAMPS.append((x, y, zc - 0.3, lit / 8, None))
        # And the lights washing its back wall, from over the glass.
        x, y, _ = P(um, dg + 1.5, 0)
        SUITE_LAMPS.append((x, y, zc - 0.4, lit / 8, P(um, db, zb2 + 4.0)))
    # Seats for both balcony rows (fans placed with the rest).
    return [(DB + 3.0, za, "balA"), (dg, zb2, "balB")]


bal1 = suites(SL1, "ribbon")
bal2 = suites(SL2, "ribbon")

# ---- The upper deck ----
band("fascia", ALL, DB, ZU, DB, ZU + 1.6)
band("rail", ALL, DB, ZU + 1.6, DB, ZU + 4.2)
band("tread", ALL, DB, ZU, UD[0], ZU)
band("riser", ALL, UD[0], ZU, UD[0], UZ[0])
for r in range(UR):
    band("tread", ALL, UD[r], UZ[r], UD[r + 1], UZ[r])
    if r + 1 < UR:
        band("riser", ALL, UD[r + 1], UZ[r], UD[r + 1], UZ[r + 1])
# The back wall, lit doorways at the top of each aisle out to the concourse.
DTOP = UD[UR]
band("black", ALL, DTOP, UZ[-1], DTOP, UZ[-1] + 14)
band("black", ALL, DTOP, UZ[-1] + 14, DTOP + 30, ZROOF)
for a in AISLES:
    band("portal", [a - 2.5, a + 2.5], DTOP - 0.05, UZ[-1], DTOP - 0.05, UZ[-1] + 7.5)
for a in AISLES:
    for r in range(UR - 1):
        rise = UZ[r + 1] - UZ[r]
        dm = UD[r] + URD * 0.5 + 0.2
        us = arc_us(a, AW / 2)
        band("concrete", us, dm, UZ[r] + rise / 2, UD[r + 1], UZ[r] + rise / 2)
        band("riser", us, dm, UZ[r], dm, UZ[r] + rise / 2)
        band("stepLight", [a - 0.2, a + 0.2], dm - 0.02, UZ[r] + 0.05, dm - 0.02, UZ[r] + 0.25)

# ---- The floor ----
# (Not for the game, which has its own.)
F = acc("floor" if not EXPORT else "_floor")
F.poly([(-300, -300, -0.02), (400, -300, -0.02), (400, 400, -0.02), (-300, 400, -0.02)])
# The apron: the court's color out to the stands, round at the corners.
AP = acc("apron" if not EXPORT else "_apron")
ring = [P(u, 0, -0.005) for u in samples(0, L, 2.0)[:-1]]
cxy = ((X0 + X1) / 2, (Y0 + Y1) / 2, -0.005)
for i in range(len(ring)):
    AP.poly([cxy, ring[i], ring[(i + 1) % len(ring)]])
# The court picture, where the game lays it (it draws it over this too).
C = acc("court" if not EXPORT else "_court")
C.poly(
    [(-5, -2.5, 0.0), (99, -2.5, 0.0), (99, 52.5, 0.0), (-5, 52.5, 0.0)],
    [(0, 1), (1, 1), (1, 0), (0, 0)],
)

# ---- The roof: trusses across the building, the catwalk ring of court
# lights, banners ----
BX0, BX1 = X0 - DTOP - 30, X1 + DTOP + 30
BY0, BY1 = Y0 - DTOP - 30, Y1 + DTOP + 30
acc("roof").poly([(BX0, BY0, ZROOF), (BX1, BY0, ZROOF), (BX1, BY1, ZROOF), (BX0, BY1, ZROOF)])


def beam(name, a, b, w, h):
    a, b = Vector(a), Vector(b)
    ax = (b - a).normalized()
    up = Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))
    s = ax.cross(up).normalized() * (w / 2)
    t = s.cross(ax).normalized() * (h / 2)
    c = [a - s - t, a + s - t, a + s + t, a - s + t]
    e = [b - s - t, b + s - t, b + s + t, b - s + t]
    A = acc(name)
    for i in range(4):
        j = (i + 1) % 4
        A.poly([tuple(c[i]), tuple(c[j]), tuple(e[j]), tuple(e[i])])


for x in np.arange(-110, 210, 34):
    top, bot = ZROOF - 2, ZROOF - 14
    beam("steel", (x, BY0 + 10, top), (x, BY1 - 10, top), 1.4, 1.4)
    beam("steel", (x, BY0 + 10, bot), (x, BY1 - 10, bot), 1.4, 1.4)
    ys = np.arange(BY0 + 10, BY1 - 10, 12)
    for i, y in enumerate(ys[:-1]):
        z0, z1 = (top, bot) if i % 2 else (bot, top)
        beam("steel", (x, y, z0), (x, ys[i + 1], z1), 0.6, 0.6)
# The catwalk: a ring of grating over the floor, the court lights under it.
CZ = 98.0
CW_X0, CW_X1, CW_Y0, CW_Y1 = -22.0, COURT_W + 22.0, -26.0, 76.0
for (xa, ya), (xb, yb) in [
    ((CW_X0, CW_Y0), (CW_X1, CW_Y0)),
    ((CW_X1, CW_Y0), (CW_X1, CW_Y1)),
    ((CW_X1, CW_Y1), (CW_X0, CW_Y1)),
    ((CW_X0, CW_Y1), (CW_X0, CW_Y0)),
]:
    beam("steel", (xa, ya, CZ), (xb, yb, CZ), 4.0, 0.5)
    beam("steel", (xa, ya, CZ + 3.5), (xb, yb, CZ + 3.5), 0.3, 0.3)
LIGHTS = []
for (xa, ya), (xb, yb) in [
    ((CW_X0, CW_Y0), (CW_X1, CW_Y0)),
    ((CW_X1, CW_Y0), (CW_X1, CW_Y1)),
    ((CW_X1, CW_Y1), (CW_X0, CW_Y1)),
    ((CW_X0, CW_Y1), (CW_X0, CW_Y0)),
]:
    n = int(math.hypot(xb - xa, yb - ya) / 9)
    for k in range(n):
        t = (k + 0.5) / n
        x, y = xa + (xb - xa) * t, ya + (yb - ya) * t
        LIGHTS.append((x, y, CZ - 1.2))
        A = acc("fixture")
        A.poly([(x - 0.7, y - 0.7, CZ - 1.6), (x + 0.7, y - 0.7, CZ - 1.6), (x + 0.7, y + 0.7, CZ - 1.6), (x - 0.7, y + 0.7, CZ - 1.6)])
        beam("steel", (x, y, CZ - 1.4), (x, y, CZ), 1.6, 1.6)
# Hanging from the trusses up the other end of the court from the board:
# the banners.
for i, y in enumerate(np.arange(-4, 56, 7.5)):
    x = -46.0
    A = acc("banner0" if i % 2 == 0 else "banner1")
    A.poly([(x, y, ZROOF - 16), (x, y + 5.5, ZROOF - 16), (x, y + 5.5, ZROOF - 30), (x, y, ZROOF - 30)])

# ---- Seats and fans ----
CELL = INFO.get("cell") or {"P": 16, "CW": 42, "CH": 54, "COLS": 1, "n": 1, "ybFromBottom": 0.3}
ATW = CELL["CW"] * CELL["COLS"]
ATH = CELL["CH"] * math.ceil(CELL["n"] / CELL["COLS"])
CELL_W = CELL["CW"] / CELL["P"]
CELL_H = CELL["CH"] / CELL["P"]
SEAT_W = 1.75
SEATS = []  # (x, y, z of the seat pan, facing (nx, ny))


def row_seats(d_back, z_tread, holes, kind):
    # Seats along the path at this offset, every SEAT_W along the row
    # (measured on the row itself, round the corners too), none in the
    # aisles or over a tunnel.
    step = 0.5
    us = np.arange(0, L, step)
    pts = [P(u, d_back, 0) for u in us]
    s = 0.0
    last = None
    acc_len = []
    for p in pts:
        if last is not None:
            s += math.hypot(p[0] - last[0], p[1] - last[1])
        acc_len.append(s)
        last = p
    total = acc_len[-1]
    n = int(total / SEAT_W)
    j = 0
    for k in range(n):
        target = (k + 0.5) * total / n
        while j < len(acc_len) - 1 and acc_len[j + 1] < target:
            j += 1
        u = us[j]
        if any(abs(((u - c + L / 2) % L) - L / 2) < hw for c, hw in holes):
            continue
        (px, py), (nx, ny), _ = base(u)
        SEATS.append((px + nx * d_back, py + ny * d_back, z_tread + 1.45, -nx, -ny, kind))


aisle_holes = [(a, AW / 2 + 0.6) for a in AISLES]
for r in range(LR):
    holes = list(aisle_holes)
    if T_ROW0 <= r < T_ROW1:
        holes += [(t, TW / 2 + 0.8) for t in TUNNELS]
    row_seats(D[r + 1] - 1.1, Z[r], holes, "lower")
for sl in (SL1, SL2):
    for d, z, kind in ((DB + 3.0 - 1.1, sl["za"], "bal"), (sl["dg"] - 1.1, sl["zb2"], "bal")):
        row_seats(d, z, aisle_holes, kind)
for r in range(UR):
    row_seats(UD[r + 1] - 1.1, UZ[r], aisle_holes, "upper")
print("seats", len(SEATS))

# THE SEAT, modeled (an arena's plastic seat, as the real refs have it):
# its shell's back leant back, its back behind it and its top; the pan, its front rolled down; at its right the standard down
# to the tread with the arm on top of it (each seat's right one its
# neighbour's left). Each face: its corners in feet along the row, out
# toward the floor and up from the pan, and the way it looks out. In the
# game each is drawn at every seat with its own light - as the bake left it
# on the seats here, over the light at their fans' chests (see
# export_bowl).
def seat_faces():
    YB, ZB, YT, ZT, TH, W = -0.42, 0.12, -0.62, 1.42, 0.07, 0.74
    out = [
        ([(-W, YB, ZB), (W, YB, ZB), (W, YT, ZT), (-W, YT, ZT)], (0, 1, 0.15)),
        ([(-W, YB - TH, ZB), (W, YB - TH, ZB), (W, YT - TH, ZT), (-W, YT - TH, ZT)], (0, -1, -0.15)),
        ([(-W, YT, ZT), (W, YT, ZT), (W, YT - TH, ZT), (-W, YT - TH, ZT)], (0, 0, 1)),
        ([(-0.72, YB, 0.0), (0.72, YB, 0.0), (0.72, 0.52, 0.04), (-0.72, 0.52, 0.04)], (0, 0, 1)),
        ([(-0.72, 0.52, 0.04), (0.72, 0.52, 0.04), (0.72, 0.58, -0.1), (-0.72, 0.58, -0.1)], (0, 1, 0.3)),
        ([(0.875, -0.5, -1.45), (0.875, 0.15, -1.45), (0.875, 0.15, 0.5), (0.875, -0.5, 0.5)], (1, 0, 0)),
        ([(0.82, -0.55, 0.56), (0.93, -0.55, 0.56), (0.93, 0.42, 0.56), (0.82, 0.42, 0.56)], (0, 0, 1)),
    ]
    # (Each wound to look out as it says, in the game's frame as to_blender
    # takes it: a seat facing along x, along the row y.)
    wound = []
    for pts, (oa, ob, oc) in out:
        w = [np.array((b, a, c)) for a, b, c in pts]
        n = np.cross(w[1] - w[0], w[2] - w[0])
        wound.append(pts if n.dot((ob, oa, oc)) > 0 else list(reversed(pts)))
    return wound


SEAT_FACES = seat_faces()
# (For the export: the seats, those past the near sideline's stands' front
# last - the game leaves them off for a camera up in them looking away.)
EXPORT_SEATS = [st for st in SEATS if st[1] <= Y1 + 0.5] + [st for st in SEATS if st[1] > Y1 + 0.5]
NEAR_SEATS = len(SEATS) - sum(1 for st in SEATS if st[1] <= Y1 + 0.5)
S = acc("seatm" if EXPORT else "seat")
for x, y, z, fx, fy, kind in EXPORT_SEATS if EXPORT else SEATS:
    # (fx, fy): the way he faces, toward the floor; (rx, ry) along the row.
    rx, ry = -fy, fx
    for pts in SEAT_FACES:
        S.poly([(x + rx * a + fx * b, y + ry * a + fy * b, z + c) for a, b, c in pts])

FILL = {"lower": 0.94, "bal": 0.7, "upper": 0.88}
FANS = []
if EXPORT:
    FILL = {"lower": 0.0, "bal": 0.0, "upper": 0.0}
for i, (x, y, z, fx, fy, kind) in enumerate(SEATS):
    if rng.random() < FILL[kind]:
        FANS.append((x + fx * 0.15 + (rng.random() - 0.5) * 0.3, y + fy * 0.15, z, rng.randrange(CELL["n"])))
# A few up in the suites, stood about behind the glass.
for sl in (SL1, SL2):
    u = 0.0
    while u < L and not EXPORT:
        if rng.random() < 0.6:
            for _ in range(rng.randrange(1, 4)):
                uu = u + rng.random() * SUITE_W
                d = sl["dg"] + 2 + rng.random() * 8
                x, y, _ = P(uu, d, 0)
                FANS.append((x, y, sl["zb2"] + 2.3, rng.randrange(CELL["n"])))
        u += SUITE_W
print("fans", len(FANS))

# ---- Build it ----
def split_near(a):
    """The faces past the near sideline's stands' front, and the rest."""
    far, near = Acc(), Acc()
    for f in a.f:
        cy = sum(a.v[i][1] for i in f) / len(f)
        (near if cy > Y1 + 0.5 else far).poly([a.v[i] for i in f], [a.uv[i] for i in f])
    return far, near


OBJ = {}
for name, a in ACC.items():
    if EXPORT and name.startswith("_"):
        continue
    m = MATS.get(name) or MATS.get("concrete")
    if EXPORT and name != "seatm":
        # (All the way round; the near side's its own, written last.)
        far, near = split_near(a)
        OBJ[name] = to_blender(name, far, m)
        if near.f:
            OBJ[name + ".near"] = to_blender(name + ".near", near, m)
    else:
        OBJ[name] = to_blender(name, a, m)

# The fans: one quad each, turned to face the camera (see aim_fans).
if not EXPORT:
    fan_me = bpy.data.meshes.new("fans")
    nF = len(FANS)
    fan_me.vertices.add(nF * 4)
    fan_me.loops.add(nF * 4)
    fan_me.polygons.add(nF)
    fan_me.polygons.foreach_set("loop_start", np.arange(0, nF * 4, 4, dtype=np.int32))
    fan_me.polygons.foreach_set("loop_total", np.full(nF, 4, dtype=np.int32))
    fan_me.loops.foreach_set("vertex_index", np.arange(nF * 4, dtype=np.int32))
    uv = np.zeros((nF, 4, 2), dtype=np.float32)
    for i, (_, _, _, c) in enumerate(FANS):
        col, row = c % CELL["COLS"], c // CELL["COLS"]
        u0, u1 = col * CELL["CW"] / ATW, (col + 1) * CELL["CW"] / ATW
        v1 = 1 - row * CELL["CH"] / ATH
        v0 = 1 - (row + 1) * CELL["CH"] / ATH
        uv[i] = [(u0, v0), (u1, v0), (u1, v1), (u0, v1)]
    fan_me.uv_layers.new(name="uv").data.foreach_set("uv", uv.ravel())
    fan_me.materials.append(MATS["fans"])
    fan_ob = bpy.data.objects.new("fans", fan_me)
    scene.collection.objects.link(fan_ob)
    FAN_ARR = np.array([(x, y, z) for x, y, z, _ in FANS], dtype=np.float64)


def aim_fans(cam_pos):
    # Each a picture stood up in his seat, turned to the camera.
    dx = cam_pos[0] - FAN_ARR[:, 0]
    dy = cam_pos[1] - FAN_ARR[:, 1]
    ln = np.maximum(1e-6, np.hypot(dx, dy))
    fx, fy = dx / ln, dy / ln
    rx, ry = fy, -fx  # his right, as the camera sees it (game frame)
    hw = CELL_W / 2
    zb = FAN_ARR[:, 2] - CELL["ybFromBottom"]
    zt = zb + CELL_H
    v = np.zeros((nF, 4, 3))
    for k, (s, zz) in enumerate(((-1, zb), (1, zb), (1, zt), (-1, zt))):
        v[:, k, 0] = FAN_ARR[:, 0] + rx * hw * s
        v[:, k, 1] = -(FAN_ARR[:, 1] + ry * hw * s)
        v[:, k, 2] = zz
    fan_me.vertices.foreach_set("co", v.ravel())
    fan_me.update()


# ---- Lights ----
def add_spot(name, at, aim, power, size_deg, blend, color=(1, 0.97, 0.93), radius=0.6):
    ld = bpy.data.lights.new(name, "SPOT")
    ld.energy = power
    ld.spot_size = math.radians(size_deg)
    ld.spot_blend = blend
    ld.color = color
    ld.shadow_soft_size = radius
    ob = bpy.data.objects.new(name, ld)
    loc = Vector((at[0], -at[1], at[2]))
    ob.location = loc
    d = Vector((aim[0], -aim[1], aim[2])) - loc
    ob.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(ob)


def add_area(name, at, size, power, color=(1, 0.95, 0.88), aim=None):
    ld = bpy.data.lights.new(name, "AREA")
    ld.energy = power
    ld.shape = "RECTANGLE"
    ld.size, ld.size_y = size
    ld.color = color
    ob = bpy.data.objects.new(name, ld)
    ob.location = Vector((at[0], -at[1], at[2]))
    if aim:
        d = Vector((aim[0], -aim[1], aim[2])) - ob.location
        ob.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(ob)


COURT_POWER = float(os.environ.get("COURT_POWER", "90000"))
for i, (x, y, z) in enumerate(LIGHTS):
    # Each at the court, a little past the middle of it from where it hangs.
    ax = min(COURT_W - 6, max(6, x)) * 0.6 + COURT_W / 2 * 0.4
    ay = min(44, max(6, y)) * 0.6 + 25 * 0.4
    add_spot(f"court{i}", (x, y, z), (ax, ay, 0), COURT_POWER, 62, 0.55)
HOUSE = float(os.environ.get("HOUSE_POWER", "0.3"))
# House lights over the seats, turned down for the game: brighter over the
# lower bowl, dim up top.
for (cx, cy, sx, sy) in [
    ((X0 + X1) / 2, Y0 - 32, X1 - X0 + 40, 40),
    ((X0 + X1) / 2, Y1 + 32, X1 - X0 + 40, 40),
    (X0 - 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
    (X1 + 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
]:
    add_area("house", (cx, cy, CZ + 10), (sx, sy), 260000 * HOUSE)
for (cx, cy, sx, sy) in [
    ((X0 + X1) / 2, Y0 - 95, X1 - X0 + 150, 40),
    ((X0 + X1) / 2, Y1 + 95, X1 - X0 + 150, 40),
    (X0 - 95, (Y0 + Y1) / 2, 40, Y1 - Y0 + 150),
    (X1 + 95, (Y0 + Y1) / 2, 40, Y1 - Y0 + 150),
]:
    add_area("houseUp", (cx, cy, ZROOF - 8), (sx, sy), 160000 * HOUSE)

# The suites' downlights (warm, as a room's are), in the rooms the game
# draws.
SUITE_LAMP = float(os.environ.get("SUITE_LAMP", "250"))
SUITE_WASH = float(os.environ.get("SUITE_WASH", "300"))
for i, (x, y, z, on, aim) in enumerate(SUITE_LAMPS):
    if True:
        if aim:
            add_area(f"wash{i}", (x, y, z), (6.0, 1.0), SUITE_WASH * on, color=(1.0, 0.78, 0.56), aim=aim)
        else:
            add_area(f"suite{i}", (x, y, z), (8.0, 8.0), SUITE_LAMP * on, color=(1.0, 0.8, 0.6), aim=(x, y, z - 10))

world = bpy.data.worlds.new("world")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.004, 0.004, 0.005, 1)
scene.world = world

# ---- Render settings ----
scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
scene.cycles.samples = SAMPLES
scene.cycles.use_denoising = True
scene.cycles.max_bounces = 4
scene.cycles.transparent_max_bounces = 16
scene.view_settings.view_transform = "AgX"
scene.view_settings.look = os.environ.get("LOOK", "AgX - Medium High Contrast")
scene.view_settings.exposure = float(os.environ.get("EXPOSURE", "-0.3"))
scene.render.image_settings.file_format = "PNG"
scene.render.film_transparent = False

# ---- For the game ----
# The materials the game knows, by number (see bowlGl.ts MATERIALS - in
# the same order); glass and rails drawn last, see-through.
GAME_MATS = [
    "concrete", "tread", "riser", "black", "fascia", "seat", "suiteWall",
    "suiteFloor", "suiteCeil", "suiteLight", "mullion", "glass", "rail",
    "floor", "apron", "stepLight", "tunnelLight", "concourse", "tunnelWall",
    "roof", "steel", "fixture", "portal", "banner0", "banner1", "ribbon",
    "wall", "tunnelFloor", "suiteAccent", "counter", "counterTop", "tv",
]
SEE_THROUGH = {"glass", "rail"}
KINDS = {"lower": 0, "bal": 1, "upper": 2}


# FACE_FIX=1: every face of the shell turned to the side it is seen from
# (bands are laid facing down, or away from the floor, so the bake lit
# their backs). The side that sees more of a few points over the floor -
# where the cameras are - through what is solid (the glass seen through)
# is its front.
FACE_FIX = os.environ.get("FACE_FIX") == "1"
SEEN_FROM = [(47, 25, 10), (47, 25, 35), (12, 25, 20), (82, 25, 20), (47, 2, 22), (47, 48, 22), (22, 40, 50), (72, 10, 50), (47, 25, 70)]


def face_the_floor(objs):
    import bmesh
    from mathutils.bvhtree import BVHTree

    solid = [o for o in objs if o.name.split(".")[0] not in SEE_THROUGH]
    verts, polys = [], []
    for o in solid:
        k = len(verts)
        verts += [v.co.copy() for v in o.data.vertices]
        polys += [[k + i for i in p.vertices] for p in o.data.polygons]
    tree = BVHTree.FromPolygons(verts, polys)
    eyes = [Vector((x, -y, z)) for x, y, z in SEEN_FROM]
    flipped = total = 0
    for o in objs:
        if o.name.split(".")[0] in SEE_THROUGH:
            continue
        bm = bmesh.new()
        bm.from_mesh(o.data)
        bm.faces.ensure_lookup_table()
        turn = []
        for f in bm.faces:
            c = f.calc_center_median()
            n = f.normal
            front = back = 0
            for e in eyes:
                d = e - c
                dist = d.length
                d.normalize()
                side = n.dot(d)
                if abs(side) < 1e-3:
                    continue
                start = c + d * 0.02
                hit = tree.ray_cast(start, d, dist - 0.05)
                if hit[0] is None:
                    if side > 0:
                        front += 1
                    else:
                        back += 1
            total += 1
            if back > front:
                turn.append(f)
        if turn:
            bmesh.ops.reverse_faces(bm, faces=turn)
            flipped += len(turn)
        bm.to_mesh(o.data)
        bm.free()
    print("faced the floor:", flipped, "of", total, "faces turned")


# LM=2048: the light of the stands and the suites baked into a picture as
# well (bowl-light.webp beside the bowl file, and the .png it is made from),
# a texel every quarter foot or so - the shade under each seat, where a
# tread meets the riser over it, the pools under the suites' lamps - that
# light at the corners alone smears out. Each run of faces flat in a row its
# own patch on it (see bake_lightmap), its light encoded as the corners' is
# (the square root of its share of lmax), so the two agree where the game
# draws one or the other. Only the far side's and the ends': the near side
# keeps the corners' light alone. LM_SAMPLES: the bake's.
LM = int(os.environ.get("LM") or 0)
LM_MATS = {
    "tread", "riser", "concrete", "black", "fascia", "apron", "mullion",
    "suiteWall", "suiteFloor", "suiteCeil", "suiteAccent", "counter", "counterTop",
}


def png(path, rgb):
    """An RGB picture as a PNG, each row filtered whichever way leaves the
    least to store (as props.py's)."""
    import struct
    import zlib

    h, w, _ = rgb.shape
    a = rgb.astype(np.int32).reshape(h, w * 3)
    left = np.zeros_like(a)
    left[:, 3:] = a[:, :-3]
    up = np.zeros_like(a)
    up[1:] = a[:-1]
    ul = np.zeros_like(a)
    ul[1:, 3:] = a[:-1, :-3]
    g = left + up - ul
    pa, pb, pc = np.abs(g - left), np.abs(g - up), np.abs(g - ul)
    paeth = np.where((pa <= pb) & (pa <= pc), left, np.where(pb <= pc, up, ul))
    ways = [((a - b) % 256).astype(np.uint8) for b in (0, left, up, (left + up) // 2, paeth)]
    cost = np.stack([np.abs(f.astype(np.int8).astype(np.int32)).sum(axis=1) for f in ways])
    best = cost.argmin(axis=0)
    raw = b"".join(bytes([int(best[y])]) + ways[best[y]][y].tobytes() for y in range(h))

    def chunk(t, d):
        c = struct.pack(">I", len(d)) + t + d
        return c + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)

    with open(path, "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\n")
        f.write(chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)))
        f.write(chunk(b"IDAT", zlib.compress(raw, 9)))
        f.write(chunk(b"IEND", b""))


def lm_guides(meshes):
    """Where each texel of the lightmap is on the bowl, which way it faces
    there, and whether it is on it at all (as props.py's guides)."""
    pos = np.zeros((LM, LM, 3), dtype=np.float32)
    nrm = np.zeros((LM, LM, 3), dtype=np.float32)
    cov = np.zeros((LM, LM), dtype=bool)
    for me in meshes:
        me.calc_loop_triangles()
        lml = me.uv_layers["lm"].data
        for tri in me.loop_triangles:
            P_ = np.array([me.vertices[me.loops[li].vertex_index].co for li in tri.loops], dtype=np.float64)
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
            pos[yy, xx] = w @ P_
            nrm[yy, xx] = tuple(tri.normal)
            cov[yy, xx] = True
    return pos, nrm, cov


def lm_denoise(meshes, layer, R=3):
    """The bake's grain smoothed out: each texel the mean of those round it
    on the lightmap near it on the bowl and facing the same way; then the
    patches grown out over the gaps between them (so the card's filtering
    at a patch's edge takes no black from beyond it)."""
    pos, nrm, cov = lm_guides(meshes)
    area3 = sum(p.area for me in meshes for p in me.polygons)
    texel = math.sqrt(area3 / max(1, cov.sum()))
    sp, ss = 2.0 * texel, R / 2.0
    pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
    P_, Nn, C, L_ = pad(pos), pad(nrm), pad(cov.astype(np.float32)), pad(layer)
    acc = np.zeros_like(layer)
    wsum = np.zeros((LM, LM), dtype=np.float32)
    for dy in range(-R, R + 1):
        for dx in range(-R, R + 1):
            if dx * dx + dy * dy > R * R:
                continue
            sl = (slice(R + dy, R + dy + LM), slice(R + dx, R + dx + LM))
            d2 = ((P_[sl] - pos) ** 2).sum(axis=2)
            nn = np.clip((Nn[sl] * nrm).sum(axis=2), 0, 1) ** 16
            w = np.exp(-(dx * dx + dy * dy) / (2 * ss * ss)) * np.exp(-d2 / (2 * sp * sp)) * nn * C[sl]
            wsum += w
            acc += w[..., None] * L_[sl]
    o = np.where(cov[..., None], acc / np.maximum(wsum, 1e-6)[..., None], 0)
    have = cov.copy()
    for _ in range(4):
        s_ = np.zeros_like(o)
        n = np.zeros((LM, LM), dtype=np.float32)
        for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1), (-1, -1), (-1, 1), (1, -1), (1, 1)):
            s_ += np.roll(np.roll(o * have[..., None], dy, axis=0), dx, axis=1)
            n += np.roll(np.roll(have, dy, axis=0), dx, axis=1)
        grow = (~have) & (n > 0)
        o[grow] = s_[grow] / n[grow][..., None]
        have |= grow
    print("lightmap texel", round(texel, 4), "ft; covered", int(cov.sum()), "of", LM * LM)
    return o.astype(np.float32)


def bake_lightmap(lm_objs):
    """The lightmap's patches laid out and its light baked (Cycles, the
    same lights as the corners'), the bake's grain smoothed out."""
    import time

    t0 = time.time()
    # Patches: runs of faces side by side in one plane (a straight stretch
    # of a row's tread, say) laid flat as one, along the run - a patch's
    # edge a seam - each as many texels a foot as all of them fit in, a
    # texel's gap all round, packed in shelves by height.
    pad = 1
    flats = []
    for o in lm_objs:
        me = o.data
        lay = me.uv_layers.new(name="lm")
        me.uv_layers.active = lay
        edges_of = {}
        for poly in me.polygons:
            for ek in poly.edge_keys:
                edges_of.setdefault(ek, []).append(poly.index)
        group = None

        def close(g):
            if g:
                loops = [li for pi in g["faces"] for li in me.polygons[pi].loop_indices]
                uv = [((me.vertices[me.loops[li].vertex_index].co - g["o"]).dot(g["ax"]), (me.vertices[me.loops[li].vertex_index].co - g["o"]).dot(g["ay"])) for li in loops]
                u0, v0 = min(c[0] for c in uv), min(c[1] for c in uv)
                uv = [(c[0] - u0, c[1] - v0) for c in uv]
                flats.append((lay, loops, uv, max(c[0] for c in uv), max(c[1] for c in uv)))

        for poly in me.polygons:
            P_ = [me.vertices[v].co for v in poly.vertices]
            n = poly.normal
            if group is not None:
                last = group["faces"][-1]
                side = any(last in edges_of[ek] for ek in poly.edge_keys)
                if side and n.dot(group["n"]) > 0.9999:
                    pts = group["pts"] + P_
                    us = [(p - group["o"]).dot(group["ax"]) for p in pts]
                    vs = [(p - group["o"]).dot(group["ay"]) for p in pts]
                    w, h = max(us) - min(us), max(vs) - min(vs)
                    if w * h > 0 and (group["area"] + poly.area) / (w * h) > 0.92 and max(w, h) < 48:
                        group["faces"].append(poly.index)
                        group["pts"] = pts
                        group["area"] += poly.area
                        continue
            close(group)
            e = max(((P_[(k + 1) % len(P_)] - P_[k]) for k in range(len(P_))), key=lambda v: v.length)
            ax = e.normalized()
            group = {"faces": [poly.index], "pts": list(P_), "area": poly.area, "n": n.copy(), "o": P_[0].copy(), "ax": ax, "ay": n.cross(ax).normalized()}
        close(group)
    order = sorted(range(len(flats)), key=lambda i: (-min(flats[i][3], flats[i][4]), -max(flats[i][3], flats[i][4])))

    def pack(dens):
        x = y = shelf = 0
        out = {}
        for i in order:
            w, h = flats[i][3], flats[i][4]
            rot = h > w
            pw, ph = (h, w) if rot else (w, h)
            W_, H_ = int(math.ceil(pw * dens)) + 2 * pad, int(math.ceil(ph * dens)) + 2 * pad
            if x + W_ > LM:
                x, y, shelf = 0, y + shelf, 0
            if y + H_ > LM:
                return None
            out[i] = (x, y, rot)
            x += W_
            shelf = max(shelf, H_)
        return out

    lo, hi = 0.1, 64.0
    for _ in range(30):
        mid = (lo + hi) / 2
        (lo, hi) = (mid, hi) if pack(mid) else (lo, mid)
    dens = lo
    at = pack(dens)
    for i, (x, y, rot) in at.items():
        lay, loops, uv, w, h = flats[i]
        for li, (u, v) in zip(loops, uv):
            if rot:
                u, v = v, u
            lay.data[li].uv = ((x + pad + u * dens) / LM, (y + pad + v * dens) / LM)
    print("lightmap", round(dens, 2), "texels a foot,", len(flats), "patches of", sum(len(f[1]) for f in flats) // 4, "faces")
    print("lightmap laid out", round(time.time() - t0, 1), "s")
    img = bpy.data.images.new("light", LM, LM, alpha=False, float_buffer=True)
    for m in {m for o in lm_objs for m in o.data.materials}:
        n = m.node_tree.nodes.new("ShaderNodeTexImage")
        n.image = img
        m.node_tree.nodes.active = n
    scene.cycles.samples = int(os.environ.get("LM_SAMPLES", "128"))
    scene.render.bake.margin = 2
    scene.render.bake.target = "IMAGE_TEXTURES"
    t0 = time.time()
    with bpy.context.temp_override(selected_objects=lm_objs, selected_editable_objects=lm_objs, active_object=lm_objs[0], object=lm_objs[0]):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="IMAGE_TEXTURES", margin=2)
    print("lightmap baked", round(time.time() - t0, 1), "s")
    a = np.zeros(LM * LM * 4, dtype=np.float32)
    img.pixels.foreach_get(a)
    light = a.reshape(LM, LM, 4)[::-1, :, :3].copy()
    t0 = time.time()
    light = lm_denoise([o.data for o in lm_objs], light)
    print("lightmap smoothed", round(time.time() - t0, 1), "s")
    return light


def export_bowl(path):
    import struct

    import bmesh
    from mathutils import kdtree  # noqa: F401

    # A probe at each seat: a little card where a fan's chest is, facing the
    # floor - the light he sits in.
    seats = EXPORT_SEATS
    pm = bpy.data.meshes.new("probes")
    pv, pf = [], []
    for x, y, z, fx, fy, kind in seats:
        rx, ry = -fy, fx
        c = (x + fx * 0.25, y + fy * 0.25, z + 1.6)
        q = [
            (c[0] - rx * 0.3, c[1] - ry * 0.3, c[2] - 0.3),
            (c[0] + rx * 0.3, c[1] + ry * 0.3, c[2] - 0.3),
            (c[0] + rx * 0.3, c[1] + ry * 0.3, c[2] + 0.3),
            (c[0] - rx * 0.3, c[1] - ry * 0.3, c[2] + 0.3),
        ]
        q = [Vector((a, -b, cz)) for a, b, cz in q]
        n = (q[1] - q[0]).cross(q[2] - q[0])
        if n.dot(Vector((fx, -fy, 0))) < 0:
            q = list(reversed(q))
        i = len(pv)
        pv += [tuple(v) for v in q]
        pf.append([i, i + 1, i + 2, i + 3])
    pm.from_pydata(pv, [], pf)
    pm.materials.append(mat_diffuse("probe", hexrgb("#2a2a2e")))
    probe = bpy.data.objects.new("probes", pm)
    scene.collection.objects.link(probe)

    objs = [o for o in scene.objects if o.type == "MESH"]
    for o in objs:
        if o is not probe and o.name != "seatm":
            bm = bmesh.new()
            bm.from_mesh(o.data)
            bmesh.ops.remove_doubles(bm, verts=bm.verts, dist=0.002)
            bm.to_mesh(o.data)
            bm.free()
    if FACE_FIX:
        face_the_floor([o for o in objs if o is not probe and o.name != "seatm"])
    for o in objs:
        # (On each face's corners: where a row's tread meets its riser the
        # two are lit differently.)
        a = o.data.color_attributes.new("light", "FLOAT_COLOR", "CORNER")
        o.data.color_attributes.active_color = a
        try:
            o.data.color_attributes.render_color_index = o.data.color_attributes.active_color_index
        except Exception:
            pass
    scene.render.engine = "CYCLES"
    scene.cycles.device = "CPU"
    scene.cycles.samples = int(os.environ.get("BAKE_SAMPLES", "128"))
    scene.render.bake.target = "VERTEX_COLORS"
    for o in bpy.context.view_layer.objects:
        o.select_set(o.type == "MESH")
    bpy.context.view_layer.objects.active = objs[0]
    print("baking", len(objs), "meshes", len(bpy.context.view_layer.objects.selected), "selected")
    import time

    t0 = time.time()
    with bpy.context.temp_override(selected_objects=objs, selected_editable_objects=objs, active_object=objs[0], object=objs[0]):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="VERTEX_COLORS")
    print("baked", round(time.time() - t0, 1), "s")
    # (The near side, seen from the floor only, keeps its corners' light.)
    lm_objs = [o for o in objs if o is not probe and o.name.split(".")[0] in LM_MATS and not o.name.endswith(".near")] if LM else []
    lm_light = bake_lightmap(lm_objs) if lm_objs else None

    def light_of(o):
        me = o.data
        a = me.color_attributes["light"]
        buf = np.zeros(len(me.loops) * 4, dtype=np.float32)
        a.data.foreach_get("color", buf)
        return buf.reshape(-1, 4)[:, :3]

    def smooth(me, lt):
        # Each corner the mean of the corners at its point on faces turned
        # the same way (the bake's noise out, the creases kept).
        nrm = [None] * len(me.loops)
        at = {}
        for poly in me.polygons:
            n = poly.normal.copy()
            for li in poly.loop_indices:
                nrm[li] = n
                at.setdefault(me.loops[li].vertex_index, []).append(li)
        out = lt.copy()
        for lis in at.values():
            for li in lis:
                same = [lj for lj in lis if nrm[lj].dot(nrm[li]) > 0.9]
                out[li] = lt[same].mean(axis=0)
        return out

    # Each seat's light: its probe's four corners.
    pl = light_of(probe).reshape(-1, 4, 3).mean(axis=1)
    # The modeled seat's light at each of its corners, over its probe's:
    # the middle of all of the seats' (its corners as to_blender laid them,
    # the other way round).
    nF = len(SEAT_FACES)
    sl = light_of(OBJ["seatm"]).reshape(len(seats), nF, 4, 3)[:, :, ::-1, :].mean(axis=3)
    seat_shade = np.median(sl / np.maximum(pl.mean(axis=1), 1e-6)[:, None, None], axis=0)
    print("seat shade", np.round(seat_shade, 2).tolist())

    pos, uvs, lms, lights, mats, opaque, clear = [], [], [], [], [], [], []
    near_opaque = near_clear = 0
    for o in sorted(objs, key=lambda o: o.name.endswith(".near")):
        if o is probe or o.name.split(".")[0] not in GAME_MATS:
            continue
        name = o.name.split(".")[0]
        mid = GAME_MATS.index(name)
        me = o.data
        lt = smooth(me, light_of(o))
        uvl = me.uv_layers["uv"].data if "uv" in me.uv_layers else None
        lml = me.uv_layers["lm"].data if o in lm_objs else None
        out = clear if name in SEE_THROUGH else opaque
        index = {}
        for poly in me.polygons:
            ids = []
            for li in poly.loop_indices:
                vi = me.loops[li].vertex_index
                uv = tuple(round(c, 5) for c in uvl[li].uv) if uvl else (0.0, 0.0)
                # (None on the lightmap: past its far corner.)
                luv = tuple(round(c, 6) for c in lml[li].uv) if lml else (2.0, 2.0)
                c = tuple(float(v) for v in lt[li])
                k = (vi, uv, luv, tuple(round(v, 4) for v in c))
                if k not in index:
                    index[k] = len(pos)
                    co = me.vertices[vi].co
                    pos.append((co.x, -co.y, co.z))
                    # (Blender's v runs up the picture; the game's down it.)
                    uvs.append((uv[0], 1 - uv[1]))
                    lms.append((luv[0], 1 - luv[1]) if lml else luv)
                    lights.append(c)
                    mats.append(mid)
                ids.append(index[k])
            # Wound as the game sees it (y turned back round).
            ids = list(reversed(ids))
            for k in range(1, len(ids) - 1):
                out += [ids[0], ids[k], ids[k + 1]]
            if o.name.endswith(".near"):
                if out is clear:
                    near_clear += 3 * (len(ids) - 2)
                else:
                    near_opaque += 3 * (len(ids) - 2)
    L_ALL = np.array(lights + [tuple(c) for c in pl], dtype=np.float64)
    lmax = float(os.environ.get("LMAX") or np.percentile(L_ALL.max(axis=1), 99.5) * 1.1) or 1.0
    enc = lambda c: [int(round(255 * math.sqrt(min(1.0, max(0.0, v / lmax))))) for v in c]
    nv = len(pos)
    wide = nv > 65535
    POS = 16.0
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIIIfffI", b"BOWL", 2, nv, len(opaque), len(clear), len(seats), 1 / POS, 1 / 65535, lmax, 4 if wide else 2))
        # Where things are, for what the game lays on it (see bowlGl.ts
        # ANCHORS - in the same order).
        anchors = [X0, X1, Y0, Y1, RC, DB, SL1["zc"] + 0.4, SL1["zc"] + 3.8, SL2["zc"] + 0.4, SL2["zc"] + 3.8, ZU, UZ[-1], DTOP, ZROOF, CZ]
        f.write(struct.pack("<I", len(anchors)) + struct.pack(f"<{len(anchors)}f", *anchors))
        # The near side's share, written last of each: of the opaque
        # indices, the see-through, the seats.
        f.write(struct.pack("<4I", 3, near_opaque, near_clear, NEAR_SEATS))
        f.write(np.array(pos, dtype=np.float64).__mul__(POS).round().astype("<i2").tobytes())
        if (nv * 6) % 4:
            f.write(b"\0\0")
        f.write((np.clip(np.array(uvs), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write(np.array([enc(c) + [m] for c, m in zip(lights, mats)], dtype=np.uint8).tobytes())
        if True:
            # (65535: on no patch of it.)
            f.write(np.where(np.array(lms) > 1.5, 65535, np.minimum((np.clip(np.array(lms), 0, 1) * 65535).round(), 65534)).astype("<u2").tobytes())
        idx = np.array(opaque + clear, dtype="<u4" if wide else "<u2")
        f.write(idx.tobytes())
        if idx.nbytes % 4:
            f.write(b"\0\0")
        sp = []
        for x, y, z, fx, fy, kind in seats:
            sp.append((round(x * POS), round(y * POS), round(z * POS), round(math.atan2(fy, fx) / math.pi * 32767)))
        f.write(np.array(sp, dtype="<i2").tobytes())
        f.write(np.array([enc(c) + [KINDS[st[5]]] for c, st in zip(pl, seats)], dtype=np.uint8).tobytes())
        if True:
            # The seat: its corners (f32 each, feet), their light over the
            # probe's (u8, 255 for twice it) padded to 4, its triangles.
            sp_ = np.array([c for pts in SEAT_FACES for c in pts], dtype="<f4")
            si = [k for j in range(nF) for k in (4 * j, 4 * j + 1, 4 * j + 2, 4 * j, 4 * j + 2, 4 * j + 3)]
            f.write(struct.pack("<II", len(sp_), len(si)))
            f.write(sp_.tobytes())
            sh = np.clip(np.round(seat_shade.ravel() / 2 * 255), 0, 255).astype(np.uint8)
            f.write(sh.tobytes() + b"\0" * ((4 - len(sh) % 4) % 4))
            f.write(np.array(si, dtype="<u2").tobytes() + b"\0" * (2 * (len(si) % 2)))
    if lm_objs:
        light_path = path[: -len(".bin")] + "-light.png"
        png(light_path, np.clip(np.round(255 * np.sqrt(np.clip(lm_light / lmax, 0, 1))), 0, 255).astype(np.uint8))
        print("wrote", light_path, os.path.getsize(light_path), "bytes")
        # (What the game loads: the same as a WebP, a ninth the size - off
        # by a level or so of the 255, no more than that on the whole.)
        webp_path = light_path[: -len(".png")] + ".webp"
        img = bpy.data.images.load(light_path)
        img.colorspace_settings.name = "Non-Color"
        sc = bpy.context.scene
        st = sc.render.image_settings
        st.file_format, st.color_mode, st.quality = "WEBP", "RGB", 90
        vs = sc.view_settings
        vs.view_transform, vs.look, vs.exposure, vs.gamma = "Standard", "None", 0.0, 1.0
        img.save_render(webp_path, scene=sc)
        print("wrote", webp_path, os.path.getsize(webp_path), "bytes")
    print("wrote", path, "verts", nv, "tris", (len(opaque) + len(clear)) // 3, "seats", len(seats), "lmax", round(lmax, 3), "bytes", os.path.getsize(path))


# The look of the pictures (AgX, its contrast) for the game to draw with:
# a 33 x 33 x 33 table of what each color comes out as, its colors in
# stops - from 2^-12.47 (black) to 2^4.03 - blue across in 33 blocks, red
# along each block, green down.
TONE_N = 33
TONE_LO, TONE_HI = -12.47393, 4.026069


def export_tone(path):
    n = TONE_N
    t = np.linspace(0, 1, n)
    v = 2.0 ** (TONE_LO + t * (TONE_HI - TONE_LO))
    v[0] = 0.0
    img = bpy.data.images.new("tone", n * n, n, alpha=False, float_buffer=True)
    px = np.zeros((n, n * n, 4), dtype=np.float32)
    for b in range(n):
        for g in range(n):
            px[g, b * n : (b + 1) * n, 0] = v
            px[g, b * n : (b + 1) * n, 1] = v[g]
            px[g, b * n : (b + 1) * n, 2] = v[b]
    px[..., 3] = 1
    # (Blender's rows run up the picture.)
    img.pixels.foreach_set(px[::-1].ravel())
    scene.view_settings.exposure = 0.0
    scene.render.image_settings.file_format = "PNG"
    scene.render.image_settings.color_mode = "RGB"
    scene.render.image_settings.color_depth = "8"
    img.save_render(path, scene=scene)
    print("wrote", path)


if EXPORT:
    export_tone(os.path.join(os.path.dirname(EXPORT), "bowl-tone.png"))
    export_bowl(EXPORT)
    sys.exit(0)

bpy.ops.wm.save_as_mainfile(filepath=os.path.join(OUT, "bowl.blend"))


CLIP = {"arena": 40.0}


def game_camera(c, name):
    cd = bpy.data.cameras.new("cam")
    ob = bpy.data.objects.new("cam", cd)
    scene.collection.objects.link(ob)
    W, H = c["viewW"], c["viewH"]
    cd.sensor_fit = "HORIZONTAL"
    cd.sensor_width = 36
    cd.lens = c["f"] / W * 36
    cd.shift_x = -(c["cx"] - W / 2) / W
    cd.shift_y = (c["cy"] - H / 2) / W
    # (A camera stood out in the stands where the game has none - its
    # cameras look at the far side - sees past the rows round it.)
    cd.clip_start = CLIP.get(name, 0.5)
    cd.clip_end = 5000
    m = lambda v: Vector((v["x"], -v["y"], v["z"]))
    R = Matrix((m(c["right"]), m(c["up"]), -m(c["fwd"]))).transposed()
    ob.matrix_world = Matrix.Translation(m(c["pos"])) @ R.to_4x4()
    scene.camera = ob
    scene.render.resolution_x = int(W * SCALE)
    scene.render.resolution_y = int(H * SCALE)
    scene.render.resolution_percentage = 100
    return ob


for name in CAMS:
    c = INFO["cams"][name]
    ob = game_camera(c, name)
    aim_fans((c["pos"]["x"], c["pos"]["y"]))
    scene.render.filepath = os.path.join(OUT, f"bowl-{name}.png")
    bpy.ops.render.render(write_still=True)
    print("rendered", name)
