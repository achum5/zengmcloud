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
# ARENA=<key>: one of the real buildings (see arenas.py) rather than the
# made-up one - whatever its entry there says it does differently.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from arenas import arena_spec  # noqa: E402

ARENA = os.environ.get("ARENA", "")
SPEC = arena_spec(ARENA)

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene

COURT_W = 94.0
# The front of the stands all the way round: the LED wall behind the far
# sideline (y -12), the near one (62), and behind each baseline (13 back -
# or, in a real building with floor seats behind the baskets, ENDS["back"]:
# see FLOOR SEATS below), round at the corners (RC).
ENDS = SPEC.get("ENDS")
END_BACK = ENDS["back"] if ENDS else SPEC.get("END_BACK", 13.0)
# (SIDE_BACK - a real building's: the stands along each side so far back
# from the sideline.)
SIDE_BACK = SPEC.get("SIDE_BACK", 12.0)
X0, X1, Y0, Y1 = -END_BACK, COURT_W + END_BACK, -SIDE_BACK, 50.0 + SIDE_BACK
RC = SPEC.get("RC", 8.0)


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
# (CHAMFER - Cameron Indoor's: each corner cut off square across, so many
# feet back along each side - an octagon, round by RC at each of its eight
# bends.)
CHAMFER = SPEC.get("CHAMFER", 0.0)
SEGS = []  # (kind, length, data)
# Each side's straight: its u at its start, its start (x, y).
SIDE_U, SIDE_AT = {}, {}
# Each corner's run of u: far right, near right, near left, far left.
CORNERS = []


def _path(verts, r):
    # Round the polygon (its corners in order, the way the path goes),
    # each bend round by r: its straights and the arcs between them.
    n = len(verts)
    dirs = []
    for i in range(n):
        (ax, ay), (bx, by) = verts[i], verts[(i + 1) % n]
        ln = math.hypot(bx - ax, by - ay)
        dirs.append(((bx - ax) / ln, (by - ay) / ln))
    trims = []
    for i in range(n):
        d0, d1 = dirs[i - 1], dirs[i]
        th = math.atan2(d0[0] * d1[1] - d0[1] * d1[0], d0[0] * d1[0] + d0[1] * d1[1])
        trims.append((th, r * math.tan(abs(th) / 2)))
    out = []
    for i in range(n):
        (ax, ay), (bx, by) = verts[i], verts[(i + 1) % n]
        dx, dy = dirs[i]
        t0, t1 = trims[i][1], trims[(i + 1) % n][1]
        p0 = (ax + dx * t0, ay + dy * t0)
        out.append(("line", math.hypot(bx - ax, by - ay) - t0 - t1, (p0, (dx, dy)), i))
        th = trims[(i + 1) % n][0]
        if abs(th) > 1e-9:
            # (The arc's middle: in from the line's end, its way out back.)
            ex, ey = bx - dx * t1, by - dy * t1
            nx, ny = dy, -dx
            cx, cy = ex - nx * r, ey - ny * r
            out.append(("arc", r * th, ((cx, cy), math.atan2(ny, nx)), i))
    return out


if CHAMFER:
    _c = CHAMFER
    _V = [(X0 + _c, Y0), (X1 - _c, Y0), (X1, Y0 + _c), (X1, Y1 - _c), (X1 - _c, Y1), (X0 + _c, Y1), (X0, Y1 - _c), (X0, Y0 + _c)]
    _SIDES = {0: "far", 2: "right", 4: "near", 6: "left"}
else:
    _V = [(X0, Y0), (X1, Y0), (X1, Y1), (X0, Y1)]
    _SIDES = {0: "far", 1: "right", 2: "near", 3: "left"}
SEGS = [(k, ln, d) for k, ln, d, _ in _path(_V, RC)]
_EDGE = [e for *_, e in _path(_V, RC)]
SEG_U = []
_u = 0.0
for s in SEGS:
    SEG_U.append(_u)
    _u += s[1]
L = _u
for i, s in enumerate(SEGS):
    if s[0] == "line" and _EDGE[i] in _SIDES:
        SIDE_U[_SIDES[_EDGE[i]]] = SEG_U[i]
        SIDE_AT[_SIDES[_EDGE[i]]] = s[2][0]
# (The corners: from the end of one side's straight to the start of the next.)
for a, b in (("far", "right"), ("right", "near"), ("near", "left"), ("left", "far")):
    i = SEG_U.index(SIDE_U[a])
    u0 = SIDE_U[a] + SEGS[i][1]
    u1 = SIDE_U[b] if b != "far" else L
    CORNERS.append((u0, u1 - u0))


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
    return SIDE_U["far"] + (x - SIDE_AT["far"][0])


def u_of_x_near(x):
    return SIDE_U["near"] + (SIDE_AT["near"][0] - x)


def u_of_y_left(y):
    return SIDE_U["left"] + (SIDE_AT["left"][1] - y)


def u_of_y_right(y):
    return SIDE_U["right"] + (y - SIDE_AT["right"][1])


# Aisles: round the floor every section (26 ft or so along the sides,
# either side of the middle), and one down the middle of each corner.
AISLES = []
for x in (8, 34, 60, 86):
    AISLES += [u_of_x_far(x), u_of_x_near(x)]
# (Ends moved out: the sides' straights longer, a section more at each.)
if X0 + RC < -22:
    for x in (-18, COURT_W + 18):
        AISLES += [u_of_x_far(x), u_of_x_near(x)]
for y in (0, 25, 50):
    AISLES += [u_of_y_left(y), u_of_y_right(y)]
for c0, cl in CORNERS:
    AISLES.append(c0 + cl / 2)
AISLES.sort()
# (AISLES - a real building's own, deck by deck: "lower", "mid" (a seated
# tier over the first suites - see TIER2) and "upper", each with x (along
# both sides), yl / yr (across the left / right end) and corner (down the
# middle of each corner). Left out: the made-up one's, the same on each.)
_AS = SPEC.get("AISLES")


def aisle_set(k):
    if not _AS or k not in _AS:
        return None
    a = _AS[k]
    out = [f(x) for x in a.get("x", ()) for f in (u_of_x_far, u_of_x_near)]
    out += [u_of_y_left(y) for y in a.get("yl", ())] + [u_of_y_right(y) for y in a.get("yr", ())]
    k = a.get("corner", 0)
    out += [c0 + cl * j / (k + 1) for c0, cl in CORNERS for j in range(1, k + 1)]
    return sorted(out)


AISLES = aisle_set("lower") or AISLES
MID_AISLES = aisle_set("mid") or AISLES
AW = 3.4
# Round a corner the rows are long (a row at the back of the upper deck
# goes 190 ft round one): more aisles there - in the upper deck a sixth of
# the way round from each end, in the lower bowl a quarter of the way from
# row CORNER_ROW0 up.
UPPER_EXTRA, LOWER_EXTRA = [], []
for c0, cl in CORNERS:
    if not _AS:
        UPPER_EXTRA += [c0 + cl / 6, c0 + cl * 5 / 6]
        LOWER_EXTRA += [c0 + cl / 4, c0 + cl * 3 / 4]
# (UPPER_WRAP - a college building's: the upper deck along the sides only,
# round so much of each corner (0 to 1), none behind the baskets; left out,
# all the way round.)
UPPER_WRAP = SPEC.get("UPPER_WRAP")
UPPER_HOLES = []  # (u, half width) where the upper deck isn't
if UPPER_WRAP is not None:
    _w = CORNERS[0][1] * UPPER_WRAP
    _a, _b = CORNERS[0][0], SIDE_U["near"]
    _c = CORNERS[2][0]
    UPPER_HOLES = [
        ((_a + _b) / 2, (_b - _a) / 2 - _w),
        ((_c + L) / 2, (L - _c) / 2 - _w),
    ]


def in_upper_hole(u, pad=0.0):
    return any(abs(((u - c + L / 2) % L) - L / 2) < hw + pad for c, hw in UPPER_HOLES)


UPPER_AISLES = sorted(a for a in (aisle_set("upper") or AISLES) + UPPER_EXTRA if not in_upper_hole(a, AW))
CORNER_ROW0 = 5
# Tunnels into the lower bowl, each on an aisle.
TUNNELS = [u_of_x_far(8), u_of_x_far(86), u_of_x_near(8), u_of_x_near(86), u_of_y_left(25), u_of_y_right(25)]
# (TUNNELS False - a real building whose lower bowl has none: its ways in
# are at the corners, see CORNER_VOIDS.)
# (LOWER False - Cameron Indoor's: no bowl of rows round the floor - its
# stands on the floor are built on their own, see GYM below.)
LOWER = SPEC.get("LOWER", True)
if SPEC.get("TUNNELS") is False or not LOWER:
    TUNNELS = []
TW = 9.0

# THE LOWER BOWL: the LED wall, then the rows.
# (WALL_H, Z0: a real building's front wall, and its first row's tread, lower.)
WALL_H = SPEC.get("WALL_H", 3.6)
CAP = 0.9
LR = SPEC.get("LR", 20)
RD = SPEC.get("RD", 2.85)
LRISE = SPEC.get("LRISE", (1.12, 0.034))
D = [CAP + r * RD for r in range(LR + 1)]
Z = [SPEC.get("Z0", 1.9)]
# (FLOOR_ROWS - the Kohl Center's: its first rows (AA-EE) on the floor's
# own low risers, each so much higher than the one in front; the rest as
# LRISE has them, from there.)
_FR = SPEC.get("FLOOR_ROWS", (0, 0.0))
for r in range(1, LR):
    if r < _FR[0]:
        Z.append(Z[-1] + _FR[1])
    else:
        Z.append(Z[-1] + LRISE[0] + LRISE[1] * (r - _FR[0] if _FR[0] else r))
ZW = Z[-1] + 1.4  # the walkway round the top of it
T_ROW0, T_ROW1 = 8, 13  # a tunnel comes up through these rows
# THE SUITES: two levels, each a ribbon board along the slab over it.
DB = SPEC.get("DB", D[LR] + 5.0)  # the front of the balconies
SUITE_DEPTH = 14.0
SUITE_W = 15.5
# BOXES (TD Garden): the suite levels as open boxes - square columns between
# them along the front, the first level's front a solid wall.
BOXES = SPEC.get("BOXES", False)


def suite_level(zb):
    za = zb + 1.0
    zb2 = za + 1.4
    return {"zb": zb, "za": za, "zb2": zb2, "dg": DB + 6.5, "zc": zb2 + 9.5}


# (SUITES - a college building's: how many levels of them, 2 to none. With
# none the upper deck rises from just behind the walkway round the top of
# the lower bowl - CROSS ft over it, a ribbon board along the face between
# - one bowl with a cross aisle.)
SUITES = SPEC.get("SUITES", 2)
SL1 = suite_level(ZW)
SL2 = suite_level(SL1["zc"] + 4.2)
SLS = [SL1, SL2][:SUITES]
CROSS = SPEC.get("CROSS", 4.6)
ZU = SLS[-1]["zc"] + 4.2 if SLS else ZW + CROSS
# (ZU - a real building's upper deck's walkway, so high.)
ZU = SPEC.get("ZU", ZU)
# TIER2 (the Kohl Center's): over the first suites' slab - its ribbon board
# the front of it - a tier of seats (`rows`, each `rd` deep and `rise`
# higher), a walkway behind them under a second slab, boxes behind glass
# along the walkway (a column at each aisle), the second ribbon board on
# that slab's face; the upper deck over it, set back that far (DBU).
T2 = SPEC.get("TIER2")
DBU = DB  # the upper deck's front: its ribbon board's face
if T2:
    T2_ZB = SL1["zc"] + 4.2
    TR, TRD, TRISE = T2["rows"], T2["rd"], T2["rise"]
    TD = [DB + T2.get("front", 1.5) + r * TRD for r in range(TR + 1)]
    TZ = [T2_ZB + 1.0 + r * TRISE for r in range(TR)]
    T2_ZW = TZ[-1] + 1.3
    DBU = TD[TR] + T2.get("over", 1.0)
    T2_DG = DBU + T2.get("walk", 6.5)
    T2_ZC = T2_ZW + T2.get("glass", 9.0)
    ZU = T2_ZC + 4.2
# THE UPPER DECK.
UR = SPEC.get("UR", 18)
URD = SPEC.get("URD", 2.75)
URISE = SPEC.get("URISE", (1.75, 0.02))
# (A walkway across the front of it, behind the rail: the way along to the
# tunnels at the foot of its sections.)
UFRONT = SPEC.get("UFRONT", 4.0)
UD = [DBU + UFRONT + r * URD for r in range(UR + 1)]
UZ = [ZU + 1.0]
for r in range(1, UR):
    UZ.append(UZ[-1] + URISE[0] + URISE[1] * r)
# (ROOF_MIN: a smaller building's roof no lower than this - the catwalk,
# and the board hung from it, are where they are in every building.)
ZROOF = max(UZ[-1] + SPEC.get("ROOF_GAP", 36.0), SPEC.get("ROOF_MIN", 0.0))
# (ZROOF - a real building's roof, so high - Cameron Indoor's, low: no
# catwalk under it, see ROOF "frames".)
ZROOF = SPEC.get("ZROOF", ZROOF)
RAIL_H = 2.9  # a handrail's height over the step it is on

print("lower top", round(Z[-1], 1), "suites", [round(sl["zb"], 1) for sl in SLS], "upper", round(ZU, 1), round(UZ[-1], 1), "path", round(L, 1))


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
    "seat": mat_diffuse("seat", hexrgb(SPEC.get("SEAT", "#24262c")), 0.7),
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
    "roof": mat_diffuse("roof", hexrgb("#141519")),
    "steel": mat_diffuse("steel", hexrgb("#3e4148")),
    "fixture": mat_emit("fixture", (1.0, 0.97, 0.92, 1), 60.0),
    "portal": mat_emit("portal", (1.0, 0.82, 0.62, 1), float(os.environ.get("PORTAL", "0.8"))),
    "banner0": mat_diffuse("banner0", hexrgb("#1f2a44")),
    "banner1": mat_diffuse("banner1", hexrgb("#1aa39a")),
    "exitSign": mat_emit("exitSign", (1.0, 0.06, 0.04, 1), float(os.environ.get("EXIT", "4.0"))),
    "ceiling": mat_diffuse("ceiling", hexrgb(SPEC.get("CEIL", "#6e727a"))),
    # (A real building's own - see arenas.py BOXES and TOP: the box seats'
    # fronts and columns, a band of the team's green, the Rafters' tan
    # canopy, its posts' pilasters, its leather benches.)
    "boxFront": mat_diffuse("boxFront", hexrgb(SPEC.get("BOX_FRONT", "#8a4a34"))),
    "column": mat_diffuse("column", hexrgb(SPEC.get("COLUMN", "#7d776c"))),
    "green": mat_diffuse("green", hexrgb(SPEC.get("GREEN", "#1f4a2e"))),
    "pilaster": mat_diffuse("pilaster", hexrgb(SPEC.get("PILASTER", "#b08a5c"))),
    "slats": mat_diffuse("slats", hexrgb(SPEC.get("SLATS", "#b9a27a"))),
    "tanEdge": mat_diffuse("tanEdge", hexrgb(SPEC.get("TAN_EDGE", "#cdb98f"))),
    "leather": mat_diffuse("leather", hexrgb("#6e3b22"), 0.6),
    # (The Kohl Center's: its grey block walls, the white panels along the
    # boxes' fronts and the school's color in them - the game's is the home
    # school's - and the aluminium rails behind the baskets.)
    "brick": mat_diffuse("brick", hexrgb(SPEC.get("BRICK", "#56524c"))),
    "panel": mat_diffuse("panel", hexrgb(SPEC.get("PANEL", "#d8d5cf"))),
    "trim": mat_diffuse("trim", hexrgb(SPEC.get("TRIM", "#b0101e"))),
    "alum": mat_diffuse("alum", hexrgb("#a9adb2"), 0.5),
    # (Cameron Indoor's: its oak - the parapets, the wall under them, the
    # student bleachers and the floor round the court - its plastered walls
    # and the cream of its roof's steel.)
    "wood": mat_diffuse("wood", hexrgb(SPEC.get("WOOD", "#9a6a3a")), 0.6),
    "woodDark": mat_diffuse("woodDark", hexrgb(SPEC.get("WOOD_DARK", "#4a3424"))),
    "woodLight": mat_diffuse("woodLight", hexrgb(SPEC.get("WOOD_LIGHT", "#c1915a")), 0.6),
    "plaster": mat_diffuse("plaster", hexrgb(SPEC.get("PLASTER", "#a8946f"))),
    "cream": mat_diffuse("cream", hexrgb(SPEC.get("CREAM", "#c4ab82"))),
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
# (WALL "plain" - TD Garden: no screens round the floor, a plain dark wall
# under the front row.)
def side_poly(name, u, pts_dz):
    acc(name).poly([P(u, d, z) for d, z in pts_dz])


# CORNER_VOIDS (a real building's - the Kohl Center's, its chart and seat
# views): at each corner no seats in the first `rows` rows - the floor runs
# on in under the rows behind, a way in and out at floor level - the gap
# `front` ft across at the front, `back` at its back (the sections either
# side of it end in steps down to the floor).
CV = SPEC.get("CORNER_VOIDS")
CV_U = [c0 + cl / 2 for c0, cl in CORNERS] if CV else []
CV_ROWS = CV["rows"] if CV else 0


def cv_hw(r):
    # Half the gap's width (ft) at row r (LR: its back).
    t = min(1.0, r / max(1, CV_ROWS - 1))
    return (CV["front"] * (1 - t) + CV["back"] * t) / 2


def cv_holes(r, d):
    # Row r's gaps, in u, as far out as d.
    if not CV or r >= CV_ROWS:
        return []
    return [(c, feet_to_u(c, d, cv_hw(r))) for c in CV_U]


def feet_to_u(u, d, ft):
    # So many feet along a row as far out as d, at u, in u.
    a, b = P(u - 0.05, d, 0), P(u + 0.05, d, 0)
    return ft * 0.1 / max(1e-6, math.hypot(b[0] - a[0], b[1] - a[1]))


# (WALL_X - Rupp: the screens only along each side, between these x; the
# corners and the ends a plain dark wall.)
if LOWER:
    if SPEC.get("WALL") == "plain":
        for run in cut(ALL, cv_holes(0, 0.0)) if CV else [ALL]:
            band("fascia", run, 0, 0.0, 0, WALL_H)
    elif SPEC.get("WALL_X"):
        _wx0, _wx1 = SPEC["WALL_X"]
        _sides = [(u_of_x_far(_wx0), u_of_x_far(_wx1)), (u_of_x_near(_wx1), u_of_x_near(_wx0))]
        for _a, _b in _sides:
            band("wall", [_a] + [u for u in WALL_ALL if _a < u < _b] + [_b], 0, 0.0, 0, WALL_H, period=BOARD_P)
        for run in cut(ALL, [((_a + _b) / 2, (_b - _a) / 2) for _a, _b in _sides]):
            band("fascia", run, 0, 0.0, 0, WALL_H)
    else:
        band("wall", WALL_ALL, 0, 0.0, 0, WALL_H, period=BOARD_P)
    for run in cut(ALL, cv_holes(0, 0.0)) if CV else [ALL]:
        band("black", run, 0, WALL_H, CAP, WALL_H)
        band("riser", run, CAP, WALL_H, CAP, Z[0])
    tunnel_holes = [(t, TW / 2) for t in TUNNELS]
    for r in range(LR):
        dm = (D[r] + D[r + 1]) / 2
        holes = (tunnel_holes if T_ROW0 <= r < T_ROW1 else []) + cv_holes(r, dm)
        runs = cut(ALL, holes) if holes else [ALL]
        for run in runs:
            band("tread", run, D[r], Z[r], D[r + 1], Z[r])
        if r + 1 < LR:
            dn = (D[r + 1] + D[r + 2]) / 2
            nholes = (tunnel_holes if T_ROW0 <= r < T_ROW1 else []) + cv_holes(r + 1, dn)
            for run in cut(ALL, nholes) if nholes else [ALL]:
                band("riser", run, D[r + 1], Z[r], D[r + 1], Z[r + 1])
        if CV and r < CV_ROWS:
            # The gap: its floor, the steps' ends either side of it, and - where
            # the row behind runs on over it - that row's front down to the floor.
            for c, hu in cv_holes(r, dm):
                band("tunnelFloor", samples(c - hu, c + hu, 2.0), D[r], 0.0, D[r + 1], 0.0)
                if r == 0:
                    band("tunnelFloor", samples(c - hu, c + hu, 2.0), 0.0, 0.0, D[0], 0.0)
                for e in (c - hu, c + hu):
                    side_poly("riser", e, [(D[r], 0.0), (D[r + 1], 0.0), (D[r + 1], Z[r]), (D[r], Z[r])])
                if r == 0:
                    for e in (c - hu, c + hu):
                        side_poly("riser", e, [(0.0, 0.0), (D[0], 0.0), (D[0], Z[0]), (0.0, Z[0])])
                nh = cv_holes(r + 1, (D[r + 1] + D[min(LR, r + 2)]) / 2) if r + 1 < CV_ROWS else []
                nh = [h for h in nh if abs(h[0] - c) < 1e-6]
                if nh:
                    c2, hu2 = nh[0]
                    for a, b in ((c - hu, c2 - hu2), (c2 + hu2, c + hu)):
                        if b - a > 1e-4:
                            band("riser", samples(a, b, 2.0), D[r + 1], 0.0, D[r + 1], Z[r])
                else:
                    # (Its back: the row behind's front, floor to tread.)
                    band("riser", samples(c - hu, c + hu, 2.0), D[r + 1], 0.0, D[r + 1], Z[r])
    # The riser up to the walkway, its glass rail, the walkway.
    band("riser", ALL, D[LR], Z[-1], D[LR], ZW)
    band("rail", ALL, D[LR], ZW, D[LR], ZW + 3.0)
    band("concrete", ALL, D[LR], ZW, DB, ZW)


# The tunnels: a trench up through rows 8-12, under the rows over it to
# the lit concourse.
EXITS = []  # (x, y, z of its middle, the way it faces (fx, fy)): see exit_sign
if TUNNELS:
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
    # A light strip down its ceiling, an EXIT sign hung just inside it.
    band("tunnelLight", [t - 0.6, t + 0.6], DT1 + 4, ZCEIL - 0.05, DBACK - 1, ZCEIL - 0.05)
    (_, _), (nx, ny), _ = base(t)
    x, y, _ = P(t, DT1 + 0.45, 0)
    EXITS.append((x, y, ZCEIL - 0.55, -nx, -ny))
acc("tunnelFloor")
MATS["tunnelFloor"] = MATS["concrete"]


# Aisles: a step halfway up each row, and a light on each step.


def arc_us(u, hw, d):
    # hw feet each side of u, along a row as far out as d (round a corner
    # a foot of u is many feet of a row far back).
    h = feet_to_u(u, d, hw)
    return [u - h, u + h]


for a in AISLES + LOWER_EXTRA if LOWER else []:
    for r in range(LR - 1):
        if T_ROW0 <= r < T_ROW1 and any(abs(a - t) < TW for t in TUNNELS):
            continue
        if a in LOWER_EXTRA and r < CORNER_ROW0:
            continue
        if any(abs(((a - c + L / 2) % L) - L / 2) < hu + feet_to_u(a, D[r], AW) for c, hu in cv_holes(r, D[r + 1]) + cv_holes(r + 1, D[r + 1])):
            continue
        rise = Z[r + 1] - Z[r]
        dm = D[r] + RD * 0.5 + 0.2
        us = arc_us(a, AW / 2, (dm + D[r + 1]) / 2)
        lit = arc_us(a, 0.2, dm)
        band("concrete", us, dm, Z[r] + rise / 2, D[r + 1], Z[r] + rise / 2)
        band("riser", us, dm, Z[r], dm, Z[r] + rise / 2)
        band("stepLight", lit, dm - 0.02, Z[r] + 0.05, dm - 0.02, Z[r] + 0.25)
        band("stepLight", lit, D[r + 1] - 0.02, Z[r] + rise / 2 + 0.05, D[r + 1] - 0.02, Z[r] + rise / 2 + 0.25)

# END_RAILS (the Kohl Center's: the rows behind each basket are pulled out
# on risers, a bright aluminium rail each side of each aisle, a loop at the
# end of every row - two posts and a bar - from the floor up the whole
# section): made with the steel, once pipe() is.
END_RAIL_LOOPS = []  # (from, to): each a pipe
if SPEC.get("END_RAILS"):
    for a in AISLES:
        _, (nx, ny), _ = base(a)
        if abs(nx) < 0.99:
            continue  # (along the ends only)
        for r in range(LR - 1):
            for sd in (-1, 1):
                for d0, d1 in ((D[r] + 0.25, D[r + 1] - 0.25),):
                    e = a + sd * feet_to_u(a, d0, AW / 2 + 0.12)
                    p0, p1 = P(e, d0 + 0.2, Z[r]), P(e, d1, Z[r])
                    t0, t1 = (p0[0], p0[1], Z[r] + 2.7), (p1[0], p1[1], Z[r] + 2.7)
                    END_RAIL_LOOPS += [(p0, t0), (p1, t1), (t0, t1)]


# ---- FLOOR SEATS behind the baskets (ENDS - TD Garden) ----
# A hockey building's floor runs far past the court's ends, and for
# basketball the floor behind each basket is filled: behind the courtside
# rows a low dark wall (the sign on its back, toward the stands), then rows
# of black chairs on low risers - three blocks, an aisle either side of the
# middle one - then a row of tables with their chairs, and only then the
# Loge's front wall. All on the floor's own level, inside the stands' front.
#   back: baseline to the Loge's front (ft); wall: (how far back, how
#   high) the low wall; first: where the first riser starts; rows, pitch,
#   rise: the chairs' rows, each so deep and so much higher than the one in
#   front; aisles: across the floor (y); tables: a row of them at the back.
SEAT_W_FLOOR = 1.75
FLOOR_SEATS = []  # as SEATS (see row_seats): x, y, z, fx, fy, kind


def end_off(b):
    # How far in from each sideline's stands the stands' front is, b feet
    # behind the baseline (round the corners, more).
    dx = b - (END_BACK - RC)
    if dx <= 0:
        return 0.0
    return RC - math.sqrt(max(0.0, RC * RC - dx * dx))


def end_xy(side, b, y):
    # b feet behind the left (side -1) or right (1) baseline.
    return (-b if side < 0 else COURT_W + b, y)


def end_quad(name, side, b0, b1, y0, y1, z0, z1, face):
    # A flat (z0 == z1), an upright across (b0 == b1) or along (y0 == y1)
    # piece, wound to look `face` - "up", "court", "stands", "lo", "hi"
    # (toward low y or high y).
    if face == "up":
        pts = [(b0, y0, z0), (b1, y0, z0), (b1, y1, z0), (b0, y1, z0)]
    elif face in ("court", "stands"):
        pts = [(b0, y0, z0), (b0, y1, z0), (b0, y1, z1), (b0, y0, z1)]
    else:
        pts = [(b0, y0, z0), (b1, y0, z0), (b1, y0, z1), (b0, y0, z1)]
    out = [(*end_xy(side, b, y), z) for b, y, z in pts]
    # (Wound so the face's normal is the way it looks.)
    want = {
        "up": (0, 0, 1),
        "court": (-side, 0, 0),
        "stands": (side, 0, 0),
        "lo": (0, -1, 0),
        "hi": (0, 1, 0),
    }[face]
    a, b_, c = (np.array(q) for q in out[:3])
    n = np.cross(b_ - a, c - a)
    if n.dot(want) < 0:
        out = list(reversed(out))
    acc(name).poly(out)


def end_split(y0, y1, holes):
    # [y0, y1] cut round the aisles: (y0, y1, in an aisle) runs.
    cuts = sorted({y0, y1} | {c for h in holes for c in (h[0] - h[1], h[0] + h[1]) if y0 < c < y1})
    return [(a, b, any(abs((a + b) / 2 - h[0]) < h[1] for h in holes)) for a, b in zip(cuts, cuts[1:])]


if ENDS:
    MARGIN = 1.6  # the walkway along the Loge's front, beside the blocks
    AISLE_HW = ENDS.get("aisleW", 3.6) / 2
    holes = [(y, AISLE_HW) for y in ENDS["aisles"]]
    wb, wh = ENDS["wall"]
    wy0, wy1 = ENDS["wallY"]
    rows, pitch, rise, first = ENDS["rows"], ENDS["pitch"], ENDS["rise"], ENDS["first"]
    for side in (-1, 1):
        # The floor itself, round to the stands' front: the court's floor
        # (the game's) stops at the low wall.
        ring = [P(u, 0, 0.0) for u in samples(0, L, 2.0)[:-1]]
        ring = [q for q in ring if (q[0] < -wb if side < 0 else q[0] > COURT_W + wb)]
        xw = -wb if side < 0 else COURT_W + wb
        # (Round a point inside it, in order: it is convex.)
        cx, cy = (xw + (X0 if side < 0 else X1)) / 2, (Y0 + Y1) / 2
        poly = sorted(ring + [(xw, Y0, 0.0), (xw, Y1, 0.0)], key=lambda q: math.atan2(q[1] - cy, q[0] - cx))
        for i in range(len(poly)):
            a, b = poly[i], poly[(i + 1) % len(poly)]
            tri = [(cx, cy, 0.0), a, b]
            n = (a[0] - cx) * (b[1] - cy) - (a[1] - cy) * (b[0] - cx)
            acc("tread").poly(tri if n > 0 else [tri[0], b, a])
        # The low wall behind the courtside rows (dark; its sign's text is
        # left off).
        wt = 0.55
        end_quad("fascia", side, wb, wb, wy0, wy1, 0.0, wh, "court")
        end_quad("fascia", side, wb + wt, wb + wt, wy0, wy1, 0.0, wh, "stands")
        end_quad("black", side, wb, wb + wt, wy0, wy1, wh, wh, "up")
        end_quad("fascia", side, wb, wb + wt, wy0, wy0, 0.0, wh, "lo")
        end_quad("fascia", side, wb, wb + wt, wy1, wy1, 0.0, wh, "hi")
        # The risers, each a row of chairs; the last a row of tables.
        prev = None  # the row in front: (y0, y1, its height)
        n_all = rows + (1 if ENDS.get("tables") else 0)
        for r in range(n_all):
            b0 = first + r * pitch
            b1 = END_BACK if r == rows else first + (r + 1) * pitch
            h = rise * (r + 1)
            off = end_off(b1)
            y0, y1 = Y0 + off + MARGIN, Y1 - off - MARGIN
            for ya, yb, aisle in end_split(y0, y1, holes):
                end_quad("concrete" if aisle else "tread", side, b0, b1, ya, yb, h, h, "up")
            end_quad("riser", side, b0, b0, y0, y1, prev[2] if prev else 0.0, h, "court")
            if prev:
                # (The row in front's back where this one is narrower.)
                for ya, yb in ((prev[0], y0), (y1, prev[1])):
                    if yb - ya > 0.05:
                        end_quad("riser", side, b0, b0, ya, yb, 0.0, prev[2], "stands")
            end_quad("riser", side, b0, b1, y0, y0, 0.0, h, "lo")
            end_quad("riser", side, b0, b1, y1, y1, 0.0, h, "hi")
            prev = (y0, y1, h)
            # Its chairs (black, as the Loge's), facing the court; at the
            # tables, behind them.
            bs = b1 - 1.1
            for ya, yb, aisle in end_split(y0, y1, holes):
                if aisle:
                    continue
                n = int((yb - ya) / SEAT_W_FLOOR)
                for k in range(n):
                    y = ya + (yb - ya) * (k + 0.5) / n
                    x, _ = end_xy(side, bs, y)
                    FLOOR_SEATS.append((x, y, h + 1.45, -side, 0.0, "lower"))
                if r == rows:
                    # The tables: 6 ft each, in front of the chairs, black
                    # tops on a dark skirt.
                    tb0, tb1, tz = b0 + 0.4, b0 + 2.2, h + 2.45
                    nt = max(1, int(round((yb - ya) / 6.2)))
                    for k in range(nt):
                        ta = ya + (yb - ya) * k / nt + 0.25
                        tbb = ya + (yb - ya) * (k + 1) / nt - 0.25
                        end_quad("fascia", side, tb0, tb1, ta, tbb, tz, tz, "up")
                        end_quad("black", side, tb0, tb0, ta, tbb, tz - 0.12, tz, "court")
                        end_quad("black", side, tb1, tb1, ta, tbb, tz - 0.12, tz, "stands")
                        end_quad("riser", side, tb0 + 0.15, tb0 + 0.15, ta + 0.1, tbb - 0.1, h, tz - 0.12, "court")
                        end_quad("black", side, tb0, tb1, ta, ta, tz - 0.12, tz, "lo")
                        end_quad("black", side, tb0, tb1, tbb, tbb, tz - 0.12, tz, "hi")
    print("floor seats", len(FLOOR_SEATS))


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
    # (BOXES: the first level's front a solid wall, the boxes' panels.)
    if BOXES and sl is SL1:
        band("boxFront", ALL, DB, zb, DB, za + 2.6)
    elif SPEC.get("BOX_PANELS") and sl is SL1:
        # (BOX_PANELS - the Kohl Center's: the boxes along the top of the
        # lower bowl fronted in white panels, a row of the school's color
        # in each, a thin rail on top.)
        band("panel", ALL, DB, zb, DB, za + 2.4)
        band("panel", ALL, DB, za + 2.4, DB + 0.5, za + 2.4)
        _run = run_at(DB - 0.06)
        for sft in np.arange(1.4, _run[-1] - 1.0, 3.6):
            strip("trim", _run, sft, sft + 2.4, DB - 0.06, za + 0.4, DB - 0.06, za + 1.6)
        band("rail", ALL, DB + 0.25, za + 2.4, DB + 0.25, za + 3.4)
    else:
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
    # (BOXES: the second level's slab is the Balcony's front - in green.)
    trim = "green" if BOXES and sl is SL2 else "fascia"
    band(trim, ALL, DB, zc, DB, zc + 0.4)
    band(trim, ALL, DB, zc + 3.8, DB, zc + 4.2)
    rooms(dg, zb2, zc, sl is SL2, cols=BOXES)
    # Seats for both balcony rows (fans placed with the rest).
    return [(DB + 3.0, za, "balA"), (dg, zb2, "balB")]


COLUMNS = []  # (u, from, to)


def rooms(dg, zb2, zc, upper, depth=SUITE_DEPTH, cols=False):
    # Each room as wide as a real one at the glass (round the corners
    # too): the walls between, frames up the glass, its back wall (a color
    # of its own in some), the counter along it and a TV over that, the
    # lights in its ceiling (a few rooms with only half of them on).
    db = dg + depth
    glass = run_at(dg)
    back = run_at(db)
    n = max(1, int(round(glass[-1] / SUITE_W)))
    w = glass[-1] / n
    for k in range(n):
        s0, s1 = k * w, (k + 1) * w
        u0, u1 = u_at(glass, s0), u_at(glass, s1)
        side_poly("suiteWall", u0, [(dg, zb2), (db, zb2), (db, zc), (dg, zc)])
        if cols:
            # A square column at the front between each box and the next,
            # from the front row's floor up to the slab (made with the
            # steel, once box() is).
            COLUMNS.append((u0, zb2 - 1.4, zc))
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
        SUITE_ROOMS.append((upper, s0, s1, accent, lit))
        # (For the bake: the light of its downlights, a panel under its
        # ceiling shining down.)
        um = u_at(glass, (s0 + s1) / 2)
        x, y, _ = P(um, dg + depth / 2, 0)
        SUITE_LAMPS.append((x, y, zc - 0.3, lit / 8, None))
        # And the lights washing its back wall, from over the glass.
        x, y, _ = P(um, dg + 1.5, 0)
        SUITE_LAMPS.append((x, y, zc - 0.4, lit / 8, P(um, db, zb2 + 4.0)))


for sl in SLS:
    suites(sl, "ribbon")
if not SLS and not SPEC.get("BALCONY"):
    # (No suites: the cross aisle's back wall up to the upper deck's front,
    # a ribbon board along it.)
    band("fascia", ALL, DB, ZW, DB, ZW + 0.4)
    band("ribbon", RIB_ALL, DB, ZW + 0.4, DB, ZW + 3.8, period=BOARD_P)
    band("fascia", ALL, DB, ZW + 3.8, DB, ZU)
T2_STEPS = []  # (aisle u, row): see the aisles' steps
if T2:
    # The tier: its front rail over the ribbon, the treads and risers.
    band("rail", ALL, DB + 0.3, T2_ZB, DB + 0.3, T2_ZB + 2.8)
    band("tread", ALL, DB, T2_ZB, TD[0], T2_ZB)
    band("riser", ALL, TD[0], T2_ZB, TD[0], TZ[0])
    for r in range(TR):
        band("tread", ALL, TD[r], TZ[r], TD[r + 1], TZ[r])
        band("riser", ALL, TD[r + 1], TZ[r], TD[r + 1], TZ[r + 1] if r + 1 < TR else T2_ZW)
    for a in MID_AISLES:
        for r in range(TR - 1):
            dm = TD[r] + TRD * 0.5 + 0.2
            us = arc_us(a, AW / 2, (dm + TD[r + 1]) / 2)
            band("concrete", us, dm, TZ[r] + TRISE / 2, TD[r + 1], TZ[r] + TRISE / 2)
            band("riser", us, dm, TZ[r], dm, TZ[r] + TRISE / 2)
            band("stepLight", arc_us(a, 0.2, dm), dm - 0.02, TZ[r] + 0.05, dm - 0.02, TZ[r] + 0.25)
    # The walkway behind it, the boxes' glass, the slab over them and its
    # face - the second ribbon board.
    band("tread", ALL, TD[TR], T2_ZW, T2_DG, T2_ZW)
    band("glass", ALL, T2_DG, T2_ZW, T2_DG, T2_ZC)
    bands("suiteFloor", ALL, T2_DG + SUITE_DEPTH, T2_ZW, T2_DG, T2_ZW, 4)
    bands("suiteCeil", ALL, T2_DG, T2_ZC, T2_DG + SUITE_DEPTH, T2_ZC, 4)
    rooms(T2_DG, T2_ZW, T2_ZC, True)
    band("fascia", ALL, DBU, T2_ZC, T2_DG, T2_ZC)
    band("fascia", ALL, DBU, T2_ZC, DBU, T2_ZC + 0.4)
    band("ribbon", RIB_ALL, DBU, T2_ZC + 0.4, DBU, T2_ZC + 3.8, period=BOARD_P)
    band("fascia", ALL, DBU, T2_ZC + 3.8, DBU, ZU)
    for a in MID_AISLES:
        COLUMNS.append((a, T2_ZW, T2_ZC, T2_DG - 0.9))
    # (Downlights in the slab over the walkway.)
    _run = run_at(TD[TR] + 3.0)
    for sft in np.arange(6.0, _run[-1], 12.0):
        uc = u_at(_run, sft)
        du = feet_to_u(uc, TD[TR] + 3.0, 0.3)
        band("suiteLight", [uc - du, uc + du], TD[TR] + 2.7, T2_ZC - 0.05, TD[TR] + 3.3, T2_ZC - 0.05)
    for sft in np.arange(12.0, _run[-1], 24.0):
        x, y, _ = P(u_at(_run, sft), TD[TR] + 3.0, 0)
        SUITE_LAMPS.append((x, y, T2_ZC - 0.3, 0.6, None))
# The ribbon boards' heights (the game's score goes on the first): the
# suites' slabs, or the cross aisle's.
RIBBONS = [(sl["zc"] + 0.4, sl["zc"] + 3.8) for sl in SLS] or [(ZW + 0.4, ZW + 3.8)]
if T2:
    RIBBONS = [RIBBONS[0], (T2_ZC + 0.4, T2_ZC + 3.8)]
RIBBONS = (RIBBONS * 2)[:2]
# (RIBBON False - a building with no ribbon board: none for the game to put
# the score on.)
if SPEC.get("RIBBON") is False:
    RIBBONS = [(0.0, 0.0), (0.0, 0.0)]

# ---- The upper deck ----
# Its tunnels: one at the foot of each section, halfway between its
# aisles - a trench in through its first rows from the walkway along its
# front, under the rows over it out to the lit concourse behind (as the
# lower bowl's). From the top row a fan goes down the aisle's steps to the
# walkway, along it and out.
# (VOM_ROW - Cameron Indoor's: each tunnel comes out at that row, the rows
# in front of it whole; its floor that row's tread. VOM_BESIDE: each beside
# an aisle, its near edge so far along from the aisle's middle, rather than
# halfway between two. VW: how wide.)
V0 = SPEC.get("VOM_ROW", 0)
U_T1 = V0 + 4  # rows V0 to V0 + 3 cut for it
VW = SPEC.get("VW", 8.0)
ZVF = UZ[V0 - 1] if V0 else ZU  # its floor
VOM_BESIDE = SPEC.get("VOM_BESIDE")
VOMS = []  # (u of its middle, half its width in u)
VOM_SEATS = []  # (the same, with a little room either side for the seats)


def u_walk(u, d, ft):
    # The u so many feet on along a row as far out as d (back, if ft is
    # less than 0) - round the end of a straight into a corner too, where
    # a step of u is a foot of the straight but many of the corner.
    step = 0.01 if ft >= 0 else -0.01
    gone, last = 0.0, P(u, d, 0)
    while gone < abs(ft):
        u += step
        p = P(u, d, 0)
        gone += math.hypot(p[0] - last[0], p[1] - last[1])
        last = p
    return u


for i, a in enumerate(UPPER_AISLES):
    if VOM_BESIDE is not None:
        lo = u_walk(a, UD[V0 + 2], VOM_BESIDE)
        hi = u_walk(lo, UD[V0 + 2], VW)
        VOMS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
        lo, hi = u_walk(lo, UD[V0 + 2], -0.8), u_walk(hi, UD[V0 + 2], 0.8)
        VOM_SEATS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
        continue
    b = UPPER_AISLES[(i + 1) % len(UPPER_AISLES)] + (L if i + 1 == len(UPPER_AISLES) else 0)
    # (Halfway between them in feet along the row, not in u: a section
    # half on a straight, half round a corner, is most of its length
    # round the corner.)
    n = 200
    run = [P(a + (b - a) * k / n, UD[2], 0) for k in range(n + 1)]
    lens = np.cumsum([0.0] + [math.hypot(q[0] - p[0], q[1] - p[1]) for p, q in zip(run, run[1:])])
    k = int(np.searchsorted(lens, lens[-1] / 2))
    mid = a + (b - a) * k / n
    lo, hi = u_walk(mid, UD[2], -VW / 2), u_walk(mid, UD[2], VW / 2)
    VOMS.append((((lo + hi) / 2) % L, (hi - lo) / 2))
    lo, hi = u_walk(lo, UD[2], -0.8), u_walk(hi, UD[2], 0.8)
    VOM_SEATS.append((((lo + hi) / 2) % L, (hi - lo) / 2))


def wrapped(holes):
    # (A hole across the path's start cut at both its ends.)
    return [(c + k, hw) for c, hw in holes for k in (-L, 0.0, L)]


# (VOMS False - a real building whose upper deck has no tunnels at its
# front: the way in is the concourse behind its top row.)
if SPEC.get("VOMS") is False:
    VOMS, VOM_SEATS = [], []
VOMS = [v for v in VOMS if not in_upper_hole(v[0], VW)]
VOM_SEATS = [v for v in VOM_SEATS if not in_upper_hole(v[0], VW)]
vom_cut = wrapped(VOMS)
UPPER = cut(ALL, UPPER_HOLES) if UPPER_HOLES else [ALL]
BAL = SPEC.get("BALCONY")
BAL_PILASTERS = []  # (u): a wood pilaster up the face (made with the steel)
BAL_DOORS = []  # (u, half width ft): a door in the wall under the face
for run in UPPER:
    if BAL:
        # BALCONY (Cameron Indoor's): the upper deck's front a wall down to
        # the floor - under its band of the school's color (trim) a dark
        # wood wall, over it a wood parapet panelled between pilasters, a
        # wood cap on top; the walkway behind it.
        zb0, zb1 = BAL["band"]
        ztop = BAL["top"]
        bands("woodDark", run, DBU, 0.0, DBU, zb0, 2)
        band("trim", run, DBU, zb0, DBU, zb1)
        band("wood", run, DBU, zb1, DBU, ztop)
        band("wood", run, DBU - 0.15, ztop, DBU + 0.9, ztop)
        band("wood", run, DBU - 0.15, ztop - 0.35, DBU - 0.15, ztop)
        band("wood", run, DBU + 0.9, ztop, DBU + 0.9, ZU)
        band("tread", run, DBU + 0.9, ZU, UD[0], ZU)
        continue
    band("green" if BOXES else "fascia", run, DBU, ZU, DBU, ZU + 1.6)
    band("rail", run, DBU, ZU + 1.6, DBU, ZU + 4.2)
    band("tread", run, DBU, ZU, UD[0], ZU)
if BAL:
    _run = run_at(DBU)
    BAL_PILASTERS = [u_at(_run, sft) for sft in np.arange(BAL["pilaster"] / 2, _run[-1], BAL["pilaster"])]
    # (Its doors: a dark opening at the foot of the wall, so wide, at each
    # of these - along the ends, y.)
    for y in BAL.get("doors", ()):
        for f in (u_of_y_left, u_of_y_right):
            BAL_DOORS.append((f(y), BAL.get("doorW", 6.0) / 2))
    for u, hw in BAL_DOORS:
        us = arc_us(u, hw, DBU)
        band("black", us, DBU - 0.06, 0.0, DBU - 0.06, BAL.get("doorH", 8.0))
for run in cut(ALL, (vom_cut if not V0 else []) + UPPER_HOLES):
    band("riser", run, UD[0], ZU, UD[0], UZ[0])
for r in range(UR):
    for run in cut(ALL, vom_cut + UPPER_HOLES) if V0 <= r < U_T1 else UPPER:
        band("tread", run, UD[r], UZ[r], UD[r + 1], UZ[r])
        if r + 1 < UR:
            band("riser", run, UD[r + 1], UZ[r], UD[r + 1], UZ[r + 1])
UDT1 = UD[U_T1]
UDBACK = UDT1 + 12.0
UZCEIL = UZ[U_T1] - 0.5
PORTAL_LAMPS = []  # (where, what it lights, size, kind)
VOM_RAILS = []  # (from, to, radius): made with the rest of the steel
for v, hu in VOMS:
    us = [v - hu, v + hu]
    # Its floor (the walkway's, on in under the rows), ceiling, the
    # concourse's lit wall across its end, its sides - in pieces, each lit
    # at its own corners.
    bands("tunnelFloor", us, UD[V0], ZVF, UDBACK, ZVF, 4)
    bands("tunnelWall", us, UDT1, UZCEIL, UDBACK, UZCEIL, 3)
    band("concourse", us, UDBACK, ZVF, UDBACK, UZCEIL)
    for e in us:
        for r in range(V0, U_T1):
            side_poly("tunnelWall", e, [(UD[r], ZVF), (UD[r + 1], ZVF), (UD[r + 1], UZ[r]), (UD[r], UZ[r])])
        for k in range(3):
            d0, d1 = UDT1 + (UDBACK - UDT1) * k / 3, UDT1 + (UDBACK - UDT1) * (k + 1) / 3
            side_poly("tunnelWall", e, [(d0, ZVF), (d1, ZVF), (d1, UZCEIL), (d0, UZCEIL)])
    # The face over its mouth: the riser of the row over it down to its
    # ceiling. A light strip down its ceiling, an EXIT sign hung just inside.
    band("riser", us, UDT1, UZCEIL, UDT1, UZ[U_T1])
    band("tunnelLight", arc_us(v, 0.5, UDT1 + 4), UDT1 + 3, UZCEIL - 0.05, UDBACK - 1, UZCEIL - 0.05)
    (_, _), (nx, ny), _ = base(v)
    x, y, _ = P(v, UDT1 + 0.45, 0)
    EXITS.append((x, y, UZCEIL - 0.55, -nx, -ny))
    # Railings: along each side of the trench, a foot in from its edge on
    # the rows beside it, and across the top of its mouth in front of the
    # row over it.
    for e in (u_walk(v - hu, UD[2], -0.35), u_walk(v + hu, UD[2], 0.35)):
        pts = [P(e, UD[r] + URD * 0.5, UZ[r] + RAIL_H) for r in range(V0, U_T1)]
        pts.append(P(e, UDT1 + 0.35, UZ[U_T1] + RAIL_H))
        for p, q in zip(pts, pts[1:]):
            VOM_RAILS.append((p, q, 0.07))
        for r, p in zip(list(range(V0, U_T1)) + [U_T1], pts):
            if r in (V0, V0 + 2, U_T1):
                VOM_RAILS.append(((p[0], p[1], UZ[r]), p, 0.06))
    a, b = P(v - hu, UDT1 + 0.35, UZ[U_T1] + RAIL_H), P(v + hu, UDT1 + 0.35, UZ[U_T1] + RAIL_H)
    VOM_RAILS.append((a, b, 0.07))
    m = P(v, UDT1 + 0.35, UZ[U_T1] + RAIL_H)
    VOM_RAILS.append(((m[0], m[1], UZ[U_T1]), m, 0.06))
    # (Its light: down the passage, on the concourse's wall, out of its
    # mouth over the walkway.)
    PORTAL_LAMPS.append((P(v, (UD[V0] + UDBACK) / 2, UZCEIL - 0.3), P(v, (UD[V0] + UDBACK) / 2, ZVF), (2.0, 6.0), "down"))
    PORTAL_LAMPS.append((P(v, UDBACK - 1.5, UZCEIL - 0.8), P(v, UDBACK, ZVF + 2.0), (4.0, 1.0), "wall"))
    PORTAL_LAMPS.append((P(v, UD[V0 + 1], UZCEIL - 0.5), P(v, DBU - 6, ZVF - 4), (4.0, 2.0), "out"))
# The back wall behind the top row, up to the roof.
DTOP = UD[UR]
ZP = UZ[-1]
RAFTER_SEATS = []  # (how far out, the tread's height) of each row up there
RAFTER_POSTS = []  # (TOP rafters) the u of each post along its front
if SPEC.get("TOP") == "rafters":
    # TOP "rafters" (TD Garden's Level 9, as Alex's photos have it): behind
    # the last row a step up to a bar along a rail (stools along it), the
    # dark back wall behind it with a tan pilaster at each aisle. Over it,
    # cantilevered out over the Balcony's last rows, the Rafters' floor - a
    # dark underside with downlights, a dark green front - and on it a row
    # of leather benches behind a glass rail between dark square posts, the
    # glass studios behind them. Over that a tan slatted canopy, out past
    # its front, washed green from the posts' tops; its edge a lighter tan
    # band, stepping up to the open roof.
    ZBAR = ZP + 1.2
    DBAR = DTOP + 9.0
    ZR = ZP + 10.5  # the Rafters' floor
    ZUND = ZR - 1.5  # the underside of its slab
    DRF = DTOP - 5 * URD  # its front, out over the last five rows
    DRG = DRF + 9.0  # the studios' glass
    ZCAN = ZR + 10.5  # the canopy's underside
    DCF = DRF - 6.0  # the canopy's front
    band("riser", ALL, DTOP, ZP, DTOP, ZBAR)
    band("tread", ALL, DTOP, ZBAR, DBAR, ZBAR)
    band("counter", ALL, DTOP + 0.9, ZBAR, DTOP + 0.9, ZBAR + 3.4)
    band("counterTop", ALL, DTOP + 0.3, ZBAR + 3.4, DTOP + 1.6, ZBAR + 3.4)
    band("fascia", ALL, DBAR, ZBAR, DBAR, ZUND)
    # The slab's underside, from the back wall out to its front.
    bands("fascia", ALL, DRF, ZUND, DBAR, ZUND, 6)
    # Its front, the curb over the floor, the glass rail.
    band("green", ALL, DRF, ZUND, DRF, ZR + 1.0)
    band("green", ALL, DRF, ZR + 1.0, DRF + 0.6, ZR + 1.0)
    band("rail", ALL, DRF + 0.3, ZR + 1.0, DRF + 0.3, ZR + 3.6)
    band("tread", ALL, DRF, ZR, DRG, ZR)
    # The benches along the front: the cushion's top and front, the back.
    band("leather", ALL, DRF + 0.9, ZR + 1.25, DRF + 3.1, ZR + 1.25)
    band("leather", ALL, DRF + 0.9, ZR, DRF + 0.9, ZR + 1.25)
    band("leather", ALL, DRF + 3.1, ZR + 1.25, DRF + 3.1, ZR + 3.3)
    band("leather", ALL, DRF + 3.1, ZR + 3.3, DRF + 3.6, ZR + 3.3)
    band("glass", ALL, DRG, ZR, DRG, ZR + 9.5)
    bands("suiteFloor", ALL, DRG + 14.0, ZR, DRG, ZR, 4)
    bands("suiteCeil", ALL, DRG, ZR + 9.5, DRG + 14.0, ZR + 9.5, 4)
    rooms(DRG, ZR, ZR + 9.5, True)
    band("fascia", ALL, DRG, ZR + 9.5, DRG, ZCAN)
    # The canopy: slats from over the studios out past the front; its edge.
    bands("slats", ALL, DCF, ZCAN, DRG, ZCAN, 6)
    band("tanEdge", ALL, DCF, ZCAN, DCF, ZCAN + 2.2)
    band("tanEdge", ALL, DCF, ZCAN + 2.2, DCF + 5.0, ZCAN + 6.0)
    band("black", ALL, DCF + 5.0, ZCAN + 6.0, DTOP + 35, ZROOF)
    # (The downlights under the slab, two rows; the posts are made with the
    # steel, once box() is.)
    for dd in (DRF + 3.0, DRF + 9.0):
        _run = run_at(dd)
        for sft in np.arange(5.0, _run[-1], 10.0):
            uc = u_at(_run, sft)
            du = feet_to_u(uc, dd, 0.3)
            band("suiteLight", [uc - du, uc + du], dd - 0.3, ZUND - 0.05, dd + 0.3, ZUND - 0.05)
    _bar = run_at(DTOP + 5.0)
    for sft in np.arange(12.0, _bar[-1], 24.0):
        x, y, _ = P(u_at(_bar, sft), DTOP + 5.0, 0)
        SUITE_LAMPS.append((x, y, ZUND - 0.3, 0.6, None))
    _front = run_at(DRF + 0.6)
    RAFTER_POSTS = [u_at(_front, sft) for sft in np.arange(7.0, _front[-1], 14.0)]
    RAFTER_SEATS += [(DTOP + 3.2, ZBAR), (DRF + 2.3, ZR - 0.2)]
    ZCOVE = None
elif SPEC.get("TOP") == "soffit":
    # TOP "soffit" (the Kohl Center's): the top rows end at a wall of grey
    # block (BRICK), the concourse's doors in it at each aisle; over the
    # last few rows a dark soffit, downlights in it, its front a dark band;
    # over that the dark up to the roof.
    SOF = SPEC.get("SOFFIT", {})
    DSF = DTOP - SOF.get("over", 3) * URD
    ZSF = ZP + SOF.get("high", 10.5)
    for run in UPPER:
        band("brick", run, DTOP, ZP, DTOP, ZSF)
    bands("fascia", ALL, DSF, ZSF, DTOP, ZSF, 3)
    band("fascia", ALL, DSF, ZSF, DSF, ZSF + 2.5)
    band("black", ALL, DSF, ZSF + 2.5, DTOP + 30, ZROOF)
    # The doors: a dark opening at each aisle's top, an EXIT over it.
    for a in UPPER_AISLES:
        us = arc_us(a, 2.6, DTOP)
        band("black", us, DTOP - 0.04, ZP, DTOP - 0.04, ZP + 7.2)
        (_, _), (nx, ny), _ = base(a)
        x, y, _ = P(a, DTOP - 0.3, 0)
        EXITS.append((x, y, ZP + 8.0, -nx, -ny))
    _run = run_at((DSF + DTOP) / 2)
    for sft in np.arange(5.0, _run[-1], 10.0):
        uc = u_at(_run, sft)
        du = feet_to_u(uc, (DSF + DTOP) / 2, 0.3)
        band("suiteLight", [uc - du, uc + du], (DSF + DTOP) / 2 - 0.3, ZSF - 0.05, (DSF + DTOP) / 2 + 0.3, ZSF - 0.05)
    for sft in np.arange(10.0, _run[-1], 20.0):
        x, y, _ = P(u_at(_run, sft), (DSF + DTOP) / 2, 0)
        SUITE_LAMPS.append((x, y, ZSF - 0.3, 0.6, None))
    ZCOVE = None
elif SPEC.get("TOP") == "gym":
    # TOP "gym" (Cameron Indoor's): behind the top row the building's own
    # wall, plastered, straight up to the ceiling (the roof's frames come
    # down it - see ROOF "frames"); a step up behind the last row.
    for run in UPPER:
        band("riser", run, DTOP, ZP, DTOP, ZP + 0.6)
        band("tread", run, DTOP, ZP + 0.6, DTOP + 2.0, ZP + 0.6)
        bands("plaster", run, DTOP + 2.0, ZP + 0.6, DTOP + 2.0, ZROOF, 4)
    ZCOVE = None
else:
    for run in UPPER:
        band("concrete", run, DTOP, ZP, DTOP, ZP + 14)
        band("black", run, DTOP, ZP + 14, DTOP + 30, ZROOF)
    ZCOVE = ZP + 13.5
# Where there's no upper deck (UPPER_WRAP): over the walkway's back wall a
# plain wall up to the roof, and each end of the upper deck closed - a
# wall down its side, row by row.
for c, hw in UPPER_HOLES:
    run = samples(c - hw, c + hw, 4.0)
    band("concrete", run, DBU, ZU, DBU, ZU + 14)
    band("black", run, DBU, ZU + 14, DBU + 30, ZROOF)
    for e in (c - hw, c + hw):
        side_poly("concrete", e, [(DBU, ZU), (UD[0], ZU), (UD[0], ZU + 1.6), (DBU, ZU + 1.6)])
        for r in range(UR):
            side_poly("concrete", e, [(UD[r], ZU), (UD[r + 1], ZU), (UD[r + 1], UZ[r]), (UD[r], UZ[r])])
        side_poly("concrete", e, [(DTOP, ZU), (DTOP + 30, ZU), (DTOP + 30, ZROOF), (DTOP, ZP + 14)])
for a in UPPER_AISLES:
    for r in range(UR - 1):
        rise = UZ[r + 1] - UZ[r]
        dm = UD[r] + URD * 0.5 + 0.2
        us = arc_us(a, AW / 2, (dm + UD[r + 1]) / 2)
        band("concrete", us, dm, UZ[r] + rise / 2, UD[r + 1], UZ[r] + rise / 2)
        band("riser", us, dm, UZ[r], dm, UZ[r] + rise / 2)
        band("stepLight", arc_us(a, 0.2, dm), dm - 0.02, UZ[r] + 0.05, dm - 0.02, UZ[r] + 0.25)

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

# ---- The roof: its deck on trusses across the building, purlins between
# them, the catwalk ring of court lights hung from them, speakers round it,
# the banners' pipe, the EXIT signs ----
BX0, BX1 = X0 - DTOP - 30, X1 + DTOP + 30
BY0, BY1 = Y0 - DTOP - 30, Y1 + DTOP + 30


def face(name, pts, out):
    # A face wound to look out the way `out` points.
    a, b, c = (Vector(p) for p in pts[:3])
    if (b - a).cross(c - a).dot(Vector(out)) < 0:
        pts = list(reversed(pts))
    acc(name).poly([tuple(p) for p in pts])


def box(name, c, axes, half):
    # A closed box: its middle, its three axes (each way at right angles)
    # and how far it goes along each from the middle.
    c = Vector(c)
    A = [Vector(a).normalized() * h for a, h in zip(axes, half)]
    for k in range(3):
        i, j = (k + 1) % 3, (k + 2) % 3
        for sg in (-1, 1):
            m = c + A[k] * sg
            face(name, [m - A[i] - A[j], m + A[i] - A[j], m + A[i] + A[j], m - A[i] + A[j]], A[k] * sg)


def pieces(a, b, step):
    # a to b in pieces no longer than step (each its own light at its ends).
    a, b = Vector(a), Vector(b)
    n = max(1, int(math.ceil((b - a).length / step))) if step else 1
    return [(a + (b - a) * (k / n), a + (b - a) * ((k + 1) / n)) for k in range(n)]


def beam(name, a, b, w, h, step=None):
    for p, q in pieces(a, b, step):
        ax = (q - p).normalized()
        up = Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))
        s = ax.cross(up).normalized() * (w / 2)
        t = s.cross(ax).normalized() * (h / 2)
        c = [p - s - t, p + s - t, p + s + t, p - s + t]
        e = [q - s - t, q + s - t, q + s + t, q - s + t]
        for i in range(4):
            j = (i + 1) % 4
            face(name, [c[i], c[j], e[j], e[i]], (c[i] + c[j]) / 2 - p)


def pipe(name, a, b, r, n=6, step=None):
    for p, q in pieces(a, b, step):
        ax = (q - p).normalized()
        u = ax.cross(Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))).normalized()
        v = ax.cross(u)
        for i in range(n):
            a0, a1 = 2 * math.pi * i / n, 2 * math.pi * (i + 1) / n
            o0 = u * math.cos(a0) + v * math.sin(a0)
            o1 = u * math.cos(a1) + v * math.sin(a1)
            face(name, [p + o0 * r, p + o1 * r, q + o1 * r, q + o0 * r], o0 + o1)


# ---- GYM (Cameron Indoor's): what stands on its floor ----
# A gym's: no bowl round the floor (LOWER False) - its floor runs out to the
# walls under the upper deck's front (BALCONY), and on it, pulled out from
# under that front along each side, telescopic bleachers - bench rows, a
# plank seat at the back of each, their ends cut back toward the corners;
# along the far sideline in front of them the press row (its tables' fronts
# a strip of screens - the game's wall); behind each basket what stands
# there on a game night (see GYM["ends"]). Its seats each a fan's, those on
# benches drawn with no chair (kind "bench").
GYM = SPEC.get("GYM")
GYM_SEATS = []  # as SEATS


def clip_convex(poly, ring):
    # The polygon (x, y) cut to inside the convex ring (counterclockwise in
    # the game's frame, as the path runs).
    out = list(poly)
    for i in range(len(ring)):
        (ax, ay), (bx, by) = ring[i], ring[(i + 1) % len(ring)]
        side = lambda q: (bx - ax) * (q[1] - ay) - (by - ay) * (q[0] - ax)
        src, out = out, []
        for j in range(len(src)):
            p, q = src[j], src[(j + 1) % len(src)]
            sp, sq = side(p), side(q)
            if sp >= 0:
                out.append(p)
            if (sp >= 0) != (sq >= 0):
                t = sp / (sp - sq)
                out.append((p[0] + (q[0] - p[0]) * t, p[1] + (q[1] - p[1]) * t))
        if not out:
            return []
    return out


def runs_x(x0, x1, holes, step=8.0):
    # x0 to x1 in pieces no longer than step, cut round the holes (x, half
    # width): (from, to, in a hole).
    cuts = {x0, x1}
    for c, hw in holes:
        for e in (c - hw, c + hw):
            if x0 < e < x1:
                cuts.add(e)
    pts = sorted(cuts)
    out = []
    for a, b in zip(pts, pts[1:]):
        hole = any(abs((a + b) / 2 - c) < hw for c, hw in holes)
        n = max(1, int(math.ceil((b - a) / step)))
        for k in range(n):
            out.append((a + (b - a) * k / n, a + (b - a) * (k + 1) / n, hole))
    return out


if GYM:
    # The floor, out to the walls: in squares (its light baked at each
    # corner), cut to the walls' ring.
    _ring = [P(u, DBU, 0.0)[:2] for u in samples(0, L, 4.0)[:-1]]
    if sum((b[0] - a[0]) * (b[1] + a[1]) for a, b in zip(_ring, _ring[1:] + _ring[:1])) > 0:
        _ring = _ring[::-1]
    _xs = [min(q[0] for q in _ring), max(q[0] for q in _ring)]
    _ys = [min(q[1] for q in _ring), max(q[1] for q in _ring)]
    for gx0 in np.arange(_xs[0], _xs[1], 8.0):
        for gy0 in np.arange(_ys[0], _ys[1], 8.0):
            sq = [(gx0, gy0), (gx0 + 8.0, gy0), (gx0 + 8.0, gy0 + 8.0), (gx0, gy0 + 8.0)]
            cp = clip_convex(sq, _ring)
            if len(cp) >= 3:
                face("woodLight", [(x, y, 0.0) for x, y in cp], (0, 0, 1))

    # The bleachers along each side.
    B = GYM["bleachers"]
    R, RD_B, RISE_B = B["rows"], B["rd"], B["rise"]
    DT_B = R * RD_B
    XF, XB = B["x_front"], B["x_back"]
    Z0_B = B.get("z0", 0.15)
    AW_B = B.get("aisleW", 3.4)
    for side, sg in (("far", -1), ("near", 1)):
        cfg = B[side]
        yf = Y0 if side == "far" else Y1
        Yd = lambda d: yf + sg * d
        lo = lambda d: -XF + (XF - XB) * d / DT_B
        hi = lambda d: COURT_W + XF - (XF - XB) * d / DT_B
        out = (0, -sg, 0)  # toward the court
        holes = [(a, AW_B / 2) for a in B["aisles"]]
        for r in range(R):
            d0, d1 = r * RD_B, (r + 1) * RD_B
            zr = Z0_B + r * RISE_B
            zp = zr - RISE_B if r else 0.0
            # The deck, its front (the riser up from the row in front).
            for xa, xb, _ in runs_x(lo(d0), hi(d0), []):
                ta = lo(d1) + (hi(d1) - lo(d1)) * (xa - lo(d0)) / (hi(d0) - lo(d0))
                tb = lo(d1) + (hi(d1) - lo(d1)) * (xb - lo(d0)) / (hi(d0) - lo(d0))
                face(cfg["deck"], [(xa, Yd(d0), zr), (xb, Yd(d0), zr), (tb, Yd(d1), zr), (ta, Yd(d1), zr)], (0, 0, 1))
                face(cfg["riser"], [(xa, Yd(d0), zp), (xb, Yd(d0), zp), (xb, Yd(d0), zr), (xa, Yd(d0), zr)], out)
            # Its ends, cut back.
            for e, a, b in ((-1, lo(d0), lo(d1)), (1, hi(d0), hi(d1))):
                face(cfg["riser"], [(a, Yd(d0), 0.0), (b, Yd(d1), 0.0), (b, Yd(d1), zr), (a, Yd(d0), zr)], (e, 0, 0))
            # The bench: its plank and the board down its front.
            db0, db1 = d1 - 0.95, d1 - 0.1
            zs = zr + 1.42
            for xa, xb, hole in runs_x(lo(d1) + 0.4, hi(d1) - 0.4, holes):
                if hole:
                    continue
                face(cfg["bench"], [(xa, Yd(db0), zs), (xb, Yd(db0), zs), (xb, Yd(db1), zs), (xa, Yd(db1), zs)], (0, 0, 1))
                face(cfg["bench"], [(xa, Yd(db0), zs - 0.3), (xb, Yd(db0), zs - 0.3), (xb, Yd(db0), zs), (xa, Yd(db0), zs)], out)
                face("black", [(xa, Yd(db0 + 0.1), zr), (xb, Yd(db0 + 0.1), zr), (xb, Yd(db0 + 0.1), zs - 0.3), (xa, Yd(db0 + 0.1), zs - 0.3)], out)
                n = int((xb - xa) / SEAT_W_FLOOR)
                for k in range(n):
                    GYM_SEATS.append((xa + (xb - xa) * (k + 0.5) / n, Yd(d1 - 0.55), zs + 0.03, 0.0, -sg, "bench"))
            # The aisles' half steps.
            if r + 1 < R:
                for a in B["aisles"]:
                    xa, xb = a - AW_B / 2, a + AW_B / 2
                    if xa < lo(d1) or xb > hi(d1):
                        continue
                    dm = d0 + RD_B * 0.5
                    face(cfg["deck"], [(xa, Yd(dm), zr + RISE_B / 2), (xb, Yd(dm), zr + RISE_B / 2), (xb, Yd(d1), zr + RISE_B / 2), (xa, Yd(d1), zr + RISE_B / 2)], (0, 0, 1))
                    face(cfg["riser"], [(xa, Yd(dm), zr), (xb, Yd(dm), zr), (xb, Yd(dm), zr + RISE_B / 2), (xa, Yd(dm), zr + RISE_B / 2)], out)
        # Behind the last row up to the wall's band: its back.
        zl = Z0_B + (R - 1) * RISE_B
        for xa, xb, _ in runs_x(lo(DT_B), hi(DT_B), []):
            face(cfg["riser"], [(xa, Yd(DT_B), zl), (xb, Yd(DT_B), zl), (xb, Yd(DT_B), BAL["band"][0]), (xa, Yd(DT_B), BAL["band"][0])], out)
    print("bleacher seats", len(GYM_SEATS))

    # The press row along the far sideline: its tables' fronts the game's
    # strip of screens, their black tops, the chairs behind.
    PR = GYM.get("press")
    if PR:
        px0, px1 = PR["x"]
        yfr, yb = -PR["front"], -PR["front"] - PR["deep"]
        h = PR["h"]
        for xa, xb, _ in runs_x(px0, px1, [], 6.0):
            ua, ub = (xa - px0) / BOARD_P, (xb - px0) / BOARD_P
            acc("wall").poly([(xa, yfr, 0.0), (xb, yfr, 0.0), (xb, yfr, h), (xa, yfr, h)], [(ua, 0), (ub, 0), (ub, 1), (ua, 1)])
            face("black", [(xa, yfr, h), (xb, yfr, h), (xb, yb, h), (xa, yb, h)], (0, 0, 1))
            face("black", [(xa, yb, 0.0), (xb, yb, 0.0), (xb, yb, h), (xa, yb, h)], (0, -1, 0))
        for e, x in ((-1, px0), (1, px1)):
            face("black", [(x, yfr, 0.0), (x, yb, 0.0), (x, yb, h), (x, yfr, h)], (e, 0, 0))
        n = int((px1 - px0) / PR.get("every", 2.4))
        for k in range(n):
            GYM_SEATS.append((px0 + (px1 - px0) * (k + 0.5) / n, yb - PR.get("chairs", 1.4), 1.45, 0.0, 1.0, "lower"))

    # Behind each basket: b feet back from the baseline, y across.
    def exy(sd, b, y):
        return (-b if sd < 0 else COURT_W + b, y)

    def eface(name, sd, pts, out):
        # (out: "court" - toward the floor, "back", "up", "lo" / "hi" in y.)
        o = {"court": (-sd, 0, 0), "back": (sd, 0, 0), "up": (0, 0, 1), "lo": (0, -1, 0), "hi": (0, 1, 0)}[out]
        face(name, [(*exy(sd, b, y), z) for b, y, z in pts], o)

    def ebox(name, sd, b0, b1, y0, y1, z0, z1, front=None):
        eface(name, sd, [(b0, y0, z1), (b1, y0, z1), (b1, y1, z1), (b0, y1, z1)], "up")
        eface(front or name, sd, [(b0, y0, z0), (b0, y1, z0), (b0, y1, z1), (b0, y0, z1)], "court")
        eface(front or name, sd, [(b0, y0, z0), (b1, y0, z0), (b1, y0, z1), (b0, y0, z1)], "lo")
        eface(front or name, sd, [(b0, y1, z0), (b1, y1, z0), (b1, y1, z1), (b0, y1, z1)], "hi")

    GYM_FENCES = []  # (from, to): a barrier's run, made once pipe() is

    for sd, key in ((-1, "left"), (1, "right")):
        for it in GYM["ends"][key]:
            k = it["kind"]
            if k == "chairs":
                y0, y1 = it["y"]
                holes = [(a, it.get("aisleW", 3.6) / 2) for a in it.get("aisles", ())]
                for r in range(it["rows"]):
                    b = it["b"] + r * it.get("pitch", 2.6)
                    for ya, yb, hole in runs_x(y0, y1, holes, 1e9):
                        if hole:
                            continue
                        n = int((yb - ya) / SEAT_W_FLOOR)
                        for j in range(n):
                            x, y = exy(sd, b, ya + (yb - ya) * (j + 0.5) / n)
                            GYM_SEATS.append((x, y, it.get("z", 0.0) + 1.45, -float(sd), 0.0, "lower"))
            elif k == "platform":
                b0, b1 = it["b"]
                y0, y1 = it["y"]
                for ya, yb, _ in runs_x(y0, y1, [], 8.0):
                    for ba, bb, _ in runs_x(b0, b1, [], 8.0):
                        eface(it.get("mat", "alum"), sd, [(ba, ya, it["h"]), (bb, ya, it["h"]), (bb, yb, it["h"]), (ba, yb, it["h"])], "up")
                eface(it.get("front", "riser"), sd, [(b0, y0, 0.0), (b0, y1, 0.0), (b0, y1, it["h"]), (b0, y0, it["h"])], "court")
                eface(it.get("front", "riser"), sd, [(b0, y0, 0.0), (b1, y0, 0.0), (b1, y0, it["h"]), (b0, y0, it["h"])], "lo")
                eface(it.get("front", "riser"), sd, [(b0, y1, 0.0), (b1, y1, 0.0), (b1, y1, it["h"]), (b0, y1, it["h"])], "hi")
            elif k == "risers":
                y0, y1 = it["y"]
                rr, rdd, rs = it["rows"], it["rd"], it["rise"]
                holes = [(a, AW_B / 2) for a in it.get("aisles", ())]
                for r in range(rr):
                    b0, b1 = it["b"] + r * rdd, it["b"] + (r + 1) * rdd
                    zr = it.get("z0", 0.15) + r * rs
                    zp = zr - rs if r else 0.0
                    for ya, yb, _ in runs_x(y0, y1, [], 8.0):
                        eface(it["deck"], sd, [(b0, ya, zr), (b1, ya, zr), (b1, yb, zr), (b0, yb, zr)], "up")
                        eface(it["riser"], sd, [(b0, ya, zp), (b0, yb, zp), (b0, yb, zr), (b0, ya, zr)], "court")
                    eface(it["riser"], sd, [(b0, y0, 0.0), (b1, y0, 0.0), (b1, y0, zr), (b0, y0, zr)], "lo")
                    eface(it["riser"], sd, [(b0, y1, 0.0), (b1, y1, 0.0), (b1, y1, zr), (b0, y1, zr)], "hi")
                    if it.get("bench"):
                        zs = zr + 1.42
                        for ya, yb, hole in runs_x(y0 + 0.3, y1 - 0.3, holes):
                            if hole:
                                continue
                            eface(it["bench"], sd, [(b1 - 0.95, ya, zs), (b1 - 0.1, ya, zs), (b1 - 0.1, yb, zs), (b1 - 0.95, yb, zs)], "up")
                            eface(it["bench"], sd, [(b1 - 0.95, ya, zs - 0.3), (b1 - 0.95, yb, zs - 0.3), (b1 - 0.95, yb, zs), (b1 - 0.95, ya, zs)], "court")
                            n = int((yb - ya) / SEAT_W_FLOOR)
                            for j in range(n):
                                x, y = exy(sd, b1 - 0.55, ya + (yb - ya) * (j + 0.5) / n)
                                GYM_SEATS.append((x, y, zs + 0.03, -float(sd), 0.0, "bench"))
                zl = it.get("z0", 0.15) + (rr - 1) * rs
                bl = it["b"] + rr * rdd
                eface(it["riser"], sd, [(bl, y0, 0.0), (bl, y1, 0.0), (bl, y1, zl), (bl, y0, zl)], "back")
            elif k == "fence":
                # A barrier of steel railings, a gap where people come through.
                for (b0, y0), (b1, y1) in it["runs"]:
                    GYM_FENCES.append((exy(sd, b0, y0), exy(sd, b1, y1), it.get("h", 3.5)))
            elif k == "people":
                # (Stood on a platform - the band: so many to a square foot.)
                b0, b1 = it["b"]
                y0, y1 = it["y"]
                for ba in np.arange(b0 + 1.0, b1 - 0.5, it.get("pitch", 2.2)):
                    for ya in np.arange(y0 + 1.0, y1 - 0.5, SEAT_W_FLOOR):
                        x, y = exy(sd, ba, ya)
                        GYM_SEATS.append((x, y, it["z"] + 1.45, -float(sd), 0.0, "bench"))
    for (xa, ya), (xb, yb), h in GYM_FENCES:
        pipe("black", (xa, ya, h), (xb, yb, h), 0.06, 4, step=8.0)
        pipe("black", (xa, ya, 0.4), (xb, yb, 0.4), 0.05, 4, step=8.0)
        ln = math.hypot(xb - xa, yb - ya)
        n = int(ln / 0.45)
        for k in range(n + 1):
            x, y = xa + (xb - xa) * k / n, ya + (yb - ya) * k / n
            pipe("black", (x, y, 0.4), (x, y, h), 0.025, 4)
    print("gym seats", len(GYM_SEATS))
    # The wood pilasters up the upper deck's front.
    for u in BAL_PILASTERS:
        (_, _), (nx, ny), _ = base(u)
        zb1, ztop = BAL["band"][1], BAL["top"]
        box("wood", P(u, DBU - 0.12, (zb1 + ztop - 0.35) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.14, 0.4, (ztop - 0.35 - zb1) / 2))
    # The media gondola hung over the near side's top rows: a wood front with
    # a lit strip along its foot, dark inside, posts down into the rows, and
    # the stair box up to it in the middle.
    GB = GYM.get("booth")
    if GB:
        bx0, bx1 = GB["x"]
        gy0, gy1 = GB["y"]
        gz0, gz1 = GB["z"]
        for xa, xb, _ in runs_x(bx0, bx1, [], 8.0):
            face("woodDark", [(xa, gy0, gz0 + 0.6), (xb, gy0, gz0 + 0.6), (xb, gy0, gz1), (xa, gy0, gz1)], (0, -1, 0))
            face("stepLight", [(xa, gy0 - 0.05, gz0 + 0.3), (xb, gy0 - 0.05, gz0 + 0.3), (xb, gy0 - 0.05, gz0 + 0.6), (xa, gy0 - 0.05, gz0 + 0.6)], (0, -1, 0))
            face("cream", [(xa, gy0 - 0.4, gz0 - 0.9), (xb, gy0 - 0.4, gz0 - 0.9), (xb, gy0 - 0.4, gz0 + 0.3), (xa, gy0 - 0.4, gz0 + 0.3)], (0, -1, 0))
            face("cream", [(xa, gy0 - 0.4, gz0 - 0.9), (xb, gy0 - 0.4, gz0 - 0.9), (xb, gy1, gz0 - 0.9), (xa, gy1, gz0 - 0.9)], (0, 0, -1))
            face("cream", [(xa, gy0, gz1), (xb, gy0, gz1), (xb, gy0 + 0.8, gz1), (xa, gy0 + 0.8, gz1)], (0, 0, 1))
            face("black", [(xa, gy0 + 0.8, gz1), (xb, gy0 + 0.8, gz1), (xb, gy1, gz1 + 6.0), (xa, gy1, gz1 + 6.0)], (0, -1, 0))
            face("black", [(xa, gy0 + 0.8, gz0 + 0.3), (xb, gy0 + 0.8, gz0 + 0.3), (xb, gy1, gz0 + 0.3), (xa, gy1, gz0 + 0.3)], (0, 0, 1))
        for e, x in ((-1, bx0), (1, bx1)):
            face("woodDark", [(x, gy0, gz0 - 0.9), (x, gy1, gz0 - 0.9), (x, gy1, gz1), (x, gy0, gz1)], (e, 0, 0))
        for x in GB.get("posts", ()):
            box("cream", (x, gy0 + 0.6, (GB["post_z"] + gz0 - 0.9) / 2), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (0.6, 0.6, (gz0 - 0.9 - GB["post_z"]) / 2))
        st = GB.get("stair")
        if st:
            sx0, sx1 = st["x"]
            sy0 = st["y"]
            sz0 = st["z"]
            ztop = gz0 - 0.9
            face("cream", [(sx0, sy0, sz0), (sx1, sy0, sz0), (sx1, sy0, ztop), (sx0, sy0, ztop)], (0, -1, 0))
            for e, x in ((-1, sx0), (1, sx1)):
                face("cream", [(x, sy0, sz0), (x, gy1, sz0), (x, gy1, ztop), (x, sy0, ztop)], (e, 0, 0))
            dw = st.get("door", 3.0)
            face("black", [(47 - dw / 2, sy0 - 0.05, sz0), (47 + dw / 2, sy0 - 0.05, sz0), (47 + dw / 2, sy0 - 0.05, sz0 + 7.0), (47 - dw / 2, sy0 - 0.05, sz0 + 7.0)], (0, -1, 0))

# A handrail up the middle of each of the upper deck's aisles (it is
# steep): in runs of five rows a row apart, a post at each end of a run and
# in its middle.
for a in UPPER_AISLES:
    for r0 in range(0, UR - 1, 6):
        rows = list(range(r0, min(r0 + 5, UR - 1)))
        if len(rows) < 2:
            continue
        pts = [P(a, UD[r] + URD * 0.5, UZ[r] + RAIL_H) for r in rows]
        for p, q in zip(pts, pts[1:]):
            pipe("steel", p, q, 0.07, 4)
        for k in sorted({0, len(rows) // 2, len(rows) - 1}):
            p = pts[k]
            pipe("steel", (p[0], p[1], UZ[rows[k]]), p, 0.06, 4)
for a, b, r in VOM_RAILS:
    pipe("steel", a, b, r, 4)
for a, b in END_RAIL_LOOPS:
    pipe("alum", a, b, 0.06, 4)
for u, z0, z1, *dc in COLUMNS:
    (_, _), (nx, ny), _ = base(u)
    box(SPEC.get("COLUMN_MAT", "column"), P(u, dc[0] if dc else DB + 1.0, (z0 + z1) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.65, 0.65, (z1 - z0) / 2))
GREEN_UPS = []  # (x, y, z) of each post's top: a green light up at the canopy
for u in RAFTER_POSTS:
    (_, _), (nx, ny), _ = base(u)
    box("black", P(u, DRF + 0.6, (ZR + 1.0 + ZCAN) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.5, 0.5, (ZCAN - ZR - 1.0) / 2))
    x, y, _ = P(u, DRF - 0.2, 0)
    GREEN_UPS.append((x, y, ZCAN - 2.0))
if SPEC.get("TOP") == "rafters":
    # The back wall's pilasters, one at each aisle.
    for a in UPPER_AISLES:
        (_, _), (nx, ny), _ = base(a)
        box("pilaster", P(a, DBAR - 0.3, (ZBAR + ZUND) / 2), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.3, 1.1, (ZUND - ZBAR) / 2))


# The deck, in squares (its light baked at each corner: brighter over the
# court than out over the stands).
RG = 20.0
gx = np.linspace(BX0, BX1, int(math.ceil((BX1 - BX0) / RG)) + 1)
gy = np.linspace(BY0, BY1, int(math.ceil((BY1 - BY0) / RG)) + 1)
ROOF = SPEC.get("ROOF")
for i in range(len(gx) - 1):
    for j in range(len(gy) - 1):
        face(SPEC.get("ROOF_MAT", "ceiling") if ROOF == "frames" else "roof", [(gx[i], gy[j], ZROOF), (gx[i + 1], gy[j], ZROOF), (gx[i + 1], gy[j + 1], ZROOF), (gx[i], gy[j + 1], ZROOF)], (0, 0, -1))
# The trusses across it: top and bottom chords, the web between them
# (verticals and diagonals); the purlins along it from truss to truss under
# the deck.
TRUSS_X = [float(x) for x in np.arange(-110, 210, 34)]
TOP, BOT = ZROOF - 2, ZROOF - 14
PANEL = 12.0
if ROOF == "frames":
    TRUSS_X = []
for x in TRUSS_X:
    beam("steel", (x, BY0 + 10, TOP), (x, BY1 - 10, TOP), 1.4, 1.4, step=PANEL)
    beam("steel", (x, BY0 + 10, BOT), (x, BY1 - 10, BOT), 1.4, 1.4, step=PANEL)
    ys = np.arange(BY0 + 10, BY1 - 10, PANEL)
    for i, y in enumerate(ys[:-1]):
        z0, z1 = (TOP, BOT) if i % 2 else (BOT, TOP)
        beam("steel", (x, y, z0), (x, ys[i + 1], z1), 0.6, 0.6)
        beam("steel", (x, y, BOT + 0.7), (x, y, TOP - 0.7), 0.5, 0.5)
for xa, xb in zip(TRUSS_X, TRUSS_X[1:]):
    for y in np.arange(BY0 + 16, BY1 - 10, 24):
        beam("steel", (xa + 0.7, y, TOP - 1.2), (xb - 0.7, y, TOP - 1.2), 0.5, 1.0, step=PANEL)
# CEILING "vaults": the roof's underside in grey vaults between the
# trusses, VAULTS a bay, each from under the top chords up to the deck -
# in pieces 10 ft along, so its light is baked down each.
if SPEC.get("CEILING") == "vaults":
    VZ0, VZ1 = ZROOF - SPEC.get("VAULT_RISE", 5.5), ZROOF - 0.4
    VSEG = 8
    NV = SPEC.get("VAULTS", 3)
    vy = np.linspace(BY0 + 10, BY1 - 10, int(math.ceil((BY1 - BY0 - 20) / 10)) + 1)
    for xa, xb in zip(TRUSS_X, TRUSS_X[1:]):
        for h in range(NV):
            x0 = xa + (xb - xa) * h / NV
            x1 = xa + (xb - xa) * (h + 1) / NV
            prof = [(x0 + (x1 - x0) * k / VSEG, VZ0 + (VZ1 - VZ0) * math.sin(math.pi * k / VSEG)) for k in range(VSEG + 1)]
            for (pa, za), (pb, zb) in zip(prof, prof[1:]):
                for ya, yb in zip(vy, vy[1:]):
                    face("ceiling", [(pa, ya, za), (pb, ya, zb), (pb, yb, zb), (pa, yb, za)], (0, 0, -1))
# The catwalk: a ring of grating over the floor (a toe board and two rails
# each side, posts every 6 ft), hung from the trusses' bottom chords - and
# where it runs along a truss's bay, from struts across the bay - the court
# lights under it.
# (CZ - a building without one, Cameron Indoor's: where the game hangs
# the banners from, ten feet over it - see bowlGl.ts bannerRuns.)
CZ = SPEC.get("CZ", 98.0)
CW_X0, CW_X1, CW_Y0, CW_Y1 = -22.0, COURT_W + 22.0, -26.0, 76.0
CWW = 4.0
CW_LEGS = [
    ((CW_X0, CW_Y0), (CW_X1, CW_Y0)),
    ((CW_X1, CW_Y0), (CW_X1, CW_Y1)),
    ((CW_X1, CW_Y1), (CW_X0, CW_Y1)),
    ((CW_X0, CW_Y1), (CW_X0, CW_Y0)),
]
if ROOF == "frames":
    CW_LEGS = []
for (xa, ya), (xb, yb) in CW_LEGS:
    ln = math.hypot(xb - xa, yb - ya)
    dx, dy = (xb - xa) / ln, (yb - ya) / ln
    ox, oy = -dy, dx
    # (Past the corners by half its width, so the legs meet.)
    a0 = (xa - dx * CWW / 2, ya - dy * CWW / 2)
    b0 = (xb + dx * CWW / 2, yb + dy * CWW / 2)
    beam("steel", (a0[0], a0[1], CZ), (b0[0], b0[1], CZ), CWW, 0.35, step=9)
    for sd in (-1, 1):
        ex, ey = ox * sd * (CWW / 2 - 0.05), oy * sd * (CWW / 2 - 0.05)
        beam("steel", (a0[0] + ex, a0[1] + ey, CZ + 0.42), (b0[0] + ex, b0[1] + ey, CZ + 0.42), 0.08, 0.5, step=9)
        for hz in (1.9, 3.5):
            pipe("steel", (a0[0] + ex, a0[1] + ey, CZ + hz), (b0[0] + ex, b0[1] + ey, CZ + hz), 0.08, 4, step=9)
        n = max(1, int(round(ln / 6)))
        for k in range(n + 1):
            px, py = xa + (xb - xa) * k / n + ex, ya + (yb - ya) * k / n + ey
            pipe("steel", (px, py, CZ + 0.17), (px, py, CZ + 3.5), 0.07, 4)
    # Its hangers, each side, up to a bottom chord.
    if abs(dx) > 0.5:
        hang = [(x, ya) for x in TRUSS_X if min(xa, xb) < x < max(xa, xb)]
    else:
        xl = max(x for x in TRUSS_X if x < xa)
        xr = min(x for x in TRUSS_X if x > xa)
        hang = []
        for k in range(1, 6):
            y = ya + (yb - ya) * k / 6
            beam("steel", (xl + 0.7, y, BOT - 0.4), (xr - 0.7, y, BOT - 0.4), 0.6, 0.8, step=PANEL)
            hang.append((xa, y))
    for hx, hy in hang:
        for sd in (-1, 1):
            px, py = hx + ox * sd * (CWW / 2 + 0.15), hy + oy * sd * (CWW / 2 + 0.15)
            pipe("steel", (px, py, CZ - 0.1), (px, py, BOT - 0.7), 0.06, 4, step=7)
            beam("steel", (px - ox * sd * 0.4, py - oy * sd * 0.4, CZ - 0.25), (px + ox * sd * 0.2, py + oy * sd * 0.2, CZ - 0.25), 0.3, 0.2)
LIGHTS = []
for (xa, ya), (xb, yb) in CW_LEGS:
    n = int(math.hypot(xb - xa, yb - ya) / 9)
    for k in range(n):
        t = (k + 0.5) / n
        x, y = xa + (xb - xa) * t, ya + (yb - ya) * t
        LIGHTS.append((x, y, CZ - 1.2))
        A = acc("fixture")
        A.poly([(x - 0.7, y - 0.7, CZ - 1.6), (x + 0.7, y - 0.7, CZ - 1.6), (x + 0.7, y + 0.7, CZ - 1.6), (x - 0.7, y + 0.7, CZ - 1.6)])
        beam("steel", (x, y, CZ - 1.4), (x, y, CZ), 1.6, 1.6)
# ROOF "frames" (Cameron Indoor's): no catwalk, no trusses - the steel
# frames across the building (FRAMES: so many, so far apart, either side of
# center court), each a deep member up the side walls from over the top
# row, round a big curve at the knee into the rafter across, cream; purlins
# from frame to frame under the ceiling's boards; and over everything rows
# of hanging lamps (a dome on a stem), two between each pair of frames -
# the court's light theirs.
PENDANTS = []  # (x, y, z of the lamp's mouth)
if ROOF == "frames":
    FR = SPEC["FRAMES"]
    _fd, _fw = FR.get("depth", 4.0), FR.get("width", 1.6)
    _zb = FR["bottom"]
    _zs = ZP + FR.get("spring", 4.0)
    _yw0, _yw1 = Y0 - (DTOP + 2.0), Y1 + (DTOP + 2.0)
    _R = _zb + _fd / 2 - _zs
    FRAME_X = [COURT_W / 2 + FR["every"] * (k - (FR["n"] - 1) / 2) for k in range(FR["n"])]
    for x in FRAME_X:
        for sd, yw in ((1, _yw0), (-1, _yw1)):
            y0 = yw + sd * _fd / 2
            # Up the wall, round the knee.
            beam("cream", (x, y0, ZP + 0.6), (x, y0, _zs), _fw, _fd, step=6.0)
            for k in range(12):
                a0, a1 = math.pi * k / 24, math.pi * (k + 1) / 24
                p0 = (x, y0 + sd * _R * (1 - math.cos(a0)), _zs + _R * math.sin(a0))
                p1 = (x, y0 + sd * _R * (1 - math.cos(a1)), _zs + _R * math.sin(a1))
                beam("cream", p0, p1, _fw, _fd)
        # The rafter across.
        beam("cream", (x, _yw0 + _fd / 2 + _R, _zb + _fd / 2), (x, _yw1 - _fd / 2 - _R, _zb + _fd / 2), _fw, _fd, step=8.0)
    # The purlins, frame to frame (and on to the end walls).
    _xs = [X0 - DTOP - 2.0] + FRAME_X + [X1 + DTOP + 2.0]
    for xa, xb in zip(_xs, _xs[1:]):
        for y in np.arange(_yw0 + 10.0, _yw1 - 5.0, 13.0):
            beam("cream", (xa + _fw / 2, y, ZROOF - 0.9), (xb - _fw / 2, y, ZROOF - 0.9), 0.6, 1.6, step=8.0)
    # The lamps.
    _zl = ZROOF - FR.get("drop", 7.0)
    for xa, xb in zip(_xs, _xs[1:]):
        n = max(1, int(round((xb - xa) / 13.0)))
        for k in range(n):
            x = xa + (xb - xa) * (k + 0.5) / n
            for y in np.arange(_yw0 + 8.0, _yw1 - 4.0, 13.0):
                PENDANTS.append((x, float(y), _zl))
    for x, y, z in PENDANTS:
        pipe("steel", (x, y, z + 1.3), (x, y, ZROOF - 0.05), 0.05, 4)
        for k in range(8):
            a0, a1 = 2 * math.pi * k / 8, 2 * math.pi * (k + 1) / 8
            o0, o1 = (math.cos(a0), math.sin(a0)), (math.cos(a1), math.sin(a1))
            # The dome: wide at its mouth, to the stem; its mouth lit.
            face("cream", [(x + o0[0] * 1.1, y + o0[1] * 1.1, z), (x + o1[0] * 1.1, y + o1[1] * 1.1, z), (x + o1[0] * 0.35, y + o1[1] * 0.35, z + 1.3), (x + o0[0] * 0.35, y + o0[1] * 0.35, z + 1.3)], ((o0[0] + o1[0]), (o0[1] + o1[1]), 0.6))
        face("fixture", [(x + math.cos(2 * math.pi * k / 8) * 0.9, y + math.sin(2 * math.pi * k / 8) * 0.9, z + 0.05) for k in range(8)], (0, 0, -1))
        if -30 < x < COURT_W + 30 and -25 < y < 75:
            LIGHTS.append((x, y, z))
    print("frames", len(FRAME_X), "lamps", len(PENDANTS), "over the court", len(LIGHTS))
if SPEC.get("TOP") == "rafters":
    # TD Garden's ring of house lights just inside the canopy's edge: rows
    # of three boxes, each out across the ring, hung from the bottom chords.
    for dd, gap in ((DCF - 6.0, 18.0), (DCF - 16.0, 22.0)):
        _run = run_at(dd)
        for sft in np.arange(gap / 2, _run[-1], gap):
            u = u_at(_run, sft)
            (_, _), (nx, ny), _ = base(u)
            for k in (-1, 0, 1):
                x, y, _ = P(u, dd + k * 2.4, 0)
                z = BOT - 1.5
                tx, ty = -ny * 1.0, nx * 1.0
                ox, oy = nx * 0.8, ny * 0.8
                face("fixture", [(x - tx - ox, y - ty - oy, z), (x + tx - ox, y + ty - oy, z), (x + tx + ox, y + ty + oy, z), (x - tx + ox, y - ty + oy, z)], (0, 0, -1))
                box("steel", (x, y, z + 0.4), ((nx, ny, 0), (-ny, nx, 0), (0, 0, 1)), (0.9, 1.1, 0.38))


def speaker(x, y, top, fx, fy, boxes=5, w=2.8, h=1.0, d=1.7):
    # A line array hung under the catwalk at (x, y), aimed out at the upper
    # deck: its frame, the boxes each hinged at its back top on the one
    # over it, a little more down each.
    ax, ay = (fx, fy, 0.0), (-fy, fx, 0.0)
    box("steel", (x, y, top - 0.12), (ax, ay, (0, 0, 1)), (d * 0.55, w * 0.55, 0.12))
    for sd in (-1, 1):
        px, py = x + ay[0] * sd * w * 0.4, y + ay[1] * sd * w * 0.4
        pipe("steel", (px, py, top), (px, py, CZ - 0.17), 0.04, 4)
    tilt = math.radians(4)
    hinge = Vector((x - fx * d * 0.5, y - fy * d * 0.5, top - 0.25))
    for k in range(boxes):
        tilt += math.radians(2.0 + 2.5 * k)
        down = Vector((fx * math.sin(tilt), fy * math.sin(tilt), -math.cos(tilt)))
        fwd = Vector((fx * math.cos(tilt), fy * math.cos(tilt), math.sin(tilt)))
        box("black", tuple(hinge + fwd * (d / 2) + down * (h / 2)), (fwd, ay, -down), (d / 2, w / 2, h / 2 * 0.96))
        hinge = hinge + down * h


SPEAKER_TOP = CZ - 1.0
for x, y, fx, fy in [] if ROOF == "frames" else [
    (COURT_W / 2 - 26, CW_Y0, 0, -1), (COURT_W / 2 + 26, CW_Y0, 0, -1),
    (COURT_W / 2 - 26, CW_Y1, 0, 1), (COURT_W / 2 + 26, CW_Y1, 0, 1),
    (CW_X0, 25.0, -1, 0), (CW_X1, 25.0, 1, 0),
]:
    speaker(x + fx * 0.3, y + fy * 0.3, SPEAKER_TOP, fx, fy)
# The banners' pipe (see bannerData.ts: the banners hang from it over the
# far side's upper deck), clamped under the bottom chords it crosses.
BAN_Y = Y0 - DBU - 18
BATTEN_Z = ZROOF - 15.8 if ROOF != "frames" else CZ + 10
pipe("steel" if ROOF != "frames" else "cream", (COURT_W / 2 - 76, BAN_Y, BATTEN_Z), (COURT_W / 2 + 76, BAN_Y, BATTEN_Z), 0.2, 8, step=12)
for x in TRUSS_X:
    if COURT_W / 2 - 76 < x < COURT_W / 2 + 76:
        pipe("steel", (x, BAN_Y, BATTEN_Z), (x, BAN_Y, BOT - 0.7), 0.06, 4)


def text_polys(body, size):
    """`body` set in Blender's own font: its letters as triangles (x, y),
    the middle of it at 0."""
    import bmesh

    cu = bpy.data.curves.new("t", "FONT")
    cu.body = body
    cu.size = size
    cu.align_x = "CENTER"
    cu.align_y = "CENTER"
    ob = bpy.data.objects.new("t", cu)
    scene.collection.objects.link(ob)
    dg = bpy.context.evaluated_depsgraph_get()
    me = bpy.data.meshes.new_from_object(ob.evaluated_get(dg))
    bm = bmesh.new()
    bm.from_mesh(me)
    bmesh.ops.triangulate(bm, faces=bm.faces[:])
    out = [[(v.co.x, v.co.y) for v in f.verts] for f in bm.faces]
    bm.free()
    bpy.data.objects.remove(ob)
    bpy.data.curves.remove(cu)
    bpy.data.meshes.remove(me)
    # (Gone from the view layer's list of objects as well.)
    bpy.context.view_layer.update()
    return out


# EXIT over each way out: a dark box, the word lit red on its face.
EXIT_W, EXIT_H, EXIT_D = 1.5, 0.72, 0.3
EXIT_TEXT = text_polys("EXIT", 1.0)
_tx = [p[0] for t in EXIT_TEXT for p in t]
_ty = [p[1] for t in EXIT_TEXT for p in t]
_k = min((EXIT_W - 0.5) / (max(_tx) - min(_tx)), (EXIT_H - 0.34) / (max(_ty) - min(_ty)))
_mx, _my = (max(_tx) + min(_tx)) / 2, (max(_ty) + min(_ty)) / 2


def exit_sign(x, y, z, fx, fy):
    f = Vector((fx, fy, 0)).normalized()
    r = Vector((f.y, -f.x, 0))  # its right, as one facing it sees it
    up = Vector((0, 0, 1))
    c = Vector((x, y, z))
    box("black", c, (f, r, up), (EXIT_D / 2, EXIT_W / 2, EXIT_H / 2))
    # (Its letters stood a little off the face: the game keeps a point to
    # a hundredth of a foot.)
    o = c + f * (EXIT_D / 2 + 0.05)
    for t in EXIT_TEXT:
        face("exitSign", [o + r * ((px - _mx) * _k) + up * ((py - _my) * _k) for px, py in t], f)


for e in EXITS:
    exit_sign(*e)
print("exit signs", len(EXITS), "letters", len(EXIT_TEXT), "triangles each")

# ---- Seats and fans ----
CELL = INFO.get("cell") or {"P": 16, "CW": 42, "CH": 54, "COLS": 1, "n": 1, "ybFromBottom": 0.3}
ATW = CELL["CW"] * CELL["COLS"]
ATH = CELL["CH"] * math.ceil(CELL["n"] / CELL["COLS"])
CELL_W = CELL["CW"] / CELL["P"]
CELL_H = CELL["CH"] / CELL["P"]
SEAT_W = 1.75
SEATS = []  # (x, y, z of the seat pan, facing (nx, ny))


def row_seats(d_back, z_tread, holes, kind, holes_u=()):
    # Seats along the path at this offset, every SEAT_W along the row
    # (measured on the row itself, round the corners too), none in the
    # aisles or over a tunnel (holes: (u, half its width in feet); holes_u:
    # in u).
    holes_u = [(c, feet_to_u(c, d_back, hw)) for c, hw in holes] + list(holes_u)
    # (Each seat where its share of the row's length falls between two of
    # the points measured - not at the nearer: round a corner far back a
    # step of u is several feet of the row, and seats snapped to them sat
    # on each other.)
    # (And at the ends of the straights and the corners: a step across one
    # of them is a foot of the straight and many of the corner.)
    step = 0.1
    us = np.unique(np.concatenate([np.arange(0, L, step), SEG_U, [L]]))
    us = us[us <= L]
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
        while j < len(acc_len) - 2 and acc_len[j + 1] < target:
            j += 1
        f = (target - acc_len[j]) / max(1e-9, acc_len[j + 1] - acc_len[j])
        u = us[j] + (us[j + 1] - us[j]) * min(1.0, max(0.0, f))
        if any(abs(((u - c + L / 2) % L) - L / 2) < hw for c, hw in holes_u):
            continue
        (px, py), (nx, ny), _ = base(u)
        SEATS.append((px + nx * d_back, py + ny * d_back, z_tread + 1.45, -nx, -ny, kind))


aisle_holes = [(a, AW / 2 + 0.6) for a in AISLES]
for r in range(LR if LOWER else 0):
    holes = list(aisle_holes)
    if r >= CORNER_ROW0:
        holes += [(a, AW / 2 + 0.6) for a in LOWER_EXTRA]
    if T_ROW0 <= r < T_ROW1:
        holes += [(t, TW / 2 + 0.8) for t in TUNNELS]
    if r < CV_ROWS:
        holes += [(c, cv_hw(r) + 0.9) for c in CV_U]
    row_seats(D[r + 1] - 1.1, Z[r], holes, "lower")
for sl in SLS:
    # (None where a box's column stands.)
    col_holes = [(u, 1.3) for u, z0, *_ in COLUMNS if abs(z0 - sl["za"]) < 0.01]
    for d, z, kind in ((DB + 3.0 - 1.1, sl["za"], "bal"), (sl["dg"] - 1.1, sl["zb2"], "bal")):
        if SPEC.get("BOX_PANELS") and z == sl["zb2"]:
            continue  # (one row in each box, at its front)
        row_seats(d, z, aisle_holes + (col_holes if z == sl["za"] else []), kind)
if T2:
    mid_holes = [(a, AW / 2 + 0.6) for a in MID_AISLES]
    for r in range(TR):
        row_seats(TD[r + 1] - 1.1, TZ[r], mid_holes, "bal")
for r in range(UR):
    holes = [(a, AW / 2 + 0.6) for a in UPPER_AISLES] + [(c + k, hw + 0.6) for c, hw in UPPER_HOLES for k in (-L, 0.0, L)]
    row_seats(UD[r + 1] - 1.1, UZ[r], holes, "upper", VOM_SEATS if V0 <= r < U_T1 else ())
for d, z in RAFTER_SEATS:
    row_seats(d, z, [], "upper")
SEATS += FLOOR_SEATS + GYM_SEATS
print("seats", len(SEATS), {k: sum(1 for st in SEATS if st[5] == k) for k in ("lower", "bal", "upper")})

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
    if kind == "bench":
        continue  # (a bench row's plank is built with the bleachers)
    # (fx, fy): the way he faces, toward the floor; (rx, ry) along the row.
    rx, ry = -fy, fx
    for pts in SEAT_FACES:
        S.poly([(x + rx * a + fx * b, y + ry * a + fy * b, z + c) for a, b, c in pts])

FILL = {"lower": 0.94, "bal": 0.7, "upper": 0.88, "bench": 0.94}
FANS = []
if EXPORT:
    FILL = {"lower": 0.0, "bal": 0.0, "upper": 0.0, "bench": 0.0}
for i, (x, y, z, fx, fy, kind) in enumerate(SEATS):
    if rng.random() < FILL[kind]:
        FANS.append((x + fx * 0.15 + (rng.random() - 0.5) * 0.3, y + fy * 0.15, z, rng.randrange(CELL["n"])))
# A few up in the suites, stood about behind the glass.
for sl in SLS:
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
if ROOF == "frames":
    # (Each lamp straight down, a wide cone; the ones out over the stands
    # dimmer - their light is the house's.)
    LAMP = float(os.environ.get("LAMP_POWER", str(SPEC.get("LAMP_POWER", 20000))))
    for i, (x, y, z) in enumerate(PENDANTS):
        over = -30 < x < COURT_W + 30 and -25 < y < 75
        add_spot(f"lamp{i}", (x, y, z - 0.2), (x, y, 0.0), LAMP * (1.0 if over else 0.35), 100, 0.7, color=tuple(SPEC.get("LAMP_COLOR", (1.0, 0.93, 0.82))))
    LIGHTS = []
for i, (x, y, z) in enumerate(LIGHTS):
    # Each at the court, a little past the middle of it from where it hangs.
    ax = min(COURT_W - 6, max(6, x)) * 0.6 + COURT_W / 2 * 0.4
    ay = min(44, max(6, y)) * 0.6 + 25 * 0.4
    add_spot(f"court{i}", (x, y, z), (ax, ay, 0), COURT_POWER, 62, 0.55)
HOUSE = float(os.environ.get("HOUSE_POWER", str(SPEC.get("HOUSE", 0.3))))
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

# The light in each of the upper deck's tunnels (the concourse's, warm),
# and out of its mouth over the walkway.
PORTAL_POWER = {
    "out": float(os.environ.get("PORTAL_LAMP", "120")),
    "down": float(os.environ.get("PASSAGE_LAMP", "200")),
    "wall": float(os.environ.get("CONCOURSE_LAMP", "150")),
}
for i, (at, aim, size, kind) in enumerate(PORTAL_LAMPS):
    add_area(f"portal{i}", at, size, PORTAL_POWER[kind], color=(1.0, 0.82, 0.62), aim=aim)
# A cove of light along the top of the upper deck's back wall, washing
# down it; and lights on top of the catwalk washing up over the roof's
# steel and deck (dim: there to be seen, not to light the game).
# (TOP rafters: the green lights up from the Rafters' posts onto the canopy.)
# (And a warm wash up it from along the front, between them: the canopy is
# lit, not dark, in the photos.)
GREEN_UP = float(os.environ.get("GREEN_UP", "1500"))
CANOPY_WASH = float(os.environ.get("CANOPY_WASH", "500"))
for i, (x, y, z) in enumerate(GREEN_UPS):
    add_spot(f"greenUp{i}", (x, y, z - 4.0), (x, y, z + 10.0), GREEN_UP, 45, 0.6, color=(0.2, 1.0, 0.35), radius=0.3)
if GREEN_UPS:
    _run = run_at(DRF - 1.0)
    for i, sft in enumerate(np.arange(7.0, _run[-1], 14.0)):
        u = u_at(_run, sft + 7.0)
        x, y, _ = P(u, DRF - 1.0, 0)
        add_area(f"canopyWash{i}", (x, y, ZR + 3.5), (10.0, 1.0), CANOPY_WASH, color=(1.0, 0.86, 0.66), aim=P(u, DRF + 2.0, ZCAN))
COVE = float(os.environ.get("COVE", "400"))
_run = run_at(DTOP)
for i, sft in enumerate(np.arange(15.0, _run[-1], 30.0) if ZCOVE else []):
    u = u_at(_run, sft)
    if in_upper_hole(u, 10.0):
        continue
    add_area(f"cove{i}", P(u, DTOP - 1.5, ZCOVE), (28.0, 0.6), COVE, color=(1.0, 0.86, 0.7), aim=P(u, DTOP + 0.5, ZP + 2))
ROOF_WASH = float(os.environ.get("ROOF_WASH", "40000"))
for i, ((xa, ya), (xb, yb)) in enumerate(CW_LEGS):
    ln = math.hypot(xb - xa, yb - ya)
    mx, my = (xa + xb) / 2, (ya + yb) / 2
    ox, oy = -(yb - ya) / ln, (xb - xa) / ln
    add_area(f"roofWash{i}", (mx, my, CZ + 4.0), (ln, 3.0) if abs(xb - xa) > 1 else (3.0, ln), ROOF_WASH, color=(0.9, 0.94, 1.0), aim=(mx, my, ZROOF))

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
    "exitSign", "ceiling", "boxFront", "column", "green", "pilaster",
    "slats", "tanEdge", "leather", "brick", "panel", "trim", "alum",
    "wood", "woodDark", "woodLight", "plaster", "cream",
]
SEE_THROUGH = {"glass", "rail"}
KINDS = {"lower": 0, "bal": 1, "upper": 2, "bench": 3}


# FACE_FIX=1: every face of the shell turned to the side it is seen from
# (bands are laid facing down, or away from the floor, so the bake lit
# their backs). The side that sees more of a few points over the floor -
# where the cameras are - through what is solid (the glass seen through)
# is its front.
FACE_FIX = os.environ.get("FACE_FIX") == "1"
SEEN_FROM = [(47, 25, 10), (47, 25, 35), (12, 25, 20), (82, 25, 20), (47, 2, 22), (47, 48, 22), (22, 40, 50), (72, 10, 50), (47, 25, 70)]
# (Under a low roof, no higher than under it.)
SEEN_FROM = [(x, y, min(z, ZROOF - 8.0)) for x, y, z in SEEN_FROM]
# (Over the floor seats behind the baskets too, if there are: the backs
# of what stands on them look at the stands.)
if ENDS:
    SEEN_FROM += [(-END_BACK + 8, 25, 18), (COURT_W + END_BACK - 8, 25, 18)]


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
    "ceiling", "boxFront", "column", "green", "pilaster", "slats", "tanEdge",
    "leather", "wood", "woodDark", "woodLight", "plaster", "cream",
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
    # the mean of all of the seats' (its corners as to_blender laid them,
    # the other way round), each seat's kept under 2.5 so that no one seat
    # in an odd spot swings it.
    nF = len(SEAT_FACES)
    # (Bench seats have no chair: only the chairs' seats count.)
    chairs = [i for i, st in enumerate(seats) if st[5] != "bench"]
    sl = light_of(OBJ["seatm"]).reshape(len(chairs), nF, 4, 3)[:, :, ::-1, :].mean(axis=3)
    seat_shade = np.clip(sl / np.maximum(pl[chairs].mean(axis=1), 1e-6)[:, None, None], 0, 2.5).mean(axis=0)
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
        anchors = [X0, X1, Y0, Y1, RC, DB, *RIBBONS[0], *RIBBONS[1], ZU, UZ[-1], DTOP, ZROOF, CZ]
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
