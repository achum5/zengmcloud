# A TOOL, not part of the game: the board hung over center court, modeled
# in Blender and its light baked by Cycles under the bowl's own court
# lights (see bowl.py) - drawn on the graphics card (see
# src/ui/views/LiveGame/court3d/gpu/scoreboard.ts) with its screens live:
# the score and the clock round its rings, what the building shows on its
# big screens.
#
# Off real boards (photos, 2026-11-23: San Antonio's cube, Miami's halo,
# San Francisco's oval, Sacramento's and Memphis's wide ones, Orlando's
# tower): each a STYLE, the shapes the game's buildings get
# (see arenaSpec.ts), all a real one's size and as high as they hang:
#   cube   four big screens, the corners cut off with narrow ones, a ring of
#          score over them, a skirt of screens leaning out under them
#   tower  a cube of screens on top, the score's ring, the big screens hung
#          below that
#   halo   the big screens under a wide oval ring that carries the score
#   ring   one screen right round an oval, a ring of score over it
#   wide   long and low, its long sides bowed out
# Each: the housing round the screens (dark metal, their bezels, seams), a
# lit screen underneath, the speakers hung round it, the deck on top with
# its rail and hoists, the cables up to the catwalk.
#
# Not here: what the screens show (the game paints it - an atlas of
# pictures, a region a screen: their uv point into it).
#
# The light is baked into a picture of the light alone (the lightmap: no
# colors in it), the screens lighting the housing round them.
#
#   python runbpy.py tools/court3d-arena/scoreboard.py -- <out dir>
#     STYLE=cube (or tower, halo, ring, wide; corners: one building's
#       four boards over the bowl's corners - see build_corners; lean:
#       another's, four leaning screens - see build_lean; comb: another's, eight-
#       sided ones and honeycombs - see build_comb; drum: another's, square
#       under a round ring - see build_drum; round: another's, one screen
#       right round - see build_round; bay: another's, four bowed ones under a
#       ring, more out over the stands - see build_bay; rings: another's, two rings
#       over four curved screens, a ball in the middle - see build_rings;
#       skirt: another's, four bowed screens, a strip of them under it, more
#       inside, one over each end - see build_skirt;
#       quad: another's, four bowed ones edge to edge, more along the sides and
#       over the ends - see build_quad;
#       belt: another's, four leaning ones between two belts of screen - see
#       build_belt;
#       bow: another's, two long ones bent in at the middle, two more bent out over
#       them - see build_bow; loop: another's, four screens round a drum between
#       two rings - see build_loop; wedge: another's, two long ones between two
#       end slabs, a band round the top - see build_wedge; tilt:
#       another's, four leaning screens with narrow ones between, a band over
#       them, more under it facing in, four out over the corners - see
#       build_tilt; flare: another's, four alike leaning
#       out, narrow ones between - see build_flare; wrap: another's, four edge
#       to edge, a band out over their tops, four more in under them facing
#       in, one over each end - see build_wrap; sweep: another's, one
#       screen right round a box with round corners, another round its inside
#       - see build_sweep; hoop: another's, four in
#       open towers of steel under a round band, a bigger ring of truss over
#       all of it with the name on - see build_hoop; vault: another's, long
#       and low, six more over the ends - see build_vault; block: another's,
#       four tall ones edge to edge, four more in under them facing in, the
#       name standing on top - see build_block; barrel: another's,
#       one bowed screen right round, open under, tall and long ones over the
#       bowl's corners - see build_barrel; oval: another's, one screen right
#       round an oval, another round its inside, a long one bent round each
#       corner of the bowl - see build_oval; crown: another's, four leaning in at
#       their feet under four more, a ring round their tops with the name
#       standing on it - see build_crown; brow: another's, two wide ones set
#       deep in between two end slabs, a band right round over them - see
#       build_brow; lantern: another's, eight sides leaning in at their feet,
#       the name under each of its big ones, four small ones tipped in under
#       it - see build_lantern; egg: another's, a ring as long as the court and
#       half as wide again hung round all of it, a screen right round its
#       outside and another round its inside - see build_egg;
#       waist: another's, a long ring whose sides bend in, two wide
#       ones leaning in at their feet under it, a tall one either side of each,
#       one at each end, the name standing on it - see build_waist; disc:
#       another's, a low drum with a round sheet under it, a big screen between
#       two signs over each corner of the bowl - see build_disc; gable: a college
#       one's, none over the floor: a wide one hung before each end wall, its
#       top a gable like the roof's - see build_gable; quarters: another's, none
#       over the floor: a long one out over each corner of the bowl, tipped down
#       at it - see build_quarters; lodge: a small college
#       one's, none over the floor: one on the wall over three of its corners'
#       doors - see build_lodge; fold: a small college one's, two screens back
#       to back that lean together at their feet, a board on the wall at each
#       end - see build_fold; wall: another's, none over the floor: a row of
#       them flat on each end's wall - see build_wall; hood: another's, four
#       leaning in at their feet right under a black hood on the low ceiling,
#       the score on a ring under them, a small one on the wall by two corners
#       - see build_hood; slab: another's, two back to back, upright, each in
#       parts - the picture, a panel per team, the score - and one on an end's
#       wall - see build_slab; gym: another's, none over the floor: two big
#       screens on one end's wall, an old scoreboard of bulbs on the other's -
#       see build_gym; bulbs: another's, none over the floor
#       either, a scoreboard of bulbs on each end's wall - see build_bulbs; cant: another's, a small box of four leaning in at their
#       feet, the score along the foot of each, a mark on its black corners and
#       under it, two old ones on an end's wall - see build_cant; hollow: another's,
#       four leaning in round an open middle, two upright rings through each other
#       in it, round bands over and under them - see build_hollow; cameo: another's,
#       one screen right round a box with round corners, a dark cap with the name on
#       it, a line of light under it - see build_cameo; marquee: a
#       big college one's, four screens over a painted case of digits, letters
#       standing on top, four more in under it, one flat on two of the upper
#       corners' walls - see build_marquee; taper: another's,
#       four screens leaning out over their feet, panels between them narrower
#       and narrower down, a round ring and a drum under them, a long one low on
#       the wall across each of the floor's corners - see build_taper; billow: another's,
#       four screens swelling out in their middles, one narrow one upright
#       across each corner between them, a ring under them all, one more in it
#       along each side for the seats down on the floor, one on each of the
#       upper corners' piers - see build_billow; sails:
#       another's, four bowed screens each by itself, leaning out, two more
#       face down under the long ones, a long one over each corner's stands -
#       see build_sails; trunk:
#       another's, four leaning out under a head of lit letters, black corners
#       narrower down between them - see build_trunk; trestle:
#       another's, two long
#       ones and two short held apart on bare pale trusses, the name standing
#       on it - see build_trestle; stadium:
#       another's, four 62 ft wide over the middle of a football field, a
#       ring round their inside, more on the walls over the ends - see
#       build_stadium; frame:
#       on it - see build_trestle; tub: another's, four leaning in at their feet
#       on it - see build_trestle; billboard: another's, none over the floor, a
#       wall of screen as wide as the stand under it over each end's top row, the
#       team's name in letters on top - see build_billboard; letterbox: a
#       college one's, none over the floor, a long low one on each end's black
#       wall, off to one side of it - see build_letterbox;
#       tub: another's, four leaning in at their feet
#       between two round rings, the name along a gray sill under each, a long
#       low one over each end - see build_tub; frame:
#       another's, two long screens and two square ones in a plain steel frame,
#       a ring let down under them on its own, a long one and a board of digits
#       over it on each end's wall, a little one over each of the corners' ways
#       out - see build_frame; hoopla: another's, one ring low over center court,
#       a dark band over it, a screen over each corner of the floor - see
#       build_hoopla; visor: another's, four leaning screens under a square ring
#       and over a round one, a long one over either side's stands - see
#       build_visor; prow: another's, four leaning screens, the building's name
#       in lights over each, bare black steel across the corners, a square
#       ring under them - see build_prow; turret: another's, eight upright ones
#       round its top over a round ring, the name round under that, four
#       leaning in over a small ring - see build_turret; keg: another's, one
#       right round a square with round sides, the two teams along its top, a lower
#       ring under it, a mark on its foot - see build_keg; sleeve: another's, one
#       right round a square with round corners, open under, two more in there facing
#       in, the name standing on it - see build_sleeve; cowl: another's, one
#       right round a square with round corners, four more in under its foot
#       facing in, a mark on the ceiling between them - see build_cowl; pendant:
#       another's, four leaning out round a black box, a ring let down in the
#       middle of each side under them - see build_pendant; ribs: another's, four
#       leaning in at their feet, ribs of steel in the corners between them round a
#       mark that faces the floor, a wide ring over them with the names on - see
#       build_ribs; brim: another's, four leaning in at their feet, posts narrower
#       down between them, the score's ring under them and a wide lit one over them,
#       both square with bowed sides, two more in under it - see build_brim;
#       pillow: another's, one right round a square with very round corners, four
#       more in under it, the name standing on it - see build_pillow; bolster:
#       another's of that kind, the score along each side's foot, a band over it; convex:
#       another's, four bowed ones edge to edge over a grey band with the name on it, a mark
#       and two more in under it, a long one over each upper corner - see build_convex; facet:
#       another's, four leaning in at their feet, a painted badge in each corner between
#       them, the name on it, a round mark under it, a long one over each side's upper
#       seats and each end's - see build_facet; or
#       clocks:
#       the clocks on the backs of the stanchions - see build_clocks)
#     PREVIEW=main,under,wide: Cycles pictures of it
#     EXPORT=public/img/arena/board-cube.bin: the game's, and
#       board-cube-light.png beside it (LM, BAKE_SAMPLES)
#
# Feet, the game's frame: x along the court from the left baseline, y
# across it from the far sideline (the scorer's table's), z up - written
# into Blender's with y turned round (the game's frame is left-handed).
import json
import math
import os
import struct
import sys
import time
import zlib

import bmesh
import bpy
import numpy as np
from mathutils import Vector

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else []
OUT = argv[0] if argv else "/tmp/court3d-board"
os.makedirs(OUT, exist_ok=True)
EXPORT = os.environ.get("EXPORT")
PREVIEW = [c for c in os.environ.get("PREVIEW", "").split(",") if c]
LM = int(os.environ.get("LM", "1024"))
SAMPLES = int(os.environ.get("BAKE_SAMPLES", "128"))
STYLE = os.environ.get("STYLE", "cube")

bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene
COURT_W = 94.0
COURT_H = 50.0
CX = COURT_W / 2
CY = COURT_H / 2
# The catwalk the cables go up to (as bowl.py's CZ).
CZ = 98.0

# THE MATERIALS, by number (as scoreboard.ts BOARD_MATERIALS has them):
# name, its color (sRGB), roughness.
MATS = [
    ("housing", "#16171b", 0.45),
    ("trim", "#24262c", 0.4),
    ("bezel", "#0a0a0c", 0.3),
    ("deck", "#2c2e33", 0.7),
    ("steel", "#7c8088", 0.35),
    ("cable", "#202226", 0.5),
    ("grille", "#121316", 0.9),
    ("cabinet", "#1c1d21", 0.6),
    ("screen", "#000000", 0.25),
    # (Charlotte's wings: the honeycomb's gold, the arms' plate.)
    ("gold", "#bcb39a", 0.4),
    ("plate", "#a7a69f", 0.5),
    ("back", "#5c6066", 0.6),
    # (Minneapolis: the big ring's bright bare truss.)
    ("truss", "#e4e3dd", 0.45),
    # (A sign of letters standing on their own: a screen, seen through
    # wherever its picture is dark.)
    ("letters", "#000000", 0.25),
    # (A painted sign: its picture is paint, no lamps in it - the boards of the
    # old buildings.)
    ("paint", "#000000", 0.6),
    # (A case painted red: Chicago Stadium's last board.)
    ("case", "#8e221c", 0.45),
    # (And one painted violet: the Forum's, of 1991.)
    ("violet", "#17153a", 0.45),
    # (Dark red going on violet: round the screens in Portland's Memorial Coliseum.)
    ("wine", "#3a0e1e", 0.5),
    # (A case painted a bright blue: Reunion Arena's.)
    ("azure", "#24569c", 0.45),
]
MAT = {m[0]: i for i, m in enumerate(MATS)}
SCREEN = MAT["screen"]
# How far a screen sits back in its frame (feet), and the frame's lip
# round it.
RECESS = 0.12
LIP = 0.28
# Pixels a foot the game paints each kind of screen at.
PX = {"main": 20, "bar": 30, "lower": 18, "belly": 10, "top": 18, "clock": 56, "panel": 60, "name": 20}
if STYLE == "lean":
    # (Its screens are far bigger: as many pixels in all as the others'.)
    PX.update(main=15, bar=22, lower=15, name=15)
if STYLE == "comb":
    PX.update(main=16, bar=21, lower=20, belly=12, name=20)

if STYLE == "round":
    PX.update(main=18, bar=22, name=20, belly=10)
if STYLE == "rings":
    PX.update(main=18, bar=20, lower=16, name=20, ball=9)
if STYLE == "loop":
    PX.update(main=16.5, bar=20, name=19, lower=18)

if STYLE == "skirt":
    PX.update(main=13.6, lower=14, name=16)
if STYLE == "quad":
    PX.update(main=12.8, name=15, belly=8)
if STYLE == "belt":
    PX.update(main=20, bar=27, lower=20, name=19)
if STYLE == "bay":
    # (Its screens the biggest of all, and so many: no more pixels in all.)
    PX.update(main=10.8, bar=14, name=14)

if STYLE == "bow":
    PX.update(main=14.4, name=13)
if STYLE == "tilt":
    PX.update(main=14.4, bar=16, name=19)

if STYLE == "wrap":
    PX.update(main=14.4, bar=18, name=22)

if STYLE == "hoop":
    PX.update(main=18, bar=20, lower=18, name=18, belly=9)

if STYLE == "wedge":
    PX.update(main=16, bar=18, name=18, belly=8)

if STYLE == "vault":
    PX.update(main=13.2, bar=21, lower=18, name=22)
if STYLE == "crown":
    PX.update(main=20, bar=21, lower=17, name=22, belly=10)
if STYLE == "flare":
    PX.update(main=20, bar=18, lower=18, name=20, belly=9)

if STYLE == "block":
    PX.update(main=19, bar=17.8, lower=17, name=22)

if STYLE == "sweep":
    PX.update(main=13.5, name=16, belly=6)

if STYLE == "barrel":
    PX.update(main=12.6, bar=16, name=15, belly=5)

if STYLE == "brow":
    PX.update(main=16, bar=20, name=22, belly=8)

if STYLE == "bulge":
    PX.update(main=26)

if STYLE in ("gable", "quarters"):
    PX.update(main=18, bar=16)

if STYLE == "lodge":
    PX.update(main=48, bar=64)

if STYLE == "fold":
    PX.update(main=56, bar=48, lower=40)

if STYLE == "wall":
    PX.update(main=44, bar=38, lower=36)
if STYLE == "slab":
    PX.update(main=44, bar=44, lower=36)
if STYLE == "gym":
    PX.update(main=40, bar=40, lower=40)
if STYLE == "bulbs":
    PX.update(main=36)
if STYLE == "cant":
    PX.update(main=38, bar=38, lower=36, belly=16)
if STYLE == "marquee":
    PX.update(main=30, bar=42, lower=26, name=34, belly=12)
if STYLE == "taper":
    PX.update(main=33, bar=44, lower=24, name=40, belly=16)
if STYLE == "stadium":
    # (Far off and big: coarse.)
    PX.update(main=18, bar=22, belly=16)
if STYLE == "billow":
    PX.update(main=28, bar=38, lower=22, name=30, belly=16)
if STYLE == "trunk":
    PX.update(main=22, bar=26, name=22, belly=8)
if STYLE == "sails":
    PX.update(main=17, bar=20, lower=16)
if STYLE == "trestle":
    PX.update(main=22, bar=22, lower=22, name=26)
if STYLE == "letterbox":
    PX.update(main=30)
if STYLE == "billboard":
    PX.update(main=26)
if STYLE == "tub":
    PX.update(main=22, bar=26, lower=26, name=32)
if STYLE == "swell":
    PX.update(main=21, bar=26, belly=20)
if STYLE == "frame":
    PX.update(main=36, bar=44, lower=30, name=30, belly=16)
if STYLE == "hoopla":
    # (Low and near.)
    PX.update(main=36, bar=44, belly=20)
if STYLE == "visor":
    PX.update(main=22, bar=26, lower=20, name=30, belly=12)
if STYLE == "prow":
    PX.update(main=22, bar=26, lower=24, name=32, belly=16)
if STYLE == "turret":
    PX.update(main=24, bar=30, lower=22, name=36)
if STYLE == "keg":
    PX.update(main=24, bar=30, belly=16)
if STYLE == "sleeve":
    PX.update(main=22, bar=34, name=36)
if STYLE == "cowl":
    PX.update(main=20, bar=30, belly=14)
if STYLE == "pendant":
    PX.update(main=20, bar=30, lower=30, name=36, belly=16)
if STYLE == "ribs":
    PX.update(main=20, bar=30, lower=24, name=36)
if STYLE == "brim":
    PX.update(main=20, bar=34, lower=26)
if STYLE == "pillow":
    PX.update(main=20, bar=34, name=36)
if STYLE == "bolster":
    PX.update(main=22, bar=34, name=46)
if STYLE == "convex":
    PX.update(main=22, bar=34, name=46, belly=20, lower=26)
if STYLE == "facet":
    PX.update(main=22, bar=30, lower=18, name=40, belly=18)
if STYLE == "hollow":
    PX.update(main=20, bar=26, lower=16, name=44)
if STYLE == "hopper":
    PX.update(main=24, bar=32, lower=26, name=36)
if STYLE == "cameo":
    PX.update(main=20, bar=32, lower=20, name=46, belly=20)
if STYLE == "hood":
    # (Small, low and near.)
    PX.update(main=36, bar=48, belly=16)

if STYLE == "cushion":
    PX.update(main=13.2, lower=13, name=22)

if STYLE == "oval":
    PX.update(main=12.8, bar=15.5, lower=15, name=20)

if STYLE == "tiers":
    PX.update(main=20, bar=20, lower=14, name=16)


if STYLE == "lantern":
    PX.update(main=17, bar=12, name=22, belly=10)

if STYLE == "disc":
    # (Low and near: its bars small, read from the rows.)
    PX.update(name=26, bar=26)

if STYLE == "egg":
    # (Two rings of screen, 28 and 32 ft tall, 1,280 ft round: the coarsest
    # of all, seen from the farthest.)
    PX.update(main=12, name=38)


def hexrgb(h, a=1.0):
    h = h.lstrip("#")
    c = [int(h[i : i + 2], 16) / 255 for i in (0, 2, 4)]
    c = [x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4 for x in c]
    return (*c, a)


# THE MESHES: the housing and all round it (its light baked) and the
# screens (lit by themselves: no lightmap), each face with its material and
# - a screen's - its uv in the atlas.
housing = bmesh.new()
screens = bmesh.new()
H_UV = housing.loops.layers.uv.new("uv")
S_UV = screens.loops.layers.uv.new("uv")


def B(p):
    """The game's point in Blender's frame."""
    return Vector((p[0], -p[1], p[2]))


def face(pts, mat, out, uvs=None):
    """A face through the game's points pts, turned to face `out` (the game's
    frame: which way is outward), into the screens' mesh or the housing's."""
    target = screens if mat in ("screen", "letters", "paint") else housing
    vs = [target.verts.new(B(p)) for p in pts]
    f = target.faces.new(vs)
    f.material_index = MAT[mat]
    f.normal_update()
    o = B(out) - B((0, 0, 0))
    if f.normal.dot(o) < 0:
        f.normal_flip()
    if uvs is not None:
        layer = S_UV if target is screens else H_UV
        by = {v: uv for v, uv in zip(vs, uvs)}
        for loop in f.loops:
            u, v = by[loop.vert]
            # (Kept as the picture's: v down from its top - see export.)
            loop[layer].uv = (u, 1 - v)
    return f


def norm2(x, y):
    l = math.hypot(x, y) or 1.0
    return x / l, y / l


def outward(a, b):
    """The way out of an outline's side a -> b (read left to right from in
    front of it: see foot)."""
    return norm2(-(b[1] - a[1]), b[0] - a[0])


def inset(foot, r):
    """An outline moved in by r, its corners mitered."""
    n = len(foot)
    out = []
    for i in range(n):
        p = foot[i]
        a = foot[i - 1]
        b = foot[(i + 1) % n]
        na = outward(a, p)
        nb = outward(p, b)
        sx, sy = na[0] + nb[0], na[1] + nb[1]
        k = 1 + na[0] * nb[0] + na[1] * nb[1]
        out.append((p[0] - r * sx / k, p[1] - r * sy / k))
    return out


# ---- OUTLINES, seen from above: the corners in reading order, starting at
# the left end of the side facing the main camera (the near side, y up)
# and going round toward the right, so each side reads left to right from
# in front of it (as jumbotron.ts has them).
def box_foot(w, d, c=0.0, cx=CX, cy=CY):
    x0, x1, y0, y1 = cx - w / 2, cx + w / 2, cy - d / 2, cy + d / 2
    if c <= 0:
        return [(x0, y1), (x1, y1), (x1, y0), (x0, y0)]
    return [(x0 + c, y1), (x1 - c, y1), (x1, y1 - c), (x1, y0 + c), (x1 - c, y0), (x0 + c, y0), (x0, y0 + c), (x0, y1 - c)]


def round_foot(w, d, r, steps):
    """A box with its corners rounded (a halo seen from above)."""
    out = []
    for cx, cy, a0 in (
        (CX + w / 2 - r, CY + d / 2 - r, math.pi / 2),
        (CX + w / 2 - r, CY - d / 2 + r, 0.0),
        (CX - w / 2 + r, CY - d / 2 + r, -math.pi / 2),
        (CX - w / 2 + r, CY + d / 2 - r, -math.pi),
    ):
        for i in range(steps + 1):
            a = a0 - i / steps * (math.pi / 2)
            out.append((cx + r * math.cos(a), cy + r * math.sin(a)))
    last = out.pop()
    return [last] + out


def oval_foot(w, d, n):
    """An oval, its first corner at the middle of the side facing the main
    camera."""
    out = []
    for i in range(n):
        a = math.pi / 2 - (i / n) * 2 * math.pi
        out.append((CX + w / 2 * math.cos(a), CY + d / 2 * math.sin(a)))
    return out


def bow_foot(w, d, bow, segs):
    """Long and low, its long sides bowed out by `bow` at their middle."""
    x0 = CX - w / 2
    out = []
    for i in range(segs + 1):
        u = i / segs
        out.append((x0 + u * w, CY + d / 2 + bow * math.sin(u * math.pi)))
    for i in range(segs, -1, -1):
        u = i / segs
        out.append((x0 + u * w, CY - d / 2 - bow * math.sin(u * math.pi)))
    return out


def facing(foot, i):
    a, b = foot[i], foot[(i + 1) % len(foot)]
    nx, ny = outward(a, b)
    return "long" if abs(ny) > 0.985 else "end" if abs(nx) > 0.985 else "corner"


# ---- THE ATLAS: a region for each picture a screen shows, packed in rows.
REGIONS = {}


def region(name, w_ft, h_ft, kind, px=None):
    """A picture w_ft x h_ft (feet) of the screens, at the pixels a foot its
    kind is painted at (or px): its place in the atlas (packed at the end)."""
    if name not in REGIONS:
        px = px or PX[kind]
        REGIONS[name] = {"w": max(8, round(w_ft * px)), "h": max(8, round(h_ft * px)), "kind": kind, "ft": [round(w_ft, 3), round(h_ft, 3)]}
    return name


def pack(W=2048):
    """Rows of regions, tallest first, 2 px apart: the atlas's size (W
    across)."""
    order = sorted(REGIONS, key=lambda k: -REGIONS[k]["h"])
    x = y = row = 0
    for k in order:
        r = REGIONS[k]
        if r["w"] > W:
            raise SystemExit(f"{k} too wide for the atlas")
        if x + r["w"] > W:
            x, y, row = 0, y + row + 2, 0
        r["x"], r["y"] = x, y
        x += r["w"] + 2
        row = max(row, r["h"])
    H = 1
    while H < y + row:
        H *= 2
    return W, H


# ---- A LEVEL OF IT: its sides from the outline `lo` at z0 up to `hi` at z1
# (the same, straight up; another, leaning), what each side shows (a
# region, or the housing), its top and its bottom.
SIDES = []  # (screen faces, region, u0, u1) for the uv, set once packed


def runs_of(skins, repeat=1, offset=0):
    """The sides in runs: each run of sides showing the same region, a slice
    each of it by their length - or, all the way round one picture shown
    `repeat` times, so many runs of as many sides, the first `offset` sides
    on from the first (centered on the side facing the camera)."""
    n = len(skins)
    if repeat > 1:
        assert len(set(skins)) == 1 and n % repeat == 0
        m = n // repeat
        return [[offset + g * m + t for t in range(m)] for g in range(repeat)]
    out = []
    i = 0
    while i < n:
        j = i
        while j + 1 < n and skins[j + 1] == skins[i] and skins[i] is not None:
            j += 1
        out.append(list(range(i, j + 1)))
        i = j + 1
    return out


def run_lengths(foot, skins, repeat=1, offset=0):
    """Each region's longest run (feet): what its picture spans."""
    n = len(foot)
    out = {}
    for run in runs_of(skins, repeat, offset):
        reg = skins[run[0] % n]
        if reg is None:
            continue
        ln = sum(math.hypot(foot[(k + 1) % n][0] - foot[k % n][0], foot[(k + 1) % n][1] - foot[k % n][1]) for k in run)
        out[reg] = max(out.get(reg, 0.0), ln)
    return out


def level(lo, hi, z0, z1, skins, top="housing", bottom="housing", lip=LIP, belly=None, cap_top=True, cap_bottom=True, repeat=1, offset=0, other="housing", seams=True):
    """skins: a region name (or None: `other`) for each side. Runs of sides
    showing the same region share it, a slice each by their length (see
    runs_of). seams: False, one screen all the way round, no joint between two
    pictures."""
    n = len(lo)
    assert len(hi) == n
    # The screens set back in their frames: the frame round each run.
    lo_in = inset(lo, RECESS)
    hi_in = inset(hi, RECESS)

    def at(foot, i, z):
        p = foot[i % n]
        return (p[0], p[1], z)

    def lerp_ring(f0, f1, i, t, z):
        a, b = f0[i % n], f1[i % n]
        return (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t, z)

    H = z1 - z0
    # Where the screen's band runs, up the side: lip off the bottom and top.
    t0 = min(0.45, lip / H) if any(skins) else 0
    t1 = 1 - t0
    for run in runs_of(skins, repeat, offset):
        reg = skins[run[0] % n]
        if reg is None:
            for k in run:
                ox, oy = outward(lo[k % n], lo[(k + 1) % n])
                face([at(lo, k, z0), at(lo, k + 1, z0), at(hi, k + 1, z1), at(hi, k, z1)], other, (ox, oy, 0))
            continue
        # Lengths along the run (at mid-height), for the slices.
        lens = []
        for k in run:
            a = lerp_ring(lo_in, hi_in, k, 0.5, 0)
            b = lerp_ring(lo_in, hi_in, k + 1, 0.5, 0)
            lens.append(math.hypot(b[0] - a[0], b[1] - a[1]))
        total = sum(lens)
        acc = 0.0
        za, zb = z0 + H * t0, z0 + H * t1
        for k, ln in zip(run, lens):
            ox, oy = outward(lo[k % n], lo[(k + 1) % n])
            # Leaning out (a skirt): the way out tipped down with it.
            dz = math.hypot(hi[k % n][0] - lo[k % n][0], hi[k % n][1] - lo[k % n][1])
            lean = (ox, oy, -dz / max(H, 1e-6)) if dz > 0.05 else (ox, oy, 0)
            # The frame: below the screen, above it (flush with the side).
            face([at(lo, k, z0), at(lo, k + 1, z0), lerp_ring(lo, hi, k + 1, t0, za), lerp_ring(lo, hi, k, t0, za)], "housing", lean)
            face([lerp_ring(lo, hi, k, t1, zb), lerp_ring(lo, hi, k + 1, t1, zb), at(hi, k + 1, z1), at(hi, k, z1)], "housing", lean)
            # Into the recess: the bezel's edges above and below.
            face([lerp_ring(lo, hi, k, t0, za), lerp_ring(lo, hi, k + 1, t0, za), lerp_ring(lo_in, hi_in, k + 1, t0, za), lerp_ring(lo_in, hi_in, k, t0, za)], "bezel", (0, 0, 1))
            face([lerp_ring(lo_in, hi_in, k, t1, zb), lerp_ring(lo_in, hi_in, k + 1, t1, zb), lerp_ring(lo, hi, k + 1, t1, zb), lerp_ring(lo, hi, k, t1, zb)], "bezel", (0, 0, -1))
            # The screen.
            u0 = acc / total
            u1 = (acc + ln) / total
            acc += ln
            f = face(
                [lerp_ring(lo_in, hi_in, k, t0, za), lerp_ring(lo_in, hi_in, k + 1, t0, za), lerp_ring(lo_in, hi_in, k + 1, t1, zb), lerp_ring(lo_in, hi_in, k, t1, zb)],
                "screen",
                lean,
                uvs=[(u0, 1.0), (u1, 1.0), (u1, 0.0), (u0, 0.0)],
            )
            SIDES.append((f, reg))
        # The run's ends: a seam of the bezel where it meets housing or the
        # next picture.
        for k, s in ((run[0], 1), (run[-1] + 1, -1)) if seams else ():
            p = at(lo, k, 0)
            q = at(lo_in, k, 0)
            if math.hypot(p[0] - q[0], p[1] - q[1]) < 1e-4:
                continue
            nb = lo[(k + (1 if s > 0 else -1)) % n]
            tx, ty = nb[0] - lo[k % n][0], nb[1] - lo[k % n][1]
            face([lerp_ring(lo, hi, k, t0, za), lerp_ring(lo_in, hi_in, k, t0, za), lerp_ring(lo_in, hi_in, k, t1, zb), lerp_ring(lo, hi, k, t1, zb)], "bezel", (tx, ty, 0))
    if cap_top:
        face([(p[0], p[1], z1) for p in hi], top, (0, 0, 1))
    if cap_bottom:
        if belly:
            # A screen underneath, in its frame.
            inner = inset(lo, LIP)
            for k in range(n):
                face([at(lo, k, z0), at(lo, k + 1, z0), at(inner, k + 1, z0), at(inner, k, z0)], "housing", (0, 0, -1))
            xs = [p[0] for p in inner]
            ys = [p[1] for p in inner]
            bx0, bx1, by0, by1 = min(xs), max(xs), min(ys), max(ys)
            region(belly, bx1 - bx0, by1 - by0, "belly")
            f = face(
                [(p[0], p[1], z0 + RECESS) for p in inner],
                "screen",
                (0, 0, -1),
                uvs=[((p[0] - bx0) / (bx1 - bx0), (p[1] - by0) / (by1 - by0)) for p in inner],
            )
            SIDES.append((f, belly))
            # (Its recess's walls.)
            for k in range(n):
                ox, oy = outward(inner[k], inner[(k + 1) % n])
                face([at(inner, k, z0), at(inner, k + 1, z0), at(inner, k + 1, z0 + RECESS), at(inner, k, z0 + RECESS)], "bezel", (-ox, -oy, 0))
        else:
            face([(p[0], p[1], z0) for p in lo], bottom, (0, 0, -1))


def skins_for(foot, long, end, corner):
    return [long if facing(foot, i) == "long" else end if facing(foot, i) == "end" else corner for i in range(len(foot))]


def screens_of(foot, skins, h, kind, repeat=1, offset=0, px=None):
    """Each region the sides show, its size: the longest run of it (each run
    of a region shows the whole of its picture)."""
    for reg, ln in run_lengths(foot, skins, repeat, offset).items():
        region(reg, ln - 2 * RECESS, h, kind, px)


# ---- THE SPEAKERS: a line array - boxes hung one under another, each
# tipped down a little more than the one over it (a J) - from a frame on
# two cables, its face out from the board.
def box(lo, hi, mat):
    (x0, y0, z0), (x1, y1, z1) = lo, hi
    c = ((x0 + x1) / 2, (y0 + y1) / 2, (z0 + z1) / 2)
    for pts, out in (
        ([(x0, y0, z0), (x1, y0, z0), (x1, y1, z0), (x0, y1, z0)], (0, 0, -1)),
        ([(x0, y0, z1), (x1, y0, z1), (x1, y1, z1), (x0, y1, z1)], (0, 0, 1)),
        ([(x0, y0, z0), (x1, y0, z0), (x1, y0, z1), (x0, y0, z1)], (0, -1, 0)),
        ([(x0, y1, z0), (x1, y1, z0), (x1, y1, z1), (x0, y1, z1)], (0, 1, 0)),
        ([(x0, y0, z0), (x0, y1, z0), (x0, y1, z1), (x0, y0, z1)], (-1, 0, 0)),
        ([(x1, y0, z0), (x1, y1, z0), (x1, y1, z1), (x1, y0, z1)], (1, 0, 0)),
    ):
        face(pts, mat, out)


def oriented_box(c, ax, ay, az, hx, hy, hz, mats):
    """A box about c, its axes ax (out the front), ay, az; mats: front, the
    rest."""
    def P(sx, sy, sz):
        return tuple(c[k] + ax[k] * sx * hx + ay[k] * sy * hy + az[k] * sz * hz for k in range(3))

    front, rest = mats
    for s, axis, u, v, m in (
        (1, ax, ay, az, front),
        (-1, ax, ay, az, rest),
        (1, ay, ax, az, rest),
        (-1, ay, ax, az, rest),
        (1, az, ax, ay, rest),
        (-1, az, ax, ay, rest),
    ):
        pts = []
        for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1)):
            if axis is ax:
                pts.append(P(s, a, b))
            elif axis is ay:
                pts.append(P(a, s, b))
            else:
                pts.append(P(a, b, s))
        face(pts, m, tuple(s * axis[k] for k in range(3)))


def rod(a, b, r, mat, n=6):
    a, b = Vector(a), Vector(b)
    ax = (b - a).normalized()
    u = ax.cross(Vector((0, 0, 1)) if abs(ax.z) < 0.9 else Vector((1, 0, 0))).normalized()
    v = ax.cross(u)
    for i in range(n):
        a0 = 2 * math.pi * i / n
        a1 = 2 * math.pi * (i + 1) / n
        o0 = u * math.cos(a0) + v * math.sin(a0)
        o1 = u * math.cos(a1) + v * math.sin(a1)
        om = (o0 + o1).normalized()
        face([tuple(a + o0 * r), tuple(a + o1 * r), tuple(b + o1 * r), tuple(b + o0 * r)], mat, tuple(om))


def speaker(x, y, top, boxes=6, w=3.4, h=1.15, d=2.1, up=CZ + 2, curl=(1.5, 2.2), face_to=None):
    """A line array at (x, y) hung from `top`, facing out from the board, its
    cables going `up`; curl: how far each box tips under the one over it
    (degrees: the first, how much more each one on; less than nothing, back
    under the board); face_to: the way it faces, if not out from the board."""
    fx, fy = face_to or norm2(x - CX, y - CY)
    ax = (fx, fy, 0.0)
    ay = (-fy, fx, 0.0)
    # Its frame (the bumper) and the two cables up off it.
    zb = top
    oriented_box((x, y, zb + 0.15), ax, ay, (0, 0, 1), d * 0.55, w * 0.55, 0.15, ("steel", "steel"))
    for s in (-1, 1):
        px, py = x + ay[0] * s * w * 0.4, y + ay[1] * s * w * 0.4
        rod((px, py, zb + 0.3), (px, py, up), 0.05, "cable", 4)
    # The boxes: each hinged on the one over it at its back top (curling back
    # under the board, at its front).
    tilt = 0.0
    e = -1 if curl[1] < 0 else 1
    hinge = Vector((x - fx * e * d * 0.5, y - fy * e * d * 0.5, zb))
    for k in range(boxes):
        tilt += math.radians(curl[0] + curl[1] * k)
        down = Vector((fx * math.sin(tilt), fy * math.sin(tilt), -math.cos(tilt)))
        fwd = Vector((fx * math.cos(tilt), fy * math.cos(tilt), math.sin(tilt)))
        c = hinge + fwd * (e * d / 2) + down * (h / 2)
        # Wider at the front, a trapezoid seen from above: kept a box, the
        # grille on its front.
        oriented_box(tuple(c), tuple(fwd), ay, tuple(-down), d / 2, w / 2, h / 2 * 0.96, ("grille", "cabinet"))
        hinge = hinge + down * h


def deck(foot, z, rail=3.4, *, cable_top=CZ + 2):
    """The deck on top: the rail round its edge (posts and two bars), the
    hoists that hold it up, the cables from them to the catwalk."""
    n = len(foot)
    ring = inset(foot, 0.6)
    for k in range(n):
        a, b = ring[k], ring[(k + 1) % n]
        for h in (rail * 0.5, rail):
            rod((a[0], a[1], z + h), (b[0], b[1], z + h), 0.06, "steel", 4)
        steps = max(1, round(math.hypot(b[0] - a[0], b[1] - a[1]) / 6))
        for s in range(steps):
            t = s / steps
            p = (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t)
            rod((p[0], p[1], z), (p[0], p[1], z + rail), 0.06, "steel", 4)
    xs = [p[0] for p in foot]
    ys = [p[1] for p in foot]
    hx = (max(xs) - min(xs)) / 2 * 0.62
    hy = (max(ys) - min(ys)) / 2 * 0.62
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * hx, CY + sy * hy
            box((x - 0.9, y - 0.7, z), (x + 0.9, y + 0.7, z + 1.6), "cabinet")
            for o in (-0.35, 0.35):
                rod((x + o, y, z + 1.6), (x + o * 3, y, cable_top), 0.07, "cable", 5)


def truss(foot, z, h=2.2, mat="steel"):
    """A box truss along the deck's edge: two chords, the lacing between."""
    n = len(foot)
    ring = inset(foot, 1.6)
    for k in range(n):
        a, b = ring[k], ring[(k + 1) % n]
        ln = math.hypot(b[0] - a[0], b[1] - a[1])
        if ln < 2:
            continue
        rod((a[0], a[1], z), (b[0], b[1], z), 0.09, mat, 5)
        rod((a[0], a[1], z + h), (b[0], b[1], z + h), 0.09, mat, 5)
        steps = max(1, round(ln / h))
        for s in range(steps):
            t0, t1 = s / steps, (s + 1) / steps
            p0 = (a[0] + (b[0] - a[0]) * t0, a[1] + (b[1] - a[1]) * t0)
            p1 = (a[0] + (b[0] - a[0]) * t1, a[1] + (b[1] - a[1]) * t1)
            rod((p0[0], p0[1], z), (p1[0], p1[1], z + h), 0.05, mat, 4)
            rod((p0[0], p0[1], z), (p0[0], p0[1], z + h), 0.05, mat, 4)


# ---- THE STYLES ----
# The four-sided one, as big and as high as the real ones are (their makers'
# figures; its foot off game photos, 28 NBA buildings' laid over them,
# 2026-12-24 - in between those): how wide, how deep, its corners cut off so
# far; the skirt's foot, the big screens', the score's, its top, the crown's;
# the speakers' boxes. "cube" an NBA building's; "campus" a big college one's
# (Mackey's screens 13 x 19 ft, UD Arena's 13.5 x 20); "campusLarge" Rupp's
# (25 x 15, 34 wide, 45 off the floor); "campusMid" the Pan American Center's
# (18 x 11.5, 22 wide, its foot 31 up in a game photo); "campusSmall" Cameron
# Indoor's (11.5 high, 59 round), under its low roof.
CUBES = {
    "cube": (33.0, 26.5, 3.7, 36.2, 39.4, 57.4, 61.8, 63.6, 6),
    "campus": (28.0, 28.0, 3.8, 39.2, 42.0, 55.6, 58.8, 60.6, 6),
    "campusLarge": (34.0, 34.0, 4.4, 45.0, 48.2, 63.4, 67.5, 69.3, 6),
    "campusMid": (21.3, 21.3, 1.53, 31.0, 34.3, 46.1, 49.4, 50.9, 4),
    "campusSmall": (16.0, 16.0, 1.6, 31.0, 33.6, 45.2, 47.8, 49.0, 3),
}


def build_kohl():
    # See kohl.md for image ratios. Retain campus clearance.
    lo = box_foot(26, 26, 3.8)
    hi = box_foot(28, 28, 4.5)
    faces = ["mainLong", "crestTall", "mainEnd", "crestTall"] * 2
    screens_of(hi, faces, 14 - 2 * LIP, "main")
    level(lo, hi, 39.2, 53.2, faces)
    ring = oval_foot(35, 35, 48)
    ring = ring[-6:] + ring[:-6]
    bands = ["barLong"] * len(ring)
    screens_of(ring, bands, 5 - 2 * LIP, "bar", repeat=4)
    level(ring, ring, 53.2, 58.2, bands, repeat=4)
    signs = ["kohlName"] * len(ring)
    screens_of(ring, signs, 3 - 2 * LIP, "name", repeat=4)
    level(ring, ring, 58.2, 61.2, signs, repeat=4, top="deck")
    # college2 roof deck (arenas.py). Default hoists would pierce it by 18 ft.
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from arenas import arena_spec
    deck(ring, 61.2, cable_top=arena_spec("school-MAD")["ROOF_Z"])
    truss(ring, 61.22)


def build_mackey():
    # Daktronics active dimensions. Housing, lean and bow estimated (mackey.md).
    def panels(depth):
        return [(CX + ox * (depth + .55 * (1 - t*t)) + oy * 9.6 * t,
                 CY + oy * (depth + .55 * (1 - t*t)) - ox * 9.6 * t)
                for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0))
                for t in (i / 4 for i in range(-4, 5))]

    lo, hi = panels(12), panels(14)
    faces = (["mainLong"] * 8 + ["crestTall"] + ["mainEnd"] * 8 + ["crestTall"]) * 2
    bottom = 42
    top = bottom + math.sqrt((13 + 2 * LIP)**2 - 2**2)
    screens_of(panels(13), faces, 13, "main")
    level(lo, hi, bottom, top, faces, cap_top=False)

    # Fit the faceted perimeter to 109 feet, four continuous score feeds.
    ring = rounded(15.25, 7, 8)
    bands = ["barLong"] * len(ring)
    scale = 109 / run_lengths(ring, bands)["barLong"]
    ring = [(CX + (x-CX)*scale, CY + (y-CY)*scale) for x, y in ring]
    rim = top + 3 + 2 * LIP
    screens_of(ring, bands, 3, "bar", repeat=4)
    level(ring, ring, top, rim, bands, repeat=4, top="deck")
    # Keep the nameplate flush with the LED ring from floor level.
    # Fit both the straight faces and the four diagonal crest panels
    # to the baked perimeter, so the ring cannot hide their lower edge.
    radius = max(x - CX for x, y in ring)
    bevel = 2 * radius - max(x - CX + y - CY for x, y in ring)
    crown = box_foot(2 * radius, 2 * radius, bevel)
    signs = ["mackeyName", "crest"] * 4
    screens_of(crown, signs, 5 - 2 * LIP, "name")
    level(crown, crown, rim, rim + 5, signs, top="deck")
    deck(crown, rim + 5)
    truss(crown, rim + 5.02)
    base = rounded(11.8, 4)
    lower = ["lower"] * len(base)
    screens_of(base, lower, 2.8 - 2 * LIP, "lower", repeat=4)
    # The February 2026 floor view shows a recessed basketball inside
    # a separate rounded gold lip. Depth is estimated, see mackey.md.
    edge = bottom - 2.8
    level(base, base, edge, bottom, lower, cap_bottom=False, repeat=4)
    opening = inset(base, .85)
    shelf = edge + 1
    for k, a in enumerate(base):
        j = (k + 1) % len(base)
        b, c, d = base[j], opening[j], opening[k]
        face([(*p, edge) for p in (a, b, c, d)], "gold", (0, 0, -1))
        ox, oy = outward(d, c)
        face([(*d, edge), (*c, edge), (*c, shelf), (*d, shelf)],
             "bezel", (-ox, -oy, 0))
    span = 2 * max(x - CX for x, y in opening)
    region("belly", span, span, "belly")
    plate = face([(x, y, shelf) for x, y in opening], "screen", (0, 0, -1),
                 uvs=[(.5 + (x-CX)/span, .5 + (y-CY)/span) for x, y in opening])
    SIDES.append((plate, "belly"))
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 16, CY + sy * 16, rim + 6, boxes=6)

    # Daktronics corner displays. Stay inside the college3 rib dome
    # rather than placing the picture above its spring line at the wall.
    video = region("mackeyVideo", 20, 11, "main")
    for sx in (-1, 1):
        for sy in (-1, 1):
            o = (sx / math.sqrt(2), sy / math.sqrt(2))
            center = out_at(o, -140, 0, 60.5)
            oriented_box(center, (*o, 0), (-o[1], o[0], 0), (0, 0, 1),
                         0.6, 10.5, 6, ("cabinet", "cabinet"))
            picture(video, o, (-139.4, 10, 55), (-139.4, 10, 66))

    # Two strips across each upper sideline. Preserve the manufacturer's
    # length along the arc and sample a single continuous picture per strip.
    strip = region("mackeyRibbon", 47, 3, "lower")
    radius = 140
    segments = 12
    step = 47 / (segments * radius)
    half = radius * math.sin(step / 2)
    depth = radius * math.cos(step / 2)
    for side in (-1, 1):
        for end in (-1, 1):
            mid = side * math.pi / 2 + end * math.radians(12)
            for i in range(segments):
                angle = mid + (i + 0.5 - segments / 2) * step
                o = (math.cos(angle), math.sin(angle))
                center = out_at(o, -depth - 0.3, 0, 57)
                oriented_box(center, (*o, 0), (-o[1], o[0], 0), (0, 0, 1),
                             0.3, half, 1.65, ("cabinet", "cabinet"))
                u, v = i / segments, (i + 1) / segments
                picture(strip, o, (-depth, half, 55.5), (-depth, half, 58.5),
                        uvs=[(u, 1), (v, 1), (v, 0), (u, 0)])


def build_cube():
    W, D, C, zs, z0, z1, z2, z3, boxes = CUBES[STYLE]
    # (Its pictures sharper the smaller it is: all of them in one 2048 x 512.)
    k = min(1.4, 30 / W)
    main = box_foot(W, D, C)
    bar = box_foot(W + 0.6, D + 0.6, C + 0.2)
    skirt_hi = box_foot(W - 0.8, D - 0.8, C - 0.3)
    skirt_lo = box_foot(W - 6.4, D - 6.4, C * 0.53)
    crown = box_foot(W - 8, D - 8, 2)
    sk = ["lower"] * len(skirt_lo)
    lower_lip = 0.22
    lower_h = z0 - zs - 2 * LIP + 0.6
    main_lip = bar_lip = LIP
    if STYLE == "campusMid":
        # NM State's September 2021 Daktronics installation (panAm.md).
        # Keep the suspension and shell heights. Fit the exposed LEDs.
        upper = 21 + 10.5 / 12
        lower = 19 + 8.3125 / 12
        lower_h = 3 + 3.375 / 12
        bar = box_foot(upper, upper, C + 0.2)
        skirt_lo = skirt_hi = box_foot(lower, lower, C - 0.3)
        lower_lip = (z0 - zs - lower_h) / 2
        bar_lip = (z2 - z1 - lower_h) / 2
        main_lip = (z1 - z0 - 11.5) / 2
    screens_of(skirt_lo, sk, lower_h, "lower")
    level(skirt_lo, skirt_hi, zs, z0, sk, belly="belly", lip=lower_lip)
    ms = skins_for(main, "mainLong", "mainEnd", "cornerMain")
    screens_of(main, ms, z1 - z0 - 2 * main_lip, "main", px=20 * k)
    level(main, main, z0, z1, ms, cap_top=False, cap_bottom=True, lip=main_lip)
    bs = skins_for(bar, "barLong", "barEnd", "cornerBar")
    screens_of(bar, bs, z2 - z1 - 2 * bar_lip, "bar", px=30 * k)
    level(bar, bar, z1, z2, bs, top="deck", lip=bar_lip)
    level(crown, crown, z2, z3, [None] * len(crown), top="deck", cap_bottom=False)
    deck(crown, z3)
    truss(bar, z2 + 0.02)
    # (Out past the cut corners, hung from the deck's height: alongside the
    # ring, clear of the big screens.)
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * (W / 2 + 1.0), CY + sy * (D / 2 + 1.0), z3 + 1.2, boxes=boxes)
    return main, z0


# TD Garden's own (STYLE=garden), of 2021: four alike screens, 32.5 x 18 ft,
# leaning in a little toward their feet, dark steel over the corners between
# them; in under their feet four more, 23 x 6.5, tipped down to the floor
# seats; over it all, far out past them, two round rings of screen one on the
# other, each 3.5 ft high and 179 round (all the maker's figures), the
# building's name standing on the top one on each side. How high it hangs and
# how far out each part is: fitted at once to two game photos, one from the
# Balcony, one from the floor, their cameras solved from the court's lines
# (the ring's size left free came out at 180 ft round), 2026-12-24.
HUB = {
    # (Half how wide, how far out at its foot, at its top; foot, top.)
    "main": (16.25, 18.0, 20.5, 40.0, 57.8),
    # (The ones under it, facing in: the same.)
    "in": (11.5, 13.6, 11.7, 41.2, 47.4),
    # (How far round; each ring's foot and top.)
    "ring": (28.5, (58.6, 62.1), (63.1, 66.6)),
    # (Half how wide, how high; how far over the ring.)
    "name": (12.6, 3.9, 0.15),
}


def build_garden():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    line = lambda o, d, z, w: [(CX + o[0] * d + o[1] * w * k, CY + o[1] * d - o[0] * w * k, z) for k in (-1, 1)]
    hw, d0, d1, z0, z1 = HUB["main"]
    region("mainLong", 2 * hw, math.hypot(z1 - z0, d1 - d0), "main")
    iw, e0, e1, y0, y1 = HUB["in"]
    region("barRound", 2 * iw, math.hypot(y1 - y0, e0 - e1), "bar", px=20)
    W, T = hw + 0.5, 0.35  # its frame: so far past the picture each way
    for o in ways:
        out, inn = (*o, -0.14), (-o[0], -o[1], -0.3)
        p, q = line(o, d0, z0, hw), line(o, d1, z1, hw)
        SIDES.append((face([*p, *q[::-1]], "screen", out, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "mainLong"))
        # Its frame, flush with it: under, over, either side.
        a, b = line(o, d0 - 0.05, z0 - T, W), line(o, d1 + 0.05, z1 + T, W)
        for ring in ([a[0], a[1], p[1], p[0]], [q[0], q[1], b[1], b[0]], [a[0], p[0], q[0], b[0]], [p[1], a[1], b[1], q[1]]):
            face(ring, "bezel", out)
        # Round the corner to the next one: dark, set back behind them.
        r = (o[1], -o[0])
        n0, n1 = line(r, d0 - 0.05, z0 - T, W)[0], line(r, d1 + 0.05, z1 + T, W)[0]
        back = lambda c, d: (c[0] - (o[0] + r[0]) * d, c[1] - (o[1] + r[1]) * d, c[2])
        lo, hi = [back(a[1], 0.7), back(n0, 0.7)], [back(b[1], 0.7), back(n1, 0.7)]
        face([lo[0], lo[1], hi[1], hi[0]], "housing", (o[0] + r[0], o[1] + r[1], 0))
        face([a[1], lo[0], hi[0], b[1]], "housing", (*r, 0))
        face([n0, lo[1], hi[1], n1], "housing", (*o, 0))
        for f in (0.28, 0.52, 0.76):
            m = lambda i: tuple(u + (v - u) * f for u, v in zip((a[1], n0)[i], (b[1], n1)[i]))
            rod(back(m(0), 0.3), back(m(1), 0.3), 0.09, "steel", 4)
        # Its foot in to the ones under it, those, and in from them.
        face([*line(o, d0 - 0.05, z0 - T, W), *line(o, e0, y0 - 0.3, iw)[::-1]], "trim", (0, 0, -1))
        face([a[1], lo[0], lo[1], n0, line(r, e0, y0 - 0.3, iw)[0], line(o, e0, y0 - 0.3, iw)[1]], "trim", (0, 0, -1))
        p, q = line(o, e0, y0, iw)[::-1], line(o, e1, y1, iw)[::-1]
        SIDES.append((face([*p, *q[::-1]], "screen", inn, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "barRound"))
        face([*line(o, e0, y0 - 0.3, iw), *line(o, e0, y0, iw)[::-1]], "bezel", inn)
        # (Between two of those, dark.)
        face([line(o, e0, y0 - 0.3, iw)[1], line(r, e0, y0 - 0.3, iw)[0], line(r, e1, y1, iw)[0], line(o, e1, y1, iw)[1]], "housing", (-o[0] - r[0], -o[1] - r[1], -0.3))
    ceil = [p for o in ways for p in line(o, e1, y1, iw)]
    face(ceil, "grille", (0, 0, -1))
    for x, y in ((0, 0), (5.5, 5.5), (-5.5, 5.5), (5.5, -5.5), (-5.5, -5.5)):
        box((CX + x - 1.2, CY + y - 1.2, y1 - 0.6), (CX + x + 1.2, CY + y + 1.2, y1), "cabinet")
    # Its top: a deck, steel up from it to the rings, out to them.
    top = z1 + T
    face([(*p[:2], top) for o in ways for p in line(o, d1, top, W)], "deck", (0, 0, 1))
    R, low, high = HUB["ring"]
    N = 48
    circle = lambda r: round_foot(2 * r, 2 * r, r, N // 4)
    for reg, kind, (a, b) in (("barLong", "bar", low), ("lower", "lower", high)):
        ft = circle(R)
        skins = [reg] * len(ft)
        region(reg, run_lengths(ft, skins, 4)[reg], b - a - 0.1, kind, px=26 if kind == "bar" else None)
        level(ft, ft, a, b, skins, lip=0.05, repeat=4, offset=len(ft) // 8, cap_top=False, cap_bottom=False)
        bk = circle(R - 0.9)
        for i in range(len(ft)):
            j = (i + 1) % len(ft)
            ox, oy = (ft[i][0] + ft[j][0]) / 2 - CX, (ft[i][1] + ft[j][1]) / 2 - CY
            face([(*bk[i], a), (*bk[j], a), (*bk[j], b), (*bk[i], b)], "grille", (-ox, -oy, 0))
            face([(*ft[i], a), (*ft[j], a), (*bk[j], a), (*bk[i], a)], "housing", (0, 0, -1))
            face([(*ft[i], b), (*ft[j], b), (*bk[j], b), (*bk[i], b)], "deck", (0, 0, 1))
    zr = high[1]
    for i in range(16):
        t = 2 * math.pi * (i + 0.5) / 16
        c, s = math.cos(t), math.sin(t)
        x, y = CX + c * (R - 0.6), CY + s * (R - 0.6)
        rod((x, y, low[0]), (x, y, zr), 0.12, "steel", 4)
        if i % 2:
            rod((x, y, zr - 0.6), (CX + c * 17.0, CY + s * 17.0, zr - 0.6), 0.14, "steel", 4)
            rod((x, y, low[0] + 0.4), (CX + c * 17.0, CY + s * 17.0, zr - 0.6), 0.1, "steel", 4)
    truss(box_foot(26, 26), top, zr - top - 0.6, "trim")
    # The name on each side, bent as the ring is.
    nw, nh, up = HUB["name"]
    bend = lambda o, z: [(CX + (o[0] * math.cos(t) + o[1] * math.sin(t)) * (R + 0.1), CY + (o[1] * math.cos(t) - o[0] * math.sin(t)) * (R + 0.1), z) for t in (nw / R * k / 4 for k in range(-4, 5))]
    for o in ways:
        letters(bend(o, zr + up), bend(o, zr + up + nh), "name", o)
        for t in (-0.8, 0.0, 0.8):
            c, s = math.cos(nw / R * t), math.sin(nw / R * t)
            x, y = CX + (o[0] * c + o[1] * s) * (R - 0.4), CY + (o[1] * c - o[0] * s) * (R - 0.4)
            rod((x, y, zr), (x, y, zr + 2.6), 0.08, "steel", 4)
    # What it hangs from, the rows of speakers off its corners.
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 11.0, CY + sy * 11.0
            box((x - 0.8, y - 0.8, zr - 0.6), (x + 0.8, y + 0.8, zr + 1.0), "cabinet")
            rod((x, y, zr + 1.0), (x, y, CZ + 8), 0.1, "cable", 4)
            speaker(CX + sx * 30.0, CY + sy * 24.0, 84.0, boxes=9, w=4.2, h=1.35, d=2.4, up=CZ + 8, curl=(0.4, 0.9))
    return None, z0


def name_sign(nw, nh, zn, off, o, foot=48.5):
    """The building's name on a black frame: half as wide as nw, nh high from
    zn up, `off` out from the middle toward o; a leg at either end, down to
    `foot`."""
    r = (o[1], -o[0])
    out = (o[0], o[1], 0)
    P = lambda u, f, z: (CX + r[0] * u + o[0] * f, CY + r[1] * u + o[1] * f, z)
    a, b = P(-nw - 0.3, off - 0.35, zn - 0.2), P(nw + 0.3, off - 0.03, zn + nh + 0.2)
    lo = tuple(min(p, q) for p, q in zip(a, b))
    hi = tuple(max(p, q) for p, q in zip(a, b))
    box(lo, hi, "housing")
    # (Read from in front: its left end is on the reader's left.)
    pts = [P(-nw, off, zn + nh), P(nw, off, zn + nh), P(nw, off, zn), P(-nw, off, zn)]
    SIDES.append((face(pts, "screen", out, uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "name"))
    for s in (-1, 1):
        rod(P(s * nw * 0.7, off - 0.2, foot), P(s * nw * 0.7, off - 0.2, zn - 0.2), 0.12, "steel", 4)


# Madison Square Garden's own (STYLE=drum), square with its corners taken off,
# every face bowed a little: four big screens (15.7 x 28 ft, the maker's
# figure) leaning out as they go up, narrow ones as tall over the corners
# between them; a band of screens over them (6 x 29); over that a black ring,
# the building's name along each side of it; small screens under it, tipped
# down to the floor seats. Where it hangs, how far out each edge is: fitted to
# a fan's photo whose camera is solved from the court's lines, 2026-12-22.
# (Each: how far out its sides are, half how long - at its foot, at its top -
# then z.)
DRUM = {
    "main": ((16.1, 14.0), (18.6, 14.6), 35.2, 51.0),
    "bar": ((19.6, 14.8), (20.2, 15.0), 51.2, 57.5),
    "name": ((20.5, 15.1), (20.5, 15.1), 57.8, 61.0),
    "lower": ((7.0, 5.6), (11.0, 9.6), 33.2, 35.6),
}


def bowed_foot(a, h, bow=0.9, n=4):
    """A square with its corners off, a out from the middle, its sides h
    either way along, each bowed out by `bow` more at its middle."""
    out = []
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        # (Left to right from in front.)
        rx, ry = oy, -ox
        for i in range(n + 1):
            t = -1 + 2 * i / n
            o = a + bow * (1 - t * t)
            out.append((CX + ox * o + rx * h * t, CY + oy * o + ry * h * t))
    return out


def build_drum():
    for k, (lo, hi, z0, z1) in DRUM.items():
        lip = 0.2 if k == "main" else 0.14
        flo, fhi = bowed_foot(*lo), bowed_foot(*hi)
        n = len(flo) // 4
        if k == "lower":
            skins = ["lower"] * len(flo)
        elif k == "name":
            skins = [None if i % n == n - 1 else "name" for i in range(len(flo))]
        else:
            corner = "cornerMain" if k == "main" else "cornerBar"
            skins = [corner if i % n == n - 1 else k + ("End" if i // n % 2 else "Long") for i in range(len(flo))]
        slant = math.hypot(z1 - z0, hi[0] - lo[0])
        mid = [((p[0] + q[0]) / 2, (p[1] + q[1]) / 2) for p, q in zip(flo, fhi)]
        screens_of(mid, skins, slant - 2 * lip, "lower" if k == "lower" else "name" if k == "name" else k)
        level(flo, fhi, z0, z1, skins, top="deck", lip=lip, repeat=4 if k == "lower" else 1)
    # What it hangs from: a truss on top of it, the speakers' arms, its
    # cables up to the ceiling's hub.
    z1 = DRUM["name"][3]
    truss(bowed_foot(13.0, 10.5), z1 + 0.02)
    for x in (-10.0, 10.0):
        for y in (-10.0, 10.0):
            box((CX + x - 0.7, CY + y - 0.5, z1 + 2.2), (CX + x + 0.7, CY + y + 0.5, z1 + 3.4), "cabinet")
            for o in (-0.4, 0.4):
                rod((CX + x + o, CY + y, z1 + 3.4), (CX + x * 1.2 + o, CY + y * 1.2, 87.2), 0.07, "cable", 5)
    return bowed_foot(*DRUM["main"][0]), DRUM["lower"][2]


# Crypto.com Arena's own (STYLE=round), of 2024: one screen right round,
# 27 ft high and 170.5 round (the maker's figures), hardly any corner to it -
# the big picture on each of the four ways it faces, narrow ones between them,
# the score's band along its foot; over it a ring with the building's name;
# under it a dark belly in to a square screen 18 ft across, four more on its
# slopes (16.5 x 14); a black ring of drapes hung over it. How high it hangs:
# off three game photos whose cameras are solved, 2026-12-22. And the two big
# boards over the right end's corners, 21 x 65.5 ft, tipped down.
ROUND = {"half": 26.0, "corner": 22.0, "z": (37.0, 41.6, 64.0), "name": (26.6, 64.4, 68.8), "belly": 31.0, "drape": (31.5, 72.5, 76.5)}
# (Each: the middle of it, how far out round the end; how far round from the
# way the side faces, degrees; its foot; how far back its foot is from its top.)
ROUND_END = {"out": 173.0, "at": 40.0, "z": 109.0, "w": 65.5, "h": 21.0, "tip": 4.0}


def build_round():
    half, rc = ROUND["half"], ROUND["corner"]
    foot = lambda h: round_foot(2 * h, 2 * h, h - (half - rc), 12)
    f = foot(half)
    z0, z1, z2 = ROUND["z"]
    # (12 sides to each quarter, the first on from a flat's near end: the
    # middle 24 degrees or so of each corner the narrow pictures'.)
    n = len(f)
    mid = [((f[i][0] + f[(i + 1) % n][0]) / 2 - CX, (f[i][1] + f[(i + 1) % n][1]) / 2 - CY) for i in range(n)]
    corner = [abs(abs(math.degrees(math.atan2(y, x))) % 90 - 45) < 13.5 for x, y in mid]
    ms = ["cornerMain" if c else "mainLong" for c in corner]
    bs = ["cornerBar" if c else "barLong" for c in corner]
    # (Runs start where a picture does.)
    k = next(i for i in range(n) if ms[i] != ms[i - 1])
    turn = lambda a: a[k:] + a[:k]
    f, ms, bs = turn(f), turn(ms), turn(bs)
    screens_of(f, bs, z1 - z0 - 0.12, "bar")
    level(f, f, z0, z1, bs, lip=0.06, cap_top=False, cap_bottom=False)
    screens_of(f, ms, z2 - z1 - 0.12, "main")
    level(f, f, z1, z2, ms, lip=0.06, cap_top=True, cap_bottom=False, top="deck")
    # The name's ring: four times round, a gap of black between.
    h, za, zb = ROUND["name"]
    g = turn(foot(h))
    screens_of(g, ["name" if m == "mainLong" else None for m in ms], zb - za - 0.12, "name")
    level(g, g, za, zb, ["name" if m == "mainLong" else None for m in ms], top="deck", lip=0.06, other="bezel")
    # The belly: in and down to the square screen, a screen on each slope
    # that faces a side.
    z = ROUND["belly"]
    sq = 9.5
    inner = []
    for x, y in f:
        dx, dy = x - CX, y - CY
        t = sq / max(abs(dx), abs(dy))
        inner.append((CX + dx * t, CY + dy * t))
    for i in range(n):
        j = (i + 1) % n
        a, b, c, d = inner[i], inner[j], f[j], f[i]
        mx, my = (c[0] + d[0]) / 2 - CX, (c[1] + d[1]) / 2 - CY
        face([(*a, z), (*b, z), (*c, z0), (*d, z0)], "grille", (mx * 0.2, my * 0.2, -10))
    region("belly", 18.0, 18.0, "belly")
    q = [(CX - 9, CY - 9), (CX + 9, CY - 9), (CX + 9, CY + 9), (CX - 9, CY + 9)]
    SIDES.append((face([(x, y, z - 0.25) for x, y in q], "screen", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "belly"))
    for i in range(4):
        a, b = q[i], q[(i + 1) % 4]
        face([(*a, z - 0.25), (*b, z - 0.25), (*b, z), (*a, z)], "bezel", ((a[0] + b[0]) / 2 - CX, (a[1] + b[1]) / 2 - CY, 0))
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        rx, ry = oy, -ox
        P = lambda u, d, up: (CX + ox * d + rx * u, CY + oy * d + ry * u, z + (d - sq) / (half - sq) * (z0 - z) - up)
        lo, hi = 10.4, 23.3
        SIDES.append((face([P(-8.25, lo, 0.7), P(8.25, lo, 0.7), P(8.25, hi, 0.7), P(-8.25, hi, 0.7)], "screen", (ox * 0.4, oy * 0.4, -1), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "belly"))
        for u in (-8.25, 8.25):
            face([P(u, lo, 0.7), P(u, hi, 0.7), P(u, hi, 0.0), P(u, lo, 0.0)], "housing", (rx * u, ry * u, 0))
        for d, s in ((lo, -1), (hi, 1)):
            face([P(-8.25, d, 0.7), P(8.25, d, 0.7), P(8.25, d, 0.0), P(-8.25, d, 0.0)], "housing", (ox * s, oy * s, 0))
        # Its lamps, between the screens.
        for t in (-0.7, 0.7):
            c = (CX + (ox + rx * t) * 21.5 * 0.86, CY + (oy + ry * t) * 21.5 * 0.86)
            box((c[0] - 0.8, c[1] - 0.8, z0 - 2.9), (c[0] + 0.8, c[1] + 0.8, z0 - 1.2), "cabinet")
    # What it hangs from: a truss on it, the ring of drapes over it, its
    # cables.
    truss(foot(22.0), zb + 0.02)
    r, da, db = ROUND["drape"]
    m = 32
    ring = [(CX + r * math.sin(2 * math.pi * i / m), CY + r * math.cos(2 * math.pi * i / m)) for i in range(m)]
    inn = [(CX + (x - CX) * 0.84, CY + (y - CY) * 0.84) for x, y in ring]
    for i in range(m):
        j = (i + 1) % m
        a, b, c, d = ring[i], ring[j], inn[j], inn[i]
        o = ((a[0] + b[0]) / 2 - CX, (a[1] + b[1]) / 2 - CY)
        face([(*a, da), (*b, da), (*b, db), (*a, db)], "grille", (*o, 0))
        face([(*d, da), (*c, da), (*c, db), (*d, db)], "grille", (-o[0], -o[1], 0))
        face([(*a, da), (*b, da), (*c, da), (*d, da)], "grille", (0, 0, -1))
        face([(*a, db), (*b, db), (*c, db), (*d, db)], "deck", (0, 0, 1))
    for i in range(12):
        a = 2 * math.pi * (i + 0.5) / 12
        x, y = math.cos(a), math.sin(a)
        rod((CX + x * 21.0, CY + y * 21.0, zb + 2.2), (CX + x * 24.0, CY + y * 24.0, CZ + 2), 0.07, "cable", 4)
    # The end's two boards.
    e = ROUND_END
    for sy in (-1, 1):
        t = math.radians(e["at"])
        nx, ny = -math.sin(t), -sy * math.cos(t)  # (the way it faces)
        c = (CX + 57.5 - nx * e["out"], CY - ny * e["out"])
        rx, ry = ny, -nx
        w = e["w"] / 2
        rise = math.sqrt(e["h"] ** 2 - e["tip"] ** 2)
        lo = [(c[0] + rx * u, c[1] + ry * u) for u in (-w, w)]
        fo = lo + [(x - nx * 2.2, y - ny * 2.2) for x, y in reversed(lo)]
        up = [(x + nx * e["tip"], y + ny * e["tip"]) for x, y in fo]
        level(fo, up, e["z"], e["z"] + rise, ["mainEnd", None, None, None], lip=0.5, top="plate", bottom="plate", other="plate")
        for u in (-0.36, 0.0, 0.36):
            x, y = c[0] + rx * w * 2 * u + nx * (e["tip"] - 1.0), c[1] + ry * w * 2 * u + ny * (e["tip"] - 1.0)
            rod((x, y, e["z"] + rise), (x, y, e["z"] + rise + 9.5), 0.12, "cable", 4)
    region("mainEnd", e["w"] - 2 * RECESS, e["h"] - 1.0, "main", px=12)
    return f, z


# Chase Center's own (STYLE=bay): four big screens leaning in toward their
# foot (57 x 35 ft along the court, 28 x 35 over its ends), each bowed out and
# its foot sagging a little at the middle, a narrow one down each corner
# between them; a ring of a board over them, 83 x 53 (the maker's figure), the
# building's name standing on it on every side; inside, behind the big ones,
# screens tipped down to the floor seats. Then the boards out over the stands:
# one 81 ft long over each side, on the back of a dark truss box, facing the
# upper deck behind it, and one off each end of each box, seen from both
# sides. Fitted to five photos whose cameras are solved, 2026-12-22.
BAY = {
    # (Half how long and how far out at its top, the same at its foot; its bow
    # out, its foot's sag at the middle.)
    "long": ((28.6, 20.1), (28.6, 14.9), 1.6, 1.8),
    "end": ((13.9, 35.3), (13.5, 30.4), 0.9, 0.9),
    "z": (42.7, 77.2),
    # (Its size, its corners' radius, foot and top.)
    "ring": (83.0, 53.0, 11.0, 77.5, 86.0),
    # (Half how wide, its foot, how high; how far out over a side, an end.)
    "name": (16.0, 86.6, 3.0, 25.6, 40.6),
    # The ones inside: (which way they hang: along the court or over an end;
    # along, how far out, z of the middle; size; what they show).
    "in": (
        ("long", 0.0, 10.0, 47.8, 21.5, 12.0, "mainLong"),
        ("long", -15.6, 10.0, 47.2, 9.0, 6.0, "belly"),
        ("long", 15.6, 10.0, 47.2, 9.0, 6.0, "belly"),
        ("end", 0.0, 26.0, 47.6, 20.0, 11.5, "mainLong"),
    ),
    "tip": 28.0,
    # The boxes over the sides: half how long, from and to how far out, foot,
    # how high. The boards on their backs; off their ends (how far along, out,
    # half how long).
    "box": (42.0, 51.0, 76.0, 82.0, 7.4),
    "side": (40.4, 77.2, 83.3, 90.7),
    "far": (60.0, 65.0, 16.0, 84.0, 92.3),
    # What it all hangs from.
    "hang": 116.0,
}


def letters(lo, hi, reg, out):
    """A sign of letters on their own through two lines of points (as panel's):
    its picture and nothing round it."""
    n = len(lo) - 1
    region(reg, sum(math.dist(lo[i], lo[i + 1]) for i in range(n)), math.dist(lo[n // 2], hi[n // 2]), "main")
    for i in range(n):
        u0, u1 = i / n, (i + 1) / n
        SIDES.append((face([lo[i], lo[i + 1], hi[i + 1], hi[i]], "letters", (*out, 0), uvs=[(u0, 1), (u1, 1), (u1, 0), (u0, 0)]), reg))


def panel(lo, hi, reg, out, lip=0.35, thick=1.0, back=None, mat="housing", behind=None):
    """A screen in its frame through two lines of points, its foot and its
    top (left to right from in front), as bowed, sagging or leaning as they
    are; facing `out` (x, y); back: what it shows behind (a region), if it is
    seen from both sides; behind: its back's material, if not."""
    lo, hi = [Vector(p) for p in lo], [Vector(p) for p in hi]
    n = len(lo) - 1
    o = Vector((*out, 0.0))
    o.normalize()
    at = lambda p: tuple(p)
    run = [0.0]
    for i in range(n):
        run.append(run[-1] + ((lo[i + 1] + hi[i + 1]) / 2 - (lo[i] + hi[i]) / 2).length)
    # (Its picture's edges: lip in from the foot, the top and either side.)
    s = lip / (run[-1] / n)
    mix = lambda line, i: line[0].lerp(line[1], s) if i == 0 else line[n].lerp(line[n - 1], s) if i == n else line[i]
    a, b = [], []
    for i in range(n + 1):
        p, q = mix(lo, i), mix(hi, i)
        t = lip / (q - p).length
        a.append(p.lerp(q, t))
        b.append(p.lerp(q, 1 - t))
    region(reg, run[-1] - 2 * lip, (hi[n // 2] - lo[n // 2]).length - 2 * lip, "main")
    d = o * -thick

    def front(shift, w, reg):
        u = lambda i: (run[i] / run[-1]) if w > 0 else 1 - run[i] / run[-1]
        for i in range(n):
            j = i + 1
            q = lambda *ps: [at(p + shift) for p in ps]
            face(q(lo[i], lo[j], a[j], a[i]), mat, o * w)
            face(q(b[i], b[j], hi[j], hi[i]), mat, o * w)
            SIDES.append((face(q(a[i], a[j], b[j], b[i]), "screen", o * w, uvs=[(u(i), 1.0), (u(j), 1.0), (u(j), 0.0), (u(i), 0.0)]), reg))
        for i in (0, n):
            face([at(p + shift) for p in (lo[i], a[i], b[i], hi[i])], mat, o * w)

    front(Vector((0, 0, 0)), 1, reg)
    if back:
        front(d, -1, back)
    for i in range(n):
        j = i + 1
        if not back:
            face([at(p + d) for p in (lo[i], lo[j], hi[j], hi[i])], behind or ("back" if mat == "back" else "deck"), -o)
        face([at(lo[i]), at(lo[j]), at(lo[j] + d), at(lo[i] + d)], mat, (0, 0, -1))
        face([at(hi[i]), at(hi[j]), at(hi[j] + d), at(hi[i] + d)], mat, (0, 0, 1))
    for i, k in ((0, n), (n, 0)):
        face([at(lo[i]), at(hi[i]), at(hi[i] + d), at(lo[i] + d)], mat, lo[i] - lo[k])


def build_bay():
    z0, z1 = BAY["z"]
    zh = BAY["hang"]
    # (A big one's left and right edges, at its foot and its top: where the
    # corner ones go between.)
    edge = {}
    N = 8
    for way, (ox, oy) in enumerate(((0, 1), (1, 0), (0, -1), (-1, 0))):
        k = "end" if ox else "long"
        (wt, dt), (wf, df), bow, sag = BAY[k]
        rx, ry = oy, -ox
        line = lambda w, d, z, g: [(CX + ox * (d + bow * (1 - t * t)) + rx * w * t, CY + oy * (d + bow * (1 - t * t)) + ry * w * t, z - g * (1 - t * t)) for t in (-1 + 2 * i / N for i in range(N + 1))]
        lo, hi = line(wf, df, z0, sag), line(wt, dt, z1, 0.0)
        panel(lo, hi, "mainEnd" if ox else "mainLong", (ox, oy))
        edge[way] = (lo[0], lo[-1], hi[0], hi[-1])
        # Its frame behind it, up to the ring.
        for t in (-0.62, 0.62):
            p = lambda d, z: (CX + ox * d + rx * wt * t, CY + oy * d + ry * wt * t, z)
            rod(p(df - 1.6, z0 + 2), p(dt - 1.6, z1), 0.22, "steel", 4)
            rod(p(df - 1.6, z0 + 2), p(dt - 9.0, z1), 0.16, "steel", 4)
        # The ones inside, facing in and down.
        c, s = math.cos(math.radians(BAY["tip"])), math.sin(math.radians(BAY["tip"]))
        for kind, u, d, z, w, h, reg in BAY["in"]:
            if kind != k:
                continue
            q = lambda e, f: (CX + ox * (d - f * s * h / 2) - rx * (u + e * w / 2), CY + oy * (d - f * s * h / 2) - ry * (u + e * w / 2), z + f * c * h / 2)
            panel([q(-1, -1), q(1, -1)], [q(-1, 1), q(1, 1)], reg, (-ox, -oy), lip=0.25, thick=0.6)
            for e in (-0.6, 0.6):
                x, y, zt = q(e, 1)
                rod((x, y, zt), (x, y, z1), 0.08, "cable", 4)
    for way in range(4):
        # (From one's right edge to the next one's left, a dark seam at each.)
        _, a, _, b = edge[way]
        c, _, d, _ = edge[(way + 1) % 4]
        G = lambda p, q, t: tuple(p[i] + (q[i] - p[i]) * t for i in range(3))
        ox, oy = (a[0] + c[0]) / 2 - CX, (a[1] + c[1]) / 2 - CY
        gap = lambda p, q: 0.45 / math.hypot(q[0] - p[0], q[1] - p[1])
        lo = [G(a, c, gap(a, c)), G(a, c, 1 - gap(a, c))]
        hi = [G(b, d, gap(b, d)), G(b, d, 1 - gap(b, d))]
        nx, ny = outward(lo[0], lo[1])
        panel(lo, hi, "cornerMain", (nx, ny), lip=0.12)
    # The ring.
    w, h, r, za, zb = BAY["ring"]
    steps = 6
    f = round_foot(w, h, r, steps)
    # (round_foot: the near side's flat first, then its corner, and so on.)
    skins = []
    for reg in ("barLong", "barEnd", "barLong", "barEnd"):
        skins += [reg] + ["cornerBar"] * steps
    screens_of(f, skins, zb - za - 2 * 0.3, "bar")
    level(f, f, za, zb, skins, lip=0.3, cap_top=False, cap_bottom=False)
    inner = [(CX + (x - CX) * 0.94, CY + (y - CY) * 0.91) for x, y in f]
    n = len(f)
    for i in range(n):
        j = (i + 1) % n
        o = ((f[i][0] + f[j][0]) / 2 - CX, (f[i][1] + f[j][1]) / 2 - CY)
        face([(*f[i], za), (*f[j], za), (*inner[j], za), (*inner[i], za)], "housing", (0, 0, -1))
        face([(*f[i], zb), (*f[j], zb), (*inner[j], zb), (*inner[i], zb)], "deck", (0, 0, 1))
        face([(*inner[i], za), (*inner[j], za), (*inner[j], zb), (*inner[i], zb)], "deck", (-o[0], -o[1], 0))
    nw, zn, nh, dl, de = BAY["name"]
    for off, o in ((dl, (0, 1)), (dl, (0, -1)), (de, (1, 0)), (de, (-1, 0))):
        name_sign(nw, nh, zn, off, o, foot=zb)
    region("name", 2 * nw, nh, "name")
    # What holds it: a truss round inside the ring, two across, its cables.
    truss(box_foot(70, 40), za + 3.0, 4.0)
    for x in (-22.0, 0.0, 22.0):
        for z in (za + 3.0, za + 7.0):
            rod((CX + x, CY - 18.4, z), (CX + x, CY + 18.4, z), 0.14, "steel", 4)
        for sy in (-1, 1):
            box((CX + x - 0.8, CY + sy * 18.4 - 0.6, za + 7.0), (CX + x + 0.8, CY + sy * 18.4 + 0.6, za + 8.4), "cabinet")
            rod((CX + x, CY + sy * 18.4, za + 8.4), (CX + x, CY + sy * 18.4, zh), 0.09, "cable", 4)
    # The speakers, off its corners.
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 30.0, CY + sy * 38.0, 88.0, boxes=9, up=zh)
    # Out over the stands.
    hw, d0, d1, zf, bh = BAY["box"]
    sw, sd, sa, sb = BAY["side"]
    fx, fy, fw, fa, fb = BAY["far"]
    for sy in (-1, 1):
        cy = CY + sy * (d0 + d1) / 2
        truss(box_foot(2 * hw, d1 - d0, cy=cy), zf, bh, "trim")
        for x in (-28.0, -14.0, 0.0, 14.0, 28.0):
            for z in (zf, zf + bh):
                rod((CX + x, cy - 10.9, z), (CX + x, cy + 10.9, z), 0.12, "trim", 4)
        for x in (-38.0, 0.0, 38.0):
            for y in (-10.9, 10.9):
                rod((CX + x, cy + y, zf + bh), (CX + x, cy + y, zh), 0.12, "cable", 4)
        # (Read from behind it: from the near side x runs to the right.)
        y = CY + sy * sd
        L = [(CX - sy * sw, y), (CX, y), (CX + sy * sw, y)]
        panel([(*p, sa) for p in L], [(*p, sb) for p in L], "barRound", (0, sy), lip=0.25, thick=0.8)
        for sx in (-1, 1):
            x, y = CX + sx * fx, CY + sy * fy
            L = [(x, y + sx * fw), (x, y - sx * fw)]
            panel([(*p, fa) for p in L], [(*p, fb) for p in L], "barEnd", (sx, 0), lip=0.25, thick=1.4, back="barEnd")
            for e in (-0.6, 0.6):
                rod((x - sx * 0.7, y + e * fw, fb), (x - sx * 0.7, y + e * fw, zh), 0.1, "cable", 4)
    return None, z0


# Kaseya Center's own (STYLE=rings), of 2024: two rings of screens one over
# the other, 213 ft round, leaning out; under them four curved screens, 19.5 x
# 29.5 ft (the maker's figures), one to a side and nothing at the corners, the
# building's name along each one's foot, a smaller screen on its back tipped
# down to the floor; in the middle a ball of screens, black seams round it, the
# name on a plate at its foot. Out over the stands' corners four more, 17 x 44
# ft. Where it hangs, how far out each part is: fitted to a photo from a game
# whose camera is solved from the court's lines, 2026-12-22; its shape off the
# designers' drawing of it.
#   GORES=<file>: the ball's eight gores another shape, each its rows from its
# foot up, [how far out, z, the way to its middle, half its width (radians)] -
# the real one's, its team's own mark. Not the game's: that board's file goes
# with the Team Info that names the building (VenueName board).
RINGS = {
    # (Each: how far out at its foot, at its top, then z.)
    "bar": (33.6, 34.8, 60.1, 64.7),
    "lower": (33.9, 35.1, 67.4, 72.0),
}
# (Half its width; how far out its ends are at its foot, at its top; how much
# further its middle; z of its foot, of the name's top, of its top.)
RINGS_MAIN = {"half": 14.75, "out": (24.8, 27.4), "bow": 2.7, "z": (36.2, 38.4, 57.0)}
RINGS_BALL = {"foot": 41.0, "r": 15.3, "z": 56.3}
RINGS_CORNER = {"at": (109.0, 149.0), "w": 44.0, "h": 17.0, "z": 86.5, "tip": 3.0}


def build_rings():
    circle = lambda r, n=48: round_foot(2 * r, 2 * r, r, n // 4)
    for k, (r0, r1, z0, z1) in RINGS.items():
        lo, hi = circle(r0), circle(r1)
        skins = [k if k == "lower" else "barLong"] * len(lo)
        lens = run_lengths(lo, skins, 4)
        reg = skins[0]
        region(reg, lens[reg], math.hypot(z1 - z0, r1 - r0) - 0.3, k)
        level(lo, hi, z0, z1, skins, lip=0.15, repeat=4, offset=len(lo) // 8, cap_top=False, cap_bottom=False)
        # (Open in the middle: its back, its top, its foot.)
        bl, bh = circle(r0 - 1.7), circle(r1 - 1.7)
        for i in range(len(lo)):
            j = (i + 1) % len(lo)
            o = ((lo[i][0] + lo[j][0]) / 2 - CX, (lo[i][1] + lo[j][1]) / 2 - CY)
            face([(*bl[i], z0), (*bl[j], z0), (*bh[j], z1), (*bh[i], z1)], "grille", (-o[0], -o[1], 0))
            face([(*lo[i], z0), (*lo[j], z0), (*bl[j], z0), (*bl[i], z0)], "housing", (0, 0, -1))
            face([(*hi[i], z1), (*hi[j], z1), (*bh[j], z1), (*bh[i], z1)], "deck", (0, 0, 1))
        # The show lights in its cove.
        if k == "bar":
            for i in range(16):
                a = 2 * math.pi * (i + 0.5) / 16
                x, y = CX + math.cos(a) * (r0 - 1.0), CY + math.sin(a) * (r0 - 1.0)
                box((x - 0.4, y - 0.4, z0 - 1.1), (x + 0.4, y + 0.4, z0), "cabinet")
    # The four screens, each a slab bent out in the middle.
    m = RINGS_MAIN
    hw, (z0, zn, z1), N, T = m["half"], m["z"], 8, 2.2
    region("mainLong", 2 * hw, z1 - zn - 0.3, "main")
    region("mainEnd", 21.0, 9.6, "main", px=12)
    region("name", 2 * hw, zn - z0 - 0.2, "name")
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        rx, ry = oy, -ox

        def P(t, z, back=0.0):
            f = (z - z0) / (z1 - z0)
            d = m["out"][0] + (m["out"][1] - m["out"][0]) * f + m["bow"] * (1 - t * t) - back
            return (CX + ox * d + rx * hw * t, CY + oy * d + ry * hw * t, z)

        ts = [-1 + 2 * i / N for i in range(N + 1)]
        out = (ox, oy, -0.12)
        for a, b in zip(ts, ts[1:]):
            ua, ub = (a + 1) / 2, (b + 1) / 2
            for reg, lo, hi in (("name", z0 + 0.1, zn - 0.1), ("mainLong", zn, z1 - 0.3)):
                SIDES.append((face([P(a, lo), P(b, lo), P(b, hi), P(a, hi)], "screen", out, uvs=[(ua, 1), (ub, 1), (ub, 0), (ua, 0)]), reg))
            for lo, hi in ((z0, z0 + 0.1), (zn - 0.1, zn), (z1 - 0.3, z1)):
                face([P(a, lo), P(b, lo), P(b, hi), P(a, hi)], "bezel", out)
            face([P(a, z0, T), P(b, z0, T), P(b, z1, T), P(a, z1, T)], "housing", (-ox, -oy, 0.12))
            face([P(a, z0), P(b, z0), P(b, z0, T), P(a, z0, T)], "housing", (0, 0, -1))
            face([P(a, z1), P(b, z1), P(b, z1, T), P(a, z1, T)], "deck", (0, 0, 1))
        for t in (-1, 1):
            face([P(t, z0), P(t, z0, T), P(t, z1, T), P(t, z1)], "housing", (rx * t, ry * t, 0))
        # The one on its back, tipped down to the floor.
        k = 10.5 / hw
        Q = lambda t, f: tuple(p + q for p, q in zip(P(0, z0 + 0.6, T + 0.4 + 5.4 * f), (rx * 10.5 * t, ry * 10.5 * t, 8.0 * f)))
        SIDES.append((face([Q(1, 0), Q(-1, 0), Q(-1, 1), Q(1, 1)], "screen", (-ox, -oy, -0.8), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "mainEnd"))
        for t in (-1, 1):
            face([Q(t, 0), Q(t, 1), P(t * k, z0 + 8.6, T - 0.1)], "housing", (rx * t, ry * t, 0))
        face([Q(-1, 1), Q(1, 1), P(k, z0 + 8.6, T - 0.1), P(-k, z0 + 8.6, T - 0.1)], "deck", (0, 0, 1))
        # What it hangs from.
        for t in (-0.8, 0.8):
            x, y, z = P(t, z1, T / 2)
            rod((x, y, z), (x + ox * 1.5, y + oy * 1.5, CZ + 8), 0.08, "cable", 4)
            box((x - 0.5, y - 0.5, z), (x + 0.5, y + 0.5, z + 1.0), "steel")
    # The ball: eight gores of it, two to a picture.
    b = RINGS_BALL
    foot, R, zc = b["foot"], b["r"], b["z"]
    region("ball", 2 * math.pi * R / 4, 40.0, "ball")
    gores = [[[R * math.sin(math.pi * j / 14), zc - R * math.cos(math.pi * j / 14), 2 * math.pi * (g + 0.5) / 8 - math.pi / 2, math.pi / 8] for j in range(15)] for g in range(8)]
    own = os.environ.get("GORES")
    if own:
        with open(own) as f:
            gores = json.load(f)
    for g, rows in enumerate(gores):
        u0, M = 0.5 * (g % 2), len(rows) - 1

        def at(j, e, inn=0.0):
            # Row j of it, e across (-1 to 1).
            r, z, mid, half = rows[j]
            r = max(0.0, r - inn)
            return (CX + r * math.cos(mid + half * e), CY + r * math.sin(mid + half * e), z)

        for j in range(M):
            v0, v1 = 1 - j / M, 1 - (j + 1) / M
            for e0, e1 in ((-1, 0), (0, 1)):
                corners = ((j, e0, u0 + 0.25 * (e0 + 1), v0), (j, e1, u0 + 0.25 * (e1 + 1), v0), (j + 1, e1, u0 + 0.25 * (e1 + 1), v1), (j + 1, e0, u0 + 0.25 * (e0 + 1), v1))
                q = [at(*c[:2]) for c in corners]
                keep = [i for i in range(4) if math.dist(q[i], q[i - 1]) > 1e-3]
                if len(keep) < 3:
                    continue
                c = [sum(p[i] for p in q) / 4 for i in range(3)]
                out = (c[0] - CX, c[1] - CY, (c[2] - zc) * (0.3 if own and c[2] > zc else 1.0))
                SIDES.append((face([q[i] for i in keep], "screen", out, uvs=[corners[i][2:] for i in keep]), "ball"))
                if own and c[2] > zc:
                    # (Its back, where it stands open.)
                    p = [at(*corners[i][:2], 0.35) for i in keep]
                    face(p, "grille", tuple(-v for v in out))
    # The plate at its foot: the building's name to whoever is under it.
    region("plate", 5.4, 5.4, "name")
    ring = [(CX + 3.4 * math.cos(2 * math.pi * i / 20), CY + 3.4 * math.sin(2 * math.pi * i / 20)) for i in range(20)]
    face([(*p, foot - 0.25) for p in ring], "bezel", (0, 0, -1))
    for i in range(20):
        p, q = ring[i], ring[(i + 1) % 20]
        face([(*p, foot - 0.25), (*q, foot - 0.25), (*q, foot + 0.5), (*p, foot + 0.5)], "bezel", (p[0] - CX, p[1] - CY, 0))
    SIDES.append((face([(CX + x * 2.35, CY + y * 2.35, foot - 0.3) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "screen", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "plate"))
    # The rings' cables.
    for i in range(8):
        a = 2 * math.pi * (i + 0.5) / 8
        x, y = math.cos(a), math.sin(a)
        rod((CX + x * 34.0, CY + y * 34.0, RINGS["bar"][3]), (CX + x * 34.2, CY + y * 34.2, CZ + 8), 0.07, "cable", 4)
    # The four out over the corners.
    e = RINGS_CORNER
    region("wrap", e["w"] - 1.0, e["h"] - 1.0, "main", px=13)
    rise = math.sqrt(e["h"] ** 2 - e["tip"] ** 2)
    for sx in (-1, 1):
        for sy in (-1, 1):
            c = (CX + sx * e["at"][0], CY + sy * e["at"][1])
            nx, ny = norm2(CX - c[0], CY - c[1])
            rx, ry = ny, -nx
            w = e["w"] / 2
            lo = [(c[0] + rx * u, c[1] + ry * u) for u in (-w, w)]
            fo = lo + [(x - nx * 2.0, y - ny * 2.0) for x, y in reversed(lo)]
            up = [(x + nx * e["tip"], y + ny * e["tip"]) for x, y in fo]
            level(fo, up, e["z"], e["z"] + rise, ["wrap", None, None, None], lip=0.5)
            for u in (-0.36, 0.36):
                x, y = c[0] + rx * w * 2 * u + nx * (e["tip"] - 1.0), c[1] + ry * w * 2 * u + ny * (e["tip"] - 1.0)
                rod((x, y, e["z"] + rise), (x, y, e["z"] + rise + 14.0), 0.12, "cable", 4)
    return circle(26.0), z0


# Philadelphia's own (STYLE=bow, 2019): two screens as long as the court's
# sides see them, 28.5 ft high, bent in at the middle until they all but meet,
# the ends closed by two flat ones; the building's name round a black box on
# top; over it all two long bands bent the other way, one over each long side,
# seen from both sides, lamps under them (they come down over the screens for
# a show: here where they hang in a game). Fitted to three real photos whose
# cameras are solved from the court and the ribbon boards, 2026-12-23; the
# maker's figures (62 x 28 ft, 22 ft ends, 65 ft bands) agree.
BOW = {
    # Half its long side, half its end, how far in the long ones bend, z.
    "main": (28.0, 11.2, 9.6, (42.0, 70.5)),
    # The box: half its long side, half its end, z.
    "name": (17.8, 7.0, (71.4, 75.1)),
    # A band: half its length, how far out its ends are, how much further its
    # middle, z.
    "band": (30.7, 15.4, 5.9, (76.5, 81.5)),
}


def build_bow():
    hx, hy, bow, (z0, z1) = BOW["main"]
    N = 12
    # (A line of points left to right from in front of the side oy faces, y
    # out from the middle by d at its ends and by d + b at its middle.)
    line = lambda oy, w, d, b, z: [(CX + oy * w * t, CY + oy * (d + b * (1 - t * t)), z) for t in (-1 + 2 * i / N for i in range(N + 1))]
    for oy in (1, -1):
        panel(line(oy, hx, hy, -bow, z0), line(oy, hx, hy, -bow, z1), "mainLong", (0, oy), lip=0.2)
    for ox in (1, -1):
        # (Its edges short of the long ones' faces, which bend in from there.)
        L = [(CX + ox * hx, CY - ox * w) for w in (-hy + 0.35, 0.0, hy - 0.35)]
        panel([(*p, z0) for p in L], [(*p, z1) for p in L], "mainEnd", (ox, 0), lip=0.15, thick=0.35)
    # Its floor and its top, between the two long ones.
    for z, m, nz in ((z0 + 0.6, "housing", -1), (z1 - 0.6, "deck", 1)):
        a, b = line(1, hx - 0.5, hy - 0.9, -bow, z), line(-1, hx - 0.5, hy - 0.9, -bow, z)[::-1]
        for i in range(N):
            face([a[i], a[i + 1], b[i + 1], b[i]], m, (0, 0, nz))
    # The beam under it, end to end, its lamps.
    truss(box_foot(2 * hx - 12, 4.6), z0 - 1.4, 1.2, "trim")
    for x in range(-20, 21, 5):
        box((CX + x - 0.5, CY - 0.5, z0 - 2.7), (CX + x + 0.5, CY + 0.5, z0 - 1.4), "cabinet")
    # The box with the name on it.
    nx, ny, (n0, n1) = BOW["name"]
    box((CX - nx + 0.03, CY - ny + 0.03, n0), (CX + nx - 0.03, CY + ny - 0.03, n1), "housing")
    for w, o, reg in ((nx, (0, 1), "name"), (nx, (0, -1), "name"), (ny, (1, 0), "nameEnd"), (ny, (-1, 0), "nameEnd")):
        off = ny if o[1] else nx
        r = (o[1], -o[0])
        P = lambda u, z: (CX + r[0] * u + o[0] * off, CY + r[1] * u + o[1] * off, z)
        SIDES.append((face([P(-w, n1), P(w, n1), P(w, n0), P(-w, n0)], "screen", (*o, 0), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), reg))
        region(reg, 2 * w, n1 - n0, "name")
    # What holds them: down through the box to the screens' own frame.
    for x in (-24.0, -8.0, 8.0, 24.0):
        for y in (-3.0, 3.0) if abs(x) < 20 else (-6.5, 6.5):
            rod((CX + x, CY + y, z1 - 0.6), (CX + x, CY + y, CZ + 2), 0.09, "cable", 4)
    # The bands.
    bx, by, bb, (b0, b1) = BOW["band"]
    for oy in (1, -1):
        lo, hi = line(oy, bx, by, bb, b0), line(oy, bx, by, bb, b1)
        panel(lo, hi, "barLong", (0, oy), lip=0.2, thick=1.6, back="barLong")
        for i in range(1, N, 2):
            x, y, _ = lo[i]
            box((x - 0.55, y - oy * 0.8 - 0.55, b0 - 1.6), (x + 0.55, y - oy * 0.8 + 0.55, b0 - 0.1), "cabinet")
            rod((x, y - oy * 0.8, b1), (x, y - oy * 0.8, CZ + 2), 0.07, "cable", 4)
    # The speakers, off its corners.
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 38.0, CY + sy * 25.0, 91.0, boxes=9)
    return None, z0


# Ball Arena's own (STYLE=wedge), of 2013: two screens along the court, 27 ft
# high and nearly 48 wide, a little narrower at the foot; behind them at each
# end a slab with a screen of its own, 21 x 25 ft, wider than the two are apart,
# its dark back showing past them; a band of screen round the top, twice as
# tall over the ends; two more underneath, a strip of lamps between; on top along
# each side the building's name. And out over the stands' corners four boards, a
# big screen between two narrow ones. The maker's figures; where each edge is,
# off a photo from a game whose camera is solved from the court and the ribbon
# boards, 2026-12-23.
WEDGE = {
    # Half its length at its foot and top, how far out, z.
    "long": (22.3, 24.0, 8.9, (37.0, 63.3)),
    "end": (11.4, 12.6, (25.3, 26.6), (36.5, 57.2)),
    # The band: half its length, how far out at its foot and top, z; over an
    # end from this z, so far out.
    "band": (24.2, (9.2, 9.9), (63.7, 67.9)),
    "bandEnd": (58.6, 24.4),
    # The name: half its width, z.
    "name": (17.6, (68.2, 72.0)),
    # A corner's: where its middle is, half its width, the three's shares, z.
    "corner": ((136.0, 112.0), 15.6, (0.25, 0.75), (86.6, 97.2)),
}


def build_wedge():
    w0, w1, d, (z0, z1) = WEDGE["long"]
    for oy in (1, -1):
        L = lambda w, z: [(CX - oy * w, CY + oy * d, z), (CX + oy * w, CY + oy * d, z)]
        panel(L(w0, z0), L(w1, z1), "mainLong", (0, oy), lip=0.3, thick=1.2)
    e0, e1, (x0, x1), (ez0, ez1) = WEDGE["end"]
    for ox in (1, -1):
        L = lambda x, w, z: [(CX + ox * x, CY + ox * w, z), (CX + ox * x, CY - ox * w, z)]
        panel(L(x0, e0, ez0), L(x1, e1, ez1), "mainEnd", (ox, 0), lip=0.35, thick=2.3)
    # Between them: its floor, two screens and the lamps' strip.
    a = d - 1.0
    zf = z0 + 0.25
    face([(CX - w0, CY - a, zf), (CX + w0, CY - a, zf), (CX + w0, CY + a, zf), (CX - w0, CY + a, zf)], "housing", (0, 0, -1))
    region("belly", 17.0, 2 * a - 0.8, "belly")
    for sx in (-1, 1):
        q = [(CX + sx * (4.2 if u else 21.2), CY + v * (a - 0.4), zf - 0.12) for u, v in ((0, -1), (1, -1), (1, 1), (0, 1))]
        # (Both the same way up: read from the near side.)
        SIDES.append((face(q, "screen", (0, 0, -1), uvs=[(u if sx < 0 else 1 - u, v) for u, v in ((0, 1), (1, 1), (1, 0), (0, 0))]), "belly"))
    for x in (-1.6, 1.6):
        for y in (-5.0, -1.7, 1.7, 5.0):
            box((CX + x - 0.5, CY + y - 0.5, zf - 0.5), (CX + x + 0.5, CY + y + 0.5, zf - 0.05), "cabinet")
    # Its sides over the end screens' tops, dark, and the band round them.
    bw, (b0, b1), (bz0, bz1) = WEDGE["band"]
    for oy in (1, -1):
        L = lambda o, z: [(CX - oy * bw, CY + oy * o, z), (CX + oy * bw, CY + oy * o, z)]
        panel(L(b0, bz0), L(b1, bz1), "barLong", (0, oy), lip=0.12, thick=0.6)
    tz, tx = WEDGE["bandEnd"]
    for ox in (1, -1):
        L = lambda z: [(CX + ox * tx, CY + ox * b0, z), (CX + ox * tx, CY - ox * b0, z)]
        panel(L(tz), L(bz1), "barEnd", (ox, 0), lip=0.12, thick=0.6)
    box((CX - bw + 0.3, CY - b0 + 0.6, bz1 - 1.2), (CX + bw - 0.3, CY + b0 - 0.6, bz1 - 0.6), "deck")
    # The name, a sign to each side.
    nw, (n0, n1) = WEDGE["name"]
    for o in ((0, 1), (0, -1)):
        name_sign(nw, n1 - n0, n0, b1 - 0.4, o, foot=bz1 - 0.6)
    region("name", 2 * nw, n1 - n0, "name")
    # What holds it, its speakers off its corners.
    for x in (-20.0, -7.0, 7.0, 20.0):
        for y in (-5.5, 5.5):
            rod((CX + x, CY + y, bz1 - 0.6), (CX + x, CY + y, CZ + 14), 0.09, "cable", 4)
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 36.0, CY + sy * 27.0, 92.0, boxes=10, up=CZ + 12)
    # The four over the stands' corners.
    (mx, my), hw, (s0, s1), (cz0, cz1) = WEDGE["corner"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            cx, cy = CX + sx * mx, CY + sy * my
            nx, ny = -sx * math.sqrt(0.5), -sy * math.sqrt(0.5)
            at = lambda t: (cx - ny * hw * (1 - 2 * t), cy + nx * hw * (1 - 2 * t))
            for t0, t1, reg in ((0.0, s0 - 0.012, "sideWrap"), (s0 + 0.012, s1 - 0.012, "wrap"), (s1 + 0.012, 1.0, "sideWrap")):
                p, q = at(t0), at(t1)
                panel([(*p, cz0), (*q, cz0)], [(*p, cz1), (*q, cz1)], reg, (nx, ny), lip=0.12, thick=1.2)
            for t in (0.1, 0.5, 0.9):
                x, y = at(t)
                rod((x - nx * 0.6, y - ny * 0.6, cz1), (x - nx * 0.6, y - ny * 0.6, CZ + 16), 0.1, "cable", 4)
    return None, z0


# Fiserv Forum's own (STYLE=flare), of 2018: four big screens the same size,
# bowed a little and leaning out as they go up, a tall narrow one filling each
# corner between them; on each a band over the picture and one under it. Open on
# top, a ring of truss with the building's name standing on each side; open
# underneath, screens round its inside. Its size and lean solved from three photos
# at once (28.4 x 24.6 ft each; the maker says 29 x 25), 2026-12-23, how high
# it hangs from the one of an open house. And four long boards hung over the
# stands' corners, from two of them.
FLARE = {
    # (Half how wide, how far out: at its foot, at its top; its bow.)
    "lo": (14.3, 16.4),
    "hi": (14.2, 18.4),
    "bow": 0.8,
    # (Its foot, the band under the picture's top, the one over it's foot, top.)
    "z": (41.6, 44.4, 60.2, 66.2),
    "in": (10.6, 12.2, 5.4),  # the ones inside: half how wide, out, how high
    "name": (8.5, 5.0),
    # (Each corner's: how far out along, across; half how wide; foot, top; the
    # way it faces, degrees round from the ends toward the sides.)
    "corner": (88.4, 73.9, 15.6, 77.5, 85.5, 59.7),
}


def build_flare():
    (w0, d0), (w1, d1), bow = FLARE["lo"], FLARE["hi"], FLARE["bow"]
    z0, za, zb, z1 = FLARE["z"]
    N = 6

    def line(o, z):
        # Across one face at z, left to right from in front of it.
        t = (z - z0) / (z1 - z0)
        w, d = w0 + (w1 - w0) * t, d0 + (d1 - d0) * t
        r = (o[1], -o[0])
        return [(CX + o[0] * (d + bow * (1 - k * k)) + r[0] * w * k, CY + o[1] * (d + bow * (1 - k * k)) + r[1] * w * k, z) for k in (-1 + 2 * i / N for i in range(N + 1))]

    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    # (Fewer pixels for the tall narrow ones and those over the corners, so the
    # atlas stays 512 high.)
    region("cornerMain", 4.2, z1 - z0 - 0.2, "main", px=16)
    region("wrap", 2 * FLARE["corner"][2] - 0.24, FLARE["corner"][4] - FLARE["corner"][3] - 0.24, "main", px=14)
    for o in ways:
        for a, b, reg in ((z0, za, "lower"), (za, zb, "mainLong"), (zb, z1, "barLong")):
            panel(line(o, a), line(o, b), reg, o, lip=0.1, thick=1.0)
        # The ones inside, tipped down a little.
        hw, out, h = FLARE["in"]
        r = (-o[1], o[0])
        P = lambda k, d, z: (CX + o[0] * d + r[0] * hw * k, CY + o[1] * d + r[1] * hw * k, z)
        panel([P(-1, out, z0 + 0.5), P(1, out, z0 + 0.5)], [P(-1, out - 1.2, z0 + 0.5 + h), P(1, out - 1.2, z0 + 0.5 + h)], "belly", (-o[0], -o[1]), lip=0.15, thick=0.5)
        # The name, standing on its top.
        nw, nh = FLARE["name"]
        name_sign(nw, nh, z1 + 0.5, d1 + bow - 0.5, o, foot=z1)
    region("name", 2 * FLARE["name"][0], FLARE["name"][1], "name")
    # The corners' (from one face's right edge to the next one's left).
    for o, q in zip(ways, ways[1:] + ways[:1]):
        # (Whichever of its two neighbours is on the reader's right.)
        lo = [line(o, z0)[-1], line(q, z0)[0]]
        hi = [line(o, z1)[-1], line(q, z1)[0]]
        if math.dist(lo[0], lo[1]) > 10:
            raise SystemExit("flare: its faces go round the other way")
        panel(lo, hi, "cornerMain", (o[0] + q[0], o[1] + q[1]), lip=0.12, thick=1.0)
    # Open on top: a truss round it, two across; dark over the inside screens.
    zt = z1 - 0.4
    c = [(CX + x * 15.5, CY + y * 15.5) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
    for a, b in zip(c, c[1:] + c[:1]):
        for z in (zt - 2.6, zt):
            rod((*a, z), (*b, z), 0.16, "steel", 4)
        for i in range(6):
            p = lambda t: (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t)
            rod((*p(i / 6), zt if i % 2 else zt - 2.6), (*p((i + 1) / 6), zt - 2.6 if i % 2 else zt), 0.1, "steel", 4)
    for s in (-5.0, 5.0):
        rod((CX - 15.5, CY + s, zt), (CX + 15.5, CY + s, zt), 0.16, "steel", 4)
        rod((CX + s, CY - 15.5, zt), (CX + s, CY + 15.5, zt), 0.16, "steel", 4)
    zi = z0 + FLARE["in"][2] + 1.0
    face([(CX + x * 14.6, CY + y * 14.6, zi) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "grille", (0, 0, -1))
    face([(CX + x * 14.6, CY + y * 14.6, zi + 0.3) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "deck", (0, 0, 1))
    for x, y in ((-5, -15), (5, -15), (-5, 15), (5, 15), (-15, -5), (-15, 5), (15, -5), (15, 5)):
        rod((CX + x, CY + y, zt), (CX + x, CY + y, CZ + 10), 0.08, "cable", 4)
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 27.0, CY + sy * 25.0, 86.0, boxes=9, up=CZ + 8)
    # The four over the stands.
    mx, my, hw, c0, c1, turn = FLARE["corner"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * mx, CY + sy * my
            nx, ny = -sx * math.cos(math.radians(turn)), -sy * math.sin(math.radians(turn))
            # (The reader's left end first: looking along -n.)
            at = lambda k: (x + ny * hw * k, y - nx * hw * k)
            panel([(*at(-1), c0), (*at(1), c0)], [(*at(-1), c1), (*at(1), c1)], "wrap", (nx, ny), lip=0.12, thick=1.0)
            for k in (-0.8, 0.8):
                p = at(k)
                rod((p[0] - nx * 0.5, p[1] - ny * 0.5, c1), (p[0] - nx * 0.5, p[1] - ny * 0.5, CZ + 12), 0.1, "cable", 4)
    return None, z0


# The United Center's own (STYLE=loop), of 2019: a ring of screen right
# round, wider along the court than across, a smaller one under it, open in its
# middle with a screen round its inside; between them a drum of screen, and in
# front of the drum on each of its four ways a big flat one leaning out as it
# goes up; lamps under the upper ring's edge. Every size of it fitted at once to
# three game photos whose cameras are solved from the court's lines,
# 2026-12-22. And the building's name at each end of the stands, along the line
# of the top level's board.
#   (Rings: half as long, half as wide, how square, z from, to.)
LOOP = {
    "top": (35.4, 26.5, 3.1, 69.0, 76.0),
    "low": (29.0, 21.1, 2.8, 40.2, 48.6),
    "drum": ((25.4, 18.6), (27.2, 21.2), 3.0, 48.6, 69.8),
    # (Each way's screen: half its width, how far out its foot and top are.)
    "screens": {"Long": (15.3, 19.8, 22.4), "End": (15.7, 26.0, 28.1)},
    "z": (50.8, 68.4),
    "roof": 141.0,
}
# (The names: round the middle of each end's curves - see arenas.py CHICAGO -
# how far out from it, from and to: feet across the court; z.)
LOOP_NAME = {"half": (77.0, 19.0), "r": 135.6, "y": (-17.0, 30.0), "z": (90.95, 93.65)}


def square_oval(a, b, n, m=48):
    """An outline between an oval (n 2) and a box, its first corner half a
    side to the left of the middle of the side facing the main camera."""
    out = []
    for i in range(m):
        t = math.pi / 2 - 2 * math.pi * (i - 0.5) / m
        c, k = math.cos(t), math.sin(t)
        out.append((CX + a * math.copysign(abs(c) ** (2 / n), c), CY + b * math.copysign(abs(k) ** (2 / n), k)))
    return out


def build_loop():
    m = 48
    a, b, n, z0, z1 = LOOP["top"]
    top = square_oval(a, b, n, m)
    screens_of(top, ["lower"] * m, z1 - z0 - 0.16, "lower", 4, 0)
    level(top, top, z0, z1, ["lower"] * m, top="deck", bottom="grille", lip=0.08, repeat=4, offset=-5)
    a, b, n, z0, z1 = LOOP["low"]
    low = square_oval(a, b, n, m)
    # (A score on each of the four ways, its team's colors round the corners
    # between.)
    way = [facing_way(low, i, 10.5) for i in range(m)]
    skins = ["cornerBar" if w is None else "bar" + w for w in way]
    k = next(i for i in range(m) if skins[i] != skins[i - 1])
    turn = lambda q: q[k:] + q[:k]
    screens_of(turn(low), turn(skins), z1 - z0 - 0.16, "bar")
    level(turn(low), turn(low), z0, z1, turn(skins), top="deck", lip=0.08, cap_bottom=False)
    # Its middle, open from under: a dark edge, the screen round the inside,
    # dark over it.
    inn = [(CX + (x - CX) * 0.84, CY + (y - CY) * 0.8) for x, y in low]
    lens = [math.dist(inn[i], inn[(i + 1) % m]) for i in range(m)]
    for i in range(m):
        j = (i + 1) % m
        o = outward(low[i], low[j])
        face([(*low[i], z0), (*low[j], z0), (*inn[j], z0), (*inn[i], z0)], "housing", (0, 0, -1))
        face([(*inn[i], z0), (*inn[j], z0), (*inn[j], z0 + 0.5), (*inn[i], z0 + 0.5)], "bezel", (-o[0], -o[1], 0))
    for g in range(4):
        # (Read from inside it: the other way round.)
        run = [(g * (m // 4) + t - 5) % m for t in range(m // 4)][::-1]
        total, at = sum(lens[i] for i in run), 0.0
        for i in run:
            j = (i + 1) % m
            o = outward(low[i], low[j])
            u0, u1 = at / total, (at + lens[i]) / total
            at += lens[i]
            SIDES.append((face([(*inn[j], z0 + 0.5), (*inn[i], z0 + 0.5), (*inn[i], z1 - 1.4), (*inn[j], z1 - 1.4)], "screen", (-o[0], -o[1], 0), uvs=[(u0, 1), (u1, 1), (u1, 0), (u0, 0)]), "lower"))
    face([(*q, z1 - 1.4) for q in inn], "grille", (0, 0, -1))
    # The drum.
    (a0, b0), (a1, b1), n, z0, z1 = LOOP["drum"]
    lo, hi = square_oval(a0, b0, n, m), square_oval(a1, b1, n, m)
    skins = ["cornerMain" if facing_way(lo, i, 13.0) is None else None for i in range(m)]
    k = next(i for i in range(m) if skins[i] != skins[i - 1])
    screens_of(turn(lo), turn(skins), z1 - z0 - 0.1, "main", px=10)
    level(turn(lo), turn(hi), z0, z1, turn(skins), lip=0.05, cap_top=False, cap_bottom=False, other="bezel")
    # The big screens, each a slab leaning out, on arms to the drum.
    z0, z1 = LOOP["z"]
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        reg = "Long" if oy else "End"
        w, d0, d1 = LOOP["screens"][reg]
        rx, ry = oy, -ox
        P = lambda u, d, z: (CX + ox * d + rx * u, CY + oy * d + ry * u, z)
        lean = (d1 - d0) / (z1 - z0)
        out = (ox, oy, -lean)
        pts = [P(-w, d0, z0), P(w, d0, z0), P(w, d1, z1), P(-w, d1, z1)]
        back = [P(-w, d0 - 0.8, z0), P(w, d0 - 0.8, z0), P(w, d1 - 0.8, z1), P(-w, d1 - 0.8, z1)]
        ins = lambda u, t: P(u * (w - 0.15), d0 + (d1 - d0) * t + 0.03, z0 + (z1 - z0) * t + 0.01)
        region("main" + reg, 2 * w - 0.3, math.hypot(z1 - z0, d1 - d0) - 0.3, "main")
        SIDES.append((face([ins(-1, 0.01), ins(1, 0.01), ins(1, 0.99), ins(-1, 0.99)], "screen", out, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "main" + reg))
        face(pts, "bezel", out)
        face(back, "housing", (-ox, -oy, lean))
        for i, o in ((0, (0, 0, -1)), (1, (rx, ry, 0)), (2, (0, 0, 1)), (3, (-rx, -ry, 0))):
            j = (i + 1) % 4
            face([pts[i], pts[j], back[j], back[i]], "housing", o)
        # The lamps over it, under the ring's edge.
        a, b, _, zt, _ = LOOP["top"]
        for u in (-0.75, 0.0, 0.75):
            x, y, _ = P(u * w, (b if oy else a) - 2.2, 0)
            box((x - 0.7, y - 0.7, zt - 0.6), (x + 0.7, y + 0.7, zt), "plate")
    # What it hangs from: a truss on it, its cables up to the roof's.
    a, b, n, _, zt = LOOP["top"]
    truss(square_oval(a * 0.72, b * 0.72, n, 16), zt + 0.02)
    for sx in (-1, 1):
        for sy in (-1, 0, 1):
            x, y = CX + sx * a * 0.5, CY + sy * b * 0.5
            box((x - 0.9, y - 0.7, zt + 2.2), (x + 0.9, y + 0.7, zt + 3.8), "cabinet")
            for o in (-0.4, 0.4):
                rod((x + o, y, zt + 3.8), (x + o * 2, y, LOOP["roof"]), 0.07, "cable", 4)
    # The building's name, at each end.
    e = LOOP_NAME
    (hx, hy), r, (y0, y1), (za, zb) = e["half"], e["r"], e["y"], e["z"]
    k = 14
    ys = [y0 + (y1 - y0) * i / k for i in range(k + 1)]
    off = lambda y: math.sqrt(max(0.0, r * r - max(0.0, abs(y - CY) - hy) ** 2))
    for s in (-1, 1):
        pts = [(CX + s * (hx + off(y)), y) for y in ys]
        if s < 0:
            pts = pts[::-1]
        ln = [math.dist(p, q) for p, q in zip(pts, pts[1:])]
        region("name", sum(ln), zb - za, "name")
        at = 0.0
        for (p, q), l in zip(zip(pts, pts[1:]), ln):
            u0, u1 = at / sum(ln), (at + l) / sum(ln)
            at += l
            SIDES.append((face([(*p, za), (*q, za), (*q, zb), (*p, zb)], "screen", (-s, 0, 0), uvs=[(u0, 1), (u1, 1), (u1, 0), (u0, 0)]), "name"))
    return low, LOOP["low"][3]


def facing_way(foot, i, half):
    """Which way a round outline's side faces, so far either way of the
    middle of it: along the court's sides, its ends, or (None) between."""
    a, b = foot[i], foot[(i + 1) % len(foot)]
    nx, ny = outward(a, b)
    if abs(ny) > abs(nx):
        return "Long" if max(abs(a[0] - CX), abs(b[0] - CX)) < half else None
    return "End" if max(abs(a[1] - CY), abs(b[1] - CY)) < half else None


# American Airlines Center's own (STYLE=skirt): four big screens, a little
# bowed, nearly touching at the corners (26.25 x 44.29 ft along the court,
# 26.25 x 31.17 across it), the building's name standing on each; set in under
# them a strip of screens right round, leaning in toward its foot; behind that
# a ring of screens facing in, tipped down to the floor. A long one (72.44 x
# 21.5 ft) on the wall over each end, a sign on it too. The sizes: the maker's
# figures; where it hangs, the strip, the speakers round it: from three photos
# whose cameras are solved from the court's lines, 2026-12-22.
SKIRT = {
    "z": (44.4, 70.65),
    # (Half as wide, how far out its ends are, how much more its middle.)
    "long": (22.14, 16.0, 2.0),
    "end": (15.58, 22.3, 1.4),
    # The strip: how far its corners are out along the court and across it, z
    # - at its foot, at its top.
    "strip": ((20.9, 15.6, 39.3), (21.3, 16.0, 44.1)),
    # The ones inside: the same, their feet, their tops.
    "in": ((19.0, 13.0, 37.9), (15.0, 9.0, 46.8)),
    # (Half as wide, its top and foot, how far from the middle, how far it
    # leans.)
    "wall": (36.22, 92.7, 114.2, 184.0, 1.6),
    # The speakers: how far out, along the court and across it, their top.
    "arrays": ((40.6, 23.4, 88.8), (0.0, 40.2, 86.0)),
    "hang": 138.0,
}


def build_skirt():
    z0, z1 = SKIRT["z"]
    N, up = 6, SKIRT["hang"]
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    line = lambda o, w, d, bow, z: [(CX + o[0] * (d + bow * (1 - t * t)) + o[1] * w * t, CY + o[1] * (d + bow * (1 - t * t)) - o[0] * w * t, z) for t in (-1 + 2 * i / N for i in range(N + 1))]
    for o in ways:
        w, d, bow = SKIRT["end" if o[0] else "long"]
        panel(line(o, w, d, bow, z0), line(o, w, d, bow, z1), "mainEnd" if o[0] else "mainLong", o, lip=0.2, thick=1.6)
        name_sign(14.8, 2.7, z1 + 0.25, d + bow - 0.4, o, foot=z1 - 0.2)
    region("name", 29.6, 2.7, "name")
    # The strip, one ring; what's between it and the ones inside.
    ring = lambda a, b, z: [p[:2] for o in ways for p in line(o, *((b, a, 1.5) if o[0] else (a, b, 2.1)), z)[:-1]]
    (ax, ay, za), (bx, by, zb) = SKIRT["strip"]
    lo, hi = ring(ax, ay, za), ring(bx, by, zb)
    n = len(lo)
    screens_of(lo, ["lower"] * n, math.hypot(zb - za, by - ay) - 0.4, "lower", 2, -N // 2)
    level(lo, hi, za, zb, ["lower"] * n, lip=0.2, repeat=2, offset=-N // 2, cap_top=False, cap_bottom=False)
    (cx, cy, zc), (dx, dy, zd) = SKIRT["in"]
    foot, top = ring(cx, cy, zc), ring(dx, dy, zd)
    out = ring(22.1, 16.2, z0)
    for i in range(n):
        j = (i + 1) % n
        o = ((lo[i][0] + lo[j][0]) / 2 - CX, (lo[i][1] + lo[j][1]) / 2 - CY, 0)
        # (Its lit edge.)
        face([(*lo[i], za - 0.22), (*lo[j], za - 0.22), (*lo[j], za), (*lo[i], za)], "plate", o)
        face([(*lo[i], za - 0.22), (*lo[j], za - 0.22), (*foot[j], zc), (*foot[i], zc)], "housing", (0, 0, -1))
        face([(*hi[i], zb), (*hi[j], zb), (*out[j], z0), (*out[i], z0)], "housing", (0, 0, -1))
    face([(*p, zd - 0.1) for p in top], "grille", (0, 0, -1))
    for o in ways:
        # (From the middle its left end is the far one's right.)
        q = lambda a, b, z: line(o, *((b, a, 1.5) if o[0] else (a, b, 2.1)), z)[::-1]
        panel(q(cx, cy, zc), q(dx, dy, zd), "wrap", (-o[0], -o[1]), lip=0.25, thick=0.4)
    # The show lights under it.
    for sx in (-1, 1):
        for x, y in ((9.0, 16.4), (19.0, 15.2), (20.6, 5.0)):
            for sy in (-1, 1):
                a, b = CX + sx * x, CY + sy * y
                rod((a, b, za - 0.2), (a, b, za - 1.4), 0.1, "cabinet", 4)
                box((a - 0.45, b - 0.45, za - 3.2), (a + 0.45, b + 0.45, za - 1.4), "cabinet")
    # On top: its deck, the truss it hangs from.
    top = ring(20.6, 14.4, z1)
    face([(*p, z1 - 1.2) for p in top], "deck", (0, 0, 1))
    truss(box_foot(38, 26), z1 - 0.4, 2.8, "trim")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 13.0, CY + sy * 9.0
            box((x - 0.8, y - 0.7, z1 - 1.2), (x + 0.8, y + 0.7, z1 + 1.4), "cabinet")
            rod((x, y, z1 + 1.4), (x, y, up), 0.1, "cable", 4)
    # The speakers round it: at each corner a long one curling in at its foot,
    # a short one behind; one more off the middle of either side.
    (x, y, t), (_, ym, tm) = SKIRT["arrays"]
    big = {"boxes": 9, "w": 4.6, "h": 1.85, "d": 2.8, "up": up}
    for sy in (-1, 1):
        for sx in (-1, 1):
            speaker(CX + sx * x, CY + sy * y, t, curl=(-1.0, -1.4), **big)
            speaker(CX + sx * (x - 4.2), CY + sy * (y - 1.4), t - 1.6, boxes=4, w=3.6, h=1.8, d=2.6, up=up, curl=(0.0, 0.0))
        speaker(CX, CY + sy * ym, tm, curl=(-0.5, -1.2), **big)
    # The two on the ends' walls.
    hw, a, b, d, lean = SKIRT["wall"]
    for s in (-1, 1):
        at = lambda d, z: [(CX + s * d, CY + s * hw * t, z) for t in (-1, 1)]
        panel(at(d, a), at(d - lean, b), "wrap", (-s, 0), lip=0.3, thick=1.2)
        name_sign(18.0, 3.3, b + 0.5, lean - d, (-s, 0), foot=b)
        for t in (-0.8, -0.3, 0.3, 0.8):
            y = CY + hw * t
            rod((CX + s * (d - 0.8), y, b), (CX + s * (d - 0.8), y, up), 0.1, "cable", 4)
    return None, z0


# Mortgage Matchup Center's own (STYLE=quad), of 2020: four big screens
# edge to edge, each bowed out a little, their feet a strip of score; under
# them a pale lit panel, the building's name on it. Far out, over the stands: a
# long screen along each side, a smaller one at each end of it, the name's sign
# hung under it; over each end five in a row, the middle one biggest, a line of
# light round them. All of it solved from three photos (a fan's from each near
# corner and one from a suite), 2026-12-23.
QUAD = {
    "z": (36.4, 42.7, 62.4),
    # (Half as wide, how far out its ends are, how much more its middle.)
    "long": (16.3, 15.1, 2.0),
    "end": (15.1, 16.3, 1.8),
    # Along a side: how far from the middle, its foot and top, half as wide;
    # the ones at its ends, as wide; the sign: half as wide, its foot, as tall.
    "side": (124.0, 86.2, 99.8, 38.0, 17.0, (34.0, 80.6, 5.0)),
    # Over an end: how far from the middle, then each: its middle along it,
    # half as wide, its foot and top.
    "over": (127.5, ((0.0, 14.4, 84.4, 99.6), (26.6, 11.6, 86.2, 98.2), (47.4, 8.6, 85.6, 98.6))),
    # The speakers: how far out along the court and across it, their top.
    "arrays": ((24.0, 27.0, 84.0), (31.0, 20.0, 84.0)),
    "hang": 112.0,
}


def build_quad():
    z0, zs, z1 = QUAD["z"]
    N, up = 8, QUAD["hang"]
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    line = lambda o, z, back=0.0: [
        (CX + o[0] * (d + bow * (1 - t * t) - back) + o[1] * (w - back) * t, CY + o[1] * (d + bow * (1 - t * t) - back) - o[0] * (w - back) * t, z)
        for w, d, bow in (QUAD["end" if o[0] else "long"],)
        for t in (-1 + 2 * i / N for i in range(N + 1))
    ]
    for o in ways:
        k = "End" if o[0] else "Long"
        panel(line(o, zs), line(o, z1), "main" + k, o, lip=0.05, thick=1.4)
        panel(line(o, z0), line(o, zs), "bar" + k, o, lip=0.05, thick=1.4)
    ring = lambda back, z: [p for o in ways for p in line(o, z, back)[:-1]]
    # Underneath: a dark edge in and up, the lit panel, the lights and small
    # speakers off its edge.
    a, b, c = ring(0.0, z0), ring(1.6, z0 - 0.9), ring(1.9, z0 - 0.6)
    n = len(a)
    for i in range(n):
        j = (i + 1) % n
        o = ((a[i][0] + a[j][0]) / 2 - CX, (a[i][1] + a[j][1]) / 2 - CY, -20)
        face([a[i], a[j], b[j], b[i]], "housing", o)
        face([b[i], b[j], c[j], c[i]], "bezel", (0, 0, -1))
    xs, ys = [p[0] for p in c], [p[1] for p in c]
    x0, x1, y0, y1 = min(xs), max(xs), min(ys), max(ys)
    region("under", x1 - x0, y1 - y0, "belly")
    SIDES.append((face(c, "screen", (0, 0, -1), uvs=[((x1 - p[0]) / (x1 - x0), (p[1] - y0) / (y1 - y0)) for p in c]), "under"))
    for o in ways:
        for t in (-0.62, 0.0, 0.62):
            w, d, bow = QUAD["end" if o[0] else "long"]
            x, y = CX + o[0] * (d + bow * (1 - t * t) - 1.0) + o[1] * w * t, CY + o[1] * (d + bow * (1 - t * t) - 1.0) - o[0] * w * t
            if t:
                speaker(x, y, z0 - 1.0, boxes=3, w=2.2, h=0.75, d=1.3, up=z0 - 0.4, curl=(10.0, 6.0))
            else:
                oriented_box((x, y, z0 - 1.2), (o[0] * 0.8, o[1] * 0.8, -0.6), (-o[1], o[0], 0), (o[0] * 0.6, o[1] * 0.6, 0.8), 0.12, 1.0, 0.45, ("steel", "trim"))
    # On top: its deck, the frame it hangs from.
    top = ring(1.4, z1 - 1.0)
    face(top, "deck", (0, 0, 1))
    truss(box_foot(24, 22), z1 - 0.4, 2.8, "trim")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 10.0, CY + sy * 9.0
            box((x - 0.8, y - 0.7, z1 - 1.0), (x + 0.8, y + 0.7, z1 + 1.8), "cabinet")
            rod((x, y, z1 + 1.8), (x, y, up), 0.1, "cable", 4)
            # The speakers round it, two long ones at each corner.
            for ax, ay, t in QUAD["arrays"]:
                speaker(CX + sx * ax, CY + sy * ay, t, boxes=11, w=4.2, h=1.35, d=2.4, up=up, curl=(0.0, -0.9))
    # Along the sides, over the stands.
    d, za, zb, hw, ew, (nw, nz, nh) = QUAD["side"]
    for s in (-1, 1):
        o = (0, -s)
        at = lambda u, z: (CX - s * u, CY + s * d, z)
        panel([at(-hw, za), at(hw, za)], [at(-hw, zb), at(hw, zb)], "wrap", o, lip=0.2, thick=1.2)
        for e in (-1, 1):
            u0, u1 = sorted((e * (hw + 0.5), e * (hw + 0.5 + ew)))
            panel([at(u0, za), at(u1, za)], [at(u0, zb), at(u1, zb)], "cornerMain", o, lip=0.2, thick=1.2)
        name_sign(nw, nh, nz, 0.4 - d, o, foot=za + 0.2)
        for u in (-hw - ew * 0.6, -hw * 0.7, -hw * 0.25, hw * 0.25, hw * 0.7, hw + ew * 0.6):
            x, y, _ = at(u, 0)
            rod((x, y + s * 0.8, zb), (x, y + s * 0.8, up), 0.1, "cable", 4)
    # Over the ends.
    d, row = QUAD["over"]
    for s in (-1, 1):
        o = (-s, 0)
        for m, w, za, zb in row:
            for c in {m, -m}:
                f = d - (0.6 if not m else 0.0)
                at = lambda t, z: (CX + s * f, CY + c + s * w * t, z)
                panel([at(-1, za), at(1, za)], [at(-1, zb), at(1, zb)], "cornerMain" if m > 40 else "mainEnd" if not m else "topSide", o, lip=0.2, thick=1.2)
                # (The line of light over it and under it.)
                for z in (za - 0.45, zb + 0.1):
                    pts = [at(-1, z), at(1, z), at(1, z + 0.35), at(-1, z + 0.35)]
                    region("cornerBar", 6.0, 0.6, "bar")
                    SIDES.append((face(pts, "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "cornerBar"))
                x, y, _ = at(0.0, 0)
                rod((x + s * 0.7, y, zb), (x + s * 0.7, y, up), 0.1, "cable", 4)
    region("name", 2 * nw, nh, "name")
    return None, z0


# Frost Bank Center's own (STYLE=tilt): four big screens (20 x 30 ft, the
# maker's figure) leaning out as they go up, a narrow one down each cut corner
# between them, wider at its top; a band of screens right round over them, its
# corners round; the building's name on a dark sign hung under each side, and in
# behind those four more screens facing in, tipped down to the floor. A long
# one more out over the seats at each corner of the bowl. Where it all hangs:
# from four photos whose cameras are solved from the court's lines, 2026-12-23.
TILT = {
    # (Half as wide, how far out, z: the big screens' feet, their tops.)
    "main": ((14.7, 17.0, 40.0), (14.7, 19.4, 59.8)),
    "bar": (20.3, 5.0, 61.0, 68.2),  # (how far out, its corners' radius, z)
    "name": ((8.1, 14.9, 34.8), (8.1, 15.2, 38.6)),
    "in": ((8.0, 14.2, 34.6), (8.0, 10.6, 43.4)),
    # (The ones over the corners: how far out from the middle each way its
    # middle is, half as wide, z.)
    "corners": (112.7, 83.4, 15.3, 81.6, 91.2),
    "arrays": ((41.0, 45.0, 76.0), (28.0, 0.0, 76.0)),
    "hang": 126.0,
}


def build_tilt():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    up = TILT["hang"]
    # (A line across a side, left to right from in front of it.)
    line = lambda o, q: [(CX + o[0] * q[1] + o[1] * q[0] * t, CY + o[1] * q[1] - o[0] * q[0] * t, q[2]) for t in (-1, 1)]
    lo, hi = TILT["main"]
    z0, z1 = lo[2], hi[2]
    rings = [[p[:2] for o in ways for p in line(o, q)] for q in (lo, hi)]
    for i, o in enumerate(ways):
        panel(line(o, lo), line(o, hi), "mainEnd" if o[0] else "mainLong", o, lip=0.3, thick=1.4)
        # (The narrow one on to the next side.)
        a, b = 2 * i + 1, (2 * i + 2) % 8
        c = (o[0] + ways[(i + 1) % 4][0], o[1] + ways[(i + 1) % 4][1])
        panel([(*rings[0][a], z0), (*rings[0][b], z0)], [(*rings[1][a], z1), (*rings[1][b], z1)], "cornerMain", c, lip=0.3, thick=1.0)
    # The band over them, the dark strip between.
    out, rad, b0, b1 = TILT["bar"]
    foot = round_foot(2 * out, 2 * out, rad, 5)
    neck = inset(rings[1], 0.8)
    for k in range(8):
        a, b = neck[k], neck[(k + 1) % 8]
        face([(*a, z1), (*b, z1), (*b, b0), (*a, b0)], "bezel", (a[0] + b[0] - 2 * CX, a[1] + b[1] - 2 * CY, 0))
    bs = skins_for(foot, "barLong", "barEnd", "cornerBar")
    screens_of(foot, bs, b1 - b0 - 2 * LIP, "bar")
    level(foot, foot, b0, b1, bs, top="deck")
    deck(inset(foot, 5.0), b1)
    truss(inset(foot, 2.0), b1 + 0.02)
    # Under it: a dark ceiling, the signs, the screens facing in, the posts and
    # the show lights between them.
    face([(*p, z0 + 3.6) for p in inset(rings[0], 0.4)], "grille", (0, 0, -1))
    n0, n1 = TILT["name"]
    i0, i1 = TILT["in"]
    for o in ways:
        panel(line(o, n0), line(o, n1), "name", o, lip=0.15, thick=0.7)
        back = lambda q: line(o, q)[::-1]
        panel(back(i0), back(i1), "wrap", (-o[0], -o[1]), lip=0.2, thick=0.5)
        for t in (-0.8, 0.8):
            a = line(o, (n1[0] * abs(t), n1[1] - 0.4, 0))[0 if t < 0 else 1]
            rod((a[0], a[1], n1[2]), (a[0], a[1], z0 + 3.6), 0.12, "steel", 4)
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x, y in ((15.2, 11.0), (11.0, 15.2)):
                a, b = CX + sx * x, CY + sy * y
                rod((a, b, z0 + 3.6), (a, b, z0 - 1.6), 0.1, "cabinet", 4)
                box((a - 0.7, b - 0.7, z0 - 4.0), (a + 0.7, b + 0.7, z0 - 1.6), "cabinet")
    # The speakers round it: one off each end, one toward each corner.
    big = {"boxes": 9, "w": 4.0, "h": 1.4, "d": 2.4, "up": up, "curl": (0.4, 0.9)}
    (x, y, t), (xe, ye, te) = TILT["arrays"]
    for s in (-1, 1):
        speaker(CX + s * xe, CY + ye, te, **big)
        for sy in (-1, 1):
            speaker(CX + s * x, CY + sy * y, t, **big)
    # The ones over the bowl's corners.
    x, y, hw, a, b = TILT["corners"]
    k = math.sqrt(0.5)
    for sx in (-1, 1):
        for sy in (-1, 1):
            o = (-sx * k, -sy * k)
            at = lambda z: [(CX + sx * x + o[1] * hw * t, CY + sy * y - o[0] * hw * t, z) for t in (-1, 1)]
            panel(at(a), at(b), "barRound", o, lip=0.25, thick=0.8)
            for t in (-0.7, 0.7):
                p = (CX + sx * x + o[1] * hw * t - o[0] * 0.4, CY + sy * y - o[0] * hw * t - o[1] * 0.4)
                rod((*p, b), (*p, up), 0.08, "cable", 4)
    return None, z0


# Gainbridge Fieldhouse's own (STYLE=vault), of 2020: long and low, four big
# screens (two of them 53 ft across) leaning out as they go up, black down its
# corners between them; a band of screens right round over them and one under
# them with the score; its underside black, sloping in to a well with four more
# facing in, tipped down to the floor seats. Open on top. No name on it: the
# building's is on two of the boards along its lower ring. And six more, three
# over each end, hung between the roof's trusses (11 x 22 ft, the maker's
# figure). How big each part is and where it hangs: off two photos solved from
# the court's lines, 2026-12-23.
VAULT = {
    # (Half how long, half how deep, z: the top band's foot, its top; the big
    # screens' feet, their tops; the lower band's.)
    "top": ((27.4, 16.1, 65.8), (27.4, 16.1, 70.9)),
    "main": ((26.5, 11.9, 45.8), (26.8, 15.2, 65.7)),
    "bar": ((26.4, 12.0, 40.2), (26.4, 12.0, 45.3)),
    "well": (22.0, 8.6, 38.2),
    "in": (5.8, 1.6),  # (the ones inside: how high, how far each leans in)
    # (The ones over the ends: how far out, their middles, half how wide, z.)
    "ends": (163.0, (-45.3, 0.0, 45.3), 11.0, 94.3, 105.3),
    # (The name's two, on the lower ring: along the side from its middle, how
    # far out, half how wide, z.)
    "signs": ((13.5, -1), (-11.8, 1), 89.35, 5.3, 26.0, 28.05),
    "hang": 126.0,
}


def build_vault():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    up = VAULT["hang"]

    def line(o, q, t0=-1, t1=1, off=0.0):
        # Across a side at q, left to right from in front of it.
        w, d = (q[0], q[1]) if o[1] else (q[1], q[0])
        return [(CX + o[0] * (d + off) + o[1] * w * t, CY + o[1] * (d + off) - o[0] * w * t, q[2]) for t in (t0, t1)]

    def screen(o, lo, hi, reg, e, lip):
        # One side, flat, black round it. Its picture is drawn in as it narrows
        # toward its foot, so none of it is cut off - in pieces, or it would
        # bend along the one it is drawn in two halves on.
        wl, wh = (lo[0], hi[0]) if o[1] else (lo[1], hi[1])
        wide = (wl + wh) / 2 - e
        slope = math.hypot(hi[2] - lo[2], (hi[1] - lo[1]) if o[1] else (hi[0] - lo[0]))
        t = lip / slope
        mix = lambda f: tuple(a + (b - a) * f for a, b in zip(lo, hi))
        a, b = mix(t), mix(1 - t)
        wa, wb = (a[0], b[0]) if o[1] else (a[1], b[1])
        A, B = line(o, a, -1 + e / wa, 1 - e / wa), line(o, b, -1 + e / wb, 1 - e / wb)
        region(reg, 2 * wide, slope - 2 * lip, "main" if reg.startswith("main") else "bar")
        out = (*o, 0)
        nu, nv = (8, 4) if abs(wh - wl) > 1 else (1, 1)
        at = lambda u, v: tuple((p + (q - p) * u) * (1 - v) + (r_ + (s_ - r_) * u) * v for p, q, r_, s_ in zip(A[0], A[1], B[0], B[1]))
        for i in range(nu):
            for j in range(nv):
                cs = [(i / nu, j / nv), ((i + 1) / nu, j / nv), ((i + 1) / nu, (j + 1) / nv), (i / nu, (j + 1) / nv)]
                SIDES.append((face([at(*c) for c in cs], "screen", out, uvs=[(u, 1 - v) for u, v in cs]), reg))
        L, H = line(o, lo), line(o, hi)
        for q in ([L[0], L[1], A[1], A[0]], [B[0], B[1], H[1], H[0]], [L[0], A[0], B[0], H[0]], [A[1], L[1], H[1], B[1]]):
            face(q, "bezel", out)

    (t0, t1), (m0, m1), (b0, b1) = VAULT["top"], VAULT["main"], VAULT["bar"]
    foot = lambda q: box_foot(2 * q[0], 2 * q[1])
    for o in ways:
        end = "End" if o[0] else "Long"
        screen(o, m0, m1, "main" + end, 0.7, 0.15)
        screen(o, b0, b1, "bar" + end, 0.15, 0.12)
        # (The dark between them.)
        for p, q in ((b1, m0), (m1, t0)):
            P, Q = line(o, p), line(o, q)
            face([P[0], P[1], Q[1], Q[0]], "bezel", (*o, 0.6 if p is b1 else -0.6))
    # The top band, one picture along each long side and round onto its end.
    f = foot(t0)
    level(f, foot(t1), t0[2], t1[2], ["lower"] * 4, lip=0.12, cap_top=False, cap_bottom=False, repeat=2)
    region("lower", 2 * (t0[0] + t0[1]) - 4 * RECESS, t1[2] - t0[2] - 0.24, "lower")
    for o in ways:
        # (Its back, seen over its far side's edge.)
        P, Q = line(o, t0, off=-1.0), line(o, t1, off=-1.0)
        face([P[0], P[1], Q[1], Q[0]], "deck", (-o[0], -o[1], 0))
        Q2 = line(o, t1)
        face([Q[0], Q[1], Q2[1], Q2[0]], "deck", (0, 0, 1))
    # Its underside: sloping in to the well, the screens round that.
    wx, wy, wz = VAULT["well"]
    h, lean = VAULT["in"]
    for o in ways:
        P, Q = line(o, (wx, wy, wz)), line(o, b0)
        face([P[0], P[1], Q[1], Q[0]], "housing", (o[0] * 0.3, o[1] * 0.3, -1))
        i0, i1 = (wx - 0.1, wy - 0.1, wz + 0.3), (wx - 0.1 - lean, wy - 0.1 - lean, wz + 0.3 + h)
        back = (-o[0], -o[1])
        parts = ((-1, -0.47, "sideWrap"), (-0.47, 0.47, "barRound"), (0.47, 1, "sideWrap")) if o[1] else ((-1, 1, "sideWrap"),)
        w = wx if o[1] else wy
        for a, b, reg in parts:
            k = (w - lean - 0.3) / w
            lo = [(CX + o[0] * (i0[0] if o[0] else 0) + o[1] * w * k * t, CY + o[1] * (i0[1] if o[1] else 0) - o[0] * w * k * t, i0[2]) for t in (b, a)]
            hi = [(CX + o[0] * (i1[0] if o[0] else 0) + o[1] * w * k * t, CY + o[1] * (i1[1] if o[1] else 0) - o[0] * w * k * t, i1[2]) for t in (b, a)]
            panel(lo, hi, reg, back, lip=0.12, thick=0.4)
    region("name", 2 * VAULT["signs"][3], VAULT["signs"][5] - VAULT["signs"][4], "name")
    # (Dark over them, and what holds it all: open on top, a truss round it and
    # across.)
    zc = wz + h + 0.8
    face([(*p, zc) for p in box_foot(2 * m0[0] - 1, 2 * m0[1] - 1)], "grille", (0, 0, -1))
    for o in ways:
        P, Q = line(o, (wx, wy, wz)), line(o, (wx, wy, zc))
        face([P[0], P[1], Q[1], Q[0]], "bezel", (-o[0], -o[1], 0))
    face([(*p, zc + 0.3) for p in box_foot(2 * m0[0] - 1, 2 * m0[1] - 1)], "deck", (0, 0, 1))
    zt = t1[2] - 0.8
    cx, cy = t0[0] - 1.6, t0[1] - 1.6
    ring = [(CX + sx * cx, CY + sy * cy) for sx, sy in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
    spans = [*zip(ring, ring[1:] + ring[:1]), *(((CX + x, CY - cy), (CX + x, CY + cy)) for x in (-13.0, 0.0, 13.0))]
    for a, b in spans:
        for z in (zt - 3.0, zt):
            rod((*a, z), (*b, z), 0.16, "steel", 4)
        n = max(2, 2 * round(math.dist(a, b) / 12))
        p = lambda t: (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t)
        for i in range(n):
            rod((*p(i / n), zt if i % 2 else zt - 3.0), (*p((i + 1) / n), zt - 3.0 if i % 2 else zt), 0.09, "steel", 4)
    for x in (-13.0, 0.0, 13.0):
        for y in (-7.0, 7.0):
            box((CX + x - 0.9, CY + y - 0.7, zt), (CX + x + 0.9, CY + y + 0.7, zt + 1.7), "cabinet")
            for d in (-0.35, 0.35):
                rod((CX + x + d, CY + y, zt + 1.7), (CX + x + 2 * d, CY + y, up), 0.07, "cable", 4)
    # Its speakers: two over each long side, one off each end.
    big = {"boxes": 9, "w": 4.2, "h": 1.4, "d": 2.4, "up": up, "curl": (0.6, 1.5)}
    for s in (-1, 1):
        speaker(CX + s * 30.5, CY, 88.0, **big)
        for sy in (-1, 1):
            speaker(CX + s * 11.0, CY + sy * 19.0, 88.0, face_to=(0, sy), **big)
    # The six over the ends (the middle one with the game on it).
    x, ys, hw, z0, z1 = VAULT["ends"]
    for s in (-1, 1):
        o = (-s, 0)
        for y in ys:
            at = lambda z: [(CX + s * x, CY + y - o[0] * hw * t, z) for t in (-1, 1)]
            panel(at(z0), at(z1), "topSide" if y else "wrap", o, lip=0.15, thick=1.0)
            for t in (-0.75, 0.75):
                rod((CX + s * (x + 0.5), CY + y + hw * t, z1), (CX + s * (x + 0.5), CY + y + hw * t, up - 8), 0.1, "cable", 4)
    # The building's name on the lower ring, one a side.
    *two, d, hw, z0, z1 = VAULT["signs"]
    for x, sy in two:
        o = (0, -sy)
        at = lambda z: [(CX + x + o[1] * hw * t, CY + sy * d, z) for t in (-1, 1)]
        A, B = at(z0), at(z1)
        # (The gray metal between the ring's boards, either side of it.)
        for t0, t1 in ((-1.28, -1), (1, 1.28)):
            face([(CX + x + o[1] * hw * t, CY + sy * d, z) for t, z in ((t0, z0 - 0.4), (t1, z0 - 0.4), (t1, z1 + 0.15), (t0, z1 + 0.15))], "plate", (*o, 0))
        SIDES.append((face([A[0], A[1], B[1], B[0]], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "name"))
    return None, b0[2]


# Scotiabank Arena's own (STYLE=belt), of 2015: four big screens (32.3 x 18.9
# ft, the maker's figures) leaning out as they go up, the home team's colors
# down the corners between them; a belt of screens round over them (44.1 a
# side), one round under them with the score (38.6 a side); the building's
# name under that on each side, and inside four more (14.2 x 7.9) that look
# down and in, their pale backs out. How far out and how high each is: off
# two game photos whose cameras are solved, 2026-12-23. And the name again on
# the dark wall on either side of the right end's suites.
BELT = {
    # (As DRUM's.)
    "main": ((19.1, 16.15), (21.1, 16.15), 52.6, 71.35),
    "bar": ((19.5, 18.5), (19.8, 18.8), 48.3, 52.25),
    "lower": ((22.2, 21.2), (22.4, 21.4), 71.7, 75.65),
    "bow": 1.2,
    "name": (13.5, 2.35, 45.75, 20.1),
    # (Half its width; its foot: how far out, z; its top.)
    "inner": (7.1, (18.2, 42.6), (12.6, 48.2)),
    "roof": 119.0,
    # (The wall: from and to, x and y, the near side's; the sign on it.)
    "wall": ((203.1, 98.5), (230.2, 150.8), (0.46, 0.83), (86.0, 88.35)),
}


# Barclays Center's own (STYLE=crown), the maker's first of 2012: four big
# screens leaning in at their feet, the corners between them dark and wider
# toward the top; over them four more for the score; a ring round the tops
# of those, the building's name on another standing on it; a smaller ring
# under it all round a picture that looks down, projectors hung round that.
# Off 200 registered seat views; how high it hangs for a game off a photo of
# one, solved from the court's lines, 2026-12-23.
CROWN = {
    # (Half as wide, how far out: at its foot, at its top; z.)
    "main": (14.0, 14.7, 17.55, 39.0, 54.5),
    "bar": (14.05, 17.55, 17.55, 55.6, 62.7),
    # (How round, z.)
    "ring": (19.7, 63.2, 66.4),
    "name": (19.8, 66.4, 69.0),
    "low": (12.8, 35.1, 38.6),
    # (The projectors: how far out, their foot; how many.)
    "lamps": (12.6, 32.4, 12),
    "hang": 122.0,
}


def build_crown():
    for k, a, b, corner in (("main", "mainLong", "mainEnd", None), ("bar", "barLong", "barEnd", None)):
        half, d0, d1, z0, z1 = CROWN[k]
        lo, hi = box_foot(2 * d0, 2 * d0, d0 - half), box_foot(2 * d1, 2 * d1, d1 - half)
        mid = [((p[0] + q[0]) / 2, (p[1] + q[1]) / 2) for p, q in zip(lo, hi)]
        skins = skins_for(lo, a, b, corner)
        screens_of(mid, skins, math.hypot(z1 - z0, d1 - d0) - 0.3, k)
        level(lo, hi, z0, z1, skins, lip=0.15)
    # (Dark between the two.)
    d = CROWN["bar"][1] - 0.9
    foot = box_foot(2 * d, 2 * d, 3.6)
    level(foot, foot, CROWN["main"][4], CROWN["bar"][3], [None] * 8, cap_top=False, cap_bottom=False, other="bezel")
    # The rings: four pictures round each, one to a side.
    m = 48
    for k, kind in (("low", "lower"), ("ring", "lower"), ("name", "name")):
        r, z0, z1 = CROWN[k]
        foot = oval_foot(2 * r, 2 * r, m)
        skins = [kind] * m
        if k != "low":
            screens_of(foot, skins, z1 - z0 - 0.16, kind, 4, -m // 8)
        level(foot, foot, z0, z1, skins, top="deck", bottom="grille", lip=0.08, repeat=4, offset=-m // 8, belly="belly" if k == "low" else None, cap_top=k != "ring", cap_bottom=k != "name")
    # What holds the lower one, and the upper two on the box under them.
    for r, z0, z1 in ((10.5, CROWN["low"][2], CROWN["main"][3]), (15.0, CROWN["bar"][4], CROWN["ring"][1])):
        foot = oval_foot(2 * r, 2 * r, 16)
        level(foot, foot, z0, z1, [None] * 16, cap_top=False, cap_bottom=False)
    # The projectors and the speakers, turn about, round the lower ring.
    r, z0, n = CROWN["lamps"]
    for i in range(n):
        a = 2 * math.pi * (i + 0.5) / n
        c, k = math.cos(a), math.sin(a)
        x, y = CX + c * (r - 0.4), CY + k * (r - 0.4)
        top = CROWN["low"][1]
        if i % 3 == 1:
            oriented_box((x, y, top - 0.95), (c, k, 0.35), (-k, c, 0), (-0.35 * c, -0.35 * k, 1), 0.6, 1.5, 0.75, ("grille", "cabinet"))
        else:
            rod((x, y, z0), (x, y, top - 0.5), 0.42, "cabinet", 8)
            box((x - 0.6, y - 0.6, top - 0.9), (x + 0.6, y + 0.6, top), "housing")
    # What it hangs from.
    zt = CROWN["name"][2]
    truss(oval_foot(24.0, 24.0, 8), zt + 0.02)
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.8, CY + sy * 7.8
            box((x - 0.9, y - 0.7, zt + 2.2), (x + 0.9, y + 0.7, zt + 3.8), "cabinet")
            for o in (-0.4, 0.4):
                rod((x + o, y, zt + 3.8), (x + o * 2, y, CROWN["hang"]), 0.07, "cable", 4)
    return None, CROWN["low"][1]


def build_belt():
    for k in ("main", "bar", "lower"):
        lo, hi, z0, z1 = BELT[k]
        lip = 0.2 if k == "main" else 0.12
        flo, fhi = bowed_foot(*lo, BELT["bow"], 6), bowed_foot(*hi, BELT["bow"], 6)
        n = len(flo) // 4
        corner = {"main": "cornerMain", "lower": "cornerBar"}.get(k)
        # (The same picture each way: its four sides are as wide.)
        side = {"main": "mainLong", "bar": "barLong"}.get(k, k)
        skins = [corner if i % n == n - 1 else side for i in range(len(flo))]
        mid = [((p[0] + q[0]) / 2, (p[1] + q[1]) / 2) for p, q in zip(flo, fhi)]
        screens_of(mid, skins, math.hypot(z1 - z0, hi[0] - lo[0]) - 2 * lip, k)
        level(flo, fhi, z0, z1, skins, top="deck", bottom="housing", lip=lip)
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    nw, nh, zn, off = BELT["name"]
    hw, (d0, z0), (d1, z1) = BELT["inner"]
    region("name", 2 * nw, nh, "name")
    for ox, oy in ways:
        name_sign(nw, nh, zn, off, (ox, oy), foot=BELT["bar"][2])
        L = lambda d, z: [(CX + ox * d + oy * u, CY + oy * d - ox * u, z) for u in (hw, -hw)]
        panel(L(d0, z0), L(d1, z1), "wrap", (-ox, -oy), lip=0.3, thick=0.7, mat="plate", behind="plate")
        for u in (-hw * 0.8, hw * 0.8):
            at = lambda d, z: (CX + ox * d + oy * u, CY + oy * d - ox * u, z)
            rod(at(d0 + 0.7, z0 + 0.6), at(d0 + 0.7, BELT["bar"][2]), 0.1, "steel", 4)
    # What it hangs from: a truss on it, its cables up to the roof; the
    # speakers round it, a long one off each corner.
    zt = BELT["lower"][3]
    truss(bowed_foot(15.0, 12.5, 0.6, 2), zt + 0.02, 2.4, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 11.0, CY + sy * 11.0
            box((x - 0.8, y - 0.7, zt + 2.4), (x + 0.8, y + 0.7, zt + 4.0), "cabinet")
            for o in (-0.4, 0.4):
                rod((x + o, y, zt + 4.0), (x + o * 2, y, BELT["roof"]), 0.07, "cable", 4)
            speaker(CX + sx * 40.0, CY + sy * 24.0, 90.0, boxes=11, up=BELT["roof"] - 14)
    # The name on the end's two walls.
    a, b, (t0, t1), (za, zb) = BELT["wall"]
    for s in (1, -1):
        p, q = (tuple(m + (n - m) * t for m, n in zip(a, b)) for t in (t0, t1))
        if s < 0:
            p, q = (q[0], 2 * CY - q[1]), (p[0], 2 * CY - p[1])
        o = (-(b[1] - a[1]), s * (b[0] - a[0]))
        k = 0.35 / math.hypot(*o)
        (px, py), (qx, qy) = ((v[0] + o[0] * k, v[1] + o[1] * k) for v in (p, q))
        SIDES.append((face([(px, py, za), (qx, qy, za), (qx, qy, zb), (px, py, zb)], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "name"))
    return bowed_foot(*BELT["bar"][0]), z0


# Paycom Center's own (STYLE=wrap): one screen right round (125 ft of it, 24.5
# high: the maker's figures), flat on its four sides; a band hung out over its
# top (144 ft, 8 high), its corners round; the building's name on a dark box on
# that, small again on the dark edge under the long sides; in under it four
# more screens facing in. One more over the 300s' first rows at each end. Where
# it all hangs in a game, lower than its seat views have it: from five photos
# whose cameras are solved from the court's lines, 2026-12-23.
WRAP = {
    # (Half as wide, half as deep, z.)
    "main": (16.75, 16.25, 36.6, 61.4),
    "bar": (19.2, 18.7, 3.6, 61.0, 69.6),  # (..., its corners' radius, z)
    "name": (18.2, 17.7, 69.6, 74.6, 13.0, 4.2),  # (..., z, the sign: half as wide, how tall)
    "edge": (34.2, 5.2),  # (its foot, half as wide its sign)
    "in": (13.4, 12.9, 35.0, 44.4),
    # (Over each end: how far out from the middle, half as wide, z.)
    "ends": (200.0, 12.5, 84.8, 97.4),
    "arrays": (30.0, 27.0, 88.0),
    "hang": 132.0,
}


def build_wrap():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    up = WRAP["hang"]

    def line(o, w, d, z, half=None):
        # (Across a side, left to right from in front of it.)
        out, h = (w, d) if o[0] else (d, w)
        h = half or h
        return [(CX + o[0] * out + o[1] * h * t, CY + o[1] * out - o[0] * h * t, z) for t in (-1, 1)]

    w, d, z0, z1 = WRAP["main"]
    ze, small = WRAP["edge"]
    iw, id_, i0, i1 = WRAP["in"]
    for o in ways:
        # (A hair short of the corners: its edge isn't in the next one's plane.)
        half = (d if o[0] else w) - 0.12
        panel(line(o, w, d, z0, half), line(o, w, d, z1, half), "mainEnd" if o[0] else "mainLong", o, lip=0.05, thick=1.4)
        # The dark edge under it, sloped in a little, the name on it.
        lo, hi = line(o, w - 0.7, d - 0.7, ze), line(o, w, d, z0)
        face([lo[0], lo[1], hi[1], hi[0]], "bezel", (*o, -0.3))
        if o[1]:
            half = small / WRAP["name"][4] * WRAP["name"][5] / 2
            at = lambda t: line(o, w, d - 0.7 + 0.7 * t + 0.06, ze + (z0 - ze) * t, small)
            f = half / (z0 - ze)
            q = [*at(0.5 - f), *at(0.5 + f)[::-1]]
            SIDES.append((face(q, "screen", (*o, -0.3), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "name"))
        # In under it: the way in to the ones facing in, those.
        a, b = line(o, w - 0.7, d - 0.7, ze), line(o, iw, id_, i0)
        face([a[0], a[1], b[1], b[0]], "housing", (0, 0, -1))
        panel(line(o, iw, id_, i0)[::-1], line(o, iw - 0.8, id_ - 0.8, i1)[::-1], "topSide", (-o[0], -o[1]), lip=0.2, thick=0.6)
    face([(*p, i1 - 0.2) for p in box_foot(2 * iw, 2 * id_)], "grille", (0, 0, -1))
    # The band out over its top.
    w, d, rad, b0, b1 = WRAP["bar"]
    foot = round_foot(2 * w, 2 * d, rad, 4)
    bs = skins_for(foot, "barLong", "barEnd", "cornerBar")
    screens_of(foot, bs, b1 - b0 - 2 * LIP, "bar")
    level(foot, foot, b0, b1, bs)
    # The box on it, the building's name on every side.
    w, d, n0, n1, half, tall = WRAP["name"]
    crown = box_foot(2 * w, 2 * d, 1.2)
    level(crown, crown, n0, n1, [None] * 8, top="deck", cap_bottom=False)
    m = (n0 + n1) / 2
    for o in ways:
        panel(line(o, w + 0.25, d + 0.25, m - tall / 2, half), line(o, w + 0.25, d + 0.25, m + tall / 2, half), "name", o, lip=0.1, thick=0.25)
    deck(inset(crown, 5.0), n1)
    truss(inset(crown, 1.0), n1 + 0.02)
    # The speakers round it.
    x, y, t = WRAP["arrays"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * x, CY + sy * y, t, boxes=9, w=4.0, h=1.4, d=2.4, up=up, curl=(0.4, 0.9))
    # One over each end's first upper rows.
    x, half, a, b = WRAP["ends"]
    for s in (-1, 1):
        o = (-s, 0)
        at = lambda z: [(CX + s * x, CY + s * half * t, z) for t in (-1, 1)]
        panel(at(a), at(b), "wrap", o, lip=0.2, thick=1.0)
        for t in (-0.7, 0.7):
            rod((CX + s * (x + 0.5), CY + half * t, b), (CX + s * (x + 0.5), CY + half * t, up), 0.09, "cable", 4)
    return None, ze
# Toyota Center's own (STYLE=sweep), of 2024: one tall screen right round a
# long box, its corners tight and round, its sides bowed a little; under it a
# dark band of small lights; a second screen round the inside, facing in, under
# a dark ceiling with the team's name across it. The building's name stands on
# each long side. A wide screen more under the roof at each end. All of it
# crossed from two or more of the team's seat tour's pictures, whose places
# are solved from the court's lines, 2026-12-23.
SWEEP = {
    # (Half as long, half as deep, the corners' radius, the bow, its foot and top.)
    "ring": (24.9, 15.4, 2.6, 0.6, 34.8, 64.3),
    # (Inside, how far in from there: at its foot, at its top; their z; the
    # ceiling's.)
    "in": (1.3, 2.6, 32.5, 40.4, 41.6),
    # (The cloth on the ceiling, half its size; how far off the middle.)
    "tarp": (21.0, 8.25, 1.7),
    # (Half as wide, as tall, its foot.)
    "name": (20.75, 5.2, 64.6),
    # (Over an end: how far from the middle, half as wide, its foot and top.)
    "end": (175.0, 21.6, 77.0, 94.0),
    # (The speakers: out along and across, their top; the middle pair's.)
    "arrays": (39.5, 22.0, 78.0, 88.0),
    "hang": 128.0,
}


def sweep_foot(back=0.0, N=6, K=3):
    """The ring's outline, `back` in from it: each side from the middle of the
    corner on its left to the middle of the one on its right; how many of its
    points a side has."""
    a, b, r, bow = SWEEP["ring"][:4]
    a, b, r = a - back, b - back, max(0.6, r - back)
    out = []
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        rx, ry = oy, -ox
        d, h = (b, a) if oy else (a, b)
        at = lambda u, o: out.append((CX + ox * o + rx * u, CY + oy * o + ry * u))
        for i in range(K):
            t = math.radians(45 * (1 - i / K))
            at(-h + r - r * math.sin(t), d - r + r * math.cos(t))
        for i in range(N + 1):
            t = -1 + 2 * i / N
            at((h - r) * t, d + bow * (1 - t * t))
        for i in range(1, K):
            t = math.radians(45 * i / K)
            at(h - r + r * math.sin(t), d - r + r * math.cos(t))
    return out, len(out) // 4


def build_sweep():
    _, b, _, bow, z0, z1 = SWEEP["ring"]
    up = SWEEP["hang"]
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    ring, m = sweep_foot()
    n = len(ring)
    skins = ["mainEnd" if i // m % 2 else "mainLong" for i in range(n)]
    screens_of(ring, skins, z1 - z0 - 0.1, "main")
    level(ring, ring, z0, z1, skins, lip=0.05, cap_top=False, cap_bottom=False)
    # Under it: the dark band, its lights, a pale edge; then in and up, the
    # screen that faces in.
    i0, i1, zi, zt, zc = SWEEP["in"]
    under, edge, foot, top = (sweep_foot(back)[0] for back in (0.9, 0.5, i0, i1))
    for i in range(n):
        j = (i + 1) % n
        o = (*outward(ring[i], ring[j]), 0)
        q = lambda f, z, g, y: [(*f[i], z), (*f[j], z), (*g[j], y), (*g[i], y)]
        face(q(ring, z0, under, z0), "housing", (0, 0, -1))
        face(q(under, zi + 0.5, under, z0), "housing", o)
        face(q(edge, zi + 0.5, under, zi + 0.5), "plate", (0, 0, 1))
        face(q(edge, zi, edge, zi + 0.5), "plate", o)
        face(q(edge, zi, foot, zi), "plate", (0, 0, -1))
        face(q(ring, z1, top, z1 - 0.4), "trim", (0, 0, 1))
    # The lamps in the band: in pairs, lit, tipped down a little.
    region("lamp", 1.0, 1.0, "belly", px=16)
    for ox, oy in ways:
        d, h = (b, SWEEP["ring"][0]) if oy else (SWEEP["ring"][0], b)
        N = 7 if oy else 4
        for k in range(N):
            for t in (-1.0, 1.0):
                w = -h + 3.2 + (2 * h - 6.4) * k / (N - 1) + t
                f = d + bow * (1 - (w / h) ** 2) - 0.3
                P = lambda u, v, z: (CX + ox * (f + v) + oy * (w + u), CY + oy * (f + v) - ox * (w + u), z0 + z)
                box(*(tuple(g(p, q) for p, q in zip(P(-0.75, -0.6, -1.5), P(0.75, -0.05, -0.3))) for g in (min, max)), "cabinet")
                pts = [P(-0.62, -0.02, -0.42), P(0.62, -0.02, -0.42), P(0.62, -0.08, -1.38), P(-0.62, -0.08, -1.38)]
                SIDES.append((face(pts, "screen", (ox, oy, -0.1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "lamp"))
    # (Each side's in its frame, a corner's half at either end of it; from the
    # middle its left end is the far one's right.)
    for k, o in enumerate(ways):
        side = lambda f, z: [(*f[(k * m + i) % n], z) for i in range(m + 1)][::-1]
        panel(side(foot, zi + 0.12), side(top, zt), "barLong" if o[1] else "barEnd", (-o[0], -o[1]), lip=0.12, thick=0.3)
    face([(*p, zc) for p in top], "deck", (0, 0, -1))
    face([(*p, zc + 0.3) for p in top], "deck", (0, 0, 1))
    for i in range(n):
        j = (i + 1) % n
        o = outward(ring[i], ring[j])
        # (Over it to the ceiling, and its back seen from on top.)
        for a, c in ((zt, zc), (zc + 0.3, z1 - 0.4)):
            face([(*top[i], a), (*top[j], a), (*top[j], c), (*top[i], c)], "housing", (-o[0], -o[1], 0))
    # The ceiling's ribs, the cloth under them.
    tw, th, off = SWEEP["tarp"]
    for x in range(-20, 21, 4):
        for y0, y1 in ((-12.6, off - th - 0.6), (off + th + 0.6, 12.6)):
            box((CX + x - 0.15, CY + y0, zc - 0.5), (CX + x + 0.15, CY + y1, zc), "trim")
    region("tarp", 2 * tw, 2 * th, "belly")
    P = lambda sx, sy: (CX + sx * tw, CY + off + sy * th, zc - 0.7)
    SIDES.append((face([P(-1, 1), P(1, 1), P(1, -1), P(-1, -1)], "screen", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "tarp"))
    # On top: what it hangs from, its cables; the name on the long sides.
    truss(box_foot(40, 24), z1 - 0.2, 2.4, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x in (10.0, 19.0):
                x, y = CX + sx * x, CY + sy * 12.0
                box((x - 0.7, y - 0.6, z1 + 2.2), (x + 0.7, y + 0.6, z1 + 3.8), "cabinet")
                rod((x, y, z1 + 3.8), (x, y, up), 0.09, "cable", 4)
    nw, nh, zn = SWEEP["name"]
    region("name", 2 * nw, nh, "name")
    for o in (ways[0], ways[2]):
        name_sign(nw, nh, zn, b + bow - 0.5, o, foot=z1 - 0.2)
    # The speakers: a long one curling in off each corner, a short one beside it;
    # a pair back to back over the middle.
    x, y, t, tm = SWEEP["arrays"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * x, CY + sy * y, t, boxes=9, w=4.2, h=1.4, d=2.4, up=up, curl=(0.0, -1.5))
            speaker(CX + sx * (x - 5.0), CY + sy * (y - 3.6), t - 1.0, boxes=3, w=3.4, h=1.5, d=2.2, up=up, curl=(0.0, 0.0))
        speaker(CX, CY + sx * 1.6, tm, boxes=11, w=4.4, h=1.45, d=2.4, up=up, curl=(0.0, -0.3))
    # The two over the ends.
    d, hw, za, zb = SWEEP["end"]
    for s in (-1, 1):
        at = lambda z: [(CX + s * d, CY + s * hw * t, z) for t in (-1, 1)]
        panel(at(za), at(zb), "wrap", (-s, 0), lip=0.25, thick=1.4)
        for t in (-0.8, -0.3, 0.3, 0.8):
            rod((CX + s * (d + 0.7), CY + hw * t, zb), (CX + s * (d + 0.7), CY + hw * t, up), 0.1, "cable", 4)
        name_sign(12.0, 3.0, zb + 0.7, -d, (-s, 0), foot=zb)
    return None, z0


# Target Center's own (STYLE=hoop), of 2016: four alike screens leaning out as
# they go up (33 x 18 ft, the maker's figure), the score on a strip over each,
# open towers of steel lattice between them; a round band over them; over that,
# wider, a ring of white truss with the building's name standing on it on each
# side; a ring of truss round its foot, screens in under it facing in. Every
# size of it fitted at once to four photos whose cameras are solved from the
# court's lines, 2026-12-23. Its four boards over the stands' corners and the
# speakers from there and its seat views.
HOOP = {
    # (How far out, z: the picture's foot and top, the strip's.)
    "main": ((20.5, 39.4), (22.9, 57.4)),
    "bar": ((23.4, 57.8), (24.3, 64.0)),
    "half": 16.5,
    "bow": 0.9,
    "band": (29.6, 66.1, 70.9),
    "ring": (39.4, 35.6, 75.4, 79.8),  # its outside, inside, foot, top
    "foot": (21.6, 19.4, 37.9, 39.2),
    "in": (8.4, 15.8, 40.2, 44.6),  # the ones inside: half how wide, out, z
    "name": (15.4, 5.0),
    # (Each corner's: how far out along, across; half how wide, how high, its
    # middle; how far its foot is back of its top; the way it faces, degrees
    # round from the ends toward the sides.)
    "corner": (142.0, 82.0, 10.8, 12.0, 93.0, 2.2, 31.0),
    "arrays": (40.4, 40.5, 102.0),
    "roof": 113.0,
}


def hoop_ring(R, r, z0, z1, m, thick, lace, mat="truss"):
    """A ring of box truss: four hoops, the lacing between each two."""
    at = lambda q, z, i: (CX + q * math.cos(2 * math.pi * i / m), CY + q * math.sin(2 * math.pi * i / m), z)
    for i in range(m):
        for q in (R, r):
            for z in (z0, z1):
                rod(at(q, z, i), at(q, z, i + 1), thick, mat, 3)
            if q == R or z1 - z0 > 3:
                # (Its two sides: zigzag up and down.)
                rod(at(q, z0, i), at(q, z1, i + 0.5), lace, mat, 3)
                rod(at(q, z1, i + 0.5), at(q, z0, i + 1), lace, mat, 3)
        rod(at(R, z0, i), at(r, z0, i + 1), lace, mat, 3)


def build_hoop():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    half, bow = HOOP["half"], HOOP["bow"]
    N = 6

    def line(o, d, z, h=half, b=bow, turn=1):
        # Across a side, left to right from in front of it.
        r = (o[1] * turn, -o[0] * turn)
        return [(CX + o[0] * (d + b * (1 - k * k)) + r[0] * h * k, CY + o[1] * (d + b * (1 - k * k)) + r[1] * h * k, z) for k in (-1 + 2 * i / N for i in range(N + 1))]

    for o in ways:
        for key, reg in (("main", "mainLong"), ("bar", "barLong")):
            (d0, z0), (d1, z1) = HOOP[key]
            panel(line(o, d0, z0), line(o, d1, z1), reg, o, lip=0.08, thick=0.9, behind="housing")
        # In under it, one facing in, tipped down a little.
        h, d, z0, z1 = HOOP["in"]
        flat = lambda d, z: line(o, d, z, h, 0.0, -1)[:: N]
        panel(flat(d, z0), flat(d - 1.0, z1), "belly", (-o[0], -o[1]), lip=0.12, thick=0.5)
    # The towers between them: each two posts up the screens' edges and one in
    # behind, the lacing round it.
    za, zb = HOOP["foot"][2], HOOP["band"][1] + 0.6
    lean = (HOOP["main"][1][0] - HOOP["main"][0][0]) / (HOOP["main"][1][1] - HOOP["main"][0][1])
    out = lambda z: HOOP["main"][0][0] + (z - HOOP["main"][0][1]) * lean
    for sx in (-1, 1):
        for sy in (-1, 1):
            legs = [
                lambda z: (CX + sx * (half + 0.7), CY + sy * (out(z) - 0.3), z),
                lambda z: (CX + sx * (out(z) - 0.3), CY + sy * (half + 0.7), z),
                lambda z: (CX + sx * (half + 0.3), CY + sy * (half + 0.3), z),
            ]
            for g in legs:
                rod(g(za), g(zb), 0.19, "steel", 3)
            n = 5
            for a, b in ((0, 1), (1, 2), (2, 0)):
                for i in range(n):
                    z0, z1 = za + (zb - za) * i / n, za + (zb - za) * (i + 1) / n
                    p, q = (legs[a], legs[b]) if i % 2 else (legs[b], legs[a])
                    rod(p(z0), q(z1), 0.09, "steel", 3)
                    rod(p(z1), q(z1), 0.09, "steel", 3)
    # The frame over the screens, dark in the middle of it.
    zt = HOOP["bar"][1][1]
    foot = box_foot(44.0, 44.0, 4.0)
    face([(*p, zt) for p in foot], "grille", (0, 0, -1))
    face([(*p, zt + 0.3) for p in foot], "deck", (0, 0, 1))
    # The band round over them.
    R, z0, z1 = HOOP["band"]
    m = 32
    ring = lambda q: [(CX + q * math.cos(t), CY + q * math.sin(t)) for t in (math.pi / 2 - 2 * math.pi * (i - 0.5) / m for i in range(m))]
    band_ = ring(R)
    screens_of(band_, ["lower"] * m, z1 - z0 - 0.2, "lower", 4, -4)
    level(band_, band_, z0, z1, ["lower"] * m, lip=0.1, repeat=4, offset=-4, cap_top=False, cap_bottom=False)
    inn = ring(R - 1.2)
    for i in range(m):
        j = (i + 1) % m
        w = outward(band_[i], band_[j])
        for z, up in ((z0, -1), (z1, 1)):
            face([(*band_[i], z), (*band_[j], z), (*inn[j], z), (*inn[i], z)], "housing", (0, 0, up))
        face([(*inn[i], z0), (*inn[j], z0), (*inn[j], z1), (*inn[i], z1)], "housing", (-w[0], -w[1], 0))
    for i in range(8):
        # (Its arms in to the frame.)
        a = 2 * math.pi * (i + 0.5) / 8
        c, k = math.cos(a), math.sin(a)
        q = 21.5 / max(abs(c), abs(k))
        rod((CX + c * (R - 1.2), CY + k * (R - 1.2), z0 + 0.8), (CX + c * q, CY + k * q, zt + 0.2), 0.14, "steel", 4)
    # The ring round its foot; the big one over it all.
    r0, r1, z0, z1 = HOOP["foot"]
    hoop_ring(r0, r1, z0, z1, 16, 0.13, 0.07, "steel")
    R, r, z0, z1 = HOOP["ring"]
    hoop_ring(R, r, z0, z1, 32, 0.22, 0.11)
    for i in range(12):
        a = 2 * math.pi * (i + 0.5) / 12
        c, k = math.cos(a), math.sin(a)
        rod((CX + c * r, CY + k * r, z1), (CX + c * r, CY + k * r, HOOP["roof"]), 0.07, "cable", 3)
        rod((CX + c * (HOOP["band"][0] - 0.6), CY + k * (HOOP["band"][0] - 0.6), HOOP["band"][2]), (CX + c * (HOOP["band"][0] - 0.6), CY + k * (HOOP["band"][0] - 0.6), HOOP["roof"]), 0.06, "cable", 3)
        if i % 3 != 1:
            # (Lamps hung from it.)
            x, y = CX + c * (R + r) / 2, CY + k * (R + r) / 2
            box((x - 0.7, y - 0.7, z0 - 1.9), (x + 0.7, y + 0.7, z0 - 0.2), "cabinet")
    # The name, standing on it on each side, bent as it is.
    hw, nh = HOOP["name"]
    bend = lambda o, z: [(CX + o[0] * math.cos(t) * (R + 0.2) + o[1] * math.sin(t) * (R + 0.2), CY + o[1] * math.cos(t) * (R + 0.2) - o[0] * math.sin(t) * (R + 0.2), z) for t in (hw / R * k / 5 for k in range(-5, 6))]
    for o in ways:
        letters(bend(o, z1 + 0.1), bend(o, z1 + 0.1 + nh), "name", o)
    # The speakers at its four corners.
    x, y, t = HOOP["arrays"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * x, CY + sy * y, t, boxes=9, w=4.0, h=1.4, d=2.4, up=HOOP["roof"], curl=(0.4, 0.9))
    # One over each of the stands' corners, tipped down.
    mx, my, hw, h, zm, tip, turn = HOOP["corner"]
    region("wrap", 2 * hw - 0.3, h - 0.3, "main", px=14)
    for sx in (-1, 1):
        for sy in (-1, 1):
            nx, ny = -sx * math.cos(math.radians(turn)), -sy * math.sin(math.radians(turn))
            at = lambda k, back, z: (CX + sx * mx + ny * hw * k - nx * back, CY + sy * my - nx * hw * k - ny * back, z)
            foot, top = (tip / 2, zm - h / 2), (-tip / 2, zm + h / 2)
            panel([at(-1, *foot), at(1, *foot)], [at(-1, *top), at(1, *top)], "wrap", (nx, ny), lip=0.15, thick=0.8)
            for k in (-0.75, 0.75):
                rod(at(k, 0.0, zm + h / 2), at(k, 0.0, HOOP["roof"]), 0.09, "cable", 3)
    return None, HOOP["main"][0][1]


# Little Caesars Arena's own (STYLE=block), of 2017: four alike screens edge to
# edge, 43.5 ft long and 28 high (the maker's figure), their lowest strip the score's; in under
# their feet four more, leaning in as they go up, facing the floor; a plain
# grey ceiling inside those; the building's name standing on it on each side.
# A tall row of speakers off each of its corners. Every size from the building's
# own seat tour's pictures, each placed against the court's lines, 2026-12-23;
# its height over the floor for a game off a photo of one, solved from the
# court's lines and both ribbon boards (the tour has it 8 ft up), 2026-12-24.
BLOCK = {
    "half": 21.75,
    "z": (38.4, 43.4, 66.4),  # its foot, the strip's top, its own
    "in": ((21.2, 38.7), (19.0, 45.3)),  # the ones inside: how far out, z
    "belly": (16.2, 46.1),
    "name": (17.6, 3.3),
    "arrays": (23.0, 42.0, 99.0),
    "roof": 112.0,
}


def build_block():
    h, (z0, zs, z1) = BLOCK["half"], BLOCK["z"]
    line = lambda o, d, z, w: [(CX + o[0] * d + o[1] * w * k, CY + o[1] * d - o[0] * w * k, z) for k in (-1, 1)]
    region("barLong", 2 * h, zs - z0, "bar")
    region("mainLong", 2 * h, z1 - zs, "main")
    (da, za), (db, zb) = BLOCK["in"]
    region("barRound", da + db, math.hypot(da - db, zb - za), "lower")
    dc, zc = BLOCK["belly"]
    for o in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        out = (*o, 0)
        # (Nothing between them, nor round their corners: a thin pale edge at
        # the foot, one on top.)
        for a, b, reg in ((z0, zs, "barLong"), (zs, z1, "mainLong")):
            p, q = line(o, h, a, h), line(o, h, b, h)
            SIDES.append((face([*p, *q[::-1]], "screen", out, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
        for a, b in ((z0 - 0.25, z0), (z1, z1 + 0.25)):
            p, q = line(o, h + 0.04, a, h + 0.04), line(o, h + 0.04, b, h + 0.04)
            face([*p, *q[::-1]], "plate", out)
        # Its foot in to the ones inside, those, and in from them.
        inn = (-o[0], -o[1], 0)
        face([*line(o, h + 0.04, z0 - 0.25, h + 0.04), *line(o, da, za, da)[::-1]], "trim", (0, 0, -1))
        p, q = line(o, da, za, da)[::-1], line(o, db, zb, db)[::-1]
        SIDES.append((face([*p, *q[::-1]], "screen", inn, uvs=[(0.02, 1), (0.98, 1), (0.95, 0), (0.05, 0)]), "barRound"))
        face([*line(o, db, zb, db), *line(o, dc, zc, dc)[::-1]], "grille", (0, 0, -1))
        # (Grey cabinets round it, a dark lamp's box midway along each side.)
        for i in range(9):
            t = (i - 4) * 3.3
            c = (db + dc) / 2
            x, y = CX + o[0] * c + o[1] * t, CY + o[1] * c - o[0] * t
            a, b = (0.8, 1.35) if o[0] else (1.35, 0.8)
            box((x - a, y - b, zb - 0.5), (x + a, y + b, zc), "cabinet" if i == 4 else "steel")
        hw, nh = BLOCK["name"]
        letters(line(o, h - 0.6, z1 + 0.35, hw), line(o, h - 0.6, z1 + 0.35 + nh, hw), "name", o)
        for t in (-0.8, 0.0, 0.8):
            x, y = CX + o[0] * (h - 0.8) + o[1] * hw * t, CY + o[1] * (h - 0.8) - o[0] * hw * t
            rod((x, y, z1), (x, y, z1 + 0.5), 0.12, "steel", 4)
    face([(*p, zc) for p in box_foot(2 * dc, 2 * dc)], "back", (0, 0, -1))
    # On top: its deck, the frame it hangs from.
    face([(*p, z1 + 0.1) for p in box_foot(2 * h, 2 * h)], "deck", (0, 0, 1))
    truss(box_foot(26, 26), z1 + 1.2, 2.6, "trim")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 11.0, CY + sy * 11.0
            box((x - 0.8, y - 0.8, z1 + 0.1), (x + 0.8, y + 0.8, z1 + 2.6), "cabinet")
            rod((x, y, z1 + 2.6), (x, y, BLOCK["roof"]), 0.1, "cable", 4)
            ax, ay, t = BLOCK["arrays"]
            speaker(CX + sx * ax, CY + sy * ay, t, boxes=12, w=5.0, h=1.65, d=2.8, up=BLOCK["roof"], curl=(0.0, 0.5), face_to=(0, sy))
    return None, z0


# State Farm Arena's own (STYLE=barrel), of 2018: one screen right round, 27.75
# ft tall with the band of scores along its foot, four sides well bowed, tight
# corners between them; the building's name on top of the two long ones. It is
# open under: a dark lip, then walls that face in (two screens and a crest a
# side, the name at either end), a cloth in the team's color over them. Tall
# screens over the far corners, long ones over the near. The pods of speakers
# in the roof. Its outline: off the picture straight up from center court of
# the team's own seat tour; how high it hangs and how wide it is: off two real
# photos solved from the court's lines (the tour has it 18 ft up from where it
# is for a game), 2026-12-23.
BARREL = {
    # (Half as long, half as deep, the corners' radius, the long sides' bow,
    # the ends'.)
    "ring": (22.5, 15.0, 3.5, 2.6, 2.4),
    # (The band's foot, the screen's, its top.)
    "z": (37.0, 40.3, 64.7),
    # (Under it: the dark lip's foot; a sponsor's board on it along each side,
    # half as wide, as tall.)
    "lip": (34.6, 16.8, 1.9),
    # (Inside: how far in, its foot, the cloth.)
    "in": (3.9, 35.2, 44.2),
    # (Half as wide, as tall, its foot.)
    "name": (19.1, 4.1, 65.6),
    # (Behind the sides' last rows: how far off the middle, half as wide, as
    # tall, its foot.)
    "low": (104.7, 9.0, 2.03, 25.1),
    # (Over the ways in: how far off the middle each way, which way it faces -
    # away from the floor's middle - its foot, half as wide; the bar's top: its
    # middle, z, how round.)
    "doors": ((21.6, 64.3, 0.0, 1.0, 8.3, 2.7), (91.2, 55.9, 0.613, 0.79, 10.3, 3.6)),
    "bar": (-38.5, 25.0, 3.5, 4.8),
    # (Over the corners: from and to, left to right as they are read, each
    # part's foot and top.)
    "far": ((-97.3, -54.7), (-79.3, -71.2), ((50.3, 69.9, "wrap"), (69.9, 80.0, "crestWide"))),
    "near": ((-39.5, 141.3), (-85.3, 114.4), 64.8, 79.0, 0.17),
    # (The frame it hangs from: half its size, how wide, its foot and top.)
    "frame": (17.5, 18.7, 4.2, 121.0, 122.6),
    # (The pods: how far off the middle, each way; their foot and top.)
    "pods": ((18.6, 56.0), (34.0, 85.5), 92.0, 101.5),
}


def barrel_foot(back=0.0, N=8, K=3):
    """As sweep_foot, the ends bowed by their own."""
    a, b, r, bl, be = BARREL["ring"]
    a, b, r = a - back, b - back, max(0.6, r - back)
    out = []
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        rx, ry = oy, -ox
        d, h, bow = (b, a, bl) if oy else (a, b, be)
        at = lambda u, o: out.append((CX + ox * o + rx * u, CY + oy * o + ry * u))
        for i in range(K):
            t = math.radians(45 * (1 - i / K))
            at(-h + r - r * math.sin(t), d - r + r * math.cos(t))
        for i in range(N + 1):
            t = -1 + 2 * i / N
            at((h - r) * t, d + bow * (1 - t * t))
        for i in range(1, K):
            t = math.radians(45 * i / K)
            at(h - r + r * math.sin(t), d - r + r * math.cos(t))
    return out, len(out) // 4


def pod(x, y, z0, z1):
    """A pod of speakers: a six sided case, two rows of boxes hung out of it,
    away from the middle."""
    ring = lambda r, z: [(x + r * math.cos(math.radians(60 * k)), y + r * math.sin(math.radians(60 * k)), z) for k in range(6)]
    lo, hi = ring(4.6, z0 + 3.6), ring(5.4, z1)
    for k in range(6):
        j = (k + 1) % 6
        face([lo[k], lo[j], hi[j], hi[k]], "cabinet", (lo[k][0] + lo[j][0] - 2 * x, lo[k][1] + lo[j][1] - 2 * y, 0))
    face(lo, "grille", (0, 0, -1))
    fx, fy = norm2(x - CX, y - CY)
    for turn in (-0.5, 0.5):
        c, s = math.cos(turn), math.sin(turn)
        ax = Vector((fx * c - fy * s, fx * s + fy * c, 0.0))
        ay = Vector((-ax.y, ax.x, 0.0))
        for k, (out, z, tilt) in enumerate(((3.6, z0 + 3.1, 0.25), (2.9, z0 + 0.8, 0.6))):
            fwd = ax * math.cos(tilt) - Vector((0, 0, math.sin(tilt)))
            up = ax * math.sin(tilt) + Vector((0, 0, math.cos(tilt)))
            oriented_box((x + ax.x * out, y + ax.y * out, z), tuple(fwd), tuple(ay), tuple(up), 0.9, 1.5, 1.1, ("grille", "cabinet"))
    rod((x, y, z1), (x, y, z1 + 22), 0.12, "cable", 4)


def build_barrel():
    b = BARREL["ring"][1] + BARREL["ring"][3]
    z0, z1, z2 = BARREL["z"]
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    ring, m = barrel_foot()
    n = len(ring)
    skins = lambda long, end: [end if i // m % 2 else long for i in range(n)]
    for a, c, sk, kind in ((z1, z2, skins("mainLong", "mainEnd"), "main"), (z0, z1, skins("barLong", "barEnd"), "bar")):
        screens_of(ring, sk, c - a - 0.1, kind)
        level(ring, ring, a, c, sk, lip=0.05, cap_top=False, cap_bottom=False)
    # Under it: the dark lip, the pale rim in from it, then up inside.
    back, zi, zc = BARREL["in"]
    zl, lw, lh = BARREL["lip"]
    sunk, lip, rim, foot = (barrel_foot(k)[0] for k in (0.7, 1.1, 1.4, back))
    shade = barrel_foot(2.4)[0]
    for i in range(n):
        j = (i + 1) % n
        o = (*outward(ring[i], ring[j]), 0)
        q = lambda f, z, g, y: [(*f[i], z), (*f[j], z), (*g[j], y), (*g[i], y)]
        face(q(ring, z0, sunk, z0), "housing", (0, 0, -1))
        face(q(lip, zl, sunk, z0), "housing", o)
        face(q(lip, zl, rim, zl), "trim", (0, 0, -1))
        face(q(rim, zl, shade, zi), "back", (0, 0, -1))
        face(q(shade, zi, foot, zi), "deck", (0, 0, -1))
        face(q(foot, zi, foot, zc), "bezel", (-o[0], -o[1], 0))
        # (Its back over the cloth, its top.)
        face(q(foot, z2 - 0.6, foot, zc + 0.4), "housing", (-o[0], -o[1], 0))
        face(q(ring, z2, foot, z2 - 0.6), "trim", (0, 0, 1))
    region("belly", 2 * (BARREL["ring"][0] - back), 2 * (BARREL["ring"][1] - back), "belly")
    face([(*p, zc + 0.4) for p in foot], "deck", (0, 0, 1))
    a0, b0 = max(abs(p[0] - CX) for p in foot), max(abs(p[1] - CY) for p in foot)
    # (The cloth: its picture right across it, read from the far side.)
    uvs = [(0.5 - (p[0] - CX) / (2 * a0), 0.5 + (p[1] - CY) / (2 * b0)) for p in foot]
    SIDES.append((face([(*p, zc) for p in foot], "screen", (0, 0, -1), uvs=uvs), "belly"))
    # What is on the walls that face in: along a side a screen at either end of
    # it and the crest between, the name on the ends'.
    inner = barrel_foot(back + 0.35)[0]
    K = 3
    for k, o in enumerate(ways):
        line = lambda i0, i1, z: [(*inner[(k * m + i) % n], z) for i in range(i0, i1 + 1)][::-1]
        N = m - 2 * K + 1
        if o[1]:
            for i0, i1, reg in ((K, K + 2, "inner"), (K + 3, K + 5, "crest"), (K + 6, K + 8, "inner")):
                panel(line(i0, i1, zi + 0.3), line(i0, i1, zc - 0.3), reg, (-o[0], -o[1]), lip=0.15, thick=0.3)
        else:
            panel(line(K, K + N - 1, zi + 2.0), line(K, K + N - 1, zc - 2.6), "nameEnd", (-o[0], -o[1]), lip=0.1, thick=0.3)
    # The lamps clamped under its corners.
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x, y in ((21.2, 11.0), (18.4, 13.9), (15.4, 15.4)):
                x, y = CX + sx * x, CY + sy * y
                box((x - 0.5, y - 0.5, zl - 1.5), (x + 0.5, y + 0.5, zl), "cabinet")
    for o in (ways[0], ways[2]):
        line = lambda z, k: [(CX + o[1] * lw * t, CY + o[1] * (b - k - BARREL["ring"][3] * (lw * t / BARREL["ring"][0]) ** 2), z) for t in (-1, -0.5, 0, 0.5, 1)]
        panel(line(zl + 0.2, 0.75), line(zl + 0.2 + lh, 0.5), "lower", o, lip=0.08, thick=0.3)
    # The name; what it all hangs from.
    nw, nh, zn = BARREL["name"]
    region("name", 2 * nw, nh, "name")
    for o in (ways[0], ways[2]):
        name_sign(nw, nh, zn, b - 0.3, o, foot=z2 - 0.4)
    fw, fd, w, za, zb = BARREL["frame"]
    for s in (-1, 1):
        ys, xs = sorted((s * fd, s * (fd - w))), sorted((s * fw, s * (fw - w)))
        box((CX - fw, CY + ys[0], za), (CX + fw, CY + ys[1], zb), "back")
        box((CX + xs[0], CY - fd + w, za), (CX + xs[1], CY + fd - w, zb), "back")
        for t in (-1, 1):
            x, y = s * 14.0, t * 11.5
            rod((CX + x, CY + y, z2 - 0.6), (CX + x, CY + y, za), 0.12, "cable", 4)
    truss(box_foot(33, 25), z2 - 0.2, 2.4, "steel")
    xs, ys, za, zb = BARREL["pods"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x in xs:
                for y in ys:
                    pod(CX + sx * x, CY + sy * y, za, zb)
    # The building's name again, small, on the dark front behind the last row at
    # the middle of each side.
    d, hw, h, z = BARREL["low"]
    for o in (ways[0], ways[2]):
        # (Facing the floor: the far one toward the near side.)
        L = [(CX - o[1] * hw * t, CY + o[1] * d) for t in (-1, 1)]
        panel([(*q, z) for q in L], [(*q, z + h) for q in L], "name", (0, -o[1]), lip=0.05, thick=0.2)
    # A lit board over every way in through the lower rows, the team's crest on
    # the top of the club's round bar.
    region("door", 6.9, 1.4, "bar")
    for x, y, dx, dy, z, w in BARREL["doors"]:
        for sx in (-1, 1):
            for sy in (-1, 1):
                p, o = (CX + sx * x, CY + sy * y), (-sx * dx, -sy * dy)
                L = [(p[0] + o[1] * w * t, p[1] - o[0] * w * t) for t in (-1, 1)]
                panel([(*q, z) for q in L], [(*q, z + 1.6) for q in L], "door", o, lip=0.1, thick=0.3)
    x, y, z, br = BARREL["bar"]
    turn = [(math.cos(math.radians(k * 22.5)), math.sin(math.radians(k * 22.5))) for k in range(16)]
    SIDES.append((face([(x + br * c, y + br * s, z) for c, s in turn], "screen", (0, 0, 1), uvs=[(0.5 + s / 2, 0.5 + c / 2) for c, s in turn]), "crest"))
    # The ones over the bowl's corners (the right end's the left's in a mirror).
    for s in (-1, 1):
        at = lambda p: (p[0] if s < 0 else 2 * CX - p[0], p[1])
        turned = lambda p, q: [at(p), at(q)] if s < 0 else [at(q), at(p)]
        p, q, parts = BARREL["far"]
        # (Read from the floor: the far left one's left end is out by the end.)
        L = turned(p, q)
        o = facing_floor(L)
        for a, c, reg in parts:
            panel([(*v, a) for v in L], [(*v, c) for v in L], reg, o, lip=0.2, thick=0.7)
        p, q, a, c, share = BARREL["near"]
        k = 1 - share
        mid = (p[0] + (q[0] - p[0]) * k, p[1] + (q[1] - p[1]) * k)
        for f, g, reg in ((p, mid, "barRound"), (mid, q, "crestTall")):
            L = turned(f, g)
            panel([(*v, a) for v in L], [(*v, c) for v in L], reg, facing_floor(L), lip=0.2, thick=0.7)
    return None, z0


# Smoothie King Center's own (STYLE=brow), of 2016: two wide screens along the
# court, set five feet in under a band of screen that runs right round the top;
# at each end a slab with a screen of its own as wide as all of it, its edges
# coming out past them, so each long one sits in a deep frame; the building's
# name in letters standing on the band along each side; a row of moving lights
# under it; and one board over each corner of the bowl. Its shape off the
# team's own seat views (three of them at once), where it hangs for a game off
# a real photo whose camera is solved from the court's lines, 2026-12-23.
BROW = {
    # (Half as long, half as deep.)
    "band": (24.2, 12.35),
    # (The screens' foot, the band's, its top.)
    "z": (31.9, 52.3, 56.7),
    # (How far out the long screens are, how thick the slabs at the ends.)
    "in": (6.9, 2.3),
    # (The name: half as wide, as tall.)
    "name": (16.2, 3.6),
    # (A corner's: its middle, half as wide, its foot, its top.)
    "corner": ((118.4, 76.0), 8.3, 77.3, 85.5),
    "up": 112.0,
}


def build_brow():
    a, b = BROW["band"]
    z0, zb, z1 = BROW["z"]
    d, t = BROW["in"]
    w = a - t
    for oy in (1, -1):
        L = lambda x, y, z: [(CX - oy * x, CY + oy * y, z), (CX + oy * x, CY + oy * y, z)]
        panel(L(w, d, z0), L(w, d, zb), "mainLong", (0, oy), lip=0.15, thick=0.5)
        panel(L(a, b, zb), L(a, b, z1), "barLong", (0, oy), lip=0.06, thick=0.5)
        # (The underside of the band out over it, a lamp's box under each
        # stretch of its foot.)
        face([*L(w, d, zb), *L(w, b, zb)[::-1]], "back", (0, 0, -1))
        for i in range(7):
            x, y = CX + (i - 3) * 6.6, CY + oy * (d + 0.9)
            box((x - 0.55, y - 0.5, z0 - 1.5), (x + 0.55, y + 0.5, z0 + 0.1), "cabinet")
            box((x - 1.2, y - 1.0, z0 + 0.1), (x + 1.2, y + 0.4, z0 + 0.3), "trim")
    for ox in (1, -1):
        L = lambda x, y, z: [(CX + ox * x, CY + ox * y, z), (CX + ox * x, CY - ox * y, z)]
        panel(L(a, b, z0), L(a, b, zb), "mainEnd", (ox, 0), lip=0.12, thick=t, mat="trim")
        panel(L(a, b, zb), L(a, b, z1), "barEnd", (ox, 0), lip=0.06, thick=0.5)
    # Its floor, the picture on it; its deck.
    x0, y0 = w, d - 0.2
    region("belly", 2 * x0 - 6.0, 2 * y0 - 1.0, "belly")
    face([(CX - x0, CY - y0, z0 + 0.3), (CX + x0, CY - y0, z0 + 0.3), (CX + x0, CY + y0, z0 + 0.3), (CX - x0, CY + y0, z0 + 0.3)], "housing", (0, 0, -1))
    q = [(CX + sx * (x0 - 3.0), CY + sy * (y0 - 0.5), z0 + 0.18) for sx, sy in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
    SIDES.append((face(q, "screen", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "belly"))
    face([(*p, z1 - 0.3) for p in box_foot(2 * a - 0.6, 2 * b - 0.6)], "deck", (0, 0, 1))
    truss(box_foot(36, 14), z1 + 0.6, 2.2, "trim")
    # The name along each side, its letters standing free.
    hw, h = BROW["name"]
    region("name", 2 * hw, h, "name")
    for oy in (1, -1):
        L = lambda z: [(CX - oy * hw, CY + oy * (b - 0.5), z), (CX + oy * hw, CY + oy * (b - 0.5), z)]
        letters(L(z1 + 0.45), L(z1 + 0.45 + h), "name", (0, oy))
        for u in (-0.8, -0.3, 0.3, 0.8):
            rod((CX + hw * u, CY + oy * (b - 0.7), z1 - 0.3), (CX + hw * u, CY + oy * (b - 0.7), z1 + 0.6), 0.12, "steel", 4)
    up = BROW["up"]
    for x in (-17.0, -5.7, 5.7, 17.0):
        for y in (-6.0, 6.0):
            rod((CX + x, CY + y, z1 + 0.6), (CX + x, CY + y, up), 0.1, "cable", 4)
    # Over the bowl's corners.
    (mx, my), hc, c0, c1 = BROW["corner"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            c = (CX + sx * mx, CY + sy * my)
            o = norm2(CX - c[0], CY - c[1])
            L = lambda z: [(c[0] + o[1] * hc * k, c[1] - o[0] * hc * k, z) for k in (-1, 1)]
            panel(L(c0), L(c1), "wrap", o, lip=0.15, thick=0.8)
            for k in (-0.8, 0.8):
                x, y = c[0] + o[1] * hc * k - o[0] * 0.4, c[1] - o[0] * hc * k - o[1] * 0.4
                rod((x, y, c1), (x, y, up), 0.1, "cable", 4)
    return None, z0 - 1.5


# Golden 1 Center's own (STYLE=waist), of 2016: a ring of screen 85 ft long and
# 6 1/4 tall, its long sides bent in toward
# the middle; under it along each side one 44 x 24 ft set back and leaning in at
# its foot, a tall narrow one out at a slant either side of it, black plates from
# those to the ones at the ends (27 2/3 x 24 1/2); the building's name standing
# on the ring over each side's middle. Over the bowl's two corners at the left
# end a flat one each. Where it all is: fitted at once to two photos of games
# there whose cameras are solved from the court's lines, 2026-12-23.
WAIST = {
    # (Half its length, half its width at the ends, how far its sides bend in,
    # foot, top.)
    "ring": (42.4, 20.2, 6.4, 66.4, 72.7),
    # (Along the court and across it from the middle, z: a side's: its foot's
    # and top's edge; a tall one's inner edge and outer, foot and top.)
    "main": ((22.0, 2.7, 42.8), (22.0, 7.8, 66.3)),
    "tall": (((25.5, 3.9, 42.8), (22.4, 8.8, 66.3)), ((33.9, 9.1, 42.8), (30.4, 14.2, 66.3))),
    "end": ((35.6, 13.83, 42.3), (41.3, 13.83, 66.3)),
    "name": (17.75, 6.6, 73.0, 14.4),  # half as wide, as tall, its foot, how far out
    # (The corners': its middle, half as wide, foot, top.)
    "corner": ((148.6, 77.9), 11.6, 40.7, 54.0),
    "up": 114.0,
}


def build_waist():
    a, b, bow, z0, z1 = WAIST["ring"]
    (mx, m0, zm), (_, m1, zt) = WAIST["main"]
    (ti, tI), (to, tO) = WAIST["tall"]
    (e0, ew, ze), (e1, _, _) = WAIST["end"]
    N = 12
    # (All of it on half an atlas, as every other board: a phone holds it.)
    region("mainEnd", 2 * ew - 0.24, math.hypot(zt - ze, e1 - e0) - 0.24, "main", px=16.6)
    region("mainLong", 2 * mx - 0.24, math.hypot(zt - zm, m1 - m0) - 0.24, "main", px=16.6)
    region("cornerMain", 9.52, 24.06, "main", px=16.6)
    region("barLong", 85.9, z1 - z0 - 0.16, "bar", px=16.2)
    region("barEnd", 2 * b - 0.16, z1 - z0 - 0.16, "bar", px=16.2)
    side = lambda t: b - bow * (1.0 - t * t)
    P = lambda oy, x, y, z: (CX + oy * x, CY + oy * y, z)
    for oy in (1, -1):
        L = lambda z: [P(oy, -a * t, side(t), z) for t in (1.0 - 2.0 * i / N for i in range(N + 1))]
        panel(L(z0), L(z1), "barLong", (0, oy), lip=0.08, thick=0.8)
        panel([P(oy, -mx, m0, zm), P(oy, mx, m0, zm)], [P(oy, -mx, m1, zt), P(oy, mx, m1, zt)], "mainLong", (0, oy), lip=0.12, thick=0.7)
        for s in (-1, 1):
            q = [P(oy, s * x, y, z) for x, y, z in (ti, to, tI, tO)]
            lo, hi = (q[:2], q[2:]) if s > 0 else (q[1::-1], q[:1:-1])
            # (Which way its front is, along the floor.)
            d = norm2(-(to[1] - ti[1]) * s * oy, (to[0] - ti[0]) * oy)
            panel(lo, hi, "cornerMain", d, lip=0.12, thick=0.6)
            # The plates beside it: in to the big one's edge, out to the end's.
            out = (d[0], d[1], 0)
            face([P(oy, s * mx, m0 - 0.4, zm), P(oy, s * ti[0], ti[1] - 0.4, zm), P(oy, s * tI[0], tI[1] - 0.4, zt), P(oy, s * mx, m1 - 0.4, zt)], "housing", out)
            plate = [P(oy, s * to[0], to[1], zm), P(oy, s * e0, ew, ze), P(oy, s * e1, ew, zt), P(oy, s * tO[0], tO[1], zt)]
            face(plate, "housing", (s * oy, oy, 0))
            face([(x - s * oy * 0.25, y - oy * 0.25, z) for x, y, z in plate], "grille", (-s * oy, -oy, 0))
            rod(P(oy, s * e0, ew, ze), P(oy, s * e1, ew, zt), 0.35, "trim", 6)
    for ox in (1, -1):
        L = lambda x, y, z: [(CX + ox * x, CY + ox * y, z), (CX + ox * x, CY - ox * y, z)]
        panel(L(a, b, z0), L(a, b, z1), "barEnd", (ox, 0), lip=0.08, thick=0.8)
        panel(L(e0, ew, ze), L(e1, ew, zt), "mainEnd", (ox, 0), lip=0.12, thick=0.7)
    # The ring's underside and its top, across from side to side.
    for z, m, nz in ((z0 + 0.05, "housing", -1), (z1 - 0.3, "deck", 1)):
        for i in range(N):
            t0, t1 = -1.0 + 2.0 * i / N, -1.0 + 2.0 * (i + 1) / N
            face([(CX + a * t0, CY - side(t0), z), (CX + a * t1, CY - side(t1), z), (CX + a * t1, CY + side(t1), z), (CX + a * t0, CY + side(t0), z)], m, (0, 0, nz))
    # (The big ones' feet, a lamp's box here and there along them.)
    face([P(1, -mx, -m0, zm - 0.05), P(1, mx, -m0, zm - 0.05), P(1, mx, m0, zm - 0.05), P(1, -mx, m0, zm - 0.05)], "housing", (0, 0, -1))
    # Its own frame on top, what it hangs from.
    truss(box_foot(60, 9), z1 + 0.5, 2.4, "trim")
    hw, h, zn, yn = WAIST["name"]
    region("name", 2 * hw, h, "name", px=19.3)
    for oy in (1, -1):
        letters([P(oy, -hw, yn, zn), P(oy, hw, yn, zn)], [P(oy, -hw, yn, zn + h), P(oy, hw, yn, zn + h)], "name", (0, oy))
        for u in (-0.85, -0.5, -0.15, 0.2, 0.55, 0.85):
            rod(P(oy, hw * u, yn - 0.3, z1 - 0.3), P(oy, hw * u, yn - 0.3, zn + h * 0.6), 0.1, "steel", 4)
    up = WAIST["up"]
    for x in (-30.0, -10.0, 10.0, 30.0):
        for y in (-4.5, 4.5):
            rod((CX + x, CY + y, z1 + 0.5), (CX + x, CY + y, up), 0.12, "cable", 4)
    # Over the bowl's corners at the left end.
    (cx, cy), hc, c0, c1 = WAIST["corner"]
    for sy in (-1, 1):
        c, o = (CX - cx, CY + sy * cy), norm2(1.0, -sy)
        L = lambda z: [(c[0] + o[1] * hc * k, c[1] - o[0] * hc * k, z) for k in (-1, 1)]
        panel(L(c0), L(c1), "mainLong", o, lip=0.3, thick=1.2)
        for k in (-0.6, 0.6):
            x, y = c[0] + o[1] * hc * k - o[0], c[1] - o[0] * hc * k - o[1]
            rod((x, y, c1 - 1.0), (x, y, 63.0), 0.18, "steel", 4)
    return None, zm


# Kia Center's own (STYLE=oval), of 2025: one screen 27 ft tall right round an
# oval nearly square at its corners (176 ft round, the maker's figures), a band
# of scores along its top, one of sponsors along its foot; a black band over
# it with the building's name standing before it on every side; a dark rim under
# it with its lamps, another screen round the inside of that. Over each corner
# of the bowl a long one (10 x 80 ft) bent round to face the floor. Lit boards
# over the ways in. Its outline and where it hangs: fitted at once to three
# photos of games there whose cameras are solved from the court's lines, 2026-12-23.
OVAL = {
    # (Half as long, half as deep, how square.)
    "ring": (29.75, 20.8, 3.37),
    # (The sponsors' foot, the picture's, the scores', the top.)
    "z": (39.1, 41.7, 60.4, 66.0),
    "name": (12.1, 2.9, 66.15),  # half as wide, as tall, its foot
    "over": (0.7, 69.8),  # the black band: how far back, its top
    "rim": (0.6, 1.0, 37.0),  # how far back at its top, at its foot, its foot
    "in": (3.4, 37.7, 49.4),  # the inside's: how far in, its foot, its top
    # (The corners': the middle of its bend, out past the baseline; how far it is
    # from there; degrees from the ends' way to its middle, half as many as it
    # spans; its foot and top.)
    "corner": (16.3, 105.4, 72.7, 22.3, 82.5, 92.5),
    # (The boards over the ways in: how far past the lines, degrees round from
    # the ends' middle, foot, half as wide, tall. The corners' tunnels', then the
    # upper deck's.)
    "tunnels": (44.6, 59.0, 9.5, 7.5, 3.0),
    "ways": (145.0, (80.9, 54.2, 27.5), 81.7, 4.0, 2.5),
    "up": 103.0,
}


def oval_ring(back=0.0, M=(12, 10), shape=None):
    """The screen's outline, `back` in from it: each side from the middle of the
    corner on its left to the middle of the one on its right, M points along (the
    long ones, the ends), closest where it bends; where each side starts.
    shape: another's (half as long, half as deep, how square)."""
    a, b, p = shape or OVAL["ring"]
    out, starts = [], []
    N = 240
    for k in range(4):
        fine = []
        for i in range(N + 1):
            t = math.radians(135 - 90 * k - 90 * i / N)
            c, s = math.cos(t), math.sin(t)
            fine.append((a * math.copysign(abs(c) ** (2 / p), c), b * math.copysign(abs(s) ** (2 / p), s)))
        # (How far along, and how far turned.)
        way = [math.atan2(q[1] - o[1], q[0] - o[0]) for o, q in zip(fine, fine[1:])]
        run = [0.0]
        for i in range(N):
            turn = abs(math.remainder(way[i] - way[i - 1], 2 * math.pi)) if i else 0.0
            run.append(run[-1] + math.dist(fine[i], fine[i + 1]) / (a + b) + 1.6 * turn)
        starts.append(len(out))
        m = M[k % 2]
        for j in range(m):
            at = run[-1] * j / m
            i = max(1, next(i for i, r in enumerate(run) if r >= at))
            f = (at - run[i - 1]) / ((run[i] - run[i - 1]) or 1)
            q, r = fine[i - 1], fine[i]
            out.append((CX + q[0] + (r[0] - q[0]) * f, CY + q[1] + (r[1] - q[1]) * f))
    return inset(out, back) if back else out, starts


def build_oval():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    a, b, _ = OVAL["ring"]
    z = OVAL["z"]
    ring, starts = oval_ring()
    n = len(ring)
    of = [sum(i >= s for s in starts) - 1 for i in range(n)]
    skins = lambda long, end: [end if of[i] % 2 else long for i in range(n)]
    # (The sponsors' twice round: once a side and an end.)
    for z0, z1, sk, kind, rep in ((z[0], z[1], ["lower"] * n, "lower", 2), (z[1], z[2], skins("mainLong", "mainEnd"), "main", 1), (z[2], z[3], skins("barLong", "barEnd"), "bar", 1)):
        screens_of(ring, sk, z1 - z0 - 0.1, kind, rep)
        level(ring, ring, z0, z1, sk, lip=0.05, cap_top=False, cap_bottom=False, repeat=rep)
    back, zt = OVAL["over"]
    r0, r1, zr = OVAL["rim"]
    bi, zi, zc = OVAL["in"]
    over, sill, rim, foot = (oval_ring(k)[0] for k in (back, r0, r1, bi))
    for i in range(n):
        j = (i + 1) % n
        o = (*outward(ring[i], ring[j]), 0)
        q = lambda f, za, g, zb: [(*f[i], za), (*f[j], za), (*g[j], zb), (*g[i], zb)]
        face(q(ring, z[3], over, z[3]), "trim", (0, 0, 1))
        face(q(over, z[3], over, zt), "housing", o)
        face(q(ring, z[0], sill, z[0]), "housing", (0, 0, -1))
        face(q(rim, zr, sill, z[0]), "housing", o)
        face(q(rim, zr, foot, zi), "trim", (0, 0, -1))
    face([(*p, zt) for p in over], "deck", (0, 0, 1))
    region("inner", 48.0, zc - zi, "main", px=9)
    region("innerEnd", 32.0, zc - zi, "main", px=9)
    # (The screen inside, its ceiling: from the middle a side's left end is its
    # right from out in front.)
    for k, o in enumerate(ways):
        m = (12, 10)[k % 2]
        side = lambda h: [(*foot[(starts[k] + i) % n], h) for i in range(m + 1)][::-1]
        panel(side(zi), side(zc), "innerEnd" if o[0] else "inner", (-o[0], -o[1]), lip=0.12, thick=0.3)
    face([(*p, zc) for p in foot], "deck", (0, 0, -1))
    # The lamps on the rim, a small lit box between each two.
    region("lamp", 1.0, 1.0, "belly", px=16)
    for k, o in enumerate(ways):
        r = (o[1], -o[0])
        h, d, p = (a, b, OVAL["ring"][2]) if o[1] else (b, a, OVAL["ring"][2])
        for i, w in enumerate((-20, -15, -10, -5, 0, 5, 10, 15, 20) if o[1] else (-10, -5, 0, 5, 10)):
            f = d * (1 - abs(w / h) ** p) ** (1 / p) - r1 + 0.05
            P = lambda u, v, zz: (CX + o[0] * (f + v) + r[0] * (w + u), CY + o[1] * (f + v) + r[1] * (w + u), zz)
            two = lambda p, q: (tuple(map(min, p, q)), tuple(map(max, p, q)))
            if i % 2 == 0:
                box(*two(P(-0.55, 0.0, zr + 0.5), P(0.55, 0.9, zr + 1.9)), "cabinet")
                box(*two(P(-0.4, 0.1, zr - 0.7), P(0.4, 0.8, zr + 0.5)), "cabinet")
            else:
                pts = [P(-0.6, 0.12, zr + 1.35), P(0.6, 0.12, zr + 1.35), P(0.6, 0.1, zr + 0.95), P(-0.6, 0.1, zr + 0.95)]
                SIDES.append((face(pts, "screen", (*o, 0), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "lamp"))
    # The name on every side, its letters standing free.
    hw, h, zn = OVAL["name"]
    region("name", 2 * hw, h, "name")
    for o in ways:
        d = b if o[1] else a
        L = [(CX + o[0] * (d - 0.25) + o[1] * t * hw, CY + o[1] * (d - 0.25) - o[0] * t * hw) for t in (-1, 1)]
        letters([(*q, zn) for q in L], [(*q, zn + h) for q in L], "name", o)
    # What it hangs from: its cables in bunches, the bundle up its middle.
    up = OVAL["up"]
    box((CX - 1.2, CY - 1.2, zt), (CX + 1.2, CY + 1.2, up), "cabinet")
    for x in (-10.0, 10.0):
        box((CX + x - 1.0, CY - 5.5, zt), (CX + x + 1.0, CY + 5.5, zt + 1.2), "cabinet")
        for y in (-4.5, 0.0, 4.5):
            rod((CX + x, CY + y, zt + 1.2), (CX + x, CY + y, up), 0.12, "cable", 4)
    # Over the bowl's corners.
    region("barRound", 81.7, 9.7, "bar", px=11.4)
    e, R, mid, half, za, zb = OVAL["corner"]
    N = 8
    for sx in (-1, 1):
        for sy in (-1, 1):
            at = lambda t, far=0.0: (CX + sx * (CX + e + (R + far) * math.cos(math.radians(t))), CY + sy * (R + far) * math.sin(math.radians(t)))
            turn = [mid + half * (1 - 2 * i / N) * -sx * sy for i in range(N + 1)]
            o = norm2(CX + sx * (CX + e) - at(mid)[0], CY - at(mid)[1])
            panel([(*at(t), za) for t in turn], [(*at(t), zb) for t in turn], "barRound", o, lip=0.15, thick=0.8)
            for t in (-0.85, -0.3, 0.3, 0.85):
                q = at(mid + half * t, 0.5)
                rod((*q, zb), (*q, up), 0.1, "cable", 4)
    # The lit boards over the ways in: the tunnels', the upper deck's (one over
    # the right end's middle too, one at the middle of each side).
    def lit(p, o, z0, hw, h, reg):
        L = [(p[0] + o[1] * hw * t, p[1] - o[0] * hw * t) for t in (-1, 1)]
        panel([(*q, z0) for q in L], [(*q, z0 + h) for q in L], reg, o, lip=0.1, thick=0.4)

    def round_at(sx, sy, d, c):
        u = (sx * math.cos(math.radians(c)), sy * math.sin(math.radians(c)))
        return (CX + sx * CX + u[0] * (CY + d), CY + u[1] * (CY + d)), (-u[0], -u[1])

    d, c, z0, hw, h = OVAL["tunnels"]
    region("doorWide", 2 * hw - 0.2, h - 0.2, "lower")
    region("door", 2 * OVAL["ways"][3] - 0.2, OVAL["ways"][4] - 0.2, "lower")
    D, cs, z2, hw2, h2 = OVAL["ways"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            lit(*round_at(sx, sy, d, c), z0, hw, h, "doorWide")
            for c2 in cs:
                lit(*round_at(sx, sy, D, c2), z2, hw2, h2, "door")
    lit(*round_at(1, 1, D, 0.0), z2, hw2, h2, "door")
    for sy in (-1, 1):
        lit((CX, CY + sy * (CY + D)), (0, -sy), z2, hw2, h2, "door")
    return None, zr


# FedExForum's own (STYLE=cushion), of 2017: one screen 16.5 ft tall right round
# a square with bowed sides and round corners (156 ft round, the maker's
# figures), a picture on each side and a column at each corner; the building's
# name standing over it on every side; open under, black inside, two more
# screens in there leaning down at the seats along the sides, its lamps round
# its foot. Over the bowl's four corners a big one each (20 x 37.5 ft). Lit
# boards on the right end's black walls and over the box between them, on the
# wall behind the left end's deck, over its way out to the floor. Where it
# hangs: fitted at once to three photos of a game there whose cameras are
# solved from the court's lines, 2026-12-23.
CUSHION = {
    "ring": (20.75, 21.0, 4.6),
    "z": (39.2, 56.1),
    "column": 2,  # how many of a side's twelve pieces its corners' columns take, each end
    "name": (9.9, 3.0, 56.7),  # half as wide, as tall, its foot
    "in": (2.4, 53.6),  # its inner wall: how far in, the ceiling in it
    # (The two inside: half as wide, how far from the middle at the foot and at
    # the top, foot, top.)
    "under": (7.3, 13.2, 17.6, 41.0, 50.6),
    # (The bowl's corners': its middle, half as wide, foot, top.)
    "corner": ((144.4, 83.2), 18.75, 84.2, 104.2),
    # (The walls': the middle of each, how it faces, half as wide, foot, tall.)
    "wall": (
        *(((138.0, 25.0 + s * 40.6), (-0.86, -0.5 * s), 4.6, 12.2, 3.2) for s in (-1, 1)),
        ((198.2, 25.0), (-1.0, 0.0), 14.0, 45.2, 3.4),
        *(((-83.6, 25.0 + s * 19.0), (1.0, 0.0), 11.6, 32.8, 4.1) for s in (-1, 1)),
        *(((-82.2, 25.0 + s * 48.6), (0.866, -0.5 * s), 9.6, 32.6, 4.1) for s in (-1, 1)),
    ),
    "up": 112.0,
}


def build_cushion():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    shape = CUSHION["ring"]
    a, b, p = shape
    z0, z1 = CUSHION["z"]
    M = (12, 12)
    ring, starts = oval_ring(M=M, shape=shape)
    n = len(ring)
    c = CUSHION["column"]
    # (A corner's column: the end of one side and the start of the next.)
    sk = ["cornerMain" if min((i - s) % n for s in starts) < c or min((s - 1 - i) % n for s in starts) < c else "mainLong" for i in range(n)]
    # (Turned so that no column is cut at the outline's start.)
    ring, sk = ring[c:] + ring[:c], sk[c:] + sk[:c]
    screens_of(ring, sk, z1 - z0 - 0.1, "main")
    level(ring, ring, z0, z1, sk, lip=0.05, cap_top=False, cap_bottom=False)
    bi, zc = CUSHION["in"]
    turn = lambda k: (lambda r: r[c:] + r[:c])(oval_ring(k, M=M, shape=shape)[0])
    inn, lip_ = turn(bi), turn(0.5)
    for i in range(n):
        j = (i + 1) % n
        o = (*outward(ring[i], ring[j]), 0)
        inw = (-o[0], -o[1], 0)
        q = lambda f, za, g, zb: [(*f[i], za), (*f[j], za), (*g[j], zb), (*g[i], zb)]
        # (Its foot, in under it; the black wall inside; its top, a pale rim.)
        face(q(ring, z0, inn, z0 + 0.4), "housing", (0, 0, -1))
        face(q(inn, z0 + 0.4, inn, zc), "grille", inw)
        face(q(ring, z1, lip_, z1 + 0.25), "steel", (0, 0, 1))
        face(q(lip_, z1 + 0.25, lip_, zc), "housing", inw)
    face([(*q, zc) for q in inn], "grille", (0, 0, -1))
    face([(*q, zc) for q in lip_], "deck", (0, 0, 1))
    # The two inside, leaning down at the seats across the floor from them.
    hw, f0, f1, u0, u1 = CUSHION["under"]
    region("inner", 2 * hw, math.hypot(f1 - f0, u1 - u0), "main", px=14)
    for s in (-1, 1):
        lo, hi = (CY + s * f1, u0), (CY + s * f0, u1)
        L = lambda e: [(CX - s * t * hw, e[0], e[1]) for t in (-1, 1)]
        panel(L(lo), L(hi), "inner", (0, -s), lip=0.2, thick=0.6)
    # Its lamps, round the foot; the trusses across its top.
    for k in range(12):
        x, y = inn[k * n // 12]
        box((x - 0.55, y - 0.55, z0 - 1.5), (x + 0.55, y + 0.55, z0 + 0.4), "cabinet")
    for d in (-11.0, 11.0):
        box((CX - a + 2.6, CY + d - 0.35, zc + 0.6), (CX + a - 2.6, CY + d + 0.35, zc + 1.3), "cabinet")
        box((CX + d - 0.35, CY - b + 2.6, zc + 0.6), (CX + d + 0.35, CY + b - 2.6, zc + 1.3), "cabinet")
    # The name on every side, its letters standing free.
    hn, h, zn = CUSHION["name"]
    region("name", 2 * hn, h, "name")
    for o in ways:
        d = b if o[1] else a
        L = [(CX + o[0] * (d - 0.7) + o[1] * t * hn, CY + o[1] * (d - 0.7) - o[0] * t * hn) for t in (-1, 1)]
        letters([(*q, zn) for q in L], [(*q, zn + h) for q in L], "name", o)
        for t in (-0.6, 0.0, 0.6):
            x, y = L[0][0] + (L[1][0] - L[0][0]) * (0.5 + t / 2), L[0][1] + (L[1][1] - L[0][1]) * (0.5 + t / 2)
            rod((x - o[0] * 0.3, y - o[1] * 0.3, zc), (x - o[0] * 0.3, y - o[1] * 0.3, zn + h * 0.7), 0.1, "steel", 4)
    up = CUSHION["up"]
    for x in (-11.0, 11.0):
        for y in (-11.0, 11.0):
            rod((CX + x, CY + y, zc), (CX + x * 0.8, CY + y * 0.8, up), 0.12, "cable", 4)
    box((CX - 0.3, CY - 0.3, zc), (CX + 0.3, CY + 0.3, up), "cabinet")
    # Over the bowl's corners.
    (cx, cy), hw, za, zb = CUSHION["corner"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            m, o = (CX + sx * cx, CY + sy * cy), (-0.866 * sx, -0.5 * sy)
            L = [(m[0] + o[1] * hw * t, m[1] - o[0] * hw * t) for t in (-1, 1)]
            panel([(*q, za) for q in L], [(*q, zb) for q in L], "mainLong", o, lip=0.4, thick=1.4)
            for t in (-0.6, 0.6):
                x, y = m[0] + o[1] * hw * t - o[0] * 0.8, m[1] - o[0] * hw * t - o[1] * 0.8
                rod((x, y, zb), (x, y, zb + 9.0), 0.12, "cable", 4)
    # The lit boards on the walls.
    region("doorWide", 24.0, 4.0, "lower")
    region("door", 9.0, 3.0, "lower")
    for (x, y), o, hw, z, h in CUSHION["wall"]:
        o = norm2(*o)
        L = [(x + o[1] * hw * t, y - o[0] * hw * t) for t in (-1, 1)]
        panel([(*q, z) for q in L], [(*q, z + h) for q in L], "door" if hw < 6 else "doorWide", o, lip=0.12, thick=0.5)
    return None, z0


# Moda Center's own (STYLE=bulge), new in 2025: four big screens, each bowed out
# a little and sharp where it meets the next, the score along the foot of each;
# the building's name in standing letters over them on a black head; a ring of
# screen round in under them, lamps along its foot, and inside it four more
# leaning in over the floor. Round the bowl: one bent along the wall over each
# of its corners, and across each end a long low one. Its sizes: its maker's
# own drawing, that camera solved from the court's lines, and the square feet
# they give; the rest off this season's photos, 2026-12-23.
BULGE = {
    "half": (12.8, 1.0),  # to its corners, how much further at a side's middle
    "z": (45.2, 49.3, 64.0),  # the score's foot, the picture's, its top
    "head": (0.5, 68.8),  # how far in, its top
    "name": (10.9, 4.4, 64.3),  # half as wide, as tall, its foot
    "ring": (12.2, 12.2, 5.0),
    "ring_z": (40.0, 44.3),
    # (The four inside: half as wide, how far from the middle at the top and at
    # the foot, foot, top.)
    "under": (6.5, 5.6, 10.4, 35.8, 41.0),
    # (The bowl's: along its wall, from the middle of the floor; foot, top.)
    "corner": (((170.6, 73.7), (163.5, 86.0), (143.0, 106.5), (136.8, 110.0)), 78.8, 102.8),
    "end": (((186.6, 31.6),), ((186.6, 32.4), (179.6, 58.2), (174.8, 66.5)), 91.6, 101.5),
    "up": 108.0,
}


def build_bulge():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    a, more = BULGE["half"]
    M = 8
    side = lambda o, d, m: [(CX + o[0] * (d + more * (1 - t * t)) + o[1] * t * d, CY + o[1] * (d + more * (1 - t * t)) - o[0] * t * d) for t in (-1 + 2 * i / m for i in range(m + 1))]
    ring = [p for o in ways for p in side(o, a, M)[:-1]]
    n = len(ring)
    z0, zs, z1 = BULGE["z"]
    for reg, kind, za, zb in (("barLong", "bar", z0, zs), ("mainLong", "main", zs, z1)):
        sk = [reg] * n
        screens_of(ring, sk, zb - za - 0.1, kind, repeat=4)
        level(ring, ring, za, zb, sk, lip=0.05, cap_top=False, cap_bottom=False, repeat=4)
    # Its head, the name standing out in front of it.
    back, zh = BULGE["head"]
    head = inset(ring, back)
    face([(*p, zh) for p in head], "deck", (0, 0, 1))
    for i in range(n):
        j = (i + 1) % n
        o = (*outward(ring[i], ring[j]), 0)
        face([(*ring[i], z1), (*ring[j], z1), (*head[j], z1 + 0.1), (*head[i], z1 + 0.1)], "housing", (0, 0, 1))
        face([(*head[i], z1 + 0.1), (*head[j], z1 + 0.1), (*head[j], zh), (*head[i], zh)], "housing", o)
    hn, h, zn = BULGE["name"]
    region("name", 2 * hn, h, "name")
    for o in ways:
        L = [(CX + o[0] * d + o[1] * t * hn, CY + o[1] * d - o[0] * t * hn) for t in (-1, -0.5, 0, 0.5, 1) for d in (a - 0.1 + more * (1 - (t * hn / a) ** 2),)]
        letters([(*q, zn) for q in L], [(*q, zn + h) for q in L], "name", o)
    # The ring under them, open inside.
    ra, rb = BULGE["ring_z"]
    R = 10
    turn = lambda k: oval_ring(k, M=(R, R), shape=BULGE["ring"])[0]
    out, inn = turn(0), turn(1.4)
    m = len(out)
    sk = ["lower"] * m
    screens_of(out, sk, rb - ra - 0.2, "lower", repeat=4)
    level(out, out, ra, rb, sk, lip=0.1, cap_top=False, cap_bottom=False, repeat=4)
    face([(*p, z0) for p in ring], "housing", (0, 0, -1))
    zc = z0 - 0.1
    for i in range(m):
        j = (i + 1) % m
        o = (*outward(out[i], out[j]), 0)
        face([(*out[i], rb), (*out[j], rb), (*out[j], zc), (*out[i], zc)], "housing", o)
        face([(*out[i], ra), (*out[j], ra), (*inn[j], ra), (*inn[i], ra)], "housing", (0, 0, -1))
        face([(*inn[i], ra), (*inn[j], ra), (*inn[j], zc), (*inn[i], zc)], "grille", (-o[0], -o[1], 0))
    # Its lamps, round the foot.
    for k in range(16):
        x, y = inn[k * m // 16]
        x, y = CX + (x - CX) * 1.04, CY + (y - CY) * 1.04
        box((x - 0.4, y - 0.4, ra - 1.3), (x + 0.4, y + 0.4, ra), "cabinet")
    # The four inside, each leaning in over the floor.
    hw, f0, f1, u0, u1 = BULGE["under"]
    region("inner", 2 * hw, math.hypot(f1 - f0, u1 - u0), "main", px=14)
    for o in ways:
        at = lambda t, d, z: (CX + o[0] * d - o[1] * t * hw, CY + o[1] * d + o[0] * t * hw, z)
        panel([at(t, f1, u0) for t in (-1, 1)], [at(t, f0, u1) for t in (-1, 1)], "inner", (-o[0], -o[1]), lip=0.15, thick=0.5)
        for t in (-0.6, 0.6):
            rod(at(t, f0 + 0.3, u1), at(t, f0 + 0.3, zc), 0.1, "steel", 4)
            rod(at(t, f1 + 0.3, u0 + 0.3), at(t, f1 + 0.3, zc), 0.1, "steel", 4)
    up = BULGE["up"]
    for x in (-9.0, 9.0):
        for y in (-9.0, 9.0):
            rod((CX + x, CY + y, zh), (CX + x, CY + y, up), 0.12, "cable", 4)
    # Along the bowl's wall. (Left to right from in front of each.)
    def wall(line, za, zb, reg, lip):
        d = facing_floor((line[0], line[-1]))
        if (line[-1][0] - line[0][0]) * -d[1] + (line[-1][1] - line[0][1]) * d[0] > 0:
            line = line[::-1]
        panel([(*q, za) for q in line], [(*q, zb) for q in line], reg, d, lip=lip, thick=1.0)

    pts, za, zb = BULGE["corner"]
    (ex, ey), = BULGE["end"][0]
    wing, wa, wb = BULGE["end"][1:]
    ln = lambda q: sum(math.dist(*e) for e in zip(q, q[1:]))
    region("mainEnd", ln(pts) - 0.6, zb - za - 0.6, "main", px=14)
    region("door", ln(wing) - 0.3, wb - wa - 0.3, "lower", px=14)
    for sx in (-1, 1):
        for sy in (-1, 1):
            wall([(CX + sx * x, CY + sy * y) for x, y in pts], za, zb, "mainEnd", 0.3)
            wall([(CX + sx * x, CY + sy * y) for x, y in wing], wa, wb, "door", 0.15)
        wall([(CX + sx * ex, CY + s * ey) for s in (-1, 1)], wa, wb, "barLong", 0.15)
    return None, ra - 1.3


# Capital One Arena's own (STYLE=tiers), of 2019: four rings of screen one
# under another, each further in than the one over it - the building's name
# round the top one, the picture, the score, a round one under them - open in
# the middle, more screen round the inside of that; square with their corners
# cut off, screens on those too. Over each of the bowl's corners a big flat one
# facing the floor. Its sizes: fitted at once to seven views from the team's own
# seat tour, whose seats' places are known to a tenth of a foot, 2026-12-23
# (the speakers off three real photos); its heights as it hangs let out for a
# game, off a photo of one solved from the court's lines, 2026-12-24.
TIERS = {
    # (How far out its sides are, how much its corners take off, foot, top.)
    "name": (25.6, 7.7, 79.0, 85.0),
    "main": (23.0, 9.5, 58.2, 79.0),
    "bar": (19.9, 8.2, 46.2, 58.2),
    "round": (18.1, 40.1, 46.2),  # how far round, foot, top
    "in": (16.2, 40.4, 44.9),  # the inside's
    # (The corners': their middle from the floor's, half as wide, foot, top.)
    "corner": (114.4, 90.35, 25.5, 83.4, 99.7),
    "up": 102.0,
}


def build_tiers():
    foot = lambda k: box_foot(2 * TIERS[k][0], 2 * TIERS[k][0], TIERS[k][1])
    tiers = [foot(k) for k in ("name", "main", "bar")]
    n = len(tiers[0])
    half = lambda k: (TIERS[k][0] - TIERS[k][1], TIERS[k][1] * math.sqrt(2))
    # (Each side its own picture; the ones on the cut corners, the team's.)
    for ft, k, long, corner, kind in ((tiers[1], "main", "mainLong", "sideWrap", "main"), (tiers[2], "bar", "barLong", "crest", "bar")):
        z0, z1 = TIERS[k][2:]
        sk = skins_for(ft, long, long, corner)
        a, c = half(k)
        region(long, 2 * a, z1 - z0, kind)
        region(corner, c, z1 - z0, kind, 10)
        level(ft, ft, z0, z1, sk, lip=0.08, cap_top=False, cap_bottom=False)
    # The top one: the name over each side, its band run on round the corners.
    z0, z1 = TIERS["name"][2:]
    a, c = half("name")
    region("name", 2 * a, z1 - z0, "name")
    level(tiers[0], tiers[0], z0, z1, skins_for(tiers[0], "name", "name", None), lip=0.08, cap_top=False, cap_bottom=False)
    # The ledges under each, in to the one below it.
    N = 32
    r, zf, zt = TIERS["round"]
    ri, zi, zc = TIERS["in"]
    ring = lambda q: [(CX + q * math.sin(2 * math.pi * (i - 2) / N), CY + q * math.cos(2 * math.pi * (i - 2) / N)) for i in range(N)]
    for up, lo in zip(tiers, tiers[1:]):
        z = TIERS["name"][2] if up is tiers[0] else TIERS["main"][2]
        for i in range(n):
            j = (i + 1) % n
            face([(*up[i], z), (*up[j], z), (*lo[j], z), (*lo[i], z)], "housing", (0, 0, -1))
    face([(*p, TIERS["bar"][2]) for p in tiers[2]], "housing", (0, 0, -1))
    # The round one: four pictures round it, the same inside.
    out, rim, hole = ring(r), ring(r - 0.9), ring(ri)
    region("lower", 2 * math.pi * r / 4, zt - zf, "lower")
    level(out, out, zf, zt, ["lower"] * N, lip=0.1, cap_top=False, cap_bottom=False, repeat=4)
    region("inner", 2 * math.pi * ri / 4, zc - zi, "main", 9)
    for i in range(N):
        j = (i + 1) % N
        face([(*out[i], zf), (*out[j], zf), (*rim[j], zf - 0.4), (*rim[i], zf - 0.4)], "housing", (0, 0, -1))
        face([(*rim[i], zf - 0.4), (*rim[j], zf - 0.4), (*hole[j], zi), (*hole[i], zi)], "trim", (0, 0, -1))
        o = outward(hole[i], hole[j])
        u = lambda t: 1 - t / 8
        SIDES.append((face([(*hole[i], zi), (*hole[j], zi), (*hole[j], zc), (*hole[i], zc)], "screen", (-o[0], -o[1], 0), uvs=[(u(i % 8), 1), (u(i % 8 + 1), 1), (u(i % 8 + 1), 0), (u(i % 8), 0)]), "inner"))
    face([(*p, zc) for p in hole], "deck", (0, 0, -1))
    # Its top, what it hangs from.
    face([(*p, TIERS["name"][3]) for p in tiers[0]], "deck", (0, 0, 1))
    top, up = TIERS["name"][3], TIERS["up"]
    truss(box_foot(34, 34), top + 1.0, 2.6, "trim")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 13.0, CY + sy * 13.0
            box((x - 1.0, y - 1.0, top), (x + 1.0, y + 1.0, top + 2.2), "cabinet")
            rod((x, y, top + 2.2), (x, y, up), 0.12, "cable", 4)
    # Two rows of speakers off each corner of it, one to the side, one to the
    # end.
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x, y, o in ((30.0, 34.0, (0, sy)), (36.0, 26.0, (sx, 0))):
                speaker(CX + sx * x, CY + sy * y, 92.5, boxes=9, w=4.4, h=1.35, d=2.4, up=up, curl=(0.0, 0.9), face_to=o)
    # Over the bowl's corners, the frames behind them bare.
    x, y, hw, za, zb = TIERS["corner"]
    region("barRound", 2 * hw - 0.4, zb - za - 0.4, "bar", px=11.4)
    ex, ey = norm2(19.6, -16.35)
    for sx in (-1, 1):
        for sy in (-1, 1):
            o = (-sx * abs(ey), -sy * abs(ex))
            at = lambda t, back=0.0: (CX + sx * x - o[1] * -t * hw - o[0] * back, CY + sy * y + o[0] * -t * hw - o[1] * back)
            line = lambda z: [(*at(t), z) for t in (-1, 1)]
            panel(line(za), line(zb), "barRound", o, lip=0.2, thick=1.2)
            for t in (-0.96, -0.32, 0.32, 0.96):
                p, q = at(t, 1.4), at(t, 4.0)
                rod((*q, za + 0.5), (*q, zb - 0.5), 0.14, "steel", 4)
                for z in (za + 0.5, (za + zb) / 2, zb - 0.5):
                    rod((*p, z), (*q, z), 0.1, "steel", 4)
                rod((*q, zb - 0.5), (*q, up), 0.1, "cable", 4)
            for z in (za + 0.5, (za + zb) / 2, zb - 0.5):
                rod((*at(-0.96, 4.0), z), (*at(0.96, 4.0), z), 0.14, "steel", 4)
    return None, zf - 0.4


# The Delta Center's own (STYLE=lantern), of 2025: eight sides, wider along the
# court than across, all leaning in at their feet: a big screen along each side
# and a smaller one at each end, a narrow one across each corner; under each
# big one the building's name on a plate; under it all, four small screens on
# white arms tipped down toward the floor. Every size from three real photos
# whose cameras are solved from the court's or the rink's lines, 2026-12-23,
# 4.5 ft lower for basketball, as in the one of the building set up for it. The
# real one's screens are LED right up to thin black frames.
LANTERN = {
    # (Half how wide, how far out at its foot and its top, foot, top.)
    "side": (21.2, 18.4, 21.1, 44.6, 70.2),
    "end": (13.3, 30.9, 33.9, 48.2, 68.8),
    # (The body's edges behind them: a side's, an end's half width.)
    "edge": (22.6, 14.5),
    # (The names: half how wide, how far out, foot, top.)
    "name": {"side": (8.4, 19.0, 41.0, 43.0), "end": (8.0, 31.7, 43.9, 45.9)},
    # (The small ones: half how wide, how far out at foot and top, foot, top.)
    "low": {"side": (6.5, 17.0, 13.6, 40.8, 48.6), "end": (6.1, 23.6, 21.2, 42.6, 48.6)},
    # (A corner's: its middle, half as wide, foot, top.)
    "corner": ((137.0, 116.5), 30.7, 101.0, 110.2),
    "up": 112.0,
}


def build_lantern():
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    key = lambda o: "side" if o[1] else "end"

    def at(o, u, d, z):
        # So far to the right of a way's middle as read from in front of it, out.
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    def lean(o, z):
        _, d0, d1, z0, z1 = LANTERN[key(o)]
        return d0 + (d1 - d0) * (z - z0) / (z1 - z0)

    # The body: all eight sides from the same foot to the same top.
    z0, z1 = LANTERN["side"][3], 71.0
    # (Its foot higher at the ends than along the sides.)
    foot = {"side": z0, "end": LANTERN["end"][3] - 0.7}
    ring = lambda z, back: [at(o, k * LANTERN["edge"][0 if o[1] else 1], lean(o, max(z, foot[key(o)])) - back, max(z, foot[key(o)])) for o in ways for k in (-1, 1)]
    for o in ways:
        w, d0, d1, za, zb = LANTERN[key(o)]
        reg = "mainLong" if o[1] else "mainEnd"
        panel([at(o, -w, d0, za), at(o, w, d0, za)], [at(o, -w, d1, zb), at(o, w, d1, zb)], reg, o, lip=1.0, thick=1.2)
        # The name's plate under it, on two arms.
        w, d, za, zb = LANTERN["name"][key(o)]
        region("name", 2 * w - 0.3, zb - za - 0.3, "name")
        panel([at(o, -w, d, za), at(o, w, d, za)], [at(o, -w, d, zb), at(o, w, d, zb)], "name", o, lip=0.15, thick=0.5)
        for u in (-0.7, 0.7):
            rod(at(o, u * w, d - 0.3, zb), at(o, u * w, d - 0.8, LANTERN[key(o)][3] + 0.3), 0.12, "truss", 4)
        # The small one under it, tipped in: its picture seen from the floor.
        w, d0, d1, za, zb = LANTERN["low"][key(o)]
        # (From in front of it left is the other way round.)
        panel([at(o, w, d0, za), at(o, -w, d0, za)], [at(o, w, d1, zb), at(o, -w, d1, zb)], "belly", (-o[0], -o[1]), lip=0.15, thick=0.5)
        for u in (-1, 1):
            rod(at(o, u * (w + 0.5), d0 + 0.4, za), at(o, u * (w + 0.5), d1 + 0.4, zb), 0.2, "truss", 4)
            rod(at(o, u * (w + 0.5), d0 + 0.4, za), at(o, u * (w + 4.0), LANTERN[key(o)][1] - 1.4, LANTERN[key(o)][3] + 0.6), 0.2, "truss", 4)
    lo, hi = ring(z0, 1.1), ring(z1, 1.1)
    n = len(lo)
    region("cornerMain", 7.0, 21.0, "main", px=15)
    for i in range(n):
        j = (i + 1) % n
        o = norm2((lo[i][0] + lo[j][0]) / 2 - CX, (lo[i][1] + lo[j][1]) / 2 - CY)
        if i % 2:
            # (Across a corner: its narrow screen, in the body's own side.)
            mix = lambda a, b, t: tuple(p + (q - p) * t for p, q in zip(a, b))
            f = lambda u, v: mix(mix(lo[i], lo[j], u), mix(hi[i], hi[j], u), v)
            out = outward(lo[i], lo[j])
            panel([f(0.14, 0.09), f(0.86, 0.09)], [f(0.14, 0.95), f(0.86, 0.95)], "cornerMain", out, lip=0.15, thick=0.3)
            face([lo[i], lo[j], hi[j], hi[i]], "housing", (*out, 0))
        else:
            face([lo[i], lo[j], hi[j], hi[i]], "housing", (*ways[i // 2], 0))
    face(hi, "deck", (0, 0, 1))
    # Its underside: dark, up inside.
    inner = [(CX + (x - CX) * 0.82, CY + (y - CY) * 0.76, z0 + 5.5) for x, y, _ in lo]
    for i in range(n):
        j = (i + 1) % n
        face([lo[i], lo[j], inner[j], inner[i]], "trim", (0, 0, -1))
    face(inner, "grille", (0, 0, -1))
    # What it hangs from, the lines of speakers round it, a truss of lamps along
    # each side of the floor.
    up = LANTERN["up"]
    truss(box_foot(40.0, 26.0), z1 + 0.8, 3.2, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * 17.0, CY + sy * 11.0, z1), (CX + sx * 17.0, CY + sy * 11.0, up), 0.12, "cable", 4)
            for x, y in ((14.0, 25.0), (34.0, 11.0)):
                speaker(CX + sx * x, CY + sy * y, 97.0, boxes=10, w=3.6, h=1.7, d=2.2, up=up, curl=(0.5, 0.8))
    for sy in (-1, 1):
        y, n = CY + sy * 37.0, 26
        for z in (96.0, 97.7):
            rod((CX - 52.0, y, z), (CX + 52.0, y, z), 0.14, "plate", 4)
        for i in range(n):
            a, b = CX - 52.0 + 4.0 * i, CX - 52.0 + 4.0 * (i + 1)
            rod((a, y, 97.7 if i % 2 else 96.0), (b, y, 96.0 if i % 2 else 97.7), 0.08, "plate", 3)
        for x in (-44.0, -15.0, 15.0, 44.0):
            rod((CX + x, CY + sy * 37.0, 97.7), (CX + x, CY + sy * 37.0, up), 0.05, "cable", 4)
    # Over the bowl's corners: a long one, the home team's on each side of it.
    (x, y), hw, za, zb = LANTERN["corner"]
    region("barRound", 32.0, zb - za - 0.8, "bar")
    region("crest", 13.6, zb - za - 0.8, "bar", px=10)
    s = math.sqrt(0.5)
    for sx in (-1, 1):
        for sy in (-1, 1):
            o = (-sx * s, -sy * s)
            p = lambda t, z, back=0.0: (CX + sx * x + o[1] * t - o[0] * back, CY + sy * y - o[0] * t - o[1] * back, z)
            tilt = lambda z: 1.0 * (zb - z) / (zb - za)
            for a, b, reg in ((-hw, -hw + 14.4, "crest"), (-hw + 14.4, hw - 14.4, "barRound"), (hw - 14.4, hw, "crest")):
                panel([p(a, za, tilt(za)), p(b, za, tilt(za))], [p(a, zb), p(b, zb)], reg, o, lip=0.4, thick=1.4)
            for t in (-0.8, -0.25, 0.25, 0.8):
                rod(p(t * hw, zb, 0.8), p(t * hw, up + 8.0, 0.8), 0.1, "cable", 4)
    return None, z0


def facing_floor(line):
    """Which way a board through two points faces to face the floor's middle."""
    (x0, y0), (x1, y1) = line
    d = norm2(y1 - y0, x0 - x1)
    return d if d[0] * (CX - x0) + d[1] * (CY - y0) > 0 else (-d[0], -d[1])


# Intuit Dome's own (STYLE=egg), of 2024: a ring hung round the whole floor, an
# egg seen from above, its broader end toward the Wall: a screen 28 ft tall
# right round its outside (661 ft) and one 32 ft tall round its inside (623),
# the maker's figures. A black valance curves in under the outside one with the
# building's name on it, at the right end and at the left's two corners; its
# lamps hang under the rim between the two. Its outline off the team's own seat
# tour, its size and height from a game photo whose camera is solved from the
# court, the stands and the ways in: 2026-12-23. Its screens show the game and
# a picture beside it in turn, as many times round as they do there: eight
# outside, four inside.
EGG = {
    # (The inside screen's line: feet from the middle of the floor along the
    # court and across it, every 15 degrees from the right end's middle round
    # to the left's; alike near and far.)
    "line": ((109.2, 0.0), (99.9, 27.1), (81.5, 47.8), (59.4, 60.5), (38.3, 68.0), (18.5, 72.2), (-0.7, 74.1), (-20.4, 74.0), (-41.2, 70.8), (-66.3, 66.1), (-92.7, 53.5), (-118.4, 31.7), (-129.9, 0.0)),
    "out": 5.9,  # how far out from it the outside one is
    "zOut": (71.2, 99.2),
    "zIn": (67.3, 99.3),
    "valance": ((5.9, 71.2), (5.3, 69.4), (3.8, 67.9), (0.25, 67.35)),
    "outside": (8, (("mainLong", 5), ("topSide", 3), ("mainLong", 5), ("crest", 3))),
    "inside": (4, (("inner", 7), ("topSide", 3), ("crest", 3))),
    # (The name: where round it, as so much of its length from the right end's
    # middle; half as wide, foot, tall.)
    "name": ((0.0, 0.396, 0.604), 10.6, 68.25, 2.85),
    "lamps": 44,
    "up": 128.0,
}


def egg_line(out, counts, start=0.0):
    """Its line, so far out: round from `start` (a share of its length on from
    the right end's middle, on toward the near side) in sides so long: counts
    [(feet in all, how many), ...] shares of its length."""
    pts = [*EGG["line"], *((x, -y) for x, y in EGG["line"][-2:0:-1])]
    n = len(pts)
    fine = []
    for i in range(n):
        a, b, c, d = (pts[(i + k) % n] for k in (-1, 0, 1, 2))
        for j in range(24):
            t = j / 24
            fine.append(tuple(0.5 * (2 * b[k] + (c[k] - a[k]) * t + (2 * a[k] - 5 * b[k] + 4 * c[k] - d[k]) * t * t + (3 * b[k] - a[k] - 3 * c[k] + d[k]) * t**3) for k in (0, 1)))
    m = len(fine)
    if out:
        far = []
        for i in range(m):
            nx, ny = norm2(fine[(i + 1) % m][1] - fine[i - 1][1], fine[i - 1][0] - fine[(i + 1) % m][0])
            far.append((fine[i][0] + nx * out, fine[i][1] + ny * out))
        fine = far
    run = [0.0]
    for i in range(m):
        run.append(run[-1] + math.dist(fine[i], fine[(i + 1) % m]))
    L = run[-1]
    whole = sum(w for w, _ in counts)
    at = start
    res = []
    for w, k in counts:
        for j in range(k):
            t = ((at + w / whole * j / k) % 1.0) * L
            i = max(j_ for j_ in range(m) if run[j_] <= t)
            f = (t - run[i]) / (run[i + 1] - run[i])
            a, b = fine[i], fine[(i + 1) % m]
            res.append((CX + a[0] + (b[0] - a[0]) * f, CY + a[1] + (b[1] - a[1]) * f))
        at += w / whole
    return res, L


def build_egg():
    # (How long each picture is, in feet of the real one's rings.)
    FT = {"mainLong": 53.0, "topSide": 30.0, "crest": 30.0, "inner": 87.0}
    n, seq = EGG["outside"]
    counts = [(FT[k], m) for k, m in seq] * (n // 2)
    whole = sum(w for w, _ in counts)
    # (The first of them over the right end's middle.)
    ring, _ = egg_line(EGG["out"], counts, -FT["mainLong"] / 2 / whole)
    skins = [k for k, m in seq for _ in range(m)] * (n // 2)
    # (Read the other way round, as every outline here is: near side first,
    # left to right.)
    turn = lambda r: [r[0], *r[:0:-1]]
    z0, z1 = EGG["zOut"]
    lo, sk = turn(ring), skins[::-1]
    for k in ("topSide", "crest"):
        region(k, FT[k] - 0.4, z1 - z0 - 0.1, "main", px=10)
    screens_of(lo, sk, z1 - z0 - 0.1, "main")
    level(lo, lo, z0, z1, sk, lip=0.05, cap_top=False, cap_bottom=False)
    n2, seq2 = EGG["inside"]
    counts2 = [(FT[k], m) for k, m in seq2] * n2
    whole2 = sum(w for w, _ in counts2)
    inn, _ = egg_line(0.0, counts2, -FT["inner"] / 2 / whole2)
    y0, y1 = EGG["zIn"]
    sk2 = [k for k, m in seq2 for _ in range(m)] * n2
    screens_of(inn, sk2, y1 - y0 - 0.1, "main", px=8.6)
    level(inn, inn, y0, y1, sk2, lip=0.05, cap_top=False, cap_bottom=False)
    # The valance, the rim under it, the walk along its top.
    even = [(1.0, 56)]
    line_ = [(turn(egg_line(o, even)[0]), z) for o, z in EGG["valance"]]
    top = [(turn(egg_line(o, even)[0]), z) for o, z in ((EGG["out"], z1), (EGG["out"] - 0.8, z1 + 0.5), (0.0, y1 + 0.4))]
    for rows, mats in ((line_, ("housing", "housing", "grille")), (top, ("housing", "deck"))):
        for (p, za), (q, zb), mat in zip(rows, rows[1:], mats):
            for i in range(56):
                j = (i + 1) % 56
                ox, oy = outward(p[i], p[j])
                face([(*p[i], za), (*p[j], za), (*q[j], zb), (*q[i], zb)], mat, (0, 0, -1) if mat == "grille" else (0, 0, 1) if mat == "deck" else (ox, oy, -0.4 if rows is line_ else 0.6))
    # Its lamps under the rim, what it hangs from.
    lamps, _ = egg_line(2.0, [(1.0, EGG["lamps"])], 0.01)
    for x, y in lamps:
        box((x - 0.55, y - 0.55, 65.9), (x + 0.55, y + 0.55, 67.5), "cabinet")
    hang, _ = egg_line(3.0, [(1.0, 20)], 0.025)
    for x, y in hang:
        rod((x, y, z1 + 0.4), (x, y, EGG["up"]), 0.14, "cable", 4)
    # The name.
    at, hw, zn, h = EGG["name"]
    region("name", 2 * hw, h, "name")
    for a in at:
        _, L = egg_line(EGG["out"] + 0.12, [(1.0, 4)])
        pts = [egg_line(EGG["out"] + 0.12, [(1.0, 1)], a + t * hw / L)[0][0] for t in (1, 0.5, 0, -0.5, -1)]
        out = norm2(-(pts[-1][1] - pts[0][1]), pts[-1][0] - pts[0][0])
        letters([(*p, zn) for p in pts], [(*p, zn + h) for p in pts], "name", out)
    return None, 65.9


def build_tower():
    top = box_foot(24.2, 24.2, 0.7)
    ring = box_foot(27.5, 27.5, 2.4)
    main = box_foot(26.4, 21, 1.1)
    zl, z0, z1, z2, z3, z4 = 37.0, 38.5, 52.6, 55.9, 68.4, 70.0
    lower = box_foot(24.9, 19.4, 0.9)
    sk = ["lower"] * len(lower)
    screens_of(lower, sk, z0 - zl - 2 * 0.2, "lower")
    level(lower, lower, zl, z0, sk, belly="belly", lip=0.2)
    ms = skins_for(main, "mainLong", "mainEnd", None)
    screens_of(main, ms, z1 - z0 - 2 * LIP, "main")
    level(main, main, z0, z1, ms, cap_bottom=False)
    rs = skins_for(ring, "barLong", "barEnd", "cornerBar")
    screens_of(ring, rs, z2 - z1 - 2 * LIP, "bar")
    level(ring, ring, z1, z2, rs, top="deck")
    ts = ["topSide" if facing(top, i) != "corner" else None for i in range(len(top))]
    region("topSide", 24.2 - 1.4 - 2 * RECESS, z3 - z2 - 2 * LIP, "top")
    level(top, top, z2, z3, ts, cap_bottom=False)
    crown = box_foot(17.6, 17.6, 1.6)
    level(crown, crown, z3, z4, [None] * len(crown), top="deck", cap_bottom=False)
    deck(crown, z4)
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 16.1, CY + sy * 16.1, z3 - 0.5, boxes=6)
    return main, z0


def build_halo():
    main = box_foot(33, 23.1, 1.0)
    halo = round_foot(45, 34, 8.2, 6)
    trim = box_foot(30.2, 20.3, 0)
    crown = box_foot(26.4, 17.6, 0)
    zt, z0, z1, z2, z3 = 37.4, 38.7, 56.1, 61.8, 63.8
    ts = ["lower"] * len(trim)
    screens_of(trim, ts, z0 - zt - 2 * 0.18, "lower")
    level(trim, trim, zt, z0, ts, belly="belly", lip=0.18)
    ms = skins_for(main, "mainLong", "mainEnd", None)
    screens_of(main, ms, z1 - z0 - 2 * LIP, "main")
    level(main, main, z0, z1, ms, cap_top=False, cap_bottom=False)
    # The halo: one picture right round it (the score, again and again).
    # (Four times round: each a straight side and half of each corner by
    # it, centered on the side.)
    hs = ["barRound"] * len(halo)
    screens_of(halo, hs, z2 - z1 - 2 * LIP, "bar", 4, -3)
    level(halo, halo, z1, z2, hs, top="deck", repeat=4, offset=-3)
    level(crown, crown, z2, z3, [None] * len(crown), top="deck", cap_bottom=False)
    deck(crown, z3)
    truss(halo, z2 + 0.02)
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 19.2, CY + sy * 13.8, z1 - 0.1, boxes=5)
    return main, z0


def build_ring():
    wrap = oval_foot(44, 33, 40)
    over = oval_foot(39.6, 28.6, 40)
    under = oval_foot(40.2, 29.2, 40)
    crown = oval_foot(30.8, 19.8, 20)
    zu, z0, z1, z2, z3 = 37.4, 39.6, 57.6, 60.9, 62.7
    # (Each picture four times round, a quarter each centered on a side.)
    us = ["lower"] * len(under)
    screens_of(under, us, z0 - zu - 2 * 0.2, "lower", 2, -10)
    level(under, under, zu, z0, us, belly="belly", lip=0.2, repeat=2, offset=-10)
    ws = ["wrap"] * len(wrap)
    screens_of(wrap, ws, z1 - z0 - 2 * LIP, "main", 4, -5)
    level(wrap, wrap, z0, z1, ws, top="deck", repeat=4, offset=-5)
    os_ = ["barRound"] * len(over)
    screens_of(over, os_, z2 - z1 - 2 * LIP, "bar", 4, -5)
    level(over, over, z1, z2, os_, top="deck", cap_bottom=False, repeat=4, offset=-5)
    level(crown, crown, z2, z3, [None] * len(crown), top="deck", cap_bottom=False)
    deck(crown, z3)
    for a in (math.pi / 4, 3 * math.pi / 4, 5 * math.pi / 4, 7 * math.pi / 4):
        speaker(CX + 25.9 * math.cos(a), CY + 19.8 * math.sin(a), z3 + 3.0, boxes=6)
    return wrap, z0


def build_wide():
    main = bow_foot(46.2, 15.4, 2.0, 6)
    bar = bow_foot(46.9, 16.1, 2.0, 6)
    lower = bow_foot(42.9, 12.7, 1.6, 6)
    crown = box_foot(33, 8.8, 0)
    zl, z0, z1, z2, z3 = 37.4, 39.6, 56.5, 60.7, 62.7
    ls = ["lower"] * len(lower)
    screens_of(lower, ls, z0 - zl - 2 * 0.2, "lower")
    level(lower, lower, zl, z0, ls, belly="belly", lip=0.2)
    ms = skins_for(main, "mainLong", "mainEnd", "mainLong")
    # (The bowed sides read as one long picture: the ends their own.)
    ms = ["mainEnd" if facing(main, i) == "end" else "mainLong" for i in range(len(main))]
    screens_of(main, ms, z1 - z0 - 2 * LIP, "main")
    level(main, main, z0, z1, ms, cap_top=False, cap_bottom=False)
    bs = ["barEnd" if facing(bar, i) == "end" else "barLong" for i in range(len(bar))]
    screens_of(bar, bs, z2 - z1 - 2 * LIP, "bar")
    level(bar, bar, z1, z2, bs, top="deck")
    level(crown, crown, z2, z3, [None] * len(crown), top="deck", cap_bottom=False)
    deck(crown, z3)
    truss(bar, z2 + 0.02)
    for sx in (-1, 1):
        for sy in (-1, 1):
            speaker(CX + sx * 26.6, CY + sy * 6.0, z3 + 2.0, boxes=6)
    return main, z0


# ---- ONE BUILDING'S OWN (not hung over center court): Chaifetz Arena's
# four video boards, one hung over each corner of the bowl, facing center
# court (Alex's photos, arenas/college/4-bowl-chaifetz, 08: where each
# hangs and how big - 45 ft across, 14 high - found by fitting the camera
# to the court's lines). Each a flat box: the big screen, the score's strip
# under it (one LED face, as the real ones: the stats and sponsors are the
# game's to paint), black housing behind, two cables up to the roof steel.
CORNER_OUT = (46.3, 42.6)  # out past the baseline, out past the sideline
CORNER_Z = 41.4  # its middle
CORNER_W, CORNER_H, CORNER_D = 45.0, 14.0, 3.6
CORNER_BAR = 3.2  # the score's strip, along the bottom
CORNER_CABLE = 92.0


def corner_board(c, n, w, z0, z1, d, bar, lips=(0.22, 0.28)):
    """One screen by itself, facing n: its middle c on the plan, w wide, d deep,
    from z0 up to z1, the score's strip along its foot. Its foot's two front
    corners and the way it reads."""
    # (Read left to right from in front: its right, square to the way it
    # faces - see box_foot.)
    (nx, ny), (rx, ry) = n, (n[1], -n[0])
    hw, hd = w / 2, d / 2
    fl = (c[0] + nx * hd - rx * hw, c[1] + ny * hd - ry * hw)
    fr = (c[0] + nx * hd + rx * hw, c[1] + ny * hd + ry * hw)
    br = (c[0] - nx * hd + rx * hw, c[1] - ny * hd + ry * hw)
    bl = (c[0] - nx * hd - rx * hw, c[1] - ny * hd - ry * hw)
    foot = [fl, fr, br, bl]
    level(foot, foot, z0, z0 + bar, ["barLong", None, None, None], lip=lips[0], cap_top=False)
    level(foot, foot, z0 + bar, z1, ["mainLong", None, None, None], lip=lips[1], cap_bottom=False)
    return rx, ry


def build_corners():
    z0 = CORNER_Z - CORNER_H / 2
    zb = z0 + CORNER_BAR
    z1 = CORNER_Z + CORNER_H / 2
    for cx, sx in ((0.0, -1), (COURT_W, 1)):
        for cy, sy in ((0.0, -1), (COURT_H, 1)):
            c = (cx + sx * CORNER_OUT[0], cy + sy * CORNER_OUT[1])
            rx, ry = corner_board(c, norm2(CX - c[0], CY - c[1]), CORNER_W, z0, z1, CORNER_D, CORNER_BAR)
            for t in (-0.3, 0.3):
                px, py = c[0] + rx * CORNER_W * t, c[1] + ry * CORNER_W * t
                rod((px, py, z1), (px, py, CORNER_CABLE), 0.06, "cable", 5)
                box((px - 0.5, py - 0.5, z1), (px + 0.5, py + 0.5, z1 + 0.5), "steel")
    region("mainLong", CORNER_W - 2 * RECESS, z1 - zb - 2 * 0.28, "main")
    region("barLong", CORNER_W - 2 * RECESS, CORNER_BAR - 2 * 0.22, "bar")
    return None, z0


# The Spanos Center's own (STYLE=lodge), off photos of 2019 to 2024 (their
# cameras solved, see arenas.py _spanos): nothing over center court - a screen
# on the wall over the lobby's doors at each near corner, an older one, a
# little higher, over those at the far right. (The far left has none.)
LODGE = {
    # Where each is from the middle of the floor, its foot; the way out to the
    # wall it is on (at the near right).
    "at": ((78.0, 80.2, 29.6), (-78.0, 80.2, 29.6), (79.6, -79.0, 31.4)),
    "out": (0.5934, 0.805),
    "size": (15.6, 12.6, 0.8),
    "bar": 2.5,
}


def build_lodge():
    w, h, d = LODGE["size"]
    ox, oy = LODGE["out"]
    for x, y, z in LODGE["at"]:
        n = (-ox if x > 0 else ox, -oy if y > 0 else oy)
        corner_board((CX + x, CY + y), n, w, z, z + h, d, LODGE["bar"], (0.14, 0.16))
    region("mainLong", w - 2 * RECESS, h - LODGE["bar"] - 2 * 0.16, "main")
    region("barLong", w - 2 * RECESS, LODGE["bar"] - 2 * 0.14, "bar")
    return None, LODGE["at"][0][2]


# The Reilly Center's own (STYLE=fold), off photos of 2021 to 2025 (their
# cameras solved, see arenas.py _reilly): over center court two screens back to
# back that lean together at their feet, a black head over them, a pale piece
# down each side between them that narrows with them, the school's mark at its
# top; and a board of the score on the wall at each end, over a corner of the
# floor.
FOLD = {
    # Half how wide; (z, how far out) of the screens' feet, their tops, the
    # head's top; what it hangs from.
    "half": 6.8,
    "foot": (21.0, 0.7),
    "top": (31.2, 2.7),
    "head": 34.0,
    "hang": 50.2,
    # The ones on the walls: x, the way it faces, y, z.
    "walls": ((-38.4, 1, (-14.7, 4.3), (26.0, 34.2)), (132.4, -1, (43.6, 60.6), (25.6, 33.7))),
}


def build_fold():
    hw = FOLD["half"]
    (z0, d0), (z1, d1), z2 = FOLD["foot"], FOLD["top"], FOLD["head"]
    for s in (1, -1):
        # (Left to right from in front of it.)
        line = lambda d, z: [(CX - s * hw, CY + s * d, z), (CX + s * hw, CY + s * d, z)]
        panel(line(d0, z0), line(d1, z1), "mainLong", (0, s), lip=0.22, thick=0.3)
        face([*line(d1, z1), *line(d1, z2)[::-1]], "housing", (0, s, 0))
        # Down its side.
        x = CX + s * (hw - 0.05)
        side = lambda d, z: [(x, CY + s * d, z), (x, CY - s * d, z)]
        face([*side(d0, z0), *side(d1, z1)[::-1]], "gold", (s, 0, 0))
        face([*side(d1, z1), *side(d1, z2)[::-1]], "housing", (s, 0, 0))
        w, m0, m1 = d1 - 0.35, z1 - 1.9, z1 + 2.5
        region("sheet", 2 * w, m1 - m0, "lower")
        mark = [(x + s * 0.06, CY + s * a, z) for a, z in ((w, m0), (-w, m0), (-w, m1), (w, m1))]
        SIDES.append((face(mark, "screen", (s, 0, 0), uvs=[(0.0, 1.0), (1.0, 1.0), (1.0, 0.0), (0.0, 0.0)]), "sheet"))
    q = [(CX - hw, CY - d1), (CX + hw, CY - d1), (CX + hw, CY + d1), (CX - hw, CY + d1)]
    face([(*p, z2) for p in q], "deck", (0, 0, 1))
    face([(CX - hw, CY - d0, z0), (CX + hw, CY - d0, z0), (CX + hw, CY + d0, z0), (CX - hw, CY + d0, z0)], "housing", (0, 0, -1))
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * (hw - 1.2), CY + sy * 1.6, z2), (CX + sx * (hw - 1.2), CY + sy * 1.6, FOLD["hang"]), 0.05, "cable", 4)
    for x, way_, (ya, yb), (za, zb) in FOLD["walls"]:
        c = (x + way_ * 0.25, (ya + yb) / 2)
        w = yb - ya
        foot = [(c[0] + way_ * a, c[1] + way_ * b) for a, b in ((0.25, w / 2), (0.25, -w / 2), (-0.25, -w / 2), (-0.25, w / 2))]
        b0, b1 = za + 1.6, zb - 2.2
        level(foot, foot, za, b0, [None] * 4, cap_top=False)
        level(foot, foot, b0, b1, ["barEnd", None, None, None], lip=0.1, cap_top=False, cap_bottom=False)
        level(foot, foot, b1, zb, ["band", None, None, None], lip=0.25, cap_bottom=False)
        region("barEnd", w - 2 * RECESS, b1 - b0 - 0.2, "bar")
        region("band", w - 2 * RECESS, zb - b1 - 0.5, "bar")
    return None, z0


# Reese Court's own (STYLE=wall): nothing over center court - a row of boards
# flat on each end's wall, all of one height, a strip of screen along under
# them: at the left end the two teams' and the picture between two signs, at
# the right one wide one between two. Where and how big: photos of 2008 to 2023
# placed against the court's lines (see arenas.py REESE), 2026-12-23. (The
# signs are sponsors'; here the home team's mark.)
WALL = {
    # How far from the middle of the floor their fronts are.
    "x": 85.9,
    # Each end's: (its row's foot and top, [(region, from, to), ...] in feet
    # across from the middle, the near side's more), then the strip's.
    "left": ((30.1, 39.0), [("crest", 32.3, 23.4), ("teamAway", 23.4, 14.1), ("teamHome", 14.1, 4.8), ("mainLong", 4.8, -10.2), ("crest", -10.2, -18.8)], ("barLong", 32.3, -18.8, 27.1, 30.1)),
    "right": ((27.8, 35.6), [("crestWide", -32.3, -23.4), ("mainEnd", -23.4, -5.7), ("crestWide", -5.7, 3.2)], ("barEnd", -23.4, -5.7, 24.7, 27.8)),
}


def build_wall():
    lip = 0.16
    kinds = {"mainLong": "main", "mainEnd": "main", "barLong": "bar", "barEnd": "bar"}
    for side, way in (("left", 1), ("right", -1)):
        (z0, z1), row, (name, a, b, s0, s1) = WALL[side]
        x = CX - way * WALL["x"]
        for reg, u0, u1, lo, hi in [*((n, p, q, z0, z1) for n, p, q in row), (name, a, b, s0, s1)]:
            region(reg, abs(u1 - u0) - 2 * lip, hi - lo - 2 * lip, kinds.get(reg, "lower"))
            line = lambda z: [(x, CY + u0, z), (x, CY + u1, z)]
            panel(line(lo), line(hi), reg, (way, 0), lip=lip, thick=0.9)
    return None, WALL["right"][2][3]


# Gersten Pavilion's own (STYLE=slab), off photos of 2023 to 2025 (their
# cameras solved, see arenas.py _gersten): over center court two screens back to
# back, upright, a black case round them - each the picture between a tall panel
# per team, the score along all of its foot - the school's mark on the case's two
# ends; and a small one on the red end's wall.
SLAB = {
    # Half how wide, half how deep; the case's foot and top; where the score's
    # strip ends; half how wide the picture is; what it hangs from.
    "half": (10.5, 1.2),
    "z": (25.7, 28.5, 36.2),
    "picture": 7.15,
    "hang": 45.6,
    # On the wall: how far its face is from the middle of the floor, across
    # it, foot and top.
    "wall": (-57.9, (3.7, 14.9), (23.0, 28.4)),
}


def build_slab():
    (hw, hd), (z0, zm, z1), hp = SLAB["half"], SLAB["z"], SLAB["picture"]
    lip = 0.12
    for s in (1, -1):
        # (Left to right from in front of it: the road team's at the left.)
        for reg, a, b, lo, hi, kind in (
            ("mainLong", -hp, hp, zm, z1, "main"),
            ("teamAway", -hw, -hp, zm, z1, "lower"),
            ("teamHome", hp, hw, zm, z1, "lower"),
            ("barLong", -hw, hw, z0, zm, "bar"),
        ):
            region(reg, b - a - 2 * lip, hi - lo - 2 * lip, kind)
            line = lambda z: [(CX + s * a, CY + s * hd, z), (CX + s * b, CY + s * hd, z)]
            panel(line(lo), line(hi), reg, (0, s), lip=lip, thick=0.3)
        # Its end, the mark on it.
        x = CX + s * hw
        side = lambda z, d=hd, o=0.0: [(x + s * o, CY + s * d, z), (x + s * o, CY - s * d, z)]
        face([*side(z0), *side(z1)[::-1]], "housing", (s, 0, 0))
        m0, m1 = (z0 + z1) / 2 - hd, (z0 + z1) / 2 + hd
        region("crest", 2 * hd, 2 * hd, "lower")
        SIDES.append((face([*side(m0, hd, 0.06), *side(m1, hd, 0.06)[::-1]], "screen", (s, 0, 0), uvs=[(0.0, 1.0), (1.0, 1.0), (1.0, 0.0), (0.0, 0.0)]), "crest"))
    for z, mat, o in ((z1, "deck", 1), (z0, "housing", -1)):
        face([(CX - hw, CY - hd, z), (CX + hw, CY - hd, z), (CX + hw, CY + hd, z), (CX - hw, CY + hd, z)], mat, (0, 0, o))
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * (hw - 2.6), CY + sy * 0.9, z1), (CX + sx * (hw - 2.6), CY + sy * 0.9, SLAB["hang"]), 0.05, "cable", 4)
    x, (ya, yb), (za, zb) = SLAB["wall"]
    region("mainEnd", yb - ya - 2 * lip, zb - za - 2 * lip, "main")
    line = lambda z: [(CX + x, yb, z), (CX + x, ya, z)]
    panel(line(za), line(zb), "mainEnd", (1, 0), lip=lip, thick=0.9)
    return None, z0


# Levien Gymnasium's own (STYLE=gym), off photos of 2025 (their cameras solved,
# see arenas.py _levien): nothing over center court - on the right end's wall two
# big screens, each the picture between a panel per team over the score, and on
# the left one's an old scoreboard of bulbs in a painted case. Each: (how far its
# face is along the floor, which way it looks, [(region, kind, from, to, foot,
# top), ...]), from and to left to right from in front of it, across the floor.
def _screens(y, z0, z1):
    # (From its left end y: 23.4 ft wide.)
    at = lambda *u: [y + k for k in u]
    zb = z0 + 2.7
    return [
        ("teamAway", "lower", *at(0, 4.9), zb, z1),
        ("mainLong", "main", *at(4.9, 18.5), zb, z1),
        ("teamHome", "lower", *at(18.5, 23.4), zb, z1),
        ("barLong", "bar", *at(0, 23.4), z0, zb),
    ]


GYM = (
    (105.95, -1, _screens(36.2, 9.9, 21.1)),
    (106.65, -1, _screens(-13.2, 10.1, 21.3)),
    (-11.95, 1, [("digits", "main", 8.2, -2.3, 11.4, 19.4)]),
)


# Hammel Court's own (STYLE=bulbs), off two broadcasts of 2025 (their cameras
# solved, see arenas.py _hammel): nothing over center court - on each end's wall
# a scoreboard of bulbs in a painted case, the left end's far longer. As GYM.
BULBS = (
    (-11.55, 1, [("digitsLong", "main", 49.2, 32.2, 11.5, 19.9)]),
    (105.15, -1, [("digitsShort", "main", -1.2, 9.4, 13.9, 20.3)]),
)


def build_bulbs():
    return build_gym(BULBS)


def build_gym(boards=GYM):
    lip = 0.08
    for x, way, parts in boards:
        for reg, kind, a, b, lo, hi in parts:
            region(reg, abs(b - a) - 2 * lip, hi - lo - 2 * lip, kind)
            line = lambda z: [(x, a, z), (x, b, z)]
            panel(line(lo), line(hi), reg, (way, 0), lip=lip, thick=0.35)
    return None, min(p[4] for _, _, parts in boards for p in parts)


# Kirby Sports Center's own (STYLE=cant), off photos of 2025 (their cameras
# solved, see arenas.py _kirby): a box of four alike, each leaning out over the
# floor, the picture over the score in one frame; its corners cut, a mark on
# each and a big one under it, a lamp by each corner there; and on the right
# end's wall the old scoreboard and the players' two panels, a mark between them.
CANT = {
    # (Half as wide, its corners cut, how high: its foot, where the score ends
    # and the picture begins, its top.)
    "foot": (8.0, 1.15, 22.5),
    "score": 24.55,
    "head": (9.3, 2.45, 30.75),
    "lamps": (5.9, 0.55),
    "hang": 40.4,
    # On the wall: how far its face is along the floor, each from its left end
    # in front of it to its right across the floor, foot, top.
    "wall": (
        132.55,
        (
            ("digits", 0.9, 10.9, 22.8, 29.0),
            ("teamAway", 36.4, 41.1, 22.8, 28.8),
            ("crest", 41.1, 43.8, 23.9, 27.7),
            ("teamHome", 43.8, 48.5, 22.8, 28.8),
        ),
    ),
}


def build_cant():
    (a, ca, z0), zm, (b, cb, z1) = CANT["foot"], CANT["score"], CANT["head"]
    t = (zm - z0) / (z1 - z0)
    lo, hi = box_foot(2 * a, 2 * a, ca), box_foot(2 * b, 2 * b, cb)
    mid = [(p[0] + (q[0] - p[0]) * t, p[1] + (q[1] - p[1]) * t) for p, q in zip(lo, hi)]
    # (As tall as it leans.)
    k = math.hypot(z1 - z0, b - a) / (z1 - z0)
    lip = 0.14
    ms = skins_for(lo, "mainLong", "mainLong", None)
    bs = skins_for(lo, "barLong", "barLong", None)
    screens_of(mid, bs, (zm - z0) * k - 2 * lip, "bar")
    screens_of(mid, ms, (z1 - zm) * k - 2 * lip, "main")
    level(lo, mid, z0, zm, bs, lip=lip, belly="crest", cap_top=False, other="bezel")
    level(mid, hi, zm, z1, ms, lip=lip, cap_bottom=False, other="bezel")
    # The mark on each corner, laid on it.
    region("crestTall", 2.0, 6.2, "lower")
    for i in range(len(lo)):
        if facing(lo, i) in ("long", "end"):
            continue
        j = (i + 1) % len(lo)
        ox, oy = outward(lo[i], lo[j])
        mix = lambda p, q, u: [p[c] + (q[c] - p[c]) * u for c in (0, 1)]

        def at(u, z):
            q = mix(mix(lo[i], lo[j], u), mix(hi[i], hi[j], u), (z - z0) / (z1 - z0))
            return (q[0] + 0.05 * ox, q[1] + 0.05 * oy, z)

        m0, m1 = z0 + 1.2, z1 - 0.9
        pts = [at(0.1, m0), at(0.9, m0), at(0.9, m1), at(0.1, m1)]
        SIDES.append((face(pts, "screen", (ox, oy, -0.15), uvs=[(0.0, 1.0), (1.0, 1.0), (1.0, 0.0), (0.0, 0.0)]), "crestTall"))
    # Its lamps, and what it hangs by.
    o, r = CANT["lamps"]
    region("lamp", 2 * r, 2 * r, "belly")
    for sx in (-1, 1):
        for sy in (-1, 1):
            c = [(math.cos(math.pi * n / 4), math.sin(math.pi * n / 4)) for n in range(8)]
            SIDES.append((face([(CX + sx * o + r * x, CY + sy * o + r * y, z0 - 0.04) for x, y in c], "screen", (0, 0, -1), uvs=[((1 + x) / 2, (1 + y) / 2) for x, y in c]), "lamp"))
            rod((CX + sx * 6.5, CY + sy * 6.5, z1), (CX + sx * 6.5, CY + sy * 6.5, CANT["hang"]), 0.05, "cable", 4)
    x, on = CANT["wall"]
    for reg, ya, yb, za, zb in on:
        region(reg, yb - ya - 2 * lip, zb - za - 2 * lip, "lower")
        line = lambda z: [(x, ya, z), (x, yb, z)]
        panel(line(za), line(zb), reg, (-1, 0), lip=lip, thick=0.35)
    return lo, z0


# Allen Fieldhouse's own (STYLE=marquee), of 2024 (Daktronics: four screens 9.84 x
# 18.04 ft, a ring 3.28 ft high right round over them; how high it hangs and the
# rest off five photos, their cameras solved from the court's lines, 2026-12-24):
# a square with round corners; under the screens, which lean in a little at their
# feet, a painted case, digits let into each side of it; the team's name in
# letters standing on top. It is open under: its painted inside, a printed sheet
# across it, a screen in at each side facing down at the floor. And flat on the
# walls across two of the upper corners a wide one each.
MARQUEE = {
    # (Half as wide, how round its corners, z: foot, top.)
    "case": (11.5, 2.5, 26.9, 31.9),
    "main": ((11.0, 2.3, 32.05), (11.4, 2.4, 42.15)),
    "ring": (11.5, 2.5, 42.3, 45.6),
    "cap": (10.7, 2.2, 45.6, 47.9),
    "title": (11.35, 8.25, 45.8, 47.65),
    # Under it: the case's inside, the sheet, the four screens (half as wide;
    # how far out and how high, foot and top).
    "in": (10.9, 2.0, 32.0),
    "sheet": (7.2, 4.6),
    "low": (6.1, (10.35, 27.5), (8.0, 31.3)),
    # The corners' walls' (the middle on the plan, from center court; how wide,
    # foot, top; the wall's |x| + |y|).
    "walls": ((-132.35, -104.95), (132.35, 104.95)),
    "size": (23.0, 47.0, 56.9),
    # Over each way in through the two decks, on its rail: (how wide, tall; each
    # deck's: how far out from center court on the sides, its foot, where at the
    # corners; how far along from their middles, the sides' and the ends').
    "over": (6.8, 2.1),
    "decks": ((73.4, 19.5, None), (98.1, 31.0, (125.97, 78.98))),
    "along": ((-64.0, 0.0, 64.0), (-16.6, 16.6)),
    # What it hangs from.
    "hang": 74.0,
}


def round_square(half, r, n=3):
    """A square, its corners round."""
    return round_foot(2 * half, 2 * half, r, n)


def build_marquee():
    h, r, z0, z1 = MARQUEE["case"]
    foot = round_square(h, r)
    ks = skins_for(foot, "scoreCase", "scoreCase", "scoreCorner")
    screens_of(foot, ks, z1 - z0 - 2 * 0.04, "bar")
    level(foot, foot, z0, z1, ks, lip=0.04, cap_top=True, cap_bottom=False)
    (ha, ra, a), (hb, rb, b) = MARQUEE["main"]
    lo, hi = round_square(ha, ra), round_square(hb, rb)
    ms = skins_for(lo, "mainLong", "mainLong", "cornerMain")
    screens_of(hi, ms, math.hypot(b - a, hb - ha) - 2 * 0.14, "main")
    level(lo, hi, a, b, ms, lip=0.14)
    h2, r2, a, b = MARQUEE["ring"]
    ring = round_square(h2, r2)
    n = len(ring)
    rs = ["lower"] * n
    # (Four pictures round it, one to a side and the corner after it.)
    first = next(i for i in range(n) if facing(ring, i) == "long")
    screens_of(ring, rs, b - a - 0.12, "lower", 4, first)
    level(ring, ring, a, b, rs, lip=0.06, repeat=4, offset=first, top="deck")
    # The cap, and the letters standing round it.
    h3, r3, a, b = MARQUEE["cap"]
    level(round_square(h3, r3), round_square(h3, r3), a, b, [None] * n, top="deck", cap_bottom=False)
    d, w, a, b = MARQUEE["title"]
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    line = lambda o, d, z, w: [(CX + o[0] * d + o[1] * w * k, CY + o[1] * d - o[0] * w * k, z) for k in (-1, 1)]
    for o in ways:
        letters(line(o, d, a, w), line(o, d, b, w), "title", o)
    REGIONS["title"].update(w=round(2 * w * PX["name"]), h=round((b - a) * PX["name"]), kind="name")
    # The inside of the case: painted, up to a ceiling with the sheet on it.
    hi_, ri, zi = MARQUEE["in"]
    inner = round_square(hi_, ri)
    region("field", 1, 1, "belly")
    for k in range(n):
        p, q = inner[k], inner[(k + 1) % n]
        p0, q0 = foot[k], foot[(k + 1) % n]
        ox, oy = outward(p, q)
        SIDES.append((face([(*p, z0), (*q, z0), (*q, zi), (*p, zi)], "screen", (-ox, -oy, 0), uvs=[(0.4, 0.4), (0.6, 0.4), (0.6, 0.6), (0.4, 0.6)]), "field"))
        SIDES.append((face([(*p0, z0), (*q0, z0), (*q, z0), (*p, z0)], "screen", (0, 0, -1), uvs=[(0.4, 0.4), (0.6, 0.4), (0.6, 0.6), (0.4, 0.6)]), "field"))
    face([(*p, zi) for p in inner], "housing", (0, 0, -1))
    sw, sd = MARQUEE["sheet"]
    region("sheet", 2 * sw, 2 * sd, "belly")
    SIDES.append((face([(CX + x * sw, CY + y * sd, zi - 0.1) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "screen", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "sheet"))
    w, (d0, a), (d1, b) = MARQUEE["low"]
    region("inner", 2 * w - 0.2, math.hypot(d0 - d1, b - a) - 0.2, "main", px=20)
    for o in ways:
        # (Read from in the middle, looking out and up at it.)
        inn = (-o[0], -o[1])
        ln = lambda d, z: [(CX + o[0] * d - o[1] * w * k, CY + o[1] * d + o[0] * w * k, z) for k in (-1, 1)]
        panel(ln(d0, a), ln(d1, b), "inner", inn, lip=0.1, thick=0.3)
        for t in (-0.7, 0.0, 0.7):
            x, y = CX + o[0] * (d1 + 0.4) - o[1] * w * t, CY + o[1] * (d1 + 0.4) + o[0] * w * t
            rod((x, y, b), (CX + o[0] * hi_ - o[1] * w * t, CY + o[1] * hi_ + o[0] * w * t, b), 0.07, "cable", 4)
    # The corners' walls'.
    w, a, b = MARQUEE["size"]
    region("wrap", w - 0.4, b - a - 0.4, "main", px=22)
    q = math.sqrt(0.5)
    for x, y in MARQUEE["walls"]:
        nx, ny = (-q if x > 0 else q), (-q if y > 0 else q)
        rx, ry = ny, -nx
        c = (CX + x + nx * 0.9, CY + y + ny * 0.9)
        ln = [(c[0] + rx * k * w / 2, c[1] + ry * k * w / 2) for k in (-1, 1)]
        panel([(*p, a) for p in ln], [(*p, b) for p in ln], "wrap", (nx, ny), lip=0.2, thick=0.8)
    # Over the ways in: the home team's logo on each. (No case: seen from behind
    # it is not drawn, nor are the near side's stands under the TV camera.)
    w, tall = MARQUEE["over"]
    region("wayScreen", w, tall, "main", px=20)
    for d, a, corner in MARQUEE["decks"]:
        at = [((x, s * d), (0, -s)) for s in (-1, 1) for x in MARQUEE["along"][0]]
        at += [((s * (d + 22.0), y), (-s, 0)) for s in (-1, 1) for y in MARQUEE["along"][1]]
        if corner:
            at += [((sx * corner[0], sy * corner[1]), (-sx * q, -sy * q)) for sx in (-1, 1) for sy in (-1, 1)]
        for (x, y), (nx, ny) in at:
            (x0, y0), (x1, y1) = [(CX + x + ny * k * w / 2, CY + y - nx * k * w / 2) for k in (-1, 1)]
            SIDES.append((face([(x0, y0, a), (x1, y1, a), (x1, y1, a + tall), (x0, y0, a + tall)], "screen", (nx, ny, 0), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "wayScreen"))
    # On top: the frame it hangs from, its hoists and cables.
    zt = MARQUEE["cap"][3]
    truss(box_foot(19, 19), zt + 0.1, 1.8, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 6.5, CY + sy * 6.5
            box((x - 0.8, y - 0.6, zt + 1.9), (x + 0.8, y + 0.6, zt + 3.4), "cabinet")
            rod((x, y, zt + 3.4), (x, y, MARQUEE["hang"]), 0.08, "cable", 4)
    return foot, z0


# The Smith Center's own (STYLE=hood), off three game photos (their cameras
# solved, see arenas.py _smith): four screens leaning in at their feet, a tall
# narrow one between each two; the score on a ring under them, the mark under
# that; right over them the black hood the ceiling's ducts meet in; and by two of
# the floor's corners a small one on the wall under the press's platform.
HOOD = {
    # (Half as wide, its corners cut, how high: the screens' feet and tops.)
    "foot": (10.5, 1.5, 23.8),
    "head": (12.2, 3.2, 33.1),
    "ring": (10.7, 1.6, 21.2, 23.1),
    # The hood: along the court and across it, foot, top.
    "hood": ((20.0, 3.8, 36.5, 41.8), (4.2, 12.0, 36.4, 41.9)),
    # What it hangs by, up to the ceiling.
    "hangers": (((18.5, 3.2), (3.6, 11.2)), 46.4),
    # On the walls: from the middle of the floor, how wide, foot, top.
    "wall": ((56.2, -41.5), (-56.2, 41.5)),
    "size": (12.2, 7.4, 10.9),
}

# Pauley Pavilion's own (STYLE=taper), of 2012 (Daktronics: four screens 12 x 16
# ft, a ring 2 ft tall, 27 ft across with its case), off five seat photos whose
# cameras are solved from the court's lines (see arenas.py _pauley): the screens
# lean out over their feet, the score along the foot of each, a strip of trim up
# either side; the panels between them go narrower down, the home team's color
# between white louvers, its logo across; over it all a black crown, the
# building's name in lit letters on each side and louvers round its corners.
# Under it a black neck, a ring of screen, a drum with a name on it and a round
# painted sheet underneath. Four stacks of speakers hang round it. And low on the
# wall across each of the floor's corners a long one: two of the score, two of
# what the ribbon shows.
TAPER = {
    # (How far out the screens' faces are and how high, foot and top; half as
    # wide; where the score's strip ends, of the way up; the trim's width.)
    "foot": (11.0, 35.0),
    "head": (13.7, 46.1),
    "half": 8.45,
    "bar": 0.185,
    "trim": 0.6,
    "crown": (14.0, 46.15, 48.45),
    "sign": (6.75, 46.6, 48.4),
    "neck": (9.9, 33.5),
    "ring": (10.65, 31.2, 33.5),
    "drum": (8.6, 29.1, 31.2),
    "word": 0.17,
    "speakers": (15.0, 14.0, 60.0),
    "up": 62.3,
    # The corners' (on the plan from center court, how wide, foot, top).
    "corner": ((106.0, 54.5), 21.5, 8.65, 12.25),
}


def build_taper():
    (d0, z0), (d1, z1) = TAPER["foot"], TAPER["head"]
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    half, trim, up = TAPER["half"], TAPER["trim"], TAPER["up"]
    side = half + trim

    def at(o, u, d, z):
        # So far to the right of a way's middle as read from in front of it, out.
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    lean = lambda t, more=0.0: (d0 + (d1 - d0) * t + more, z0 + (z1 - z0) * t)

    def lit(pts, reg, out, uvs=((0, 1), (1, 1), (1, 0), (0, 0))):
        SIDES.append((face(pts, "screen", out, uvs=list(uvs)), reg))

    tall = math.hypot(d1 - d0, z1 - z0)
    split, gap = TAPER["bar"], 0.004
    region("mainLong", 2 * half, tall * (1 - split - gap), "main")
    region("barLong", 2 * half, tall * (split - gap), "bar")
    region("edge", 1, 1, "belly")
    q = math.sqrt(0.5)
    region("wing", (d1 - side) / q, tall, "main", px=26)
    for i, o in enumerate(ways):
        nxt = ways[(i + 1) % 4]
        out = (o[0], o[1], -0.24)
        strip = lambda a, b, t0, t1, reg, more=0.0: lit([at(o, a, *lean(t0, more)), at(o, b, *lean(t0, more)), at(o, b, *lean(t1, more)), at(o, a, *lean(t1, more))], reg, out)
        strip(-half, half, 0.0, split - gap, "barLong")
        strip(-half, half, split + gap, 1.0, "mainLong")
        # (Its case, seen round them: the strip of black between the two.)
        face([at(o, u, *lean(t, -0.03)) for u, t in ((-side, 0.0), (side, 0.0), (side, 1.0), (-side, 1.0))], "bezel", out)
        for s in (-1, 1):
            a, b = sorted((s * (half + 0.06), s * side))
            strip(a, b, 0.0, 1.0, "edge", 0.18)
            for u, way in ((a, -1), (b, 1)):
                w = (o[1] * way, -o[0] * way, 0)
                face([at(o, u, *lean(0.0, -0.03)), at(o, u, *lean(0.0, 0.18)), at(o, u, *lean(1.0, 0.18)), at(o, u, *lean(1.0, -0.03))], "trim", w)
        # The panel to the next one's: from this one's right edge to its left.
        diag = ((o[0] + nxt[0]) * q, (o[1] + nxt[1]) * q)
        r = [at(o, side, *lean(0.0)), at(nxt, -side, *lean(0.0)), at(nxt, -side, *lean(1.0)), at(o, side, *lean(1.0))]
        # (Its picture as wide as its top: its foot shows the middle of it.)
        k = (d0 - side) / (d1 - side) / 2
        # (In rows, or a picture on two triangles bends.)
        n = 4
        mix = lambda a, b, t: tuple(x + (y - x) * t for x, y in zip(a, b))
        for j in range(n):
            t0, t1 = j / n, (j + 1) / n
            w0, w1 = k + (0.5 - k) * t0, k + (0.5 - k) * t1
            lit([mix(r[0], r[3], t0), mix(r[1], r[2], t0), mix(r[1], r[2], t1), mix(r[0], r[3], t1)], "wing", (*diag, -0.2), ((0.5 - w0, 1 - t0), (0.5 + w0, 1 - t0), (0.5 + w1, 1 - t1), (0.5 - w1, 1 - t1)))
    # The crown, the name on each side of it, louvers at its corners.
    dc, c0, c1 = TAPER["crown"]
    cut = dc - side
    crown = box_foot(2 * dc, 2 * dc, cut)
    level(crown, crown, c0, c1, [None] * len(crown), top="deck")
    hw, s0, s1 = TAPER["sign"]
    region("name", 2 * hw, s1 - s0, "name")
    slats = [c0 + 0.45 + 0.44 * j for j in range(4)]
    for i, o in enumerate(ways):
        lit([at(o, -hw, dc + 0.12, s0), at(o, hw, dc + 0.12, s0), at(o, hw, dc + 0.12, s1), at(o, -hw, dc + 0.12, s1)], "name", (*o, 0))
        nxt = ways[(i + 1) % 4]
        diag = ((o[0] + nxt[0]) * q, (o[1] + nxt[1]) * q)
        for z in slats:
            for a, b in ((-side, -side + 1.2), (side - 1.2, side)):
                face([at(o, a, dc + 0.1, z), at(o, b, dc + 0.1, z), at(o, b, dc + 0.1, z + 0.17), at(o, a, dc + 0.1, z + 0.17)], "steel", (*o, 0))
            a, b = at(o, side, dc, z), at(nxt, -side, dc, z)
            p = [(x + diag[0] * 0.1, y + diag[1] * 0.1) for x, y, _ in (a, b)]
            face([(*p[0], z), (*p[1], z), (*p[1], z + 0.17), (*p[0], z + 0.17)], "steel", (*diag, 0))
    # Its neck: in under the screens in three black steps.
    foot = box_foot(2 * d0, 2 * d0, d0 - side)
    rn, zn = TAPER["neck"]
    steps = 3
    for j in range(steps):
        a, b = d0 + (rn - d0) * j / steps, d0 + (rn - d0) * (j + 1) / steps
        h, l = z0 + (zn - z0) * j / steps, z0 + (zn - z0) * (j + 1) / steps
        hi, lo = box_foot(2 * a, 2 * a, (d0 - side) * a / d0), box_foot(2 * b, 2 * b, (d0 - side) * b / d0)
        for i in range(len(hi)):
            m = (i + 1) % len(hi)
            ox, oy = outward(hi[i], hi[m])
            face([(*lo[i], h), (*lo[m], h), (*hi[m], h), (*hi[i], h)], "housing", (0, 0, -1))
            face([(*lo[i], l), (*lo[m], l), (*lo[m], h), (*lo[i], h)], "grille", (ox, oy, 0))
    # The ring: two pictures round it, their middles to the two sides.
    r, a, b = TAPER["ring"]
    n = 32
    ring = round_foot(2 * r, 2 * r, r - 0.001, n // 4)
    ring = [p for i, p in enumerate(ring) if math.dist(p, ring[i - 1]) > 0.1]
    n = len(ring)
    rs = ["lower"] * n
    first = min(range(n), key=lambda i: abs(math.atan2(ring[i][1] - CY, ring[i][0] - CX) - math.pi))
    screens_of(ring, rs, b - a - 0.16, "lower", 2, first)
    level(ring, ring, a, b, rs, lip=0.08, repeat=2, offset=first, top="deck")
    # The drum: black, the word on it twice; its sheet underneath.
    r, a, b = TAPER["drum"]
    drum = [(CX + (x - CX) * r / TAPER["ring"][0], CY + (y - CY) * r / TAPER["ring"][0]) for x, y in ring]
    share = TAPER["word"]
    region("drum", 2 * math.pi * r * share * 2, b - a - 0.3, "name", px=36)
    for i in range(n):
        p, p1 = drum[i], drum[(i + 1) % n]
        ox, oy = outward(p, p1)
        # (Cut into where the word is and where it isn't by whole sides.)
        face([(*p, a), (*p1, a), (*p1, b), (*p, b)], "housing", (ox, oy, 0))
    m = 8
    for s in (1, -1):
        arc = [s * math.pi / 2 + (0.5 - j / m) * 2 * math.pi * share * 2 for j in range(m + 1)]
        pts = [(CX + (r + 0.09) * math.cos(t), CY + (r + 0.09) * math.sin(t)) for t in arc]
        for j in range(m):
            g, h = pts[j], pts[j + 1]
            lit([(*g, a + 0.15), (*h, a + 0.15), (*h, b - 0.15), (*g, b - 0.15)], "drum", (math.cos(arc[j]), math.sin(arc[j]), 0), ((j / m, 1), ((j + 1) / m, 1), ((j + 1) / m, 0), (j / m, 0)))
    region("wheel", 2 * r - 0.5, 2 * r - 0.5, "belly")
    # (Read from under it: left and right the other way round.)
    k = (r - 0.25) / r
    lit([(CX + (x - CX) * k, CY + (y - CY) * k, a - 0.02) for x, y in drum], "wheel", (0, 0, -1), [(0.5 - (x - CX) / (2 * r), 0.5 + (y - CY) / (2 * r)) for x, y in drum])
    face([(*p, a) for p in drum], "bezel", (0, 0, -1))
    # What it hangs by, the speakers round it.
    truss(box_foot(20, 20), c1 + 0.1, 1.6, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.0, CY + sy * 7.0
            box((x - 0.7, y - 0.6, c1 + 1.7), (x + 0.7, y + 0.6, c1 + 3.0), "cabinet")
            rod((x, y, c1 + 3.0), (x, y, up), 0.07, "cable", 4)
            x, y, top = TAPER["speakers"]
            speaker(CX + sx * x, CY + sy * y, top, boxes=7, w=3.6, h=1.2, d=2.3, up=up, curl=(1.0, 2.0), face_to=(sx, 0))
            speaker(CX + sx * (x - 3.4), CY + sy * (y + 2.2), top - 2.0, boxes=5, w=3.0, h=1.1, d=2.1, up=up, curl=(1.0, 2.5), face_to=(0, sy))
    # Low on the walls of the floor's corners: one's far right and its near left
    # the score, the other two what the ribbon shows. (No case: from behind they
    # are not drawn, nor are the near side's stands under the TV camera.)
    (x, y), w, a, b = TAPER["corner"]
    region("barRound", w, b - a, "bar", px=26)
    region("doorWide", w, b - a, "bar", px=26)
    for sx in (-1, 1):
        for sy in (-1, 1):
            nx, ny = -sx * q, -sy * q
            c = (CX + sx * x + nx * 0.3, CY + sy * y + ny * 0.3)
            (x0, y0), (x1, y1) = [(c[0] + ny * j * w / 2, c[1] - nx * j * w / 2) for j in (-1, 1)]
            lit([(x0, y0, a), (x1, y1, a), (x1, y1, b), (x0, y0, b)], "barRound" if sx != sy else "doorWide", (nx, ny, 0))
    return None, TAPER["drum"][1]


# Thompson-Boling Arena's own (STYLE=billow), of 2025: four screens 24.5 ft wide
# and 15 tall, their middles out from their edges, leaning out over their feet;
# across each corner between them a narrow one, flush with them, narrower down;
# a ring in under all of it, 103 ft round; in the ring along each side a
# screen tipped down at the floor on the other side, 20 ft x 6; one 18 x 11 ft
# on the pier behind each upper corner. (Off stills and one picture whose camera
# was solved, within a foot.) A cluster of speakers over it, as photos from the
# seats have them.
BILLOW = {
    # (How far out the screens' edges are and how high, foot and top.)
    "foot": (14.4, 32.0),
    "head": (15.8, 47.0),
    "half": 12.25,
    "bow": 0.95,
    "bar": 0.18,
    "seam": 0.12,
    "ring": (13.55, 4.2, 27.7, 31.0),
    # (Its foot and its top, how far from the middle; half as long.)
    "under": ((11.6, 27.3), (8.4, 32.3), 10.0),
    "corner": (176.6, 18.0, 74.2, 85.2),
    "up": 97.0,
}


def build_billow():
    (d0, z0), (d1, z1), half, up = BILLOW["foot"], BILLOW["head"], BILLOW["half"], BILLOW["up"]
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    q, seam = math.sqrt(0.5), BILLOW["seam"]

    def at(o, u, d, z):
        # So far to the right of a way's middle as read from in front of it, out.
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    def on(o, u, t, more=0.0):
        out = BILLOW["bow"] * (1 - (u / half) ** 2) if abs(u) < half else 0.0
        return at(o, u, d0 + (d1 - d0) * t + out + more, z0 + (z1 - z0) * t)

    def lit(pts, reg, out, uvs=((0, 1), (1, 1), (1, 0), (0, 0))):
        SIDES.append((face(pts, "screen", out, uvs=list(uvs)), reg))

    tall, split = math.hypot(d1 - d0, z1 - z0), BILLOW["bar"]
    region("mainLong", 2 * half, tall * (1 - split), "main")
    region("barLong", 2 * half, tall * split, "bar")
    wide = (d1 - half) / q - 2 * seam
    region("crestTall", wide, tall, "main", px=22)
    n = 8
    us = [-half + 2 * half * j / n for j in range(n + 1)]
    for i, o in enumerate(ways):
        nxt = ways[(i + 1) % 4]
        for a, b in zip(us, us[1:]):
            lean = -(d1 - d0) / (z1 - z0)
            tip = -2 * BILLOW["bow"] * (a + b) / 2 / half**2
            out = (o[0] - tip * o[1], o[1] + tip * o[0], lean)
            u0, u1 = (a + half) / (2 * half), (b + half) / (2 * half)
            for t0, t1, reg in ((0.0, split, "barLong"), (split, 1.0, "mainLong")):
                lit([on(o, a, t0), on(o, b, t0), on(o, b, t1), on(o, a, t1)], reg, out, ((u0, 1), (u1, 1), (u1, 0), (u0, 0)))
        # The corner's: from this one's right edge to the next one's left, a
        # dark seam either side of it.
        diag = ((o[0] + nxt[0]) * q, (o[1] + nxt[1]) * q)
        mix = lambda a, b, t: tuple(x + (y - x) * t for x, y in zip(a, b))
        rows = 4
        for j in range(rows):
            t0, t1 = j / rows, (j + 1) / rows
            ends = []
            for t in (t0, t1):
                a, b = on(o, half, t), on(nxt, -half, t)
                ln = math.dist(a, b)
                ends.append((a, mix(a, b, seam / ln), mix(b, a, seam / ln), b, (ln - 2 * seam) / wide / 2))
            (a0, p0, r0, b0, w0), (a1, p1, r1, b1, w1) = ends
            lit([p0, r0, r1, p1], "crestTall", (*diag, -0.1), ((0.5 - w0, 1 - t0), (0.5 + w0, 1 - t0), (0.5 + w1, 1 - t1), (0.5 - w1, 1 - t1)))
            face([a0, p0, p1, a1], "bezel", (*diag, -0.1))
            face([r0, b0, b1, r1], "bezel", (*diag, -0.1))
    # Its foot and its top: dark plates, in from the screens' edges.
    edge = lambda t: [on(o, u, t) for o in ways for u in us]
    for t, m, up_ in ((0.0, "housing", -1), (1.0, "deck", 1)):
        ring = edge(t)
        mid = [(CX + (x - CX) * 0.84, CY + (y - CY) * 0.84, z) for x, y, z in ring]
        k = len(ring)
        for i in range(k):
            j = (i + 1) % k
            face([ring[i], ring[j], mid[j], mid[i]], "bezel" if up_ < 0 else m, (0, 0, up_))
        deep = 1.6 if up_ < 0 else 0.0
        if deep:
            for i in range(k):
                j = (i + 1) % k
                a, b = mid[i], mid[j]
                ox, oy = outward(a, b)
                face([a, b, (b[0], b[1], b[2] + deep), (a[0], a[1], a[2] + deep)], "housing", (-ox, -oy, 0))
        face([(x, y, z + deep) for x, y, z in mid], m if up_ > 0 else "grille", (0, 0, up_))
    # The ring: two pictures round it, their middles to the two sides; its
    # inside black, open through the middle.
    d, r, a, b = BILLOW["ring"]
    ring = round_foot(2 * d, 2 * d, r, 5)
    ring = [p for i, p in enumerate(ring) if math.dist(p, ring[i - 1]) > 0.1]
    n = len(ring)
    rs = ["lower"] * n
    first = min(range(n), key=lambda i: abs(math.atan2(ring[i][1] - CY, ring[i][0] - CX) - math.pi))
    screens_of(ring, rs, b - a - 0.12, "lower", 2, first)
    level(ring, ring, a, b, rs, lip=0.06, repeat=2, offset=first, cap_top=False, cap_bottom=False)
    back = inset(ring, 0.9)
    for i in range(n):
        j = (i + 1) % n
        ox, oy = outward(ring[i], ring[j])
        face([(*back[i], a), (*back[j], a), (*back[j], b), (*back[i], b)], "housing", (-ox, -oy, 0))
        face([(*ring[i], a), (*ring[j], a), (*back[j], a), (*back[i], a)], "bezel", (0, 0, -1))
        face([(*ring[i], b), (*ring[j], b), (*back[j], b), (*back[i], b)], "bezel", (0, 0, 1))
    # What it hangs by, under the screens' plate.
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x, y in ((d - 0.6, 8.0), (8.0, d - 0.6), (d - 0.6, 2.6), (2.6, d - 0.6)):
                rod((CX + sx * x, CY + sy * y, b), (CX + sx * x * 0.98, CY + sy * y * 0.98, z0 + 0.4), 0.12, "housing", 4)
    # The two in it, back to back over the middle, each at the other side's
    # floor.
    (da, za), (db, zb), w = BILLOW["under"]
    region("sideWrap", 2 * w, math.hypot(db - da, zb - za), "main", px=16)
    for s in (-1, 1):
        o = (0, -s)
        n_ = (0, -s * (zb - za), -(da - db))
        # (Read from the middle: its left is the other end's right.)
        pts = [at(o, u, -d_, z) for u, d_, z in ((-w, da, za), (w, da, za), (w, db, zb), (-w, db, zb))]
        lit(pts, "sideWrap", n_)
        rim = [at(o, u, -d_, z) for u, d_, z in ((-w - 0.25, da + 0.25, za - 0.05), (w + 0.25, da + 0.25, za - 0.05), (w + 0.25, db + 0.2, zb + 0.2), (-w - 0.25, db + 0.2, zb + 0.2))]
        face(rim, "bezel", (0, s, 0.6))
    # What it all hangs by, the speakers over it.
    truss(box_foot(20, 20), z1 + 0.1, 1.8, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * 7.0, CY + sy * 7.0, z1 + 1.9), (CX + sx * 7.0, CY + sy * 7.0, up), 0.08, "cable", 4)
            for x, y, top, boxes, size in ((7.6, 14.2, 71.2, 1, 3.8), (15.0, 7.5, 71.8, 1, 3.8), (14.6, 14.8, 74.4, 2, 4.4)):
                speaker(CX + sx * x, CY + sy * y, top, boxes=boxes, w=size, h=2.9, d=3.0, up=up, curl=(26.0, 6.0))
    for z in (63.0, 66.4):
        box((CX - 2.2, CY - 2.2, z), (CX + 2.2, CY + 2.2, z + 3.2), "cabinet")
    for s in (-1, 1):
        rod((CX + s * 1.6, CY, 69.6), (CX + s * 1.6, CY, up), 0.06, "cable", 4)
    # On the upper corners' piers. (No case: from behind they are not drawn,
    # nor are the near side's stands under the TV camera.)
    far, w, a, b = BILLOW["corner"]
    region("mainEnd", w, b - a, "main", px=18)
    for sx in (-1, 1):
        for sy in (-1, 1):
            nx, ny = -sx * q, -sy * q
            # (Its middle on the pier's, 33 ft along the corner's flat.)
            c = (CX + sx * (far + 33.0) * q, CY + sy * (far - 33.0) * q)
            (x0, y0), (x1, y1) = [(c[0] + ny * j * w / 2, c[1] - nx * j * w / 2) for j in (-1, 1)]
            lit([(x0, y0, a), (x1, y1, a), (x1, y1, b), (x0, y0, b)], "mainEnd", (nx, ny, 0))
    return None, a
# The McCarthey Center's own (STYLE=frame), of 2017 (Daktronics), off two photos
# from the floor under it and three from the seats, their cameras solved (see
# arenas.py _mccarthey): upright screens, 21 x 12.5 ft on the sides and 12.5
# square on the ends, in a dark steel frame, a name over each; a ring 3 ft tall
# with round corners hung a foot under that, dark underneath, the mark on it. On
# each end's wall one 36 x 9 ft and right over it a board of digits; on the ledge
# over each of the floor's corners' ways out a little one.
FRAME = {
    # (Along the court and across it, how much its corners are cut; foot, where
    # the screens start and end, top.)
    "box": (22.8, 14.3, 0.7),
    "z": (34.0, 47.7, 49.7),
    # The ring: how long, wide, round, its foot, its top.
    "ring": (21.4, 12.6, 2.6, 30.6, 33.6),
    # The walls': how far from center court, half as wide, foot, top; the digits'.
    "wall": (90.4, 18.0, 34.6, 43.6),
    "digits": (6.6, 43.9, 48.0),
    # The corners': two points on the plan from center court, foot, top.
    "ways": ((76.0, 31.0), (80.4, 26.3), 8.1, 9.6),
    "up": 74.0,
}


def build_frame():
    w, d, c = FRAME["box"]
    z0, z1, z2 = FRAME["z"]
    foot = box_foot(w, d, c)
    ms = skins_for(foot, "mainLong", "mainEnd", None)
    screens_of(foot, ms, z1 - z0 - 2 * 0.6, "main")
    level(foot, foot, z0, z1, ms, lip=0.6, cap_top=False, bottom="grille")
    # The name over each of the four, on the frame's own steel.
    ns = skins_for(foot, "name", "nameEnd", None)
    region("name", w - 2 * c - 2 * RECESS, z2 - z1 - 0.3, "name")
    region("nameEnd", d - 2 * c - 2 * RECESS, z2 - z1 - 0.3, "name")
    level(foot, foot, z1, z2, ns, lip=0.15, cap_bottom=False)
    # The ring under them, held by posts.
    rw, rd, r, a, b = FRAME["ring"]
    ring = round_foot(rw, rd, r, 4)
    n = len(ring)
    rs = ["lower"] * n
    # (Four pictures round it, one to a side and the corner after it.)
    first = next(i for i in range(n) if facing(ring, i) == "long")
    screens_of(ring, rs, b - a - 0.12, "lower", 4, first)
    level(ring, ring, a, b, rs, lip=0.06, repeat=4, offset=first, top="deck", belly="belly")
    for sx in (-1, 0, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 8.4, CY + sy * 5.0
            rod((x, y, b), (x, y, z0), 0.14, "steel", 5)
    # On the walls behind the baskets.
    x, half, a, b = FRAME["wall"]
    half2, a2, b2 = FRAME["digits"]
    # (Seen from afar: at fewer pixels a foot than a panel's own.)
    region("wrap", 2 * half - 0.4, b - a - 0.4, "main", px=22)
    region("scoreCase", 2 * half2 - 0.2, b2 - a2 - 0.2, "bar", px=36)
    for s in (-1, 1):
        px = CX + s * x
        ln = lambda h, z: [(px, CY - s * h, z), (px, CY + s * h, z)]
        panel(ln(half, a), ln(half, b), "wrap", (-s, 0), lip=0.2, thick=0.5)
        panel(ln(half2, a2), ln(half2, b2), "scoreCase", (-s, 0), lip=0.1, thick=0.5)
    # Over the corners' ways out. (No case: from behind they are not drawn, nor
    # are the near side's stands under the TV camera.)
    p, q, a, b = FRAME["ways"]
    region("wayScreen", math.dist(p, q), b - a, "main", px=26)
    for sx in (-1, 1):
        for sy in (-1, 1):
            # (From its left to its right, from the floor.)
            e = [(CX + sx * x, CY + sy * y) for x, y in ((q, p) if sx == sy else (p, q))]
            nx, ny = outward(*e)
            if (e[0][0] - CX) * nx + (e[0][1] - CY) * ny > 0:
                nx, ny = -nx, -ny
            e = [(x + nx * 0.2, y + ny * 0.2) for x, y in e]
            SIDES.append((face([(*e[0], a), (*e[1], a), (*e[1], b), (*e[0], b)], "screen", (nx, ny, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "wayScreen"))
    # What it hangs from.
    truss(box_foot(18, 10), z2 + 0.1, 1.6, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.4, CY + sy * 3.4
            box((x - 0.8, y - 0.6, z2 + 1.7), (x + 0.8, y + 0.6, z2 + 3.1), "cabinet")
            rod((x, y, z2 + 3.1), (x, y, FRAME["up"]), 0.08, "cable", 4)
    return ring, FRAME["ring"][3]


def build_hood():
    (a, ca, z0), (b, cb, z1) = HOOD["foot"], HOOD["head"]
    lo, hi = box_foot(2 * a, 2 * a, ca), box_foot(2 * b, 2 * b, cb)
    ms = skins_for(lo, "mainLong", "mainEnd", "cornerMain")
    # (As tall as they lean.)
    tall = math.hypot(z1 - z0, b - a)
    screens_of(box_foot(a + b, a + b, (ca + cb) / 2), ms, tall - 2 * 0.2, "main")
    level(lo, hi, z0, z1, ms, lip=0.2)
    r, c, r0, r1 = HOOD["ring"]
    ring = box_foot(2 * r, 2 * r, c)
    bs = skins_for(ring, "barLong", "barEnd", "cornerBar")
    screens_of(ring, bs, r1 - r0 - 2 * 0.14, "bar")
    level(ring, ring, r0, r1, bs, lip=0.14, belly="belly")
    for sx in (-1, 1):
        for sy in (-1, 1):
            for k in (0.35, 0.8):
                rod((CX + sx * r * k, CY + sy * r * 0.8, r1), (CX + sx * r * k, CY + sy * r * 0.8, z0), 0.09, "steel", 4)
            # What holds it to the hood, and the hood to the ceiling.
            rod((CX + sx * 8.0, CY + sy * 7.0, z1), (CX + sx * 8.0, CY + sy * 3.4, HOOD["hood"][0][2]), 0.16, "housing", 4)
            for x, y in HOOD["hangers"][0]:
                rod((CX + sx * x, CY + sy * y, HOOD["hood"][0][3]), (CX + sx * x, CY + sy * y, HOOD["hangers"][1]), 0.12, "steel", 4)
    for hx, hy, h0, h1 in HOOD["hood"]:
        box((CX - hx, CY - hy, h0), (CX + hx, CY + hy, h1), "housing")
    w, w0, w1 = HOOD["size"]
    region("barRound", w - 0.36, w1 - w0 - 0.36, "bar", px=24)
    for x, y in HOOD["wall"]:
        way = -1 if x > 0 else 1
        # (Left to right from in front of it.)
        ln = [(CX + x + way * 0.4, CY + y - way * o * w / 2) for o in (-1, 1)]
        panel([(*p, w0) for p in ln], [(*p, w1) for p in ln], "barRound", (way, 0), lip=0.18, thick=0.4)
    return ring, r0


# Bud Walton Arena's own (STYLE=trunk), of 2022 (Daktronics), off a dozen game
# videos (the camera of the sharpest solved from its four pictures' corners; the
# rest agree): four screens leaning out over their feet, the two along the court
# 29 x 16.5 ft and the two across it 23 x 16.5, the score along the foot of each.
# Over them, in the same slope, a head of lit letters: the building's name on
# the long sides, the team's on the short ones. Black corners, all but nothing
# at their feet and 4.5 ft wide at the top, a block of the team's color on them
# beside the letters, its logo under that. A painted sheet underneath. Round it
# six curved hangs of speakers: one over the middle of each screen, one more at
# two of the corners.
TRUNK = {
    # (Half as wide as a picture; how far out its foot is.)
    "long": (14.5, 11.8),
    "end": (11.5, 15.85),
    # (Its foot; how tall it is, up the slope, and how far that takes it out;
    # the head's height, up the same slope; how far up the score goes.)
    "z": 28.2,
    "tall": 16.5,
    "out": 2.0,
    "head": 2.9,
    "bar": 0.2,
    # (Out from the middle; the way it faces.)
    "speakers": [(0.0, 13.8, 0.0, 1.0), (0.0, -13.8, 0.0, -1.0), (18.0, 0.0, 1.0, 0.0), (-18.0, 0.0, -1.0, 0.0), (17.4, -13.4, 0.7, -0.7), (-17.4, 13.4, -0.7, 0.7)],
    "up": 70.0,
}


def build_trunk():
    z0, tall, head = TRUNK["z"], TRUNK["tall"], TRUNK["head"]
    go, up = TRUNK["out"] / tall, math.sqrt(1 - (TRUNK["out"] / tall) ** 2)
    ways = [((0, 1), "long", "Long"), ((1, 0), "end", "End"), ((0, -1), "long", "Long"), ((-1, 0), "end", "End")]

    def at(way, u, t, more=0.0):
        """u to the right of a way's middle as read from in front of it, t feet up its slope."""
        o, k, _ = ways[way % 4]
        d = TRUNK[k][1] + go * t + more
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z0 + up * t)

    def lit(way, a, b, t0, t1, reg, out, more=0.0):
        SIDES.append((face([at(way, a, t0, more), at(way, b, t0, more), at(way, b, t1, more), at(way, a, t1, more)], "screen", out, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))

    split, gap, top = tall * TRUNK["bar"], 0.05, tall + head
    q = math.sqrt(0.5)
    wide = math.dist(at(0, TRUNK["long"][0], top)[:2], at(1, -TRUNK["end"][0], top)[:2])
    region("prow", wide, top, "main", px=20)
    for i, (o, k, name) in enumerate(ways):
        half = TRUNK[k][0]
        out = (o[0], o[1], -go)
        region("main" + name, 2 * half, tall - split - gap, "main")
        region("bar" + name, 2 * half, split - gap, "bar")
        sign = "name" if k == "long" else "nick"
        region(sign, 2 * half, head - 0.3, "name")
        face([at(i, u, t, -0.05) for u, t in ((-half, 0.0), (half, 0.0), (half, top), (-half, top))], "bezel", out)
        lit(i, -half, half, gap, split - gap / 2, "bar" + name, out)
        lit(i, -half, half, split + gap / 2, tall, "main" + name, out)
        lit(i, -half, half, tall + 0.2, top - 0.1, sign, out)
        # The corner to the next one's, its picture as wide as its top (its foot
        # shows the middle of it).
        nh = TRUNK[ways[(i + 1) % 4][1]][0]
        nxt = ways[(i + 1) % 4][0]
        diag = ((o[0] + nxt[0]) * q, (o[1] + nxt[1]) * q, -go)
        # (In rows, or a picture on two triangles bends.)
        n = 5
        for j in range(n):
            t0, t1 = top * j / n, top * (j + 1) / n
            a0, b0, a1, b1 = at(i, half, t0), at(i + 1, -nh, t0), at(i, half, t1), at(i + 1, -nh, t1)
            w0, w1 = (math.dist(a[:2], b[:2]) / wide / 2 for a, b in ((a0, b0), (a1, b1)))
            quad = [a0, b0, b1, a1]
            uvs = [(0.5 - w0, 1 - j / n), (0.5 + w0, 1 - j / n), (0.5 + w1, 1 - (j + 1) / n), (0.5 - w1, 1 - (j + 1) / n)]
            SIDES.append((face(quad, "screen", diag, uvs=uvs), "prow"))
    ring = lambda t, more: [at(i, s * TRUNK[ways[i][1]][0], t, more) for i in range(4) for s in (-1, 1)]
    # Its top, a rail round that; the sheet under it, in its frame.
    face(ring(top, 0.0), "deck", (0, 0, 1))
    foot = [p[:2] for p in ring(0.0, 0.0)]
    inner = inset(foot, 0.3)
    m = len(foot)
    for k in range(m):
        a, b, c, d = foot[k], foot[(k + 1) % m], inner[(k + 1) % m], inner[k]
        face([(*a, z0), (*b, z0), (*c, z0), (*d, z0)], "housing", (0, 0, -1))
    xs, ys = [p[0] for p in inner], [p[1] for p in inner]
    region("belly", max(xs) - min(xs), max(ys) - min(ys), "belly")
    uvs = [((x - min(xs)) / (max(xs) - min(xs)), (y - min(ys)) / (max(ys) - min(ys))) for x, y in inner]
    SIDES.append((face([(*p, z0) for p in inner], "screen", (0, 0, -1), uvs=uvs), "belly"))
    zt = z0 + up * top
    truss(box_foot(18.0, 13.0), zt + 0.3, 2.0, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 8.0, CY + sy * 5.5
            box((x - 0.7, y - 0.6, zt + 2.3), (x + 0.7, y + 0.6, zt + 3.7), "cabinet")
            rod((x, y, zt + 3.7), (x, y, TRUNK["up"]), 0.07, "cable", 4)
    for x, y, fx, fy in TRUNK["speakers"]:
        speaker(CX + x, CY + y, 66.0, boxes=13, w=4.4, h=1.35, d=2.2, up=TRUNK["up"], curl=(-0.5, -0.35), face_to=(fx, fy))
    return None, z0


# Cleveland's own (STYLE=lean), measured off the building's 3D seat views
# (2026-12-22): four big screens, not a box - each a panel by itself in an
# open frame, leaning in toward its foot, no two of them touching. The two
# along the court 56 ft long at the top; the two across it 33 ft wide,
# standing out past the others' ends. At each corner, up top, a grey band
# curves from the gap down and in behind the long screens; underneath it is
# open: the backs of the panels, their ribs, a truss across.
LEAN = {
    # Half its length, how far out its face is: at the top, at its foot.
    "side": ((28.0, 17.0), (27.0, 10.5), 49.7, 80.0),
    "end": ((16.4, 35.5), (16.2, 31.5), 49.8, 80.2),
}
LEAN_THICK = 1.1
# The score's strip along each one's foot (feet, up the panel).
LEAN_BAR = 5.4
# The four up in the corners: how far from the middle, along the court and
# across it, how wide, their foot and top.
LEAN_CORNER = (152.0, 91.9, 38.6, 93.2, 104.6)


def lean_panel(way):
    """One panel: its face the way `way` (0: near, 1: right, 2: far, 3:
    left), its screens the regions mainLong/barLong or mainEnd/barEnd."""
    side = way % 2 == 0
    (h1, o1), (h0, o0), z0, z1 = LEAN["side" if side else "end"]

    def P(u, d, z):
        """u along it (left to right from in front), d out from the middle."""
        if way == 0:
            return (CX + u, CY + d, z)
        if way == 1:
            return (CX + d, CY - u, z)
        if way == 2:
            return (CX - u, CY - d, z)
        return (CX - d, CY + u, z)

    def foot(t):
        h, o = h0 + (h1 - h0) * t, o0 + (o1 - o0) * t
        return [P(-h, o, 0)[:2], P(h, o, 0)[:2], P(h, o - LEAN_THICK, 0)[:2], P(-h, o - LEAN_THICK, 0)[:2]]

    slant = math.hypot(z1 - z0, o1 - o0)
    tb = LEAN_BAR / slant
    zb = z0 + (z1 - z0) * tb
    k = "Long" if side else "End"
    skin = lambda n: [n + k, None, None, None]
    lip = 0.16
    level(foot(0), foot(tb), z0, zb, skin("bar"), top="steel", bottom="steel", lip=lip, cap_top=False, other="steel")
    level(foot(tb), foot(1), zb, z1, skin("main"), top="steel", bottom="steel", lip=lip, cap_bottom=False, other="steel")
    region("bar" + k, h0 + h0 - 2 * RECESS, LEAN_BAR - 2 * lip, "bar")
    region("main" + k, h0 + h1 - 2 * RECESS, slant - LEAN_BAR - 2 * lip, "main")

    # Its back: ribs up it, rails across them, a walkway's truss along its
    # foot.
    def back(u, t, off):
        h, o = h0 + (h1 - h0) * t, o0 + (o1 - o0) * t
        return P(u * h, o - LEAN_THICK - off, z0 + (z1 - z0) * t)

    n = 6 if side else 4
    for i in range(n + 1):
        u = -0.96 + 1.92 * i / n
        rod(back(u, 0.01, 0.25), back(u, 0.99, 0.25), 0.28, "deck", 4)
    for t in (0.22, 0.52, 0.82):
        rod(back(-0.97, t, 0.6), back(0.97, t, 0.6), 0.2, "deck", 4)
    m = 12 if side else 7
    for off in (0.6, 2.6):
        rod(back(-0.97, 0.03, off), back(0.97, 0.03, off), 0.13, "steel", 4)
    for i in range(m):
        a, b = -0.97 + 1.94 * i / m, -0.97 + 1.94 * (i + 1) / m
        rod(back(a, 0.03, 0.6), back(b, 0.03, 2.6), 0.07, "steel", 4)
    return back


def build_lean():
    for way in range(4):
        lean_panel(way)
    (sh1, so1), (sh0, so0), sz0, sz1 = LEAN["side"]
    (eh1, eo1), (eh0, eo0), ez0, ez1 = LEAN["end"]
    # The bands: between a long screen's end and the panel across it, from
    # the top down and in (a quarter of an ellipse).
    N = 9
    drop, deep = 19.0, 5.0
    for sx in (-1, 1):
        for sy in (-1, 1):
            rows = []
            for i in range(N + 1):
                a = math.pi / 2 * i / N
                z = sz1 - 0.3 - drop * math.sin(a)
                # (Behind the long screen's back all the way down.)
                y = so0 + (so1 - so0) * (z - sz0) / (sz1 - sz0) - LEAN_THICK - 0.5 - deep * (1 - math.cos(a))
                t = (z - ez0) / (ez1 - ez0)
                x1 = eo0 + (eo1 - eo0) * t - LEAN_THICK
                x0 = sh0 + (sh1 - sh0) * t - 0.6
                rows.append(((CX + sx * x0, CY + sy * y, z), (CX + sx * x1, CY + sy * y, z)))
            for i in range(N):
                (a0, a1), (b0, b1) = rows[i], rows[i + 1]
                dy, dz = b0[1] - a0[1], b0[2] - a0[2]
                # Its face out (and down), and its inside.
                o = (0, sy * abs(dz), -abs(dy))
                face([a0, a1, b1, b0], "steel", o)
                q = lambda p: (p[0], p[1] - sy * 0.25, p[2] + 0.1)
                face([q(a0), q(a1), q(b1), q(b0)], "deck", (0, -o[1], -o[2]))
    # The frame that holds them: a truss round, inside their tops, two more
    # across, struts down to their feet, the cables up.
    ring = box_foot(2 * sh1 + 6, 2 * so1 - 7)
    truss(ring, sz1 - 3.4, 2.6)
    zr = sz1 - 3.4
    for x in (-16.0, 0.0, 16.0):
        for z in (zr, zr + 2.6):
            rod((CX + x, CY - so1 + 4, z), (CX + x, CY + so1 - 4, z), 0.1, "steel", 5)
        for sy in (-1, 1):
            rod((CX + x, CY, zr), (CX + x, CY + sy * (so0 - 2), sz0 + 1.2), 0.1, "steel", 5)
        rod((CX + x, CY - so0 + 2, sz0 + 1.2), (CX + x, CY + so0 - 2, sz0 + 1.2), 0.12, "steel", 5)
    rod((CX - eo0 + 2, CY, sz0 + 1.2), (CX + eo0 - 2, CY, sz0 + 1.2), 0.12, "steel", 5)
    for x in (-24.0, -8.0, 8.0, 24.0):
        for sy in (-1, 1):
            y = CY + sy * (so1 - 5)
            box((CX + x - 0.7, y - 0.5, zr + 2.6), (CX + x + 0.7, y + 0.5, zr + 3.8), "cabinet")
            for o in (-0.3, 0.3):
                rod((CX + x + o, y, zr + 3.8), (CX + x + o * 3, y, CZ + 2), 0.07, "cable", 5)
    # And one high in each corner of the roof, square to the diagonal.
    x, y, w, z0, z1 = LEAN_CORNER
    for sx in (-1, 1):
        for sy in (-1, 1):
            c = (CX + sx * x, CY + sy * y)
            nx, ny = norm2(-sx, -sy)
            rx, ry = ny, -nx
            pts = [(c[0] - rx * w / 2, c[1] - ry * w / 2), (c[0] + rx * w / 2, c[1] + ry * w / 2)]
            foot = pts + [(px - nx * 1.2, py - ny * 1.2) for px, py in reversed(pts)]
            level(foot, foot, z0, z1, ["name", None, None, None], lip=0.2, other="steel")
            for t in (-0.35, 0.35):
                px, py = c[0] + rx * w * t - nx * 0.6, c[1] + ry * w * t - ny * 0.6
                rod((px, py, z1), (px, py, z1 + 9), 0.09, "cable", 4)
    region("name", w - 2 * RECESS, z1 - z0 - 0.4, "name")
    return None, sz0


# Charlotte's own (STYLE=comb): four big screens facing the four ways, their
# corners cut - the picture, a trapezoid of stats over it, one with the score
# under it - the two along the court lower and closer in than the two at its
# ends (pictures 42.8 x 25.2 and 31.3 x 18 ft, the team's own figures; where
# they hang fitted to a game photo whose camera is solved from the court's
# lines, 2026-12-22); a sign over each. From each end of the long ones out to
# the back of the end ones a wing: a plate arm sloping up, a line of light
# along its foot, open honeycomb under it. Under it all two screens tipped down
# to the floor seats, a cluster of lit hexagons between them. One more in each
# corner of the roof, a hexagon either side of it.
COMB = {
    # Half its width; how far out its face is at the top of the picture, at its
    # foot; the picture's foot and top; then the board's own foot and top.
    "side": (21.4, 15.5, 13.4, 41.1, 66.3, 37.8, 69.8),
    "end": (15.65, 31.2, 28.8, 49.6, 67.6, 46.6, 70.8),
}
# The wings: how far out from the middle line; the arm's foot and top (out
# along the court, z, at two points of each); the honeycomb's foot, its outer
# end there and how much further out a foot up.
COMB_WING = {"y": 11.6, "foot": ((21.0, 58.5), (28.6, 63.3)), "top": ((20.0, 62.0), (28.6, 66.7)), "z": 51.6, "x": 25.9, "lean": 0.16, "in": 13.0}
COMB_THICK = 1.3
# The trapezoids' half widths, as shares of the picture's: against it, at
# their far edge.
COMB_TOP = (0.77, 0.65)
COMB_BAR = (0.76, 0.62)
# The two underneath: half their width, their inner top edge and outer foot
# (out from the middle, z).
COMB_LOW = (8.25, (4.3, 42.0), (11.9, 35.8))
# The corner ones: where (out from the middle along, across), the way they face
# (degrees from along the court), the picture's half width, foot and top - as
# the building's stands, 0.8 of what its seat views have (see arenas.py).
COMB_CORNER = (139.6, 107.5, 36.4, 15.7, 95.5, 112.6)


def comb_screen(pts, reg, out, rect):
    """A screen with these corners, its picture the region's: rect (its left
    top corner, along its top, down its side)."""
    o, a, d = (np.array(v, float) for v in rect)
    uvs = [(float(np.dot(np.array(p) - o, a) / np.dot(a, a)), float(np.dot(np.array(p) - o, d) / np.dot(d, d))) for p in pts]
    SIDES.append((face(pts, "screen", out, uvs=uvs), reg))


def comb_slab(front, back, mat, out):
    """A plate: its face, its back, its edges."""
    face(front, mat, out)
    face(back, mat, tuple(-v for v in out))
    mid = np.mean(front, axis=0)
    for i in range(len(front)):
        j = (i + 1) % len(front)
        e = (np.array(front[i]) + np.array(front[j])) / 2 - mid
        face([front[i], front[j], back[j], back[i]], "trim", tuple(e))


def comb_panel(way):
    """One of the four (0: near, 1: right, 2: far, 3: left)."""
    side = way % 2 == 0
    h, o1, o0, zp0, zp1, z0, z1 = COMB["side" if side else "end"]
    k = "Long" if side else "End"

    def P(u, off, z):
        d = o0 + (o1 - o0) * (z - z0) / (zp1 - z0) - off
        return [(CX + u, CY + d, z), (CX + d, CY - u, z), (CX - u, CY - d, z), (CX - d, CY + u, z)][way]

    out = [(0, 1, 0), (1, 0, 0), (0, -1, 0), (-1, 0, 0)][way]
    ta, tb = (h * v for v in COMB_TOP)
    ba, bb = (h * v for v in COMB_BAR)
    ring = lambda g: [
        (-tb - g, z1 + g), (tb + g, z1 + g), (ta + g, zp1 + g), (h + g, zp1 + g), (h + g, zp0 - g), (ba + g, zp0 - g),
        (bb + g, z0 - g), (-bb - g, z0 - g), (-ba - g, zp0 - g), (-h - g, zp0 - g), (-h - g, zp1 + g), (-ta - g, zp1 + g),
    ]
    edge = ring(0.45)
    comb_slab([P(u, 0.0, z) for u, z in edge], [P(u, COMB_THICK, z) for u, z in edge], "bezel", out)
    f = -0.05
    for reg, pts in (
        ("main" + k, [(-h, zp1), (h, zp1), (h, zp0), (-h, zp0)]),
        ("lower", [(-tb, z1), (tb, z1), (ta, zp1 + 0.25), (-ta, zp1 + 0.25)]),
        ("bar" + k, [(-ba, zp0 - 0.25), (ba, zp0 - 0.25), (bb, z0), (-bb, z0)]),
    ):
        # (A trapezoid's picture is on the part of it that is full height, its
        # slanted ends the color the picture ends in: no letter cut off.)
        w = min(abs(u) for u, _ in pts)
        zt, zb = pts[0][1], pts[2][1]
        a, b, c = P(-w, f, zt), P(w, f, zt), P(-w, f, zb)
        comb_screen([a, b, P(w, f, zb), c], reg, out, (a, np.subtract(b, a), np.subtract(c, a)))
        for s in (-1, 1):
            u = 0.5 + s * 0.494
            tip = max((q for q in pts if q[0] * s > 0), key=lambda q: abs(q[0]))
            if abs(tip[0]) > w + 0.01:
                at = [(s * w, zt), (s * w, zb), tip]
                SIDES.append((face([P(x, f, z) for x, z in at], "screen", out, uvs=[(u, (zt - z) / (zt - zb) * 0.9 + 0.05) for _, z in at]), reg))
        if side or reg != "lower":
            region(reg, 2 * w, zt - zb, "main" if reg.startswith("main") else "bar" if reg.startswith("bar") else "lower")
    # Behind it: ribs, a rail across.
    n = 5 if side else 4
    for i in range(n + 1):
        u = h * (-0.9 + 1.8 * i / n)
        rod(P(u, COMB_THICK + 0.4, zp0), P(u, COMB_THICK + 0.4, zp1), 0.25, "deck", 4)
    for z in (zp0 + 1.0, zp1 - 1.0):
        rod(P(-h * 0.95, COMB_THICK + 0.8, z), P(h * 0.95, COMB_THICK + 0.8, z), 0.22, "deck", 4)
    # The sign over it, on its black head.
    nw, nh = (14.2, 3.2) if side else (10.65, 2.4)
    zn = z1 + 0.7
    for off, way_out in ((0.3, out), (1.5, tuple(-v for v in out))):
        face([P(-nw - 0.6, off, zn + nh + 0.4), P(nw + 0.6, off, zn + nh + 0.4), P(nw + 0.6, off, z1 + 0.4), P(-nw - 0.6, off, z1 + 0.4)], "housing", way_out)
    pts = [P(-nw, 0.22, zn + nh), P(nw, 0.22, zn + nh), P(nw, 0.22, zn), P(-nw, 0.22, zn)]
    comb_screen(pts, "name", out, (pts[0], np.subtract(pts[1], pts[0]), np.subtract(pts[3], pts[0])))
    if side:
        region("name", 2 * nw, nh, "name")


def clip_run(p, q, poly):
    """The part of p-q inside a convex polygon (counter-clockwise), or None."""
    lo, hi = 0.0, 1.0
    for a, b in zip(poly, poly[1:] + poly[:1]):
        nx, ny = a[1] - b[1], b[0] - a[0]
        d0 = nx * (p[0] - a[0]) + ny * (p[1] - a[1])
        d1 = nx * (q[0] - a[0]) + ny * (q[1] - a[1])
        if d0 < 0 and d1 < 0:
            return None
        if d0 * d1 < 0:
            t = d0 / (d0 - d1)
            lo, hi = (max(lo, t), hi) if d0 < 0 else (lo, min(hi, t))
    if hi - lo < 0.04:
        return None
    return tuple((p[0] + (q[0] - p[0]) * t, p[1] + (q[1] - p[1]) * t) for t in (lo, hi))


def comb_wing(sx, sy):
    """One of the four wings (see COMB_WING)."""
    w = COMB_WING
    P = lambda t, z, o=0.0: (CX + sx * t, CY + sy * (w["y"] + o), z)
    on = lambda ln, t: ln[0][1] + (ln[1][1] - ln[0][1]) * (t - ln[0][0]) / (ln[1][0] - ln[0][0])
    out = (0, sy, 0)
    t0, z0 = w["in"], w["z"]
    t1 = lambda z: w["x"] + w["lean"] * (z - z0)
    # Where its foot meets the outer rail.
    te = t1(on(w["foot"], w["x"] + 1.8))
    # The arm: plate either side, its edges.
    tb = w["foot"][1][0]
    arm = [(t0, on(w["foot"], t0)), (tb, on(w["foot"], tb)), (tb, on(w["top"], tb)), (t0, on(w["top"], t0))]
    comb_slab([P(t, z, 0.8) for t, z in arm], [P(t, z, -0.8) for t, z in arm], "plate", out)
    # The light along its foot, both sides.
    for o, d in ((0.86, out), (-0.86, (0, -sy, 0))):
        pts = [P(t, on(w["foot"], t) + dz, o) for t, dz in ((t0, 0.95), (tb, 0.95), (tb, 0.55), (t0, 0.55))]
        SIDES.append((face(pts, "screen", d, uvs=[(0.1, 0.1)] * 4), "belly"))
    # The honeycomb, cut off where its frame is.
    poly = [(t0, z0), (t1(z0), z0), (te, on(w["foot"], te)), (t0, on(w["foot"], t0))]
    a, seen = 2.35, set()
    dx, dz = a * math.sqrt(3), a * 1.5
    for j in range(-1, 9):
        for i in range(-1, 6):
            c = (t1(z0) - 2.1 - i * dx - (dx / 2 if j % 2 else 0.0), z0 - 0.2 + j * dz)
            v = [(c[0] + a * math.sin(math.pi * k / 3), c[1] + a * math.cos(math.pi * k / 3)) for k in range(6)]
            for p, q in zip(v, v[1:] + v[:1]):
                key = tuple(sorted(((round(p[0], 1), round(p[1], 1)), (round(q[0], 1), round(q[1], 1)))))
                run = None if key in seen else clip_run(p, q, poly)
                seen.add(key)
                if run:
                    rod(P(*run[0]), P(*run[1]), 0.34, "gold", 4)
    rod(P(t0, z0), P(t1(z0) + 0.3, z0), 0.42, "gold", 4)
    rod(P(t1(z0), z0 - 0.3), P(te, on(w["foot"], te)), 0.42, "gold", 4)
    # The end screen's back, a grey plate, seen past the wing from the side.
    if sy > 0:
        eh, eo1, eo0, ep0, ep1, ez0, ez1 = COMB["end"]
        lean = lambda z, back: eo0 + (eo1 - eo0) * (z - ez0) / (ep1 - ez0) - back
        q = lambda y, z, b: (CX + sx * lean(z, b), CY + y, z)
        fr = [(-eh, ep0 - 0.4), (eh, ep0 - 0.4), (eh, ep1 + 0.4), (-eh, ep1 + 0.4)]
        comb_slab([q(y * 0.985, z, 2.1) for y, z in fr], [q(y, z, 1.2) for y, z in fr], "back", (-sx, 0, 0))
        for y in (-eh * 0.97, -eh * 0.5, 0, eh * 0.5, eh * 0.97):
            rod(q(y, ep0, 2.2), q(y, ep1, 2.2), 0.2, "steel", 4)


def build_comb():
    for way in range(4):
        comb_panel(way)
    sh, so1, so0, sp0, sp1, sz0, sz1 = COMB["side"]
    eh, eo1, eo0, ep0, ep1, ez0, ez1 = COMB["end"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            comb_wing(sx, sy)
    # The body it all hangs from: a black deck over the middle, its rails, the
    # cables up.
    level(box_foot(2 * sh - 8, 2 * so0 - 5), box_foot(2 * sh - 8, 2 * so0 - 5), sp1 - 1.0, sz1 + 0.6, [None] * 4, lip=0.0, other="housing")
    for sx in (-1, 1):
        box((CX + sx * (sh - 4) - (0 if sx > 0 else eo0 - sh + 2.4), CY - 3.0, sp1 - 0.6), (CX + sx * (sh - 4) + (eo0 - sh + 2.4 if sx > 0 else 0), CY + 3.0, sz1 - 0.4), "housing")
    # The two tipped down at the floor seats, on their arms.
    hw, (oi, zi), (oo, zo) = COMB_LOW
    for sy in (-1, 1):
        q = lambda u, t, off=0.0: (CX + u, CY + sy * (oi + (oo - oi) * t + off * 0.58), zi + (zo - zi) * t + off * 0.81)
        down = (0, -sy * 0.58, -0.81)
        fr = [q(-hw - 0.4, -0.04), q(hw + 0.4, -0.04), q(hw + 0.4, 1.04), q(-hw - 0.4, 1.04)]
        bk = [q(-hw - 0.4, -0.04, 1.0), q(hw + 0.4, -0.04, 1.0), q(hw + 0.4, 1.04, 1.0), q(-hw - 0.4, 1.04, 1.0)]
        comb_slab(fr, bk, "bezel", down)
        # (Read by the seats across from it: its top the inner edge, its left
        # theirs.)
        s = 1 if sy > 0 else -1
        pts = [q(-s * hw * -1, 0.0, -0.06), q(-s * hw, 0.0, -0.06), q(-s * hw, 1.0, -0.06), q(s * hw, 1.0, -0.06)]
        comb_screen(pts, "mainEnd", down, (pts[0], np.subtract(pts[1], pts[0]), np.subtract(pts[3], pts[0])))
        for u in (-hw * 0.8, hw * 0.8):
            rod(q(u, 0.1, 1.0), (CX + u, CY + sy * (oi + 1.0), sp1 - 1.0), 0.25, "steel", 4)
            rod(q(u, 0.9, 1.0), (CX + u, CY + sy * (so0 - 2.2), sp0 + 3.0), 0.25, "steel", 4)
    # The lit hexagons between them (the home team's color).
    a = 1.75
    for j, n in ((-2, 3), (-1, 4), (0, 5), (1, 4), (2, 3)):
        for i in range(n):
            x, y = CX + (i - (n - 1) / 2) * a * 1.86, CY + j * a * 1.62
            z = 45.0 - 0.8 * (2 - abs(j)) + 0.35 * abs(i - (n - 1) / 2)
            hexa = lambda r, zz: [(x + r * math.sin(math.pi * q / 3), y + r * math.cos(math.pi * q / 3), zz) for q in range(6)]
            comb_slab(hexa(a, z), hexa(a, z + 0.6), "trim", (0, 0, -1))
            pts = hexa(a * 0.82, z - 0.04)
            SIDES.append((face(pts, "screen", (0, 0, -1), uvs=[(0.06 + 0.05 * (p[0] - x) / a, 0.06 + 0.05 * (p[1] - y) / a) for p in pts]), "belly"))
    for x in (-7.0, 7.0):
        for y in (-4.0, 4.0):
            rod((CX + x * 0.7, CY + y, 45.4), (CX + x, CY + y, sp1 - 1.0), 0.12, "steel", 4)
    for x in (-13.0, 13.0):
        for y in (-7.0, 7.0):
            box((CX + x - 0.7, CY + y - 0.5, sz1 + 0.6), (CX + x + 0.7, CY + y + 0.5, sz1 + 1.8), "cabinet")
            for o in (-0.3, 0.3):
                rod((CX + x + o, CY + y, sz1 + 1.8), (CX + x + o * 3, CY + y, CZ + 2), 0.07, "cable", 5)
    # One in each corner of the roof, on a black plate, a hexagon each side.
    cx, cy, ang, chw, z0, z1 = COMB_CORNER
    for sx in (-1, 1):
        for sy in (-1, 1):
            n = np.array((-sx * math.cos(math.radians(ang)), -sy * math.sin(math.radians(ang))))
            r = np.array((n[1], -n[0]))
            # (Its left from in front.)
            r = r if n[0] * r[1] - n[1] * r[0] < 0 else -r
            c = np.array((CX + sx * cx, CY + sy * cy))
            q = lambda u, z, o=0.0: (*(c + r * u + n * o), z)
            zc, hh, hx = (z0 + z1) / 2, (z1 - z0) / 2 + 1.0, chw + 11.0
            pl = [(-hx - 7.5, zc + hh * 0.55), (-hx - 3.0, zc + hh), (hx + 3.0, zc + hh), (hx + 7.5, zc + hh * 0.55), (hx + 7.5, zc - hh * 0.55), (hx + 3.0, zc - hh), (-hx - 3.0, zc - hh), (-hx - 7.5, zc - hh * 0.55)]
            out = (*n, 0)
            comb_slab([q(u, z) for u, z in pl], [q(u, z, -1.6) for u, z in pl], "bezel", out)
            pts = [q(-chw, z1, 0.08), q(chw, z1, 0.08), q(chw, z0, 0.08), q(-chw, z0, 0.08)]
            comb_screen(pts, "mainEnd", out, (pts[0], np.subtract(pts[1], pts[0]), np.subtract(pts[3], pts[0])))
            for u0 in (-hx, hx):
                pts = [q(u0 + 6.3 * math.sin(math.pi * i / 3), zc + 6.3 * math.cos(math.pi * i / 3), 0.08) for i in range(6)]
                a, b, d = q(u0 - 6.3, zc + 6.3, 0.08), q(u0 + 6.3, zc + 6.3, 0.08), q(u0 - 6.3, zc - 6.3, 0.08)
                comb_screen(pts, "belly", out, (a, np.subtract(b, a), np.subtract(d, a)))
            for u in (-chw, chw):
                rod(q(u, zc + hh, -0.8), q(u, zc + hh + 9, -0.8), 0.1, "cable", 4)
    region("belly", 12.6, 12.6, "belly")
    return None, COMB_LOW[2][1]


# ---- THE CLOCKS ON THE BACKS OF THE STANCHIONS (STYLE=clocks): one over
# each stanchion's post, where its arm leaves it (as props.py's POST and
# ELBOW have them), on a short stem - the round face with the game clock
# over the shot clock (as the one on top of the board: see arena.ts
# drawShotClock), a bar under it and the little panel under that - its
# faces toward the sidelines, both of them, for the benches, the table
# and the seats along the side (off a real one: Charlotte's, 2025-26).
CLOCK_UD = -8.7
CLOCK_UZ = 14.0
CLOCK_UR = 1.3
CLOCK_UT = 0.36
CLOCK_LIP = 0.09
CLOCK_SINK = 0.05


def clock_drum(X):
    """The round face's drum, its axis across the court: the band round it,
    on each face a lip, the face set back in it."""
    n = 32
    r_in = CLOCK_UR - CLOCK_LIP
    xc = X(CLOCK_UD)

    def ring(r, y):
        return [(xc + r * math.cos(2 * math.pi * i / n), y, CLOCK_UZ + r * math.sin(2 * math.pi * i / n)) for i in range(n)]

    y0, y1 = CY - CLOCK_UT / 2, CY + CLOCK_UT / 2
    a, b = ring(CLOCK_UR, y0), ring(CLOCK_UR, y1)
    for i in range(n):
        j = (i + 1) % n
        m = 2 * math.pi * (i + 0.5) / n
        face([a[i], a[j], b[j], b[i]], "housing", (math.cos(m), 0, math.sin(m)))
    region("clockFace", 2 * r_in, 2 * r_in, "clock")
    for y, w in ((y1, 1), (y0, -1)):
        outer, inner = ring(CLOCK_UR, y), ring(r_in, y)
        sunk = ring(r_in, y - w * CLOCK_SINK)
        for i in range(n):
            j = (i + 1) % n
            face([outer[i], outer[j], inner[j], inner[i]], "trim", (0, w, 0))
            m = 2 * math.pi * (i + 0.5) / n
            face([inner[i], inner[j], sunk[j], sunk[i]], "bezel", (-math.cos(m), 0, -math.sin(m)))
        # (Read from in front of it: from the near side x runs to the right,
        # from the far side to the left.)
        uvs = [(((p[0] - (xc - r_in)) if w > 0 else ((xc + r_in) - p[0])) / (2 * r_in), (CLOCK_UZ + r_in - p[2]) / (2 * r_in)) for p in sunk]
        SIDES.append((face(sunk, "screen", (0, w, 0), uvs=uvs), "clockFace"))


def clock_unit(side):
    X = (lambda d: d) if side == 0 else (lambda d: COURT_W - d)
    lo = lambda d0, d1: (min(X(d0), X(d1)), max(X(d0), X(d1)))
    u = CLOCK_UD
    # The stem up off the top of the post (into it), and the plate it sits on.
    x0, x1 = lo(u - 0.42, u + 0.42)
    box((x0, CY - 0.4, 10.62), (x1, CY + 0.4, 10.74), "steel")
    x0, x1 = lo(u - 0.13, u + 0.13)
    box((x0, CY - 0.13, 10.74), (x1, CY + 0.13, 11.55), "housing")
    # The little panel, its unlit game clock on each face.
    pd, pz0, pz1, pt = 0.85, 11.55, 12.15, 0.17
    x0, x1 = lo(u - pd, u + pd)
    box((x0, CY - pt, pz0), (x1, CY + pt, pz1), "housing")
    region("clockPanel", 2 * (pd - 0.07), pz1 - pz0 - 0.14, "panel")
    for y, w in ((CY + pt + 0.012, 1), (CY - pt - 0.012, -1)):
        xa, xb = (x0 + 0.07, x1 - 0.07) if w > 0 else (x1 - 0.07, x0 + 0.07)
        pts = [(xa, y, pz1 - 0.07), (xb, y, pz1 - 0.07), (xb, y, pz0 + 0.07), (xa, y, pz0 + 0.07)]
        SIDES.append((face(pts, "screen", (0, w, 0), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "clockPanel"))
    # The bar between (no name on it), the neck up to the drum.
    x0, x1 = lo(u - 0.95, u + 0.95)
    box((x0, CY - 0.15, 12.15), (x1, CY + 0.15, 12.55), "trim")
    x0, x1 = lo(u - 0.25, u + 0.25)
    box((x0, CY - 0.12, 12.55), (x1, CY + 0.12, CLOCK_UZ - CLOCK_UR + 0.05), "housing")
    clock_drum(X)


# Foster Pavilion's own (STYLE=gable), of 2024: nothing over center court; a
# screen 108 ft wide hung before each end wall, its top a gable at the roof's
# own slope, its foot cut up at both ends to a short side. All of it one
# screen, laid out on a game night as here: the picture in the middle, each
# team's panel beside it, the rest its ground. Where and how big: off a real
# game photo solved from the court's lines and the building's own seat views,
# 2026-12-23.
GABLE = {
    "x": (-82.0, 181.0),
    # Half its width at its foot and at its sides; z: its foot, its sides'
    # lower and upper ends, its peak.
    "half": (44.0, 54.25),
    "z": (48.0, 55.3, 61.5, 71.0),
    "lip": 0.45,
    "thick": 1.6,
    # The picture's half width, its foot and top; a panel's inner and outer
    # edge, its foot and top.
    "main": (19.0, 48.9, 66.9),
    "team": (19.7, 43.4, 48.9, 62.3),
    "slope": 0.18,  # (the roof's, and its ridge: where its cables go)
    "ridge": 88.5,
}


def build_gable():
    G = GABLE
    hb, hs = G["half"]
    z0, za, zb, zp = G["z"]
    m, m0, m1 = G["main"]
    t0, t1, tz0, tz1 = G["team"]
    region("mainLong", 2 * m, m1 - m0, "main")
    for n in ("teamHome", "teamAway"):
        region(n, t1 - t0, tz1 - tz0, "bar")
    region("field", 0.5, 0.5, "bar")
    hexagon = [(-hb, z0), (hb, z0), (hs, za), (hs, zb), (0.0, zp), (-hs, zb), (-hs, za)]
    e = G["lip"]
    k = (hs - e) / hs
    lit = [(u * k, z0 + e + (z - z0) * (zp - z0 - 2 * e) / (zp - z0)) for u, z in hexagon]
    # (The lit part's foot and top at u.)
    lower = lambda u: float(np.interp(abs(u), [0.0, lit[1][0], lit[2][0]], [lit[1][1], lit[1][1], lit[2][1]]))
    upper = lambda u: float(np.interp(abs(u), [0.0, lit[3][0]], [lit[4][1], lit[3][1]]))
    for x, way in zip(G["x"], (1, -1)):
        # (u left to right from in front of it, off the wall's side of it.)
        P = lambda u, z, off=0.0: (x - way * off, CY - way * u, z)
        out = (way, 0, 0)

        def lit_face(pts, reg, box=None):
            uvs = [(0.5, 0.5)] * len(pts) if box is None else [((u - box[0]) / (box[1] - box[0]), (box[3] - z) / (box[3] - box[2])) for u, z in pts]
            SIDES.append((face([P(*p) for p in pts], "screen", out, uvs=uvs), reg))

        lit_face([(-m, m0), (m, m0), (m, m1), (-m, m1)], "mainLong", (-m, m, m0, m1))
        for a, b, reg in ((-t1, -t0, "teamHome"), (t0, t1, "teamAway")):
            lit_face([(a, tz0), (b, tz0), (b, tz1), (a, tz1)], reg, (a, b, tz0, tz1))
        # The ground round them, in upright pieces.
        us = sorted({q for u in (0.0, m, t0, t1, lit[1][0], lit[2][0]) for q in (-u, u)})
        for a, b in zip(us, us[1:]):
            c = abs(a + b) / 2
            hole = (m0, m1) if c < m else (tz0, tz1) if t0 < c < t1 else None
            for f0, f1 in ([(lower, lambda u: hole[0]), (lambda u: hole[1], upper)] if hole else [(lower, upper)]):
                lit_face([(a, f0(a)), (b, f0(b)), (b, f1(b)), (a, f1(a))], "field")
        n = len(hexagon)
        for i in range(n):
            j = (i + 1) % n
            face([P(*hexagon[i]), P(*hexagon[j]), P(*lit[j]), P(*lit[i])], "bezel", out)
            (ua, a), (ub, b) = hexagon[i], hexagon[j]
            face([P(ua, a), P(ub, b), P(ub, b, G["thick"]), P(ua, a, G["thick"])], "housing", (0, way * -((ua + ub) / 2), ((a + b) / 2 - 58.0) * 4))
        face([P(*p, G["thick"]) for p in hexagon], "back", (-way, 0, 0))
        # Its back's frame, its cables.
        for z in (52.0, 60.0):
            rod(P(-hb, z, G["thick"] + 0.5), P(hb, z, G["thick"] + 0.5), 0.3, "steel", 4)
        for u in (-46.0, -33.0, -11.0, 11.0, 33.0, 46.0):
            top = zp - (zp - zb) * abs(u) / hs
            rod(P(u, 50.0 if abs(u) < hb else 57.0, G["thick"] + 0.5), P(u, top, G["thick"] + 0.5), 0.3, "steel", 4)
            rod(P(u, top - 0.3, G["thick"] + 0.5), P(u, G["ridge"] - G["slope"] * abs(u), G["thick"] + 0.5), 0.09, "cable", 4)
    return None, z0


# The Dean Dome's own (STYLE=quarters), of 2018: none over the floor, a screen
# 100 x 19 ft (its maker's 3024 x 576 LEDs) out over each corner of the bowl.
# Where they hang, how they are tipped: a photo of 2024 and four seat views,
# their cameras solved, within a few feet. As on game nights a picture in the
# middle, a panel to each side of it.
FOURTHS = {
    # The middle of each from the floor's, how high; its width, height, depth.
    "at": (111.0, 104.0, 80.0),
    "size": (100.0, 19.0, 2.4),
    "tip": 11.0,  # (degrees, down at the floor)
    "lip": 0.4,
    # The picture's half width; a panel's inner and outer edge; both their foot
    # and top, from the middle.
    "main": 19.2,
    "team": (19.8, 49.0),
    "tall": (8.9, 8.3),
    "roof": 100.0,
}


def build_quarters():
    G = FOURTHS
    w, h, d = G["size"]
    (ax, ay, az), e = G["at"], G["lip"]
    m, (t0, t1), (mh, th) = G["main"], G["team"], G["tall"]
    tip = math.radians(G["tip"])
    region("mainLong", 2 * m, 2 * mh, "main")
    for n in ("teamHome", "teamAway"):
        region(n, t1 - t0, 2 * th, "bar")
    region("field", 0.5, 0.5, "bar")
    for sx in (-1, 1):
        for sy in (-1, 1):
            nx, ny = norm2(-sx * ax, -sy * ay)
            # (u left to right from in front of it, v up its face, off behind.)
            out = Vector((nx * math.cos(tip), ny * math.cos(tip), -math.sin(tip)))
            up = Vector((nx * math.sin(tip), ny * math.sin(tip), math.cos(tip)))
            right = Vector((ny, -nx, 0.0))
            c = Vector((CX + sx * ax, CY + sy * ay, az))
            P = lambda u, v, off=0.0: tuple(c + right * u + up * v - out * off)

            def lit(a, b, v0, v1, reg):
                uvs = [(0.5, 0.5)] * 4 if reg == "field" else [(0.0, 1.0), (1.0, 1.0), (1.0, 0.0), (0.0, 0.0)]
                SIDES.append((face([P(a, v0), P(b, v0), P(b, v1), P(a, v1)], "screen", out, uvs=uvs), reg))

            hw, hh = w / 2, h / 2
            iw, ih = hw - e, hh - e
            lit(-m, m, -mh, mh, "mainLong")
            for s_, reg in ((-1, "teamHome"), (1, "teamAway")):
                a, b = sorted((s_ * t0, s_ * t1))
                lit(a, b, -th, th, reg)
                for v0, v1 in ((-ih, -th), (th, ih)):
                    lit(a, b, v0, v1, "field")
                for u0, u1 in ((m, t0), (t1, iw)):
                    lit(*sorted((s_ * u0, s_ * u1)), -ih, ih, "field")
            for v0, v1 in ((-ih, -mh), (mh, ih)):
                lit(-m, m, v0, v1, "field")
            rim, ins = [[(-x, -y), (x, -y), (x, y), (-x, y)] for x, y in ((hw, hh), (iw, ih))]
            for i in range(4):
                j = (i + 1) % 4
                face([P(*rim[i]), P(*rim[j]), P(*ins[j]), P(*ins[i])], "bezel", out)
                mid = [(rim[i][k] + rim[j][k]) / 2 for k in (0, 1)]
                face([P(*rim[i]), P(*rim[j]), P(*rim[j], d), P(*rim[i], d)], "housing", right * mid[0] + up * mid[1])
            face([P(*q, d) for q in rim], "back", -out)
            # What it hangs by: a bar across its back, cables up to the roof.
            rod(P(-hw + 2, hh - 2.0, d + 0.5), P(hw - 2, hh - 2.0, d + 0.5), 0.35, "steel", 4)
            rod(P(-hw + 2, -hh + 2.0, d + 0.5), P(hw - 2, -hh + 2.0, d + 0.5), 0.35, "steel", 4)
            for u in (-42.0, -21.0, 0.0, 21.0, 42.0):
                x, y, z = P(u, hh - 2.0, d + 0.5)
                rod(P(u, -hh + 2.0, d + 0.5), (x, y, z), 0.25, "steel", 4)
                rod((x, y, z), (x, y, G["roof"]), 0.09, "cable", 4)
    return None, az - h / 2


def build_clocks():
    for side in (0, 1):
        clock_unit(side)
    return None, None


# The Robins Center's own (STYLE=disc), of 2013: a drum over center court, the
# building's name round its head four times, the score on one screen right
# round under it, a ring of cabinets hung from that and another tipped out
# under them, a round sheet with the home team's mark on it below all; over
# each corner of the bowl, on the front of its terrace, a big screen between two
# signs in lit frames, the school's name along the band over it. Its sizes: two
# photos placed against the court's own lines, what both see triangulated
# (2026-12-23).
DISC = {
    # (How far round, foot, top.)
    "name": (10.8, 35.0, 36.9),
    "bar": (10.2, 32.3, 35.0),
    "sheet": (8.6, 26.1),
    "hung": (8.3, 29.6, 32.2),
    "tipped": (7.0, 28.2),
    "up": 56.0,
    # (Its corners': along the court and across it from the middle of the
    # floor, from the side round to the end; feet out in front of the terrace's
    # front, foot, top.)
    "main": ((86.7, 84.1), (110.9, 63.2), 27.5, 41.5),
    "signs": (((72.6, 89.2), (83.9, 85.1)), ((112.4, 60.6), (117.6, 50.8))),
    "sign": (30.5, 41.0),
    # (The school's name on the band: its two ends, foot, top.)
    "band": ((83.4, 80.21), (106.7, 60.19), 49.1, 50.9),
}


def build_disc():
    N = 32
    ring = lambda r, n=N: oval_foot(2 * r, 2 * r, n)
    r, z0, z1 = DISC["name"]
    head = ring(r)
    sk = ["name"] * N
    screens_of(head, sk, z1 - z0 - 0.3, "name", repeat=4, offset=-N // 8)
    level(head, head, z0, z1, sk, lip=0.15, top="deck", repeat=4, offset=-N // 8)
    r, z0, z1 = DISC["bar"]
    drum = ring(r)
    sk = ["barRound"] * N
    screens_of(drum, sk, z1 - z0 - 0.2, "bar", repeat=4, offset=-N // 8)
    level(drum, drum, z0, z1, sk, lip=0.1, cap_top=False, repeat=4, offset=-N // 8)
    # The cabinets under it, and the ones tipped out under those.
    r, z0, z1 = DISC["hung"]
    rt, zt = DISC["tipped"]
    for k in range(8):
        a = 2 * math.pi * (k + 0.5) / 8
        ax, ay = (math.cos(a), math.sin(a), 0.0), (-math.sin(a), math.cos(a), 0.0)
        oriented_box((CX + ax[0] * (r - 0.9), CY + ax[1] * (r - 0.9), (z0 + z1) / 2), ax, ay, (0, 0, 1), 0.9, 1.25, (z1 - z0) / 2, ("grille", "cabinet"))
        t = math.radians(35.0)
        f = (ax[0] * math.cos(t), ax[1] * math.cos(t), -math.sin(t))
        u = (ax[0] * math.sin(t), ax[1] * math.sin(t), math.cos(t))
        oriented_box((CX + ax[0] * rt, CY + ax[1] * rt, zt), f, ay, u, 0.75, 0.85, 1.15, ("grille", "cabinet"))
        rod((CX + ax[0] * (rt - 0.6), CY + ax[1] * (rt - 0.6), zt), (CX + ax[0] * (rt - 0.6), CY + ax[1] * (rt - 0.6), z1), 0.1, "steel", 4)
    # The sheet: a wheel of white steel over it, the mark under it.
    r, zs = DISC["sheet"]
    rim = ring(r)
    region("sheet", 2 * r, 2 * r, "belly", px=14)
    SIDES.append((face([(*p, zs) for p in rim], "screen", (0, 0, -1), uvs=[((x - CX) / (2 * r) + 0.5, (y - CY) / (2 * r) + 0.5) for x, y in rim]), "sheet"))
    face([(*p, zs + 0.05) for p in rim], "plate", (0, 0, 1))
    for i in range(N):
        rod((*rim[i], zs + 0.08), (*rim[(i + 1) % N], zs + 0.08), 0.14, "truss", 4)
    for k in range(8):
        a = 2 * math.pi * k / 8
        e = (CX + r * math.cos(a), CY + r * math.sin(a))
        rod((CX, CY, zs + 0.15), (*e, zs + 0.15), 0.08, "truss", 4)
        if k % 2:
            rod((*e, zs), (CX + (e[0] - CX) * 0.95, CY + (e[1] - CY) * 0.95, DISC["bar"][1]), 0.04, "cable", 4)
    # Its cables.
    for k in range(4):
        a = math.pi / 4 + math.pi / 2 * k
        x, y = CX + 7.5 * math.cos(a), CY + 7.5 * math.sin(a)
        rod((x, y, DISC["name"][2]), (x, y, DISC["up"]), 0.08, "cable", 4)
    # On the terraces' fronts.
    a, b, m0, m1 = DISC["main"]
    region("mainEnd", math.dist(a, b) - 0.6, m1 - m0 - 0.6, "main", px=14)
    s0, s1 = DISC["sign"]
    wide = lambda q: math.dist(*q)
    region("crest", wide(DISC["signs"][0]) - 1.8, s1 - s0 - 0.8, "lower")
    region("door", wide(DISC["signs"][1]) - 1.8, s1 - s0 - 0.8, "lower", px=14)
    region("field", 0.5, 0.5, "bar")
    c, d, b0, b1 = DISC["band"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            at = lambda p: (CX + sx * p[0], CY + sy * p[1])

            def line(p, q, off, t0=0.0, t1=1.0):
                # From p to q on the plan, off the wall toward the floor, left
                # to right from in front of it; the way it faces.
                p, q = at(p), at(q)
                o = facing_floor((p, q))
                if (q[0] - p[0]) * -o[1] + (q[1] - p[1]) * o[0] > 0:
                    p, q = q, p
                e = [(p[0] + (q[0] - p[0]) * t + o[0] * off, p[1] + (q[1] - p[1]) * t + o[1] * off) for t in (t0, t1)]
                return e, o

            e, o = line(a, b, 0.9, 0.01, 0.99)
            panel([(*p, m0) for p in e], [(*p, m1) for p in e], "mainEnd", o, lip=0.3, thick=0.8)
            for reg, (p, q) in zip(("crest", "door"), DISC["signs"]):
                g = 0.4 / math.dist(p, q)
                e, o = line(p, q, 0.45, g, 1 - g)
                lit = lambda p0, p1, z0, z1: SIDES.append((face([(*p0, z0), (*p1, z0), (*p1, z1), (*p0, z1)], "screen", (*o, 0), uvs=[(0.5, 0.5)] * 4), "field"))
                # (The lit frame, the sign standing in it.)
                w = 0.5 / math.dist(*e)
                mix = lambda t: (e[0][0] + (e[1][0] - e[0][0]) * t, e[0][1] + (e[1][1] - e[0][1]) * t)
                lit(e[0], e[1], s0, s0 + 0.5)
                lit(e[0], e[1], s1 - 0.5, s1)
                lit(e[0], mix(w), s0 + 0.5, s1 - 0.5)
                lit(mix(1 - w), e[1], s0 + 0.5, s1 - 0.5)
                f = [(x + o[0] * 0.3, y + o[1] * 0.3) for x, y in (mix(w), mix(1 - w))]
                panel([(*x, s0 + 0.5) for x in f], [(*x, s1 - 0.5) for x in f], reg, o, lip=0.1, thick=0.3)
            e, o = line(c, d, 0.12)
            letters([(*p, b0) for p in e], [(*p, b1) for p in e], "band", o)
    return None, DISC["sheet"][1]


# Assembly Hall's own (STYLE=trestle), off four photos of one game (their
# cameras solved, see arenas.py _assembly): two big screens along the court and
# a smaller one at each end, every one leaning in at its foot and bowed out,
# each the picture between a panel per team and the score along its foot; held
# apart on bare pale trusses, open at the corners. The building's name standing
# on the long ones. All of it hung from two beams across the building.
TRESTLE = {
    # Half how wide, z of the foot and the top, how far out each is; how much
    # further its middle is, how much lower.
    "long": (15.5, 24.8, 42.5, 5.3, 7.7, 0.5, 0.2),
    "end": (9.7, 28.3, 38.7, 19.4, 21.3, 1.1, 0.9),
    # The score's strip and the teams' panels: how much of its height, of its
    # width.
    "bar": 0.17,
    "team": 0.18,
    "name": (13.4, 2.3),
    "beams": (4.9, 14.0, 59.6),
    "hang": 84.0,
}


def build_trestle():
    n, lip = 6, 0.06
    T = TRESTLE

    def part(o, key, reg, a, b, lo, hi):
        # (So far across, so far up it; left to right from in front.)
        w, z0, z1, d0, d1, bow, sag = T[key]

        def at(t, k):
            m = 1 - t * t
            d, z = d0 + (d1 - d0) * k + bow * m, z0 + (z1 - z0) * k - sag * m
            return (CX + o[0] * d + o[1] * w * t, CY + o[1] * d - o[0] * w * t, z)

        ts = [a + (b - a) * i / n for i in range(n + 1)] if b - a > 1 else [a, b]
        panel([at(t, lo) for t in ts], [at(t, hi) for t in ts], reg, o, lip=lip, thick=0.7)

    bar, team = T["bar"], 1 - 2 * T["team"]
    for s in (1, -1):
        for o, key, end in (((0, s), "long", "Long"), ((s, 0), "end", "End")):
            part(o, key, "main" + end, -1, team, bar, 1)
            part(o, key, "teamHome", team, 1, (1 + bar) / 2, 1)
            part(o, key, "teamAway", team, 1, bar, (1 + bar) / 2)
            part(o, key, "bar" + end, -1, 1, 0, bar)
        w, _, z1, _, d1, bow, _ = T["long"]
        nw, nh = T["name"]
        line = lambda z: [(CX - s * nw * t, CY + s * (d1 - 0.35), z) for t in (-1, 1)][:: -1]
        letters(line(z1 + 0.25), line(z1 + 0.25 + nh), "name", (0, s))
        for t in (-0.8, 0.0, 0.8):
            rod((CX + nw * t, CY + s * (d1 - 0.5), z1 - 0.3), (CX + nw * t, CY + s * (d1 - 0.5), z1 + 0.4), 0.1, "steel", 4)

    # The trusses out to the ends' screens: a high pair and a low one either
    # side, two chords and the web between; posts where they start.
    def flat_truss(a, b, z0, z1, k=4):
        p = lambda t, z: (a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t, z)
        for z in (z0, z1):
            rod(p(0, z), p(1, z), 0.2, "plate", 4)
        for i in range(k):
            rod(p(i / k, z1 if i % 2 else z0), p((i + 1) / k, z0 if i % 2 else z1), 0.12, "plate", 4)

    for sx in (-1, 1):
        for sy in (-1, 1):
            for y0, y1 in ((5.6, 7.4), (2.6, 4.4)):
                flat_truss((CX + sx * 12.6, CY + sy * y0), (CX + sx * 19.6, CY + sy * y1), 35.0, 38.2)
                flat_truss((CX + sx * 12.6, CY + sy * (y0 - 1.0)), (CX + sx * 18.4, CY + sy * (y1 - 1.0)), 28.6, 31.6)
            for y0, y1 in ((4.2, 6.2), (2.0, 3.0)):
                rod((CX + sx * 12.6, CY + sy * y0, 26.6), (CX + sx * 12.6, CY + sy * y1, 41.4), 0.2, "plate", 4)
        # (The dark cloth behind them.)
        for o in (-1, 1):
            face([(CX + sx * 12.2 + o * 0.03, CY + y, z) for y, z in ((-4.4, 26.0), (4.4, 26.0), (6.4, 41.8), (-6.4, 41.8))], "grille", (o, 0, 0))
    # Inside: its dark box and deck, and hung under it the pale panel, a lens
    # cut off at its ends.
    for a, b, z, o in ((12.2, 4.4, 26.0, -1), (12.2, 6.4, 41.8, 1)):
        face([(CX - a, CY - b, z), (CX + a, CY - b, z), (CX + a, CY + b, z), (CX - a, CY + b, z)], "deck", (0, 0, o))
    lens = [(10.6, 0.9), (8.0, 2.75), (5.0, 4.0), (0.0, 4.8), (-5.0, 4.0), (-8.0, 2.75), (-10.6, 0.9)]
    lens += [(x, -y) for x, y in reversed(lens)]
    face([(CX + x, CY + y, 25.4) for x, y in lens], "truss", (0, 0, -1))
    for (x0, y0), (x1, y1) in zip(lens, lens[1:] + lens[:1]):
        face([(CX + x0, CY + y0, 25.4), (CX + x1, CY + y1, 25.4), (CX + x1, CY + y1, 25.7), (CX + x0, CY + y0, 25.7)], "deck", (x0 + x1, y0 + y1, 0))
    box((CX - 4.6, CY - 3.4, 41.8), (CX + 4.6, CY + 3.4, 45.6), "cabinet")
    truss(box_foot(24.4, 11.6), 42.0, 2.6, "trim")
    # What it hangs from.
    bx, by, bz = T["beams"]
    for sx in (-1, 1):
        flat_truss((CX + sx * bx, CY - by), (CX + sx * bx, CY + by), bz, bz + 1.5, 10)
        for sy in (-1, 1):
            rod((CX + sx * bx, CY + sy * 5.0, 44.6), (CX + sx * bx, CY + sy * 5.0, bz), 0.08, "cable", 4)
            rod((CX + sx * bx, CY + sy * 11.0, bz + 1.5), (CX + sx * bx, CY + sy * 11.0, T["hang"]), 0.08, "cable", 4)
    return None, T["long"][1]


# The JMA Wireless Dome's own (STYLE=stadium), off its basketball seat views and
# a 2022 photograph (see arenas.py _syracuse): over the middle of the football
# field, not the court - for basketball let down to right behind the stand
# across the field - four screens 62 ft wide, each bowed in a little,
# a narrow one across each corner, open in the middle with a ring of screen
# round its inside facing in. One flat on the wall over each end's top rows
# between two signs, another out from the wall over the far right corner, and
# on the back of the stand across the field a small one of the score. All from
# the field's middle, so far past the court's.
STADIUM = {
    "middle": 130.0,
    # Half how wide, how far out, how far its middle bows in; foot and top.
    "main": (31.0, 37.0, 1.6, 38.0, 59.5),
    # The ring inside: how far out, how far round its corners are; foot, top.
    "ring": (29.6, 9.0, 39.4, 44.4),
    "hang": 150.0,
    # The ends': how far out, half how wide, foot and top; a sign beside it:
    # how wide, its top.
    "end": (299.0, 21.3, 77.5, 95.2, 10.2, 91.0),
    # The corner's: how far out along the way its wall looks (40 degrees off
    # the court's), from and to along that wall, foot and top; its signs.
    "corner": (289.0, 52.5, 88.0, 79.3, 92.2, 7.0, 87.4),
    # The one on the stand: how far from the court's middle, half how wide,
    # foot and top; a sign beside it, foot and top.
    "stand": (133.0, 15.6, 22.0, 29.0, 6.3, 22.0, 29.0),
}


def build_stadium():
    S = STADIUM
    my = CY + S["middle"]
    half, d, bow, z0, z1 = S["main"]
    n = 4
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    # (So far to the right of a way's middle as read from in front of it, out.)
    at = lambda o, u, e, z: (CX + o[0] * e + o[1] * u, my + o[1] * e - o[0] * u, z)
    for i, o in enumerate(ways):
        ts = [2 * k / n - 1 for k in range(n + 1)]
        line = lambda z, o=o, ts=ts: [at(o, half * t, d - bow * (1 - t * t), z) for t in ts]
        panel(line(z0), line(z1), "mainLong", o, lip=0.4, thick=2.2)
        nxt = ways[(i + 1) % 4]
        # (From this one's right edge to the next one's left.)
        diag = (o[0] + nxt[0], o[1] + nxt[1])
        a, b = at(o, half + 0.05, d, 0), at(nxt, -half - 0.05, d, 0)
        panel([(a[0], a[1], z0), (b[0], b[1], z0)], [(a[0], a[1], z1), (b[0], b[1], z1)], "cornerMain", diag, lip=0.4, thick=2.2)
    # The ring inside, its corners cut: what the score's strip shows on each
    # side, the corners plain.
    r, c, r0, r1 = S["ring"]
    region("barRound", 2 * (r - c), r1 - r0 - 0.3, "bar")
    region("edge", 1, 1, "belly")
    for i, o in enumerate(ways):
        nxt = ways[(i + 1) % 4]
        p, q = at(o, -(r - c), r, 0), at(o, r - c, r, 0)
        w = at(nxt, -(r - c), r, 0)
        for a, b, reg, out in ((q, p, "barRound", (-o[0], -o[1], 0)), (w, q, "edge", (-o[0] - nxt[0], -o[1] - nxt[1], 0))):
            SIDES.append((face([(a[0], a[1], r0 + 0.15), (b[0], b[1], r0 + 0.15), (b[0], b[1], r1 - 0.15), (a[0], a[1], r1 - 0.15)], "screen", out, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
            face([(a[0], a[1], r0), (b[0], b[1], r0), (b[0], b[1], r1), (a[0], a[1], r1)], "housing", (-out[0], -out[1], 0))
            face([(a[0], a[1], r0), (b[0], b[1], r0), (b[0] - out[0] * 1.2, b[1] - out[1] * 1.2, r0), (a[0] - out[0] * 1.2, a[1] - out[1] * 1.2, r0)], "housing", (0, 0, -1))
    # Its frame, open: two trusses each way over its top, ribs down behind the
    # screens, the cables up to the roof.
    for s in (-1, 1):
        for f in (lambda a, z, s=s: (CX + a, my + s * 14.0, z), lambda a, z, s=s: (CX + s * 14.0, my + a, z)):
            for z in (z1 - 3.4, z1 - 0.4):
                rod(f(-d + 2.4, z), f(d - 2.4, z), 0.3, "housing", 4)
            m = 8
            for k in range(m):
                a, b = (-1 + 2 * k / m) * (d - 2.4), (-1 + 2 * (k + 1) / m) * (d - 2.4)
                rod(f(a, z1 - 3.4 if k % 2 else z1 - 0.4), f(b, z1 - 0.4 if k % 2 else z1 - 3.4), 0.18, "housing", 4)
        for t in (-1, 1):
            rod((CX + s * 14.0, my + t * 14.0, z1), (CX + s * 14.0, my + t * 14.0, S["hang"]), 0.14, "cable", 4)
            rod((CX + s * 26.0, my + t * 26.0, r1), (CX + s * 26.0, my + t * 26.0, z1 - 1.0), 0.22, "housing", 4)
    for o in ways:
        for u in (-24.0, -8.0, 8.0, 24.0):
            rod(at(o, u, r + 0.6, r0 + 0.4), at(o, u, d - bow - 2.4, z1 - 1.0), 0.2, "housing", 4)
    for sx in (-1, 1):
        speaker(CX + sx * 3.0, my, z1 - 4.0, boxes=6, w=3.4, h=1.2, d=2.2, up=z1 - 0.4, curl=(0.4, 0.6), face_to=(sx, 0))

    def sign(a, b, lo, hi, out):
        panel([(*a, lo), (*b, lo)], [(*a, hi), (*b, hi)], "scoreCorner", out, lip=0.2, thick=0.8)

    # The ends' walls' (left to right from in front).
    e, hw, w0, w1, sw, s1 = S["end"]
    for s in (-1, 1):
        y = my + s * e
        P = lambda u, y=y, s=s: (CX - s * u, y)
        panel([(*P(-hw), w0), (*P(hw), w0)], [(*P(-hw), w1), (*P(hw), w1)], "mainEnd", (0, -s), lip=0.25, thick=1.0)
        sign(P(-hw - 0.1 - sw), P(-hw - 0.1), w0, s1, (0, -s))
        sign(P(hw + 0.1), P(hw + 0.1 + sw), w0, s1, (0, -s))
    # The corner's.
    e, t0, t1, w0, w1, sw, s1 = S["corner"]
    cs, sn = math.cos(math.radians(40)), math.sin(math.radians(40))
    P = lambda t: (CX + e * cs - t * sn, my - e * sn - t * cs)
    out = (-cs, sn)
    panel([(*P(t1), w0), (*P(t0), w0)], [(*P(t1), w1), (*P(t0), w1)], "doorWide", out, lip=0.25, thick=1.0)
    sign(P(t1 + 0.1 + sw), P(t1 + 0.1), w0, s1, out)
    sign(P(t0 - 0.1), P(t0 - 0.1 - sw), w0, s1, out)
    # The stand's own, the score toward the court, on legs behind it.
    e, hw, w0, w1, sw, s0, s1 = S["stand"]
    region("scoreCase", 2 * hw - 0.4, w1 - w0 - 0.4, "bar", px=36)
    y = CY + e
    P = lambda u: (CX - u, y)
    panel([(*P(-hw), w0), (*P(hw), w0)], [(*P(-hw), w1), (*P(hw), w1)], "scoreCase", (0, -1), lip=0.2, thick=1.0)
    sign(P(-hw - 0.1 - sw), P(-hw - 0.1), s0, s1, (0, -1))
    sign(P(hw + 0.1), P(hw + 0.1 + sw), s0, s1, (0, -1))
    for u in (-20.0, -7.0, 7.0, 20.0):
        rod((CX + u, y + 1.3, 17.0), (CX + u, y + 1.3, w1), 0.3, "housing", 4)
    return None, z0
# Gampel Pavilion's own (STYLE=billboard), off photos of 2024 to 2026 (their
# cameras solved, see arenas.py _gampel): nothing over center court but the
# speakers; over each end's top row a wall of screen 20 x 120 ft (the maker's own
# figures, and the photos'), all one face but laid out as five: the score stood
# on end, the home team's panel, the picture, the road team's, a narrow one. The
# team's name in lit letters along the top of its middle. (The narrow one is the
# sponsors'; here the home team's mark.)
BILLBOARD = {
    # How far from the middle of the floor their faces are; half how wide; foot
    # and top.
    "x": 140.0,
    "half": 60.0,
    "z": (43.0, 63.0),
    # Left to right from in front.
    "row": (("scoreTower", 12.0), ("wallHome", 28.5), ("mainLong", 39.0), ("wallAway", 28.5), ("crestTall", 12.0)),
    # The letters: half how long, foot, top.
    "name": (22.0, 63.5, 67.3),
}


def build_billboard():
    B_ = BILLBOARD
    z0, z1 = B_["z"]
    lip = 0.1
    for way in (1, -1):
        # (The score at the near side's end of both.)
        x = CX - way * B_["x"]
        at = lambda u: (x, CY - way * u)  # noqa: B023
        u = -B_["half"]
        row = B_["row"] if way > 0 else (B_["row"][-1], *B_["row"][1:-1], B_["row"][0])
        for reg, w in row:
            region(reg, w, z1 - z0, "main", {"scoreTower": 24, "wallHome": 18, "wallAway": 18, "crestTall": 16}.get(reg))
            a, b = u, u + w
            u = b
            SIDES.append((face([(*at(a), z0 + lip), (*at(b), z0 + lip), (*at(b), z1 - lip), (*at(a), z1 - lip)], "screen", (way, 0, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
        # The case round it all: a thin edge, its back.
        h = B_["half"]
        back = x - way * 1.4
        for u0, u1, a, b in ((-h, h, z0, z0 + lip), (-h, h, z1 - lip, z1)):
            face([(*at(u0), a), (*at(u1), a), (*at(u1), b), (*at(u0), b)], "bezel", (way, 0, 0))
        for z, o in ((z0, -1), (z1, 1)):
            face([(*at(-h), z), (*at(h), z), (back, at(h)[1], z), (back, at(-h)[1], z)], "housing", (0, 0, o))
        for s in (-1, 1):
            face([(*at(s * h), z0), (*at(s * h), z1), (back, at(s * h)[1], z1), (back, at(s * h)[1], z0)], "housing", (0, -way * s, 0))
        face([(back, at(-h)[1], z0), (back, at(h)[1], z0), (back, at(h)[1], z1), (back, at(-h)[1], z1)], "deck", (-way, 0, 0))
        nw, n0, n1 = B_["name"]
        line = lambda z: [(x - way * 0.4, CY - way * t * nw, z) for t in (-1, 1)]  # noqa: B023
        letters(line(n0), line(n1), "teamSign", (way, 0))
        for t in (-0.8, -0.4, 0.0, 0.4, 0.8):
            y = CY + nw * t
            rod((x - way * 0.7, y, z1), (x - way * 0.7, y, n1 - 0.6), 0.09, "steel", 4)
    return None, z0


# The Fertitta Center's own (STYLE=letterbox), measured off photos from its seats
# (2025): none over the floor, a screen 59.5 x 13.5 ft on the black wall over
# each end's rows, off to the far side at the right one, to the near side at the
# left - the one end the other turned round. As on game nights the score on its
# left, the picture in its middle, a panel on its right (there its sponsors';
# here the home team's).
LETTERBOX = {
    # How far from the middle of the floor their faces are, how far to the left
    # of the basket (from in front) their middles; half how wide; foot and top.
    "x": 135.3,
    "off": 13.25,
    "half": 29.75,
    "z": (24.0, 37.5),
    # Left to right from in front.
    "row": (("scorePanel", 18.6), ("mainLong", 24.2), ("wallHome", 16.7)),
}


def build_letterbox():
    B_ = LETTERBOX
    z0, z1 = B_["z"]
    h, lip = B_["half"], 0.12
    for way in (1, -1):
        x = CX - way * B_["x"]
        at = lambda u: (x, CY + way * (B_["off"] - u))  # noqa: B023
        u = -h
        for reg, w in B_["row"]:
            region(reg, w, z1 - z0 - 2 * lip, "main")
            a, b = u, u + w
            u = b
            SIDES.append((face([(*at(a), z0 + lip), (*at(b), z0 + lip), (*at(b), z1 - lip), (*at(a), z1 - lip)], "screen", (way, 0, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
        # Its thin edge, its sides back to the wall.
        back = x - way * 1.05
        for a, b in ((z0, z0 + lip), (z1 - lip, z1)):
            face([(*at(-h), a), (*at(h), a), (*at(h), b), (*at(-h), b)], "bezel", (way, 0, 0))
        for z, o in ((z0, -1), (z1, 1)):
            face([(*at(-h), z), (*at(h), z), (back, at(h)[1], z), (back, at(-h)[1], z)], "housing", (0, 0, o))
        for s in (-1, 1):
            face([(*at(s * h), z0), (*at(s * h), z1), (back, at(s * h)[1], z1), (back, at(s * h)[1], z0)], "housing", (0, -way * s, 0))
    return None, z0


# McKale Center's own (STYLE=tub), off the four photos of its seat views whose
# cameras are solved best (from the court's lines), 2026-12-24: four screens
# leaning out as they go up, a narrow one across each corner; a ring under them
# and a wider one over them, round; between the screens and the lower ring a
# gray sill, the building's name on it; over it all a black band (its sponsors'
# signs, left off). A long low board hung over the first rows of the upper level
# at each end: the score between the two teams.
TUB = {
    # Its screens' foot: z, half how wide each is, how far out; their top.
    "main": (37.5, 9.45, 10.94, 47.6, 12.2),
    # The rings: how far out, z.
    "low": (10.05, 32.4, 35.7),
    "ring": (14.4, 47.9, 51.3),
    "band": (13.75, 51.3, 53.7),
    "name": (4.3, 1.05),  # (half how wide, how tall)
    # Each end's: how far out from the middle, half as wide, z; how much of it
    # either team's panel is.
    "ends": (119.5, 30.4, 50.6, 55.5, 0.127),
    "hang": 66.0,
}


def build_tub():
    T = TUB
    z0, half, d0, z1, d1 = T["main"]
    lo, hi = box_foot(2 * d0, 2 * d0, d0 - half), box_foot(2 * d1, 2 * d1, d1 - half)
    mid = [((p[0] + q[0]) / 2, (p[1] + q[1]) / 2) for p, q in zip(lo, hi)]
    skins = skins_for(lo, "mainLong", "mainLong", "cornerMain")
    screens_of(mid, skins, math.hypot(z1 - z0, d1 - d0) - 0.3, "main")
    level(lo, hi, z0, z1, skins, top="deck", bottom="trim", lip=0.15)
    # The rings: four pictures round each, one to a side.
    m = 48
    for k, reg, kind in (("low", "lower", "lower"), ("ring", "barLong", "bar")):
        r, a, b = T[k]
        foot = oval_foot(2 * r, 2 * r, m)
        screens_of(foot, [reg] * m, b - a - 0.2, kind, 4, -m // 8)
        level(foot, foot, a, b, [reg] * m, top="deck", bottom="housing", lip=0.1, repeat=4, offset=-m // 8)
    r, a, b = T["band"]
    foot = oval_foot(2 * r, 2 * r, m)
    level(foot, foot, a, b, [None] * m, top="deck", cap_bottom=False)
    # The sill: from the lower ring out to the screens' feet, dark up in its
    # corners; the name on it, a pale box at each corner.
    r, _, zl = T["low"]
    n = 12
    nw, nh = T["name"]
    region("name", 2 * nw, nh, "name")
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        def at(t, k, off=0.0):
            # (t: -1 to 1 along the side, left to right from in front; k: up it.)
            a = t * math.pi / 4
            u, d = r * math.sin(a), r * math.cos(a)
            u, d = u + (half * t - u) * k, d + (d0 - d) * k + off
            return (CX + ox * d + oy * u, CY + oy * d - ox * u, zl + (z0 - zl) * k)

        top = lambda t: 1.0 if abs(t) < 0.55 else 1.0 - 0.8 * ((abs(t) - 0.55) / 0.45) ** 0.8
        out = (ox, oy, -0.5)
        for i in range(n):
            t, v = -1 + 2 * i / n, -1 + 2 * (i + 1) / n
            face([at(t, 0), at(v, 0), at(v, top(v)), at(t, top(t))], "plate", out)
            if min(top(t), top(v)) < 1:
                pts = [at(t, top(t)), at(v, top(v)), at(v, 1.0), at(t, 1.0)]
                face([p for i_, p in enumerate(pts) if p not in pts[:i_]], "trim", out)
        # (Under the corner's screen, back to the ring.)
        cx, cy = norm2(ox + oy, oy - ox)
        face([at(1, 0), at(1, 1), (CX + oy * d0 + ox * half, CY - ox * d0 + oy * half, z0)], "trim", (cx, cy, -0.5))
        oriented_box((CX + cx * 13.6, CY + cy * 13.6, zl + 0.95), (cx, cy, 0), (-cy, cx, 0), (0, 0, 1), 0.5, 0.65, 0.5, ("truss", "truss"))
        k0, k1 = 0.5 - nh / 2 / (z0 - zl), 0.5 + nh / 2 / (z0 - zl)
        ts = [math.asin(nw * (-1 + 2 * i / 6) / (r + 0.4)) / (math.pi / 4) for i in range(7)]
        for i in range(6):
            SIDES.append((face([at(ts[i], k0, 0.12), at(ts[i + 1], k0, 0.12), at(ts[i + 1], k1, 0.12), at(ts[i], k1, 0.12)], "letters", out, uvs=[(i / 6, 1), ((i + 1) / 6, 1), ((i + 1) / 6, 0), (i / 6, 0)]), "name"))
        # Hung under the ring: a bar, two lamps on it, a camera.
        P = lambda u, d, z: (CX + ox * d + oy * u, CY + oy * d - ox * u, z)
        zb = T["low"][1]
        X, Y = (oy, -ox, 0), (ox, oy, 0)
        oriented_box(P(0, r - 2.2, zb - 0.3), Y, X, (0, 0, 1), 0.15, 4.4, 0.12, ("cabinet", "cabinet"))
        for u in (-2.0, 2.0):
            oriented_box(P(u, r - 1.95, zb - 0.45), Y, X, (0, 0, 1), 0.25, 1.1, 0.22, ("truss", "cabinet"))
        oriented_box(P(0, r - 2.0, zb - 0.95), Y, X, (0, 0, 1), 0.3, 0.22, 0.45, ("truss", "truss"))
        rod(P(0, r - 2.2, zb - 0.6), P(0, r - 2.2, zb - 0.1), 0.08, "cabinet", 4)
    # What it hangs from.
    zt = T["band"][2]
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 6.6, CY + sy * 6.6
            box((x - 0.9, y - 0.7, zt), (x + 0.9, y + 0.7, zt + 1.6), "cabinet")
            for o in (-0.4, 0.4):
                rod((x + o, y, zt + 1.6), (x + o, y, T["hang"]), 0.07, "cable", 4)
    # The ends' long ones.
    d, w, za, zb, part = T["ends"]
    for s in (1, -1):
        P = lambda t, z: (CX + s * d, CY + s * w * t, z)
        for reg, t0, t1 in (("teamHome", -1, -1 + 2 * part), ("barEnd", -1 + 2 * part, 1 - 2 * part), ("teamAway", 1 - 2 * part, 1)):
            panel([P(t0, za), P(t1, za)], [P(t0, zb), P(t1, zb)], reg, (-s, 0), lip=0.1, thick=0.9)
        for t in (-0.85, -0.3, 0.3, 0.85):
            x, y, _ = P(t, 0)
            rod((x + s * 0.45, y, zb), (x + s * 0.45, y, 58.0), 0.06, "cable", 4)
    return None, T["low"][1]


# The Breslin Center's own (STYLE=swell), of 2023 (SNA Displays: two screens
# 31.5 x 14.2 ft along the court, two 20.5 x 14.2 ft over its ends), off a photo
# of 2025 whose camera is solved: four bowed out, edge to edge at sharp corners,
# a pale band with a line of light along their tops and their feet; open on top,
# dark inside; underneath a pale rim, in from it a way up a line of light round a
# dark ground with the team's mark on it. (The score a strip along each screen's
# top, as they run it.)
SWELL = {
    # (Half as long as a side is, how far out its corners, how much further its
    # middle.)
    "long": (15.35, 10.0, 3.4),
    "end": (10.0, 15.35, 2.0),
    "z": (27.5, 28.6, 40.1, 42.8, 44.0),  # (the foot band's, the picture's, the score's, the head band's, its top)
    "rim": (2.7, 1.3),  # (how wide, how far up in from it)
    "hang": 69.0,
}


def build_swell():
    N = 10
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))

    def ring(out=0.0):
        # (Its line, so far out: left to right from in front of each side.)
        pts = []
        for o in ways:
            w, d, bow = SWELL["end" if o[0] else "long"]
            for i in range(N):
                t = -1 + 2 * i / N
                k = d + bow * (1 - t * t)
                pts.append((CX + o[0] * k + o[1] * w * t, CY + o[1] * k - o[0] * w * t))
        return inset(pts, -out) if out else pts

    za, z0, zs, z1, zb = SWELL["z"]
    line, n = ring(), 4 * N
    reg = lambda k: [k + ("End" if i // N % 2 else "Long") for i in range(n)]
    for kind, lo, hi in (("main", z0, zs), ("bar", zs, z1)):
        screens_of(line, reg(kind), hi - lo - 0.08, kind)
        level(line, line, lo, hi, reg(kind), lip=0.04, cap_top=False, cap_bottom=False)
    # Its two bands: pale, stood out a little, a line of light along each.
    lip, slot = ring(0.35), ring(0.3)
    region("cornerBar", 6.0, 0.6, "bar")
    for lo, hi in ((za, z0), (z1, zb)):
        m, h = (lo + hi) / 2, 0.13
        for i in range(n):
            j = (i + 1) % n
            o = (*outward(line[i], line[j]), 0)
            q = lambda f, a, b: [(*f[i], a), (*f[j], a), (*f[j], b), (*f[i], b)]
            face(q(lip, lo, m - h), "truss", o)
            u = (i % N / N, (i % N + 1) / N)
            SIDES.append((face(q(slot, m - h, m + h), "screen", o, uvs=[(u[0], 1), (u[1], 1), (u[1], 0), (u[0], 0)]), "cornerBar"))
            face(q(lip, m + h, hi), "truss", o)
            for z, up in ((lo, -1), (hi, 1)):
                face([(*line[i], z), (*line[j], z), (*lip[j], z), (*lip[i], z)], "truss", (0, 0, up))
    # Underneath: the rim, up in from it, the ground with the mark.
    wide, up = SWELL["rim"]
    under, zc = ring(-wide), za + up
    region("crest", 2 * max(x - CX for x, _ in under), 2 * max(y - CY for _, y in under), "belly")
    for i in range(n):
        j = (i + 1) % n
        o = outward(line[i], line[j])
        face([(*line[i], za), (*line[j], za), (*under[j], za), (*under[i], za)], "plate", (0, 0, -1))
        side = lambda lo, hi: [(*under[i], lo), (*under[j], lo), (*under[j], hi), (*under[i], hi)]
        SIDES.append((face(side(za + 0.02, za + 0.3), "screen", (-o[0], -o[1], 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "cornerBar"))
        face(side(za + 0.3, zc), "housing", (-o[0], -o[1], 0))
    x1, y1 = max(x for x, _ in under), max(y for _, y in under)
    x0, y0 = 2 * CX - x1, 2 * CY - y1
    SIDES.append((face([(*p, zc) for p in under], "screen", (0, 0, -1), uvs=[((x - x0) / (x1 - x0), (y1 - y) / (y1 - y0)) for x, y in under]), "crest"))
    # Inside: its screens' dark backs, a floor low down in it with a case on it,
    # what it hangs by.
    back, zf = ring(-1.0), z0 + 3.0
    for i in range(n):
        j = (i + 1) % n
        o = outward(line[i], line[j])
        face([(*line[i], zb), (*line[j], zb), (*back[j], zb), (*back[i], zb)], "truss", (0, 0, 1))
        face([(*back[i], zf), (*back[j], zf), (*back[j], zb), (*back[i], zb)], "grille", (-o[0], -o[1], 0))
    face([(*p, zf) for p in back], "deck", (0, 0, 1))
    box((CX - 3.2, CY - 2.0, zf), (CX + 3.2, CY + 2.0, zf + 5.5), "cabinet")
    truss(box_foot(9, 6), zb + 3.0, 1.6, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 2.9, CY + sy * 1.4
            rod((x, y, zb + 4.6), (x, y, SWELL["hang"]), 0.09, "cable", 4)
            rod((x, y, zb + 3.0), (CX + sx * 11.5, CY + sy * 8.5, zf + 1.0), 0.07, "cable", 4)
    return line, za


# Louisville's own (STYLE=sails), of 2021 (its maker's figures: two screens 42.5
# x 21.8 ft along the court, two 25.1 x 21.8 across it, two more under them; four
# 55 x 9 ft up over the corners' stands), measured off two photos of it, their
# cameras solved from the building round it (2026-12-24): four screens each by
# itself, the long ones bowed out like sails, every one leaning out toward its
# top, black behind; under the long ones two more face down across the floor,
# each to the other side's rows.
SAILS = {
    # How long along its curve, how far that bows out, where its ends are (from
    # the middle, at the foot), how far out over its foot its top is.
    "Long": (43.4, 4.25, 8.6, 3.7),
    "End": (25.9, 1.0, 25.3, 2.2),
    "z": (39.6, 62.4),
    # The score's strip along the foot of each: how much of its height.
    "bar": 0.15,
    # Half as long, its foot and its top (out from the middle, up).
    "under": (16.2, (10.35, 38.4), (5.75, 45.4)),
    "case": (17.0, 4.6, 46.0, 60.6),
    "up": 104.0,
    # The corners' (on the plan from center court, how wide, foot, top).
    "corner": ((121.6, 67.3), 55.0, 81.8, 90.8),
}


def build_sails():
    z0, z1 = SAILS["z"]
    for i, o in enumerate(((0, 1), (1, 0), (0, -1), (-1, 0))):
        name = "End" if i % 2 else "Long"
        long, bow, d0, lean = SAILS[name]
        # Half the circle's piece it is: r (1 - cos a) = bow, 2 r a = long.
        a, b = 1e-4, 1.5
        for _ in range(60):
            m = (a + b) / 2
            a, b = (m, b) if long / 2 / m * (1 - math.cos(m)) < bow else (a, m)
        r = long / 2 / a
        n = 4 if i % 2 else 10

        def line(t):
            # Left to right as read from in front of it.
            out = []
            for k in range(n + 1):
                v = a * (2 * k / n - 1)
                u, d = r * math.sin(v), d0 + r * (math.cos(v) - math.cos(a)) + lean * t
                out.append((CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z0 + (z1 - z0) * t))
            return out

        cut = SAILS["bar"]
        panel(line(0.0), line(cut), "bar" + name, o, lip=0.16, thick=0.55 if name == "Long" else 1.3, behind="grille")
        panel(line(cut), line(1.0), "main" + name, o, lip=0.16, thick=0.55 if name == "Long" else 1.3, behind="grille")
    # The one under each long one, facing in and down.
    hw, (y0, a), (y1, b) = SAILS["under"]
    for sy in (-1, 1):
        ends = (-hw, hw) if sy < 0 else (hw, -hw)
        row = lambda y, z: [(CX + u, CY + sy * y, z) for u in ends]
        panel(row(y0, a), row(y1, b), "lower", (0, -sy), lip=0.2, thick=0.7, behind="grille")
        for u in (-0.6 * hw, 0.6 * hw):
            rod((CX + u, CY + sy * (y1 + 0.6), b), (CX + u, CY + sy * (y1 + 0.6), b + 3.0), 0.14, "housing", 4)
    # What it all hangs on: a black case, its louvers, a truss on top.
    x, y, a, b = SAILS["case"]
    box((CX - x, CY - y, a), (CX + x, CY + y, b), "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            for z in (44.5, 52.0, 59.5):
                rod((CX + sx * x, CY + sy * y * 0.9, z), (CX + sx * (SAILS["End"][2] - 0.6), CY + sy * y * 1.3, z), 0.2, "housing", 4)
    truss(box_foot(2 * x + 2, 2 * y + 4), b + 0.2, 2.4, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * (x - 0.6), CY + sy * (y + 0.4), b + 2.6), (CX + sx * (x - 0.6), CY + sy * (y + 0.4), SAILS["up"]), 0.08, "cable", 4)
    # Up over the corners' stands: one's near left and its far right the score,
    # the other two what the ribbon shows.
    (x, y), w, a, b = SAILS["corner"]
    n = math.hypot(math.sqrt(0.75), 0.5)
    for sx in (-1, 1):
        for sy in (-1, 1):
            nx, ny = -sx * math.sqrt(0.75) / n, -sy * 0.5 / n
            c = (CX + sx * x, CY + sy * y)
            ends = [(c[0] + ny * j * w / 2, c[1] - nx * j * w / 2) for j in (-1, 1)]
            panel([(*p, a) for p in ends], [(*p, b) for p in ends], "barRound" if sx != sy else "doorWide", (nx, ny), lip=0.25, thick=0.8)
            for p in (0.2, 0.8):
                q = [ends[0][k] + (ends[1][k] - ends[0][k]) * p for k in (0, 1)]
                rod((q[0] - nx * 0.4, q[1] - ny * 0.4, b), (q[0] - nx * 0.4, q[1] - ny * 0.4, SAILS["up"]), 0.07, "cable", 4)
    return None, SAILS["under"][1][1]


# The Finneran Pavilion's own (STYLE=hoopla), off four photos of 2018 to 2024
# (their cameras solved, see arenas.py _finneran): one ring of screens low over
# center court, a mark on its dark belly, a plain band over it that the
# program's banners hang from; and a screen over each corner of the floor's
# stands, a dark header on it, let down from the roof's timber. (Its banners:
# the league's own, see bowl.py.)
HOOPLA = {
    # How far out, its foot and its top; the pale rim under it.
    "ring": (13.85, 29.75, 34.0),
    "rim": 29.4,
    "band": (8.1, 48.7, 50.5),
    "steel": 54.5,
    # The middle of a corner's from the floor's; how wide, its foot, its top,
    # its header's top.
    "corner": ((54.25, 48.4), 15.75, 19.5, 28.45, 29.8),
    "up": 38.6,
}


def build_hoopla():
    n = 40
    r, z0, z1 = HOOPLA["ring"]
    foot = oval_foot(2 * r, 2 * r, n)
    sk = ["barRound"] * n
    screens_of(foot, sk, z1 - z0 - 0.16, "bar", 4, -n // 8)
    level(foot, foot, z0, z1, sk, lip=0.08, cap_bottom=False, repeat=4, offset=-n // 8)
    rim = oval_foot(2 * r - 0.1, 2 * r - 0.1, n)
    level(rim, rim, HOOPLA["rim"], z0, [None] * n, cap_top=False, belly="belly", other="plate")
    # The band over it, on the steel under the crown; each on its own cables.
    rb, b0, b1 = HOOPLA["band"]
    for q, o in ((oval_foot(2 * rb, 2 * rb, 24), 1), (oval_foot(2 * rb - 0.8, 2 * rb - 0.8, 24), -1)):
        for i in range(24):
            a, b = q[i], q[(i + 1) % 24]
            face([(*a, b0), (*b, b0), (*b, b1), (*a, b1)], "trim", (o * ((a[0] + b[0]) / 2 - CX), o * ((a[1] + b[1]) / 2 - CY), 0))
    for z, o in ((b0, -1), (b1, 1)):
        a, b = oval_foot(2 * rb, 2 * rb, 24), oval_foot(2 * rb - 0.8, 2 * rb - 0.8, 24)
        for i in range(24):
            face([(*a[i], z), (*a[(i + 1) % 24], z), (*b[(i + 1) % 24], z), (*b[i], z)], "trim", (0, 0, o))
    for k in range(4):
        t = math.pi / 4 + math.pi / 2 * k
        at = lambda d, z: (CX + d * math.cos(t), CY + d * math.sin(t), z)  # noqa: E731, B023
        rod(at(r - 1.5, z1), at(6.8, HOOPLA["steel"]), 0.07, "cable", 4)
        rod(at(rb - 0.4, b1), at(6.8, HOOPLA["steel"]), 0.06, "cable", 4)
    # Over the corners.
    (x, y), w, z0, z1, zh = HOOPLA["corner"]
    region("mainLong", w - 0.4, z1 - z0 - 0.4, "main")
    q = math.sqrt(0.5)
    for sx in (-1, 1):
        for sy in (-1, 1):
            nx, ny = -sx * q, -sy * q
            c = (CX + sx * x, CY + sy * y)
            ends = [(c[0] + ny * j * w / 2, c[1] - nx * j * w / 2) for j in (-1, 1)]
            panel([(*p, z0) for p in ends], [(*p, z1) for p in ends], "mainLong", (nx, ny), lip=0.2, thick=1.1, behind="plate")
            oriented_box((c[0] - nx * 0.55, c[1] - ny * 0.55, (z1 + zh) / 2), (nx, ny, 0), (-ny, nx, 0), (0, 0, 1), 0.56, w / 2, (zh - z1) / 2, ("trim", "trim"))
            for j in (-0.32, 0.32):
                e = (c[0] - nx * 0.55 - ny * j * w, c[1] - ny * 0.55 + nx * j * w)
                rod((*e, zh), (*e, HOOPLA["up"]), 0.07, "cable", 4)
    return None, HOOPLA["rim"]


# The State Farm Center's own (STYLE=visor), off nine photos of 2019 to 2023
# (their cameras solved, see arenas.py _ill): four screens leaning out as they
# go up, a flat dark panel across each corner between black posts; over them a
# square ring out past them, its corners cut; under them a round one, a mark on
# its belly; the building's name in letters on the ring's top, all four ways.
# And one long low board over either side's upper seats, on the platforms hung
# there: the score stood on end, the picture, the two teams, a mark at either
# end.
VISOR = {
    # Half how wide each is, how far out its foot and its top are; their z;
    # how much of it is the score's strip.
    "main": (10.25, 11.5, 13.0, 38.0, 52.5),
    "bar": 0.17,
    # How far out, half how long before its corners are cut, foot and top.
    "ring": (15.4, 11.3, 52.5, 55.8),
    "low": (11.1, 33.3, 36.6),
    "name": (9.4, 56.2, 58.6),
    "up": 87.0,
    # How far out, half how wide, foot and top; what it shows, from and to how
    # much of the way across.
    "side": (132.0, 25.5, 68.0, 78.3),
    "row": (("crestTall", 0.0, 0.14), ("scoreTower", 0.14, 0.335), ("mainEnd", 0.335, 0.715), ("teams", 0.715, 0.86), ("crestTall", 0.86, 1.0)),
}


def build_visor():
    V = VISOR
    ways = ((0, 1), (1, 0), (0, -1), (-1, 0))
    half, d0, d1, z0, z1 = V["main"]

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    lean = lambda t: d0 + (d1 - d0) * t
    up = lambda t: z0 + (z1 - z0) * t
    for i, o in enumerate(ways):
        for reg, a, b in (("barLong", 0.0, V["bar"]), ("mainLong", V["bar"], 1.0)):
            line = lambda t: [at(o, u, lean(t), up(t)) for u in (-half, half)]  # noqa: B023
            panel(line(a), line(b), reg, o, lip=0.08, thick=0.8, behind="grille")
        # The corner on from it, set in a little; a post up either edge.
        n = ways[(i + 1) % 4]
        q = math.sqrt(0.5)
        out = ((o[0] + n[0]) * q, (o[1] + n[1]) * q, 0)
        edge = lambda t, k: (at(o, half - 0.1, lean(t) - k, up(t)), at(n, -half + 0.1, lean(t) - k, up(t)))
        (a0, b0), (a1, b1) = edge(0.0, 0.7), edge(1.0, 0.7)
        face([a0, b0, b1, a1], "trim", out)
        for p0, p1 in zip(edge(0.0, 0.15), edge(1.0, 0.15)):
            rod(p0, p1, 0.17, "bezel", 6)
    foot = box_foot(2 * d0 - 1.0, 2 * d0 - 1.0, d0 - half)
    face([(*p, z0) for p in foot], "housing", (0, 0, -1))
    # The ring over them: their heads inside it.
    d, long, a, b = V["ring"]
    ring = box_foot(2 * d, 2 * d, d - long)
    skins = ["barRound" if min(abs(x) for x in outward(ring[i], ring[(i + 1) % 8])) < 0.1 else "crest" for i in range(8)]
    screens_of(ring, skins, b - a - 0.3, "bar")
    region("crest", (d - long) * math.sqrt(2) - 0.2, b - a - 0.3, "bar", px=16)
    level(ring, ring, a, b, skins, top="deck", lip=0.15)
    # The name on it, on its rail.
    w, n0, n1 = V["name"]
    for o in ways:
        letters([at(o, u, d - 0.5, n0) for u in (-w, w)], [at(o, u, d - 0.5, n1) for u in (-w, w)], "name", o)
        rod(at(o, -w - 0.6, d - 0.75, n0), at(o, w + 0.6, d - 0.75, n0), 0.12, "housing", 4)
        for u in (-w, -w / 2, 0.0, w / 2, w):
            rod(at(o, u, d - 0.75, b), at(o, u, d - 0.75, n1 - 0.7), 0.08, "housing", 4)
    # The round one under them, and what holds it.
    r, a, b = V["low"]
    low = oval_foot(2 * r, 2 * r, 40)
    screens_of(low, ["lower"] * 40, b - a - 0.3, "lower")
    level(low, low, a, b, ["lower"] * 40, belly="belly", lip=0.15)
    neck = box_foot(15.0, 15.0, 3.0)
    for i in range(8):
        p, q = neck[i], neck[(i + 1) % 8]
        face([(*p, b), (*q, b), (*q, z0), (*p, z0)], "housing", (*outward(p, q), 0))
    # Its frame on top, the hoists and the cables.
    zt = V["ring"][3]
    truss(box_foot(20.0, 20.0, 4.0), zt + 0.3, 2.2, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.5, CY + sy * 7.5
            box((x - 0.6, y - 0.6, zt), (x + 0.6, y + 0.6, zt + 2.6), "cabinet")
            rod((x, y, zt + 2.6), (x, y, V["up"]), 0.08, "cable", 4)
    # The two over the sides: one case, its pictures side by side.
    d, half, z0, z1 = V["side"]
    lip = 0.12
    for s in (1, -1):
        o = (0, -s)
        P = lambda t, z, k=0.0: (CX + o[1] * half * (2 * t - 1), CY + s * d + o[1] * -k, z)  # noqa: B023
        for reg, a, b in V["row"]:
            h = z1 - z0 - 2 * lip
            parts = (("teamAway", 0.5, 1.0), ("teamHome", 0.0, 0.5)) if reg == "teams" else ((reg, 0.0, 1.0),)
            for name, k0, k1 in parts:
                region(name, (b - a) * 2 * half, h * (k1 - k0), "main", 14 if name != "mainEnd" else None)
                p0, p1 = z0 + lip + h * k0, z0 + lip + h * k1
                SIDES.append((face([P(a, p0), P(b, p0), P(b, p1), P(a, p1)], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), name))
        for a, b in ((z0, z0 + lip), (z1 - lip, z1)):
            face([P(0, a), P(1, a), P(1, b), P(0, b)], "bezel", (*o, 0))
        for z, way in ((z0, -1), (z1, 1)):
            face([P(0, z), P(1, z), P(1, z, 1.2), P(0, z, 1.2)], "housing", (0, 0, way))
        for t in (0, 1):
            face([P(t, z0), P(t, z1), P(t, z1, 1.2), P(t, z0, 1.2)], "housing", (o[1] * (2 * t - 1), 0, 0))
        face([P(0, z0, 1.2), P(1, z0, 1.2), P(1, z1, 1.2), P(0, z1, 1.2)], "deck", (0, s, 0))
    return None, V["low"][1]


# The Moody Center's own (STYLE=prow), off six photos from its seats (their
# cameras solved with the board in them, see arenas.py _moo): four screens as wide
# as tall leaning out as they go up, the score a strip along the foot of each;
# nothing but black steel across the corners between them, wider up; the
# building's name in lights on a black box over each; under them a square ring no
# wider than their feet, two small screens in its belly.
PROW = {
    # Half how wide each is, how far out its foot and its top are; their z;
    # how much of it is the score's strip.
    "main": (13.6, 13.6, 17.5, 38.8, 58.7),
    "bar": 0.17,
    # Half how wide, foot and top.
    "low": (13.6, 35.2, 38.4),
    # Half how wide, how far out, foot and top.
    "name": (12.8, 14.2, 59.8, 65.0),
    # The two underneath: half how long, half how wide, how far off the middle.
    "belly": (7.5, 2.5, 5.0),
    "up": 86.0,
}


def build_prow():
    V = PROW
    half, d0, d1, z0, z1 = V["main"]

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    lean = lambda t: d0 + (d1 - d0) * t  # noqa: E731
    up = lambda t: z0 + (z1 - z0) * t  # noqa: E731
    w, dn, n0, n1 = V["name"]
    for i, o in enumerate(WAYS):
        for reg, a, b in (("barLong", 0.0, V["bar"]), ("mainLong", V["bar"], 1.0)):
            line = lambda t: [at(o, u, lean(t), up(t)) for u in (-half, half)]  # noqa: E731, B023
            panel(line(a), line(b), reg, o, lip=0.06, thick=0.9, behind="grille")
        # The steel across the corner on from it: a post up either edge, bars and
        # a brace from the one to the other, the dark behind them.
        n = WAYS[(i + 1) % 4]
        q = math.sqrt(0.5)
        out = ((o[0] + n[0]) * q, (o[1] + n[1]) * q, 0)
        edge = lambda t, k: (at(o, half - 0.15, lean(t) - k, up(t)), at(n, -half + 0.15, lean(t) - k, up(t)))  # noqa: E731, B023
        (a0, b0), (a1, b1) = edge(0.0, 1.6), edge(1.0, 1.6)
        face([a0, b0, b1, a1], "grille", out)
        for p0, p1 in zip(edge(0.0, 0.5), edge(1.0, 0.5)):
            rod(p0, p1, 0.2, "bezel", 5)
        for k in range(1, 6):
            p, r = edge(k / 5, 0.6)
            rod(p, r, 0.12, "trim", 4)
            s = edge((k - 1) / 5, 0.6)[k % 2]
            rod(s, (p, r)[(k + 1) % 2], 0.08, "trim", 4)
        # The name over it, in a black box that goes back to the middle's frame.
        region("name", 2 * w, n1 - n0 - 0.2, "name")
        SIDES.append((face([at(o, u, dn, z) for u, z in ((-w, n0 + 0.1), (w, n0 + 0.1), (w, n1 - 0.1), (-w, n1 - 0.1))], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "name"))
        c = at(o, 0.0, dn - 0.72, (n0 + n1) / 2)
        oriented_box(c, (*o, 0), (o[1], -o[0], 0), (0, 0, 1), 0.7, w + 0.1, (n1 - n0) / 2, ("bezel", "housing"))
        for u in (-w * 0.8, w * 0.8):
            rod(at(o, u, dn - 1.4, n1 - 0.4), at(o, u * 0.7, 8.0, n1 + 2.4), 0.1, "trim", 4)
    # Its inside: a dark floor over the heads, a frame on it, the cables.
    ht = 2 * (d1 - 0.9)
    foot = box_foot(ht, ht, d1 - half)
    face([(*p, z1 - 0.1) for p in foot], "deck", (0, 0, 1))
    truss(box_foot(20.0, 20.0, 4.0), n1 + 0.2, 2.4, "housing")
    box((CX - 5.0, CY - 5.0, z1), (CX + 5.0, CY + 5.0, n1 + 0.4), "cabinet")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.5, CY + sy * 7.5
            box((x - 0.6, y - 0.6, n1 + 0.2), (x + 0.6, y + 0.6, n1 + 2.8), "cabinet")
            rod((x, y, n1 + 2.8), (x, y, V["up"]), 0.08, "cable", 4)
    # The ring under them.
    r, a, b = V["low"]
    low = box_foot(2 * r, 2 * r)
    screens_of(low, ["lower"] * 4, b - a - 0.24, "lower", repeat=4)
    level(low, low, a, b, ["lower"] * 4, top="deck", lip=0.12, repeat=4)
    lx, ly, off = V["belly"]
    region("belly", 2 * lx, 2 * ly, "belly")
    for s in (-1, 1):
        # (Read from the side it is nearer.)
        y = CY + s * off
        p = lambda u, v, z: (CX + s * u * lx, y - s * v * ly, z)  # noqa: E731, B023
        SIDES.append((face([p(-1, -1, a - 0.3), p(1, -1, a - 0.3), p(1, 1, a - 0.3), p(-1, 1, a - 0.3)], "screen", (0, 0, -1), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "belly"))
        for u, v, o in (((-1, -1), (1, -1), (0, s, 0)), ((-1, 1), (1, 1), (0, -s, 0)), ((-1, -1), (-1, 1), (-s, 0, 0)), ((1, -1), (1, 1), (s, 0, 0))):
            face([p(*u, a - 0.3), p(*v, a - 0.3), p(*v, a), p(*u, a)], "bezel", o)
    return box_foot(2 * r, 2 * r), a


# The Crisler Center's own (STYLE=turret), off four photos from its seats (their
# cameras solved with the board in them, within a foot; the sizes by its maker's
# own word where that is out): eight upright screens round its top, one a side and
# a square one across each corner; a round ring in under them, the building's name
# in letters on the dark band below that, all four ways; four screens leaning in
# as they go down, the score a strip along the foot of each, a painted post with
# the team's mark on it narrowing down between each two; a small ring at the foot.
TURRET = {
    # Half how wide a side is, how far out, foot and top.
    "crown": (8.56, 13.26, 47.2, 53.7),
    # The ring's radius, foot and top; how far in under it the band, its foot.
    "ring": (13.07, 44.2, 46.6),
    "band": (12.75, 42.1),
    # How far round it the name goes, either way of a side's middle.
    "word": 31.0,
    # Half how wide each is, how far out its foot and its top are; their z; how
    # much of it is the score's strip.
    "main": (8.4, 9.2, 10.46, 30.0, 42.0),
    "bar": 0.23,
    "low": (7.09, 26.8, 29.3),
    "up": 85.0,
}


def build_turret():
    V = TURRET
    half, d0, d1, z0, z1 = V["main"]

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    def lit(pts, reg, out, uvs=((0, 1), (1, 1), (1, 0), (0, 0))):
        SIDES.append((face(pts, "screen", out, uvs=list(uvs)), reg))

    lean = lambda t: d0 + (d1 - d0) * t  # noqa: E731
    up = lambda t: z0 + (z1 - z0) * t  # noqa: E731
    q = math.sqrt(0.5)
    # The posts' picture: as wide as they are at their tops.
    wide = (d1 - half) / q
    region("post", wide, math.hypot(z1 - z0, d1 - d0), "main", px=30)
    for i, o in enumerate(WAYS):
        for reg, a, b in (("barLong", 0.0, V["bar"]), ("mainLong", V["bar"], 1.0)):
            line = lambda t: [at(o, u, lean(t), up(t)) for u in (-half, half)]  # noqa: E731, B023
            panel(line(a), line(b), reg, o, lip=0.06, thick=0.9, behind="grille")
        n = WAYS[(i + 1) % 4]
        out = ((o[0] + n[0]) * q, (o[1] + n[1]) * q, -0.1)
        edge = lambda t: (at(o, half, lean(t) - 0.12, up(t)), at(n, -half, lean(t) - 0.12, up(t)))  # noqa: E731, B023
        # (In rows, or a picture on two triangles bends.)
        rows = 5
        for j in range(rows):
            t0, t1 = j / rows, (j + 1) / rows
            w0, w1 = ((lean(t) - half) / (d1 - half) / 2 for t in (t0, t1))
            (a0, b0), (a1, b1) = edge(t0), edge(t1)
            lit([a0, b0, b1, a1], "post", out, ((0.5 - w0, 1 - t0), (0.5 + w0, 1 - t0), (0.5 + w1, 1 - t1), (0.5 - w1, 1 - t1)))
    foot = box_foot(2 * d0, 2 * d0, d0 - half)
    face([(*p, z0) for p in foot], "housing", (0, 0, -1))
    # The crown: the two teams side by side on each side of it.
    w, d, a, b = V["crown"]
    crown = box_foot(2 * d, 2 * d, d - w)
    level(crown, crown, a, b, [None] * len(crown), top="deck", other="bezel")
    region("teamHome", w - 0.16, b - a - 0.36, "main")
    region("teamAway", w - 0.16, b - a - 0.36, "main")
    region("scoreCorner", (d - w) / q - 0.3, b - a - 0.36, "main")
    for i, o in enumerate(WAYS):
        for reg, u0, u1 in (("teamHome", -w + 0.12, -0.04), ("teamAway", 0.04, w - 0.12)):
            lit([at(o, u, d + 0.03, z) for u, z in ((u0, a + 0.18), (u1, a + 0.18), (u1, b - 0.18), (u0, b - 0.18))], reg, (*o, 0))
        n = WAYS[(i + 1) % 4]
        p0, p1 = at(o, w, d, 0), at(n, -w, d, 0)
        k = 0.15 * q / (d - w)
        nx, ny = (o[0] + n[0]) * q * 0.03, (o[1] + n[1]) * q * 0.03
        mix = lambda t, z: (p0[0] + (p1[0] - p0[0]) * t + nx, p0[1] + (p1[1] - p0[1]) * t + ny, z)  # noqa: E731, B023
        lit([mix(k, a + 0.18), mix(1 - k, a + 0.18), mix(1 - k, b - 0.18), mix(k, b - 0.18)], "scoreCorner", (o[0] + n[0], o[1] + n[1], 0))
    # The ring in under it, its picture twice round; the dark band with the name.
    r, a, b = V["ring"]
    n = 40
    round_ = lambda r, n=n: oval_foot(2 * r, 2 * r, n)  # noqa: E731
    ring = round_(r)
    neck = round_(r - 1.6)
    # (Their middles to the two sides.)
    screens_of(ring, ["lower"] * n, b - a - 0.24, "lower", repeat=2, offset=-n // 4)
    level(ring, ring, a, b, ["lower"] * n, top="deck", lip=0.12, repeat=2, offset=-n // 4)
    level(neck, neck, b, V["crown"][2], [None] * n, cap_top=False, cap_bottom=False, other="grille")
    r1, z = V["band"]
    band = round_(r1)
    level(band, band, z, a, [None] * n, cap_top=False, bottom="housing")
    # (Rails round it, over and under the letters.)
    for zz in (z + 0.12, a - 0.1):
        for i in range(n):
            rod((*ring[i], zz), (*ring[(i + 1) % n], zz), 0.1, "steel", 3)
    ang = math.radians(V["word"])
    region("name", 2 * ang * (r1 + 0.12), a - z - 0.3, "name")
    m = 10
    for o in WAYS:
        c = math.atan2(o[1], o[0])
        pts = [(CX + (r1 + 0.12) * math.cos(t), CY + (r1 + 0.12) * math.sin(t)) for t in (c + ang - 2 * ang * j / m for j in range(m + 1))]
        for j in range(m):
            g, h = pts[j], pts[j + 1]
            lit([(*g, z + 0.2), (*h, z + 0.2), (*h, a - 0.1), (*g, a - 0.1)], "name", (*o, 0), ((j / m, 1), ((j + 1) / m, 1), ((j + 1) / m, 0), (j / m, 0)))
    # The small one under them, the same picture once round, its middle to the
    # near side; and what holds it.
    r, a, b = V["low"]
    n = 32
    low = round_(r, n)
    low = low[n // 2 :] + low[: n // 2]
    level(low, low, a, b, ["lower"] * n, top="deck", lip=0.12)
    stem = round_(r - 1.4, n)
    level(stem, stem, b, z0, [None] * n, cap_top=False, cap_bottom=False, other="grille")
    # Its frame on top, the hoists and the cables.
    zt = V["crown"][3]
    truss(box_foot(20.0, 20.0, 4.0), zt + 0.2, 2.0, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.5, CY + sy * 7.5
            box((x - 0.6, y - 0.6, zt), (x + 0.6, y + 0.6, zt + 2.6), "cabinet")
            rod((x, y, zt + 2.6), (x, y, V["up"]), 0.08, "cable", 4)
    return low, a


# THE OLD BUILDINGS' BOARDS, from before there were screens. Boston Garden's of
# 1970 to 1995 (STYLE=funnel), off the empty hall's photo of 1995 and a game's
# of 1972 (their cameras solved, see arenas.py _bostonGarden): four faces of
# digits in lamps, wide at the top and narrow at the foot, a sponsor's sign over
# each, a small one under it, on one stem up to the roof.
FUNNEL = {
    # (Half as wide and how high: the faces' feet and tops, the signs over them
    # and under them.)
    "foot": (4.45, 31.9),
    "head": (7.4, 42.7),
    "over": (7.6, 42.7, 45.6),
    "under": (4.05, 29.6, 31.75),
    "stem": 0.55,
    "up": 66.0,
}
WAYS = ((0, 1), (1, 0), (0, -1), (-1, 0))


# Left to right along the side `o` of a square board, as it is looked at: d out
# from its middle, w either way, at z.
def side_line(o, d, z, w):
    return [(CX + o[0] * d + o[1] * w * k, CY + o[1] * d - o[0] * w * k, z) for k in (-1, 1)]


# A sheet right across each side of a square board, half `a` wide at z0 and `b` at
# z1, all of the region `reg` (as wide as its head: the picture's corners at its
# foot cut off).
def sheets(reg, a, z0, b, z1, mat):
    u = a / b / 2
    for o in WAYS:
        SIDES.append((face([*side_line(o, a, z0, a), *side_line(o, b, z1, b)[::-1]], mat, (*o, -0.3 if b > a else 0), uvs=[(0.5 - u, 1), (0.5 + u, 1), (1, 0), (0, 0)]), reg))


# Four wires up from its top.
def wires(at, z, up, r=0.07):
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * at, CY + sy * at, z), (CX + sx * at, CY + sy * at, up), r, "cable", 4)


def build_funnel():
    (a, z0), (b, z1) = FUNNEL["foot"], FUNNEL["head"]
    region("lampFace", 2 * b, math.hypot(z1 - z0, b - a), "main", px=26)
    level(box_foot(2 * a - 0.1, 2 * a - 0.1), box_foot(2 * b - 0.1, 2 * b - 0.1), z0, z1, [None] * 4)
    sheets("lampFace", a, z0, b, z1, "screen")
    for reg, px in (("over", 26), ("under", 34)):
        h, lo, hi = FUNNEL[reg]
        name = f"sign{reg.title()}"
        region(name, 2 * h, hi - lo, "name", px=px)
        level(box_foot(2 * h - 0.1, 2 * h - 0.1), box_foot(2 * h - 0.1, 2 * h - 0.1), lo, hi, [None] * 4, top="deck")
        sheets(name, h, lo, h, hi, "paint")
    top = FUNNEL["over"][2]
    rod((CX, CY, top), (CX, CY, FUNNEL["up"]), FUNNEL["stem"], "steel", 10)
    wires(6.4, top, FUNNEL["up"])
    return box_foot(2 * a, 2 * a), FUNNEL["under"][1]


# Chicago Stadium's of 1975 to about 1984 (STYLE=keystone), off a hockey game's
# picture of 1982 (its camera solved on the ice's circle: 16 ft wide at its head,
# whatever else gives): a red face narrowing down to the clock on a black box of
# its own, three framed panels over it, horns under it.
KEYSTONE = {
    "face": (5.9, 34.5, 8.0, 44.8),
    "clock": (4.55, 31.4, 5.3, 34.5),
    "over": (8.65, 44.95, 47.95),
    "up": 83.0,
}


def build_keystone():
    for reg, px in (("face", 30), ("clock", 34)):
        a, z0, b, z1 = KEYSTONE[reg]
        name = f"key{reg.title()}"
        region(name, 2 * b, math.hypot(z1 - z0, b - a), "main", px=px)
        level(box_foot(2 * a - 0.1, 2 * a - 0.1), box_foot(2 * b - 0.1, 2 * b - 0.1), z0, z1, [None] * 4, top="deck")
        sheets(name, a, z0, b, z1, "screen")
    h, lo, hi = KEYSTONE["over"]
    region("keyOver", 2 * h, hi - lo, "name", px=30)
    level(box_foot(2 * h - 0.1, 2 * h - 0.1), box_foot(2 * h - 0.1, 2 * h - 0.1), lo, hi, [None] * 4, top="deck")
    sheets("keyOver", h, lo, h, hi, "paint")
    # (The horns, on a cross of pipe under it.)
    foot = KEYSTONE["clock"][1]
    for o in WAYS:
        at = lambda d, z: (CX + o[0] * d, CY + o[1] * d, z)  # noqa: E731, B023
        rod(at(0, foot - 0.55), at(2.6, foot - 0.55), 0.07, "plate", 5)
        rod(at(1.3, foot), at(1.3, foot - 0.55), 0.06, "plate", 4)
        rod(at(2.1, foot - 0.62), at(2.95, foot - 0.75), 0.32, "plate", 8)
    wires(7.2, hi, KEYSTONE["up"])
    return box_foot(2 * KEYSTONE["clock"][0], 2 * KEYSTONE["clock"][0]), foot - 1.1


# And its last, to 1994 (STYLE=matrix), off four pictures of the late 1980s (two
# of their cameras solved: 24.2 ft wide at its head, 25.2 to 43.3 ft up): four faces
# of colored lamps in a red case a little narrower down, two lit signs over each
# and two under it, a square of pipe hung over it with horns at its corners.
MATRIX = {
    "foot": (11.4, 25.2),
    "head": (12.1, 43.3),
    # (Of its height: the signs under and over.)
    "rows": (0.155, 0.83),
    "edge": 0.3,
    "pipe": (17.5, 45.4),
    "up": 83.0,
}


def build_matrix():
    (a, z0), (b, z1) = MATRIX["foot"], MATRIX["head"]
    k0, k1 = MATRIX["rows"]
    e = MATRIX["edge"]
    half = lambda k: a + (b - a) * k  # noqa: E731
    up = lambda k: z0 + (z1 - z0) * k  # noqa: E731
    level(box_foot(2 * a - 0.12, 2 * a - 0.12), box_foot(2 * b - 0.12, 2 * b - 0.12), z0, z1, [None] * 4, top="deck", bottom="deck")
    gap = 0.012
    # (Each row between its rails, a sheet or two of them side by side.)
    rows = (("Under", gap, k0 - gap / 2, 2, 38), ("Face", k0 + gap / 2, k1 - gap / 2, 1, 42), ("Over", k1 + gap / 2, 1 - gap, 2, 38))
    for name, lo, hi, n, px in rows:
        w0, w1 = half(lo), half(hi)
        tall = up(hi) - up(lo)
        names = [f"matrix{name}"] if n == 1 else [f"matrix{name}{s}" for s in ("A", "B")]
        for reg in names:
            region(reg, 2 * (w1 - e) / n, tall, "main" if n == 1 else "name", px=px)
        for o in WAYS:
            for i, reg in enumerate(names):
                t0, t1 = i / n + (0.004 if i else 0), (i + 1) / n - (0.004 if i + 1 < n else 0)
                pt = lambda t, k: (  # noqa: E731
                    CX + o[0] * half(k) + o[1] * (half(k) - e) * (2 * t - 1),  # noqa: B023
                    CY + o[1] * half(k) - o[0] * (half(k) - e) * (2 * t - 1),  # noqa: B023
                    up(k),
                )
                SIDES.append((face([pt(t0, lo), pt(t1, lo), pt(t1, hi), pt(t0, hi)], "screen", (*o, -0.03), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
    # (Its case, red: the frame round every sheet.)
    for o in WAYS:
        for lo, hi in ((0, gap), (k0 - gap / 2, k0 + gap / 2), (k1 - gap / 2, k1 + gap / 2), (1 - gap, 1)):
            q = [*side_line(o, half(lo), up(lo), half(lo)), *side_line(o, half(hi), up(hi), half(hi))[::-1]]
            face(q, "case", (*o, 0))
        for s in (-1, 1):
            q = [side_line(o, half(k), up(k), w)[(s + 1) // 2] for k, w in ((0, half(0)), (1, half(1)), (1, half(1) - e), (0, half(0) - e))]
            face(q, "case", (*o, 0))
    r, zp = MATRIX["pipe"]
    for o in WAYS:
        p, q = side_line(o, r, zp, r - 3.2)
        rod(p, q, 0.13, "steel", 6)
        # (Across its corners, and a truss's foot in to the board.)
        nxt = side_line((o[1], -o[0]), r, zp, r - 3.2)
        rod(q, nxt[0], 0.13, "steel", 6)
        for w in (-7.0, 7.0):
            m = (CX + o[0] * r + o[1] * w, CY + o[1] * r - o[0] * w, zp)
            rod(m, (CX + o[0] * 11.6 + o[1] * w, CY + o[1] * 11.6 - o[0] * w, z1), 0.07, "steel", 4)
        c = tuple((u + v) / 2 for u, v in zip(q, nxt[0]))
        rod(c, (c[0], c[1], MATRIX["up"]), 0.06, "cable", 4)
        d = (o[0] + o[1], o[1] - o[0])
        for k in (0.0, 1.0):
            rod((c[0] - d[0] * 0.2, c[1] - d[1] * 0.2, zp - 0.9 - k), (c[0] + d[0] * 0.75, c[1] + d[1] * 0.75, zp - 1.5 - k), 0.42, "plate", 8)
        rod(c, (c[0], c[1], zp - 1.9), 0.06, "steel", 4)
    wires(10.5, z1, MATRIX["up"])
    # Along the front of the balcony at the right end, off the same pictures: lit
    # signs, between them two little boards with the score and two with the clock
    # - and a sign on the gate under them. (By how far they are from the middle.)
    front = ((0.0, 131.6), (14.0, 131.6), (27.0, 131.0), (38.5, 127.5), (49.0, 121.0), (64.0, 111.0))

    def out_at(w):
        for (a0, d0), (a1, d1) in zip(front, front[1:]):
            if abs(w) <= a1:
                return d0 + (d1 - d0) * (abs(w) - a0) / (a1 - a0)

    def end_sheet(reg, mat, w0, w1, lo, hi, d=None):
        """From w0 to w1 across (the far side less than none), facing the floor."""
        p, q = ((CX + (d or out_at(w) - 0.35), CY + w) for w in (w0, w1))
        SIDES.append((face([(*p, lo), (*q, lo), (*q, hi), (*p, hi)], mat, (-1, 0, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
        bx, by = 0.3, 0.0
        for u, v in (((*p, lo), (*q, lo)), ((*p, hi), (*q, hi))):
            way = (0, 0, -1 if u[2] == lo else 1)
            face([u, v, (v[0] + bx, v[1] + by, v[2]), (u[0] + bx, u[1] + by, u[2])], "housing", way)
        for u, s in ((p, -1), (q, 1)):
            face([(*u, lo), (*u, hi), (u[0] + bx, u[1], hi), (u[0] + bx, u[1], lo)], "housing", (0, s, 0))
        face([(p[0] + bx, p[1], lo), (q[0] + bx, q[1], lo), (q[0] + bx, q[1], hi), (p[0] + bx, p[1], hi)], "housing", (1, 0, 0))

    region("matrixPane", 9.4, 2.9, "name", px=4)
    region("matrixScore", 7.0, 2.6, "main", px=24)
    region("matrixTime", 4.0, 2.2, "main", px=24)
    region("matrixGate", 12.0, 2.5, "name", px=30)
    for s in (-1, 1):
        for reg, w0, w1, lo, hi in (("matrixPane", 10.6, 20.0, 29.7, 32.6), ("matrixScore", 20.8, 27.8, 29.9, 32.5), ("matrixPane", 28.8, 38.2, 29.7, 32.6), ("matrixTime", 42.0, 46.0, 30.0, 32.2), ("matrixUnderB" if s < 0 else "matrixPane", 48.8, 57.6, 29.8, 32.6)):
            end_sheet(reg, "screen", *sorted((s * w0, s * w1)), lo, hi)
    end_sheet("matrixGate", "paint", -6.0, 6.0, 19.6, 22.1, d=127.3)
    return box_foot(2 * a, 2 * a), z0


# The Forum's of 1967 to 1991 (STYLE=arch), off a picture of 1974, and the same
# with a square of four signs hung over it (STYLE=archSigns), off five of 1986
# and 1987 (three of their cameras solved together: 22.2 ft wide at its head,
# 32.5 to 45.6 ft up): four faces of bulbs under a bowed head, narrower down,
# in a grey rim, on one stem; a lit sign under each, first a short one, then
# four right round with nothing between them but their braces.
ARCH = {
    "foot": (9.0, 32.5),
    "head": (11.1, 44.2),
    "bow": 1.4,
    "rim": 0.55,
    "short": (3.7, 29.0, 32.0),
    "under": (8.2, 29.0, 32.0),
    "over": (8.9, 47.8, 50.9),
    "stem": 0.75,
    "up": 66.0,
}


def bowed(k):
    """How high over its corners its head is, k of the way out from the middle."""
    return ARCH["bow"] * (1 - k * k)


# One board right across in front of the curtain at each end, off seven pictures
# of 1986 to the 1990s: six signs, four dark panes between them, the score in the
# middle. (By how far they are from the middle, to the right as it is read.)
LONG_BOARD = {"d": 184.0, "half": 55.5, "z": (54.7, 57.7), "pane": (55.05, 57.35)}
LONG_PANES = ((-54.9, -45.6), (-35.5, -26.6), (-16.5, -7.0), (7.0, 16.5), (26.6, 35.5), (45.6, 54.9))


def long_boards(shows):
    d, h, (z0, z1), (p0, p1) = (LONG_BOARD[k] for k in ("d", "half", "z", "pane"))
    region("archScore", 9.6, p1 - p0, "main", px=30)
    for reg in shows:
        region(reg, 9.2, p1 - p0, "name", px=30 if reg == "archSign" else 4)
    for o in ((1, 0), (-1, 0)):
        at = lambda u, z, k=0.0: (CX + o[0] * (d + k), CY + o[0] * u, z)  # noqa: E731, B023
        way = (-o[0], 0, 0)
        for reg, (a, b) in zip((*shows, "archScore"), (*LONG_PANES, (-4.8, 4.8))):
            SIDES.append((face([at(a, p0), at(b, p0), at(b, p1), at(a, p1)], "screen", way, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
        k = 0.05
        face([at(-h, z0, k), at(h, z0, k), at(h, z1, k), at(-h, z1, k)], "housing", way)
        for z, w in ((z0, -1), (z1, 1)):
            face([at(-h, z, k), at(h, z, k), at(h, z, 0.9), at(-h, z, 0.9)], "housing", (0, 0, w))
        for u in (-h, h):
            face([at(u, z0, k), at(u, z1, k), at(u, z1, 0.9), at(u, z0, 0.9)], "housing", (0, o[0] * u, 0))


def build_arch():
    A = ARCH
    (a, z0), (b, z1) = A["foot"], A["head"]
    top = z1 + A["bow"]
    e, n = A["rim"], 10
    half = lambda z: a + (b - a) * (z - z0) / (z1 - z0)  # noqa: E731
    # (The face inside its rim; the picture as wide as its head and as high as the
    # middle of it.)
    region("archFace", 2 * b, top - z0, "main", px=44)
    ks = [2 * i / n - 1 for i in range(n + 1)]
    for o in WAYS:
        at = lambda k, z, w=None: (CX + o[0] * half(z) + o[1] * (w or half(z)) * k, CY + o[1] * half(z) - o[0] * (w or half(z)) * k, z)  # noqa: E731, B023
        inner = [(-1, z0 + e), (1, z0 + e), *((k, z1 + bowed(k) - 0.25) for k in reversed(ks))]
        pts = [at(k, z, half(z) - 0.25) for k, z in inner]
        uv = [((1 + k * (half(z) - 0.25) / b) / 2, (top - z) / (top - z0)) for k, z in inner]
        SIDES.append((face(pts, "screen", (*o, -0.2), uvs=uv), "archFace"))
        outer = [(-1, z0), (1, z0), *((k, z1 + bowed(k)) for k in reversed(ks))]
        rim = [at(k, z) for k, z in outer]
        for i in range(len(rim)):
            j = (i + 1) % len(rim)
            face([rim[i], rim[j], pts[j], pts[i]], "plate", (*o, 0))
    # (Its top; its foot.)
    peak = (CX, CY, top + 0.05)
    for o in WAYS:
        for k0, k1 in zip(ks, ks[1:]):
            p, q = ((CX + o[0] * b + o[1] * b * k, CY + o[1] * b - o[0] * b * k, z1 + bowed(k)) for k in (k0, k1))
            face([p, q, peak], "deck", (0, 0, 1))
    face([(*p, z0) for p in box_foot(2 * a, 2 * a)], "housing", (0, 0, -1))
    if STYLE == "arch":
        h, lo, hi = A["short"]
        region("archUnderA", 2 * h, hi - lo, "name", px=40)
        for o in WAYS:
            p, q = side_line(o, a - 1.2, lo, h)
            c = ((p[0] + q[0]) / 2 - o[0] * 0.4, (p[1] + q[1]) / 2 - o[1] * 0.4)
            hx, hy = abs(o[1]) * h + abs(o[0]) * 0.4, abs(o[0]) * h + abs(o[1]) * 0.4
            box((c[0] - hx + 0.01, c[1] - hy + 0.01, lo), (c[0] + hx - 0.01, c[1] + hy - 0.01, z0), "cabinet")
            SIDES.append((face([p, q, *side_line(o, a - 1.2, hi, h)[::-1]], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "archUnderA"))
    else:
        for row, px in (("under", 32), ("over", 26)):
            h, lo, hi = A[row]
            names = [f"arch{row.title()}{s}" for s in ("A", "B")]
            for reg in names:
                region(reg, 2 * h, hi - lo, "name", px=px)
            for i, o in enumerate(WAYS):
                SIDES.append((face([*side_line(o, h, lo, h), *side_line(o, h, hi, h)[::-1]], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), names[i % 2]))
                w = h - 0.5
                face([*side_line(o, w, lo, w), *side_line(o, w, hi, w)[::-1]], "cabinet", (-o[0], -o[1], 0))
                for z, d in ((lo, -1), (hi, 1)):
                    face([*side_line(o, h, z, h), *side_line(o, w, z, w)[::-1]], "plate" if row == "under" else "housing", (0, 0, d))
            # (Its braces, corner to corner.)
            for sx in (-1, 1):
                rod((CX - sx * h, CY - h, lo + 0.3), (CX + sx * h, CY + h, lo + 0.3), 0.09, "steel", 5)
        for sx in (-1, 1):
            for sy in (-1, 1):
                x, y = CX + sx * (A["under"][0] - 0.3), CY + sy * (A["under"][0] - 0.3)
                rod((x, y, A["under"][2]), (x, y, z0), 0.12, "steel", 5)
                x, y = CX + sx * (A["over"][0] - 0.3), CY + sy * (A["over"][0] - 0.3)
                rod((x, y, A["over"][2]), (x, y, A["up"]), 0.06, "cable", 4)
        # (Which their light was no picture says: panes, plain; one amber.)
        long_boards(("archPane", "archPane", "archAmber", "archPane", "archPane", "archPane"))
        gate_signs()
    # Its stem, up to a beam across.
    r = A["stem"]
    box((CX - r, CY - r, top - 0.4), (CX + r, CY + r, A["up"]), "plate")
    box((CX - r, CY - 6.0, 55.6), (CX + r, CY + 6.0, 57.4), "plate")
    return box_foot(2 * a, 2 * a), A["short" if STYLE == "arch" else "under"][1]


# And its last, to 1999 (STYLE=octagon), off seven pictures of the 1990s, their
# cameras solved together: eight sides of a violet case leaning in to the foot,
# the big ones with the score, five men a side and a picture between them, a
# sign over that and one under it, words in lamps on the slope on top; a sign and
# a long wedge of color on the small ones.
OCTAGON = {
    # (How far out, half how wide its big sides are, how high.)
    "foot": (10.15, 9.21, 28.41),
    "head": (12.67, 10.28, 43.82),
    "neck": (12.67, 10.28, 47.85),
    "top": (11.2, 8.0, 50.05),
    # (Half how wide, from and to how high.)
    "face": (9.95, 31.3, 43.6),
    "sign": (8.35, 44.5, 47.7),
    "corner": (1.45, 44.3, 47.6),
    "wedge": (31.6, 43.7),
    "under": (7.1, 28.95, 31.1),
    "says": (8.15, 0.06, 0.62),
    "up": 66.0,
}
# On the fronts of the hall's four air shafts (arenas.py _FOR_SHAFT): how far
# along and out from the middle, which way they look.
SHAFT = {"at": (61.38, 168.65), "way": (0.158, 0.987), "half": 4.45, "z": (59.0, 67.0)}


# Lit signs over the gates at the floor's corners, off the same pictures: each
# (which end, which side - the far one less than none -, how far from the
# middle of its gate its two ends are, toward the sideline more than none).
# In 1986 one over each at the right end; after that two, and one at the left.
GATES = {1: (106.6, 34.1), -1: (98.0, 45.4)}  # (arenas.py _FOR_GATES, on the wall over them)
GATE_WAY = (0.828, 0.561)
GATE_SIGNS = {
    "archSigns": (("gateRed", 1, -1, 1.1, 7.3), ("gateWhite", 1, 1, -1.0, 5.4)),
    "octagon": (
        ("gateRed", 1, -1, 1.1, 7.3), ("gateFlat", 1, -1, -6.4, -0.5), ("gateWhite", 1, 1, -1.0, 5.4), ("gatePeak", 1, 1, -7.9, -1.7),
        ("gateRed", -1, 1, -1.1, 5.0), ("gateWhite", -1, -1, -1.1, 5.0),
    ),
}


def gate_signs():
    z0, z1 = 7.35, 9.35
    n = GATE_WAY
    for reg in dict.fromkeys(g[0] for g in GATE_SIGNS[STYLE]):
        region(reg, 6.2, z1 - z0, "name", px=26)
    for reg, sx, sy, a, b in GATE_SIGNS[STYLE]:
        x, y = GATES[sx]
        way = (-sx * n[0], -sy * n[1])
        # (Along the gate, toward the sideline; a foot of dark case behind it.)
        at = lambda t, d: (CX + sx * (x - n[1] * t - n[0] * d), CY + sy * (y + n[0] * t - n[1] * d))  # noqa: B023, E731
        ends = (at(a, 0.45), at(b, 0.45))
        if (ends[1][0] - ends[0][0]) * way[1] - (ends[1][1] - ends[0][1]) * way[0] < 0:
            ends = ends[::-1]
        p, q = ends
        SIDES.append((face([(*p, z0), (*q, z0), (*q, z1), (*p, z1)], "screen", (*way, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))
        u, v = ((e[0] - way[0] * 0.45, e[1] - way[1] * 0.45) for e in (p, q))
        for z, up in ((z0, -1), (z1, 1)):
            face([(*p, z), (*q, z), (*v, z), (*u, z)], "housing", (0, 0, up))
        for e, f, s in ((p, u, -1), (q, v, 1)):
            face([(*e, z0), (*e, z1), (*f, z1), (*f, z0)], "housing", ((q[0] - p[0]) * s, (q[1] - p[1]) * s, 0))


def build_octagon():
    O = OCTAGON  # noqa: E741
    foot, head, neck, top = (O[k] for k in ("foot", "head", "neck", "top"))

    def lvl(z, lo, hi):
        t = (z - lo[2]) / (hi[2] - lo[2])
        return lo[0] + (hi[0] - lo[0]) * t, lo[1] + (hi[1] - lo[1]) * t

    def side(o, d, w, z, off=0.0):
        return [(CX + o[0] * (d + off) + o[1] * w * k, CY + o[1] * (d + off) - o[0] * w * k, z) for k in (-1, 1)]

    # The case.
    for i, o in enumerate(WAYS):
        n = WAYS[(i + 1) % 4]
        for lo, hi in ((foot, head), (head, neck), (neck, top)):
            face([*side(o, *lo), *side(o, *hi)[::-1]], "violet", (*o, hi[0] - lo[0] and -(hi[0] - lo[0]) * 0.1))
            p, q, r, s = side(o, *lo)[1], side(n, *lo)[0], side(n, *hi)[0], side(o, *hi)[1]
            face([p, q, r, s], "violet", (o[0] + n[0], o[1] + n[1], 0))
    ring = lambda l: [p for o in WAYS for p in side(o, *l)]  # noqa: E731, E741
    face(ring(foot), "deck", (0, 0, -1))
    face(ring(top), "deck", (0, 0, 1))
    # What it shows, a hair out from the case.
    h, z0, z1 = O["face"]
    region("octFace", 2 * h, z1 - z0, "main", px=46)
    sh, s0, s1 = O["sign"]
    region("octOver", 2 * sh, s1 - s0, "name", px=30)
    uh, u0, u1 = O["under"]
    region("octUnder", 2 * uh, u1 - u0, "name", px=34)
    wh, k0, k1 = O["says"]
    slope = lambda k: tuple(neck[i] + (top[i] - neck[i]) * k for i in (0, 2))  # noqa: E731
    (d0, y0), (d1, y1) = slope(k0), slope(k1)
    region("octSays", 2 * wh, math.hypot(d1 - d0, y1 - y0), "main", px=40)
    ch, c0, c1 = O["corner"]
    region("octCorner", 2 * ch, c1 - c0, "name", px=44)
    w0, w1 = O["wedge"]
    wide = math.hypot(head[0] - head[1], head[0] - head[1])
    region("octWedge", wide, w1 - w0, "name", px=30)
    off = 0.06
    quad = [(0, 1), (1, 1), (1, 0), (0, 0)]
    for i, o in enumerate(WAYS):
        for reg, w, a, b in (("octFace", h, z0, z1), ("octUnder", uh, u0, u1)):
            wa, wb = (min(w, lvl(z, foot, head)[1] - 0.2) for z in (a, b))
            u = wa / w / 2
            SIDES.append((face([*side(o, lvl(a, foot, head)[0], wa, a, off), *side(o, lvl(b, foot, head)[0], wb, b, off)[::-1]], "screen", (*o, -0.15), uvs=[(0.5 - u, 1), (0.5 + u, 1), (0.5 + wb / w / 2, 0), (0.5 - wb / w / 2, 0)]), reg))
        SIDES.append((face([*side(o, neck[0], sh, s0, off), *side(o, neck[0], sh, s1, off)[::-1]], "screen", (*o, 0), uvs=quad), "octOver"))
        SIDES.append((face([*side(o, d0, wh, y0, off), *side(o, d1, wh, y1, off)[::-1]], "screen", (*o, 0.6), uvs=quad), "octSays"))
        # The corner on from it.
        n = WAYS[(i + 1) % 4]
        g = math.sqrt(0.5)
        c = ((o[0] + n[0]) * g, (o[1] + n[1]) * g)

        def corner(z, w, lo, hi):
            d, f = lvl(z, lo, hi)
            return side(c, (d + f) * g, w, z, off)  # noqa: B023

        SIDES.append((face([*corner(c0, ch, head, neck), *corner(c1, ch, head, neck)[::-1]], "screen", (*c, 0), uvs=quad), "octCorner"))
        a, b = (math.sqrt(2) * (lvl(z, foot, head)[0] - lvl(z, foot, head)[1]) / 2 - 0.12 for z in (w0, w1))
        u = a / b / 2
        SIDES.append((face([*corner(w0, a, foot, head), *corner(w1, b, foot, head)[::-1]], "screen", (*c, -0.15), uvs=[(0.5 - u, 1), (0.5 + u, 1), (1, 0), (0, 0)]), "octWedge"))
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * 6.5, CY + sy * 6.5, top[2]), (CX + sx * 6.5, CY + sy * 6.5, O["up"]), 0.09, "cable", 4)
    long_boards(("archPane", "archPane", "archPane", "archPane", "archSign", "archPane"))
    # The building's sign on each of the shafts.
    (x, y), (nx, ny), sh, (z0, z1) = (SHAFT[k] for k in ("at", "way", "half", "z"))
    region("octShaft", 2 * sh, z1 - z0, "name", px=16)
    for sx in (-1, 1):
        for sy in (-1, 1):
            way = (-sx * nx, -sy * ny)
            m = (CX + sx * x + way[0] * 0.15, CY + sy * y + way[1] * 0.15)
            p, q = ((m[0] + way[1] * sh * k, m[1] - way[0] * sh * k) for k in (-1, 1))
            SIDES.append((face([(*p, z0), (*q, z0), (*q, z1), (*p, z1)], "screen", (*way, 0), uvs=quad), "octShaft"))
    gate_signs()
    return ring(foot), foot[2]


# The Spectrum's of 1967 to 1986 (STYLE=rim), off a picture of a game in 1977 and
# two of 1967 and 1968 (their cameras solved, see arenas.py _spectrum): four faces
# of bulbs leaning in to the foot, each in a thick cream rim with round corners,
# cream between them; a black box under it with a lit sign on each side, white
# lamps in its underside.
RIM = {
    # (How far out, half how wide a side is, how high.)
    "foot": (7.5, 6.75, 32.6),
    "head": (8.5, 7.35, 45.3),
    # (Its picture: half how wide at the foot and at the head, how high, how
    # round.)
    "face": (6.0, 6.3, 33.55, 44.45, 1.0),
    "box": (7.05, 29.1),
    "sign": (5.2, 29.55, 32.15),
    "up": 73.0,
}


def round_rect(a, z0, b, z1, r, n=4):
    """(across, up) round a face as wide as 2a at z0 and 2b at z1, its corners
    round."""
    out = []
    for sx, z, w, t in ((1, z0, a, -90), (1, z1, b, 0), (-1, z1, b, 90), (-1, z0, a, 180)):
        cx, cz = sx * (w - r), z + (r if z == z0 else -r)
        for k in range(n + 1):
            t_ = math.radians(t + 90 * k / n)
            out.append((cx + r * math.cos(t_), cz + r * math.sin(t_)))
    return out


def build_rim():
    foot, head, (a, b, z0, z1, r) = RIM["foot"], RIM["head"], RIM["face"]
    out_at = lambda z: foot[0] + (head[0] - foot[0]) * (z - foot[2]) / (head[2] - foot[2])  # noqa: E731
    at = lambda o, x, z, d=0.0: (CX + o[0] * (out_at(z) + d) + o[1] * x, CY + o[1] * (out_at(z) + d) - o[0] * x, z)  # noqa: E731
    region("rimFace", 2 * b, z1 - z0, "main", px=44)
    inner = round_rect(a, z0, b, z1, r)
    n = len(inner)
    outer = round_rect(foot[1], foot[2], head[1], head[2], 1.5)
    for i, o in enumerate(WAYS):
        # (Set back a little in its rim.)
        SIDES.append((face([at(o, x, z, -0.3) for x, z in inner], "screen", (*o, -0.1), uvs=[((1 + x / b) / 2, (z1 - z) / (z1 - z0)) for x, z in inner]), "rimFace"))
        for k in range(n):
            j = (k + 1) % n
            (xa, za), (xb, zb), (xc, zc), (xd, zd) = outer[k], outer[j], inner[j], inner[k]
            face([at(o, xa, za), at(o, xb, zb), at(o, xc, zc, 0.12), at(o, xd, zd, 0.12)], "gold", (*o, 0))
            m = ((xc + xd) / 2, (zc + zd) / 2 - (z0 + z1) / 2)
            face([at(o, xd, zd, 0.12), at(o, xc, zc, 0.12), at(o, xc, zc, -0.3), at(o, xd, zd, -0.3)], "gold", (-o[1] * m[0], o[0] * m[0], -m[1]))
        # (What the round corners leave of its case; the corner on to the next.)
        for sx, sz, l in ((1, 0, foot), (1, 1, head), (-1, 1, head), (-1, 0, foot)):
            c = (sx * l[1], l[2])
            q = sorted(outer, key=lambda p: math.dist(p, c))[:5]
            q.sort(key=lambda p: math.atan2(p[1] - c[1], p[0] - c[0]) % math.tau if sx > 0 else math.atan2(p[1] - c[1], -(p[0] - c[0])) % math.tau)
            for p, s in zip(q, q[1:]):
                face([at(o, *c), at(o, *p), at(o, *s)], "gold", (*o, 0))
        e = WAYS[(i + 1) % 4]
        face([at(o, foot[1], foot[2]), at(e, -foot[1], foot[2]), at(e, -head[1], head[2]), at(o, head[1], head[2])], "gold", (o[0] + e[0], o[1] + e[1], 0))
    for l, way in ((foot, -1), (head, 1)):
        face([at(o, s * l[1], l[2]) for o in WAYS for s in (-1, 1)], "deck", (0, 0, way))
    # The box under it, its signs; the lamps in its underside.
    h, lo = RIM["box"]
    level(box_foot(2 * h, 2 * h), box_foot(2 * h, 2 * h), lo, foot[2], [None] * 4, bottom="deck")
    w, s0, s1 = RIM["sign"]
    for reg in ("rimSignA", "rimSignB"):
        region(reg, 2 * w, s1 - s0, "name", px=34)
    for i, o in enumerate(WAYS):
        SIDES.append((face([*side_line(o, h + 0.06, s0, w), *side_line(o, h + 0.06, s1, w)[::-1]], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), ("rimSignA", "rimSignB")[i % 2]))
    region("rimLamp", 0.8, 0.8, "name", px=10)
    for x in (-5.0, -2.5, 0.0, 2.5, 5.0):
        for y in (-5.0, -2.5, 2.5, 5.0):
            ring = [(math.cos(math.pi * k / 4), math.sin(math.pi * k / 4)) for k in range(8)]
            SIDES.append((face([(CX + x + 0.38 * c, CY + y + 0.38 * s, lo - 0.05) for c, s in ring], "screen", (0, 0, -1), uvs=[((1 + c) / 2, (1 + s) / 2) for c, s in ring]), "rimLamp"))
    wires(6.4, head[2], RIM["up"])
    return box_foot(2 * h, 2 * h), lo


# And its next, to 1996 (STYLE=vision: ArenaVision), off five pictures of about 1990
# and one of 1996, their cameras solved together: six screens leaning in to the
# foot, a lit sign over each, a skirt round under them; hung below it a black
# square box with the score and a sign on each side. Cream horns hang in two
# curved clusters beside it.
VISION = {
    "band": (14.05, 50.1, 53.3),
    "sign": (5.8, 50.45, 52.9),
    "case": ((11.35, 40.9), (13.55, 49.6)),
    # (Half how wide, how far out and how high its screens' feet and heads are.)
    "screen": (5.7, (11.05, 41.25), (13.2, 49.0)),
    "skirt": (13.0, 39.5),
    "neck": 5.2,
    "box": (7.2, 30.05, 37.0),
    "score": (6.9, 33.3, 36.85),
    "under": (5.8, 30.45, 33.0),
    "up": 73.0,
}


def build_vision():
    V = VISION
    ways = [(math.sin(math.radians(60 * k)), math.cos(math.radians(60 * k))) for k in range(6)]
    tan = math.tan(math.radians(30))
    at = lambda o, d, x, z: (CX + o[0] * d + o[1] * x, CY + o[1] * d - o[0] * x, z)  # noqa: E731
    wall = lambda o, lo, hi, mat, up=0.0: face([at(o, lo[0], -lo[0] * tan, lo[1]), at(o, lo[0], lo[0] * tan, lo[1]), at(o, hi[0], hi[0] * tan, hi[1]), at(o, hi[0], -hi[0] * tan, hi[1])], mat, (*o, up))  # noqa: E731
    quad = [(0, 1), (1, 1), (1, 0), (0, 0)]
    d, b0, b1 = V["band"]
    sw, s0, s1 = V["sign"]
    foot, head = V["case"]
    w, lo, hi = V["screen"]
    skirt, neck, (h, z0, z1) = V["skirt"], V["neck"], V["box"]
    region("visionScreen", 2 * w, math.dist(lo, hi), "main", px=26)
    signs = ("visionOverA", "visionOverB", "visionOverC")
    for reg in signs:
        region(reg, 2 * sw, s1 - s0, "name", px=26)
    off = lambda z: foot[0] + (head[0] - foot[0]) * (z - foot[1]) / (head[1] - foot[1]) + 0.07  # noqa: E731
    for i, o in enumerate(ways):
        wall(o, (d, b0), (d, b1), "housing")
        SIDES.append((face([at(o, d + 0.06, x, z) for x, z in ((-sw, s0), (sw, s0), (sw, s1), (-sw, s1))], "screen", (*o, 0), uvs=quad), signs[i % 3]))
        # (A pale ledge over the screens, their case, the skirt.)
        wall(o, (head[0], head[1]), (d + 0.5, b0), "plate", -1.0)
        wall(o, foot, head, "housing", -0.2)
        SIDES.append((face([at(o, off(z), x, z) for x, z in ((-w, lo[1]), (w, lo[1]), (w, hi[1]), (-w, hi[1]))], "screen", (*o, -0.2), uvs=quad), "visionScreen"))
        wall(o, skirt, (foot[0], foot[1]), "cabinet", 0.8)
    ring = lambda l: [at(o, l[0], -l[0] * tan, l[1]) for o in ways]  # noqa: E731
    face(ring((d, b1)), "deck", (0, 0, 1))
    face(ring(skirt), "deck", (0, 0, -1))
    # Steel on top of it, in low triangles.
    for o in ways:
        for x in (-0.66, 0.0, 0.66):
            p = at(o, d - 1.0, x * d * tan, b1)
            q = at(o, d - 1.6, (x + 0.33) * (d - 1.6) * tan, b1 + 2.0)
            r = at(o, d - 1.6, (x - 0.33) * (d - 1.6) * tan, b1 + 2.0)
            rod(p, q, 0.1, "steel", 4)
            rod(p, r, 0.1, "steel", 4)
        rod(at(o, d - 1.6, -(d - 1.6) * tan, b1 + 2.0), at(o, d - 1.6, (d - 1.6) * tan, b1 + 2.0), 0.12, "steel", 4)
        rod(at(o, d - 1.6, -(d - 1.6) * tan, b1 + 2.0), at(o, 1.0, 0.0, V["up"]), 0.07, "cable", 4)
    # The box with the score.
    level(box_foot(2 * neck, 2 * neck), box_foot(2 * neck, 2 * neck), z1, skirt[1], [None] * 4)
    level(box_foot(2 * h, 2 * h), box_foot(2 * h, 2 * h), z0, z1, [None] * 4, top="deck", bottom="deck")
    cw, c0, c1 = V["score"]
    region("visionScore", 2 * cw, c1 - c0, "main", px=44)
    uw, u0, u1 = V["under"]
    for reg in ("visionUnderA", "visionUnderB"):
        region(reg, 2 * uw, u1 - u0, "name", px=34)
    for i, o in enumerate(WAYS):
        for reg, x, a, b in (("visionScore", cw, c0, c1), (("visionUnderA", "visionUnderB")[i % 2], uw, u0, u1)):
            SIDES.append((face([*side_line(o, h + 0.06, a, x), *side_line(o, h + 0.06, b, x)[::-1]], "screen", (*o, 0), uvs=quad), reg))
    # The horns: each cluster a curve of them, looking out over one end's half.
    for s in (-1, 1):
        for k in range(5):
            t = math.radians(8.0 + 17.0 * k)
            ax = Vector((s * math.cos(t), 0.0, -math.sin(t)))
            up = Vector((s * math.sin(t), 0.0, math.cos(t)))
            c = (CX + s * (26.0 + 6.5 * math.cos(t) - 6.5), CY, 56.5 - 8.5 * math.sin(t))
            for y in (-3.4, 0.0, 3.4):
                # (Its mouth wide, its throat narrow.)
                P_ = lambda f, a, b, y=y: tuple(c[j] + ax[j] * f + up[j] * b + (y + a if j == 1 else 0.0) for j in range(3))  # noqa: B023, E731
                m = [P_(1.2, a * 1.5, b * 1.05) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
                q = [P_(-1.1, a * 0.7, b * 0.5) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
                n_ = [P_(0.0, a * 0.5, b * 0.35) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
                for j in range(4):
                    e = (j + 1) % 4
                    way = tuple((m[j][u] + m[e][u]) / 2 - P_(1.2, 0, 0)[u] for u in range(3))
                    face([m[j], m[e], q[e], q[j]], "gold", way)
                    face([m[j], m[e], n_[e], n_[j]], "gold", tuple(-v + ax[u] * 0.3 for u, v in enumerate(way)))
                face(n_, "grille", tuple(ax))
        for y in (-4.0, 4.0):
            rod((CX + s * 25.0, CY + y, 57.5), (CX + s * 25.0, CY + y, V["up"]), 0.07, "cable", 4)
    return box_foot(2 * h, 2 * h), z0


# The sports timer of the 1940s to 1960s: Boston Garden's until 1969 (STYLE=dials),
# off the hall's photos of 1951 and 1964 and one of a game under it (its camera
# solved with the board, 2026-12-25), and Chicago Stadium's until 1975 (STYLE=timer),
# off a hockey game's picture of 1968 (12 ft wide by its maker's own word, 29 ft
# up by the balconies behind it): four flat painted panels round a square, dials
# for the time and the penalties, slots the numbers were hung in - and a clock
# with the time of day standing up over the middle of each.
# (`foot`: how high it hangs. The clocks: how high over that their middles are,
# their radius, how far out. `kind`: whose paint it has, see oldBoards.ts.)
DIALS = {"half": 6.0, "tall": 6.8, "watch": (7.75, 2.45, 0.18)}
TIMERS = {
    "dials": {"foot": 54.6, "up": 66.0, "kind": "dial"},
    "timer": {"foot": 29.2, "up": 83.0, "kind": "timer"},
}


def build_dials():
    own = TIMERS[STYLE]
    h = DIALS["half"]
    z0 = own["foot"]
    z1 = z0 + DIALS["tall"]
    region(f"{own['kind']}Face", 2 * h, z1 - z0, "main", px=44)
    level(box_foot(2 * h - 0.1, 2 * h - 0.1), box_foot(2 * h - 0.1, 2 * h - 0.1), z0, z1, [None] * 4, top="deck")
    sheets(f"{own['kind']}Face", h, z0, h, z1, "paint")
    zc, r, off = DIALS["watch"]
    zc += z0
    region(f"{own['kind']}Watch", 2 * r, 2 * r, "main", px=44)
    ring = [(math.cos(math.pi * k / 14), math.sin(math.pi * k / 14)) for k in range(28)]
    for o in WAYS:
        at = lambda d, x, z: (CX + o[0] * d + o[1] * x, CY + o[1] * d - o[0] * x, z)  # noqa: E731, B023
        SIDES.append((face([at(h + off, r * x, zc + r * y) for x, y in ring], "paint", (*o, 0), uvs=[((1 + x) / 2, (1 - y) / 2) for x, y in ring]), f"{own['kind']}Watch"))
        face([at(h - 0.2, r * x, zc + r * y) for x, y in ring], "housing", (-o[0], -o[1], 0))
        for k in range(28):
            (xa, ya), (xb, yb) = ring[k], ring[(k + 1) % 28]
            face([at(d, r * x, zc + r * y) for d, x, y in ((h + off, xa, ya), (h + off, xb, yb), (h - 0.2, xb, yb), (h - 0.2, xa, ya))], "plate", (o[1] * (xa + xb), -o[0] * (xa + xb), ya + yb))
        # (The scrolls either side of it, down onto the panel.)
        for s in (-1, 1):
            pts = [(2.35, 1.2), (2.75, 1.05), (2.8, 0.5), (3.2, 0.55), (3.3, 0.02)]
            for (xa, za), (xb, zb) in zip(pts, pts[1:]):
                rod(at(h - 0.05, s * xa, z1 + za), at(h - 0.05, s * xb, z1 + zb), 0.06, "plate", 4)
    wires(4.6, z1, own["up"], 0.06)
    return box_foot(2 * h, 2 * h), z0


# The Oakland Coliseum Arena's of 1966 (STYLE=saucer), off one of its architects'
# photos, its camera solved (see arenas.py _oak_decks): a round drum leaning in to
# its foot, dark, a cream lid on it with a square hole in its middle, a cream line
# round its foot. The score to each of its four ways; between two of them a round
# sign.
SAUCER = {
    # (How far out, how high.)
    "foot": (15.8, 28.1),
    "head": (17.3, 36.0),
    "lid": 0.5,  # how deep the cream line at its head is, and at its foot
    "hole": 9.6,  # half as wide
    "face": 31.0,  # degrees each way from the middle of its way
    "disc": 13.0,
    "up": 63.0,
}


def build_saucer():
    (r0, z0), (r1, z1), lip = SAUCER["foot"], SAUCER["head"], SAUCER["lid"]
    n = 8  # pieces to an eighth of it, whatever is on them

    def at(o, deg, z, d=0.0):
        t, r = math.radians(deg), r0 + (r1 - r0) * (z - z0) / (z1 - z0) + d
        return (CX + r * (o[0] * math.cos(t) + o[1] * math.sin(t)), CY + r * (o[1] * math.cos(t) - o[0] * math.sin(t)), z)

    f, c = SAUCER["face"], SAUCER["disc"]
    za, zb = z0 + lip * 0.7, z1 - lip
    slant = math.hypot(zb - za, (r1 - r0) * (zb - za) / (z1 - z0))
    mid = (r0 + r1) / 2
    region("saucerFace", math.radians(2 * f) * mid, slant, "main", px=44)
    region("saucerDisc", math.radians(2 * c) * mid, slant, "main", px=28)
    hole = SAUCER["hole"]
    for o in WAYS:
        for reg, a, b, m in (("saucerFace", -f, f, n + 2), (None, f, 45.0 - c, 1), ("saucerDisc", 45.0 - c, 45.0 + c, 5), (None, 45.0 + c, 90.0 - f, 1)):
            for i in range(m):
                p, q = a + (b - a) * i / m, a + (b - a) * (i + 1) / m
                way = at(o, (p + q) / 2, 0.0)
                way = (way[0] - CX, way[1] - CY, 0.0)
                low = (way[0], way[1], -0.19 * math.hypot(*way[:2]))
                pts = [at(o, p, za), at(o, q, za), at(o, q, zb), at(o, p, zb)]
                if reg:
                    SIDES.append((face(pts, "screen", low, uvs=[(i / m, 1), ((i + 1) / m, 1), ((i + 1) / m, 0), (i / m, 0)]), reg))
                else:
                    face(pts, "housing", low)
                # Its cream edges, a little proud.
                for y0, y1 in ((z0, za), (zb, z1)):
                    face([at(o, p, y0, 0.12), at(o, q, y0, 0.12), at(o, q, y1, 0.12), at(o, p, y1, 0.12)], "gold", low)
                face([at(o, p, zb, 0.12), at(o, q, zb, 0.12), at(o, q, zb), at(o, p, zb)], "gold", (0, 0, -1))
                face([at(o, p, za, 0.12), at(o, q, za, 0.12), at(o, q, za), at(o, p, za)], "gold", (0, 0, 1))
        # The lid, round its square hole: a fan from each of the hole's sides,
        # one from its corner; down the hole.
        P = lambda u, d, z, o=o: (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)  # noqa: E731
        ring = [at(o, -45.0 + 90.0 * i / 12, z1, 0.12) for i in range(13)]
        L, R = P(-hole, hole, z1), P(hole, hole, z1)
        for i in range(12):
            face([ring[i], ring[i + 1], R if i >= 6 else L], "gold", (0, 0, 1))
        face([ring[6], R, L], "gold", (0, 0, 1))
        face([L, R, P(hole, hole, z0 + 3.0), P(-hole, hole, z0 + 3.0)], "back", (-o[0], -o[1], 0))
    face([(CX + sx * hole, CY + sy * hole, z0 + 3.0) for sx, sy in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "deck", (0, 0, 1))
    foot = oval_foot(2 * r0, 2 * r0, 32)
    face([(*p, z0) for p in foot], "deck", (0, 0, -1))
    wires(hole - 0.6, z0 + 3.0, SAUCER["up"], 0.08)
    return foot, z0


# The same hall's after it was rebuilt, 1997 to 2012 (STYLE=diadem), off a photo
# of about 2008 and stills: four screens leaning out as they go up, dark between
# them; over them a black band of lamps, flat on each side and across each
# corner; a ring of screen over that, wide with round corners; a round one under
# the four.
DIADEM = {
    "low": (8.35, 35.5, 38.1),
    "main": (38.6, 12.0, 10.87, 49.0, 12.75, 10.6),  # (z, how far out, half how wide; the same at its head)
    "band": (49.5, 14.0, 56.8, 15.3, 4.4),  # (z, how far out; the same at its head; its corners cut so much)
    "ring": (57.0, 59.5, 16.25, 6.0),  # (its corners how round)
    "up": 62.5,
}


def ring_of(foot, z0, z1, reg, kind, off, **kw):
    """A ring of screen: four pictures round it, one to a side."""
    skins = [reg] * len(foot)
    screens_of(foot, skins, z1 - z0 - 0.2, kind, 4, off)
    level(foot, foot, z0, z1, skins, top="deck", lip=0.1, repeat=4, offset=off, **kw)


def build_diadem():
    T = DIADEM
    r, a, b = T["low"]
    ring_of(oval_foot(2 * r, 2 * r, 40), a, b, "lower", "lower", -5)
    z0, d0, w0, z1, d1, w1 = T["main"]
    lo, hi = box_foot(2 * d0, 2 * d0, d0 - w0), box_foot(2 * d1, 2 * d1, d1 - w1)
    skins = [s if s != "corner" else None for s in skins_for(lo, "mainLong", "mainLong", "corner")]
    screens_of([((p[0] + q[0]) / 2, (p[1] + q[1]) / 2) for p, q in zip(lo, hi)], skins, math.hypot(z1 - z0, d1 - d0) - 0.3, "main", px=30)
    level(lo, hi, z0, z1, skins, top="deck", bottom="deck", lip=0.15)
    z0, d0, z1, d1, cut = T["band"]
    lo, hi = box_foot(2 * d0, 2 * d0, cut), box_foot(2 * d1, 2 * d1, cut)
    skins = skins_for(lo, "barLong", "barLong", "cornerBar")
    screens_of(hi, skins, math.hypot(z1 - z0, d1 - d0) - 0.4, "bar", px=26)
    level(lo, hi, z0, z1, skins, top="deck", bottom="deck", lip=0.2)
    z0, z1, d, r = T["ring"]
    foot = round_foot(2 * d, 2 * d, r, 4)
    # (Its first corner at the start of a side: a picture a side, from one
    # corner's middle to the next.)
    n = len(foot)
    ring_of(foot, z0, z1, "top", "top", next(k for k in range(n) if abs(foot[k % n][0] - CX + (foot[k % n][1] - CY)) < 0.35))
    wires(7.0, z1, T["up"])
    for x, y in ((-9.0, -9.0), (9.0, -9.0), (9.0, 9.0), (-9.0, 9.0)):
        box((CX + x - 1.4, CY + y - 1.4, z1 + 0.6), (CX + x + 1.4, CY + y + 1.4, z1 + 3.4), "cabinet")
    return None, T["low"][1]


# And its last, 2012 to 2019 (STYLE=goblet), off a seat's photo whose camera is
# solved and three stills: four tall screens, bowed a little, leaning out as they
# go up, a narrow dark strip at each corner; round rings under and over them.
# (Its makers': the rings 50 and 96 ft round, 2 ft high.)
GOBLET = {
    "low": (7.95, 33.7, 36.0),
    "main": (37.0, 9.6, 54.0, 11.1, 0.55, 0.5),  # (z, out, z, out, bowed, its corners')
    "ring": (15.3, 55.0, 57.2),
    "corners": (111.0, 27.0, 12.2, 65.4, 72.6),  # (how far along the court, across it, half how wide, z)
    "sign": (8.2, 1.85, 19.5),  # (half how long, how tall, from one to the next)
    "signs": -62.2,  # the first one's middle
    "front": (25.0 - 122.2, 51.05),
    "up": 62.0,
}


def build_goblet():
    T = GOBLET
    for k, reg, kind, m in (("low", "lower", "lower", 40), ("ring", "barLong", "bar", 48)):
        r, a, b = T[k]
        ring_of(oval_foot(2 * r, 2 * r, m), a, b, reg, kind, -m // 8, belly="belly" if k == "low" else None)
    z0, d0, z1, d1, bow, cut = T["main"]
    N = 5
    lo, hi = [], []
    # (Round the way the outlines go: the near side, the right, the far, the left.)
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        for ring, d in ((lo, d0), (hi, d1)):
            for i in range(N + 1):
                t = -1 + 2 * i / N
                out, u = d + bow * (1 - t * t), (d - cut) * t
                ring.append((CX + ox * out + oy * u, CY + oy * out - ox * u))
    skins = (["mainLong"] * N + [None]) * 4
    screens_of([((p[0] + q[0]) / 2, (p[1] + q[1]) / 2) for p, q in zip(lo, hi)], skins, math.hypot(z1 - z0, d1 - d0) - 0.4, "main", px=24)
    level(lo, hi, z0, z1, skins, top="deck", bottom="trim", lip=0.2)
    # Its neck down to the lower ring; what it hangs on, the speakers round it.
    level(box_foot(12.0, 12.0, 3.0), box_foot(17.0, 17.0, 3.0), T["low"][2], z0, [None] * 8, cap_top=False, cap_bottom=False, other="trim")
    level(box_foot(15.0, 15.0, 3.0), box_foot(15.0, 15.0, 3.0), z1, T["ring"][1], [None] * 8, cap_top=False, cap_bottom=False)
    wires(7.0, T["ring"][2], T["up"])
    for i in range(8):
        t = math.radians(22.5 + 45 * i)
        x, y = CX + 19.5 * math.cos(t), CY + 19.5 * math.sin(t)
        speaker(x, y, 62.0, boxes=4, w=4.2, h=1.3, d=2.4, up=66.0)
    # The three screens in a row hung at each corner: the score between two of
    # the team's (its sponsors' there).
    dx, dy, half, za, zb = T["corners"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            c, o = (CX + sx * dx, CY + sy * dy), Vector((-sx, -0.45 * sy, 0.0)).normalized()
            at = lambda u, z: (c[0] - o.y * u, c[1] + o.x * u, z)  # noqa: B023
            for i, reg in enumerate(("cornerMain", "scorePanel", "cornerMain")):
                a, b = ((half * (2 * j / 3 - 1)) * sx * sy for j in ((i, i + 1) if sx * sy > 0 else (i + 1, i)))
                a, b = sorted((a, b), reverse=True)
                panel([at(a, za), at(b, za)], [at(a, zb), at(b, zb)], reg, (o.x, o.y), lip=0.15, thick=0.9)
    # The sponsors' signs along the upper level's front on the far side (off a
    # photo of 2017, its camera solved): eight pictures in one, four across.
    half, tall, step = T["sign"]
    region("frontSigns", 8 * half, 2 * tall, "main", px=17)
    for i in range(8):
        x = CX + T["signs"] + i * step
        u, v = (i % 4) / 4, 0.5 - (i // 4) / 2
        y, z = T["front"]
        pts = [(x - half, y, z), (x + half, y, z), (x + half, y, z + tall), (x - half, y, z + tall)]
        SIDES.append((face(pts, "screen", (0, 1, 0), uvs=[(u, v), (u + 0.25, v), (u + 0.25, v + 0.5), (u, v + 0.5)]), "frontSigns"))
    return None, T["low"][1]


# The Palace of Auburn Hills's first, 1988 to 1999 (STYLE=mast), off three stills
# of 1990 and 1991, their cameras solved with the court: a black box, a tall post
# at each corner leaning out as it goes up (white in 1990, red with a beer's name
# down it in 1991); between them on each side a sign, the clock, a picture with a
# team and its five men either side, a lit sign at the foot. Steel for the lights
# round its head.
MAST = {
    "foot": (14.75, 36.0),  # (how far out the posts' corners are, how high)
    "head": (16.25, 57.0),
    "post": 2.8,
    "face": (38.4, 52.0),
    "over": (10.4, 52.4, 56.4),  # (half how wide, from and to how high)
    "under": (9.0, 34.5, 38.2),
    "back": 0.7,  # how far in from the posts its faces are
    "arms": 23.0,
    "up": 98.0,
}


def build_mast():
    V = MAST
    (d0, z0), (d1, z1), c = V["foot"], V["head"], V["post"]
    out_at = lambda z: d0 + (d1 - d0) * (z - z0) / (z1 - z0)  # noqa: E731
    at = lambda o, d, x, z: (CX + o[0] * d + o[1] * x, CY + o[1] * d - o[0] * x, z)  # noqa: E731
    quad = [(0, 1), (1, 1), (1, 0), (0, 0)]
    b = V["back"]
    lean = -(d1 - d0) / (z1 - z0)
    f0, f1 = V["face"]
    half = out_at(f1) - c
    region("mastFace", 2 * half, f1 - f0, "main", px=36)
    ow, o0, o1 = V["over"]
    uw, u0, u1 = V["under"]
    region("mastOver", 2 * ow, o1 - o0, "name", px=26)
    region("mastUnder", 2 * uw, u1 - u0, "name", px=26)
    region("mastPost", c, z1 - z0, "name", px=26)
    for o in WAYS:
        # The box, set back between the posts.
        face([at(o, out_at(z) - b, s * (out_at(z) - c), z) for z, s in ((z0, -1), (z0, 1), (z1, 1), (z1, -1))], "housing", (*o, lean))
        q = [(f0, -1), (f0, 1), (f1, 1), (f1, -1)]
        w = lambda z: out_at(z) - c - 0.05  # noqa: E731
        SIDES.append((face([at(o, out_at(z) - b + 0.06, s * w(z), z) for z, s in q], "screen", (*o, lean), uvs=[(0.5 + s * w(z) / half / 2, (f1 - z) / (f1 - f0)) for z, s in q]), "mastFace"))
        SIDES.append((face([at(o, out_at(z) - b + 0.06, s * ow, z) for z, s in ((o0, -1), (o0, 1), (o1, 1), (o1, -1))], "screen", (*o, lean), uvs=quad), "mastOver"))
        # The sign at its foot: a case of its own, a little down out of the box.
        d = out_at(u0) - 0.5
        SIDES.append((face([at(o, d + 0.05, s * uw, z) for z, s in ((u0, -1), (u0, 1), (u1, 1), (u1, -1))], "screen", (*o, 0), uvs=quad), "mastUnder"))
        for z, up in ((u0 - 0.2, -1), (u1 + 0.2, 1)):
            face([at(o, e, s * (uw + 0.2), z) for e, s in ((d, -1), (d, 1), (d - 1.2, 1), (d - 1.2, -1))], "housing", (0, 0, up))
        for s in (-1, 1):
            face([at(o, e, s * (uw + 0.2), z) for e, z in ((d, u0 - 0.2), (d, u1 + 0.2), (d - 1.2, u1 + 0.2), (d - 1.2, u0 - 0.2))], "housing", (o[1] * s, -o[0] * s, 0))
        face([at(o, d, s * (uw + 0.2), z) for z, s in ((u0 - 0.2, -1), (u0 - 0.2, 1), (u1 + 0.2, 1), (u1 + 0.2, -1))], "housing", (*o, 0))
        face([at(o, d - 1.2, s * (uw + 0.2), z) for z, s in ((u0 - 0.2, -1), (u0 - 0.2, 1), (u1 + 0.2, 1), (u1 + 0.2, -1))], "housing", (-o[0], -o[1], 0))
        # The post's two sides that look this way: its own out, the next one's in.
        for s in (-1, 1):
            p = [(z0, 0), (z0, 1), (z1, 1), (z1, 0)]
            pts = [at(o, out_at(z), s * (out_at(z) - c * (1 - k) if s > 0 else out_at(z) - c * k), z) for z, k in p]
            SIDES.append((face(pts, "paint", (*o, lean), uvs=[(k, (z1 - z) / (z1 - z0)) for z, k in p]), "mastPost"))
            face([at(o, e, s * (out_at(z) - c), z) for z, e in ((z0, out_at(z0)), (z1, out_at(z1)), (z1, out_at(z1) - b), (z0, out_at(z0) - b))], "plate", (-o[1] * s, o[0] * s, 0))
    for d, z, up in ((d0, z0, -1), (d1, z1, 1)):
        face([(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "deck", (0, 0, up))
    truss(box_foot(2 * V["arms"], 2 * V["arms"]), z1 + 0.6, 2.0)
    a = V["arms"] - 1.6
    for x in (-8.0, 8.0):
        rod((CX + x, CY - a, z1 + 0.6), (CX + x, CY + a, z1 + 0.6), 0.1, "steel", 4)
        rod((CX - a, CY + x, z1 + 0.6), (CX + a, CY + x, z1 + 0.6), 0.1, "steel", 4)
    wires(10.0, z1, V["up"])
    wires(V["arms"] - 1.6, z1 + 2.6, V["up"])
    return box_foot(2 * d0, 2 * d0), z0


# Its second, 1999 to 2014 (STYLE=collar), off a hockey night's photo of 2008 whose
# camera is solved, and one of it switched off from below: four screens leaning
# out, a sign bent round each corner between them; a round ring of screen under
# them, a wider one over; on that a black box with the score in lamps on each
# side between two signs in neon; speakers hung round its head.
COLLAR = {
    "low": (8.7, 35.1, 37.9),
    "main": (39.8, 10.0, 49.1, 11.6, 7.85),  # (z, out, z, out, half how wide)
    "ring": (15.2, 51.6, 53.8),
    "score": (14.25, 56.2, 63.7),
    "speakers": (17.5, 74.0),
    "truss": 74.8,
    "up": 98.0,
}


def build_collar():
    T = COLLAR
    # (Its two rings lit from the fall of 2004; what was on them before no photo
    # shows: plain.)
    for name, n, skins in (("low", 40, ("lower", "lower", -5)), ("ring", 48, ("barLong", "bar", -6))):
        r, a, b = T[name]
        foot = oval_foot(2 * r, 2 * r, n)
        if STYLE == "collarBare":
            level(foot, foot, a, b, [None] * n, top="deck", bottom="deck")
        else:
            ring_of(foot, a, b, *skins, **({"belly": "belly"} if name == "low" else {}))
    z0, d0, z1, d1, w = T["main"]
    at = lambda o, d, x, z: (CX + o[0] * d + o[1] * x, CY + o[1] * d - o[0] * x, z)  # noqa: E731
    lean = -(d1 - d0) / (z1 - z0)
    K = 5

    def corner(o, d):
        # From this side's right edge round to the next one's left one: bowed.
        n = (o[1], -o[0])
        p, q = at(o, d, w, 0), at(n, d, -w, 0)
        m = ((o[0] + n[0]) * 0.7071, (o[1] + n[1]) * 0.7071)
        out = []
        for i in range(K + 1):
            t = i / K
            h = 1.5 * (1 - (2 * t - 1) ** 2)
            out.append((p[0] + (q[0] - p[0]) * t + m[0] * h, p[1] + (q[1] - p[1]) * t + m[1] * h))
        return out

    lo, hi = [], []
    region("mainLong", 2 * w - 0.4, math.hypot(z1 - z0, d1 - d0) - 0.4, "main", px=30)
    region("collarCorner", math.dist(corner(WAYS[0], d1)[0], corner(WAYS[0], d1)[-1]) * 1.12, math.hypot(z1 - z0, d1 - d0), "name", px=22)
    for o in WAYS:
        edge = lambda k, x: at(o, d0 + (d1 - d0) * k + (0.05 if abs(x) < w else 0.0), x, z0 + (z1 - z0) * k)  # noqa: B023, E731
        face([edge(0, -w), edge(0, w), edge(1, w), edge(1, -w)], "bezel", (*o, lean))
        SIDES.append((face([edge(0.02, -w + 0.2), edge(0.02, w - 0.2), edge(0.98, w - 0.2), edge(0.98, -w + 0.2)], "screen", (*o, lean), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "mainLong"))
        a, b = corner(o, d0), corner(o, d1)
        for i in range(K):
            j = i + 1
            way = ((a[i][0] + a[j][0]) / 2 - CX, (a[i][1] + a[j][1]) / 2 - CY, 10 * lean)
            SIDES.append((face([(*a[i], z0), (*a[j], z0), (*b[j], z1), (*b[i], z1)], "paint", way, uvs=[(i / K, 1), (j / K, 1), (j / K, 0), (i / K, 0)]), "collarCorner"))
        lo += a
        hi += b
    face([(*p, z1) for p in hi], "deck", (0, 0, 1))
    # In under them to the lower ring, and up to the wide one.
    m = len(lo)
    low = [(CX + (x - CX) * 0.78, CY + (y - CY) * 0.78) for x, y in lo]
    for i in range(m):
        j = (i + 1) % m
        o_ = (lo[i][0] + lo[j][0] - 2 * CX, lo[i][1] + lo[j][1] - 2 * CY)
        face([(*lo[i], z0), (*lo[j], z0), (*low[j], T["low"][2] - 0.1), (*low[i], T["low"][2] - 0.1)], "trim", (*o_, -20.0))
    level(box_foot(17.0, 17.0, 4.0), box_foot(17.0, 17.0, 4.0), z1, T["ring"][1], [None] * 8, cap_top=False, cap_bottom=False)
    # The box with the score.
    h, a, b = T["score"]
    level(box_foot(20.0, 20.0, 4.0), box_foot(20.0, 20.0, 4.0), T["ring"][2], a, [None] * 8, cap_top=False, cap_bottom=False)
    foot = box_foot(2 * h, 2 * h)
    level(foot, foot, a, b, [None] * 4, top="deck", bottom="deck")
    region("collarScore", 2 * h - 0.6, b - a - 0.5, "main", px=30)
    for o in WAYS:
        SIDES.append((face([*side_line(o, h + 0.06, a + 0.25, h - 0.3), *side_line(o, h + 0.06, b - 0.25, h - 0.3)[::-1]], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "collarScore"))
    # The speakers round its head, the steel they hang on.
    r, top = T["speakers"]
    for i in range(12):
        t = math.radians(15 + 30 * i)
        speaker(CX + r * math.cos(t), CY + r * math.sin(t), top, boxes=6, w=4.4, h=1.6, d=2.6, up=T["truss"])
    for s in (-1, 1):
        for q in (-1, 1):
            speaker(CX + s * 23.0, CY + q * 9.0, top - 2.0, boxes=5, w=4.4, h=1.5, d=2.6, up=T["truss"], face_to=(s, 0.0))
    level(box_foot(14.0, 14.0, 3.0), box_foot(14.0, 14.0, 3.0), b, T["truss"], [None] * 8, cap_top=False, cap_bottom=False, other="trim")
    truss(box_foot(50.0, 30.0), T["truss"], 3.4, "cabinet")
    truss(box_foot(30.0, 30.0), T["truss"], 3.4, "cabinet")
    wires(12.0, T["truss"] + 3.4, T["up"])
    return None, T["low"][1]


# Its last, 2014 to 2017 (STYLE=piston), off a photo of January 2015 whose camera is
# solved, and the size its area gives (2,896 sq ft of screen, the makers' figure: 42
# by 24 ft over the sidelines, 27.5 by 16 over the ends): all four lean out, the
# score along the foot of each; under the long ones one more each tipped to the
# floor, the building's name under the short ones; between them at every corner
# blue-lit cylinders and pipes, as an engine's.
PISTON = {
    # (Half how wide, how far out and how high its foot and its head are, how much
    # of it the score has.)
    "long": (21.0, (10.4, 41.4), (14.1, 65.1), 4.6),
    "end": (13.75, (25.2, 46.6), (27.0, 62.5), 3.1),
    "belly": (8.0, (3.5, 34.7), (9.4, 41.0)),
    "gates": {"center": (78.3, 11.3), "sides": (0.0, 35.0, 68.5), "corners": (77.0, 57.5, 39.0, 20.6, 3.9), "D": 109.7, "z": (57.1, 58.4), "half": 2.6},
    "name": (7.5, 24.4, 41.4, 46.0),
    "cylinders": ((44.6, 47.0), (50.6, 53.0), (56.6, 59.0)),
    "up": 98.0,
}


def build_piston():
    V = PISTON
    at = lambda o, d, x, z: (CX + o[0] * d + o[1] * x, CY + o[1] * d - o[0] * x, z)  # noqa: E731

    def screen(o, w, lo, hi, reg, k0=0.0, k1=1.0, lip=0.15):
        # A picture on a leaning side, from k0 to k1 of the way up it.
        tall = math.dist(lo, hi)
        n = (hi[1] - lo[1], -(hi[0] - lo[0]))
        ln = math.hypot(*n)
        q = lambda k, x: at(o, lo[0] + (hi[0] - lo[0]) * k + 0.05 * n[0] / ln, x, lo[1] + (hi[1] - lo[1]) * k + 0.05 * n[1] / ln)  # noqa: B023, E731
        e = lip / tall
        a, b = k0 + (e if k0 == 0.0 else 0.0), k1 - (e if k1 == 1.0 else 0.0)
        region(reg, 2 * (w - lip), (b - a) * tall, "bar" if reg.startswith("bar") else "main", px=22 if reg.startswith("bar") else 14)
        SIDES.append((face([q(a, -w + lip), q(a, w - lip), q(b, w - lip), q(b, -w + lip)], "screen", (o[0] * n[0], o[1] * n[0], n[1]), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))

    ends = {}
    for o in WAYS:
        w, lo, hi, strip = V["long" if o[1] else "end"]
        thick = 2.6
        q = lambda d, x, z, o=o: at(o, d, x, z)  # noqa: E731
        face([q(lo[0], -w, lo[1]), q(lo[0], w, lo[1]), q(hi[0], w, hi[1]), q(hi[0], -w, hi[1])], "bezel", (*o, -0.15))
        k = strip / math.dist(lo, hi)
        screen(o, w, lo, hi, "barLong" if o[1] else "barEnd", 0.0, k)
        screen(o, w, lo, hi, "mainLong" if o[1] else "mainEnd", k, 1.0)
        # Its case behind.
        for s in (-1, 1):
            face([q(lo[0], s * w, lo[1]), q(hi[0], s * w, hi[1]), q(hi[0] - thick, s * w, hi[1]), q(lo[0] - thick, s * w, lo[1])], "housing", (o[1] * s, -o[0] * s, 0))
        for (d, z), up in ((lo, -1), (hi, 1)):
            face([q(d, -w, z), q(d, w, z), q(d - thick, w, z), q(d - thick, -w, z)], "deck", (0, 0, up))
        face([q(lo[0] - thick, -w, lo[1]), q(lo[0] - thick, w, lo[1]), q(hi[0] - thick, w, hi[1]), q(hi[0] - thick, -w, hi[1])], "deck", (-o[0], -o[1], 0.1))
        ends[o] = (w, lo, hi)
        if o[1]:
            bw, b0, b1 = V["belly"]
            face([q(b0[0], -bw - 0.3, b0[1]), q(b0[0], bw + 0.3, b0[1]), q(b1[0], bw + 0.3, b1[1]), q(b1[0], -bw - 0.3, b1[1])], "bezel", (o[0], o[1], -1.0))
            screen(o, bw, b0, b1, "inner")
            for s in (-1, 1):
                face([q(b0[0], s * (bw + 0.3), b0[1]), q(b1[0], s * (bw + 0.3), b1[1]), q(0.0, s * (bw + 0.3), b1[1]), q(0.0, s * (bw + 0.3), b0[1])], "housing", (s * o[1], 0, 0))
        else:
            nw, d, a, b = V["name"]
            region("pistonName", 2 * nw, b - a, "name", px=26)
            for e, way in ((d, 1), (d - 0.8, -1)):
                face([q(e, -nw - 0.3, a - 0.3), q(e, nw + 0.3, a - 0.3), q(e, nw + 0.3, b + 0.6), q(e, -nw - 0.3, b + 0.6)], "housing", (o[0] * way, 0, 0))
            for s in (-1, 1):
                face([q(e, s * (nw + 0.3), z) for e, z in ((d, a - 0.3), (d, b + 0.6), (d - 0.8, b + 0.6), (d - 0.8, a - 0.3))], "housing", (0, -o[0] * s, 0))
            face([q(d, -nw - 0.3, a - 0.3), q(d, nw + 0.3, a - 0.3), q(d - 0.8, nw + 0.3, a - 0.3), q(d - 0.8, -nw - 0.3, a - 0.3)], "housing", (0, 0, -1))
            SIDES.append((face([q(d + 0.05, s * nw, z) for z, s in ((a, -1), (a, 1), (b, 1), (b, -1))], "screen", (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "pistonName"))
    # The belly's flat foot; the frame inside it all.
    bw, b0, b1 = V["belly"]
    face([(CX + x * (bw + 0.3), CY + y * b0[0], b0[1]) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "deck", (0, 0, -1))
    face([(CX + x * 21.0, CY + y * 9.6, 41.2) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "housing", (0, 0, -1))
    level(box_foot(40.0, 14.0), box_foot(44.0, 18.0), 44.0, 62.0, [None] * 4, bottom="deck")
    # The corners: cylinders lying across from a long side's edge to a short one's,
    # a lit band round each end, light on what is behind them.
    region("pistonGlow", 8.0, 16.0, "name", px=10)
    region("pistonLamp", 4.0, 1.0, "name", px=10)
    for sx in (-1, 1):
        for sy in (-1, 1):
            p = lambda z: (CX + sx * 20.6, CY + sy * (10.4 + 3.7 * (z - 41.4) / 23.7 - 1.6))  # noqa: B023, E731
            q = lambda z: (CX + sx * (25.2 + 1.8 * (z - 46.6) / 15.9 - 1.6), CY + sy * 13.4)  # noqa: B023, E731
            wall = [(20.0, 8.6), (23.4, 12.4)]
            n = (sx * 0.745, sy * 0.667)
            pts = [(CX + sx * wall[i][0], CY + sy * wall[i][1], z) for i, z in ((0, 44.0), (1, 44.0), (1, 62.0), (0, 62.0))]
            SIDES.append((face(pts, "screen", (*n, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "pistonGlow"))
            for a, b in V["cylinders"]:
                z, r = (a + b) / 2, (b - a) / 2
                (x0, y0), (x1, y1) = p(z), q(z)
                rod((x0, y0, z), (x1, y1, z), r, "steel", 10)
                rod((x0, y0, z + r + 1.4), (x1, y1, z + r + 1.4), 0.35, "steel", 6)
                # (The lit bands: a ring of screen a hair out from it.)
                ax = Vector((x1 - x0, y1 - y0, 0.0)).normalized()
                u, v = Vector((-ax.y, ax.x, 0.0)), Vector((0, 0, 1))
                ln = math.hypot(x1 - x0, y1 - y0)
                for t in (0.28, 0.72):
                    c = Vector((x0, y0, z)) + ax * ln * t
                    for i in range(10):
                        a0, a1 = 2 * math.pi * i / 10, 2 * math.pi * (i + 1) / 10
                        o0, o1 = (u * math.cos(k) + v * math.sin(k) for k in (a0, a1))
                        h = ax * 0.35
                        quad = [c + o0 * (r + 0.06) - h, c + o0 * (r + 0.06) + h, c + o1 * (r + 0.06) + h, c + o1 * (r + 0.06) - h]
                        SIDES.append((face([tuple(g) for g in quad], "screen", tuple(o0 + o1), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "pistonLamp"))
    truss(box_foot(46.0, 24.0), 66.0, 3.0, "cabinet")
    wires(9.0, 65.1, V["up"])
    # A small screen over every way in to the upper level (the building's: see
    # arenas.py _PAL_UPSTAIRS).
    G = V["gates"]
    region("pistonGate", 2 * G["half"], G["z"][1] - G["z"][0], "name", px=20)
    (ax, ay), z = G["center"], G["z"]
    spots = [((x, 25.0 + G["D"]), (0.0, -1.0)) for x in G["sides"]]
    for deg in G["corners"]:
        c, w = math.cos(math.radians(deg)), math.sin(math.radians(deg))
        spots.append(((ax + (G["D"] + 25.0 - ay) * c, ay + (G["D"] + 25.0 - ay) * w), (-c, -w)))
    for (x, y), (nx, ny) in spots:
        for sx in (-1, 1) if x else (1,):
            for sy in (-1, 1):
                n = (sx * nx, sy * ny)
                p = lambda t, h: (CX + sx * x - n[1] * t, CY + sy * y + n[0] * t, h)  # noqa: B023, E731
                h = G["half"]
                SIDES.append((face([p(-h, z[0]), p(h, z[0]), p(h, z[1]), p(-h, z[1])], "screen", (*n, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "pistonGate"))
    return None, 34.7


# Neville Arena's own (STYLE=keg), of 2020, off three photos (their cameras solved
# from the court's lines, all three together with the board in them) and its
# makers' own words - nearly 15 ft tall, 72 ft around, the ring under it 3 ft by
# 65.5: one screen right round a square with round sides, no frame to it, a
# picture to each side and the two teams along its top; under that a lower ring,
# the score on it all four ways; a dark foot with the school's mark. Where it
# hangs in a game (before one it is five feet higher).
KEG = {
    # How far out its sides' middles are, how square it is.
    "main": (10.3, 4.36),
    "low": (9.35, 4.36),
    # Its foot, the ring's top, the big screen's foot, the teams' strip's, its top.
    "z": (24.8, 27.8, 28.2, 40.4, 43.4),
    "sides": 8,
    "mark": 7.2,
    "up": 62.0,
}


def keg_foot(d, e, n):
    """A square with round sides, d out at their middles, n pieces to each: from
    the far right corner's middle on round (each side's from its right end on, as
    read from in front)."""
    out = []
    for i in range(4 * n):
        # (Even in length along it, near enough: even in the way out.)
        a = math.pi / 4 + i * math.pi / (2 * n)
        c, s = math.cos(a), math.sin(a)
        r = d / (abs(c) ** e + abs(s) ** e) ** (1 / e)
        out.append((CX + r * c, CY + r * s))
    return out


def build_keg():
    V = KEG
    n = V["sides"]
    z0, z1, z2, z3, z4 = V["z"]
    big, low = keg_foot(*V["main"], n), keg_foot(*V["low"], n)
    out = lambda foot, i: (*outward(foot[(i + 1) % len(foot)], foot[i]), 0)  # noqa: E731

    def strip(foot, side, i0, i1, a, b, reg, kind):
        """Pieces i0 to i1 of a side, a picture over them, from a up to b."""
        at = [foot[(side * n + i) % len(foot)] for i in range(i0, i1 + 1)]
        run = [0.0]
        for p, q in zip(at, at[1:]):
            run.append(run[-1] + math.dist(p, q))
        region(reg, run[-1], b - a, kind)
        for j, (p, q) in enumerate(zip(at, at[1:])):
            k = side * n + i0 + j
            # (The way it goes is to the left, as read from in front.)
            u, v = 1 - run[j] / run[-1], 1 - run[j + 1] / run[-1]
            SIDES.append((face([(*p, a), (*q, a), (*q, b), (*p, b)], "screen", out(foot, k), uvs=[(u, 1.0), (v, 1.0), (v, 0.0), (u, 0.0)]), reg))

    for side in range(4):
        strip(big, side, 0, n, z2 + 0.1, z3, "mainLong", "main")
        strip(big, side, 0, n // 2, z3, z4 - 0.1, "teamAway", "main")
        strip(big, side, n // 2, n, z3, z4 - 0.1, "teamHome", "main")
        strip(low, side, 0, n, z0 + 0.1, z1, "barLong", "bar")
    m = 4 * n
    for i in range(m):
        j = (i + 1) % m
        for foot, a, b in ((big, z2, z2 + 0.1), (big, z4 - 0.1, z4), (low, z0, z0 + 0.1)):
            face([(*foot[i], a), (*foot[j], a), (*foot[j], b), (*foot[i], b)], "bezel", out(foot, i))
        # In under the big one to the ring.
        face([(*big[i], z2), (*big[j], z2), (*low[j], z1), (*low[i], z1)], "housing", (0, 0, -1))
    face([(*p, z4) for p in big], "deck", (0, 0, 1))
    # Its foot, dark, the mark on it (read from the near side).
    foot = [(*p, z0) for p in low]
    face(foot, "housing", (0, 0, -1))
    k = V["mark"]
    region("crest", 2 * k, 2 * k, "belly")
    SIDES.append((face([(CX - k, CY + k, z0 - 0.04), (CX + k, CY + k, z0 - 0.04), (CX + k, CY - k, z0 - 0.04), (CX - k, CY - k, z0 - 0.04)], "paint", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "crest"))
    # Its frame on top, the hoists, the cables up to the platform over it.
    truss(box_foot(13.0, 13.0, 2.0), z4 + 0.2, 1.8, "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 5.0, CY + sy * 5.0
            box((x - 0.6, y - 0.6, z4), (x + 0.6, y + 0.6, z4 + 2.6), "cabinet")
            rod((x, y, z4 + 2.6), (x, y, V["up"]), 0.08, "cable", 4)
    return low, z0


# Hilton Coliseum's own (STYLE=sleeve), of 2024: one screen right round a square
# with round corners, its makers' figures - 15.5 ft tall, 113 ft around, two
# smaller ones with it. Those hang inside it, facing in across the court; black
# steel under and over it all, open; its name in red lights standing on it, the
# building's along the sides, its byword at the ends. Where it hangs: off two
# photos whose cameras are solved from the court's lines, 2026-12-26.
SLEEVE = {
    # (Half as long, half as deep, the corners' radius, its foot and top.)
    "ring": (14.6, 15.4, 4.2, 32.8, 48.3),
    # (The two inside: how far off the middle, half as wide, foot, top.)
    "in": (8.0, 5.2, 32.2, 38.1),
    # (Half as wide along the sides, at the ends, as tall, its foot.)
    "name": (13.2, 11.2, 2.3, 48.8),
    # (The speakers: how far off the middle each way, their top; the ceiling.)
    "arrays": (16.0, 13.0, 72.0),
    "hang": 79.5,
}


def sleeve_foot(back=0.0, K=4):
    """Its outline, `back` in: each side from the middle of the corner on its
    left to the middle of the one on its right, K pieces to a corner."""
    a, b, r = SLEEVE["ring"][:3]
    a, b, r = a - back, b - back, max(0.6, r - back)
    out = []
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        d, h = (b, a) if oy else (a, b)
        for i in range(K // 2 + 1):
            t = math.radians(45 - 90 * i / K)
            u, o = -h + r - r * math.sin(t), d - r + r * math.cos(t)
            out.append((CX + ox * o + oy * u, CY + oy * o - ox * u))
        for i in range(K // 2):
            t = math.radians(90 * i / K)
            u, o = h - r + r * math.sin(t), d - r + r * math.cos(t)
            out.append((CX + ox * o + oy * u, CY + oy * o - ox * u))
    return out


def build_sleeve():
    a, b, _, z0, z1 = SLEEVE["ring"]
    up = SLEEVE["hang"]
    ring, deep = sleeve_foot(), sleeve_foot(1.6)
    n = len(ring)
    m = n // 4
    skins = ["mainEnd" if i // m % 2 else "mainLong" for i in range(n)]
    screens_of(ring, skins, z1 - z0 - 0.1, "main")
    level(ring, ring, z0, z1, skins, lip=0.05, cap_top=False, cap_bottom=False, seams=False)
    # Its two edges, its back: black, right round.
    for i in range(n):
        j = (i + 1) % n
        o = outward(ring[i], ring[j])
        q = lambda f, y, g, z: [(*f[i], y), (*f[j], y), (*g[j], z), (*g[i], z)]
        face(q(ring, z0, deep, z0), "housing", (0, 0, -1))
        face(q(ring, z1, deep, z1), "deck", (0, 0, 1))
        face(q(deep, z0, deep, z1), "housing", (-o[0], -o[1], 0))
    # Its frame, open: beams across it at its foot and at its top.
    w, d = a - 1.6, b - 1.6
    for z in (z0 + 0.7, z1 - 1.5):
        for x in (-7.5, 7.5):
            box((CX + x - 0.3, CY - d, z), (CX + x + 0.3, CY + d, z + 0.8), "housing")
        for y in (-11.6, 0.0, 11.6):
            box((CX - w, CY + y - 0.3, z), (CX + w, CY + y + 0.3, z + 0.8), "housing")
    # The two inside it.
    d, h, za, zb = SLEEVE["in"]
    for s in (-1, 1):
        at = lambda z: [(CX - s * h * t, CY + s * d, z) for t in (1, -1)][::-1]
        panel(at(za), at(zb), "barLong", (0, -s), lip=0.15, thick=0.6)
        for t in (-0.7, 0.7):
            rod((CX + h * t, CY + s * (d + 0.4), zb), (CX + h * t, CY + s * (d + 0.4), z1 - 1.4), 0.12, "steel", 4)
    # The name on top.
    wl, we, nh, zn = SLEEVE["name"]
    for o, reg, hw, f in (((0, 1), "name", wl, b), ((0, -1), "name", wl, b), ((1, 0), "nameEnd", we, a), ((-1, 0), "nameEnd", we, a)):
        region(reg, 2 * hw, nh, "name")
        f -= 0.3
        L = lambda z: [(CX + o[0] * f + o[1] * u, CY + o[1] * f - o[0] * u, z) for u in (-hw, hw)]
        letters(L(zn), L(zn + nh), reg, o)
        for z in (zn - 0.12, zn + nh * 0.55):
            p, q = L(z)
            p, q = ((v[0] - o[0] * 0.15, v[1] - o[1] * 0.15, v[2]) for v in (p, q))
            rod(p, q, 0.07, "housing", 4)
        for t in (-0.9, -0.3, 0.3, 0.9):
            x, y = CX + o[0] * (f - 0.15) + o[1] * hw * t, CY + o[1] * (f - 0.15) - o[0] * hw * t
            rod((x, y, z1), (x, y, zn + nh * 0.8), 0.07, "housing", 4)
    # What it hangs from.
    truss(box_foot(20.0, 20.0), z1 + 0.2, 2.2, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 8.4, CY + sy * 8.4
            box((x - 0.7, y - 0.6, z1 + 2.4), (x + 0.7, y + 0.6, z1 + 4.0), "cabinet")
            rod((x, y, z1 + 4.0), (x, y, up), 0.09, "cable", 4)
            x, y, t = SLEEVE["arrays"]
            speaker(CX + sx * x, CY + sy * y, t, boxes=10, w=3.6, h=1.4, d=2.2, up=up, curl=(0.0, 1.6))
            speaker(CX + sx * (x - 6.0), CY + sy * (y - 5.0), t - 2.0, boxes=3, w=3.8, h=3.0, d=2.6, up=up, curl=(0.0, 0.0))
    return None, z0


# Arco Arena's (STYLE=arcoTwo, arcoLcd, arcoLed), hung new in 1988: off a photo of
# 2011 from the floor across from it, its camera solved, and three of 1992 from the
# stands (tools: arenas/arco/measure). A box with its corners cut off, a face of
# digits on each side with two signs under it; on that four faces leaning out, a
# tall sign across each corner between them, the building's name along the top. In
# the leaning faces a screen of LCD tiles right across; from about 2001 a lit
# screen, narrower, with signs round it and the team's crest on the corners.
#   With it, what hangs or stands elsewhere in the hall and shows the game: a board
# of the two teams' sums at each corner between two signs, and along the upper
# level's front the runs of lit signs, a board of lamps between each two and the
# score in the middle.
ARCO = {
    "low": (11.1, 9.2, 29.9, 44.3),  # (how far out, half how wide, from and to how high)
    "face": (33.5, 44.2),
    "foot": (30.0, 33.35),
    "high": (44.6, 11.5, 9.1, 58.0, 12.9, 8.9),  # (z, out, half; z, out, half)
    "lcd": (6.8, 46.1, 55.7),
    "led": (5.3, 46.75, 54.8),
    "name": (9.0, 58.2, 60.5),
    "up": 77.6,
    "corners": (74.0, 76.0, 63.8, 72.6),
    # (The front's runs of signs: how far out each is, how high.)
    "sign": (31.4, 34.2),
    "side": 124.8,
    "end": 124.1,
    "bend": (96.3, 97.0),
}


def build_arco():
    V = ARCO
    led = STYLE == "arcoLed"
    q = 2**-0.5
    quad = [(0, 1), (1, 1), (1, 0), (0, 0)]
    # A point d out along `o` from the middle, x to the right of it as it is
    # looked at from out there.
    at = lambda o, d, x, z: (CX + o[0] * d + o[1] * x, CY + o[1] * d - o[0] * x, z)  # noqa: E731
    CORNERS = [(sx * q, sy * q) for sx, sy in ((1, 1), (1, -1), (-1, -1), (-1, 1))]

    def pic(reg, pts, out, uvs=quad, mat="screen"):
        SIDES.append((face(pts, mat, out, uvs=uvs), reg))

    def on(o, reg, d0, z0, d1, z1, a, b, a1=None, b1=None, proud=0.06, uvs=quad, mat="screen"):
        # A picture on a face through (d0, z0) and (d1, z1), from a to b across.
        a1, b1 = a if a1 is None else a1, b if b1 is None else b1
        lean = -(d1 - d0) / max(z1 - z0, 1e-6)
        pic(reg, [at(o, d0 + proud, a, z0), at(o, d0 + proud, b, z0), at(o, d1 + proud, b1, z1), at(o, d1 + proud, a1, z1)], (*o, lean), uvs, mat)

    def eight(d, w):
        return [(CX + x, CY + y) for x, y in ((-w, d), (w, d), (d, w), (d, -w), (w, -d), (-w, -d), (-d, -w), (-d, w))]

    case = "housing" if led else "violet"
    d, w, z0, z1 = V["low"]
    level(eight(d, w), eight(d, w), z0, z1, [None] * 8, cap_bottom=False, other=case)
    # Its foot from below: a sloping rim, the dark inside, the lamps in it.
    rim, hole = eight(d, w), eight(d - 2.6, w - 1.9)
    for i in range(8):
        a, b, c, e = rim[i], rim[(i + 1) % 8], hole[(i + 1) % 8], hole[i]
        face([(*a, z0), (*b, z0), (*c, z0 + 0.9), (*e, z0 + 0.9)], case, (0, 0, -1))
        ox, oy = outward(e, c)
        face([(*e, z0 + 0.9), (*c, z0 + 0.9), (*c, z0 + 3.2), (*e, z0 + 3.2)], "bezel", (-ox, -oy, 0))
    face([(*p, z0 + 3.2) for p in hole], "bezel", (0, 0, -1))
    region("arcoLamp", 1.0, 1.0, "name", px=16)
    for i in range(10):
        x, y = CX + (i % 5 - 2) * 3.0, CY + (-2.6 if i < 5 else 2.6)
        ring = [(math.cos(math.pi * k / 4), math.sin(math.pi * k / 4)) for k in range(8)]
        pic("arcoLamp", [(x + 0.55 * a, y + 0.55 * b, z0 + 1.7) for a, b in ring], (0, 0, -1), [(0.5 + 0.45 * a, 0.5 + 0.45 * b) for a, b in ring])
        rod((x, y, z0 + 1.72), (x, y, z0 + 3.2), 0.4, "trim", 6)

    f0, f1 = V["face"]
    g0, g1 = V["foot"]
    h0, d0, w0, h1, d1, w1 = V["high"]
    region("arcoTwoFace" if STYLE == "arcoTwo" else "arcoLedFace" if led else "arcoFace", 2 * w, f1 - f0, "main", px=36)
    score = next(k for k in REGIONS if k.endswith("Face"))
    region("arcoFootA", 8.8, g1 - g0, "name", px=27)
    region("arcoFootB", 8.8, g1 - g0, "name", px=27)
    nw, n0, n1 = V["name"]
    region("arcoName", 2 * nw, n1 - n0, "name", px=27)
    level(eight(d0, w0), eight(d1, w1), h0, h1, [None] * 8, top="deck", bottom="deck")
    level(eight(d - 0.5, w - 0.4), eight(d - 0.5, w - 0.4), z1 - 0.1, h0 + 0.1, [None] * 8, cap_top=False, cap_bottom=False, other="bezel")
    lean = lambda z: d0 + (d1 - d0) * (z - h0) / (h1 - h0)  # noqa: E731
    half = lambda z: w0 + (w1 - w0) * (z - h0) / (h1 - h0)  # noqa: E731
    s, s0, s1 = V["led" if led else "lcd"]
    if led:
        region("mainLong", 2 * s, s1 - s0, "main", px=24)
        region("arcoPanel", 2 * w0, h1 - h0, "main", px=17)
        region("arcoCorner", 2.5, 10.6, "name", px=22)
    else:
        region("arcoLcd", 2 * s, s1 - s0, "main", px=20)
        region("arcoCase", 2 * w0, h1 - h0, "main", px=24)
    region("arcoPost", 4.0, 12.6, "name", px=22)
    region("arcoCrest", 4.0, 4.0, "name", px=30)
    for o in WAYS:
        on(o, score, d, f0, d, f1, -w, w)
        on(o, "arcoFootA", d, g0, d, g1, -w + 0.1, -0.3)
        on(o, "arcoFootB", d, g0, d, g1, 0.0, 8.8)
        a, b = h0 + 0.15, h1 - 0.15
        on(o, "arcoPanel" if led else "arcoCase", lean(a), a, lean(b), b, -half(a), half(a), -half(b), half(b))
        on(o, "mainLong" if led else "arcoLcd", lean(s0), s0, lean(s1), s1, -s, s, proud=0.12)
        # The name, on a box of its own along the top.
        on(o, "arcoName", d1, n0, d1, n1, -nw, nw, proud=0.16)
        for e, out in ((d1 + 0.1, o), (d1 - 0.9, (-o[0], -o[1]))):
            face([at(o, e, -nw - 0.1, h1), at(o, e, nw + 0.1, h1), at(o, e, nw + 0.1, n1 + 0.1), at(o, e, -nw - 0.1, n1 + 0.1)], "housing", (*out, 0))
        face([at(o, d1 + 0.1, -nw - 0.1, n1 + 0.1), at(o, d1 + 0.1, nw + 0.1, n1 + 0.1), at(o, d1 - 0.9, nw + 0.1, n1 + 0.1), at(o, d1 - 0.9, -nw - 0.1, n1 + 0.1)], "housing", (0, 0, 1))
        for k in (-1, 1):
            face([at(o, d1 + 0.1, k * (nw + 0.1), h1), at(o, d1 + 0.1, k * (nw + 0.1), n1 + 0.1), at(o, d1 - 0.9, k * (nw + 0.1), n1 + 0.1), at(o, d1 - 0.9, k * (nw + 0.1), h1)], "housing", (o[1] * k, -o[0] * k, 0))
    for o in CORNERS:
        # (Across a corner: the middle of its flat, half as wide as that.)
        mid = lambda e, f: ((e + f) * q, (e - f) * q)  # noqa: E731
        (c0, k0), (c1, k1) = mid(d0, w0), mid(d1, w1)
        a, b = 0.03, 0.95
        ct = lambda t: c0 + (c1 - c0) * t  # noqa: E731, B023
        kt = lambda t: k0 + (k1 - k0) * t - 0.12  # noqa: E731, B023
        zt = lambda t: h0 + (h1 - h0) * t  # noqa: E731
        u0 = kt(a) / kt(b) / 2
        on(o, "arcoPost", ct(a), zt(a), ct(b), zt(b), -kt(a), kt(a), -kt(b), kt(b), uvs=[(0.5 - u0, 1), (0.5 + u0, 1), (1, 0), (0, 0)])
        c, k = mid(d, w)
        if led:
            on(o, "arcoCorner", c, f0, c, f1, -k + 0.08, k - 0.08)
            on(o, "arcoCrest", c, g0 + 0.3, c, g0 + 3.0, -1.25, 1.25, uvs=[(0.04, 0.96), (0.96, 0.96), (0.96, 0.04), (0.04, 0.04)])
            # Its crest again, standing on the corner's head.
            pts = [at(o, c1 + e, x, z) for e in (0.0, -0.3) for x, z in ((-2.0, 57.4), (2.0, 57.4), (2.0, 61.2), (-2.0, 61.2))]
            for i, j in ((0, 1), (1, 2), (2, 3), (3, 0)):
                m = [(-2.0, 57.4), (2.0, 57.4), (2.0, 61.2), (-2.0, 61.2)]
                sx, sz = (m[i][0] + m[j][0]) / 2, (m[i][1] + m[j][1]) / 2 - 59.3
                face([pts[i], pts[j], pts[j + 4], pts[i + 4]], "housing", (o[1] * sx, -o[0] * sx, sz))
            face(pts[4:], "housing", (-o[0], -o[1], 0))
            on(o, "arcoCrest", c1, 57.4, c1, 61.2, -2.0, 2.0, proud=0.01)
        else:
            on(o, "arcoCrest", c, 35.0, c, 37.4, -1.2, 1.2)
        x, y = o[0] * 7.0 / q, o[1] * 7.0 / q
        rod((CX + x, CY + y, h1), (CX + x * 0.8, CY + y * 0.8, V["up"]), 0.12, "steel", 5)

    # ---- the sums at the corners ----
    cx, cy, c0, c1 = V["corners"]
    pre = "arco" if led else "arcoLcd"
    region(f"{pre}SumsA", 11.8, 8.8, "main", px=21)
    region(f"{pre}SumsB", 11.8, 8.8, "main", px=21)
    region(f"{pre}SignA", 5.8, 6.8, "name", px=24)
    region(f"{pre}SignB", 5.8, 6.8, "name", px=24)
    for i, o in enumerate(CORNERS):
        o = (-o[0], -o[1])
        put = lambda e, x, z: (CX + (cx if o[0] < 0 else -cx) + o[0] * e + o[1] * x, CY + (cy if o[1] < 0 else -cy) + o[1] * e - o[0] * x, z)  # noqa: E731, B023
        for reg, a, b, z0, z1 in ((f"{pre}SumsA" if i % 2 else f"{pre}SumsB", -5.9, 5.9, c0, c1), (f"{pre}SignA", -11.8, -6.0, c0 + 1.7, c1 - 0.3), (f"{pre}SignB", 6.0, 11.8, c0 + 1.7, c1 - 0.3)):
            p = [(a, z0), (b, z0), (b, z1), (a, z1)]
            pic(reg, [put(0.45, x + (0.12 if x == a else -0.12), z + (0.12 if z == z0 else -0.12)) for x, z in p], (*o, 0))
            face([put(0.4, x, z) for x, z in p], "housing", (*o, 0))
            face([put(-0.6, x, z) for x, z in p], "back", (-o[0], -o[1], 0))
            for (x0, y0), (x1, y1) in zip(p, p[1:] + p[:1]):
                sx, sz = (x0 + x1 - a - b) / 2, (y0 + y1 - z0 - z1) / 2
                face([put(0.4, x0, y0), put(0.4, x1, y1), put(-0.6, x1, y1), put(-0.6, x0, y0)], "housing", (o[1] * sx, -o[0] * sx, sz))
        for x in (-10.0, -4.0, 4.0, 10.0):
            rod(put(-0.1, x, c1 - 0.3), put(-0.1, x, 77.6), 0.08, "steel", 4)

    # Two loudspeakers on a post over the front of the upper level, by either end of
    # each corner, for the seats up there. (Off two photos: right to a dozen feet.)
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x, y in ((58.0, 97.0), (99.0, 66.0)):
                m = math.hypot(x, y)
                ox, oy = sx * x / m, sy * y / m
                px, py = CX + sx * x, CY + sy * y
                rod((px, py, 66.6), (px, py, 86.0), 0.2, "cable", 5)
                t = 0.55
                f, u = (ox * math.cos(t), oy * math.cos(t), -math.sin(t)), (ox * math.sin(t), oy * math.sin(t), math.cos(t))
                for k, tip in ((-1.7, False), (1.7, True)):
                    a, b = (f, u) if tip else ((ox, oy, 0.0), (0.0, 0.0, 1.0))
                    oriented_box((px - oy * k, py + ox * k, 64.4), a, (-oy, ox, 0.0), b, 1.1, 1.5, 1.2 if tip else 2.1, ("cabinet", "grille"))

    # ---- the lit signs along the upper level ----
    # Sixteen of them in one picture, four across: a side's six, an end's four, the
    # two pairs of corners' three each.
    region("arcoSigns", 4 * 14.0, 4 * 2.8, "main", px=17)
    region("arcoCheer", 16.5, 2.8, "bar", px=18)
    region("arcoTicker", 9.3, 2.8, "bar", px=22)
    region("arcoTally", 13.5, 2.8, "bar", px=26)
    p0, p1 = V["sign"]

    def run(o, base, long, things):
        spot = lambda e, x, z: (CX + base[0] + o[0] * e + o[1] * x, CY + base[1] + o[1] * e - o[0] * x, z)  # noqa: E731
        face([spot(0.05, x, z) for x, z in ((-long, 30.95), (long, 30.95), (long, 34.45), (-long, 34.45))], "bezel", (*o, 0))
        for x, wide, reg, cell in things:
            uv = quad
            if reg == "arcoSigns":
                u, v, m = (cell % 4) / 4, (cell // 4) / 4, (1 - wide / 14.0) / 8
                uv = [(u + m, v + 0.25), (u + 0.25 - m, v + 0.25), (u + 0.25 - m, v), (u + m, v)]
            elif cell is not None:
                uv = [(cell[0], cell[3]), (cell[1], cell[3]), (cell[1], cell[2]), (cell[0], cell[2])]
            pic(reg, [spot(0.12, a, z) for a, z in ((x - wide / 2, p0), (x + wide / 2, p0), (x + wide / 2, p1), (x - wide / 2, p1))], (*o, 0), uv)

    small = [(-51.4, 2.8, "arcoCrest", None)]
    side = [(x, 11.6, "arcoSigns", i) for i, x in enumerate((-60.4, -42.7, -13.4, 13.3, 42.8, 60.4))]
    # (By the last but one the clock again, off the score's own picture.)
    side += [(-28.2, 16.5, "arcoCheer", None), (28.2, 16.5, "arcoCheer", None), (0.0, 13.5, "arcoTally", None), (51.6, 4.6, "arcoTally", (0.33, 0.67, 0.0, 0.46)), *small]
    for k in (-1, 1):
        run((0, k), (0.0, -k * V["side"]), 66.9, side)
    for k in (-1, 1):
        order = (6, 7, 8, 9) if k < 0 else (6, 8, 7, 9)
        end = [(x, 14.0, "arcoSigns", i) for i, x in zip(order, (-39.2, -14.6, 14.4, 39.0))]
        run((k, 0), (-k * V["end"], 0.0), 46.7, [*end, (-26.8, 9.3, "arcoTicker", None), (26.6, 9.3, "arcoTicker", None), (0.0, 13.5, "arcoTally", None)])
    bx, by = V["bend"]
    for i, o in enumerate(CORNERS):
        first = 13 if i % 2 == 0 else 10
        run((-o[0], -o[1]), (o[0] / q * bx, o[1] / q * by), 32.8, [*((x, 14.0, "arcoSigns", first + j) for j, x in enumerate((-24.8, -0.2, 24.2))), (-12.6, 9.3, "arcoTicker", None), (12.0, 9.3, "arcoTicker", None)])
    return None, z0


# KeyArena's (STYLE=keyEight), 1995 to 2008: eight sides, four wide ones with a
# screen each and four narrower ones with the score between them, all leaning out
# from the foot; a row of lit signs round it under them, a red band with the
# building's sponsor on every side over them, another row of lit signs on that. Off
# two photos of 2004 and 2007 and one of the empty hall, their cameras solved
# (tools: arenas/keyarena/measure).
KEY_EIGHT = {
    # (How far out the wide sides are, half how wide, how high.)
    "foot": (14.5, 7.1, 33.3),
    "low": (14.5, 7.1, 36.5),
    "high": (16.6, 8.0, 49.2),
    "band": (16.5, 8.0, 51.4),
    "top": (16.3, 8.0, 54.7),
    # (What the two kinds of side show between low and high: half how wide at
    # its foot and its head, from and to how high.)
    "screen": (6.2, 6.9, 37.1, 48.0),
    "digits": (5.1, 5.75, 36.9, 49.0),
    "up": 90.0,
}
CORNER_WAYS = [(sx * 2**-0.5, sy * 2**-0.5) for sx, sy in ((1, 1), (1, -1), (-1, -1), (-1, 1))]
WHOLE = [(0, 1), (1, 1), (1, 0), (0, 0)]


def out_at(o, d, x, z):
    """A point d out along `o` from the board's middle, x to the right of it as
    it is looked at from out there, z up."""
    return (CX + o[0] * d + o[1] * x, CY + o[1] * d - o[0] * x, z)


def picture(reg, o, foot, head, proud=0.06, uvs=WHOLE, mat="screen"):
    """A picture on the side `o`: (how far out, half how wide, how high) at its
    foot and at its head."""
    (d0, w0, z0), (d1, w1, z1) = foot, head
    pts = [out_at(o, d0 + proud, -w0, z0), out_at(o, d0 + proud, w0, z0), out_at(o, d1 + proud, w1, z1), out_at(o, d1 + proud, -w1, z1)]
    SIDES.append((face(pts, mat, (*o, -(d1 - d0) / max(z1 - z0, 1e-6)), uvs=uvs), reg))


def flared(a, b):
    """The corners cut off a picture as wide as its head by a narrower foot."""
    u = a / b / 2
    return [(0.5 - u, 1), (0.5 + u, 1), (1, 0), (0, 0)]


def build_key_eight():
    V = KEY_EIGHT
    q = 2**-0.5

    def eight(l):
        d, w, _ = l
        return [(CX + x, CY + y) for x, y in ((-w, d), (w, d), (d, w), (d, -w), (w, -d), (-w, -d), (-d, -w), (-d, w))]

    # A side across a corner: how far out its middle is, half how wide.
    slim = lambda l: ((l[0] + l[1]) * q, (l[0] - l[1]) * q, l[2])  # noqa: E731
    rows = [V[k] for k in ("foot", "low", "high", "band", "top")]
    for i, (a, b) in enumerate(zip(rows, rows[1:])):
        level(eight(a), eight(b), a[2], b[2], [None] * 8, cap_top=i == 3, cap_bottom=False, top="deck", seams=False)
    # Its underside, open: a lip, the dark in it, its frame.
    d, w, z = V["foot"]
    rim, hole = eight((d, w, z)), eight((d - 1.2, w - 0.6, z))
    for i in range(8):
        j = (i + 1) % 8
        face([(*rim[i], z), (*rim[j], z), (*hole[j], z), (*hole[i], z)], "trim", (0, 0, -1))
        rod((*hole[i], z + 0.5), (CX, CY, z + 0.5), 0.22, "steel", 4)
        ox, oy = outward(hole[i], hole[j])
        face([(*hole[i], z), (*hole[j], z), (*hole[j], z + 2.4), (*hole[i], z + 2.4)], "bezel", (-ox, -oy, 0))
    face([(*p, z + 2.4) for p in hole], "bezel", (0, 0, -1))

    lean = lambda z, l0=V["low"], l1=V["high"]: l0[0] + (l1[0] - l0[0]) * (z - l0[2]) / (l1[2] - l0[2])  # noqa: E731
    lean_slim = lambda z: lean(z, slim(V["low"]), slim(V["high"]))  # noqa: E731
    a, b, z0, z1 = V["screen"]
    region("mainLong", 2 * b, z1 - z0, "main", px=22)
    c, e, y0, y1 = V["digits"]
    region("keyDigits", 2 * e, y1 - y0, "main", px=38)
    bw, bh = V["band"][1], V["band"][2] - V["high"][2]
    region("keyBand", 2 * bw, bh, "name", px=26)
    region("keyBandSlim", 2 * slim(V["band"])[1], bh, "name", px=26)
    for reg, w, tall in (("keyTopA", 2 * 7.7, 2.9), ("keyTopB", 2 * 7.7, 2.9), ("keyTopSlim", 2 * 5.5, 2.9), ("keyFootA", 2 * 6.8, 2.75), ("keyFootB", 2 * 6.8, 2.75), ("keyFootSlim", 2 * 4.95, 2.75)):
        region(reg, w, tall, "name", px=26)
    f0, t0 = V["foot"], V["band"]
    for i, o in enumerate(WAYS):
        picture("mainLong", o, (lean(z0), a, z0), (lean(z1), b, z1), uvs=flared(a, b))
        picture("keyBand", o, V["high"], V["band"])
        picture("keyTopA" if i % 2 else "keyTopB", o, (t0[0], 7.7, t0[2] + 0.2), (V["top"][0], 7.7, t0[2] + 3.1))
        picture("keyFootA" if i % 2 else "keyFootB", o, (f0[0], 6.8, f0[2] + 0.2), (f0[0], 6.8, f0[2] + 2.95))
    for o in CORNER_WAYS:
        picture("keyDigits", o, (lean_slim(y0), c, y0), (lean_slim(y1), e, y1), uvs=flared(c, e))
        picture("keyBandSlim", o, slim(V["high"]), slim(V["band"]))
        picture("keyTopSlim", o, (slim(t0)[0], 5.5, t0[2] + 0.2), (slim(V["top"])[0], 5.5, t0[2] + 3.1))
        picture("keyFootSlim", o, (slim(f0)[0], 4.95, f0[2] + 0.2), (slim(f0)[0], 4.95, f0[2] + 2.95))
    wires(8.0, V["top"][2], V["up"], 0.09)
    return None, f0[2]


# The Seattle Center Coliseum's two. The one it had when the SuperSonics came
# (STYLE=coliseumBox), off a photo of 1965 of the empty hall: a small dark box, a
# white strip of letters round its head, white plates over its digits. And the
# one it had from about 1985 (STYLE=coliseumLamps), off a picture of a playoff game
# in 1992: four faces with a white rim, a picture of colored lamps in the middle
# of each and the men's numbers down both sides, a blue lit sign over them and
# one under.
COLISEUM_BOX = {
    # (Half how long and how wide, foot and head: how high.)
    "foot": (4.9, 6.3, 24.7),
    "head": (5.25, 6.75, 33.0),
    "up": 100.0,
}
COLISEUM_LAMPS = {
    "sign": (11.4, 30.6, 33.6),
    "foot": (11.9, 33.7),
    "head": (12.6, 45.5),
    "over": (12.2, 45.6, 49.4),
    "up": 100.0,
}


def build_coliseum_box():
    V = COLISEUM_BOX
    (a0, b0, z0), (a1, b1, z1) = V["foot"], V["head"]
    # (Its long sides look along the court.)
    region("coliseumFaceLong", 2 * b1, z1 - z0, "main", px=34)
    region("coliseumFace", 2 * a1, z1 - z0, "main", px=34)
    for o in WAYS:
        (d0, w0), (d1, w1) = ((a0, b0), (a1, b1)) if o[0] else ((b0, a0), (b1, a1))
        picture("coliseumFaceLong" if o[0] else "coliseumFace", o, (d0, w0, z0), (d1, w1, z1), proud=0.0, uvs=flared(w0, w1))
    for a, b, z, up in ((a0, b0, z0, -1), (a1, b1, z1, 1)):
        face([(CX + x * a, CY + y * b, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "deck", (0, 0, up))
    # Its frame on top, the four lines it hangs by.
    truss(box_foot(2 * a1, 2 * b1), z1 + 0.3, 1.6)
    wires(3.4, z1, V["up"])
    return box_foot(2 * a0, 2 * b0), z0


def build_coliseum_lamps():
    V = COLISEUM_LAMPS
    (d0, z0), (d1, z1) = V["foot"], V["head"]
    region("coliseumLamps", 2 * d1, z1 - z0, "main", px=40)
    s, s0, s1 = V["sign"]
    region("coliseumUnder", 2 * s, s1 - s0, "name", px=24)
    t, t0, t1 = V["over"]
    region("coliseumOver", 2 * t, t1 - t0, "name", px=24)
    for o in WAYS:
        picture("coliseumLamps", o, (d0, d0, z0), (d1, d1, z1), proud=0.0, uvs=flared(d0, d1))
        picture("coliseumUnder", o, (s, s, s0), (s, s, s1), proud=0.0)
        picture("coliseumOver", o, (t, t, t0), (t, t, t1), proud=0.0)
    for d, z, up in ((s, s0, -1), (d0, z0 - 0.02, -1), (s, s1, 1), (t, t1, 1), (d1, z1 + 0.02, 1), (t, t0, -1)):
        face([(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "deck", (0, 0, up))
    truss(box_foot(2 * t, 2 * t), t1 + 0.3, 2.0)
    wires(8.0, t1, V["up"], 0.09)
    return box_foot(2 * s, 2 * s), s0


# Memorial Coliseum's two, in Portland. The one of the 1960s (STYLE=memorialBox), off a
# photo of a hockey game in 1967 and one of the empty hall in 1965, their cameras
# solved (tools: arenas/memorial-coliseum/measure): four grey sides leaning in to the
# foot under a white lit strip, lamps under it that light the floor. And the one of
# 1992 to 1995 (STYLE=memorialCube), off stills of games and a photo of 2024 of the
# one hung on its frame since: a video screen on each side between its corner posts,
# what the bank calls it over that, a sign under it. With it the board of the men's
# numbers up at an end, a lit square sign either side of it, a lit strip under.
MEMORIAL_BOX = {
    # (Half how wide, how high.)
    "foot": (4.3, 27.1),
    "head": (5.35, 31.35),
    "strip": (5.5, 32.75),
    "up": 56.8,
}
MEMORIAL_CUBE = {
    "case": (8.25, 33.5, 49.7),
    "sign": (6.9, 33.95, 36.0),
    "frame": (7.75, 36.25, 47.0),
    "screen": (5.5, 36.95, 45.15),
    "words": (5.5, 45.3, 46.8),
    "up": 64.0,
    # (The one at the end: how far out from the middle, how far over, from and to
    # how high; half how wide all of it and its middle; its strip.)
    "end": (-161.0, -36.5, 46.6, 50.8),
    "wide": (10.3, 6.1),
    "under": (5.9, 45.0, 46.3),
}


def build_memorial_box():
    V = MEMORIAL_BOX
    (d0, z0), (d1, z1), (d2, z2) = V["foot"], V["head"], V["strip"]
    region("memorialFace", 2 * d1, z1 - z0, "main", px=46)
    region("memorialStrip", 2 * d2, z2 - z1, "name", px=30)
    for o in WAYS:
        picture("memorialFace", o, (d0, d0, z0), (d1, d1, z1), proud=0.0, uvs=flared(d0, d1))
        picture("memorialStrip", o, (d2, d2, z1), (d2, d2, z2), proud=0.0)
    ring = lambda d, z: [(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731
    face(ring(d0, z0), "deck", (0, 0, -1))
    face(ring(d2, z2), "deck", (0, 0, 1))
    for a, b, c, d in zip(ring(d1, z1), ring(d1, z1)[1:] + ring(d1, z1)[:1], ring(d2, z1)[1:] + ring(d2, z1)[:1], ring(d2, z1)):
        face([a, b, c, d], "deck", (0, 0, -1))
    # The lamps in its underside: four along two of its edges, four between.
    region("memorialLamp", 1.0, 1.0, "name", px=16)
    ways = [(math.cos(math.pi * k / 4), math.sin(math.pi * k / 4)) for k in range(8)]
    for x, y in [(x, y) for y in (-3.5, 3.5) for x in (-3.0, -1.0, 1.0, 3.0)] + [(x, y) for x in (-1.6, 1.6) for y in (-1.2, 1.2)]:
        SIDES.append((face([(CX + x + 0.42 * a, CY + y + 0.42 * b, z0 - 0.02) for a, b in ways], "screen", (0, 0, -1), uvs=[(0.5 + 0.45 * a, 0.5 + 0.45 * b) for a, b in ways]), "memorialLamp"))
    wires(3.4, z2, V["up"])
    return None, z0


def build_memorial_cube():
    V = MEMORIAL_CUBE
    d, z0, z1 = V["case"]
    ring = lambda d, z: [(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731
    region("memorialVideo", 11.0, 8.2, "main", px=26)
    region("memorialWords", 11.0, 1.5, "name", px=24)
    region("memorialSign", 13.8, 2.05, "name", px=30)
    for o in WAYS:
        # The side, set in between its posts; the red frame round the screen.
        put = lambda reg, w, a, b, e: picture(reg, o, (d + e, w, a), (d + e, w, b), proud=0.0)  # noqa: E731, B023
        flat = lambda w, a, b, e, mat: face([out_at(o, d + e, x, z) for x, z in ((-w, a), (w, a), (w, b), (-w, b))], mat, (*o, 0))  # noqa: E731, B023
        flat(d, z0, z1, 0.0, "housing")
        flat(*V["frame"], 0.06, "wine")
        flat(V["screen"][0] + 0.45, V["screen"][1] - 0.35, V["words"][2] + 0.1, 0.1, "bezel")
        put("memorialVideo", *V["screen"], 0.14)
        put("memorialWords", *V["words"], 0.14)
        put("memorialSign", *V["sign"], 0.14)
    # The posts at its corners, a hand's breadth out from its sides.
    for sx, sy in ((1, 1), (1, -1), (-1, -1), (-1, 1)):
        oriented_box((CX + sx * d, CY + sy * d, (z0 + z1) / 2), (1, 0, 0), (0, 1, 0), (0, 0, 1), 0.4, 0.4, (z1 - z0) / 2, ("housing", "housing"))
    # Its underside: a pale lip, the dark up in it.
    rim, hole = ring(d, z0), ring(d - 0.7, z0)
    for i in range(4):
        j = (i + 1) % 4
        face([rim[i], rim[j], hole[j], hole[i]], "back", (0, 0, -1))
        ox, oy = outward(hole[i][:2], hole[j][:2])
        face([hole[i], hole[j], (*hole[j][:2], z0 + 2.2), (*hole[i][:2], z0 + 2.2)], "bezel", (-ox, -oy, 0))
    face([(x, y, z0 + 2.2) for x, y, _ in hole], "bezel", (0, 0, -1))
    face(ring(d, z1), "deck", (0, 0, 1))
    wires(5.5, z1, V["up"], 0.09)

    # The men's numbers, up over the last rows at one end.
    ex, ey, a, b = V["end"]
    m = math.hypot(ex, ey)
    o = (-ex / m, -ey / m)
    at = lambda e, x, z: (CX + ex + o[0] * e + o[1] * x, CY + ey + o[1] * e - o[0] * x, z)  # noqa: E731
    half, mid = V["wide"]
    region("memorialMen", 2 * mid, b - a, "main", px=26)
    region("memorialSquareA", half - mid, b - a, "name", px=30)
    region("memorialSquareB", half - mid, b - a, "name", px=30)
    s, s0, s1 = V["under"]
    region("memorialUnder", 2 * s, s1 - s0, "name", px=26)
    for reg, x0, x1, y0, y1 in (("memorialSquareA", -half, -mid, a, b), ("memorialMen", -mid, mid, a, b), ("memorialSquareB", mid, half, a, b), ("memorialUnder", -s, s, s0, s1)):
        p = [(x0, y0), (x1, y0), (x1, y1), (x0, y1)]
        SIDES.append((face([at(0.5, x + (0.06 if x == x0 else -0.06), z) for x, z in p], "screen", (*o, 0), uvs=WHOLE), reg))
        face([at(0.46, x, z) for x, z in p], "housing", (*o, 0))
        face([at(-0.6, x, z) for x, z in p], "back", (-o[0], -o[1], 0))
    for x0, x1, y0, y1 in ((-half, half, a, b), (-s, s, s0, s1)):
        p = [(x0, y0), (x1, y0), (x1, y1), (x0, y1)]
        for (u0, w0), (u1, w1) in zip(p, p[1:] + p[:1]):
            sx, sz = (u0 + u1) / 2, (w0 + w1 - y0 - y1) / 2
            face([at(0.46, u0, w0), at(0.46, u1, w1), at(-0.6, u1, w1), at(-0.6, u0, w0)], "housing", (o[1] * sx, -o[0] * sx, sz))
    for x in (-half + 1, -3.0, 3.0, half - 1):
        rod(at(-0.1, x, b), at(-0.1, x, 72.0), 0.09, "steel", 4)
    return None, z0


# Coleman Coliseum's own (STYLE=cowl), new for November 2026: one screen right
# round a square with round corners, 20 ft tall and 102 ft around, a picture to
# each side; under it, tucked in behind its foot, four flat ones that face in
# across the court, for the seats by the floor; a dark ceiling over those, the
# school's mark on it. Its makers' figures, and where it hangs off three frames of
# the first games under it, their cameras solved from the court's lines,
# 2026-12-26.
COWL = {
    # (Half as wide, the corners' radius, its foot and top.)
    "ring": (13.6, 4.0, 25.7, 45.7),
    # (The four inside: how far off the middle, half as wide, foot, top.)
    "in": (12.3, 9.9, 25.2, 31.8),
    # (Half the size of the mark's square.)
    "mark": 8.6,
    # (The ones over the ends, with the score: which end, the middle of each
    # across the building from the court's, half how wide, foot, top.)
    "ends": (106.0, ((1, -16.7, 6.7, 37.9, 45.9), (1, 15.85, 6.6, 36.2, 45.9), (-1, -68.7, 7.7, 37.3, 47.3), (-1, 68.0, 7.0, 38.8, 47.3))),
    "up": 60.0,
}


def rounded(half, r, K=4):
    """A square with round corners: each side from the middle of the corner on
    its left to the middle of the one on its right, K pieces to a corner."""
    out = []
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        for t, e in [(45 - 90 * i / K, -1) for i in range(K // 2 + 1)] + [(90 * i / K, 1) for i in range(K // 2)]:
            u, o = e * (half - r + r * math.sin(math.radians(t))), half - r + r * math.cos(math.radians(t))
            out.append((CX + ox * o + oy * u, CY + oy * o - ox * u))
    return out


def build_cowl():
    a, r, z0, z1 = COWL["ring"]
    ring, deep = rounded(a, r), rounded(a - 0.9, r - 0.9)
    n = len(ring)
    skins = ["mainEnd" if i // (n // 4) % 2 else "mainLong" for i in range(n)]
    screens_of(ring, skins, z1 - z0 - 0.1, "main")
    level(ring, ring, z0, z1, skins, lip=0.05, cap_top=False, cap_bottom=False, seams=False)
    d, h, za, zb = COWL["in"]
    # Its lower edge, in under it to the four; its back, seen from up top.
    for i in range(n):
        j = (i + 1) % n
        o = outward(ring[i], ring[j])
        face([(*ring[i], z0), (*ring[j], z0), (*deep[j], za), (*deep[i], za)], "housing", (o[0] * 0.3, o[1] * 0.3, -1))
        face([(*ring[i], z1), (*ring[j], z1), (*deep[j], z1), (*deep[i], z1)], "deck", (0, 0, 1))
        face([(*deep[i], z1 - 7.0), (*deep[j], z1 - 7.0), (*deep[j], z1), (*deep[i], z1)], "housing", (-o[0], -o[1], 0))
    # The four inside, a dark flat across each corner between them.
    corners = []
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        at = lambda u, z, ox=ox, oy=oy: (CX + ox * d + oy * u, CY + oy * d - ox * u, z)  # noqa: E731
        panel([at(h, za), at(-h, za)], [at(h, zb), at(-h, zb)], "barLong", (-ox, -oy), lip=0.12, thick=0.4)
        corners += [at(-h, 0)[:2], at(h, 0)[:2]]
        # (Its foot's edge, out to the ring's.)
        face([at(-h, za), at(h, za), (CX + ox * (a - 0.9) + oy * h, CY + oy * (a - 0.9) - ox * h, za), (CX + ox * (a - 0.9) - oy * h, CY + oy * (a - 0.9) + ox * h, za)], "housing", (0, 0, -1))
    for i in range(1, 8, 2):
        p, q = corners[i], corners[(i + 1) % 8]
        o = outward(p, q)
        face([(*p, za), (*q, za), (*q, zb), (*p, zb)], "housing", (-o[0], -o[1], 0))
        # (From that flat's foot out to the round corner.)
        side = (i // 2) * (n // 4)
        arc = [deep[(side + n // 4 + k) % n] for k in (-2, -1, 0, 1, 2)]
        face([(*p, za), *((*v, za) for v in arc), (*q, za)], "housing", (0, 0, -1))
    face([(*p, zb + 0.05) for p in corners], "housing", (0, 0, -1))
    k = COWL["mark"]
    z = zb - 0.02
    region("crest", 2 * k, 2 * k, "belly")
    SIDES.append((face([(CX - k, CY + k, z), (CX + k, CY + k, z), (CX + k, CY - k, z), (CX - k, CY - k, z)], "paint", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "crest"))
    # Its frame, open at the top, and what it hangs by.
    for t in (-6.5, 6.5):
        box((CX + t - 0.4, CY - a + 0.9, z1 - 1.6), (CX + t + 0.4, CY + a - 0.9, z1 - 0.6), "housing")
        box((CX - a + 0.9, CY + t - 0.4, z1 - 1.6), (CX + a - 0.9, CY + t + 0.4, z1 - 0.6), "housing")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 6.5, CY + sy * 6.5
            box((x - 0.6, y - 0.6, z1 - 0.6), (x + 0.6, y + 0.6, z1 + 1.6), "cabinet")
            rod((x, y, z1 + 1.6), (x, y, COWL["up"]), 0.09, "cable", 4)
    x, ends = COWL["ends"]
    for s, y, hw, za, zb in ends:
        SIDES.append((face([(CX + s * x, CY + y + s * hw * t, z) for t, z in ((-1, za), (1, za), (1, zb), (-1, zb))], "screen", (-s, 0, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "mainLong"))
    return None, z0


# United Supermarkets Arena's own (STYLE=pendant): four big screens leaning out as
# they go up, the building's name in lit letters over each under a dark round-
# cornered lid; between them a black box, the home team's mark tall round each of
# its corners; under them a ring with round corners, let down in the middle of
# each side; a lit plate at the bottom. And a screen over each corner of the
# stands, a dark plate under it. Off eight photos from its seats, their cameras
# solved from the court's lines, 2026-12-26.
PENDANT = {
    # Half how wide, how far out its foot and its top are; their z.
    "main": (12.6, 16.8, 19.0, 42.0, 58.4),
    # The ring: half how wide, its corners' radius, foot and top; what is let down:
    # half how wide at its top, at its foot, how far.
    "ring": (17.3, 5.0, 38.4, 41.4),
    "drop": (9.3, 5.2, 3.0),
    # Half how wide, how far out, foot and top.
    "name": (11.4, 19.4, 58.75, 61.4),
    "lid": (19.8, 6.0, 61.6, 62.4),
    # The box: half how wide, foot and top; how much of each side the mark takes.
    "box": (13.9, 34.0, 60.6),
    "mark": 9.4,
    # Half how wide, its z.
    "plate": (7.6, 33.0),
    # The corners': the middle of each on the plan, half how wide, foot and top; the
    # plate's foot under it.
    "corners": ((113.9, 91.6), 8.5, 58.7, 69.0, 53.3),
    "up": 76.5,
}


def build_pendant():
    V = PENDANT

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    half, d0, d1, z0, z1 = V["main"]
    w, dn, n0, n1 = V["name"]
    a, r, ra, rb = V["ring"]
    ta, tb, down = V["drop"]
    bx, b0, b1 = V["box"]
    m = V["mark"]
    # The box and the marks round its corners: each one picture, folded there.
    tall = b1 - b0
    region("crest", tall / 0.84, tall / 0.84, "lower", 16)
    f = m / (tall / 0.84)
    for o in WAYS:
        face([at(o, u, bx, z) for u, z in ((-bx, b0), (bx, b0), (bx, b1), (-bx, b1))], "housing", (*o, 0))
        for u0, u1, p0, p1 in ((-bx, m - bx, 0.5, 0.5 + f), (bx - m, bx, 0.5 - f, 0.5)):
            SIDES.append((face([at(o, u0, bx + 0.12, b0), at(o, u1, bx + 0.12, b0), at(o, u1, bx + 0.12, b1), at(o, u0, bx + 0.12, b1)], "screen", (*o, 0), uvs=[(p0, 0.92), (p1, 0.92), (p1, 0.08), (p0, 0.08)]), "crest"))
    face([(CX + x * bx, CY + y * bx, b0) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "housing", (0, 0, -1))
    # The four.
    for o in WAYS:
        line = lambda d, z: [at(o, u, d, z) for u in (-half, half)]  # noqa: E731, B023
        panel(line(d0, z0), line(d1, z1), "mainLong", o, lip=0.12, thick=1.5, behind="grille")
        for u in (-8.0, 8.0):
            rod(at(o, u, d0 - 1.6, 47.0), at(o, u, bx, 47.0), 0.25, "housing", 4)
            rod(at(o, u, d1 - 1.6, 56.0), at(o, u, bx, 56.0), 0.25, "housing", 4)
        # The letters over it, on two rails.
        L = lambda z: [at(o, u, dn, z) for u in (-w, w)]  # noqa: E731, B023
        region("name", 2 * w, n1 - n0, "name")
        letters(L(n0), L(n1), "name", o)
        for z in (n0 + 0.3, n1 - 0.5):
            rod(at(o, -w, dn - 0.2, z), at(o, w, dn - 0.2, z), 0.07, "housing", 4)
    # The lid.
    la, lr, l0, l1 = V["lid"]
    lid = rounded(la, lr)
    n = len(lid)
    for i in range(n):
        j = (i + 1) % n
        q = outward(lid[i], lid[j])
        face([(*lid[i], l0), (*lid[j], l0), (*lid[j], l1), (*lid[i], l1)], "bezel", (*q, 0))
    face([(*p, l1) for p in lid], "deck", (0, 0, 1))
    face([(*p, l0) for p in lid], "housing", (0, 0, -1))
    # The ring, what is let down of it.
    ring, deep = rounded(a, r), rounded(a - 1.0, r - 1.0)
    n = len(ring)
    skins = ["barEnd" if i // (n // 4) % 2 else "barLong" for i in range(n)]
    screens_of(ring, skins, rb - ra - 0.1, "bar")
    level(ring, ring, ra, rb, skins, lip=0.05, cap_top=False, cap_bottom=False, seams=False)
    for i in range(n):
        j = (i + 1) % n
        q = outward(ring[i], ring[j])
        face([(*ring[i], ra), (*ring[j], ra), (*deep[j], ra), (*deep[i], ra)], "housing", (0, 0, -1))
        face([(*ring[i], rb), (*ring[j], rb), (*deep[j], rb), (*deep[i], rb)], "deck", (0, 0, 1))
        face([(*deep[i], ra), (*deep[j], ra), (*deep[j], rb), (*deep[i], rb)], "housing", (-q[0], -q[1], 0))
    region("drop", 2 * ta, down, "lower")
    for o in WAYS:
        shape = [(-ta, ra), (ta, ra), (tb, ra - down), (-tb, ra - down)]
        SIDES.append((face([at(o, u, a, z) for u, z in shape], "screen", (*o, 0), uvs=[(0.5 + u / (2 * ta), (ra - z) / down) for u, z in shape]), "drop"))
        face([at(o, u, a - 1.0, z) for u, z in shape], "housing", (-o[0], -o[1], 0))
        for (u0, y0), (u1, y1), up in ((shape[1], shape[2], 1), (shape[2], shape[3], 0), (shape[3], shape[0], -1)):
            face([at(o, u0, a, y0), at(o, u1, a, y1), at(o, u1, a - 1.0, y1), at(o, u0, a - 1.0, y0)], "housing", (o[1] * up, -o[0] * up, -0.5))
        for u in (-10.5, 10.5):
            rod(at(o, u, a - 0.6, rb), at(o, u, d0 - 0.8, z0), 0.2, "housing", 4)
    # The lit plate at the bottom.
    h, z = V["plate"]
    region("belly", 2 * h, 2 * h, "belly")
    foot = rounded(h, 2.0)
    face([(*p, z + 0.35) for p in rounded(h + 1.2, 3.0)], "housing", (0, 0, -1))
    SIDES.append((face([(*p, z) for p in foot], "screen", (0, 0, -1), uvs=[(0.5 + (x - CX) / (2 * h), 0.5 - (y - CY) / (2 * h)) for x, y in foot]), "belly"))
    # What it hangs by.
    truss(box_foot(16.0, 16.0), l1 + 0.2, 2.2, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.0, CY + sy * 7.0
            box((x - 0.6, y - 0.6, l1 + 2.4), (x + 0.6, y + 0.6, l1 + 4.0), "cabinet")
            rod((x, y, l1 + 4.0), (x, y, V["up"]), 0.09, "cable", 4)
    # The corners'.
    (cx, cy), hw, c0, c1, cp = V["corners"]
    for sx in (-1, 1):
        for sy in (-1, 1):
            o = norm2(-sx * 0.73, -sy * 0.6835)
            p = lambda u, z, k=0.0: (CX + sx * cx + o[0] * k + o[1] * u, CY + sy * cy + o[1] * k - o[0] * u, z)  # noqa: E731, B023
            panel([p(-hw, c0), p(hw, c0)], [p(-hw, c1), p(hw, c1)], "mainLong", o, lip=0.1, thick=1.0)
            face([p(-hw, cp), p(hw, cp), p(hw, c0), p(-hw, c0)], "grille", (*o, 0))
            face([p(u, y, 0.15) for u, y in ((-5.2, 54.4), (5.2, 54.4), (5.2, 57.3), (-5.2, 57.3))], "bezel", (*o, 0))
    return None, z


# The Marriott Center's own (STYLE=ribs): four big screens a little bowed, leaning
# in at their feet; in the open corners between them ribs of steel bent round a
# round mark that faces the floor, like a ball's seams; under them a band of
# screen, under that a wedge along each side, two of them with a screen on their
# inside, tipped down; over it all a wide ring with the names in lit letters, the
# mark between them. Off five photos from its seats, their cameras solved from
# the court's lines, 2026-12-26.
RIBS = {
    # Half how wide, how far out its foot and its top are, their z, how far bowed.
    "main": (12.0, 16.5, 18.5, 34.2, 52.3, 0.8),
    # The band: half how wide, its corners' radius, foot and top.
    "band": (17.3, 8.0, 29.4, 33.9),
    # Half how wide, how far out, foot, top; its inside's: how far out its foot
    # and its top are, their z.
    "wedge": (6.5, 16.4, 25.3, 29.4, 16.0, 10.4, 25.6, 30.4),
    # The ring's radius, foot and top; how far its soffit goes in; how much of a
    # quarter the name takes, degrees each side of its middle.
    "ring": (25.2, 53.3, 56.5, 4.6, 37.5),
    # The mark's radius, its z.
    "mark": (5.2, 36.0),
    # The ribs: from how far out, to how far (the middle one of a corner's three:
    # those beside it stay in behind the screens); foot and top; degrees apart.
    "ribs": (4.4, 20.8, 35.6, 51.6, 17.0),
    "up": 80.0,
}


def build_ribs():
    V = RIBS

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    half, d0, d1, z0, z1, bow = V["main"]
    for o in WAYS:
        line = lambda d, z: [at(o, half * t, d - bow * t * t, z) for t in (-1.0, -0.5, 0.0, 0.5, 1.0)]  # noqa: E731, B023
        panel(line(d0, z0), line(d1, z1), "mainLong", o, lip=0.1, thick=1.3, behind="grille")
        # What holds it: two posts, down to the band.
        for u in (-9.0, 9.0):
            rod(at(o, u, d0 - 2.0, V["band"][3] - 0.6), at(o, u, d1 - 2.0, z1), 0.28, "housing", 4)
    # The band, open inside.
    a, r, ra, rb = V["band"]
    ring, deep = rounded(a, r, 8), rounded(a - 1.2, r - 1.2, 8)
    n = len(ring)
    skins = ["barEnd" if i // (n // 4) % 2 else "barLong" for i in range(n)]
    screens_of(ring, skins, rb - ra - 0.1, "bar")
    level(ring, ring, ra, rb, skins, lip=0.05, cap_top=False, cap_bottom=False, seams=False)
    for i in range(n):
        j = (i + 1) % n
        q = outward(ring[i], ring[j])
        face([(*ring[i], ra), (*ring[j], ra), (*deep[j], ra), (*deep[i], ra)], "housing", (0, 0, -1))
        face([(*ring[i], rb), (*ring[j], rb), (*deep[j], rb), (*deep[i], rb)], "deck", (0, 0, 1))
        face([(*deep[i], ra), (*deep[j], ra), (*deep[j], rb), (*deep[i], rb)], "housing", (-q[0], -q[1], 0))
    # The wedges.
    w, dw, wa, wb, i0, i1, ia, ib = V["wedge"]
    for k, o in enumerate(WAYS):
        q = lambda *ps: [at(o, u, d, z) for u, d, z in ps]  # noqa: E731, B023
        face(q((-w, dw, wa), (w, dw, wa), (w, dw, wb), (-w, dw, wb)), "housing", (*o, 0))
        face(q((-w, i0, wa), (w, i0, wa), (w, dw, wa), (-w, dw, wa)), "housing", (0, 0, -1))
        under = (-o[0], -o[1], -0.9)
        face(q((-w, i0, wa), (w, i0, wa), (w, i1, ib + 0.3), (-w, i1, ib + 0.3)), "housing", under)
        if o[1]:
            m = w - 0.2
            SIDES.append((face(q((m, i0 - 0.35, ia), (-m, i0 - 0.35, ia), (-m, i1 - 0.1, ib), (m, i1 - 0.1, ib)), "screen", under, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "mainEnd"))
        face(q((-w, i1, ib + 0.3), (w, i1, ib + 0.3), (w, dw, ib + 0.3), (-w, dw, ib + 0.3)), "deck", (0, 0, 1))
        for u in (-w, w):
            face(q((u, dw, wa), (u, i0, wa), (u, i1, ib + 0.3), (u, dw, ib + 0.3)), "housing", (o[1] * u, -o[0] * u, 0))
    region("mainEnd", 2 * w - 0.4, math.hypot(i0 - i1, ib - ia), "main")
    # The ribs round the mark, a bar across the middle of each corner's.
    h0, h1, r0, r1, apart = V["ribs"]
    zm, hz = (r0 + r1) / 2, (r1 - r0) / 2
    for q in range(4):
        for t in (-1, 0, 1):
            g = math.radians(45 + 90 * q + t * apart)
            c, s_ = math.cos(g), math.sin(g)
            out = h1 - abs(t) * 4.6
            pts = [(h0, zm - hz)]
            for i in range(9):
                f = math.radians(-90 + 22.5 * i)
                pts.append((out - 8.4 + 8.4 * math.cos(f), zm + hz * math.sin(f)))
            pts.append((h0, zm + hz))
            for (da, za), (db, zb) in zip(pts, pts[1:]):
                rod((CX + c * da, CY + s_ * da, za), (CX + c * db, CY + s_ * db, zb), 0.42, "plate", 4)
        ends = [(CX + (h1 - abs(t) * 4.6) * math.cos(math.radians(45 + 90 * q + t * apart)), CY + (h1 - abs(t) * 4.6) * math.sin(math.radians(45 + 90 * q + t * apart)), zm) for t in (-1, 0, 1)]
        for a_, b_ in zip(ends, ends[1:]):
            rod(a_, b_, 0.42, "plate", 4)
    # The mark, facing the floor, on a drum of steel.
    rm, zd = V["mark"]
    foot = [(CX + rm * math.cos(i * math.pi / 12), CY + rm * math.sin(i * math.pi / 12)) for i in range(24)]
    region("crest", 2 * rm, 2 * rm, "lower")
    rim = [(CX + (x - CX) * 1.08, CY + (y - CY) * 1.08) for x, y in foot]
    face([(*p, zd - 0.2) for p in rim], "plate", (0, 0, -1))
    for i in range(len(rim)):
        j = (i + 1) % len(rim)
        face([(*rim[i], zd - 0.2), (*rim[j], zd - 0.2), (*rim[j], zd + 1.0), (*rim[i], zd + 1.0)], "plate", (*outward(rim[i], rim[j]), 0))
    face([(*p, zd + 1.0) for p in rim], "deck", (0, 0, 1))
    SIDES.append((face([(*p, zd - 0.3) for p in foot], "screen", (0, 0, -1), uvs=[(0.5 + (x - CX) / (2 * rm), 0.5 - (y - CY) / (2 * rm)) for x, y in foot]), "crest"))
    rod((CX, CY, zd + 1.0), (CX, CY, r1 + 1.0), 0.9, "plate", 6)
    # The ring: its face, its soffit, its inside, its top.
    R, ga, gb, deep_, wide = V["ring"]
    steps = [(-wide + 2 * wide * i / 7) for i in range(8)]
    side = 90 - 2 * wide
    p = lambda deg, rad, z: (CX + rad * math.cos(math.radians(deg)), CY + rad * math.sin(math.radians(deg)), z)  # noqa: E731
    for o in WAYS:
        mid = math.degrees(math.atan2(o[1], o[0]))
        reg = "name" if o[1] else "nameEnd"
        # (Left to right as read from outside.)
        g = [mid + t for t in steps] + [mid + 45.0, mid + 90.0 - wide]
        for k, (ga_, gb_) in enumerate(zip(g, g[1:])):
            q = norm2(math.cos(math.radians((ga_ + gb_) / 2)), math.sin(math.radians((ga_ + gb_) / 2)))
            face([p(ga_, R, ga), p(gb_, R, ga), p(gb_, R, gb), p(ga_, R, gb)], "housing", (*q, 0))
            face([p(ga_, R, ga), p(gb_, R, ga), p(gb_, R - deep_, ga), p(ga_, R - deep_, ga)], "deck", (0, 0, -1))
            face([p(ga_, R, gb), p(gb_, R, gb), p(gb_, R - 0.8, gb), p(ga_, R - 0.8, gb)], "deck", (0, 0, 1))
            face([p(ga_, R - 0.8, ga), p(gb_, R - 0.8, ga), p(gb_, R - 0.8, gb), p(ga_, R - 0.8, gb)], "housing", (-q[0], -q[1], 0))
            if k < 7:
                # (Read from outside, its left is where the angle is bigger.)
                L, Q = (gb_, ga_) if (o[1] * p(gb_, 1, 0)[0] - o[0] * p(gb_, 1, 0)[1]) < (o[1] * p(ga_, 1, 0)[0] - o[0] * p(ga_, 1, 0)[1]) else (ga_, gb_)
                u = lambda deg: 0.5 + (o[1] * (p(deg, 1, 0)[0] - CX) - o[0] * (p(deg, 1, 0)[1] - CY) > 0 or -1) * abs(deg - mid) / (2 * wide)  # noqa: E731, B023
                SIDES.append((face([p(L, R + 0.06, ga + 0.1), p(Q, R + 0.06, ga + 0.1), p(Q, R + 0.06, gb - 0.1), p(L, R + 0.06, gb - 0.1)], "screen", (*q, 0), uvs=[(u(L), 1), (u(Q), 1), (u(Q), 0), (u(L), 0)]), reg))
        # The mark between two names.
        c = mid + 45.0
        q = norm2(math.cos(math.radians(c)), math.sin(math.radians(c)))
        t = (-q[1], q[0])
        x, y = CX + q[0] * (R + 0.08), CY + q[1] * (R + 0.08)
        m = (gb - ga) / 2 - 0.1
        z = (ga + gb) / 2
        SIDES.append((face([(x + t[0] * m * e, y + t[1] * m * e, z + m * f) for e, f in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "screen", (*q, 0), uvs=[(1, 1), (0, 1), (0, 0), (1, 0)]), "crest"))
    for reg in ("name", "nameEnd"):
        region(reg, math.radians(2 * wide) * R, gb - ga - 0.2, "name")
    # What it hangs by: a square of truss, the ring's spokes, the hoists.
    truss(box_foot(33.0, 33.0), gb + 0.3, 2.2, "steel")
    for o in WAYS:
        for u in (-9.0, 9.0):
            rod(at(o, u, 16.5, gb + 0.6), at(o, u * 1.1, R - 1.6, gb), 0.16, "steel", 4)
            rod(at(o, u, d1 - 2.0, z1), at(o, u, 16.5, gb + 0.4), 0.22, "housing", 4)
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 12.0, CY + sy * 12.0
            box((x - 0.6, y - 0.6, gb + 2.5), (x + 0.6, y + 0.6, gb + 4.1), "cabinet")
            rod((x, y, gb + 4.1), (x, y, V["up"]), 0.09, "cable", 4)
            rod((CX + sx * 3.0, CY + sy * 3.0, r1), (CX + sx * 16.4, CY + sy * 16.4, gb + 0.8), 0.25, "steel", 4)
    return None, wa


# Reunion Arena's, in Dallas, off photos of 1988, 1993 and February 2008, one of
# them with its camera solved with the whole hall's (tools:
# arenas/reunion/measure): a blue case with cut corners leaning out as it goes up,
# on each side a picture between the two teams' numbers, a sign over it as long as
# the side, two under it, words down the corners. In the middle a board of colored
# lamps in the 1980s (STYLE=reunionLamps), a video screen later (reunionVideo).
# With it what is on the upper level's front: signs, and with the screens a run of
# framed boards, the score in the middle of each end's.
REUNION = {
    # (How far out a side is, half how wide between the cut corners, how high.)
    "under": ((12.2, 11.65, 36.5), (12.2, 11.65, 39.8)),
    "face": ((12.3, 11.7, 39.9), (14.8, 12.65, 53.8)),
    "head": ((14.8, 13.1, 53.8), (15.6, 13.3, 57.5)),
    "middle": (6.4, 40.56, 50.15),  # (half how wide, from and to how high)
    "signs": (37.0, 39.35),
    "up": 86.0,
    # (The front they are on: the corners' middles, how far out, how high.)
    "front": ((61.7, 5.9), 92.4, 38.05, 41.0),
    "clock": 13.1,
    "panel": 9.62,
}


def build_reunion():
    V = REUNION
    q = 2**-0.5
    video = STYLE == "reunionVideo"
    ring = lambda l: [(CX + x, CY + y) for d, w, _ in (l,) for x, y in ((-w, d), (w, d), (d, w), (d, -w), (w, -d), (-w, -d), (-d, -w), (-d, w))]  # noqa: E731
    for k in ("under", "face", "head"):
        a, b = V[k]
        level(ring(a), ring(b), a[2], b[2], [None] * 8, cap_top=k == "head", cap_bottom=k != "under", other="azure", top="deck", bottom="azure")
    (d0, w0, z0), (d1, w1, z1) = V["face"]
    lean = lambda z, a=V["face"]: [a[0][i] + (a[1][i] - a[0][i]) * (z - a[0][2]) / (a[1][2] - a[0][2]) for i in (0, 1)]  # noqa: E731
    region("reunionFace", 2 * w1, z1 - z0, "main", px=33)
    half, m0, m1 = V["middle"]
    middle = "reunionScreen" if video else "reunionLamps"
    region(middle, 2 * half, m1 - m0, "main", px=26)
    s0, s1 = V["signs"]
    region("reunionUnderA", 11.1, s1 - s0, "name", px=30)
    region("reunionUnderB", 11.1, s1 - s0, "name", px=30)
    (e0, h0, t0), (e1, h1, t1) = V["head"]
    region("reunionOver", 2 * h1 - 0.5, t1 - t0 - 0.5, "name", px=26)
    region("reunionPostA", 3.0, z1 - z0, "name", px=22)
    region("reunionPostB", 3.0, z1 - z0, "name", px=22)
    for o in WAYS:
        picture("reunionFace", o, (d0, w0, z0), (d1, w1, z1), proud=0.04, uvs=flared(w0, w1))
        picture(middle, o, (lean(m0)[0], half, m0), (lean(m1)[0], half, m1), proud=0.12)
        t = lambda z, o=o: e0 + (e1 - e0) * (z - t0) / (t1 - t0)  # noqa: E731
        picture("reunionOver", o, (t(t0 + 0.25), h0 - 0.25, t0 + 0.25), (t(t1 - 0.25), h1 - 0.25, t1 - 0.25), proud=0.06)
        for reg, x in (("reunionUnderA", -5.8), ("reunionUnderB", 5.8)):
            d = V["under"][0][0] + 0.06
            SIDES.append((face([out_at(o, d, x + a * 5.55, z) for a, z in ((-1, s0), (1, s0), (1, s1), (-1, s1))], "screen", (*o, 0), uvs=WHOLE), reg))
    for i, o in enumerate(CORNER_WAYS):
        mid = lambda z: [f(*lean(z)) * q for f in (lambda d, w: d + w, lambda d, w: d - w)]  # noqa: E731
        a, b = z0 + 0.1, z1 - 0.1
        (c0, k0), (c1, k1) = mid(a), mid(b)
        picture("reunionPostA" if i % 2 else "reunionPostB", o, (c0, k0, a), (c1, k1, b), proud=0.04, uvs=flared(k0, k1))
    # Its open foot: blue inside, beams across, lamps round the edge.
    f, w, z = V["under"][0]
    rim, hole = ring((f, w, z)), ring((f - 0.9, w - 0.5, z))
    for i in range(8):
        a, b, c, e = rim[i], rim[(i + 1) % 8], hole[(i + 1) % 8], hole[i]
        face([(*a, z), (*b, z), (*c, z), (*e, z)], "azure", (0, 0, -1))
        ox, oy = outward(e, c)
        face([(*e, z), (*c, z), (*c, z + 3.0), (*e, z + 3.0)], "azure", (-ox, -oy, 0))
    face([(*p, z + 3.0) for p in hole], "azure", (0, 0, -1))
    for x in (-4.0, 4.0):
        box((CX + x - 0.3, CY - 11.2, z + 1.8), (CX + x + 0.3, CY + 11.2, z + 3.0), "azure")
        box((CX - 11.2, CY + x - 0.3, z + 1.9), (CX + 11.2, CY + x + 0.3, z + 3.0), "azure")
    region("reunionLamp", 1.0, 1.0, "name", px=16)
    for ox, oy in WAYS:
        for x in (-9.0, -3.0, 3.0, 9.0):
            px, py = CX + ox * 10.6 + oy * x, CY + oy * 10.6 - ox * x
            box((px - 0.5, py - 0.5, z - 0.5), (px + 0.5, py + 0.5, z + 0.5), "cabinet")
            SIDES.append((face([(px + a * 0.42, py + b * 0.42, z - 0.52) for a, b in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "screen", (0, 0, -1), uvs=WHOLE), "reunionLamp"))
    wires(9.0, V["head"][1][2], V["up"], 0.09)

    # ---- on the upper level's front ----
    (cx, cy), R, p0, p1 = V["front"]
    bend = R * math.pi / 2

    def at(s):
        # So many feet round it from the right end's middle toward the far side's:
        # the point, the way out from it.
        if s < cy:
            return cx + R, -s, 1.0, 0.0
        if s < cy + bend:
            t = (s - cy) / R
            return cx + R * math.cos(t), -cy - R * math.sin(t), math.cos(t), -math.sin(t)
        return cx - (s - cy - bend), -cy - R, 0.0, -1.0

    def panel_at(reg, s, wide, sx=1, sy=1):
        # A flat board there, its two ends on the front, a hand thick.
        pts = [at(abs(v)) if v >= 0 else (lambda x, y, a, b: (x, -y, a, -b))(*at(-v)) for v in (s - wide / 2 + 0.03, s + wide / 2 - 0.03)]
        (ax, ay, *_), (bx, by, *_) = [(sx * x, sy * y, 0, 0) for x, y, _, _ in pts]
        n = Vector((-(by - ay), bx - ax, 0.0)).normalized()
        if n.x * (ax + bx) + n.y * (ay + by) > 0:
            n = -n
        # (Left to right as it is read from the floor.)
        if (bx - ax) * n.y - (by - ay) * n.x < 0:
            ax, ay, bx, by = bx, by, ax, ay
        q3 = lambda x, y, z, e: (CX + x + n.x * e, CY + y + n.y * e, z)  # noqa: E731
        SIDES.append((face([q3(ax, ay, p0, 0.5), q3(bx, by, p0, 0.5), q3(bx, by, p1, 0.5), q3(ax, ay, p1, 0.5)], "screen", (n.x, n.y, 0), uvs=WHOLE), reg))
        for z, up in ((p0, -1), (p1, 1)):
            face([q3(ax, ay, z, 0.5), q3(bx, by, z, 0.5), q3(bx, by, z, -0.6), q3(ax, ay, z, -0.6)], "azure", (0, 0, up))
        for x, y, k in ((ax, ay, -1), (bx, by, 1)):
            face([q3(x, y, p0, 0.5), q3(x, y, p1, 0.5), q3(x, y, p1, -0.6), q3(x, y, p0, -0.6)], "azure", ((bx - ax) * k, (by - ay) * k, 0))

    tall, wide = p1 - p0, V["panel"]
    deg = lambda a: cy + math.radians(a) * R  # noqa: E731
    for k in "ABCD" if video else "AB":
        region(f"reunionSign{k}", wide, tall, "name", px=30)
    if not video:
        # (Off film of 1986 and 1988: one between two sections by each end of TV's
        # side.)
        panel_at("reunionSignA", deg(86.0), wide, 1, -1)
        panel_at("reunionSignB", deg(38.0), wide, -1, -1)
        return None, z
    region("reunionTime", V["clock"], tall, "main", px=30)
    region("reunionDark", wide, tall, "name", px=12)
    for sx in (-1, 1):
        panel_at("reunionTime", 0.0, V["clock"], sx)
        for sy in (-1, 1):
            for i in range(3):
                panel_at("reunionDark", V["clock"] / 2 + (i + 0.5) * wide, wide, sx, sy)
            # The sides', from fifteen degrees round the corner.
            long = cy + bend + cx - deg(74.5)
            each = long / 9
            for i in range(9):
                k = {(2, 1): "A", (6, 1): "B", (2, -1): "C", (6, -1): "D"}.get((i, sx * sy))
                panel_at(f"reunionSign{k}" if k else "reunionDark", deg(74.5) + (i + 0.5) * each, each, sx, sy)
    panel_at("reunionDark", deg(60.0) - wide / 2, wide, -1, 1)
    return None, z


# Market Square Arena's, in Indianapolis, off a postcard of the early 1980s and one
# photo of the late 1980s with their cameras solved, stills of 1984 to 1996 (tools:
# arenas/market-square/measure). Two of them hung there, as big as each other: a
# black box of amber lamps under a lit sign, its other signs round a square turned
# cornerwise under it (STYLE=marketLamps); from 1985 one with white edges, straight
# down to its shoulders and in to its foot, a sheet of colored lamps in its middle,
# two signs over each side and two leaning in under it (marketVideo).
# With them what is on the round wall at the ends: signs and a clock; later screens
# with a sign over and under each, the men's numbers over two signs at the right,
# the sign over the gate there and those of the ways in upstairs. And in the first
# one's file the white cage of loudspeakers hung over the right basket.
MARKET = {
    # (Half how wide, how high: from the top down.)
    "lamps": ((8.95, 52.1), (8.95, 49.8), (7.8, 37.3)),
    "turned": (7.8, 34.65, 36.6),
    "video": ((8.9, 52.1), (8.9, 49.5), (8.9, 45.8), (6.95, 37.4), (6.7, 34.5)),
    "up": 86.0,
    "wall": 182.6,
    # (Along the wall as it is read, from the end's middle; how high.)
    "leftEnd": (((-22.4, -5.9, "marketEndA"), (-3.4, 3.8, "marketClock"), (5.6, 22.4, "marketEndB")), 63.5, 69.0),
    "rightEnd": (((-69.0, -51.0, "marketEndC"), (-51.0, -43.5, "marketScore"), (-35.5, -21.0, "marketEndD"), (-21.0, -13.5, "marketScore"), (-8.0, 10.0, "marketEndE"), (10.0, 17.5, "marketScore")), 61.6, 66.6),
    "men": (16.1, 57.5, 62.6, 73.2, 80.0),
    "side": (9.2, 59.4, 66.0, 69.0, 81.6, 85.5, 92.0),
    "cage": (53.0, 0.0, 57.0, 66.0, 6.7),
}


def build_market():
    V = MARKET
    video = STYLE == "marketVideo"
    R = V["wall"]

    def on_wall(reg, o, d, a, b, z0, z1):
        # One on the wall behind `o` (the way it faces), a..b to the right of there as
        # it is read; a thin case behind it.
        q = lambda u, z, e=0.0: out_at(o, d + e, u, z)  # noqa: E731
        SIDES.append((face([q(a, z0, 0.05), q(b, z0, 0.05), q(b, z1, 0.05), q(a, z1, 0.05)], "screen", (*o, 0), uvs=WHOLE), reg))
        c0, c1, y0, y1 = a - 0.25, b + 0.25, z0 - 0.25, z1 + 0.25
        face([q(c0, y0), q(c1, y0), q(c1, y1), q(c0, y1)], "bezel", (*o, 0))
        for u, y, w, out in ((c0, y0, y1, -1), (c1, y0, y1, 1)):
            face([q(u, y), q(u, w), q(u, w, -1.2), q(u, y, -1.2)], "housing", (o[1] * out, -o[0] * out, 0))
        for y, up in ((y0, -1), (y1, 1)):
            face([q(c0, y), q(c1, y), q(c1, y, -1.2), q(c0, y, -1.2)], "housing", (0, 0, up))

    def pink():
        # The two small lit panels on the left end's wall, pink over pale green.
        region("marketPink", 6.0, 3.7, "name", px=6)
        region("marketMint", 6.0, 3.7, "name", px=6)
        for s in (-1, 1):
            c = 47.6 * s
            t = norm2(math.sqrt(R * R - c * c), -c)
            for reg, z in (("marketMint", 58.0), ("marketPink", 61.9)):
                on_wall(reg, t, -R + 0.7, -3.0, 3.0, z, z + 3.7)

    if not video:
        (a, z2), (_, z1), (b, z0) = V["lamps"]
        foot = lambda h: box_foot(2 * h, 2 * h)  # noqa: E731
        level(foot(b - 0.05), foot(a - 0.05), z0, z1, [None] * 4, cap_top=False, bottom="deck")
        level(foot(a), foot(a), z1, z2, [None] * 4, cap_bottom=False, top="deck")
        region("marketLamps", 2 * a, z1 - z0, "main", px=33)
        region("marketTop", 2 * a - 0.8, z2 - z1 - 0.3, "name", px=30)
        for o in WAYS:
            picture("marketLamps", o, (b, b, z0), (a, a, z1), proud=0.04, uvs=flared(b, a))
            picture("marketTop", o, (a, a - 0.4, z1 + 0.15), (a, a - 0.4, z2 - 0.15), proud=0.06)
        h, y0, y1 = V["turned"]
        turn = [(CX + sx * h * 2**0.5, CY + sy * h * 2**0.5) for sx, sy in ((0, 1), (1, 0), (0, -1), (-1, 0))]
        level(turn, turn, y0, y1, [None] * 4, top="deck", bottom="deck")
        for i, o in enumerate(CORNER_WAYS):
            reg = "marketFootA" if i % 2 else "marketFootB"
            region(reg, 2 * h - 0.8, y1 - y0 - 0.3, "name", px=26)
            picture(reg, o, (h, h - 0.4, y0 + 0.15), (h, h - 0.4, y1 - 0.15), proud=0.06)
        for o in WAYS:
            rod(out_at(o, 5.6, 0.0, y1), out_at(o, 5.6, 0.0, z0), 0.2, "housing", 4)
        wires(7.2, z2, V["up"], 0.08)
        # ---- on the walls ----
        for key, o in (("leftEnd", (1, 0)), ("rightEnd", (-1, 0))):
            parts, w0, w1 = V[key]
            for u0, u1, reg in parts:
                region(reg, u1 - u0, w1 - w0, "name", px=12)
                m = (u0 + u1) / 2
                # (Each square to the wall where it is.)
                t = norm2(o[0] * math.sqrt(R * R - m * m), m if o[0] > 0 else -m)
                on_wall(reg, t, -R + 0.9, -(u1 - u0) / 2, (u1 - u0) / 2, w0, w1)
        pink()
        # ---- the loudspeakers ----
        cx, cy, c0, c1, r = V["cage"]
        ring = [(CX + cx + r * math.cos(math.radians(22.5 + 45 * i)), CY + cy + r * math.sin(math.radians(22.5 + 45 * i))) for i in range(8)]
        inner = [(CX + cx + (x - CX - cx) * 0.8, CY + cy + (y - CY - cy) * 0.8) for x, y in ring]
        for i in range(8):
            p, q, u, v = ring[i], ring[(i + 1) % 8], inner[(i + 1) % 8], inner[i]
            n = ((p[0] + q[0]) / 2 - CX - cx, (p[1] + q[1]) / 2 - CY - cy)
            face([(*p, c0), (*q, c0), (*q, c0 + 1.3), (*p, c0 + 1.3)], "plate", (*n, 0))
            face([(*p, c0), (*q, c0), (*u, c0), (*v, c0)], "plate", (0, 0, -1))
            face([(*p, c0 + 1.3), (*q, c0 + 1.3), (*u, c0 + 1.3), (*v, c0 + 1.3)], "plate", (0, 0, 1))
            for z in ((c0 + c1) / 2 + 0.6, c1):
                rod((*p, z), (*q, z), 0.12, "plate", 4)
            rod((*p, c0 + 1.3), (*p, c1), 0.16, "plate", 4)
            # A horn between two posts, its mouth to the seats.
            m = norm2(*n)
            t = (-m[1], m[0])
            f = lambda d, w, z: (CX + cx + m[0] * d + t[0] * w, CY + cy + m[1] * d + t[1] * w, z)  # noqa: E731, B023
            big, small = [(-2.0, 1.7), (2.0, 1.7), (2.0, 5.0), (-2.0, 5.0)], [(-0.7, 2.9), (0.7, 2.9), (0.7, 4.0), (-0.7, 4.0)]
            for (w0, y0_), (w1, y1_), (w2, y2_), (w3, y3_) in ((big[k], big[(k + 1) % 4], small[(k + 1) % 4], small[k]) for k in range(4)):
                side = (w0 + w1) / 2, (y0_ + y1_) / 2 - 3.35
                face([f(5.6, w0, c0 + y0_), f(5.6, w1, c0 + y1_), f(3.2, w2, c0 + y2_), f(3.2, w3, c0 + y3_)], "plate", (t[0] * side[0], t[1] * side[0], side[1]))
            face([f(5.0, w * 0.8, c0 + 3.35 + (z - 3.35) * 0.8) for w, z in big], "cabinet", (*m, 0))
        face([(*p, c0 + 1.0) for p in inner], "cabinet", (0, 0, -1))
        for i in (0, 2, 4, 6):
            rod((*ring[i], c1), (*ring[i], V["up"]), 0.07, "cable", 4)
        return None, V["turned"][1]

    (a, z4), (_, z3), (_, z2), (b, z1), (c, z0) = V["video"]
    foot = lambda h: box_foot(2 * h, 2 * h)  # noqa: E731
    for lo, hi, y0, y1 in ((c, b, z0, z1), (b, a, z1, z2), (a, a, z2, z4)):
        level(foot(lo - 0.05), foot(hi - 0.05), y0, y1, [None] * 4, cap_top=y1 == z4, cap_bottom=False, top="deck", seams=False)
    region("marketFace", 2 * a, z3 - z1, "main", px=33)
    for reg in ("marketOverA", "marketOverB"):
        region(reg, a - 0.35, z4 - z3 - 0.3, "name", px=26)
    for reg in ("marketUnderA", "marketUnderB"):
        region(reg, b - 0.2, z1 - z0 - 0.4, "name", px=28)
    f = (z3 - z2) / (z3 - z1)
    slope = lambda z: b + (c - b) * (z1 - z) / (z1 - z0)  # noqa: E731
    for o in WAYS:
        picture("marketFace", o, (a, a, z2), (a, a, z3), proud=0.05, uvs=[(0, f), (1, f), (1, 0), (0, 0)])
        u = b / a / 2
        picture("marketFace", o, (b, b, z1), (a, a, z2), proud=0.05, uvs=[(0.5 - u, 1), (0.5 + u, 1), (1, f), (0, f)])
        for s, over, under in ((-1, "marketOverA", "marketUnderA"), (1, "marketOverB", "marketUnderB")):
            q = lambda d, x, z, o=o: out_at(o, d + 0.07, x, z)  # noqa: E731
            e = sorted((s * 0.2, s * (a - 0.15)))
            SIDES.append((face([q(a, e[0], z3 + 0.15), q(a, e[1], z3 + 0.15), q(a, e[1], z4 - 0.15), q(a, e[0], z4 - 0.15)], "screen", (*o, 0), uvs=WHOLE), over))
            lo, hi = z0 + 0.2, z1 - 0.2
            e = sorted((s * 0.12, s * (slope(lo) - 0.1)))
            g = sorted((s * 0.12, s * (slope(hi) - 0.1)))
            SIDES.append((face([q(slope(lo), e[0], lo), q(slope(lo), e[1], lo), q(slope(hi), g[1], hi), q(slope(hi), g[0], hi)], "screen", (*o, -0.1), uvs=WHOLE), under))
    # Its open foot: dark in it, a frame's bars across.
    rim, hole = foot(c - 0.05), foot(c - 0.8)
    for i in range(4):
        p, q, u, v = rim[i], rim[(i + 1) % 4], hole[(i + 1) % 4], hole[i]
        face([(*p, z0), (*q, z0), (*u, z0), (*v, z0)], "plate", (0, 0, -1))
        ox, oy = outward(v, u)
        face([(*v, z0), (*u, z0), (*u, z0 + 2.6), (*v, z0 + 2.6)], "housing", (-ox, -oy, 0))
    face([(*p, z0 + 2.6) for p in hole], "cabinet", (0, 0, -1))
    for x in (-2.6, 2.6):
        box((CX + x - 0.2, CY - c + 0.8, z0 + 0.8), (CX + x + 0.2, CY + c - 0.8, z0 + 1.2), "steel")
    wires(7.2, z4, V["up"], 0.08)
    # ---- on the walls ----
    pink()
    # The left end's clock between two signs nobody's photo lets one read.
    parts, w0, w1 = V["leftEnd"]
    for u0, u1, reg in parts:
        reg = "marketClock" if reg == "marketClock" else "marketEndBlank"
        region(reg, u1 - u0, w1 - w0, "name", px=12)
        m = (u0 + u1) / 2
        on_wall(reg, norm2(math.sqrt(R * R - m * m), m), -R + 0.9, -(u1 - u0) / 2, (u1 - u0) / 2, w0, w1)
    # The right end's: the men's numbers, two signs under them, one over.
    h, m0, m1, m2, m3 = V["men"]
    region("marketMen", 2 * h, m2 - m1 - 0.3, "main", px=16)
    region("marketMenOver", 2 * h, m3 - m2 - 0.3, "name", px=10)
    for reg in ("marketMenA", "marketMenB"):
        region(reg, h - 0.3, m1 - m0 - 0.2, "name", px=14)
    o, d = (-1, 0), -(R - 2.2)
    on_wall("marketMen", o, d, -h, h, m1 + 0.15, m2 - 0.15)
    on_wall("marketMenOver", o, d, -h, h, m2 + 0.15, m3)
    on_wall("marketMenA", o, d, -h, -0.2, m0, m1 - 0.2)
    on_wall("marketMenB", o, d, 0.2, h, m0, m1 - 0.2)
    # The four screens, a sign over and under each.
    h, *zs = V["side"]
    region("marketScreen", 2 * h, zs[3] - zs[2], "main", px=16)
    for reg in ("marketScreenOverA", "marketScreenOverB", "marketScreenOverC", "marketScreenOverD", "marketScreenUnderA", "marketScreenUnderB"):
        region(reg, 2 * h, 6.5, "name", px=12)
    for sx in (-1, 1):
        for sy in (-1, 1):
            t = (-sx * math.cos(math.radians(22.5)), -sy * math.sin(math.radians(22.5)))
            # (A: the one on the left, as each end is looked at.)
            k = "A" if sx * sy < 0 else "B"
            on_wall(f"marketScreenUnder{k}", t, -R + 1.0, -h, h, zs[0], zs[1])
            on_wall("marketScreen", t, -R + 1.0, -h, h, zs[2], zs[3])
            # (Over them the left end's two signs are others than the right's.)
            top = k if sx > 0 else {"A": "C", "B": "D"}[k]
            on_wall(f"marketScreenOver{top}", t, -R + 1.0, -h, h, zs[4], zs[5])
    # The sign over the right end's gate; those over the ways in upstairs.
    region("marketGate", 14.8, 2.9, "name", px=26)
    x = CX + 47.0 + 81.0
    SIDES.append((face([(x, CY + u, z) for u, z in ((-7.4, 13.7), (7.4, 13.7), (7.4, 16.6), (-7.4, 16.6))], "screen", (-1, 0, 0), uvs=WHOLE), "marketGate"))
    region("marketWay", 6.4, 1.6, "name", px=16)
    d = 83.85 - 17.5
    for kind, v in (("C", 17.0), ("C", 61.0), ("S", 46.7)):
        g = math.radians(v)
        x, y, nx, ny = (72.0 + (28.0 + d) * math.cos(g), 14.5 + (28.0 + d) * math.sin(g), math.cos(g), math.sin(g)) if kind == "C" else (v, 42.5 + d, 0.0, 1.0)
        for sx in (-1, 1):
            for sy in (-1, 1):
                o = (-sx * nx, -sy * ny)
                c = (CX + sx * x + o[0] * 0.18, CY + sy * y + o[1] * 0.18)
                SIDES.append((face([(c[0] + o[1] * u, c[1] - o[0] * u, z) for u, z in ((-3.2, 36.55), (3.2, 36.55), (3.2, 38.15), (-3.2, 38.15))], "screen", (*o, 0), uvs=WHOLE), "marketWay"))
    # (And over the ones downstairs along the sides.)
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 46.0, CY + sy * 57.2
            SIDES.append((face([(x - sy * u, y, z) for u, z in ((-3.2, 8.65), (3.2, 8.65), (3.2, 10.25), (-3.2, 10.25))], "screen", (0, -sy, 0), uvs=WHOLE), "marketWay"))
    return None, z0


# John Paul Jones Arena's own (STYLE=brim, 2017): four big screens a little bowed,
# leaning in at their feet, between them posts of screen narrower down; the score's
# ring under them and a wide lit one over them like a hat's brim, both square with
# bowed sides; a tray with a pale rim under each side, two screens in under it all
# tipped down at the seats across, a square one that faces the floor. Off five
# photos from its seats, their cameras solved from the court's lines, 2026-12-26.
BRIM = {
    # Half how wide, how far out its middle is at its foot and its top, their z,
    # how far back its two ends are.
    "main": (12.4, 16.1, 17.3, 36.4, 50.9, 1.35),
    # The score's ring and the brim: how far out a corner is, how far more a side's
    # middle; foot and top (the brim's: its lit part's).
    "band": (14.1, 2.3, 32.6, 33.1, 35.9),
    "brim": (17.0, 2.6, 51.6, 52.1, 55.3),
    # A tray: half how wide at its top and its foot, how far out they are, its foot.
    "tray": (8.6, 8.1, 14.6, 13.7, 30.3),
    # Those under it: half how wide; how far from the middle the top and the foot
    # are, their z.
    "inner": (7.2, 7.4, 12.3, 35.6, 29.6),
    "belly": (5.1, 35.7),
    "up": 81.0,
}


def build_brim():
    V = BRIM

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    K = 6  # (a side's pieces)

    def ring(c, bow, back=0.0):
        """A side's line, from its left corner to its right."""
        return [(u - back * (1 if u > 0 else -1 if u < 0 else 0) * (abs(u) == c), c - back + bow * (1 - (u / c) ** 2)) for u in (c * (2 * i / K - 1) for i in range(K + 1))]

    def side(o, line, z):
        return [at(o, u, d, z) for u, d in line]

    # ---- The two rings: a pale sill, the lit part, a dark edge on top.
    for key, reg, kind in (("band", "bar", "bar"), ("brim", "lower", "lower")):
        c, bow, z0, za, zb = V[key]
        line = ring(c, bow)
        run = [0.0]
        for p, q in zip(line, line[1:]):
            run.append(run[-1] + math.dist(p, q))
        deep = ring(c, bow, 1.2)
        for k, o in enumerate(WAYS):
            r = ("barEnd" if o[0] else "barLong") if reg == "bar" else reg
            region(r, run[-1], zb - za, kind)
            rows = {z: side(o, line, z) for z in (z0, za, zb, zb + 0.15)}
            for i in range(K):
                j = i + 1
                n = (*outward(rows[z0][i][:2], rows[z0][j][:2]), 0)
                if n[0] * o[0] + n[1] * o[1] < 0:
                    n = (-n[0], -n[1], 0)
                face([rows[z0][i], rows[z0][j], rows[za][j], rows[za][i]], "plate", n)
                SIDES.append((face([rows[za][i], rows[za][j], rows[zb][j], rows[zb][i]], "screen", n, uvs=[(run[i] / run[-1], 1), (run[j] / run[-1], 1), (run[j] / run[-1], 0), (run[i] / run[-1], 0)]), r))
                face([rows[zb][i], rows[zb][j], rows[zb + 0.15][j], rows[zb + 0.15][i]], "housing", n)
                if key == "band":
                    a, b = at(o, *deep[i], z0), at(o, *deep[j], z0)
                    face([rows[z0][i], rows[z0][j], b, a], "plate", (0, 0, -1))
                    face([a, b, (*b[:2], zb), (*a[:2], zb)], "housing", (-n[0], -n[1], 0))
                face([rows[zb + 0.15][i], rows[zb + 0.15][j], (CX, CY, zb + 0.15)], "deck", (0, 0, 1))
    # ---- The four, the posts between, the brim's pale underside down to them.
    half, d0, d1, z0, z1, drop = V["main"]
    bc, bb, bz = V["brim"][:3]
    ts = [2 * i / 4 - 1 for i in range(5)]
    front = lambda o, d, z: [at(o, half * t, d - drop * t * t, z) for t in ts]  # noqa: E731
    lean = lambda t: d0 + (d1 - d0) * t - drop - 0.1  # noqa: E731
    up = lambda t: z0 + (z1 - z0) * t  # noqa: E731
    q = math.sqrt(0.5)
    wide = (lean(1.0) - half) / q
    region("post", wide, z1 - z0, "main", px=30)
    foot, head = V["band"][4] + 0.15, bz
    for i, o in enumerate(WAYS):
        panel(front(o, d0, z0), front(o, d1, z1), "mainLong", o, lip=0.12, thick=0.6, behind="housing")
        n = WAYS[(i + 1) % 4]
        out = ((o[0] + n[0]) * q, (o[1] + n[1]) * q, -0.1)
        edge = lambda t: (at(o, half, lean(t), up(t)), at(n, -half, lean(t), up(t)))  # noqa: E731, B023
        rows = 5  # (in rows, or a picture on two triangles bends)
        for j in range(rows):
            t0, t1 = j / rows, (j + 1) / rows
            w0, w1 = ((lean(t) - half) / q / wide / 2 for t in (t0, t1))
            (a0, b0), (a1, b1) = edge(t0), edge(t1)
            SIDES.append((face([a0, b0, b1, a1], "screen", out, uvs=[(0.5 - w0, 1 - t0), (0.5 + w0, 1 - t0), (0.5 + w1, 1 - t1), (0.5 - w1, 1 - t1)]), "post"))
        # (Dark between them and the two rings.)
        for t, z, lo in ((0.0, foot, True), (1.0, head, False)):
            a, b = edge(t)
            line = front(o, d0 if lo else d1, up(t))
            for p, r in ((a, b), *zip(line, line[1:])):
                face([(*p[:2], z), (*r[:2], z), r, p], "bezel", (*out[:2], 0) if p is a else (*o, 0))
        under = [at(o, u, d, head) for u, d in ring(bc, bb)]
        inner = [(*p[:2], head) for p in front(o, d1, z1)]
        m = [(*at(o, half + (lean(1.0) - half) / 2 * s, (half + lean(1.0)) / 2, head)[:2], head) for s in (-1, 1)]
        m[0] = (*at(o, -(half + (lean(1.0) - half) / 2), (half + lean(1.0)) / 2, head)[:2], head)
        inner = [m[0], *inner, m[1]]
        for j in range(K):
            face([under[j], under[j + 1], inner[j + 1], inner[j]], "plate", (0, 0, -1))
    # ---- What is under it: dark, the trays, the two tipped down, the floor's.
    c = V["band"][0] - 1.2
    face([(CX + x * (c + 1), CY + y * (c + 1), V["band"][4] - 0.05) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))], "bezel", (0, 0, -1))
    a, b, e0, e1, zt = V["tray"]
    zs = V["band"][2]
    for o in WAYS:
        p = lambda *ps, o=o: [at(o, u, d, z) for u, d, z in ps]  # noqa: E731
        f = 0.35
        A, B_, C, D = (-a, e0, zs), (a, e0, zs), (b, e1, zt), (-b, e1, zt)
        i0 = [(-(b + (a - b) * 0.12) + f, e1 + 0.12 * (e0 - e1), zt + f), (b + (a - b) * 0.12 - f, e1 + 0.12 * (e0 - e1), zt + f), (a - f, e0 - 0.05, zs - 0.05), (-a + f, e0 - 0.05, zs - 0.05)]
        out = (*o, -0.4)
        face(p(*i0), "bezel", out)
        for loop in ((D, C, i0[1], i0[0]), (C, B_, i0[2], i0[1]), (A, D, i0[0], i0[3])):
            face(p(*loop), "plate", out)
        # (Its foot and its two fins, back in under the ring; its back.)
        k = 2.4
        face(p(D, C, (b, e1 - k, zt), (-b, e1 - k, zt)), "plate", (0, 0, -1))
        for w, w1, g in ((-a, -b, -1), (a, b, 1)):
            face(p((w, e0, zs), (w1, e1, zt), (w1, e1 - k, zt), (w, e1 - k - 1.0, zs)), "plate", (o[1] * g, -o[0] * g, 0))
        face(p((-a, e1 - k - 1.0, zs), (a, e1 - k - 1.0, zs), (b, e1 - k, zt), (-b, e1 - k, zt)), "housing", (-o[0], -o[1], -0.4))
    h, dt, df, zt, zf = V["inner"]
    region("mainEnd", 2 * h, math.hypot(df - dt, zt - zf), "main")
    for o in (w for w in WAYS if w[1]):
        # (Read from the other side of the floor.)
        o = (-o[0], -o[1])  # noqa: PLW2901
        out = (*o, -0.8)
        pts = lambda k, m: [at(o, u * m, d + k * 0.63, z + k * -0.78) for u, d, z in ((-h, -df, zf), (h, -df, zf), (h, -dt, zt), (-h, -dt, zt))]  # noqa: E731, B023
        SIDES.append((face(pts(0.05, 1.0), "screen", out, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "mainEnd"))
        fr, bk = pts(0.0, 1.03), pts(-0.8, 1.03)
        face(fr, "bezel", out)
        face(bk, "housing", (-out[0], -out[1], 0.8))
        for i in range(4):
            j = (i + 1) % 4
            mid = [(fr[i][k] + fr[j][k]) / 2 - sum(v[k] for v in fr) / 4 for k in range(3)]
            face([fr[i], fr[j], bk[j], bk[i]], "housing", tuple(mid))
    h, z = V["belly"]
    region("belly", 2 * h, 2 * h, "belly", px=20)
    square = lambda g: [(CX + x * g, CY + y * g) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731
    face([(*p, z) for p in square(h + 0.6)], "plate", (0, 0, -1))
    SIDES.append((face([(*p, z - 0.06) for p in square(h)], "screen", (0, 0, -1), uvs=[(0.5 + (x - CX) / (2 * h), 0.5 - (y - CY) / (2 * h)) for x, y in square(h)]), "belly"))
    # ---- What it hangs by.
    top = V["brim"][4] + 0.15
    truss(box_foot(20.0, 20.0), top + 0.1, 2.0, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 8.4, CY + sy * 8.4
            box((x - 0.6, y - 0.6, top + 2.1), (x + 0.6, y + 0.6, top + 3.7), "cabinet")
            rod((x, y, top + 3.7), (x, y, V["up"]), 0.09, "cable", 4)
    return None, V["tray"][4]


# The CHI Health Center in Omaha's (STYLE=pillow, 2025): one screen right round a
# square with very round corners and sides a little bowed, a hair narrower at its
# foot; open under, four more in there tipped down at the seats across; the
# building's name standing on top over each side. Off a photo from the floor
# behind a baseline, its camera solved with the end's wall screen (within a pixel),
# and three from the seats, 2026-12-26. What it hangs by: no photo.
PILLOW = {
    # (Half as wide at its foot and its top, the corners' radius, the bow; its z.)
    "ring": (13.5, 13.8, 7.6, 0.7, 34.2, 53.8),
    # (The four in it: how far off the middle their feet, their tops; half as wide;
    # their z.)
    "in": (10.7, 9.5, 7.6, 33.9, 38.9),
    # (The name: half as wide, as tall, its foot.)
    "name": (10.4, 3.1, 54.4),
    "up": 104.0,
}
# The Xfinity Center's in College Park (STYLE=bolster, 2024): the same kind, a square
# with straight sides - its makers' figures: four of about 21 ft round corners of
# nearly 4, 18 ft tall, 16.5 x 6 ft each of the four in under it. A band along its
# top, the score along its foot. How high it hangs and where those begin off a photo
# of 2025 whose camera is solved from the court's lines, 2026-12-26.
BOLSTER = {
    "ring": (12.95, 12.95, 2.6, 0.0, 34.8, 53.2),
    # (Up its face: from, to, its pictures on the sides and the ends or on each
    # side's halves, their kind.)
    "strips": [(34.8, 38.7, ("barLong", "barEnd"), "bar"), (38.7, 51.4, ("mainLong", "mainEnd"), "main"), (51.4, 53.2, ("teamAway", "teamHome"), "main")],
    "in": (10.6, 8.6, 8.25, 34.6, 40.2),
    "inPic": ("inner", "main"),
    "name": (5.85, 1.74, 53.8),
    "up": 86.0,
}
PILLOWS = {"pillow": PILLOW, "bolster": BOLSTER}


def pillow_foot(a, back=0.0, K=6, N=6):
    """Its outline, `back` in: each side from the middle of the corner on its left
    to the middle of the one on its right, K pieces to a corner, N to a side."""
    r, bow = PILLOWS[STYLE]["ring"][2:4]
    a, r = a - back, max(r - back, 0.02)
    out = []
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        side = [(-(a - r) - r * math.sin(t), a - r + r * math.cos(t)) for t in (math.radians(45 - 90 * i / K) for i in range(K // 2))]
        side += [((a - r) * t, a + bow * (1 - t * t)) for t in (-1 + 2 * i / N for i in range(N + 1))]
        side += [(a - r + r * math.sin(t), a - r + r * math.cos(t)) for t in (math.radians(90 * i / K) for i in range(1, K // 2))]
        out += [(CX + ox * o + oy * u, CY + oy * o - ox * u) for u, o in side]
    return out


def build_pillow():
    V = PILLOWS[STYLE]
    a0, a1, _, bow, z0, z1 = V["ring"]
    lo, hi = pillow_foot(a0), pillow_foot(a1)
    n = len(lo)
    m = n // 4
    for a, b, pics, kind in V.get("strips", [(z0, z1, ("mainLong", "mainEnd"), "main")]):
        # (A picture a side; or the teams' two, each half of every side.)
        skins = [pics[i // (m // 2) % 2] if pics[0] == "teamAway" else pics[i // m % 2] for i in range(n)]
        screens_of(hi, skins, b - a - 0.1, kind)
        level(lo, hi, a, b, skins, lip=0.05, cap_top=False, cap_bottom=False, seams=False)
    d0, d1, h, za, zb = V["in"]
    pic, pic_kind = V.get("inPic", ("barLong", "bar"))
    # Its lower edge, dark; the rim on top of it, the deck in that, sunk a little.
    edge = pillow_foot(a0, 0.5)
    rim, well = pillow_foot(a1, 0.1), pillow_foot(a1, 1.3)
    zr = z1 + 0.45
    for i in range(n):
        j = (i + 1) % n
        o = outward(lo[i], lo[j])
        q = lambda f, y, g, z: [(*f[i], y), (*f[j], y), (*g[j], z), (*g[i], z)]  # noqa: E731, B023
        face(q(lo, z0, edge, z0), "housing", (0, 0, -1))
        face(q(edge, z0, edge, zb + 0.1), "housing", (-o[0], -o[1], 0))
        face(q(rim, z1, rim, zr), "housing", (*o, 0))
        face(q(rim, zr, well, zr), "housing", (0, 0, 1))
        face(q(well, zr - 1.2, well, zr), "housing", (-o[0], -o[1], 0))
    face([(*p, zr - 1.2) for p in well], "deck", (0, 0, 1))
    # The black ceiling inside, the four hung round it.
    face([(*p, zb + 0.1) for p in edge], "bezel", (0, 0, -1))
    q = math.hypot(d0 - d1, zb - za)
    for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        at = lambda u, d, z, ox=ox, oy=oy: (CX + ox * d + oy * u, CY + oy * d - ox * u, z)  # noqa: E731
        t = 0.45
        # (Out behind it, square with its face.)
        bx, bz = t * (zb - za) / q, t * (d0 - d1) / q
        out = (-ox * (zb - za), -oy * (zb - za), -(d0 - d1))
        f = [at(h, d0, za), at(-h, d0, za), at(-h, d1, zb), at(h, d1, zb)]
        region(pic, 2 * h, q, pic_kind)
        g = 0.12
        k = [at(h - g, d0 - g * (d0 - d1) / q, za + g), at(-h + g, d0 - g * (d0 - d1) / q, za + g), at(-h + g, d1 + g * (d0 - d1) / q, zb - g), at(h - g, d1 + g * (d0 - d1) / q, zb - g)]
        SIDES.append((face(k, "screen", out, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), pic))
        for i in range(4):
            j = (i + 1) % 4
            face([f[i], f[j], k[j], k[i]], "bezel", out)
        b = [at(h, d0 + bx, za + bz), at(-h, d0 + bx, za + bz), at(-h, d1 + bx, zb + 0.1), at(h, d1 + bx, zb + 0.1)]
        face(b, "housing", tuple(-v for v in out))
        face([f[0], f[1], b[1], b[0]], "housing", (0, 0, -1))
        for i, j, s in ((0, 3, 1), (1, 2, -1)):
            face([f[i], f[j], b[j], b[i]], "housing", (oy * s, -ox * s, 0))
    # The name, on two thin bars over the rim.
    nw, nh, zn = V["name"]
    for o, reg in (((0, 1), "name"), ((0, -1), "name"), ((1, 0), "nameEnd"), ((-1, 0), "nameEnd")):
        region(reg, 2 * nw, nh, "name")
        line = lambda z, back=0.0, o=o: [(CX + o[0] * f + o[1] * u, CY + o[1] * f - o[0] * u, z) for u, f in ((nw * t, pillow_front(nw * t) - 0.35 - back) for t in (-1, -0.6, -0.2, 0.2, 0.6, 1))]  # noqa: E731
        letters(line(zn), line(zn + nh), reg, o)
        for z in (zn - 0.05, zn + nh * 0.3):
            p = line(z, 0.12)
            for v, w in zip(p, p[1:]):
                rod(v, w, 0.05, "housing", 4)
        for v in line(zr, 0.12):
            rod(v, (*v[:2], zn + nh * 0.3), 0.05, "housing", 4)
    truss(box_foot(20.0, 20.0), zr - 1.1, 1.6, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 8.4, CY + sy * 8.4
            box((x - 0.6, y - 0.6, zr + 0.5), (x + 0.6, y + 0.6, zr + 2.1), "cabinet")
            rod((x, y, zr + 2.1), (x, y, V["up"]), 0.09, "cable", 4)
    return None, z0


def pillow_front(u):
    """How far out its front's top is, u along it from the middle."""
    a, r, bow = PILLOWS[STYLE]["ring"][1:4]
    s = a - r
    return a + bow * (1 - (u / s) ** 2) if abs(u) <= s else a - r + math.sqrt(max(0.0, r * r - (abs(u) - s) ** 2))


# The Schottenstein Center's in Columbus (STYLE=convex, 2026): four big screens edge to
# edge, each bowed out, the score along their feet; under them a pale band, in at its
# middle between two ledges, the building's name standing on it in lit letters. Open
# underneath: a pale rim, a dark well up inside it, the school's mark under a grey
# ceiling, a screen on either long side facing down across the floor, black drapes in
# frames at the left end (the other's, nothing the photos show). And one over each of the upper corners, hung from a truss.
# Measured off two photos from a floor seat, their cameras solved to a pixel or two
# (2026-12-26); the corners' off TV pictures and the school's seat viewer.
CONVEX = {
    # (As a pillow's: half as wide at its foot and top, its corners' radius, how far each
    # side bows; its z.)
    "ring": (13.45, 13.45, 0.35, 1.87, 36.95, 54.45),
    "score": 2.9,
    # (The band, down from the screens: how far in, z.)
    "band": ((0.0, 36.85), (0.4, 36.3), (0.4, 35.0), (-0.15, 34.65), (-0.15, 34.4)),
    "rim": 0.52,
    "well": 36.15,
    # (The mark: half its square; the ceiling's z. The two screens: half as wide, how far
    # off the middle and how high their feet, their tops.)
    "mark": 5.9,
    "ceiling": 41.6,
    "under": (6.68, (13.2, 34.7), (10.9, 41.5)),
    # (The drapes: how far off the middle, foot, top, their frames' posts along them;
    # which of those the ceiling's bars run in from.)
    "drapes": (8.5, 35.75, 41.5, (-12.2, -6.8, -1.5, 4.0, 11.1), (-6.8, 4.0)),
    # (The letters: half their plate's width, its foot and top, how far off the screens'.)
    "name": (11.93, 34.48, 36.43, 0.34),
    # (The corners': the middle of each from the floor's, how wide, foot, top.)
    "corner": ((137.0, 90.0), 38.0, 77.2, 89.2),
    "up": 97.0,
}
PILLOWS["convex"] = CONVEX


def build_convex():
    a, _, _, _, z0, z1 = CONVEX["ring"]
    zm = z0 + CONVEX["score"]
    ring_ = lambda back: pillow_foot(a, back, N=8, K=2)  # noqa: E731
    foot = ring_(0.0)
    n = len(foot)
    m = n // 4
    for lo, hi, pics, kind in ((z0, zm, ("barLong", "barEnd"), "bar"), (zm, z1, ("mainLong", "mainEnd"), "main")):
        skins = [pics[i // m % 2] for i in range(n)]
        screens_of(foot, skins, hi - lo - 0.1, kind)
        level(foot, foot, lo, hi, skins, lip=0.05, cap_top=False, cap_bottom=False, seams=False)
    # ---- The band, the rim it ends in, the well; the rim on top, the deck sunk in that.
    band, zw, zc, zr = CONVEX["band"], CONVEX["well"], CONVEX["ceiling"], z1 + 0.4
    zb = band[-1][1]
    # (Its corners sharp.)
    N = 8
    sharp = lambda back: [(CX + ox * o + oy * u, CY + oy * o - ox * u) for ox, oy in ((0, 1), (1, 0), (0, -1), (-1, 0)) for t in (-1 + 2 * i / N for i in range(N)) for u, o in [((a - back) * t, a - back + CONVEX["ring"][3] * (1 - t * t))]]  # noqa: E731
    edge, well = sharp(CONVEX["rim"]), ring_(1.2)
    walls = [(sharp(d), z) for d, z in band]
    for i in range(n):
        j = (i + 1) % n
        o = outward(foot[i], foot[j])
        q = lambda f, y, g, z: [(*f[i], y), (*f[j], y), (*g[j], z), (*g[i], z)]  # noqa: E731, B023
        face(q(foot, band[0][1], foot, z0), "bezel", (*o, 0))
        face(q(foot, z1, foot, zr), "housing", (*o, 0))
        face(q(foot, zr, well, zr), "housing", (0, 0, 1))
        face(q(well, zr - 1.0, well, zr), "housing", (-o[0], -o[1], 0))
    for i in range(4 * N):
        j = (i + 1) % (4 * N)
        o = outward(edge[i], edge[j])
        q = lambda f, y, g, z: [(*f[i], y), (*f[j], y), (*g[j], z), (*g[i], z)]  # noqa: E731, B023
        for (f1, y1), (f0, y0), (d1, _), (d0, _) in zip(walls, walls[1:], band, band[1:]):
            face(q(f0, y0, f1, y1), "plate" if d1 == d0 > 0 else "truss", (*(c * (y1 - y0) for c in o), d1 - d0))
        face(q(walls[-1][0], zb, edge, zb), "truss", (0, 0, -1))
        face(q(edge, zb, edge, zw), "back", (-o[0], -o[1], 0))
        face(q(edge, zw, edge, zc), "bezel", (-o[0], -o[1], 0))
    face([(*p, zr - 1.0) for p in well], "deck", (0, 0, 1))
    face([(*p, zc) for p in edge], "back", (0, 0, -1))
    k, z = CONVEX["mark"], zc - 0.25
    region("crest", 2 * k, 2 * k, "belly")
    SIDES.append((face([(CX + k, CY - k, z), (CX - k, CY - k, z), (CX - k, CY + k, z), (CX + k, CY + k, z)], "letters", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "crest"))
    h, (d0, za), (d1, zt) = CONVEX["under"]
    for s in (-1, 1):
        row = lambda d, z, s=s: [(CX - u * s * h, CY + s * d, z) for u in (-1, 1)]  # noqa: E731
        panel(row(d0, za), row(d1, zt), "lower", (0, -s), lip=0.12, thick=0.35, behind="housing")
    # The drapes, their frames; the ceiling's bars, in from those.
    d, z2, z3, posts, bars = CONVEX["drapes"]
    at = lambda y, z, e=0.0: (CX - d + e, CY + y, z)  # noqa: E731
    wall = lambda y0, y1, za, zb, e, mat: face([at(y0, za, e), at(y1, za, e), at(y1, zb, e), at(y0, zb, e)], mat, (1, 0, 0))  # noqa: E731
    wall(posts[0], posts[-1], z2, z3, 0.0, "back")
    for y in posts:
        wall(y - 0.13, y + 0.13, z2, z3, 0.15, "bezel")
    for z in (z2, z3 - 0.3):
        wall(posts[0], posts[-1], z, z + 0.3, 0.12, "bezel")
    for y in bars:
        for ux, uy, w in ((1.0, 0.0, 8.0), (0.72, 0.69, 7.2), (0.72, -0.69, 7.2)):
            e = lambda t, v, ux=ux, uy=uy, y=y: at(y + uy * t + ux * v, zc - 0.12, ux * t - uy * v)  # noqa: E731
            face([e(0, -0.13), e(w, -0.13), e(w, 0.13), e(0, 0.13)], "bezel", (0, 0, -1))
    # ---- The name, its letters off the band.
    w, zf, zn, off = CONVEX["name"]
    steps = [i / 6 - 1 for i in range(13)]
    for o in WAYS:
        reg = "nameEnd" if o[0] else "name"
        region(reg, 2 * w, zn - zf, "bar")
        at = [((f := pillow_front(w * t) + off), w * t, t / 2 + 0.5) for t in steps]
        for (f0, u0, a0), (f1, u1, a1) in zip(at, at[1:]):
            q = lambda f, u, z, o=o: (CX + o[0] * f + o[1] * u, CY + o[1] * f - o[0] * u, z)  # noqa: E731
            SIDES.append((face([q(f0, u0, zf), q(f1, u1, zf), q(f1, u1, zn), q(f0, u0, zn)], "letters", (*o, 0), uvs=[(a0, 1), (a1, 1), (a1, 0), (a0, 0)]), reg))
    truss(box_foot(20.0, 20.0), zr + 0.1, 2.2, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 8.4, CY + sy * 8.4
            box((x - 0.6, y - 0.6, zr + 2.3), (x + 0.6, y + 0.6, zr + 4.2), "cabinet")
            rod((x, y, zr + 4.2), (x, y, CONVEX["up"]), 0.09, "cable", 4)
    # ---- Over the corners: one of what the ribbon shows, a truss along its top.
    (x, y), w, za, zt = CONVEX["corner"]
    c = math.sqrt(0.5)
    for sx in (-1, 1):
        for sy in (-1, 1):
            nx, ny = -sx * c, -sy * c
            at = lambda t, z, d=0.0: (CX + sx * x + ny * t * w / 2 + nx * d, CY + sy * y - nx * t * w / 2 + ny * d, z)  # noqa: E731, B023
            panel([at(-1, za), at(1, za)], [at(-1, zt), at(1, zt)], "doorWide", (nx, ny), lip=0.12, thick=1.0, behind="housing")
            for d in (-0.4, -2.4):
                for z in (zt + 0.4, zt + 2.8):
                    rod(at(-1, z, d), at(1, z, d), 0.12, "steel", 4)
            for i in range(8):
                rod(at(-1 + i / 4, zt + 0.4 + 2.4 * (i % 2), -0.4), at(-0.75 + i / 4, zt + 2.8 - 2.4 * (i % 2), -0.4), 0.08, "steel", 3)
            for t in (-0.7, 0.7):
                rod(at(t, zt + 2.8, -1.4), at(t, CONVEX["up"], -1.4), 0.09, "cable", 4)
    return None, zb


# Carver-Hawkeye Arena's, Iowa City (STYLE=facet, 2023): two big screens to the sides,
# two smaller to the ends, all leaning in at their feet, a painted badge of the home
# team's in each corner between them; the building's name in letters on the big ones, a
# drum under it all and a round mark as wide as it on its foot. And four long ones over
# the upper seats, hung from the roof's edge, a sign under the two along the sides.
# Its makers' sizes (26 x 14.6 ft, 16.5 x 9.5; 80 x 9.5 and 48 x 9.5), the rest off
# five photos, their cameras solved from the court's lines, 2026-12-26.
FACET = {
    # (Half as wide; how far out at its foot and its top; their z.)
    "side": (13.0, 7.55, 10.24, 29.07, 43.67),
    "end": (8.25, 17.83, 19.28, 31.9, 41.4),
    # (The score: a band along each one's top, so much of it.)
    "bar": 0.2,
    # (The badges' z; the box they are on.)
    "badge": (31.5, 41.0),
    "box": (30.6, 41.3),
    # (The name: half as wide, its foot, as tall.)
    "name": (7.1, 44.15, 1.3),
    # (The drum's radius; the mark's, its foot and head.)
    "drum": 5.75,
    "mark": (6.35, 27.0, 28.15),
    # (Over the seats: how far out, half as wide, foot and top. The signs under
    # them: half as wide, foot and top.)
    "far": ((103.0, 40.0, 52.3, 61.8), (120.0, 24.0, 49.6, 59.1)),
    "sign": (17.0, 49.1, 51.9),
    # (The one on the rail behind the left basket: how far out, its middle, half as
    # wide, foot and top.)
    "rail": (105.9, -0.7, 7.5, 10.6, 13.1),
    "up": 62.0,
}


def build_facet():
    V = FACET

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    def lit(o, reg, u0, u1, z0, z1, d0, d1=None, mat="screen", out=None):
        d1 = d0 if d1 is None else d1
        SIDES.append((face([at(o, u0, d0, z0), at(o, u1, d0, z0), at(o, u1, d1, z1), at(o, u0, d1, z1)], mat, out or (*o, 0), uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), reg))

    lip = 0.12
    for o in WAYS:
        h, d0, d1, z0, z1 = V["end"] if o[0] else V["side"]
        end = "End" if o[0] else "Long"
        lean = lambda z: d0 + (d1 - d0) * (z - z0) / (z1 - z0)  # noqa: E731, B023
        zb = z1 - (z1 - z0) * V["bar"]
        out = (*o, -(d1 - d0) / (z1 - z0))
        tall = math.hypot(d1 - d0, z1 - z0)
        region("main" + end, 2 * (h - lip), tall * (1 - V["bar"]) - lip, "main")
        region("bar" + end, 2 * (h - lip), tall * V["bar"] - lip, "bar")
        for reg, za, zc in (("main" + end, z0 + lip, zb), ("bar" + end, zb, z1 - lip)):
            lit(o, reg, lip - h, h - lip, za, zc, lean(za), lean(zc), out=out)
        # (Its frame, its case.)
        q = lambda u, z, back=0.0: at(o, u, lean(z) - back, z)  # noqa: E731, B023
        for a, b, za, zc in ((-h, h, z0, z0 + lip), (-h, h, z1 - lip, z1), (-h, lip - h, z0 + lip, z1 - lip), (h - lip, h, z0 + lip, z1 - lip)):
            face([q(a, za), q(b, za), q(b, zc), q(a, zc)], "housing", out)
        for z, w in ((z0, -1), (z1, 1)):
            face([q(-h, z), q(h, z), q(h, z, 0.9), q(-h, z, 0.9)], "housing", (0, 0, w))
        for s in (-1, 1):
            face([q(s * h, z0), q(s * h, z0, 0.9), q(s * h, z1, 0.9), q(s * h, z1)], "housing", (o[1] * s, -o[0] * s, 0))
        face([q(-h, z0, 0.9), q(h, z0, 0.9), q(h, z1, 0.9), q(-h, z1, 0.9)], "deck", tuple(-v for v in out))
    # ---- The box between them; its badges.
    (hs, s0, s1, sa, sb), (he, e0, e1, ea, eb) = V["side"], V["end"]
    ys = lambda z: s0 + (s1 - s0) * (z - sa) / (sb - sa) - 1.9  # noqa: E731
    xe = lambda z: e0 + (e1 - e0) * (z - ea) / (eb - ea) - 1.9  # noqa: E731
    ring = lambda z: [(CX + x, CY + y, z) for x, y in ((-hs, ys(z)), (hs, ys(z)), (xe(z), he), (xe(z), -he), (hs, -ys(z)), (-hs, -ys(z)), (-xe(z), -he), (-xe(z), he))]  # noqa: E731
    b0, b1 = V["box"]
    lo, hi = ring(b0), ring(b1)
    for i in range(8):
        j = (i + 1) % 8
        face([lo[i], lo[j], hi[j], hi[i]], "housing", (*outward(lo[i][:2], lo[j][:2]), 0))
    face(lo, "housing", (0, 0, -1))
    face(hi, "deck", (0, 0, 1))
    g0, g1 = V["badge"]
    region("badge", 5.3, g1 - g0, "main", px=26)
    for sx in (-1, 1):
        for sy in (-1, 1):
            c = lambda z, k: (CX + sx * (hs + 0.1 if k else xe(z) + 1.5), CY + sy * (ys(z) + 1.5 if k else he + 0.25), z)  # noqa: E731, B023
            # (Left to right as read from in front; in rows, it turns a little on
            # its way up.)
            l, r = (0, 1) if sx * sy < 0 else (1, 0)
            for i in range(3):
                za, zb = (g0 + (g1 - g0) * j / 3 for j in (i, i + 1))
                SIDES.append((face([c(za, l), c(za, r), c(zb, r), c(zb, l)], "paint", (0.3 * sx, sy, 0), uvs=[(0, 1 - i / 3), (1, 1 - i / 3), (1, 1 - (i + 1) / 3), (0, 1 - (i + 1) / 3)]), "badge"))
    # ---- The name on the big ones, what it stands on; the boxes on its top.
    nw, zn, nh = V["name"]
    region("name", 2 * nw, nh, "name")
    for s in (-1, 1):
        o = (0, s)
        d = s1 - 0.3
        letters([at(o, -nw, d, zn), at(o, nw, d, zn)], [at(o, -nw, d, zn + nh), at(o, nw, d, zn + nh)], "name", o)
        rod(at(o, -nw, d - 0.1, zn - 0.05), at(o, nw, d - 0.1, zn - 0.05), 0.06, "housing", 4)
        for t in (-0.8, -0.27, 0.27, 0.8):
            rod(at(o, nw * t, d - 0.1, sb), at(o, nw * t, d - 0.1, zn), 0.05, "housing", 4)
        for x in (-9.5, -3.2, 3.2, 9.5):
            box((CX + x - 1.6, CY + s * 4.2 - 1.2, b1), (CX + x + 1.6, CY + s * 4.2 + 1.2, b1 + 3.0), "cabinet")
        for x in (-11.5, 11.5):
            rod((CX + x, CY + s * 6.4, b1), (CX + x, CY + s * 6.4, V["up"]), 0.08, "cable", 4)
    # ---- The drum under it, the mark on its foot.
    N = 28
    turn = lambda r, z: [(CX + r * math.cos(2 * math.pi * k / N), CY + r * math.sin(2 * math.pi * k / N), z) for k in range(N)]  # noqa: E731
    r, m0, m1 = V["mark"]
    region("rim", 1.0, 1.0, "belly")
    a, b, c, d = turn(V["drum"], m1), turn(V["drum"], b0), turn(r, m0), turn(r, m1)
    for k in range(N):
        j = (k + 1) % N
        w = (*outward(a[k][:2], a[j][:2]), 0)
        face([a[k], a[j], b[j], b[k]], "housing", w)
        SIDES.append((face([c[k], c[j], d[j], d[k]], "paint", w, uvs=[(0, 1), (1, 1), (1, 0), (0, 0)]), "rim"))
    face(d, "housing", (0, 0, 1))
    region("badgeRound", 2 * r, 2 * r, "belly")
    # (Read from under it, its foot toward the near side.)
    SIDES.append((face(c, "paint", (0, 0, -1), uvs=[(0.5 - (x - CX) / (2 * r), 0.5 + (y - CY) / (2 * r)) for x, y, _ in c]), "badgeRound"))
    # ---- The four over the seats: the picture, a panel per team beside it, what the
    # ribbon shows at the long ones' ends.
    region("teamHome", 13.6, 9.2, "lower", px=20)
    region("teamAway", 13.6, 9.2, "lower", px=20)
    region("doorWide", 15.8, 9.2, "lower")
    for o in WAYS:
        d, h, z0, z1 = V["far"][1 if o[0] else 0]
        row = [("teamAway", -24.0, -10.3), ("mainLong", -10.3, 10.3), ("teamHome", 10.3, 24.0)]
        if not o[0]:
            row = [("doorWide", -40.0, -24.0), *row, ("doorWide", 24.0, 40.0)]
        for reg, u0, u1 in row:
            lit(o, reg, u0 + (0.12 if u0 == -h else 0.0), u1 - (0.12 if u1 == h else 0.0), z0 + 0.12, z1 - 0.12, -d, out=(*o, 0))
        q = lambda u, z, back=0.0: at(o, u, -d - back, z)  # noqa: E731, B023
        for u0, u1, za, zc in ((-h, h, z0 - 0.15, z0 + 0.12), (-h, h, z1 - 0.12, z1 + 0.15), (-h - 0.15, 0.12 - h, z0 - 0.15, z1 + 0.15), (h - 0.12, h + 0.15, z0 - 0.15, z1 + 0.15)):
            face([q(u0, za, -0.02), q(u1, za, -0.02), q(u1, zc, -0.02), q(u0, zc, -0.02)], "truss", (*o, 0))
        for z, w in ((z0 - 0.15, -1), (z1 + 0.15, 1)):
            face([q(-h, z), q(h, z), q(h, z, 1.4), q(-h, z, 1.4)], "housing", (0, 0, w))
        for s in (-1, 1):
            face([q(s * h, z0), q(s * h, z0, 1.4), q(s * h, z1, 1.4), q(s * h, z1)], "housing", (o[1] * s, -o[0] * s, 0))
        face([q(-h, z0, 1.4), q(h, z0, 1.4), q(h, z1, 1.4), q(-h, z1, 1.4)], "back", (-o[0], -o[1], 0))
        if not o[0]:
            # (The sign under it.)
            w, za, zc = V["sign"]
            region("nameEnd", 2 * w, zc - za, "name", px=20)
            lit(o, "nameEnd", -w, w, za, zc, -d, mat="paint")
            face([q(-w, za, 0.2), q(w, za, 0.2), q(w, zc, 0.2), q(-w, zc, 0.2)], "housing", (-o[0], -o[1], 0))
    d, m, w, za, zc = V["rail"]
    o = (1, 0)
    face([at(o, u, -d - 0.05, z) for u, z in ((m - w, za), (m + w, za), (m + w, zc), (m - w, zc))], "housing", (*o, 0))
    lit(o, "nameEnd", m - w, m + w, za + 0.55, zc - 0.55, -d, mat="paint")
    return None, V["mark"][1]


# Matthew Knight Arena's, Eugene (STYLE=hollow, 2011): four screens leaning in at their
# feet round an open middle, where two of the school's O stand through each other, one
# along the floor and one across it, a third lies flat under it all; a lit ring round
# the top, a black band under that, another with the building's name in lights under
# each screen, the score on a ring under that. And one over each corner of the stands,
# turned to the middle. Its sizes off six photos, their cameras solved from the court's
# and the stands' lines; how high it hangs in games off two of a game (2026-12-26).
HOLLOW = {
    "lift": 8.6,
    # (Round ones: radius, foot, top.)
    "ring": (18.4, 51.4, 55.1),
    "band": (16.8, 48.4, 51.4),
    "name": (13.0, 31.1, 33.8),
    "low": (10.65, 27.4, 31.3),
    # (Half as wide; how far out at its foot and its top; their z.)
    "main": (10.0, 13.8, 15.5, 34.0, 46.65),
    # (The upright O's: half as wide, their foot and top; so of their hole; how thick.)
    "o": (12.9, 31.3, 49.5, 4.4, 33.4, 47.7, 1.8),
    # (The flat one: half as long, half as wide; so of its hole.)
    "flat": (8.5, 6.4, 4.3, 5.1),
    # (The name's letters: half as far round, foot and top.)
    "sign": (7.4, 31.65, 33.25),
    # (Over the corners: each its middle, half as wide, foot and top; the way it
    # faces, in degrees off the end's.)
    "corners": (((-90.1, 64.6), 14.65, 67.05, 77.35), ((81.3, 65.4), 14.65, 67.05, 77.35)),
    "turn": 41.0,
    "up": 80.0,
}


def build_hollow():
    V = HOLLOW
    up = V["lift"]
    N = 48
    turn = lambda r, z, k: (CX + r * math.sin(2 * math.pi * k / N), CY + r * math.cos(2 * math.pi * k / N), z + up)  # noqa: E731
    way = lambda k: (math.sin(2 * math.pi * k / N), math.cos(2 * math.pi * k / N), 0.0)  # noqa: E731

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z + up)

    def tube(r0, z0, r1, z1, mat, out, step=1):
        for k in range(0, N, step):
            w = way(k + step / 2)
            face([turn(r0, z0, k), turn(r0, z0, k + step), turn(r1, z1, k + step), turn(r1, z1, k)], mat, (w[0] * out[0], w[1] * out[0], out[1]))

    def lit(reg, r, z0, z1, around, kind):
        # Its picture `around` times round it, the first one's middle to the near side.
        m = N // around
        region(reg, 2 * math.pi * r / around, z1 - z0, kind)
        for k in range(N):
            a = k - m / 2
            u0 = (k % m) / m
            SIDES.append((face([turn(r, z0, a), turn(r, z0, a + 1), turn(r, z1, a + 1), turn(r, z1, a)], "screen", way(a + 0.5), uvs=[(u0, 1), (u0 + 1 / m, 1), (u0 + 1 / m, 0), (u0, 0)]), reg))

    # ---- The ring round its top, the band under that.
    r, z0, z1 = V["ring"]
    lit("doorWide", r, z0, z1, 4, "lower")
    tube(r, z0 - 0.15, r, z0, "housing", (1, 0), 2)
    tube(r, z1, r, z1 + 0.15, "housing", (1, 0), 2)
    b, b0, b1 = V["band"]
    tube(r, z0 - 0.15, b, z0 - 0.15, "housing", (0, -1), 2)
    tube(r, z1 + 0.15, r - 1.0, z1 + 0.15, "housing", (0, 1), 2)
    tube(r - 1.0, z1 + 0.15, r - 1.0, b1, "housing", (-1, 0), 4)
    tube(b, b0, b, b1, "housing", (1, 0))
    face([turn(b, b0, k) for k in range(0, N, 2)], "housing", (0, 0, -1))
    face([turn(r - 1.0, b1, k) for k in range(0, N, 4)], "deck", (0, 0, 1))
    # ---- The screens.
    h, d0, d1, z0, z1 = V["main"]
    for o in WAYS:
        panel([at(o, -h, d0, z0), at(o, h, d0, z0)], [at(o, -h, d1, z1), at(o, h, d1, z1)], "mainEnd" if o[0] else "mainLong", o, lip=0.2, thick=1.3, behind="housing")
        for u in (-6.0, 6.0):
            rod(at(o, u, d0 - 1.2, z0 + 1.0), at(o, u, 10.6, V["name"][2]), 0.25, "housing", 4)
            rod(at(o, u, d1 - 1.2, z1 - 0.5), at(o, u, d1 - 1.6, b0), 0.25, "housing", 4)
    # ---- The O's: metal in the school's light, thicker at the sides than at the head.
    w, za, zb, hw, ha, hb, t = V["o"]
    M = 28
    power = lambda v, e: math.copysign(abs(v) ** e, v)  # noqa: E731
    oval = lambda a, c, e, k, n=M: (a * power(math.cos(2 * math.pi * k / n), e), c * power(math.sin(2 * math.pi * k / n), e))  # noqa: E731
    region("sheen", 2.0, zb - za, "main", px=12)
    for o in ((0, 1), (1, 0)):
        for k in range(M):
            out_ = [oval(w, (zb - za) / 2, 1.0, i) for i in (k, k + 1)]
            in_ = [oval(hw, (hb - ha) / 2, 0.8, i) for i in (k, k + 1)]
            zo, zi = (za + zb) / 2, (ha + hb) / 2
            vat = lambda z: (zb - z) / (zb - za)  # noqa: E731
            p = lambda q, m, d, o=o: at(o, q[0], d, m + q[1])  # noqa: E731
            for s in (-1, 1):
                pts = [p(out_[0], zo, s * t / 2), p(out_[1], zo, s * t / 2), p(in_[1], zi, s * t / 2), p(in_[0], zi, s * t / 2)]
                SIDES.append((face(pts, "paint", (o[0] * s, o[1] * s, 0), uvs=[(0.0, vat(zo + out_[0][1])), (0.0, vat(zo + out_[1][1])), (0.45, vat(zi + in_[1][1])), (0.45, vat(zi + in_[0][1]))]), "sheen"))
            for (q0, q1), m, s in ((out_, zo, 1), (in_, zi, -1)):
                n = ((q0[0] + q1[0]) / 2 * s, (q0[1] + q1[1]) / 2 * s)
                SIDES.append((face([p(q0, m, -t / 2), p(q1, m, -t / 2), p(q1, m, t / 2), p(q0, m, t / 2)], "paint", (o[1] * n[0], -o[0] * n[0], n[1]), uvs=[(0.55, vat(m + q0[1])), (0.55, vat(m + q1[1])), (1.0, vat(m + q1[1])), (1.0, vat(m + q0[1]))]), "sheen"))
    rod((CX, CY, V["low"][1] + 1.0 + up), (CX, CY, b0 + up), 0.45, "housing", 6)
    # ---- The name's band, its letters in lights off it.
    r, z0, z1 = V["name"]
    tube(r, z0, r, z1, "housing", (1, 0))
    tube(r, z0, r - 2.6, z0, "housing", (0, -1), 2)
    tube(r, z1, r - 2.6, z1, "housing", (0, 1), 2)
    tube(r - 2.6, z0, r - 2.6, z1, "housing", (-1, 0), 4)
    half, za, zb = V["sign"]
    a = half / r
    n = 10
    region("name", 2 * half, zb - za, "name")
    for o in WAYS:
        mid = math.atan2(o[0], o[1])
        for k in range(n):
            q = [mid - a + 2 * a * i / n for i in (k, k + 1)]
            pt = lambda f, z: (CX + (r + 0.18) * math.sin(f), CY + (r + 0.18) * math.cos(f), z + up)  # noqa: E731
            SIDES.append((face([pt(q[0], za), pt(q[1], za), pt(q[1], zb), pt(q[0], zb)], "letters", (*o, 0), uvs=[(k / n, 1), ((k + 1) / n, 1), ((k + 1) / n, 0), (k / n, 0)]), "name"))
    # ---- The score's ring under it, the flat O on its foot.
    r, z0, z1 = V["low"]
    lit("barLong", r, z0, z1, 4, "bar")
    tube(r, z1, r, z1 + 0.12, "housing", (1, 0), 2)
    tube(r, z1 + 0.12, r - 1.6, z1 + 0.12, "housing", (0, 1), 2)
    tube(r - 1.6, z0, r - 1.6, z1 + 0.12, "housing", (-1, 0), 4)
    tube(r, z0 - 0.15, r, z0, "housing", (1, 0), 2)
    a, c, ha, hc = V["flat"]
    zf = z0 - 0.15
    region("glow", 1.0, 1.0, "belly")
    for k in range(M):
        q = lambda e, i, z: (CX + e[0], CY + e[1], z + up)  # noqa: E731, ARG005
        o0, o1 = (oval(a, c, 0.86, i) for i in (k, k + 1))
        i0, i1 = (oval(ha, hc, 0.7, i) for i in (k, k + 1))
        SIDES.append((face([q(o0, 0, zf - 0.05), q(o1, 0, zf - 0.05), q(i1, 0, zf - 0.05), q(i0, 0, zf - 0.05)], "screen", (0, 0, -1), uvs=[(0.3, 0.3), (0.7, 0.3), (0.7, 0.7), (0.3, 0.7)]), "glow"))
        # (Black from it out to the ring's foot.)
        e = [(math.cos(2 * math.pi * i / M) * r, math.sin(2 * math.pi * i / M) * r) for i in (k, k + 1)]
        face([q(e[0], 0, zf), q(e[1], 0, zf), q(o1, 0, zf), q(o0, 0, zf)], "housing", (0, 0, -1))
        m = ((i0[0] + i1[0]) / 2, (i0[1] + i1[1]) / 2)
        SIDES.append((face([q(i0, 0, zf - 0.05), q(i1, 0, zf - 0.05), q(i1, 0, z1 + 0.1), q(i0, 0, z1 + 0.1)], "paint", (-m[0], -m[1], 0), uvs=[(0.55, 1.0), (0.55, 1.0), (1.0, 0.8), (1.0, 0.8)]), "sheen"))
    # ---- What it hangs by.
    truss(box_foot(17.0, 17.0), V["ring"][1] + up + 0.4, 2.2, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.5, CY + sy * 7.5
            box((x - 0.6, y - 0.6, V["ring"][1] + up + 2.6), (x + 0.6, y + 0.6, V["ring"][2] + up + 1.2), "cabinet")
            rod((x, y, V["ring"][2] + up + 1.2), (x, y, V["up"]), 0.09, "cable", 4)
    # ---- Over the corners.
    f = math.radians(V["turn"])
    for (x, y), h, z0, z1 in V["corners"]:
        for sy in (-1, 1):
            nx, ny = -math.copysign(math.cos(f), x), -sy * math.sin(f)
            c = lambda u, z, back=0.0: (CX + x + ny * u - nx * back, CY + sy * y - nx * u - ny * back, z)  # noqa: E731, B023
            panel([c(-h, z0), c(h, z0)], [c(-h, z1), c(h, z1)], "scorePanel", (nx, ny), lip=0.12, thick=1.2, behind="housing")
            for u in (-0.7 * h, 0.7 * h):
                rod(c(u, z1, 0.6), c(u, V["up"], 0.6), 0.1, "cable", 4)
    return None, zf + up


# The O'Connell Center's (STYLE=hopper, 2016): a square box of the score, under it,
# a gap between, four screens leaning in at their feet, flat dark corners between
# them that narrow downward, a round lit ring under that; the building's name in
# letters standing round the box's top. Its makers' sizes (screens 17.7 x 10.1 ft,
# the score's 22 x 4.7, the ring 18 ft across and 1.6 tall); how high it hangs off
# twenty photos from the seats, its corners off one of it before it went up, let
# down to the floor, 2026-12-26.
HOPPER = {
    # (Half as wide; its foot and its top.)
    "band": (11.03, 42.1, 46.85),
    # (Half as wide; how far out at its foot and its top; their z.)
    "main": (8.95, 9.5, 10.55, 31.9, 41.95),
    # (How far out; foot and top.)
    "ring": (9.03, 30.0, 31.6),
    # (The name: half as wide, as tall, its foot.)
    "name": (10.0, 2.05, 47.05),
    "up": 75.0,
}


def build_hopper():
    h, d0, d1, z0, z1 = HOPPER["main"]
    r, ra, rb = HOPPER["ring"]
    c, ba, bb = HOPPER["band"]
    square = lambda g, z: [(CX + x * g, CY + y * g, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731

    def at(o, u, d, z):
        """u to the right as read from in front of the side facing o, d out."""
        return (CX + o[0] * d + o[1] * u, CY + o[1] * d - o[0] * u, z)

    for i, o in enumerate(WAYS):
        n = WAYS[(i + 1) % 4]
        # ---- The score's.
        region("barEnd" if o[0] else "barLong", 2 * c - 0.2, bb - ba - 0.2, "bar")
        e = c - 0.03  # (Its frame's sides just in behind the next one's front.)
        panel([at(o, -e, c, ba), at(o, e, c, ba)], [at(o, -e, c, bb), at(o, e, c, bb)], "barEnd" if o[0] else "barLong", o, lip=0.1, thick=0.4, behind="housing")
        # ---- The picture under it; the corner on its right.
        panel([at(o, -h, d0, z0), at(o, h, d0, z0)], [at(o, -h, d1, z1), at(o, h, d1, z1)], "mainEnd" if o[0] else "mainLong", o, lip=0.1, thick=0.4, behind="housing")
        face([at(o, h, d0, z0), at(n, -h, d0, z0), at(n, -h, d1, z1), at(o, h, d1, z1)], "housing", (o[0] + n[0], o[1] + n[1], -0.15))
    # ---- The box's foot and top, the dark gap, the lower one's top and foot.
    face(square(c, ba), "housing", (0, 0, -1))
    face(square(c - 0.5, bb), "deck", (0, 0, 1))
    g = 8.4
    for a, b in zip(square(g, z1 - 0.6), [*square(g, z1 - 0.6)[1:], square(g, 0)[0]]):
        face([a, (*b[:2], z1 - 0.6), (*b[:2], ba), (*a[:2], ba)], "bezel", (*outward(a[:2], b[:2]), 0))
    eight = lambda d, z: [p for i, o in enumerate(WAYS) for p in (at(o, -h, d, z), at(o, h, d, z))]  # noqa: E731
    face(eight(d1, z1), "housing", (0, 0, 1))
    face(eight(d0, z0), "housing", (0, 0, -1))
    # ---- The ring: one lit band right round it.
    N = 32
    turn = lambda k, q, z: (CX + q * math.sin(2 * math.pi * k / N), CY + q * math.cos(2 * math.pi * k / N), z)  # noqa: E731
    m = N // 4
    region("lower", 2 * math.pi * r / 4, rb - ra, "lower")
    for k in range(N):
        a, b = k - m / 2, k + 1 - m / 2
        o = (math.sin(2 * math.pi * (a + 0.5) / N), math.cos(2 * math.pi * (a + 0.5) / N), 0)
        u0, u1 = (k % m) / m, (k % m + 1) / m
        SIDES.append((face([turn(a, r, ra), turn(b, r, ra), turn(b, r, rb), turn(a, r, rb)], "screen", o, uvs=[(u0, 1), (u1, 1), (u1, 0), (u0, 0)]), "lower"))
        for za, zb, q in ((ra - 0.12, ra, r), (rb, z0, r - 0.1)):
            face([turn(a, q, za), turn(b, q, za), turn(b, q, zb), turn(a, q, zb)], "housing", o)
    face([turn(k, r, ra - 0.12) for k in range(N)], "housing", (0, 0, -1))
    # ---- The name, round its top.
    nw, nh, zn = HOPPER["name"]
    for o in WAYS:
        reg = "nameEnd" if o[0] else "name"
        region(reg, 2 * nw, nh, "name")
        letters([at(o, -nw, c - 0.3, zn), at(o, nw, c - 0.3, zn)], [at(o, -nw, c - 0.3, zn + nh), at(o, nw, c - 0.3, zn + nh)], reg, o)
        rod(at(o, -nw, c - 0.42, zn), at(o, nw, c - 0.42, zn), 0.06, "housing", 4)
    # ---- What it hangs by.
    truss(box_foot(15.0, 15.0), bb + 0.05, 1.6, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 5.9, CY + sy * 5.9
            box((x - 0.5, y - 0.5, bb + 0.05), (x + 0.5, y + 0.5, bb + 2.2), "cabinet")
            rod((x, y, bb + 2.2), (x, y, HOPPER["up"]), 0.08, "cable", 4)
    return None, ra - 0.12


# Hinkle Fieldhouse's (STYLE=cameo, 2025): one screen right round a box with round
# corners, four pictures side by side, the score along their feet; a dark cap set back on
# it with the building's name on each side; under it a line of light in the team's color
# round its edge, the team's mark in the middle; a long one over the way in at either
# side of the hall. Its makers' sizes (24'7" and 18'10" by 14 ft; 19 by 3); where they
# hang off photos whose cameras are solved, 2026-12-31.
CAMEO = {
    # (Half as long, as wide; its corners' radius; its foot, the pictures' and its top.)
    "ring": (13.0, 10.1, 3.4, 27.6, 30.2, 41.6),
    # (How far back, how high.)
    "cap": (0.7, 43.9),
    # (The name: half as wide, on the long sides and the ends; its foot, how tall.)
    "name": (6.0, 5.2, 42.05, 1.35),
    # (Under it: how far in the light is, how wide; half how big the mark is.)
    "light": (1.3, 0.45),
    "mark": 5.2,
    # (Over the ways in: how far out, half how wide, foot and top.)
    "way": (137.4, 9.6, 32.3, 35.4),
    "up": 72.0,
}


def cameo_foot(back=0.0, K=4):
    """Its outline, `back` in from it: each side from the middle of the corner on
    its left to the middle of the one on its right."""
    a, b, r = CAMEO["ring"][:3]
    a, b, r = a - back, b - back, max(0.6, r - back)
    out = []
    for ox, oy in WAYS:
        d, h = (b, a) if oy else (a, b)
        at = lambda u, o: out.append((CX + ox * o + oy * u, CY + oy * o - ox * u))  # noqa: B023, E731
        for i in range(K):
            t = math.radians(45 * (1 - i / K))
            at(-h + r - r * math.sin(t), d - r + r * math.cos(t))
        at(-h + r, d)
        at(h - r, d)
        for i in range(1, K):
            t = math.radians(45 * i / K)
            at(h - r + r * math.sin(t), d - r + r * math.cos(t))
    return out, len(out) // 4


def build_cameo():
    a, b, _, z0, zm, z1 = CAMEO["ring"]
    ring, m = cameo_foot()
    n = len(ring)
    ends = [WAYS[i // m][0] != 0 for i in range(n)]
    for kind, za, zb in (("main", zm, z1), ("bar", z0, zm)):
        skins = [f"{kind}{'End' if e else 'Long'}" for e in ends]
        screens_of(ring, skins, zb - za - 0.08, kind)
        level(ring, ring, za, zb, skins, lip=0.04, cap_top=False, cap_bottom=False)
    # ---- The cap.
    back, zc = CAMEO["cap"]
    cap = cameo_foot(back)[0]
    for i in range(n):
        j = (i + 1) % n
        o = (*outward(ring[i], ring[j]), 0)
        face([(*ring[i], z1), (*ring[j], z1), (*cap[j], z1), (*cap[i], z1)], "housing", (0, 0, 1))
        face([(*cap[i], z1), (*cap[j], z1), (*cap[j], zc), (*cap[i], zc)], "housing", o)
    face([(*p, zc) for p in cap], "deck", (0, 0, 1))
    nl, ne, zn, nh = CAMEO["name"]
    for o in WAYS:
        d, w, reg = (a, ne, "nameEnd") if o[0] else (b, nl, "name")
        at = lambda u, z: (CX + o[0] * (d - back + 0.06) + o[1] * u, CY + o[1] * (d - back + 0.06) - o[0] * u, z)  # noqa: B023, E731
        region(reg, 2 * w, nh, "name")
        letters([at(-w, zn), at(w, zn)], [at(-w, zn + nh), at(w, zn + nh)], reg, o)
    # ---- Under it: dark, the light round its edge, the mark.
    in_, wide = CAMEO["light"]
    l0, l1 = cameo_foot(in_)[0], cameo_foot(in_ + wide)[0]
    region("neon", 1.0, 1.0, "belly")
    for i in range(n):
        j = (i + 1) % n
        q = lambda f, g: [(*f[i], z0), (*f[j], z0), (*g[j], z0), (*g[i], z0)]  # noqa: B023, E731
        face(q(ring, l0), "housing", (0, 0, -1))
        SIDES.append((face(q(l0, l1), "screen", (0, 0, -1), uvs=[(0.3, 0.3), (0.7, 0.3), (0.7, 0.7), (0.3, 0.7)]), "neon"))
    face([(*p, z0) for p in l1], "housing", (0, 0, -1))
    c = CAMEO["mark"]
    region("crest", 2 * c, 2 * c, "belly")
    P = lambda sx, sy: (CX + sx * c, CY + sy * c, z0 - 0.06)  # noqa: E731
    SIDES.append((face([P(-1, 1), P(1, 1), P(1, -1), P(-1, -1)], "letters", (0, 0, -1), uvs=[(0, 0), (1, 0), (1, 1), (0, 1)]), "crest"))
    # ---- What it hangs by.
    truss(box_foot(17.0, 11.0), zc + 0.05, 1.8, "steel")
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = CX + sx * 7.6, CY + sy * 4.6
            box((x - 0.5, y - 0.5, zc + 1.9), (x + 0.5, y + 0.5, zc + 3.6), "cabinet")
            rod((x, y, zc + 3.6), (x, y, CAMEO["up"]), 0.08, "cable", 4)
    # ---- Over the ways in.
    d, h, za, zb = CAMEO["way"]
    for s in (-1, 1):
        at = lambda u, z: (CX - s * u, CY + s * d, z)  # noqa: B023, E731
        region("doorWide", 2 * h - 0.2, zb - za - 0.2, "lower")
        panel([at(-h, za), at(h, za)], [at(-h, zb), at(h, zb)], "doorWide", (0, -s), lip=0.1, thick=0.5, behind="housing")
    return None, z0


# THE SUMMIT, Houston (1975), the Compaq Center from 1998: no board over the floor.
# One of lamps hangs at either end over the lower rows, the score in its upper half,
# lines of lamps in its lower one, a pale strip along its foot; three screens before
# it over it later (seen from the late 1980s on); then signs and a small score along
# the far side's front, one set seen in 1998, another from 1999 on, with a sign over
# the right end's gate and a ring of lights over the middle. Measured (2026-12-26) in
# the hall's photo of about 2000 and stills of 1996 and 1998, their cameras solved.
#   Feet: from the middle, z up.
SUMMIT = {
    # How far out, half how wide, its foot, its middle, its head.
    "end": (156.0, 17.5, 60.0, 63.8, 67.6),
    # How far out; each its middle, half its width, foot and head.
    "screens": (140.0, ((-20.5, 6.5, 66.0, 77.5), (0.0, 10.0, 64.5, 79.0), (20.5, 6.5, 66.0, 77.5))),
    "up": 82.0,
    # The long sides' fronts: how far out, their foot and head, their signs left to
    # right, the same for either side's own viewers.
    "front": (93.3, 30.9, 34.1),
    "signs98": ((-48.2, -39.2, "summitRed"), (-37.6, -28.0, "summitTeam"), (-26.4, -6.3, "summitBlue"), (-6.0, 6.0, "summitBlock"), (6.3, 26.8, "summitStripA"), (27.6, 37.5, "summitTeam"), (39.0, 48.0, "summitDim")),
    "signs99": ((-55.0, -46.0, "summitRed"), (-45.0, -35.0, "summitTeam"), (-32.7, -13.7, "summitStripA"), (-13.5, 14.5, "summitZone"), (15.0, 34.5, "summitStripB"), (35.0, 45.0, "summitTeam")),
}


# The loudspeakers over the middle (photos of 1990 and 1994): a cage of twelve sides,
# two boxes one over the other in most, horns under it turned down and out.
def speaker_cage(up):
    R, N, z0, z1 = 16.6, 12, 54.6, 63.0
    at = lambda i, r=R: (CX + r * math.cos(2 * math.pi * (i + 0.5) / N), CY + r * math.sin(2 * math.pi * (i + 0.5) / N))  # noqa: E731
    for i in range(N):
        (ax, ay), (bx, by) = at(i), at(i + 1)
        for z in (z0, z1):
            rod((ax, ay, z), (bx, by, z), 0.2, "steel", 4)
        rod((ax, ay, z0), (ax, ay, z1), 0.13, "steel", 4)
        a = 2 * math.pi * (i + 1) / N
        n, t = (math.cos(a), math.sin(a)), (-math.sin(a), math.cos(a))
        f = lambda r, w, z: (CX + n[0] * r + t[0] * w, CY + n[1] * r + t[1] * w, z)  # noqa: E731, B023

        def box(w, foot, head, r0, r1, deep=2.6):
            # Its front from r0 out at its foot to r1 at its head, a pale rim round it.
            q = lambda u, k, e=0.0: f(r0 + (r1 - r0) * k + e, u * w, foot + (head - foot) * k)  # noqa: E731
            face([q(-1, 0), q(1, 0), q(1, 1), q(-1, 1)], "steel", (*n, 0.4 * (r0 - r1)))  # noqa: B023
            face([q(-0.8, 0.12, 0.06), q(0.8, 0.12, 0.06), q(0.8, 0.88, 0.06), q(-0.8, 0.88, 0.06)], "grille", (*n, 0.4 * (r0 - r1)))  # noqa: B023
            for u in (-1, 1):
                face([q(u, 0), q(u, 1), q(u, 1, -deep), q(u, 0, -deep)], "cabinet", (t[0] * u, t[1] * u, 0))  # noqa: B023
            face([q(-1, 0), q(1, 0), q(1, 0, -deep), q(-1, 0, -deep)], "cabinet", (0, 0, -1))
            face([q(-1, 1), q(1, 1), q(1, 1, -deep), q(-1, 1, -deep)], "cabinet", (0, 0, 1))

        if i % 3 != 2:
            box(2.0, 59.6, 62.7, 15.6, 15.6)
            box(2.0, 55.0, 59.2, 15.2, 15.6)
        else:
            box(2.2, 58.6, 62.2, 15.6, 15.6)
        if i % 3 != 1:
            box(1.9, 51.2, 54.0, 14.2, 16.2)
    for i in range(4):
        x, y = at(3 * i)
        rod((x, y, z1), (x, y, up), 0.12, "cable", 4)


def build_summit():
    V = SUMMIT
    late = STYLE == "compaqVideo"

    def case(o, d, a, b, z0, z1, deep):
        q = lambda u, z, e=0.0: out_at(o, d + e, u, z)  # noqa: E731
        face([q(a, z0), q(b, z0), q(b, z1), q(a, z1)], "bezel", (*o, 0))
        face([q(a, z0, -deep), q(b, z0, -deep), q(b, z1, -deep), q(a, z1, -deep)], "housing", (-o[0], -o[1], 0))
        for u, w in ((a, -1), (b, 1)):
            face([q(u, z0), q(u, z1), q(u, z1, -deep), q(u, z0, -deep)], "housing", (o[1] * w, -o[0] * w, 0))
        for z, up in ((z0, -1), (z1, 1)):
            face([q(a, z), q(b, z), q(b, z, -deep), q(a, z, -deep)], "housing", (0, 0, up))

    def show(reg, o, d, a, b, z0, z1):
        picture(reg, o, (d, (b - a) / 2, z0), (d, (b - a) / 2, z1), proud=0.05) if a + b == 0 else SIDES.append((face([out_at(o, d + 0.05, u, z) for u, z in ((a, z0), (b, z0), (b, z1), (a, z1))], "screen", (*o, 0), uvs=WHOLE), reg))

    d, h, z0, _, z1 = V["end"]
    region("summitEnd", 2 * h, z1 - z0, "main", px=26)
    ds, screens = V["screens"]
    if STYLE != "summitLamps":
        region("summitScreen", 20.0, 14.5, "main", px=16)
        region("summitSlideA", 13.0, 11.5, "name", px=12)
        region("summitSlideB", 13.0, 11.5, "name", px=12)
    for o in ((1, 0), (-1, 0)):
        case(o, -d, -h - 0.3, h + 0.3, z0 - 0.3, z1 + 0.3, 2.6)
        show("summitEnd", o, -d, -h, h, z0, z1)
        for u in (-h + 1.5, 0.0, h - 1.5):
            rod(out_at(o, -d - 1.3, u, z1), out_at(o, -d - 1.3, u, V["up"]), 0.12, "cable", 4)
        if STYLE == "summitLamps":
            continue
        for (mid, w, y0, y1), reg in zip(screens, ("summitSlideA", "summitScreen", "summitSlideB")):
            case(o, -ds, mid - w - 0.4, mid + w + 0.4, y0 - 0.4, y1 + 0.4, 0.8)
            show(reg, o, -ds, mid - w, mid + w, y0, y1)
            for u in (mid - w + 0.6, mid + w - 0.6):
                rod(out_at(o, -ds - 0.4, u, y1), out_at(o, -ds - 0.4, u, V["up"]), 0.07, "cable", 4)
    if STYLE == "summitLamps":
        return None, z0
    # ---- along the fronts: both in the photos of 1990 and 1994, the near one unseen
    # from 1999 on ----
    d, z0, z1 = V["front"]
    row = V["signs99" if late else "signs98"]
    for a, b, reg in row:
        region(reg, b - a, z1 - z0, "name", px=22)
    for o in ((0, 1),) if late else ((0, 1), (0, -1)):
        case(o, -d, row[0][0] - 0.4, row[-1][1] + 0.4, z0 - 0.2, z1 + 0.2, 0.5)
        for a, b, reg in row:
            show(reg, o, -d, a, b, z0, z1)
    # ---- over the right end's gate ----
    region("summitGate", 8.0, 3.2, "name", px=22)
    case((-1, 0), -126.0, -4.2, 4.2, 13.6, 17.2, 0.5)
    show("summitGate", (-1, 0), -126.0, -4.0, 4.0, 13.8, 17.0)
    if not late:
        speaker_cage(V["up"])
        return None, 53.0
    # ---- the ring of lights over the middle, the loudspeakers in a smaller one ----
    turn = lambda r, z, n, i: (CX + r * math.cos(2 * math.pi * i / n), CY + r * math.sin(2 * math.pi * i / n), z)  # noqa: E731
    for r, z, n in ((17.0, 58.5, 16), (13.5, 70.0, 12)):
        for i in range(n):
            for e in (0.0, 1.4):
                rod(turn(r, z + e, n, i), turn(r, z + e, n, i + 1), 0.13, "steel", 4)
            rod(turn(r, z, n, i), turn(r, z + 1.4, n, i), 0.09, "steel", 4)
    for i in range(16):
        # A can under each post, turned in to the floor.
        x, y, _ = turn(17.0, 0.0, 16, i)
        for k in range(4):
            c = [(x + 0.45 * math.cos(math.pi / 2 * (k + j)), y + 0.45 * math.sin(math.pi / 2 * (k + j))) for j in (0, 1)]
            face([(*c[0], 57.0), (*c[1], 57.0), (*c[1], 58.4), (*c[0], 58.4)], "cabinet", ((c[0][0] + c[1][0]) / 2 - x, (c[0][1] + c[1][1]) / 2 - y, 0))
    for i in range(8):
        a = 2 * math.pi * (i + 0.5) / 8
        n, t = (math.cos(a), math.sin(a)), (-math.sin(a), math.cos(a))
        f = lambda r, w, z: (CX + n[0] * r + t[0] * w, CY + n[1] * r + t[1] * w, z)  # noqa: E731, B023
        face([f(6.6, -1.9, 71.5), f(6.6, 1.9, 71.5), f(7.4, 1.9, 77.0), f(7.4, -1.9, 77.0)], "grille", (*n, -0.1))
        for w in (-1.9, 1.9):
            face([f(4.4, w, 71.5), f(6.6, w, 71.5), f(7.4, w, 77.0), f(4.4, w, 77.0)], "cabinet", (t[0] * w, t[1] * w, 0))
        face([f(4.4, -1.9, 71.5), f(6.6, -1.9, 71.5), f(6.6, 1.9, 71.5), f(4.4, 1.9, 71.5)], "cabinet", (0, 0, -1))
        face([f(4.4, -1.9, 77.0), f(7.4, -1.9, 77.0), f(7.4, 1.9, 77.0), f(4.4, 1.9, 77.0)], "cabinet", (0, 0, 1))
    for i in range(4):
        for r, z, n in ((17.0, 59.9, 16), (13.5, 71.4, 12)):
            p = turn(r, z, 4, i)
            rod(p, (p[0], p[1], V["up"]), 0.07, "cable", 4)
    return None, 57.0


# The Milwaukee Arena's, the MECCA's from 1974 (STYLE=meccaCube, meccaCorner): over
# the middle a case of four equal sides, a lit sign over each, its face leaning in
# to a foot with a smaller sign, loudspeakers on it; over either end a long thin one
# facing in, a big letter at each of its ends. Off the empty hall's photos of 1987
# and 1994, their cameras solved from the court's lines, 2026-12-26. Before those
# at the ends, a dark one on the walls of two corners across from each other, over
# the last rows (film of about 1971).
MECCA = {
    # (The case: half as wide as far down as it stands upright, its foot's half.)
    "half": (7.85, 6.1),
    # (Its lowest edge, where the face ends, where it bends, the sign's foot, top.)
    "z": (25.9, 28.0, 35.6, 37.7, 40.9),
    # (Half how wide, foot, top.)
    "over": (7.35, 38.1, 40.6),
    "under": (3.85, 26.05, 27.35),
    # (The ends': how far out, half how wide, foot, top.)
    "ends": (73.0, 10.2, 38.9, 42.3),
    # (The corners': its middle, the way along its wall, half how wide, foot, top.)
    "corner": ((122.6, 103.9), (57.8, -29.7), 12.0, 37.2, 41.1),
    "up": 85.0,
}


def build_mecca():
    V = MECCA
    a, b = V["half"]
    zf, z0, zk, zs, zt = V["z"]
    ring = lambda d, z: [(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731
    slope = math.hypot(zk - z0, a - b)
    tall = slope + zs - zk
    bend = slope / tall
    region("meccaFace", 2 * a, tall, "main", px=26)
    region("meccaOver", 2 * V["over"][0], V["over"][2] - V["over"][1], "name", px=24)
    region("meccaUnder", 2 * V["under"][0], V["under"][2] - V["under"][1], "name", px=28)
    u = b / a / 2
    for o in WAYS:
        flat = lambda d0, w0, e0, d1, w1, e1, mat: face([out_at(o, d0, -w0, e0), out_at(o, d0, w0, e0), out_at(o, d1, w1, e1), out_at(o, d1, -w1, e1)], mat, (*o, 0))  # noqa: E731, B023
        flat(a, a, zs, a, a, zt, "deck")
        # (One picture over the bend, in the face's own feet.)
        picture("meccaFace", o, (b, b, z0), (a, a, zk), proud=0.0, uvs=[(0.5 - u, 0), (0.5 + u, 0), (1, bend), (0, bend)])
        picture("meccaFace", o, (a, a, zk), (a, a, zs), proud=0.0, uvs=[(0, bend), (1, bend), (1, 1), (0, 1)])
        flat(b, b, zf, b, b, z0, "back")
        for reg in ("over", "under"):
            w, y0, y1 = V[reg]
            d = a if reg == "over" else b
            picture(f"mecca{reg.title()}", o, (d, w, y0), (d, w, y1), proud=0.08)
        # Two loudspeakers on it: a dark mouth in a pale shell.
        for x in (-4.4, 4.4):
            mouth = [(x + sx * 1.9, z) for sx, z in ((-1, 41.6), (1, 41.6), (1, 43.4), (-1, 43.4))]
            throat = [(x + sx * 0.6, z) for sx, z in ((-1, 41.2), (1, 41.2), (1, 42.4), (-1, 42.4))]
            face([out_at(o, 7.2, *p) for p in mouth], "truss", (*o, 0))
            for z in (41.8, 42.6):
                face([out_at(o, 7.25, x + sx * 1.6, e) for sx, e in ((-1, z), (1, z), (1, z + 0.6), (-1, z + 0.6))], "grille", (*o, 0))
            for i in range(4):
                j = (i + 1) % 4
                n = ((0, -1), (1, 0), (0, 1), (-1, 0))[i]
                face([out_at(o, 7.2, *mouth[i]), out_at(o, 7.2, *mouth[j]), out_at(o, 4.6, *throat[j]), out_at(o, 4.6, *throat[i])], "truss", (o[1] * n[0], -o[0] * n[0], n[1]))
            face([out_at(o, 7.6, x - 2.0, zt), out_at(o, 7.6, x + 2.0, zt), out_at(o, 7.2, x + 1.9, 41.6), out_at(o, 7.2, x - 1.9, 41.6)], "truss", (*o, 0.5))
    face(ring(a, zt), "deck", (0, 0, 1))
    # Its foot, open underneath.
    rim, hole = ring(b, zf), ring(b - 0.9, zf)
    for i in range(4):
        j = (i + 1) % 4
        face([rim[i], rim[j], hole[j], hole[i]], "back", (0, 0, -1))
        ox, oy = outward(hole[i][:2], hole[j][:2])
        face([hole[i], hole[j], (*hole[j][:2], zf + 2.0), (*hole[i][:2], zf + 2.0)], "bezel", (-ox, -oy, 0))
    face([(x, y, zf + 2.0) for x, y, _ in hole], "bezel", (0, 0, -1))
    # The loudspeaker in the middle, up to its cable.
    oriented_box((CX, CY, 42.8), (1, 0, 0), (0, 1, 0), (0, 0, 1), 1.3, 1.3, 1.9, ("cabinet", "cabinet"))
    cap = ring(1.4, 44.7)
    for i in range(4):
        j = (i + 1) % 4
        ox, oy = outward(cap[i][:2], cap[j][:2])
        face([cap[i], cap[j], (CX, CY, 46.0)], "truss", (ox, oy, 0.8))
    rod((CX, CY, 45.8), (CX, CY, V["up"]), 0.1, "cable", 4)
    wires(6.0, zt, V["up"], 0.07)

    def hung(reg, c, o, half, y0, y1, deep):
        """A thin one at c, facing along o."""
        at = lambda e, x, z: (CX + c[0] + o[0] * e + o[1] * x, CY + c[1] + o[1] * e - o[0] * x, z)  # noqa: E731
        p = [(-half, y0), (half, y0), (half, y1), (-half, y1)]
        SIDES.append((face([at(0.05, *q) for q in p], "screen", (*o, 0), uvs=WHOLE), reg))
        q = [(x + (0.15 if x > 0 else -0.15), z + (0.15 if z > y0 else -0.15)) for x, z in p]
        face([at(0.0, *r) for r in q], "housing", (*o, 0))
        face([at(-deep, *r) for r in q], "housing", (-o[0], -o[1], 0))
        for i, n in enumerate(((0, -1), (1, 0), (0, 1), (-1, 0))):
            r, t = q[i], q[(i + 1) % 4]
            face([at(0.0, *r), at(0.0, *t), at(-deep, *t), at(-deep, *r)], "housing", (o[1] * n[0], -o[0] * n[0], n[1]))
        return at

    if STYLE == "meccaCorner":
        (x, y), (tx, ty), half, y0, y1 = V["corner"]
        m = math.hypot(tx, ty)
        region("meccaDark", 2 * half, y1 - y0, "main", px=26)
        for s in (1, -1):
            o = (s * ty / m, -s * tx / m)
            hung("meccaDark", (s * x + o[0] * 0.9, s * y + o[1] * 0.9), o, half, y0, y1, 0.7)
        return None, zf
    d, half, y0, y1 = V["ends"]
    region("meccaEnd", 2 * half, y1 - y0, "main", px=26)
    for s in (1, -1):
        at = hung("meccaEnd", (s * d, 0.0), (-s, 0), half, y0, y1, 1.6)
        for x in (-half + 1.5, 0.0, half - 1.5):
            rod(at(-0.8, x, y1), at(-0.8, x, V["up"]), 0.07, "cable", 4)
    return None, zf


# McNichols Arena's, Denver (STYLE=mcnicholsLamps, mcnicholsVideo, mcnicholsPost): none
# over the floor. At either end one hangs before the upper level's front, a picture of
# lamps in its middle (a color screen from the renovation of 1986 on), a column of
# numbers at either side of it, a lit sign for its foot (as wide as the board itself in
# its last years); along the front either way from it the period, a sign, two small
# counts, and on the other side the counts, a sign, the clock. Signs along both long
# sides' fronts, a score and lines of lamps among them. Measured (2026-12-31) in a film
# of the empty hall of 1999, stills of 1985, 1990 and 1994 and a picture of the end's
# board of about 1997.
#   Feet: from the middle, z up.
MCNICHOLS = {
    # The front: its corners' middle and its bend at the ends; its signs' foot and head.
    "front": (72.0, 14.5, 98.6),
    "band": (32.6, 36.0),
    # The end's board: how far out, half how wide, its foot and head.
    "face": (154.5, 12.65, 25.9, 37.3),
    # The sign under it: half how wide, its foot and head.
    "foot": (7.0, 23.0, 25.6),
    "footPost": (12.65, 21.9, 25.7),
    "up": 68.0,
    "ends": ((-45.3, -36.9, "mcnPeriod"), (-36.4, -25.2, "mcnEndA"), (-24.8, -13.5, "mcnCountA"), (13.5, 24.8, "mcnCountB"), (25.2, 36.5, "mcnEndB"), (36.9, 45.3, "mcnClock")),
    "sides": ((-92.0, -70.0, "mcnSideA"), (-60.0, -38.0, "mcnSideB"), (-37.0, -14.5, "mcnDots"), (-11.4, 2.9, "mcnSideC"), (3.4, 20.5, "mcnScore"), (31.5, 47.3, "mcnSideD"), (49.7, 64.8, "mcnSideE")),
}


def build_mcnichols():
    V = MCNICHOLS
    cx, cy, r = V["front"]

    def on(o, s, p):
        # A point p before the front, s round it from the middle of that side of the
        # hall; the way the front faces there.
        flat, d0 = (cy, cx) if o[0] else (cx, cy)
        a = max(0.0, abs(s) - flat) / r * (1 if s > 0 else -1)
        u = min(flat, max(-flat, s)) + (r - p) * math.sin(a)
        x, y, _ = out_at(o, -(d0 + (r - p) * math.cos(a)), u, 0)
        return x, y

    def panel(reg, o, a, b, z0, z1, deep):
        # A lit one between two points of the plan, in a case that deep, a rim round it.
        ln = math.hypot(b[0] - a[0], b[1] - a[1])
        t = ((b[0] - a[0]) / ln, (b[1] - a[1]) / ln)
        n = (-t[1], t[0]) if -t[1] * o[0] + t[0] * o[1] > 0 else (t[1], -t[0])
        q = lambda k, z, e=0.0: ((a if k < 0 else b)[0] + n[0] * e, (a if k < 0 else b)[1] + n[1] * e, z)  # noqa: E731
        rim = lambda k, z, e: (q(k, z, e)[0] + t[0] * 0.2 * k, q(k, z, e)[1] + t[1] * 0.2 * k, z)  # noqa: E731
        face([rim(-1, z0 - 0.2, 0), rim(1, z0 - 0.2, 0), rim(1, z1 + 0.2, 0), rim(-1, z1 + 0.2, 0)], "bezel", (*n, 0))
        for k in (-1, 1):
            face([rim(k, z0 - 0.2, 0), rim(k, z1 + 0.2, 0), rim(k, z1 + 0.2, -deep), rim(k, z0 - 0.2, -deep)], "housing", (t[0] * k, t[1] * k, 0))
        for z, k in ((z0 - 0.2, -1), (z1 + 0.2, 1)):
            face([rim(-1, z, 0), rim(1, z, 0), rim(1, z, -deep), rim(-1, z, -deep)], "housing", (0, 0, k))
        if deep > 1:
            face([rim(-1, z0 - 0.2, -deep), rim(1, z0 - 0.2, -deep), rim(1, z1 + 0.2, -deep), rim(-1, z1 + 0.2, -deep)], "housing", (-n[0], -n[1], 0))
        SIDES.append((face([q(-1, z0, 0.05), q(1, z0, 0.05), q(1, z1, 0.05), q(-1, z1, 0.05)], "screen", (*n, 0), uvs=WHOLE), reg))

    z0, z1 = V["band"]
    d, h, f0, f1 = V["face"]
    w, s0, s1 = V["footPost" if STYLE == "mcnicholsPost" else "foot"]
    main = {"mcnicholsLamps": "mcnLamps", "mcnicholsVideo": "mcnVideo", "mcnicholsPost": "mcnPost"}[STYLE]
    region(main, 2 * h, f1 - f0, "main", px=26)
    region("mcnFoot", 2 * w, s1 - s0, "name", px=26)
    for a, b, reg in (*V["ends"], *V["sides"]):
        region(reg, b - a, z1 - z0, "name", px=22)
    for o in ((1, 0), (-1, 0)):
        at = lambda u: out_at(o, -d, u, 0)[:2]  # noqa: E731, B023
        panel(main, o, at(-h), at(h), f0, f1, 1.6)
        panel("mcnFoot", o, at(-w), at(w), s0, s1, 0.9 if w < h else 1.6)
        for u in (-h + 1.0, -h / 3, h / 3, h - 1.0):
            rod((*out_at(o, -d - 0.8, u, 0)[:2], f1), (*out_at(o, -d - 0.8, u, 0)[:2], V["up"]), 0.07, "cable", 4)
        for u in (-h + 0.6, h - 0.6):
            rod((*out_at(o, -d - 1.4, u, 0)[:2], f1 - 1.6), (*out_at(o, -170.5, u, 0)[:2], f1 - 1.6), 0.14, "steel", 4)
        for a, b, reg in V["ends"]:
            panel(reg, o, on(o, a, 0.4), on(o, b, 0.4), z0, z1, 0.4)
    for o in ((0, 1), (0, -1)):
        for a, b, reg in V["sides"]:
            panel(reg, o, on(o, a, 0.4), on(o, b, 0.4), z0, z1, 0.4)
    return None, s0


# The Salt Palace's, Salt Lake City (STYLE=saltLamps): one on the wall's middle at either
# end, a square of lamps beside a panel of numbers, a strip of lit signs under it and
# long ones beside it; over the floor no board, only the loudspeakers (film of 1988 to
# 1991; the loudspeakers off a photo of the empty hall, hung as low as in one of a game).
#   Feet: from the middle, z up.
SALT = {
    # The wall's middle's front, how far before it the boards are.
    "wall": (170.0, 0.9),
    # The square of lamps and the numbers, as seen from the floor: from, to; foot, head.
    "lamps": (-13.0, -0.6),
    "score": (-0.1, 13.0),
    "face": (39.0, 50.8),
    "strip": (34.0, 37.6),
    # The long signs beside it, on the round wall: degrees round it, how far out, half how
    # wide, foot, head; and at which ends (1: the right one on TV).
    "signs": ((8.7, 171.5, 9.8, 41.6, 46.6, "saltSignB", (-1, 1)), (-8.7, 171.5, 9.8, 41.6, 46.6, "saltSignA", (1,))),
    # The loudspeakers: the plate they hang from (half how wide, foot, head), how far up
    # its wires go.
    "horns": (8.3, 52.2, 53.0),
    "foot": 46.0,
    "up": 92.8,
}


def build_salt():
    V = SALT

    def before(a, R, reg, u0, u1, z0, z1, deep=0.9, kind="name", px=22):
        # A lit one facing the floor's middle at a, in degrees round it, from u0 to u1
        # along it as seen from there.
        c, n = math.cos(math.radians(a)), math.sin(math.radians(a))
        q = lambda u, z, e=0.0: (CX + (R - e) * c - u * n, CY + (R - e) * n + u * c, z)  # noqa: E731
        b0, b1, y0, y1 = u0 - 0.2, u1 + 0.2, z0 - 0.2, z1 + 0.2
        face([q(b0, y0), q(b1, y0), q(b1, y1), q(b0, y1)], "bezel", (-c, -n, 0))
        for u, k in ((b0, -1), (b1, 1)):
            face([q(u, y0), q(u, y1), q(u, y1, -deep), q(u, y0, -deep)], "housing", (-n * k, c * k, 0))
        for z, k in ((y0, -1), (y1, 1)):
            face([q(b0, z), q(b1, z), q(b1, z, -deep), q(b0, z, -deep)], "housing", (0, 0, k))
        region(reg, u1 - u0, z1 - z0, kind, px=px)
        SIDES.append((face([q(u0, z0, 0.05), q(u1, z0, 0.05), q(u1, z1, 0.05), q(u0, z1, 0.05)], "screen", (-c, -n, 0), uvs=WHOLE), reg))

    R, d = V["wall"]
    z0, z1 = V["face"]
    for a0, k in ((0.0, 1), (180.0, -1)):
        before(a0, R - d, "saltLamps", *V["lamps"], z0, z1, d, "main", 24)
        before(a0, R - d, "saltScore", *V["score"], z0, z1, d, "main", 28)
        u0, u1 = V["lamps"][0], V["score"][1]
        before(a0, R - d, "saltStrip", u0, u1, *V["strip"], d)
        for a, r, w, f0, f1, reg, ends in V["signs"]:
            if k in ends:
                before(a0 + a, r, reg, -w, w, f0, f1)

    # The loudspeakers: an eight-sided plate, a ring of boxes leaning in under it, horns
    # under those.
    h, y0, y1 = V["horns"]
    at = lambda i, r, z: (CX + r * math.cos(math.pi * (i + 0.5) / 4), CY + r * math.sin(math.pi * (i + 0.5) / 4), z)  # noqa: E731
    for i in range(8):
        a = math.pi * (i + 1) / 4
        c, n = math.cos(a), math.sin(a)
        face([at(i, h, y0), at(i + 1, h, y0), at(i + 1, h, y1), at(i, h, y1)], "housing", (c, n, 0))
        face([(CX, CY, y1), at(i, h, y1), at(i + 1, h, y1)], "deck", (0, 0, 1))
        face([(CX, CY, y0), at(i, h, y0), at(i + 1, h, y0)], "bezel", (0, 0, -1))
        q = lambda d, u, z: (CX + d * c - u * n, CY + d * n + u * c, z)  # noqa: E731, B023
        for u, w in ((-1.5, 1.15), (1.5, 1.15)):
            # A box: its face leaning in to its foot, what it sounds through a dark square.
            hi, lo = (7.3, y0 - 0.15), (6.3, y0 - 3.3)
            face([q(lo[0], u - w, lo[1]), q(lo[0], u + w, lo[1]), q(hi[0], u + w, hi[1]), q(hi[0], u - w, hi[1])], "housing", (c, n, -0.3))
            mix = lambda t, e: (lo[0] + (hi[0] - lo[0]) * t + e, lo[1] + (hi[1] - lo[1]) * t)  # noqa: E731, B023
            for t0, t1 in ((0.1, 0.42), (0.52, 0.92)):
                (d0, f0), (d1, f1) = mix(t0, 0.05), mix(t1, 0.05)
                face([q(d0, u - w + 0.25, f0), q(d0, u + w - 0.25, f0), q(d1, u + w - 0.25, f1), q(d1, u - w + 0.25, f1)], "bezel", (c, n, -0.3))
            for s in (-1, 1):
                face([q(lo[0], u + s * w, lo[1]), q(hi[0], u + s * w, hi[1]), q(hi[0] - 2.4, u + s * w, hi[1]), q(lo[0] - 2.4, u + s * w, lo[1])], "housing", (-n * s, c * s, 0))
            face([q(lo[0], u - w, lo[1]), q(lo[0], u + w, lo[1]), q(lo[0] - 2.4, u + w, lo[1]), q(lo[0] - 2.4, u - w, lo[1])], "housing", (0, 0, -1))
        # A horn: from its throat out to its mouth, a fan.
        f = V["foot"]
        t, m = (2.2, 0.35, f + 2.3, f + 2.9), (4.9, 1.45, f, f + 1.9)
        p = lambda k, s, e: q(k[0], s * k[1], k[2 + e])  # noqa: E731, B023
        face([p(t, -1, 1), p(t, 1, 1), p(m, 1, 1), p(m, -1, 1)], "housing", (0, 0, 1))
        face([p(t, -1, 0), p(t, 1, 0), p(m, 1, 0), p(m, -1, 0)], "housing", (0, 0, -1))
        for s in (-1, 1):
            face([p(t, s, 0), p(t, s, 1), p(m, s, 1), p(m, s, 0)], "housing", (-n * s, c * s, 0))
        face([p(m, -1, 0), p(m, 1, 0), p(m, 1, 1), p(m, -1, 1)], "bezel", (c, n, -0.2))
        if i % 2:
            rod(q(5.0, 0.0, y1), q(5.0, 0.0, V["up"]), 0.07, "cable", 4)
    rod((CX, CY, V["foot"] + 2.6), (CX, CY, y0), 2.3, "housing", 8)
    return None, V["foot"]


# HemisFair Arena's, San Antonio (STYLE=hemisfairPair, hemisfairLamps, hemisfairVideo).
# Under the first roof two small ones side by side, one a team, over the last rows of
# either side, right of the middle (film of the 1970s: the far side's; what is on them
# can't be read). Then a small lit score between two signs at either end, seen in slides
# of 1978; by the 1980s four faces of lamps over the middle, leaning in to
# their foot, a bank's sign over them (one photo); from 1986 the eight-sided one, a color
# screen in each long face between two columns of numbers, a sign up each corner (films
# of January and April 1993 and of the empty hall of 1995), and boards all along both
# ends' fronts. Its size off one shot of April 1993 whose camera is solved; the lamp one's
# beside the building's own lines (2026-12-31).
#   Feet: from the middle, z up.
HEMISFAIR = {
    "bay": 360.0 / 38,
    # The eight-sided one: half how wide, its corners cut so far, foot, top; where its
    # signs under and over the screen end.
    "eight": (13.5, 2.7, 34.2, 50.2, 37.1, 47.8),
    # The four-sided one: (half how wide, how high) at its foot, the lamps' foot and head,
    # its top.
    "four": ((11.0, 34.6), (11.4, 36.6), (12.7, 46.6), (12.7, 49.8)),
    "up": 118.0,
    # Along the ends' fronts: how far out, half how wide one is, foot, head.
    "front": (95.7, 6.9, 36.7, 40.9),
    # (The pair: how far out, from the middle to the first, how wide one is, foot, head.)
    "pair": (142.4, 11.0, 6.6, 50.6, 56.4),
    # From left to right.
    "along": ("hemSignA", "hemDots", "hemSignB", "hemDots", "hemSignC", "hemScore", "hemSignD", "hemDots", "hemSignE", "hemDots", "hemSignF"),
}


def build_hemisfair():
    V = HEMISFAIR

    def before(a, R, reg, u0, u1, z0, z1, deep=0.9):
        # A lit one before the front at a, in degrees round the middle of the floor, from
        # u0 to u1 along it as seen from there.
        c, n = math.cos(math.radians(a)), math.sin(math.radians(a))
        q = lambda u, z, e=0.0: (CX + (R - e) * c - u * n, CY + (R - e) * n + u * c, z)  # noqa: E731
        b0, b1, y0, y1 = u0 - 0.2, u1 + 0.2, z0 - 0.2, z1 + 0.2
        face([q(b0, y0), q(b1, y0), q(b1, y1), q(b0, y1)], "bezel", (-c, -n, 0))
        for u, k in ((b0, -1), (b1, 1)):
            face([q(u, y0), q(u, y1), q(u, y1, -deep), q(u, y0, -deep)], "housing", (-n * k, c * k, 0))
        for z, k in ((y0, -1), (y1, 1)):
            face([q(b0, z), q(b1, z), q(b1, z, -deep), q(b0, z, -deep)], "housing", (0, 0, k))
        region(reg, u1 - u0, z1 - z0, "name", px=20)
        SIDES.append((face([q(u0, z0, 0.05), q(u1, z0, 0.05), q(u1, z1, 0.05), q(u0, z1, 0.05)], "screen", (-c, -n, 0), uvs=WHOLE), reg))

    if STYLE == "hemisfairPair":
        R, u, w, z0, z1 = V["pair"]
        for a0 in (90.0, 270.0):
            for reg, k in (("hemHome", 0), ("hemAway", 1)):
                before(a0, R, reg, u + k * (w + 1.9), u + w + k * (w + 1.9), z0, z1)
        return None, z0
    R, w, z0, z1 = V["front"]
    for a0 in (0.0, 180.0):
        if STYLE == "hemisfairVideo":
            for i, reg in enumerate(V["along"]):
                before(a0 + (i - 5) * V["bay"], R, reg, -w, w, z0, z1)
        else:
            k = w * 0.46
            for reg, u0, u1 in (("hemEndA", -w, -k - 0.15), ("hemEndScore", -k, k), ("hemEndB", k + 0.15, w)):
                before(a0, R, reg, u0, u1, z0, z1)
    if STYLE == "hemisfairLamps":
        (f, y0), (a, y1), (b, y2), (t, y3) = V["four"]
        ring = lambda d, z: [(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731
        region("hemLamps", 2 * b - 0.5, math.hypot(y2 - y1, b - a) - 0.4, "main", px=26)
        region("hemLampsTop", 2 * t - 0.6, y3 - y2 - 0.5, "name", px=24)
        region("hemLampsFoot", 2 * f - 0.6, y1 - y0 - 0.3, "name", px=24)
        for o in WAYS:
            for d0, h0, d1, h1 in ((f, y0, f, y1), (a, y1, b, y2), (t, y2, t, y3)):
                face([out_at(o, d0, -d0, h0), out_at(o, d0, d0, h0), out_at(o, d1, d1, h1), out_at(o, d1, -d1, h1)], "bezel", (*o, 0))
            lean = lambda z: a + (b - a) * (z - y1) / (y2 - y1)  # noqa: E731, B023
            lo, hi = lean(y1 + 0.2), lean(y2 - 0.2)
            picture("hemLamps", o, (lo, lo - 0.25, y1 + 0.2), (hi, hi - 0.25, y2 - 0.2), uvs=flared(a, b))
            picture("hemLampsTop", o, (t, t - 0.3, y2 + 0.25), (t, t - 0.3, y3 - 0.25))
            picture("hemLampsFoot", o, (f, f - 0.3, y0 + 0.15), (f, f - 0.3, y1 - 0.15))
            # (Its edges pale in the photo.)
            for d0, h0, d1, h1 in ((a, y1, b, y2), (t, y2, t, y3)):
                rod(out_at(o, d0, d0, h0), out_at(o, d1, d1, h1), 0.14, "truss", 4)
            for d, h in ((a, y1), (t, y2), (t, y3)):
                rod(out_at(o, d, -d, h), out_at(o, d, d, h), 0.12, "truss", 4)
        face(ring(t, y3), "deck", (0, 0, 1))
        rim, hole = ring(a, y1), ring(f, y1)
        for i in range(4):
            j = (i + 1) % 4
            face([rim[i], rim[j], hole[j], hole[i]], "housing", (0, 0, -1))
        face(ring(f, y0), "housing", (0, 0, -1))
        foot, top = y0, y3
    else:
        h, c, foot, top, s0, s1 = V["eight"]
        q = 2**-0.5
        eight = lambda e=0.0: box_foot(2 * (h - e), 2 * (h - e), c)  # noqa: E731
        level(eight(), eight(), foot, top, [None] * 8, other="truss", top="deck", cap_bottom=False, seams=False)
        # Its underside: a pale rim, the dark hollow in it.
        rim, hole = eight(), eight(0.7)
        for i in range(8):
            j = (i + 1) % 8
            face([(*rim[i], foot), (*rim[j], foot), (*hole[j], foot), (*hole[i], foot)], "truss", (0, 0, -1))
            ox, oy = outward(hole[i], hole[j])
            face([(*hole[i], foot), (*hole[j], foot), (*hole[j], foot + 2.0), (*hole[i], foot + 2.0)], "bezel", (-ox, -oy, 0))
        face([(*p, foot + 2.0) for p in hole], "bezel", (0, 0, -1))
        b = h - c - 0.25
        region("hemMain", 2 * b, s1 - s0, "main", px=26)
        region("hemTop", 2 * b, top - s1 - 0.5, "name", px=26)
        region("hemFootA", b - 0.1, s0 - foot - 0.5, "name", px=26)
        region("hemFootB", b - 0.1, s0 - foot - 0.5, "name", px=26)
        k = c * q - 0.25
        region("hemCorner", 2 * k, s1 - foot - 0.3, "name", px=26)
        for o in WAYS:
            picture("hemMain", o, (h, b, s0), (h, b, s1))
            picture("hemTop", o, (h, b, s1 + 0.25), (h, b, top - 0.25))
            for reg, u0, u1 in (("hemFootA", -b, -0.1), ("hemFootB", 0.1, b)):
                SIDES.append((face([out_at(o, h + 0.06, u, z) for u, z in ((u0, foot + 0.25), (u1, foot + 0.25), (u1, s0 - 0.25), (u0, s0 - 0.25))], "screen", (*o, 0), uvs=WHOLE), reg))
        d = (2 * h - c) * q
        for o in CORNER_WAYS:
            picture("hemCorner", o, (d, k, foot + 0.3), (d, k, s1))
    # Over it the loudspeakers: a round truss, the black case of them in it.
    z = top + 3.2
    N = 12
    at = lambda i, r, z: (CX + r * math.cos(2 * math.pi * i / N), CY + r * math.sin(2 * math.pi * i / N), z)  # noqa: E731
    for i in range(N):
        m = (math.cos(2 * math.pi * (i + 0.5) / N), math.sin(2 * math.pi * (i + 0.5) / N))
        rod(at(i, 8.0, z), at(i + 1, 8.0, z), 0.22, "bezel", 4)
        if i % 3 == 0:
            rod(at(i, 8.0, z), at(i, 4.6, z + 3.0), 0.16, "bezel", 4)
        face([at(i, 4.2, z + 2.6), at(i + 1, 4.2, z + 2.6), at(i + 1, 6.4, z + 12.0), at(i, 6.4, z + 12.0)], "bezel", (*m, -0.2))
    face([at(i, 4.2, z + 2.6) for i in range(N)], "bezel", (0, 0, -1))
    face([at(i, 6.4, z + 12.0) for i in range(N)], "bezel", (0, 0, 1))
    wires(4.0, z + 12.0, V["up"], 0.1)
    for sx in (-1, 1):
        for sy in (-1, 1):
            rod((CX + sx * 3.0, CY + sy * 3.0, top), (CX + sx * 3.0, CY + sy * 3.0, z + 2.8), 0.12, "bezel", 4)
    return None, foot


# The Coliseum's at Richfield, outside Cleveland (STYLE=richfieldFront,
# richfieldCube). At first none over the middle (a photo of April 1975): lamps on the
# band between the two floors of boxes, a lit sign at either end of them (film of a
# game of 1976, which of its sides it is on not to be seen: here on both long ones).
# By 1986 a cube of four equal faces, a color screen in the middle of each, a lower
# tier under it (one still, its camera solved from the rink's lines, 2026-12-26).
RICHFIELD = {
    # (How far out, half how wide, half with its signs, foot, top.)
    "front": (129.2, 12.6, 21.0, 77.3, 82.5),
    # (Half how wide, its foot, its top; the lower tier's half and foot.)
    "cube": (12.0, 40.7, 55.5, 11.2, 37.0),
    "up": 100.0,
}


def build_richfield():
    V = RICHFIELD
    if STYLE == "richfieldFront":
        d, h, far, z0, z1 = V["front"]
        region("richfieldLamps", 2 * h, z1 - z0, "main", px=26)
        region("richfieldSignA", far - h, z1 - z0, "name", px=22)
        region("richfieldSignB", far - h, z1 - z0, "name", px=22)
        for o in ((0, 1), (0, -1)):
            q = lambda u, z, e=0.0: out_at(o, -d + e, u, z)  # noqa: E731, B023
            face([q(-far - 0.2, z0 - 0.2), q(far + 0.2, z0 - 0.2), q(far + 0.2, z1 + 0.2), q(-far - 0.2, z1 + 0.2)], "bezel", (*o, 0))
            for z, up in ((z0 - 0.2, -1), (z1 + 0.2, 1)):
                face([q(-far - 0.2, z), q(far + 0.2, z), q(far + 0.2, z, -0.6), q(-far - 0.2, z, -0.6)], "housing", (0, 0, up))
            for w in (-1, 1):
                u = w * (far + 0.2)
                face([q(u, z0 - 0.2), q(u, z1 + 0.2), q(u, z1 + 0.2, -0.6), q(u, z0 - 0.2, -0.6)], "housing", (o[1] * w, -o[0] * w, 0))
            for reg, a, b in (("richfieldSignA", -far, -h - 0.1), ("richfieldLamps", -h, h), ("richfieldSignB", h + 0.1, far)):
                SIDES.append((face([q(u, z, 0.05) for u, z in ((a, z0), (b, z0), (b, z1), (a, z1))], "screen", (*o, 0), uvs=WHOLE), reg))
        return None, z0
    a, z0, z1, b, zf = V["cube"]
    ring = lambda d, z: [(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731
    region("richfieldFace", 2 * a - 0.8, z1 - z0 - 0.5, "main", px=26)
    region("richfieldFoot", 2 * b - 0.8, z0 - zf - 0.4, "main", px=26)
    for o in WAYS:
        for d, y0, y1 in ((a, z0, z1), (b, zf, z0)):
            face([out_at(o, d, -d, y0), out_at(o, d, d, y0), out_at(o, d, d, y1), out_at(o, d, -d, y1)], "bezel", (*o, 0))
        picture("richfieldFace", o, (a, a - 0.4, z0 + 0.25), (a, a - 0.4, z1 - 0.25), proud=0.06)
        picture("richfieldFoot", o, (b, b - 0.4, zf + 0.2), (b, b - 0.4, z0 - 0.2), proud=0.06)
        # (Its edge seen pale in the still.)
        for u in (-a, a):
            rod(out_at(o, a, u, z0), out_at(o, a, u, z1), 0.16, "steel", 4)
    face(ring(a, z1), "deck", (0, 0, 1))
    face(ring(b, zf), "housing", (0, 0, -1))
    rim, hole = ring(a, z0), ring(b, z0)
    for i in range(4):
        j = (i + 1) % 4
        face([rim[i], rim[j], hole[j], hole[i]], "housing", (0, 0, -1))
    wires(a - 2.0, z1, V["up"], 0.08)
    return None, zf


# Arizona Veterans Memorial Coliseum's, in Phoenix (STYLE=sunsPlain, sunsCube, sunsEnds).
# A smaller cube at first (one still of 1976, small); by 1984 a cube of four equal faces
# leaning in to a sign at its foot, a bank's sign leaning back over it (Bob Busser's
# photo from under it, sized off a photo of the hall whose camera is solved), and a
# mural on the wall behind the right end's rows; by 1989 a long case at either end, a
# video screen in it, a small score on the room hung over the far side and in both its
# corners, loudspeakers over the middle (seven of Busser's, their cameras solved from
# the court's lines and the building's columns, 2026-12-26).
SUNS = {
    # (Half how wide, foot, top of its face, top of the strip over it.)
    "plain": (7.2, 33.4, 41.8, 43.2),
    # (Its foot's half, where it bends, its head's: half how wide at each height.)
    "cube": ((7.8, 24.0), (7.95, 27.9), (9.15, 36.2), (9.15, 40.4), (8.55, 46.0)),
    # (How far out, from and to across it, foot, top; its four pictures.)
    "ends": (172.4, -44.0, 49.0, 39.3, 53.3),
    "in": (("sunsSignA", -42.6, -22.2, 41.0, 51.6), ("sunsScore", -21.2, 1.2, 40.0, 52.6), ("sunsVideo", 1.9, 17.3, 40.4, 52.2), ("sunsSignB", 19.4, 47.6, 41.0, 51.6)),
    "side": (141.0, -24.0, 26.4, 58.0, 64.5),
    # (A corner's: its middle, half how long, foot, top.)
    "corner": ((122.5, 106.5), (25.0, -23.0), 17.0, 51.4, 54.6),
    # The loudspeakers over the middle: the case's half, foot, top; the lower ones'.
    "case": (6.1, 47.8, 54.8),
    "cluster": (6.0, 40.9, 46.4),
    # The signs along the front over the trucks' way in: the arc's middle and radius, how
    # far along it from its near end each one's middle is, how wide each is.
    "gate": ((-57.0, 92.35), 15.2, ((4.2, 8.3), (12.8, 8.3), (21.4, 8.3), (28.8, 4.0), (37.2, 8.3), (46.7, 8.3), (57.6, 8.3)), 14.95, 18.85),
    "up": 57.2,
}


def build_suns():
    V = SUNS
    up = V["up"]
    ring = lambda d, z: [(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731

    def case(o, d, a, b, z0, z1, deep):
        q = lambda u, z, e=0.0: out_at(o, d + e, u, z)  # noqa: E731
        face([q(a, z0), q(b, z0), q(b, z1), q(a, z1)], "bezel", (*o, 0))
        for u, w in ((a, -1), (b, 1)):
            face([q(u, z0), q(u, z1), q(u, z1, -deep), q(u, z0, -deep)], "housing", (o[1] * w, -o[0] * w, 0))
        for z, w in ((z0, -1), (z1, 1)):
            face([q(a, z), q(b, z), q(b, z, -deep), q(a, z, -deep)], "housing", (0, 0, w))

    def show(reg, o, d, a, b, z0, z1, mat="screen", uvs=WHOLE):
        SIDES.append((face([out_at(o, d + 0.06, u, z) for u, z in ((a, z0), (b, z0), (b, z1), (a, z1))], mat, (*o, 0), uvs=uvs), reg))

    if STYLE == "sunsPlain":
        a, z0, z1, zt = V["plain"]
        region("sunsPlain", 2 * a - 0.4, z1 - z0 - 0.3, "main", px=26)
        region("sunsStrip", 2 * a - 0.8, zt - z1 - 0.2, "name", px=26)
        for o in WAYS:
            face([out_at(o, a, -a, z0), out_at(o, a, a, z0), out_at(o, a, a, zt), out_at(o, a, -a, zt)], "bezel", (*o, 0))
            show("sunsPlain", o, a, -a + 0.2, a - 0.2, z0 + 0.15, z1 - 0.15)
            show("sunsStrip", o, a, -a + 0.4, a - 0.4, z1 + 0.1, zt - 0.1)
        face(ring(a, zt), "deck", (0, 0, 1))
        face(ring(a, z0), "housing", (0, 0, -1))
        wires(a - 1.4, zt, up, 0.08)
        return None, z0

    if STYLE == "sunsCube":
        L = V["cube"]
        (b, zf), (c, z0), (a, zk), (_, z1), (h, zt) = L
        lean = math.hypot(zk - z0, a - c)
        tall = lean + z1 - zk
        bend = lean / tall
        region("sunsFace", 2 * a, tall, "main", px=25)
        region("sunsHead", 2 * a, math.hypot(zt - z1, a - h), "name", px=22)
        region("sunsFoot", 2 * c, z0 - zf, "name", px=22)
        u, v = c / a / 2, h / a / 2
        for o in WAYS:
            picture("sunsFoot", o, (b, b, zf), (c, c, z0), proud=0.0)
            # (One picture over the bend, in the face's own feet.)
            picture("sunsFace", o, (c, c, z0), (a, a, zk), proud=0.0, uvs=[(0.5 - u, 0), (0.5 + u, 0), (1, bend), (0, bend)])
            picture("sunsFace", o, (a, a, zk), (a, a, z1), proud=0.0, uvs=[(0, bend), (1, bend), (1, 1), (0, 1)])
            picture("sunsHead", o, (a, a, z1), (h, h, zt), proud=0.0, uvs=[(0, 0), (1, 0), (0.5 + v, 1), (0.5 - v, 1)])
        face(ring(h, zt), "deck", (0, 0, 1))
        # Its foot, open underneath, two lamps up in it.
        rim, hole = ring(b, zf), ring(b - 0.5, zf)
        for i in range(4):
            j = (i + 1) % 4
            face([rim[i], rim[j], hole[j], hole[i]], "back", (0, 0, -1))
            ox, oy = outward(hole[i][:2], hole[j][:2])
            face([hole[i], hole[j], (*hole[j][:2], zf + 2.6), (*hole[i][:2], zf + 2.6)], "bezel", (-ox, -oy, 0))
        face([(x, y, zf + 2.6) for x, y, _ in hole], "bezel", (0, 0, -1))
        for x in (-4.4, 4.4):
            rod((CX + x, CY, zt), (CX + x, CY, up), 0.22, "cable", 6)
        # The mural, between the two columns behind the right end's rows.
        region("sunsMural", 28.2, 21.4, "name", px=16)
        show("sunsMural", (-1, 0), -180.3, -14.1, 14.1, 31.2, 52.6, "paint")
        return None, zf

    # ---- the ends' ----
    d, a, b, z0, z1 = V["ends"]
    for reg, x0, x1, y0, y1 in V["in"]:
        region(reg, x1 - x0, y1 - y0, "main", px=20 if reg == "sunsScore" else 16)
    region("sunsLight", 1.0, 1.0, "name", px=8)
    for o in ((1, 0), (-1, 0)):
        case(o, -d, a, b, z0, z1, 2.4)
        for reg, x0, x1, y0, y1 in V["in"]:
            show(reg, o, -d, x0, x1, y0, y1)
            if reg.startswith("sunsSign"):
                # (A line of light along the head of each sign.)
                show("sunsLight", o, -d + 0.5, x0, x1, z1 + 0.15, z1 + 0.5)
        # (The white rims round each sign and round the middle.)
        for x0, x1 in ((a, -21.7), (-21.7, 18.4), (18.4, b)):
            for (p, q, r, s) in ((x0, z0, x1, z0), (x0, z1, x1, z1), (x0, z0, x0, z1), (x1, z0, x1, z1)):
                rod(out_at(o, -d + 0.05, p, q), out_at(o, -d + 0.05, r, s), 0.14, "truss", 4)
    # ---- along the foot of the room hung over the far side ----
    d, a, b, z0, z1 = V["side"]
    region("sunsSide", b - a, z1 - z0, "main", px=18)
    case((0, 1), -d + 0.7, a - 0.2, b + 0.2, z0 - 0.2, z1 + 0.2, 0.8)
    show("sunsSide", (0, 1), -d + 0.7, a, b, z0, z1)
    # ---- before the round wall in both far corners ----
    (mx, my), _, w, z0, z1 = V["corner"]
    region("sunsCorner", 2 * w, z1 - z0, "main", px=16)
    region("sunsClock", 5.0, 1.9, "main", px=20)
    for s in (-1, 1):
        n = math.hypot(mx, my)
        o = (-s * mx / n, my / n)
        case(o, -n, -w - 0.15, w + 0.15, z0 - 0.15, z1 + 0.15, 0.7)
        show("sunsCorner", o, -n, -w, w, z0, z1)
        case(o, -n, -5.4, 0.0, z1 + 0.2, z1 + 2.3, 0.7)
        show("sunsClock", o, -n, -5.2, -0.2, z1 + 0.3, z1 + 2.2)
        for x in (-w + 1.5, w - 1.5):
            rod(out_at(o, -n - 0.4, x, z1), out_at(o, -n - 9.0, x, z1 + 3.0), 0.12, "steel", 4)
    # ---- the loudspeakers over the middle, up out of a dark hole in the ceiling ----
    face(ring(8.5, up), "bezel", (0, 0, -1))
    a, z0, z1 = V["case"]
    region("sunsSpeaker", 2 * a - 1.0, 3.2, "name", px=18)
    for o in WAYS:
        face([out_at(o, a, -a, z0), out_at(o, a, a, z0), out_at(o, a, a, z1), out_at(o, a, -a, z1)], "housing", (*o, 0))
        show("sunsSpeaker", o, a, -a + 0.5, a - 0.5, z1 - 3.6, z1 - 0.4)
        for x in (-3.3, 3.3):
            face([out_at(o, a + 0.08, x + sx * 2.7, z) for sx, z in ((-1, z0 + 0.3), (1, z0 + 0.3), (1, z0 + 2.9), (-1, z0 + 2.9))], "grille", (*o, 0))
    face(ring(a, z1), "deck", (0, 0, 1))
    face(ring(a, z0), "housing", (0, 0, -1))
    wires(a - 0.5, z1, up, 0.1)
    r, z0, z1 = V["cluster"]
    turn = lambda i, r, z: (CX + r * math.cos(math.pi / 4 * (i + 0.5)), CY + r * math.sin(math.pi / 4 * (i + 0.5)), z)  # noqa: E731
    for i in range(8):
        m = math.pi / 4 * (i + 1)
        o = (math.cos(m), math.sin(m), 0)
        zm = z0 + 1.6
        face([turn(i, r, zm), turn(i + 1, r, zm), turn(i + 1, r, z1), turn(i, r, z1)], "cabinet", o)
        face([turn(i, r * 0.78, z0), turn(i + 1, r * 0.78, z0), turn(i + 1, r, zm), turn(i, r, zm)], "grille", (*o[:2], -0.8))
        # (The ring of small lamps under them.)
        rod(turn(i, 5.6, 38.2), turn(i + 1, 5.6, 38.2), 0.13, "housing", 4)
        x, y, z = turn(i, 5.6, 37.95)
        SIDES.append((face([(x + p, y + q, z) for p, q in ((-0.35, -0.35), (0.35, -0.35), (0.35, 0.35), (-0.35, 0.35))], "screen", (0, 0, -1), uvs=WHOLE), "sunsLight"))
        if i % 2:
            rod(turn(i, 5.6, 38.2), turn(i, 4.6, z0 + 0.1), 0.07, "cable", 4)
    face([turn(i, r * 0.78, z0) for i in range(8)], "cabinet", (0, 0, -1))
    face([turn(i, r, z1) for i in range(8)], "deck", (0, 0, 1))
    for i in range(4):
        rod(turn(2 * i, 4.6, z1), turn(2 * i, 4.6, V["case"][1]), 0.25, "steel", 4)
    # ---- the signs along the front over the trucks' way in ----
    (gx, gr), first, signs, z0, z1 = V["gate"]
    n = len(signs)
    region("sunsGate", 8.3 * n, z1 - z0, "name", px=14)
    for i, (s, w) in enumerate(signs):
        t = math.radians(first) - s / gr
        o = (math.cos(t), -math.sin(t))
        mx, my = CX + gx - gr * math.cos(t), CY + gr * math.sin(t)
        pts = [(mx + o[0] * 0.35 + o[1] * u, my + o[1] * 0.35 - o[0] * u, z) for u, z in ((-w / 2, z0), (w / 2, z0), (w / 2, z1), (-w / 2, z1))]
        # (A narrow one shows the middle of its own.)
        c, h = (i + 0.5) / n, w / 8.3 / n / 2
        SIDES.append((face(pts, "paint", (*o, 0), uvs=[(c - h, 0), (c + h, 0), (c + h, 1), (c - h, 1)]), "sunsGate"))
    return None, V["cluster"][1]


# The Omni's, in Atlanta (STYLE=omniCube, omniEight, omniDrapes).
#   The cube off a press photo of it a foot over the floor in October 1972, a man
# beside it, and one of 1983 from below. The one of eight sides off Bob Busser's of
# 1996, two of them with their cameras solved: its two rings of signs are hung on
# the case, the lower one a square. (How far out, how high; feet.)
OMNI = {
    "up": 99.0,
    "cube": ((7.0, 33.0), (7.45, 35.25), (7.5, 35.6), (9.5, 47.1), (9.6, 47.55), (10.1, 50.5)),
    "foot": (6.4, 34.2, 36.9),
    "body": (6.5, 36.9, 8.2, 46.9),
    "head": (8.7, 6.1, 47.2, 50.8),
    # The boards on the wall in two of the corners: along it from its middle, up.
    "wall": 179.3,
    "board": (0.0, 57.0, 62.7, 79.0),
    # The signs along the upper deck's front: how far out, how high, where along it.
    "front": (120.4, 34.6, 37.2, (-79.0, -61.5, 29.5, 61.5)),
    # The cloths over the middle: how far out, half as wide, their foot and head.
    "cloth": (12.0, 5.0, 52.0, 94.9),
    # In the other two corners, the strip of lamps with signs in it and the painting over it.
    "strip": (-100.3, 35.5, 66.6, 72.0),
    "mural": (-100.0, 35.0, 76.7, 98.0),
}


def build_omni():
    V = OMNI
    up = V["up"]
    square = lambda d, z: [(CX + x * d, CY + y * d, z) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]  # noqa: E731

    def show(reg, o, d, a, b, z0, z1, mat="screen", uvs=WHOLE):
        SIDES.append((face([out_at(o, d, u, z) for u, z in ((a, z0), (b, z0), (b, z1), (a, z1))], mat, (*o, 0), uvs=uvs), reg))

    def under(d, z, deep, lamps):
        """Open from below: a rim, the hole in it, lamps up in it."""
        rim, hole = square(d, z), square(d - 0.7, z)
        for i in range(4):
            j = (i + 1) % 4
            face([rim[i], rim[j], hole[j], hole[i]], "back", (0, 0, -1))
            ox, oy = outward(hole[i][:2], hole[j][:2])
            face([hole[i], hole[j], (*hole[j][:2], z + deep), (*hole[i][:2], z + deep)], "bezel", (-ox, -oy, 0))
        face([(x, y, z + deep) for x, y, _ in hole], "bezel", (0, 0, -1))
        for x, y in lamps:
            SIDES.append((face([(CX + x + p, CY + y + q, z + deep - 0.4) for p, q in ((-0.45, -0.3), (0.45, -0.3), (0.45, 0.3), (-0.45, 0.3))], "screen", (0, 0, -1), uvs=WHOLE), "omniLamp"))

    region("omniLamp", 1.0, 1.0, "name", px=8)
    if STYLE == "omniCube":
        P = V["cube"]
        # Three cases one over the other, each with a white line round its edge.
        for k, (reg, px) in enumerate((("omniFoot", 22), ("omniFace", 30), ("omniHead", 24))):
            (a, z0), (b, z1) = P[2 * k], P[2 * k + 1]
            tall = math.hypot(z1 - z0, b - a)
            region(reg, 2 * b, tall, "name" if k != 1 else "main", px=px)
            u = a / b / 2
            for o in WAYS:
                picture(reg, o, (a, a, z0), (b, b, z1), proud=0.0, uvs=[(0.5 - u, 0), (0.5 + u, 0), (1, 1), (0, 1)])
            if k < 2:
                (c, z2) = P[2 * k + 2]
                for o in WAYS:
                    face([out_at(o, b - 0.25, -b, z1), out_at(o, b - 0.25, b, z1), out_at(o, c - 0.25, c, z2), out_at(o, c - 0.25, -c, z2)], "bezel", (*o, 0))
                face(square(c, z2), "bezel", (0, 0, -1))
        d, z = P[-1]
        face(square(d, z), "deck", (0, 0, 1))
        under(P[0][0], P[0][1], 1.6, [(x, y) for x in (-3.9, 0, 3.9) for y in (-3.9, 0, 3.9) if x or y])
        # (The wheels it is rolled out on.)
        for x in (-1, 1):
            for y in (-1, 1):
                rod((CX + x * 6.6, CY + y * 6.6, P[0][1]), (CX + x * 6.6, CY + y * 6.6, P[0][1] - 0.55), 0.16, "cable", 5)
        wires(3.2, z, up, 0.09)
        return None, P[0][1]

    # ---- the one of eight sides ----
    a, z0, z1 = V["foot"]
    region("omniFootA", 2 * a, z1 - z0, "name", px=17)
    region("omniFootB", 2 * a, z1 - z0, "name", px=17)
    for i, o in enumerate(WAYS):
        show("omniFootB" if o[0] else "omniFootA", o, a, -a, a, z0, z1)
    under(a, z0, 2.2, [(x, y) for x in (-3.2, 3.2) for y in (-3.2, 3.2)])
    b, z0, c, z1 = V["body"]
    face(square(b, z0), "bezel", (0, 0, -1))
    region("omniScore", 2 * b, math.hypot(z1 - z0, c - b), "main", px=36)
    # (Its corners cut off, more the higher: the building's mark at their head.)
    region("omniMark", 2.4, 3.0, "name", px=20)
    for x, y in ((1, 1), (-1, 1), (-1, -1), (1, -1)):
        o = (x * math.sqrt(0.5), y * math.sqrt(0.5))
        d0, d1, w = b * math.sqrt(2), (b + c) * math.sqrt(0.5), (c - b) * math.sqrt(0.5)
        face([out_at(o, d0, 0, z0), out_at(o, d1, w, z1), out_at(o, d1, -w, z1)], "bezel", (*o, 0))
        at = lambda t: d0 + (d1 - d0) * t + 0.05  # noqa: E731
        h = z1 - z0
        t1, t0 = 1 - 0.35 / h, 1 - 2.85 / h
        k = 0.62 * w
        SIDES.append((face([out_at(o, at(t0), -k, z0 + h * t0), out_at(o, at(t0), k, z0 + h * t0), out_at(o, at(t1), k, z0 + h * t1), out_at(o, at(t1), -k, z0 + h * t1)], "screen", (*o, 0), uvs=WHOLE), "omniMark"))
    for o in WAYS:
        picture("omniScore", o, (b, b, z0), (c, b, z1), proud=0.0)
    a, w, z0, z1 = V["head"]
    eight = lambda z: [(CX + x, CY + y, z) for x, y in ((w, -a), (a, -w), (a, w), (w, a), (-w, a), (-a, w), (-a, -w), (-w, -a))]  # noqa: E731
    face(eight(z1), "deck", (0, 0, 1))
    face(eight(z0), "bezel", (0, 0, -1))
    for i, o in enumerate(WAYS):
        reg = region(f"omniLong{i}", 2 * w, z1 - z0, "name", px=17)
        show(reg, o, a, -w, w, z0, z1)
    d, k = (a + w) * math.sqrt(0.5), (a - w) * math.sqrt(0.5)
    region("omniShort", 2 * k, z1 - z0, "name", px=17)
    for x, y in ((1, 1), (-1, 1), (-1, -1), (1, -1)):
        show("omniShort", (x * math.sqrt(0.5), y * math.sqrt(0.5)), d, -k, k, z0, z1)
    wires(4.6, z1, up, 0.09)
    foot = V["foot"][1]

    # ---- on the wall in two corners: two screens of lamps, signs round them ----
    R = math.sqrt(0.5)
    d = V["wall"]
    s0, s1, z0, z1 = V["board"]
    region("omniSigns", s1 - s0, 5.4, "name", px=11)
    region("omniLampsA", 21.0, 10.0, "main", px=13)
    region("omniLampsB", 21.0, 10.0, "main", px=13)
    region("omniSmall", 4.6, 10.4, "name", px=11)
    for o in ((-R, R), (R, -R)):
        q = lambda u, z, e=0.0: out_at(o, -d + e, u, z)  # noqa: E731
        face([q(s0, z0, 1.2), q(s1, z0, 1.2), q(s1, z1, 1.2), q(s0, z1, 1.2)], "bezel", (*o, 0))
        for u, k in ((s0, -1), (s1, 1)):
            face([q(u, z0), q(u, z1), q(u, z1, 1.2), q(u, z0, 1.2)], "housing", (o[1] * k, -o[0] * k, 0))
        for z, k in ((z0, -1), (z1, 1)):
            face([q(s0, z), q(s1, z), q(s1, z, 1.2), q(s0, z, 1.2)], "housing", (0, 0, k))
        show("omniSigns", o, -d + 1.26, s0, s1, z1 - 5.4, z1)
        show("omniLampsA", o, -d + 1.26, 5.0, 26.0, 63.3, 73.3)
        show("omniLampsB", o, -d + 1.26, 31.0, 52.0, 63.3, 73.3)
        for x in (0.2, 26.2, 52.2):
            show("omniSmall", o, -d + 1.26, x, x + 4.6, 62.9, 73.3)
    # ---- along the upper deck's front at both sides, small lit signs ----
    d, z0, z1 = V["front"][:3]
    region("omniFront", 10.8 * 4, z1 - z0, "name", px=12)
    for o in ((0, 1), (0, -1)):
        for i, x in enumerate(V["front"][3]):
            show("omniFront", o, -d + 0.35, x - 5.4, x + 5.4, z0, z1, uvs=[(i / 4, 0), ((i + 1) / 4, 0), ((i + 1) / 4, 1), (i / 4, 1)])
            face([out_at(o, -d + 0.35, x - 5.4, z0), out_at(o, -d + 0.35, x + 5.4, z0), out_at(o, -d, x + 5.4, z0), out_at(o, -d, x - 5.4, z0)], "housing", (0, 0, -1))
    if STYLE == "omniEight":
        return None, foot

    # ---- the cloths over it, each seen from both sides, and the pennants by those boards ----
    d, w, z0, z1 = V["cloth"]
    region("omniCloth", 2 * w, z1 - z0, "name", px=10)
    for o in WAYS:
        show("omniCloth", o, d, -w, w, z0, z1, "paint")
        SIDES.append((face([out_at(o, d - 0.1, u, z) for u, z in ((w, z0), (-w, z0), (-w, z1), (w, z1))], "paint", (-o[0], -o[1], 0), uvs=WHOLE), "omniCloth"))
        rod(out_at(o, d, -w, z1), out_at(o, d, w, z1), 0.12, "cable", 4)
        for x in (-w, w):
            rod(out_at(o, d, x, z1), out_at(o, d, x, up), 0.05, "cable", 3)
    tall = 21.0
    region("omniPennant", 7.4, tall, "name", px=11)
    tip = 4.0 / tall
    for o in ((-R, R), (R, -R)):
        for side in (-1, 1):
            edge = s0 - 1.5 if side < 0 else s1 + 1.5
            for i, zb in enumerate((66.8, 74.0, 81.5)):
                near = edge + side * i * 5.6
                far = near + side * 7.4
                e = -V["wall"] + 0.5 + 0.25 * i
                # (Their foot cut slantwise, the long side away from the board.)
                head = min(97.0, zb + tall)
                v = (head - zb) / tall
                pts = [(near, zb + 4.0), (far, zb), (far, head), (near, head)]
                u = [(0, tip), (1, 0), (1, v), (0, v)]
                if side < 0:
                    u = [(1 - p, q) for p, q in u]
                SIDES.append((face([out_at(o, e, *p) for p in pts], "paint", (*o, 0), uvs=u), "omniPennant"))

    # ---- in the other two: the strip of lamps with its signs, the painting over it ----
    s0, s1, z0, z1 = V["strip"]
    m0, m1, y0, y1 = V["mural"]
    region("omniMural", m1 - m0, y1 - y0, "name", px=7.5)
    for o, reg in (((R, R), "omniStripA"), ((-R, -R), "omniStripB")):
        region(reg, s1 - s0, z1 - z0, "main", px=7.5)
        q = lambda u, z, e=0.0: out_at(o, -V["wall"] + e, u, z)  # noqa: E731
        for z, k in ((z0, -1), (z1, 1)):
            face([q(s0, z), q(s1, z), q(s1, z, 0.8), q(s0, z, 0.8)], "housing", (0, 0, k))
        for u, k in ((s0, -1), (s1, 1)):
            face([q(u, z0), q(u, z1), q(u, z1, 0.8), q(u, z0, 0.8)], "housing", (o[1] * k, -o[0] * k, 0))
        show(reg, o, -V["wall"] + 0.8, s0, s1, z0, z1)
        show("omniMural", o, -V["wall"] + 0.3, m0, m1, y0, y1, "paint")
    return None, foot


# The Capital Centre's Telscreen, in Landover (STYLE=telscreen): from its first night the
# first board with a picture of the game on each of its four sides, thrown on from behind,
# each in a dark hood with a white rim that leans out over a ledge; the score hung under
# them in a pale case with its corners cut off; a row of signs over the right end's rows,
# the score small in the middle of it. Off a photo of the empty hall, one of a hockey night
# and stills of the 1970s and 1997, their cameras solved from the floor (2026-12-31).
TELSCREEN = {
    # (A hood's rim: how far out and how high at its foot, at its head; half how wide;
    # how far back in it the picture is; how far its ledge comes out.)
    "rim": ((11.3, 43.0), (12.8, 60.0), 10.9, 1.3, 3.3),
    # (The score's case: how far out its four long sides are, half how wide, foot, top;
    # its face's.)
    "score": (12.0, 7.9, 33.0, 41.8),
    "face": (7.6, 33.2, 41.6),
    # (The row of signs: how far out, from its left to its right, foot, top.)
    "row": (171.0, -48.0, 46.0, 60.0, 66.5),
    "up": 92.0,
}


def build_telscreen():
    V = TELSCREEN
    (d0, z0), (d1, z1), h, back, ledge = V["rim"]
    up = V["up"]
    r = 0.26
    region("telFace", 2 * h - 0.6, z1 - z0, "main", px=24)
    out = lambda z: d0 + (d1 - d0) * (z - z0) / (z1 - z0)  # noqa: E731
    for o in WAYS:
        i = h - 0.3
        picture("telFace", o, (d0 - back, i, z0), (d1 - back, i, z1), proud=0.0)
        for w in (-1, 1):
            # (The hood's sides, in and out.)
            side = [out_at(o, d0 - back, w * i, z0), out_at(o, d0, w * h, z0), out_at(o, d1, w * h, z1), out_at(o, d1 - back, w * i, z1)]
            face(side, "bezel", (-o[1] * w, o[0] * w, 0))
            away = [out_at(o, d0 - 3.4, w * (h - 0.05), z0), out_at(o, d0, w * h, z0), out_at(o, d1, w * h, z1), out_at(o, d1 - 4.6, w * (h - 0.05), z1)]
            face(away, "housing", (o[1] * w, -o[0] * w, 0))
        face([out_at(o, d1 - back, -i, z1), out_at(o, d1 - back, i, z1), out_at(o, d1, h, z1), out_at(o, d1, -h, z1)], "bezel", (0, 0, -1))
        # The ledge.
        for z, k in ((z0, 1), (z0 - 0.35, -1)):
            face([out_at(o, d0 - back - 0.2, -h, z), out_at(o, d0 - back - 0.2, h, z), out_at(o, d0 + ledge, h, z), out_at(o, d0 + ledge, -h, z)], "bezel", (0, 0, k))
        # The white rim: up both sides, round its upper corners, across; the ledge's edge.
        c = 1.7
        arc = [(h - c + c * math.sin(math.radians(a)), z1 - c + c * math.cos(math.radians(a))) for a in (0, 30, 60, 90)]
        line = [(h, z0), *arc[::-1], *((-x, z) for x, z in arc), (-h, z0)]
        pts = [out_at(o, out(z) + 0.05, x, z) for x, z in line]
        for a, b in zip(pts, pts[1:]):
            rod(a, b, r, "truss", 5)
        rod(out_at(o, d0 + ledge, -h, z0 - 0.15), out_at(o, d0 + ledge, h, z0 - 0.15), r, "truss", 5)
        for w in (-1, 1):
            rod(out_at(o, d0 + ledge, w * h, z0 - 0.15), out_at(o, d0, w * h, z0), r, "truss", 5)
        # (Its roof.)
        face([out_at(o, d1 - back, -i, z1 + 0.1), out_at(o, d1 - back, i, z1 + 0.1), out_at(o, 0.0, 0.0, z1 + 0.1)], "deck", (0, 0, 1))
        face([out_at(o, d1 - back, -h, z1 + 0.1), out_at(o, d1 - back, h, z1 + 0.1), out_at(o, d1, h, z1 + 0.1), out_at(o, d1, -h, z1 + 0.1)], "deck", (0, 0, 1))
    a, w, f0, f1 = V["score"]
    under = [(CX + x * (d0 - back), CY + y * (d0 - back), z0 - 0.35) for x, y in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
    face(under, "housing", (0, 0, -1))
    eight = lambda z, k=1.0: [(CX + x * k, CY + y * k, z) for x, y in ((w, -a), (a, -w), (a, w), (w, a), (-w, a), (-a, w), (-a, -w), (-w, -a))]  # noqa: E731
    foot, head = eight(f0), eight(f1)
    for i in range(8):
        j = (i + 1) % 8
        mid = ((foot[i][0] + foot[j][0]) / 2 - CX, (foot[i][1] + foot[j][1]) / 2 - CY, 0)
        face([foot[i], foot[j], head[j], head[i]], "truss" if i % 2 else "bezel", mid)
    face(foot, "housing", (0, 0, -1))
    face(head, "deck", (0, 0, 1))
    # (The neck it hangs by.)
    neck = [eight(f1, 0.6), eight(z0 - 0.35, 0.6)]
    for i in range(8):
        j = (i + 1) % 8
        mid = ((neck[0][i][0] + neck[0][j][0]) / 2 - CX, (neck[0][i][1] + neck[0][j][1]) / 2 - CY, 0)
        face([neck[0][i], neck[0][j], neck[1][j], neck[1][i]], "bezel", mid)
    g, g0, g1 = V["face"]
    region("telScore", 2 * g, g1 - g0, "main", px=36)
    for o in WAYS:
        picture("telScore", o, (a, g, g0), (a, g, g1), proud=0.07)
    wires(7.5, z1, up, 0.09)
    # ---- the row of signs ----
    d, u0, u1, y0, y1 = V["row"]
    o = (-1, 0)
    region("telRow", u1 - u0, y1 - y0, "name", px=10)
    q = lambda u, z, e=0.0: out_at(o, -d + e, u, z)  # noqa: E731
    e = 0.35
    face([q(u0 - e, y0 - e), q(u1 + e, y0 - e), q(u1 + e, y1 + e), q(u0 - e, y1 + e)], "bezel", (*o, 0))
    for z, k in ((y0 - e, -1), (y1 + e, 1)):
        face([q(u0 - e, z), q(u1 + e, z), q(u1 + e, z, -1.6), q(u0 - e, z, -1.6)], "housing", (0, 0, k))
    for u, k in ((u0 - e, -1), (u1 + e, 1)):
        face([q(u, y0 - e), q(u, y1 + e), q(u, y1 + e, -1.6), q(u, y0 - e, -1.6)], "housing", (o[1] * k, -o[0] * k, 0))
    SIDES.append((face([q(u, z, 0.06) for u, z in ((u0, y0), (u1, y0), (u1, y1), (u0, y1))], "screen", (*o, 0), uvs=WHOLE), "telRow"))
    return None, f0


def oval_signs(front):
    # Signs along a front that goes round an oval of four arcs (arenas.py's "OVAL"): its two
    # arcs' middles along the court and across it, their radii there. The one that puts one
    # up, so many feet round from a side's middle to so many, and how far it is to an end's.
    ox, oy, side, end = front
    t0 = math.atan2(ox, oy)
    cut = t0 * side
    total = cut + (math.pi / 2 - t0) * end

    def on(v, out):
        # So far round from the side's middle: the point (first quarter), the way it faces.
        t = v / side if v < cut else t0 + (v - cut) / end
        c = (0.0, -oy) if v < cut else (ox, 0.0)
        r = (side if v < cut else end) - out
        return (c[0] + r * math.sin(t), c[1] + r * math.cos(t)), (-math.sin(t), -math.cos(t))

    def sign(reg, sx, sy, a, b, z0, z1):
        # (In flat pieces; always read from its left as the floor sees it.)
        n = max(1, round((b - a) / 14))
        for i in range(n):
            f0, f1 = i / n, (i + 1) / n
            p, q = a + (b - a) * f0, a + (b - a) * f1
            (x0, y0), _ = on(p, 0.5) if p <= total else ((on(2 * total - p, 0.5)[0][0], -on(2 * total - p, 0.5)[0][1]), 0)
            (x1, y1), _ = on(q, 0.5) if q <= total else ((on(2 * total - q, 0.5)[0][0], -on(2 * total - q, 0.5)[0][1]), 0)
            P0, P1 = (CX + sx * x0, CY + sy * y0), (CX + sx * x1, CY + sy * y1)
            away = (CX - (P0[0] + P1[0]) / 2, CY - (P0[1] + P1[1]) / 2)
            # (Which of its ends is the left one: seen from the floor.)
            left = (P1[0] - P0[0]) * away[1] - (P1[1] - P0[1]) * away[0] > 0
            uv = [(f0, 0), (f1, 0), (f1, 1), (f0, 1)] if left else [(1 - f0, 0), (1 - f1, 0), (1 - f1, 1), (1 - f0, 1)]
            SIDES.append((face([(*P0, z0), (*P1, z0), (*P1, z1), (*P0, z1)], "screen", (*away, 0), uvs=uv), reg))
            back = [(x + (CX - x) * -0.0025, y + (CY - y) * -0.0025) for x, y in (P0, P1)]
            for z, k in ((z0, -1), (z1, 1)):
                face([(*P0, z), (*P1, z), (*back[1], z), (*back[0], z)], "housing", (0, 0, k))

    return sign, total


# The Charlotte Coliseum's (STYLE=charlotteEight), the same one from 1988 to 2005: eight
# sides, a color screen in four of them, lamps with the men's numbers in the other four, a
# lit sign over and under each. Signs, scores and a long line of lamps along the upper
# deck's front (arenas/charlotte-coliseum/measure, 2026-12-31).
CHARLOTTE = {
    # (Half how wide from side to side, foot, top: its foot's band; its faces; its head's.)
    "foot": (17.5, 40.0, 42.5),
    "body": ((17.3, 42.5), (19.6, 53.4)),
    "head": (20.4, 53.4, 56.8),
    "up": 86.0,
    # The upper deck's front: its two arcs' middles along the court and across it, their
    # radii there; what stands on it in each quarter, feet round from the side's middle:
    # (from, to, foot, top, its picture).
    "front": (92.0, 181.364, 309.964, 106.6),
    "signs": ((65.0, 79.0, 43.2, 45.9, "cloScore"), (72.0, 112.0, 46.2, 48.2, "cloLine"), (118.0, 132.0, 43.6, 48.0, "cloSignA"), (135.5, 150.0, 43.9, 47.6, "cloSignB"), (168.0, 178.0, 43.0, 48.4, "cloSignC")),
}


def build_charlotte():
    V = CHARLOTTE
    T = math.tan(math.pi / 8)
    R = math.sqrt(0.5)
    eight = ((0, 1), (R, R), (1, 0), (R, -R), (0, -1), (-R, -R), (-1, 0), (-R, R))
    octagon = lambda d, z: [(CX + d / math.cos(math.pi / 8) * math.cos(math.pi / 8 + k * math.pi / 4), CY + d / math.cos(math.pi / 8) * math.sin(math.pi / 8 + k * math.pi / 4), z) for k in range(8)]  # noqa: E731
    # Its signs: those toward the sides, toward the ends, on the corners.
    kind = lambda o: "C" if o[0] and o[1] else ("B" if o[0] else "A")  # noqa: E731
    for part, px in (("foot", 24), ("head", 20)):
        d, z0, z1 = V[part]
        w = d * T - 0.18
        for o in eight:
            reg = region(f"clo{part.title()}{kind(o)}", 2 * w, z1 - z0 - 0.3, "name", px=px)
            picture(reg, o, (d, w, z0 + 0.15), (d, w, z1 - 0.15))
            face([out_at(o, d, -d * T, z0), out_at(o, d, d * T, z0), out_at(o, d, d * T, z1), out_at(o, d, -d * T, z1)], "bezel", (*o, 0))
    (a, z0), (b, z1) = V["body"]
    w0, w1 = a * T, b * T
    u = w0 / w1 / 2
    for reg in ("cloScreen", "cloLamps"):
        region(reg, 2 * w1, math.hypot(z1 - z0, b - a), "main", px=30)
    for o in eight:
        picture("cloLamps" if o[0] and o[1] else "cloScreen", o, (a, w0, z0), (b, w1, z1), proud=0.0, uvs=[(0.5 - u, 0), (0.5 + u, 0), (1, 1), (0, 1)])
    d, z0, z1 = V["head"]
    lid = octagon(8.0, z1 + 2.2)
    rim = octagon(d, z1)
    for k in range(8):
        j = (k + 1) % 8
        face([rim[k], rim[j], lid[j], lid[k]], "housing", (rim[k][0] + rim[j][0] - 2 * CX, rim[k][1] + rim[j][1] - 2 * CY, 20))
    face(lid, "deck", (0, 0, 1))
    # (The head's band stands out over the faces, they over the foot's.)
    for (d0, d1, z) in ((b - 0.4, d, z0), (a - 0.4, V["foot"][0], V["foot"][2])):
        q0, q1 = octagon(d0, z), octagon(d1, z)
        for k in range(8):
            j = (k + 1) % 8
            face([q0[k], q0[j], q1[j], q1[k]], "bezel", (0, 0, -1 if z == z0 else 1))
    face(octagon(V["foot"][0], V["foot"][1]), "bezel", (0, 0, -1))
    wires(5.0, z1 + 2.2, V["up"], 0.12)

    # ---- along the upper deck's front ----
    sign, total = oval_signs(V["front"])
    for a, b, z0, z1, reg in V["signs"]:
        region(reg, b - a, z1 - z0, "name", px=14 if reg == "cloLine" else 18)
        for sx in (-1, 1):
            for sy in (-1, 1):
                sign(reg, sx, sy, a, b, z0, z1)
    # (One more score at the middle of the left end.)
    _, _, z0, z1, _ = V["signs"][0]
    sign("cloScore", -1, 1, total - 7.0, total + 7.0, z0 + 1.0, z1 + 1.0)
    return None, V["foot"][1]


# The Miami Arena's (STYLE=miamiCube), one cube from 1988 to 1999: on each of its four sides
# a color screen under a lit sign, a strip under it, the score and the men's numbers in
# lamps, two signs along its foot. Along the upper deck's front, signs at the middle of
# each side, a line of lamps between two more at each end, bare round the corners
# (arenas/miami-arena/measure, 2026-12-31).
MIAMI = {
    "half": 9.0,
    "foot": (35.5, 38.7),
    "lamps": (38.9, 46.6),
    "strip": (46.8, 48.3),
    "screen": (48.5, 56.9),
    "head": (57.1, 60.1),
    "up": 100.0,
    # The front: as CHARLOTTE's; its signs, feet round from a side's middle.
    "front": (51.0, 323.125, 414.225, 87.1),
    "signs": ((1.0, 14.0, "miaSideA"), (16.0, 29.0, "miaSideB"), (31.0, 44.0, "miaSideC")),
    "z": (26.15, 28.3),
}


def build_miami():
    V = MIAMI
    h = V["half"]
    for name, (w, (z0, z1), px) in {"miaHeadA": (h, V["head"], 22), "miaHeadB": (h, V["head"], 22), "miaStripA": (h, V["strip"], 20), "miaStripB": (h, V["strip"], 20), "miaFootA": (h / 2 - 0.1, V["foot"], 22), "miaFootB": (h / 2 - 0.1, V["foot"], 22)}.items():
        region(name, 2 * w - 0.4, z1 - z0, "name", px=px)
    region("miaScreen", 2 * h - 0.4, V["screen"][1] - V["screen"][0], "main", px=28)
    region("miaLamps", 2 * h - 0.4, V["lamps"][1] - V["lamps"][0], "main", px=32)
    foot, head = V["foot"][0] - 0.25, V["head"][1] + 0.25
    for o in ((0, 1), (1, 0), (0, -1), (-1, 0)):
        face([out_at(o, h, -h, foot), out_at(o, h, h, foot), out_at(o, h, h, head), out_at(o, h, -h, head)], "bezel", (*o, 0))
        k = "B" if o[0] else "A"
        for reg, band in ((f"miaHead{k}", "head"), ("miaScreen", "screen"), (f"miaStrip{k}", "strip"), ("miaLamps", "lamps")):
            z0, z1 = V[band]
            picture(reg, o, (h, h - 0.2, z0), (h, h - 0.2, z1))
        # (Its foot's two, side by side: the first the reader's left.)
        z0, z1 = V["foot"]
        for reg, a, b in (("miaFootA", -h + 0.2, -0.1), ("miaFootB", 0.1, h - 0.2)):
            q = [out_at(o, h + 0.06, u, z) for u, z in ((a, z0), (b, z0), (b, z1), (a, z1))]
            SIDES.append((face(q, "screen", (*o, 0), uvs=WHOLE), reg))
    box = [(CX + sx * h, CY + sy * h) for sx, sy in ((-1, -1), (1, -1), (1, 1), (-1, 1))]
    face([(*c, head) for c in box], "deck", (0, 0, 1))
    face([(*c, foot) for c in box], "bezel", (0, 0, -1))
    wires(6.0, head, V["up"], 0.12)

    sign, total = oval_signs(V["front"])
    z0, z1 = V["z"]
    for a, b, reg in V["signs"]:
        region(reg, b - a, z1 - z0, "name", px=18)
        for sx in (-1, 1):
            for sy in (-1, 1):
                sign(reg, sx, sy, a, b, z0, z1)
    region("miaLine", 36.0, z1 - z0, "name", px=16)
    region("miaEnd", 13.0, z1 - z0, "name", px=18)
    for sx in (-1, 1):
        sign("miaLine", sx, 1, total - 18.0, total + 18.0, z0, z1)
        for sy in (-1, 1):
            sign("miaEnd", sx, sy, total - 33.0, total - 20.0, z0, z1)
    return None, foot


BUILD = {"kohl": build_kohl, "mackey": build_mackey, **dict.fromkeys(CUBES, build_cube), "facet": build_facet, "hollow": build_hollow, "cameo": build_cameo, "garden": build_garden, "tower": build_tower, "halo": build_halo, "ring": build_ring, "wide": build_wide, "corners": build_corners, "lean": build_lean, "drum": build_drum, "comb": build_comb, "round": build_round, "bay": build_bay, "rings": build_rings, "bow": build_bow, "loop": build_loop, "skirt": build_skirt, "quad": build_quad, "belt": build_belt, "tilt": build_tilt, "wrap": build_wrap, "sweep": build_sweep, "hoop": build_hoop, "block": build_block, "clocks": build_clocks, "wedge": build_wedge, "flare": build_flare, "vault": build_vault, "barrel": build_barrel, "oval": build_oval, "tiers": build_tiers, "cushion": build_cushion, "crown": build_crown, "brow": build_brow, "lantern": build_lantern, "egg": build_egg, "bulge": build_bulge, "disc": build_disc, "waist": build_waist, "gable": build_gable, "quarters": build_quarters, "lodge": build_lodge, "fold": build_fold, "wall": build_wall, "hood": build_hood, "slab": build_slab, "gym": build_gym, "bulbs": build_bulbs, "cant": build_cant, "marquee": build_marquee, "taper": build_taper, "trestle": build_trestle, "stadium": build_stadium, "tub": build_tub, "frame": build_frame, "swell": build_swell, "sails": build_sails, "trunk": build_trunk, "billboard": build_billboard, "billow": build_billow, "hoopla": build_hoopla, "visor": build_visor, "prow": build_prow, "turret": build_turret, "keg": build_keg, "sleeve": build_sleeve, "cowl": build_cowl, "funnel": build_funnel, "dials": build_dials, "timer": build_dials, "keystone": build_keystone, "matrix": build_matrix, "arch": build_arch, "archSigns": build_arch, "octagon": build_octagon, "rim": build_rim, "vision": build_vision, "letterbox": build_letterbox, "saucer": build_saucer, "diadem": build_diadem, "goblet": build_goblet, "mast": build_mast, "collar": build_collar, "collarBare": build_collar, "piston": build_piston, "arcoTwo": build_arco, "arcoLcd": build_arco, "arcoLed": build_arco, "coliseumBox": build_coliseum_box, "coliseumLamps": build_coliseum_lamps, "keyEight": build_key_eight, "memorialBox": build_memorial_box, "memorialCube": build_memorial_cube, "pendant": build_pendant, "ribs": build_ribs, "brim": build_brim, "pillow": build_pillow, "hopper": build_hopper, "reunionLamps": build_reunion, "reunionVideo": build_reunion, "marketLamps": build_market, "marketVideo": build_market, **dict.fromkeys(("summitLamps", "summitVideo", "compaqVideo"), build_summit), "meccaCube": build_mecca, "meccaCorner": build_mecca, "richfieldFront": build_richfield, "richfieldCube": build_richfield, "mcnicholsLamps": build_mcnichols, "mcnicholsVideo": build_mcnichols, "mcnicholsPost": build_mcnichols, "charlotteEight": build_charlotte, "saltLamps": build_salt, **dict.fromkeys(("hemisfairPair", "hemisfairLamps", "hemisfairVideo"), build_hemisfair), "miamiCube": build_miami, "bolster": build_pillow, "convex": build_convex, **dict.fromkeys(("sunsPlain", "sunsCube", "sunsEnds"), build_suns), **dict.fromkeys(("omniCube", "omniEight", "omniDrapes"), build_omni), "telscreen": build_telscreen}
if STYLE == "barn":
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from barn_board import live
    live(face, region, SIDES, rod)
else:
    BUILD[STYLE]()
ATLAS_W, ATLAS_H = pack({"telscreen": 1024, "clocks": 256, "bulbs": 1024, "funnel": 1024, "dials": 1024, "timer": 1024, "keystone": 1024, "matrix": 1024, "arch": 1024, "archSigns": 1024, "octagon": 1024, "rim": 1024, "vision": 1024, "saucer": 1024, "coliseumBox": 1024, "coliseumLamps": 1024, "memorialBox": 1024, "memorialCube": 1024, "reunionLamps": 1024, "reunionVideo": 1024, "marketLamps": 1024, "marketVideo": 1024, "summitLamps": 1024, "summitVideo": 1024, "compaqVideo": 1024, "meccaCube": 1024, "meccaCorner": 1024, "richfieldFront": 1024, "richfieldCube": 1024, "mcnicholsLamps": 1024, "mcnicholsVideo": 1024, "mcnicholsPost": 1024, "charlotteEight": 1024, "saltLamps": 1024, "hemisfairPair": 512, "hemisfairLamps": 1024, "hemisfairVideo": 1024, "miamiCube": 1024, "sunsPlain": 512, "sunsCube": 1024, "sunsEnds": 1024, "omniCube": 1024, "omniEight": 1024, "omniDrapes": 1024}.get(STYLE, 2048))
print("atlas", ATLAS_W, "x", ATLAS_H, {k: (r["w"], r["h"]) for k, r in REGIONS.items()})

# Each screen's uv into its region of the atlas (u across, v down from the
# picture's top).
for f, reg in SIDES:
    r = REGIONS[reg]
    # (Never backwards: read from the side it faces, right round as it is
    # there - one under a board from below, its top toward the near side. A
    # ball's leather has nothing to read.)
    at = [loop[S_UV].uv.copy() for loop in f.loops]
    if reg != "ball" and sum(a.x * b.y - b.x * a.y for a, b in zip(at, at[1:] + at[:1])) < 0:
        for loop in f.loops:
            loop[S_UV].uv.y = 1 - loop[S_UV].uv.y
    for loop in f.loops:
        u, v1 = loop[S_UV].uv
        v = 1 - v1
        U = (r["x"] + 0.5 + u * (r["w"] - 1)) / ATLAS_W
        V = (r["y"] + 0.5 + v * (r["h"] - 1)) / ATLAS_H
        loop[S_UV].uv = (U, 1 - V)


def to_object(b, name):
    me = bpy.data.meshes.new(name)
    b.to_mesh(me)
    b.free()
    o = bpy.data.objects.new(name, me)
    scene.collection.objects.link(o)
    return o, me


hob, hme = to_object(housing, "housing")
sob, sme = to_object(screens, "screens")
print("housing", len(hme.vertices), "verts", sum(len(p.vertices) - 2 for p in hme.polygons), "tris; screens", sum(len(p.vertices) - 2 for p in sme.polygons), "tris")

for name, alb, rough in MATS:
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(alb)
    b.inputs["Roughness"].default_value = rough
    if name in ("steel", "trim"):
        b.inputs["Metallic"].default_value = 0.6
    if name in ("screen", "letters"):
        # (Lit by itself: what the building's screens give off on the
        # housing round them, the average of a night's pictures.)
        b.inputs["Emission Color"].default_value = hexrgb(os.environ.get("SCREEN_GLOW", "#b8c4dc"))
        b.inputs["Emission Strength"].default_value = float(os.environ.get("SCREEN_POWER", "1.6"))
    hme.materials.append(m)
    sme.materials.append(m)


# ---- What lights it: the bowl's court lights (as bowl.py has them) and the
# house lights over them; round it the dark building.
def hexmat(name, color, emit=None, strength=0.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes["Principled BSDF"]
    b.inputs["Base Color"].default_value = hexrgb(color)
    b.inputs["Roughness"].default_value = 0.8
    if emit:
        b.inputs["Emission Color"].default_value = hexrgb(emit)
        b.inputs["Emission Strength"].default_value = strength
    return m


def slab(name, pts_list, mat):
    m = bpy.data.meshes.new(name)
    vs, fs = [], []
    for pts in pts_list:
        i = len(vs)
        vs += [(x, -y, z) for x, y, z in pts]
        fs.append(list(range(i, i + len(pts))))
    m.from_pydata(vs, [], fs)
    m.materials.append(mat)
    o = bpy.data.objects.new(name, m)
    scene.collection.objects.link(o)
    return o


X0, X1, Y0, Y1 = -13.0, COURT_W + 13.0, -12.0, 62.0
# (What the floor gives back up: maple - and, "swell", whose pale rim lies
# right over it, that with the dark paint and people round it.)
slab("floor", [[(-60, -60, 0), (160, -60, 0), (160, 110, 0), (-60, 110, 0)]], hexmat("floorMat", {"swell": "#968c7e"}.get(STYLE, "#9a7452")))
wall = hexmat("standsMat", "#16171b")
# (Not round the corners' boards: out over the stands, these would cut
# them - and their camera is in the near stands.)
for (xa, ya), (xb, yb) in () if STYLE in ("corners", "gable", "quarters", "lodge", "disc", "wall", "hood", "gym", "bulbs", "cant", "billboard", "letterbox", "frame", "stadium", "hoopla", "visor", "prow", "turret", "keg", "sleeve", "cowl", "pendant", "pillow", "bolster", "hopper", "convex", "facet", "hollow", "cameo") else (((X0, Y0), (X1, Y0)), ((X1, Y0), (X1, Y1)), ((X1, Y1), (X0, Y1)), ((X0, Y1), (X0, Y0))):
    dx, dy = xb - xa, yb - ya
    ln = math.hypot(dx, dy)
    ox, oy = dy / ln * 60, -dx / ln * 60
    slab("stands", [[(xa, ya, 3.6), (xb, yb, 3.6), (xb + ox, yb + oy, 50), (xa + ox, ya + oy, 50)]], wall)
slab("roof", [[(-80, -80, 130), (180, -80, 130), (180, 130, 130), (-80, 130, 130)]], wall)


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


def add_area(name, at, size, power, color=(1, 0.95, 0.88)):
    ld = bpy.data.lights.new(name, "AREA")
    ld.energy = power
    ld.shape = "RECTANGLE"
    ld.size, ld.size_y = size
    ld.color = color
    ob = bpy.data.objects.new(name, ld)
    ob.location = Vector((at[0], -at[1], at[2]))
    scene.collection.objects.link(ob)


CW_X0, CW_X1, CW_Y0, CW_Y1 = -22.0, COURT_W + 22.0, -26.0, 76.0
LIGHTS = []
for (xa, ya), (xb, yb) in (((CW_X0, CW_Y0), (CW_X1, CW_Y0)), ((CW_X1, CW_Y0), (CW_X1, CW_Y1)), ((CW_X1, CW_Y1), (CW_X0, CW_Y1)), ((CW_X0, CW_Y1), (CW_X0, CW_Y0))):
    n = int(math.hypot(xb - xa, yb - ya) / 9)
    for k in range(n):
        t = (k + 0.5) / n
        LIGHTS.append((xa + (xb - xa) * t, ya + (yb - ya) * t, CZ - 1.2))
COURT_POWER = float(os.environ.get("COURT_POWER", "90000"))
for i, (x, y, z) in enumerate(LIGHTS):
    ax = min(COURT_W - 6, max(6, x)) * 0.6 + COURT_W / 2 * 0.4
    ay = min(44, max(6, y)) * 0.6 + 25 * 0.4
    add_spot(f"court{i}", (x, y, z), (ax, ay, 0), COURT_POWER, 62, 0.55)
if STYLE == "hoop":
    # (Its bright truss stands clear of the court's lights: what the rows out
    # over the stands give it.)
    for sx in (-1, 1):
        for sy in (-1, 1):
            for k in (34, 84):
                add_spot("rows", (COURT_W / 2 + sx * k, 25 + sy * 72, 104), (COURT_W / 2, 25, 74), 60000, 70, 0.8)
if STYLE == "memorialCube":
    # (The board at the end: what the rows by it give it.)
    add_spot("rows", (CX - 120, CY - 28, 62), (CX - 161, CY - 36.5, 48), 25000, 60, 0.8)
if STYLE.startswith("reunion"):
    # (Those on the upper level's front: what the floor and the rows give them.)
    for sx in (-1, 1):
        add_spot("rows", (CX, 25, 60), (CX + sx * 154, 25, 40), 60000, 60, 0.8)
        for x in (0, 60):
            for sy in (-1, 1):
                add_spot("rows", (CX + sx * x, 25, 60), (CX + sx * x, 25 + sy * 98, 40), 40000, 60, 0.8)
if STYLE.startswith("market"):
    # (Those on the round wall: what the rows before them give them.)
    for sx in (-1, 1):
        add_spot("rows", (CX + sx * 90, 25, 70), (CX + sx * 180, 25, 68), 60000, 60, 0.8)
if STYLE.startswith(("summit", "compaq")):
    # (The ends' boards and the fronts' signs: what the floor and the rows give.)
    for sx in (-1, 1):
        add_spot("rows", (CX + sx * 40, 25, 60), (CX + sx * 150, 25, 66), 60000, 70, 0.8)
    for sy in (-1, 1):
        add_spot("rows", (CX, 25, 60), (CX, 25 + sy * 93, 32), 40000, 80, 0.8)
if STYLE.startswith("mcnichols"):
    # (The ends' boards and the fronts' signs: what the floor and the rows give.)
    for sx in (-1, 1):
        add_spot("rows", (CX + sx * 50, 25, 58), (CX + sx * 160, 25, 32), 60000, 70, 0.8)
    for sy in (-1, 1):
        add_spot("rows", (CX, 25, 58), (CX, 25 + sy * 113, 34), 50000, 90, 0.8)
if STYLE.startswith("hemisfair"):
    # (Those out over the rows: what the floor and the rows give.)
    for s in (-1, 1):
        k = (0, s) if STYLE == "hemisfairPair" else (s, 0)
        add_spot("rows", (CX + k[0] * 30, CY + k[1] * 30, 58), (CX + k[0] * 110, CY + k[1] * 110, 40), 60000, 100, 0.8)
if STYLE == "miamiCube":
    # (The front's signs: what the floor and the rows give.)
    for sx in (-1, 1):
        add_spot("rows", (CX + sx * 30, 25, 45), (CX + sx * 137, 25, 27), 40000, 80, 0.8)
    for sy in (-1, 1):
        add_spot("rows", (CX, 25, 45), (CX, 25 + sy * 91, 27), 30000, 90, 0.8)
if STYLE == "saltLamps":
    # (The ends' walls: what the floor and the rows give.)
    for sx in (-1, 1):
        add_spot("rows", (CX + sx * 60, 25, 62), (CX + sx * 170, 25, 44), 50000, 70, 0.8)
if STYLE == "charlotteEight":
    # (The front's signs: what the floor and the rows give.)
    for sx in (-1, 1):
        for sy in (-1, 1):
            add_spot("rows", (CX + sx * 30, 25 + sy * 20, 62), (CX + sx * 120, 25 + sy * 100, 45), 90000, 90, 0.8)
if STYLE.startswith("mecca"):
    # (Those over the ends and in the corners: what the floor and the rows give.)
    for sx in (-1, 1):
        add_spot("rows", (CX + sx * 30, 25, 58), (CX + sx * 73, 25, 40), 25000, 60, 0.8)
        add_spot("rows", (CX + sx * 96, 25 + sx * 62, 58), (CX + sx * 122, 25 + sx * 104, 39), 30000, 60, 0.8)
if STYLE == "richfieldFront":
    # (What the boxes and the rows under it give.)
    for sy in (-1, 1):
        add_spot("rows", (CX, 25 + sy * 80, 60), (CX, 25 + sy * 129, 80), 12000, 70, 0.8)
if STYLE == "sunsEnds":
    # (What the floor and the rows give those at the ends and over the far side.)
    for sx in (-1, 1):
        add_spot("rows", (CX + sx * 90, 25, 50), (CX + sx * 172, 25, 46), 60000, 70, 0.8)
        add_spot("rows", (CX + sx * 60, -30, 50), (CX + sx * 122, -81, 52), 25000, 60, 0.8)
    add_spot("rows", (CX, -50, 52), (CX, -116, 61), 25000, 70, 0.8)
if STYLE in ("omniEight", "omniDrapes"):
    # (Those on the walls in the corners: what the rows before them give.)
    for sx, sy in ((1, -1), (-1, 1), (1, 1), (-1, -1)):
        add_spot("rows", (CX + sx * 62, 25 + sy * 62, 78), (CX + sx * 126, 25 + sy * 126, 76), 60000, 100, 0.8)
if STYLE == "telscreen":
    # (The signs over the right end: what the floor and the rows give them.)
    add_spot("rows", (CX + 90, 25, 60), (CX + 171, 25, 63), 40000, 70, 0.8)
if STYLE.startswith("arco"):
    # (The backs of its corners' boards: the floodlights out over the stands.)
    for sx in (-1, 1):
        for sy in (-1, 1):
            for x, y in ((50, 120), (108, 56)):
                add_spot("rows", (COURT_W / 2 + sx * x, 25 + sy * y, 78.5), (COURT_W / 2 + sx * 74, 25 + sy * 76, 68), 60000, 60, 0.8)
HOUSE = float(os.environ.get("HOUSE_POWER", "0.3"))
for cx, cy, sx, sy in (
    ((X0 + X1) / 2, Y0 - 32, X1 - X0 + 40, 40),
    ((X0 + X1) / 2, Y1 + 32, X1 - X0 + 40, 40),
    (X0 - 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
    (X1 + 32, (Y0 + Y1) / 2, 40, Y1 - Y0 + 40),
):
    add_area("house", (cx, cy, CZ + 10), (sx, sy), 260000 * HOUSE)
world = bpy.data.worlds.new("world")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.004, 0.004, 0.005, 1)
scene.world = world

scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
scene.cycles.max_bounces = 4
scene.view_settings.view_transform = "AgX"
try:
    scene.view_settings.look = "AgX - Medium High Contrast"
except Exception:
    pass
scene.view_settings.exposure = float(os.environ.get("EXPOSURE", "-0.3"))

CAMS = {
    # From the near stands, level with it.
    "main": ((47, 105, 40), (47, 25, 36), 40),
    # From under it, out on the floor.
    "under": ((60, 40, 6), (47, 25, 32), 60),
    # Wide from the corner, high.
    "wide": ((120, 85, 55), (47, 25, 34), 40),
    # The leaning one's: from a seat up high, and from down by the floor.
    "leanHigh": ((66, 158, 84), (47, 25, 65), 40),
    # The bay's: from an end's upper deck, out wide, and from the floor seats.
    "bayEnd": ((255, 40, 104), (47, 25, 62), 40),
    "bayWide": ((190, 190, 110), (47, 25, 66), 52),
    "bayLow": ((47, 60, 5), (47, 20, 48), 62),
    # The bow's: from a side seat, from under a corner of it.
    "bow": ((13.4, 148.3, 55.5), (47, 25, 61), 40),
    # The wedge's: where the photo it was measured on was taken.
    "wedge": ((-33.4, 163.5, 70.5), (47, 25, 56), 32),
    "flare": ((116.0, -92.0, 34.0), (47, 25, 55), 34),
    "vault": ((-60.0, 100.0, 45.0), (47, 25, 56), 40),
    # The crown's: from the photo it was checked on, and from the floor seats.
    "crown": ((208.99, 115.8, 70.17), (47, 25, 52), 20),
    "crownLow": ((60, 60, 6), (47, 25, 50), 60),
    "vaultLow": ((20.0, 62.0, 6.0), (47, 25, 48), 60),
    "flareLow": ((75.0, 62.0, 6.0), (47, 25, 52), 60),
    "wedgeEnd": ((205.0, 40.0, 62.0), (47, 25, 58), 34),
    # The belts': where a real photo of it was taken, and from the floor seats.
    "belt": ((-67.8, -87.5, 39.7), (47, 25, 60), 26),
    "beltLow": ((58, 62, 6), (47, 25, 58), 60),
    "bowLow": ((100, 62, 8), (47, 25, 62), 62),
    "leanLow": ((68, 60, 6), (47, 25, 60), 75),
    # The wrap's: where a photo of it was taken.
    "wrap": ((186.0, 147.0, 68.0), (47, 25, 55), 40),
    "wrapLow": ((70, 60, 6), (47, 25, 50), 55),
    # The block's: from a lower bowl seat and from the floor.
    "block": ((48.2, 113.8, 25.1), (47, 25, 60), 50),
    "blockLow": ((-26.1, 6.9, 5.0), (47, 25, 55), 60),
    # The waist's: where two photos of it were taken, and from the floor seats.
    "waist": ((74.4, 171.9, 82.3), (47, 25, 58), 34),
    "waistB": ((-71.3, -71.7, 64.0), (47, 25, 58), 34),
    "waistLow": ((60, 62, 6), (47, 25, 52), 72),
    # The hoop's: where a photo of it was taken, and from the floor seats.
    "hoop": ((-113.2, -10.5, 36.1), (47, 25, 60), 34),
    "hoopLow": ((72, 62, 6), (47, 25, 52), 72),
    # The two rings': where three real photos of it were taken.
    "loopK": ((-81.9, -44.6, 23.8), (47, 25, 58), 32),
    "loopF": ((191.9, -39.5, 35.1), (47, 25, 58), 32),
    "loopLow": ((60, 62, 6), (47, 25, 55), 75),
    # The egg's: from the row where a photo of it was taken, from the floor.
    "egg": ((-102.0, 84.0, 49.5), (47, 18, 62), 97),
    "eggEnd": ((205.0, 25.0, 66.0), (47, 25, 70), 70),
    "eggLow": ((90.0, 62.0, 6.0), (-10, 25, 75), 95),
    # The oval's: where two photos of it were taken, and from the floor seats.
    # The gable's: down the building at one, from the floor.
    "gable": ((150, 25, 45), (-82, 25, 58), 34),
    "gableLow": ((60, 40, 6), (181, 25, 50), 50),
    # The quarters': where a photo of them was taken.
    "quarters": ((-104.0, 18.2, 56.6), (47, 18.6, 21.0), 68),
    # The lodge's: the near right one, and the far right one, from the floor.
    "lodge": ((47, 25, 20), (125, 105, 36), 40),
    "lodgeFar": ((47, 60, 25), (126, -54, 38), 40),
    # The fold's: from the near stands' corner, and the one on the right wall.
    "fold": ((78, 85, 28), (47, 25, 27), 30),
    "foldWall": ((60, 25, 20), (132, 52, 29), 30),
    # The wall's: each end's, from the floor.
    "wallLeft": ((60, 25, 18), (-39, 30, 33), 40),
    "wallRight": ((30, 25, 18), (133, 12, 31), 40),
    # The slab's: from the near stands' corner, and the one on the left wall.
    "slab": ((82, 95, 15.5), (47, 25, 30), 30),
    "gym": ((30, 25, 12), (106, 25, 15), 50),
    "bulbs": ((30, 25, 12), (-12, 40, 15), 50),
    # The cant's: from the floor under the left basket, and the ones on the wall.
    "cant": ((-8, 38, 5), (47, 25, 27), 32),
    "cantWall": ((60, 25, 18), (132, 25, 26), 45),
    "slabWall": ((40, 25, 10), (-11, 9, 26), 30),
    # The hood's: from a photo's place, and one on the wall.
    "hood": ((13.8, 84.0, 17.6), (47, 25, 30), 40),
    # The marquee's: where two photos of it were taken; one on a corner's wall.
    "marquee": ((191.6, 116.2, 45.2), (47, 25, 37), 14),
    # The frame's: from where two photos of it were taken; an end's wall.
    "frame": ((20.0, 25.0, 6.0), (47, 25, 38), 28),
    "frameFar": ((93.5, 75.0, 8.0), (47, 25, 40), 40),
    "frameWall": ((60, 40, 10), (-43, 25, 38), 50),
    "frameWay": ((70, 25, 8), (125, -4, 9), 60),
    # The trunk's: where a video of it was taken; from the floor.
    "trunk": ((161.2, 102.4, 32.6), (67.7, 28.5, 18.2), 58.5),
    "trunkLow": ((66, 58, 6), (47, 25, 39), 60),
    # The sails': where two photos of them were taken, from the floor, from the
    # near stands at one of the corners'.
    "sails": ((131.0, 63.7, 5.5), (48.8, 46.2, 37.6), 66.6),
    "sailsB": ((130.3, 65.4, 3.9), (60.7, 28.9, 47.7), 61.3),
    "sailsSide": ((47, 165, 76), (47, 25, 50), 34),
    "sailsCorner": ((47, 25, 40), (168.6, 92.3, 86.3), 40),
    # The Forum's three: from where photos of them were taken, from the floor.
    "arch": ((-109.0, 34.2, 31.9), (47, 25, 41), 24),
    "archLow": ((75, 62, 6), (47, 25, 41), 44),
    "rim": ((-50.0, 100.0, 17.4), (47, 25, 38), 20),
    "vision": ((8.0, 96.0, 34.0), (47, 25, 45), 44),
    # Oakland's three: from where photos of them were taken, from the floor.
    "saucer": ((-50.0, 24.0, 41.0), (47, 25, 32), 26),
    "saucerLow": ((75, 62, 6), (47, 25, 32), 50),
    "diadem": ((-20.0, 118.0, 47.0), (47, 25, 47), 24),
    "diademLow": ((62, 62, 6), (47, 25, 46), 60),
    "goblet": ((-60.0, 120.0, 42.0), (47, 25, 45), 20),
    "mast": ((-40.0, 120.0, 40.0), (47, 25, 46), 24),
    "mastLow": ((62, 62, 6), (47, 25, 45), 60),
    "collarBare": ((190.0, 40.0, 82.0), (47, 25, 54), 24),
    "collar": ((190.0, 40.0, 82.0), (47, 25, 54), 24),
    "collarLow": ((62, 75, 6), (47, 25, 48), 60),
    "piston": ((147.0, 115.0, 45.0), (47, 25, 52), 30),
    "pistonLow": ((62, 75, 6), (47, 25, 50), 60),
    "gobletCorner": ((60, 25, 40), (-64, -2, 69), 30),
    "gobletLow": ((62, 62, 6), (47, 25, 44), 60),
    "octagon": ((51.9, 146.4, 33.8), (47, 25, 40), 18),
    "octagonLow": ((-65.1, -25.2, 16.1), (47, 25, 40), 22),
    "octagonEnd": ((47, 25, 40), (231, 25, 56), 40),
    # The taper's: from two seats photos of it were taken in; from the floor.
    "taper": ((45.1, -108.8, 47.7), (47, 25, 41), 17),
    "taperSide": ((-73.8, 113.5, 29.7), (47, 25, 41), 14),
    # The billow's: as three pictures of it were taken; one on a corner's pier.
    "billow": ((250.0, 21.0, 20.0), (47, 25, 37), 14),
    "billowSide": ((-60.0, 120.0, 22.0), (47, 25, 37), 20),
    "billowLow": ((62, 62, 6), (47, 25, 36), 50),
    "billowWall": ((60, 40, 30), (171, -99, 79), 20),
    "taperLow": ((62, 62, 6), (47, 25, 39), 50),
    "marqueeLow": ((75, 62, 6), (47, 25, 37), 40),
    "marqueeWall": ((100, 80, 40), (178, 129, 52), 30),
    "hoodWall": ((60, 25, 6), (103, -16, 9), 30),
    # The bulge's: from a seat upstairs, from the floor.
    "bulge": ((118, 95, 45), (47, 25, 54), 42),
    "bulgeLow": ((47, 66, 6), (47, 25, 50), 70),
    # The swell's: from the floor by its corner, from a seat upstairs.
    "swellLow": ((103, -2, 5), (45, 27, 33), 60),
    "swell": ((130, 85, 60), (47, 25, 35), 32),
    # The hoopla's: from the floor, from where a photo of it was taken.
    "hooplaLow": ((62, 62, 6), (47, 25, 38), 50),
    "hoopla": ((-9.7, 85.1, 16.4), (47, 25, 30), 60),
    # The visor's: from where a photo of it was taken, from the floor; the one
    # over the far side.
    "visor": ((-63.0, 140.0, 55.0), (47, 25, 46), 18),
    "prow": ((-30.0, 100.0, 34.0), (47, 25, 50), 30),
    "turret": ((-30.0, 100.0, 34.0), (47, 25, 41), 30),
    "keg": ((-30.0, 100.0, 30.0), (47, 25, 35), 30),
    # The sleeve's: where two photos of it were taken.
    "sleeve": ((81.1, 103.3, 28.3), (47, 25, 42), 42),
    # The cowl's: from a seat, and from under it.
    "cowl": ((-30.0, 100.0, 34.0), (47, 25, 38), 30),
    "cowlLow": ((-10.8, 29.0, 4.0), (47, 25, 34), 40),
    # The pillow's: from a seat, and where a photo from the floor was taken.
    "pillow": ((-30.0, 100.0, 34.0), (47, 25, 45), 30),
    "bolsterLow": ((-12.0, 40.0, 5.0), (47, 25, 45), 40),
    "convex": ((-30.0, 100.0, 34.0), (47, 25, 45), 30),
    "facet": ((85.0, 105.0, 24.0), (47, 25, 38), 28),
    "hollow": ((95.0, 88.0, 26.0), (47, 25, 50), 38),
    "hollowLow": ((50, 66.5, 13.4), (47, 25, 47), 60),
    "facetWide": ((46.3, 109.5, 19.4), (47, -20, 38), 92),
    # (Where the photos it was measured on were taken: its sides, its inside.)
    "convexLow": ((125.0, -2.0, 5.5), (47, 25, 41.0), 24),
    # The cameo's: from a seat, from the floor.
    "cameo": ((10.0, 110.0, 30.0), (47, 25, 36), 24),
    "cameoLow": ((78.0, 62.0, 5.0), (47, 25, 35), 44),
    "hopper": ((-2.0, 120.0, 34.0), (47, 25, 40), 20),
    "pillowLow": ((-4.3, 25.4, 4.9), (47, 25, 42), 46),
    "sleeveLow": ((-20.0, 60.0, 5.0), (47, 25, 42), 55),
    "visorLow": ((62, 62, 6), (47, 25, 45), 50),
    "visorSide": ((47, 40, 6), (47, -107, 73), 28),
    "bulgeWide": ((47, 25, 60), (200, -20, 88), 90),
    # The cushion's: from the floor seats, from where a photo of it was taken.
    "cushion": ((60, 64, 6), (47, 25, 48), 72),
    "cushionHigh": ((26.2, 178.1, 78.4), (47, 25, 48), 40),
    "oval": ((76.2, -74.8, 23.0), (47, 25, 52), 50),
    "ovalHigh": ((45.2, -165.6, 100.4), (47, 25, 50), 40),
    # The tiers': from a lower bowl seat's.
    "tiers": ((-60.0, 95.0, 30.0), (47, 25, 66), 40),
    "ovalLow": ((62, 62, 6), (47, 25, 52), 72),
    # The left stanchion's clock, from the near side, low.
    "clock": ((-1, 38, 11), (-8.7, 25, 13), 30),
    # And from the far side, toward the right end.
    "clockFar": ((90, 10, 12), (102.7, 25, 13), 30),
    # Where Alex's photo 08 of Chaifetz Arena was taken (its camera fit to
    # the court's lines), for the corners.
    "photo08": ((32.3, 109.8, 30.5), (44.2, 15.5, -0.5), 86.3),
}


def camera(name):
    (ax, ay, az), (lx, ly, lz), fov = CAMS[name]
    c = bpy.data.cameras.new(name)
    c.angle = math.radians(fov)
    c.clip_start = 0.1
    c.clip_end = 1000
    o = bpy.data.objects.new(name, c)
    o.location = Vector((ax, -ay, az))
    d = Vector((lx, -ly, lz)) - o.location
    o.rotation_euler = d.to_track_quat("-Z", "Y").to_euler()
    scene.collection.objects.link(o)
    return o


if PREVIEW:
    scene.cycles.samples = int(os.environ.get("SAMPLES", "32"))
    scene.cycles.use_denoising = True
    scene.render.resolution_x = int(os.environ.get("RES_X", "960"))
    scene.render.resolution_y = int(os.environ.get("RES_Y", "540"))
    for name in PREVIEW:
        scene.camera = camera(name)
        scene.render.filepath = os.path.join(OUT, f"board-{STYLE}-{name}.png")
        bpy.ops.render.render(write_still=True)
        print("rendered", name)


# ---- THE GAME'S (EXPORT): the light baked into a picture - the light alone,
# no colors - and the board with where each point of it is in it.
#
# The file (see scoreboard.ts), little-endian:
#   header: "BORD", version, points, indices (u32 each); feet a unit of
#     position, the brightest light (f32 each); bytes an index, the
#     lightmap's size, bytes of the note after it (u32 each)
#   the note: JSON - the atlas's size, its regions (where each picture is
#     in it, how many feet of screen it is), the box round it all; padded
#     to 4 with spaces
#   points: x, y, z (i16 each, in units) and a pad; u, v (u16 each: a
#     screen's place in the atlas); its place in the lightmap (u16 each);
#     its material and which way it faces (x, y, z, 0-255 for -1 to 1)
#     (u8 each)
#   indices: the triangles, padded to 4


def png(path, rgb):
    """An RGB picture as a PNG, each row filtered whichever way leaves the
    least to store."""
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


def guides(me):
    pos = np.zeros((LM, LM, 3), dtype=np.float32)
    nrm = np.zeros((LM, LM, 3), dtype=np.float32)
    cov = np.zeros((LM, LM), dtype=bool)
    me.calc_loop_triangles()
    lml = me.uv_layers["lm"].data
    for tri in me.loop_triangles:
        P = np.array([me.vertices[me.loops[li].vertex_index].co for li in tri.loops], dtype=np.float64)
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
        pos[yy, xx] = w @ P
        nrm[yy, xx] = tuple(tri.normal)
        cov[yy, xx] = True
    return pos, nrm, cov


def denoise(me, layer, R=4):
    """The bake's grain smoothed out: each texel the mean of those round it
    on the lightmap near it on the board and facing the same way."""
    pos, nrm, cov = guides(me)
    area3 = sum(p.area for p in me.polygons)
    texel = math.sqrt(area3 / max(1, cov.sum()))
    sp, ss = 2.5 * texel, R / 2.0
    pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
    P, Nn, C, L = pad(pos), pad(nrm), pad(cov.astype(np.float32)), pad(layer)
    acc = np.zeros_like(layer)
    wsum = np.zeros((LM, LM), dtype=np.float32)
    for dy in range(-R, R + 1):
        for dx in range(-R, R + 1):
            if dx * dx + dy * dy > R * R:
                continue
            sl = (slice(R + dy, R + dy + LM), slice(R + dx, R + dx + LM))
            d2 = ((P[sl] - pos) ** 2).sum(axis=2)
            nn = np.clip((Nn[sl] * nrm).sum(axis=2), 0, 1) ** 16
            w = np.exp(-(dx * dx + dy * dy) / (2 * ss * ss)) * np.exp(-d2 / (2 * sp * sp)) * nn * C[sl]
            wsum += w
            acc += w[..., None] * L[sl]
    o = np.where(cov[..., None], acc / np.maximum(wsum, 1e-6)[..., None], 0)
    have = cov.copy()
    for _ in range(6):
        s = np.zeros_like(o)
        n = np.zeros((LM, LM), dtype=np.float32)
        for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1), (-1, -1), (-1, 1), (1, -1), (1, 1)):
            s += np.roll(np.roll(o * have[..., None], dy, axis=0), dx, axis=1)
            n += np.roll(np.roll(have, dy, axis=0), dx, axis=1)
        grow = (~have) & (n > 0)
        o[grow] = s[grow] / n[grow][..., None]
        have |= grow
    print("texel", round(texel, 4), "ft; covered", int(cov.sum()))
    return o.astype(np.float32)


def export_board(path):
    # (Letters lying under a ceiling are seen through all round: the ceiling's
    # light as if they weren't there, neither lit by them nor in their shadow.)
    ghost = bpy.data.materials.new("ghost")
    ghost.use_nodes = True
    ghost.node_tree.nodes["Principled BSDF"].inputs["Alpha"].default_value = 0.0
    sme.materials.append(ghost)
    flat = [p for p in sme.polygons if p.material_index == MAT["letters"] and p.normal.z < -0.9]
    for p in flat:
        p.material_index = len(MATS)
    # The housing's lightmap: unwrapped, its light baked.
    lm = hme.uv_layers.new(name="lm")
    hme.uv_layers.active = lm
    bpy.context.view_layer.objects.active = hob
    for o in scene.objects:
        o.select_set(o is hob)
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    t0 = time.time()
    bpy.ops.uv.smart_project(angle_limit=math.radians(66), island_margin=0.0, area_weight=0.0, correct_aspect=True, scale_to_bounds=False)
    bpy.ops.uv.pack_islands(rotate=True, margin_method="FRACTION", margin=3.0 / LM, shape_method="CONCAVE")
    bpy.ops.object.mode_set(mode="OBJECT")
    print("unwrapped", round(time.time() - t0, 1), "s")

    img = bpy.data.images.new("light", LM, LM, alpha=False, float_buffer=True)
    for m in hme.materials:
        if m.name == "screen":
            continue
        n = m.node_tree.nodes.new("ShaderNodeTexImage")
        n.image = img
        m.node_tree.nodes.active = n
    scene.cycles.samples = SAMPLES
    scene.render.bake.margin = 3
    scene.render.bake.target = "IMAGE_TEXTURES"
    t0 = time.time()
    with bpy.context.temp_override(selected_objects=[hob], selected_editable_objects=[hob], active_object=hob, object=hob):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="IMAGE_TEXTURES", margin=3)
    print("baked", round(time.time() - t0, 1), "s")
    a = np.zeros(LM * LM * 4, dtype=np.float32)
    img.pixels.foreach_get(a)
    light = a.reshape(LM, LM, 4)[::-1, :, :3]
    for p in flat:
        p.material_index = MAT["letters"]
    t0 = time.time()
    light = denoise(hme, light)
    print("denoised", round(time.time() - t0, 1), "s")
    bmax = float(np.percentile(light.max(axis=2), 99.7) * 1.15) or 1.0
    enc = np.clip(np.round(255 * np.sqrt(np.clip(light / bmax, 0, 1))), 0, 255).astype(np.uint8)
    light_path = path[: -len(".bin")] + "-light.png"
    png(light_path, enc)

    index, pos, uvs, lms, mats, tris = {}, [], [], [], [], []
    for me, has_lm in ((hme, True), (sme, False)):
        me.calc_loop_triangles()
        uvl = me.uv_layers["uv"].data
        lml = me.uv_layers["lm"].data if has_lm else None
        for tri in me.loop_triangles:
            poly = me.polygons[tri.polygon_index]
            mid = poly.material_index
            nrm = tuple(round(127.5 + 127.5 * c) for c in (poly.normal.x, -poly.normal.y, poly.normal.z))
            ids = []
            for li in tri.loops:
                vi = me.loops[li].vertex_index
                uv = tuple(round(c, 6) for c in uvl[li].uv)
                luv = tuple(round(c, 6) for c in lml[li].uv) if has_lm else (0.0, 0.0)
                k = (has_lm, vi, uv, luv, mid, nrm)
                if k not in index:
                    index[k] = len(pos)
                    co = me.vertices[vi].co
                    pos.append((co.x, -co.y, co.z))
                    uvs.append((uv[0], 1 - uv[1]))
                    lms.append((luv[0], 1 - luv[1]))
                    mats.append((mid, *(min(255, max(0, c)) for c in nrm)))
                ids.append(index[k])
            tris.extend(reversed(ids))
    nv = len(pos)
    wide = nv > 65535
    # (Feet in units of 1/256 - or, a board out over the corners of the
    # bowl, 1/128; out at its ends, 1/64.)
    far = np.abs(np.array(pos)).max()
    POS = 256.0 if far < 120 else 128.0 if far < 255 else 64.0
    p = np.array(pos) * POS
    assert np.abs(p).max() < 32767, "too big for its units"
    P = np.array(pos)
    note = {
        "style": STYLE,
        "atlas": [ATLAS_W, ATLAS_H],
        "regions": {k: {kk: r[kk] for kk in ("x", "y", "w", "h", "kind", "ft")} for k, r in REGIONS.items()},
        "box": [round(float(v), 2) for v in (*P.min(axis=0), *P.max(axis=0))],
    }
    nb = json.dumps(note, separators=(",", ":")).encode()
    nb += b" " * (-len(nb) % 4)
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIffIII", b"BORD", 1, nv, len(tris), 1 / POS, bmax, 4 if wide else 2, LM, len(nb)))
        f.write(nb)
        pts = np.zeros((nv, 4), dtype="<i2")
        pts[:, :3] = p.round()
        f.write(pts.tobytes())
        f.write((np.clip(np.array(uvs), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write((np.clip(np.array(lms), 0, 1) * 65535).round().astype("<u2").tobytes())
        f.write(np.array(mats, dtype=np.uint8).tobytes())
        ia = np.array(tris, dtype="<u4" if wide else "<u2")
        f.write(ia.tobytes())
        if ia.nbytes % 4:
            f.write(b"\0\0")
    print("wrote", path, "points", nv, "tris", len(tris) // 3, "bytes", os.path.getsize(path), "light", light_path, os.path.getsize(light_path), "bmax", round(bmax, 4))


if EXPORT:
    export_board(EXPORT)
