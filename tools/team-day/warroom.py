# A TOOL, not part of the game: the team's war room, for the team's day in
# 3D (see src/ui/views/LiveGame/court3d/teamDay/) - as the reference photos
# have it (the project's team-day/refs/war-room/): a conference room in the
# team's offices on the day of the draft, of the trade deadline, of free
# agency. A long table, high-backed leather chairs round it, laptops and
# stat sheets and binders and phones and bottles all over it; on one end
# wall the board - names on magnets, in columns; on the long wall a big
# TV over a credenza, the team's logo on dark panels along from it; another
# TV on a cart in the corner; the other end a wall of glass onto the
# hallway, a frosted band across it; windows down the last wall, their
# shades most of the way down; carpet, a ceiling of tiles with flat lights
# in it.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on when the game draws it.
# The lights overhead are its own; the day in at the windows is the "cove"
# light - the game's to turn down for a night.
#
#   x along the table, the game's y across it (the board's wall at -x, the
#   TV's wall at -y, the windows at +y), z up from the floor; the middle of
#   the table over (0, 0).
#
#   python runbpy.py tools/team-day/warroom.py -- <out dir>
#     PREVIEW=wide,board,table: Cycles pictures of it in a team's colors
#     EXPORT=public/img/team-day/warroom.bin: the game's room (see roomkit)
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(23)

# THE MATERIALS (see warRoomScene.ts WAR_STYLE for their colors in the
# game): the team's own - the wall behind the logos, the binders, the caps -
# as a dark team's would be, for the bake.
MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("carpet", "#3d4046", 0.95, None),
    ("wall", "#dcd9d1", 0.85, None),
    ("accent", "#27384f", 0.85, None),
    ("base", "#2a2b2e", 0.6, None),
    ("ceilTile", "#e6e5e0", 0.95, None),
    ("grid", "#c9c9c4", 0.6, None),
    ("lightPanel", "#ffffff", 0.5, ("#fff4e4", 9.0)),
    ("downlight", "#ffffff", 0.5, ("#ffeeda", 12.0)),
    ("trim", "#e9e9e6", 0.5, None),
    ("grille", "#b9b9b5", 0.6, None),
    ("table", "#6e4a2e", 0.3, None),
    ("tableEdge", "#3f2a1a", 0.4, None),
    ("tableInlay", "#17181b", 0.35, None),
    ("tableBase", "#2c2d31", 0.5, None),
    ("chair", "#17181b", 0.5, None),
    ("chairFrame", "#9da0a5", 0.3, None),
    ("caster", "#101113", 0.5, None),
    ("tvFrame", "#0d0e10", 0.4, None),
    ("screen", "#08090b", 0.3, None),
    ("panel", "#15171c", 0.9, None),
    ("wallLogo", "#15171c", 0.9, None),
    ("board", "#f4f5f2", 0.25, None),
    ("boardFrame", "#b9bcc1", 0.35, None),
    ("marker", "#1d1f24", 0.5, None),
    ("credenza", "#5b3a20", 0.4, None),
    ("credenzaTop", "#2b2c30", 0.35, None),
    ("steel", "#b4b7bc", 0.3, None),
    ("machine", "#1a1b1e", 0.4, None),
    ("laptop", "#b4b7bc", 0.35, None),
    ("laptopDark", "#2a2c31", 0.4, None),
    ("keys", "#232428", 0.6, None),
    ("sheet", "#f2f1ec", 0.8, None),
    ("legal", "#e8d77a", 0.8, None),
    ("binder", "#27384f", 0.5, None),
    ("binderB", "#17181b", 0.5, None),
    ("folder", "#d8c49a", 0.8, None),
    ("phone", "#141518", 0.4, None),
    ("pen", "#1c2f6b", 0.4, None),
    ("bottle", "#cfe2ec", 0.15, None),
    ("bottleCap", "#f1f1ee", 0.5, None),
    ("cup", "#f4f3ef", 0.7, None),
    ("cupLid", "#26272b", 0.5, None),
    ("cap", "#27384f", 0.8, None),
    ("capBrim", "#17181b", 0.8, None),
    ("box", "#c9a877", 0.8, None),
    ("glass", "#27323b", 0.08, None),
    ("frost", "#c3ccd0", 0.6, None),
    ("mullion", "#17181b", 0.4, None),
    ("window", "#ffffff", 0.5, ("#dce9ff", 4.0)),
    ("blind", "#e3e1da", 0.9, None),
    ("sill", "#d2d0c8", 0.5, None),
    ("pot", "#d6d3cc", 0.6, None),
    ("soil", "#2e241b", 0.9, None),
    ("leaf", "#2f5a34", 0.6, None),
    ("bin", "#8f8a7c", 0.4, None),
    ("plate", "#e9e8e3", 0.5, None),
]
set_materials(MATS)

# THE ROOM (feet): half its length and width, how high its ceiling; the
# table - half its length and width, how high its top; the windows' sill
# and head.
HX, HY, H = 17.0, 11.0, 9.5
TX, TY, TZ = 9.5, 2.6, 2.5
SILL, HEAD = 0.7, 8.7

FAR = Run((-HX, -HY), (HX, -HY))
NEAR = Run((HX, HY), (-HX, HY))
LEFT = Run((-HX, HY), (-HX, -HY))
RIGHT = Run((HX, -HY), (HX, HY))


def panel(c, n, up, w, h, mat, r=None, logo=False):
    """A flat picture w x h about c, facing along n, `up` its top's way:
    slot r of the atlas on it (or all of the logo), the right way round for
    whoever looks at it."""
    C, N, U = Vector(c), Vector(n).normalized(), Vector(up).normalized()
    R_ = (-N).cross(U).normalized()
    tl, tr = C - R_ * (w / 2) + U * (h / 2), C + R_ * (w / 2) + U * (h / 2)
    br, bl = C + R_ * (w / 2) - U * (h / 2), C - R_ * (w / 2) - U * (h / 2)
    st = [(0, 0), (1, 0), (1, 1), (0, 1)]
    if logo or r is None:
        uvs = [(s, 1 - t) for s, t in st]
    else:
        W_, H_ = ATLAS
        uvs = [((r["x"] + s * r["w"]) / W_, 1 - (r["y"] + t * r["h"]) / H_) for s, t in st]
    return face([tuple(tl), tuple(tr), tuple(br), tuple(bl)], mat, normal=tuple(N), uvs=uvs)


# ---- the floor, the ceiling -------------------------------------------------
face([P(-HX, -HY, 0), P(HX, -HY, 0), P(HX, HY, 0), P(-HX, HY, 0)], "carpet", normal=(0, 0, 1))
# Its tiles, two feet square, and the grid between them - all in the one
# flat ceiling (the grid's bars too thin for the light baked on them alone:
# a piece of the ceiling's, they have its light).
def cuts(lo, hi):
    out = [lo]
    for i in range(1, round((hi - lo) / 2)):
        v = lo + 2.0 * i
        out += [v - 0.045, v + 0.045]
    return out + [hi]


XS, YS = cuts(-HX, HX), cuts(-HY, HY)
for i in range(len(XS) - 1):
    for j in range(len(YS) - 1):
        x0, x1, y0, y1 = XS[i], XS[i + 1], YS[j], YS[j + 1]
        bar = (x1 - x0) < 0.2 or (y1 - y0) < 0.2
        face([P(x0, y0, H), P(x1, y0, H), P(x1, y1, H), P(x0, y1, H)], "grid" if bar else "ceilTile", normal=(0, 0, -1))
# The lights in it: flat panels, a tile each.
LIGHTS = [(x, gy) for x in (-12.0, -6.0, 0.0, 6.0, 12.0) for gy in (-6.0, 0.0, 6.0)]
for x, gy in LIGHTS:
    box(P(x, gy, H - 0.03), (2.0, 2.0, 0.05), "trim")
    face([P(x - 0.9, gy - 0.9, H - 0.06), P(x + 0.9, gy - 0.9, H - 0.06), P(x + 0.9, gy + 0.9, H - 0.06), P(x - 0.9, gy + 0.9, H - 0.06)], "lightPanel", normal=(0, 0, -1))
# Small round ones along the board's wall and the logos': a wash down each.
DOWN = [(-HX + 1.6, gy) for gy in (-6.0, -2.0, 2.0, 6.0)] + [(x, -HY + 1.6) for x in (-12.6, -1.4, 1.6, 6.3, 11.0, 15.0)]
for x, gy in DOWN:
    ring(P(x, gy, H - 0.02), 0.2, 0.3, "trim", n=14)
    ring(P(x, gy, H - 0.03), 0.0, 0.2, "downlight", n=14)
# The air's grilles.
for x, gy in ((-9.0, 4.0), (9.0, -4.0)):
    box(P(x, gy, H - 0.02), (1.9, 1.9, 0.04), "trim")
    for k in range(6):
        box(P(x, gy - 0.75 + 0.3 * k, H - 0.05), (1.7, 0.12, 0.02), "grille")

# ---- the walls --------------------------------------------------------------
# The TV's wall: in the team's color behind the logos; the board's wall.
FAR.quad(0, -HX, HX, 0, H, "accent")
LEFT.quad(0, -HY, HY, 0, H, "wall")
for run in (FAR, LEFT):
    box(run.at(0.03, 0, 0.19), (0.06, run.L, 0.38), "base", rot=run.R)

# THE WINDOWS' WALL: the wall under the sill, over the head and at either
# end; the glass set back in it, a bar between each two panes; the shades,
# each drawn down its own way.
BAYS = 6
BAY = 5.0
W0 = -BAYS * BAY / 2
NEAR.quad(0, -HX, HX, 0, SILL, "wall")
NEAR.quad(0, -HX, HX, HEAD, H, "wall")
NEAR.quad(0, -HX, W0, SILL, HEAD, "wall")
NEAR.quad(0, -W0, HX, SILL, HEAD, "wall")
box(NEAR.at(0.03, 0, 0.19), (0.06, NEAR.L, 0.38), "base", rot=NEAR.R)
DEEP = 0.45
NEAR.quad(-DEEP, W0, -W0, SILL, HEAD, "window")
face([NEAR.at(0, W0, SILL), NEAR.at(0, -W0, SILL), NEAR.at(-DEEP, -W0, SILL), NEAR.at(-DEEP, W0, SILL)], "sill", normal=(0, 0, 1))
face([NEAR.at(0, W0, HEAD), NEAR.at(0, -W0, HEAD), NEAR.at(-DEEP, -W0, HEAD), NEAR.at(-DEEP, W0, HEAD)], "wall", normal=(0, 0, -1))
for v, s in ((W0, 1), (-W0, -1)):
    face([NEAR.at(0, v, SILL), NEAR.at(-DEEP, v, SILL), NEAR.at(-DEEP, v, HEAD), NEAR.at(0, v, HEAD)], "wall", normal=tuple(NEAR.D * s))
box(NEAR.at(0.06, 0, SILL + 0.03), (0.3, BAYS * BAY + 0.3, 0.07), "sill", rot=NEAR.R)
for i in range(BAYS + 1):
    v = W0 + BAY * i
    box(NEAR.at(-DEEP + 0.12, v, (SILL + HEAD) / 2), (0.24, 0.18, HEAD - SILL), "mullion", rot=NEAR.R)
box(NEAR.at(-DEEP + 0.12, 0, HEAD - 0.08), (0.24, BAYS * BAY, 0.16), "mullion", rot=NEAR.R)
box(NEAR.at(-DEEP + 0.12, 0, SILL + 0.08), (0.24, BAYS * BAY, 0.16), "mullion", rot=NEAR.R)
SHADES = [3.3, 2.9, 3.6, 3.1, 4.6, 3.2]
for i, zb in enumerate(SHADES):
    v0, v1 = W0 + BAY * i + 0.12, W0 + BAY * (i + 1) - 0.12
    NEAR.quad(-DEEP + 0.3, v0, v1, zb, HEAD - 0.16, "blind")
    box(NEAR.at(-DEEP + 0.3, (v0 + v1) / 2, zb), (0.08, v1 - v0, 0.1), "trim", rot=NEAR.R)
# (A box over the shades' rolls, along the head.)
box(NEAR.at(-DEEP + 0.33, 0, HEAD - 0.3), (0.3, BAYS * BAY - 0.2, 0.34), "trim", rot=NEAR.R)

# THE GLASS WALL onto the hallway: black bars, a frosted band across at
# the height of who sits, the door in it.
PANES = 6
PW = 2 * HY / PANES
RIGHT.quad(0, -HY, HY, 0, H, "glass")
RIGHT.quad(0.02, -HY, HY, 2.7, 5.9, "frost")
for i in range(PANES + 1):
    v = -HY + PW * i
    box(RIGHT.at(0.1, v, H / 2), (0.24, 0.2, H), "mullion", rot=RIGHT.R)
box(RIGHT.at(0.1, 0, H - 0.12), (0.24, 2 * HY, 0.24), "mullion", rot=RIGHT.R)
box(RIGHT.at(0.1, 0, 0.12), (0.24, 2 * HY, 0.24), "mullion", rot=RIGHT.R)
# The door: the pane past the middle, its head, its pull.
DOOR_V = -HY + PW * 3.5
box(RIGHT.at(0.1, DOOR_V, 7.3), (0.24, PW, 0.18), "mullion", rot=RIGHT.R)
for s in (-1, 1):
    box(RIGHT.at(0.12, DOOR_V + s * (PW / 2 - 0.2), 3.65), (0.1, 0.12, 7.2), "mullion", rot=RIGHT.R)
box(RIGHT.at(0.12, DOOR_V, 0.36), (0.1, PW - 0.4, 0.5), "mullion", rot=RIGHT.R)
tube([RIGHT.at(0.3, DOOR_V - PW / 2 + 0.55, 2.4), RIGHT.at(0.3, DOOR_V - PW / 2 + 0.55, 5.4)], 0.05, "steel", n=8)
for z in (2.7, 5.1):
    tube([RIGHT.at(0.12, DOOR_V - PW / 2 + 0.55, z), RIGHT.at(0.3, DOOR_V - PW / 2 + 0.55, z)], 0.035, "steel", n=6)

# ---- on the walls -----------------------------------------------------------
# THE BOARD, on its end wall: its frame, its tray, markers and a rubber on
# it.
BOARD = slot("board", 0, 1280, 512)
BW, BH, BZ = 12.5, 5.0, 5.05
box(LEFT.at(0.05, 0, BZ), (0.1, BW + 0.3, BH + 0.3), "boardFrame", rot=LEFT.R, bevel=0.03, segments=1)
LEFT.pic(0.115, 0, BZ, BW, BH, "board", BOARD)
box(LEFT.at(0.24, 0, BZ - BH / 2 - 0.16), (0.3, BW - 1.0, 0.05), "boardFrame", rot=LEFT.R)
for k, m in enumerate(("marker", "pen", "marker", "binderB")):
    tube([LEFT.at(0.26, -3.0 + 0.5 * k, BZ - BH / 2 - 0.1), LEFT.at(0.26, -2.62 + 0.5 * k, BZ - BH / 2 - 0.1)], 0.035, m, n=6)
box(LEFT.at(0.26, 2.2, BZ - BH / 2 - 0.08), (0.18, 0.45, 0.12), "phone", rot=LEFT.R)
# (A switch by it.)
box(LEFT.at(0.02, -HY + 1.2, 4.0), (0.03, 0.24, 0.38), "plate", rot=LEFT.R)

# THE BIG TV, on the long wall, a sound bar under it.
TV = slot("screen", 0, 512, 288)
TVX, TVZ, TVW, TVH = -7.0, 5.75, 7.5, 4.22
box(FAR.at(0.12, TVX, TVZ), (0.2, TVW + 0.16, TVH + 0.16), "tvFrame", rot=FAR.R, bevel=0.03, segments=1)
FAR.pic(0.24, TVX, TVZ, TVW, TVH, "screen", TV)
box(FAR.at(0.14, TVX, TVZ - TVH / 2 - 0.42), (0.26, 3.6, 0.3), "tvFrame", rot=FAR.R, bevel=0.05, segments=1)
# THE TEAM'S LOGO, on three dark panels along from it.
for v in (1.6, 6.3, 11.0):
    box(FAR.at(0.08, v, TVZ), (0.14, 3.7, 4.6), "panel", rot=FAR.R, bevel=0.02, segments=1)
    FAR.pic(0.17, v, TVZ, 3.1, 3.1, "wallLogo", None)
box(FAR.at(0.02, HX - 1.0, 4.0), (0.03, 0.24, 0.38), "plate", rot=FAR.R)

# THE CREDENZA under the TV: doors along its front, coffee on it, cups,
# bottles of water, binders stood up; boxes of pizza for a long night (a
# group: there some days).
CX0, CX1, CD, CH = -12.0, -2.0, 1.7, 2.55
CGY = -HY + CD / 2 + 0.05
box(P((CX0 + CX1) / 2, CGY, CH / 2 + 0.1), (CX1 - CX0, CD, CH - 0.2), "credenza")
box(P((CX0 + CX1) / 2, CGY + 0.05, 0.1), (CX1 - CX0 - 0.3, CD - 0.3, 0.2), "base")
box(P((CX0 + CX1) / 2, CGY, CH + 0.03), (CX1 - CX0 + 0.1, CD + 0.1, 0.07), "credenzaTop")
for i in range(1, 6):
    x = CX0 + (CX1 - CX0) * i / 6
    FAR.quad(CD + 0.062, x - 0.012, x + 0.012, 0.3, CH - 0.05, "base")
for i in range(6):
    x = CX0 + (CX1 - CX0) * (i + 0.5) / 6 + (0.6 if i % 2 == 0 else -0.6)
    tube([FAR.at(CD + 0.1, x, 1.5), FAR.at(CD + 0.1, x, 2.0)], 0.025, "steel", n=6)
CT = CH + 0.065


def bottle(c, h=0.62, r=0.105):
    C = Vector(c)
    cylinder(tuple(C + Vector((0, 0, h * 0.4))), r, h * 0.8, "bottle", n=8)
    cylinder(tuple(C + Vector((0, 0, h * 0.86))), r * 0.5, h * 0.12, "bottle", n=8, r2=r * 0.42)
    cylinder(tuple(C + Vector((0, 0, h * 0.96))), r * 0.45, h * 0.08, "bottleCap", n=8)


def cup(c, lid=True):
    C = Vector(c)
    cylinder(tuple(C + Vector((0, 0, 0.21))), 0.115, 0.42, "cup", n=10, r2=0.15)
    if lid:
        cylinder(tuple(C + Vector((0, 0, 0.44))), 0.155, 0.05, "cupLid", n=10)


# The coffee machine, its pot; cups by it, stacked and not.
box(P(-10.6, CGY - 0.15, CT + 0.62), (0.95, 1.05, 1.24), "machine", bevel=0.05, segments=1)
box(P(-10.6, CGY + 0.32, CT + 0.06), (0.8, 0.5, 0.1), "steel")
cylinder(P(-10.6, CGY + 0.3, CT + 0.36), 0.24, 0.48, "glass", n=12)
for k in range(2):
    cylinder(P(-9.6, CGY + 0.3 - 0.4 * k, CT + 0.45), 0.13, 0.9, "cup", n=10, r2=0.16)
for dx, dy in ((0.0, 0.0), (0.42, 0.2)):
    cup(P(-9.05 + dx, CGY + 0.25 + dy, CT), lid=False)
# Water, two dozen bottles in their wrap; a few out of it.
for i in range(4):
    for j in range(3):
        bottle(P(-7.6 + 0.24 * i, CGY - 0.3 + 0.24 * j, CT))
for dx, dy in ((0.0, 0.0), (0.35, 0.12), (0.2, -0.28)):
    bottle(P(-6.35 + dx, CGY + 0.35 + dy, CT))
# Binders stood up between two ends.
x = -5.3
for k in range(7):
    w = rng.choice((0.16, 0.22, 0.28))
    box(P(x + w / 2, CGY - 0.25, CT + 0.52), (w - 0.015, 0.95, 1.04), rng.choice(("binder", "binderB", "sheet", "binder")))
    x += w
box(P(-5.36, CGY - 0.25, CT + 0.3), (0.06, 0.5, 0.6), "steel")
box(P(x + 0.04, CGY - 0.25, CT + 0.3), (0.06, 0.5, 0.6), "steel")
with group(2):
    for k in range(3):
        box(P(-3.2 + 0.05 * k, CGY + 0.02 * k, CT + 0.08 + 0.16 * k), (1.45, 1.45, 0.15), "box", rot=Matrix.Rotation(math.radians(rng.uniform(-8, 8)), 3, "Z"))

# A water cooler along from it: its bottle upside down on top.
WX = -0.6
box(P(WX, -HY + 0.65, 1.7), (1.05, 1.05, 3.4), "plate", bevel=0.04, segments=1)
box(P(WX, -HY + 1.2, 2.5), (0.7, 0.06, 0.9), "tableBase")
box(P(WX, -HY + 1.24, 2.05), (0.8, 0.1, 0.06), "tableBase")
cylinder(P(WX, -HY + 0.65, 3.5), 0.3, 0.2, "bottle", n=12)
cylinder(P(WX, -HY + 0.65, 4.22), 0.46, 1.25, "bottle", n=14)

# THE TV ON ITS CART, in the far corner by the glass, turned to the table.
TV2 = slot("screen", 1, 512, 288)
CART = Vector(P(13.4, -7.4, 0))
to = (Vector(P(1.0, 1.0, 0)) - CART).normalized()
CR = Matrix.Rotation(math.atan2(to.y, to.x), 3, "Z")
C2 = lambda x, y, z: tuple(CART + CR @ Vector((x, y, z)))
for s in (-1, 1):
    box(C2(0, s * 1.3, 0.22), (2.3, 0.2, 0.14), "tvFrame", rot=CR)
    for e in (-1, 1):
        cylinder(C2(e * 1.05, s * 1.3, 0.1), 0.1, 0.1, "caster", n=8, axis=tuple(CR @ Vector((0, 1, 0))))
    box(C2(-0.1, s * 1.3, 2.9), (0.16, 0.16, 5.3), "tvFrame", rot=CR)
box(C2(-0.1, 0, 0.3), (0.16, 2.6, 0.14), "tvFrame", rot=CR)
box(C2(0.25, 0, 1.6), (1.1, 2.4, 0.06), "tvFrame", rot=CR)
box(C2(0.0, 0, 4.55), (0.2, 5.75, 3.3), "tvFrame", rot=CR, bevel=0.03, segments=1)
panel(C2(0.12, 0, 4.55), tuple(to), (0, 0, 1), 5.55, 3.12, "screen", TV2)
# (The box its picture comes out of, on the shelf.)
box(C2(0.25, 0.3, 1.72), (0.7, 1.2, 0.16), "phone", rot=CR)

# ---- the table --------------------------------------------------------------
box(P(0, 0, TZ - 0.08), (2 * TX, 2 * TY, 0.16), "table", bevel=0.06, segments=2, mats={"side": "tableEdge", "bottom": "tableEdge"})
# A dark strip down the middle of it, the plugs in it.
face([P(-TX + 2.2, -0.42, TZ + 0.004), P(TX - 2.2, -0.42, TZ + 0.004), P(TX - 2.2, 0.42, TZ + 0.004), P(-TX + 2.2, 0.42, TZ + 0.004)], "tableInlay", normal=(0, 0, 1))
for x in (-4.6, 0.0, 4.6):
    box(P(x, 0, TZ + 0.02), (0.9, 0.36, 0.03), "steel")
# What it stands on: two wide feet, a spine between.
for x in (-5.6, 5.6):
    box(P(x, 0, (TZ - 0.16) / 2), (2.6, 2.4, TZ - 0.16), "tableBase", bevel=0.05, segments=1)
box(P(0, 0, TZ - 0.7), (8.6, 0.5, 0.9), "tableBase")

SPOTS = []
SPOT_KINDS = ["chair", "side", "board", "tv", "stand", "coffee", "door"]
SEAT_Z = 1.6


def exec_chair(x, gy, yaw):
    """A high-backed leather chair on five casters, turned `yaw` (Blender's:
    0 along x), whoever sits in it over (x, gy)."""
    c = Vector(P(x, gy, 0))
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(c + R @ Vector((a, b, z)))
    spin = rng.uniform(0, 2 * math.pi)
    for k in range(5):
        a = spin + k * 2 * math.pi / 5
        d = Vector((math.cos(a), math.sin(a), 0))
        hub = c + R @ Vector((0.05, 0, 0))
        tube([tuple(hub + Vector((0, 0, 0.34))), tuple(hub + d * 1.05 + Vector((0, 0, 0.22)))], 0.055, "chairFrame", n=6)
        cylinder(tuple(hub + d * 1.05 + Vector((0, 0, 0.1))), 0.1, 0.1, "caster", n=8, axis=(d.y, -d.x, 0))
    cylinder(L(0.05, 0, 0.8), 0.07, 0.95, "chairFrame", n=8)
    box(L(0.05, 0, 1.22), (0.8, 0.9, 0.12), "caster", rot=R)
    box(L(0.1, 0, SEAT_Z - 0.16), (1.65, 1.62, 0.32), "chair", rot=R, bevel=0.1, segments=2)
    # The back, leant back: two pads of it, the top one the head's.
    tilt = R @ Matrix.Rotation(-math.radians(13), 3, "Y")
    B = lambda a, b, z: tuple(c + R @ Vector((-0.74, 0, SEAT_Z - 0.05)) + tilt @ Vector((a, b, z)))
    box(B(0, 0, 0.95), (0.28, 1.62, 1.75), "chair", rot=tilt, bevel=0.1, segments=2)
    box(B(0.02, 0, 2.08), (0.3, 1.5, 0.62), "chair", rot=tilt, bevel=0.12, segments=2)
    box(B(-0.1, 0, 0.1), (0.12, 0.5, 0.6), "caster", rot=tilt)
    # Its arms: a loop of metal each side, a pad on top.
    for y in (-0.9, 0.9):
        tube([L(-0.35, y, SEAT_Z - 0.2), L(-0.3, y, SEAT_Z + 0.62), L(0.5, y, SEAT_Z + 0.62), L(0.55, y, SEAT_Z - 0.2)], 0.045, "chairFrame", n=6)
        box(L(0.1, y, SEAT_Z + 0.68), (0.95, 0.2, 0.08), "chair", rot=R, bevel=0.03, segments=1)
    SPOTS.append({"x": c.x, "y": c.y, "z": SEAT_Z, "angle": yaw, "kind": "chair"})
    return c, R


def side_chair(x, gy, yaw):
    """A plain chair by the wall: four legs, a seat, a back."""
    c = Vector(P(x, gy, 0))
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(c + R @ Vector((a, b, z)))
    for a in (-0.62, 0.62):
        for b in (-0.66, 0.66):
            tube([L(a * 1.06, b * 1.04, 0), L(a, b, SEAT_Z - 0.2)], 0.035, "chairFrame", n=6)
    for b in (-0.66, 0.66):
        tube([L(-0.62, b, SEAT_Z - 0.2), L(-0.82, b, 3.15)], 0.035, "chairFrame", n=6)
    box(L(0, 0, SEAT_Z - 0.1), (1.45, 1.45, 0.2), "chair", rot=R, bevel=0.07, segments=2)
    tilt = R @ Matrix.Rotation(-math.radians(10), 3, "Y")
    box(tuple(c + R @ Vector((-0.76, 0, 2.6))), (0.16, 1.45, 1.0), "chair", rot=tilt, bevel=0.07, segments=2)
    SPOTS.append({"x": c.x, "y": c.y, "z": SEAT_Z, "angle": yaw, "kind": "side"})


def laptop(S, R, a, b, turn, dark):
    """Open on the table in front of a seat (S: the seat's own frame, a
    ahead of it, b to its left), its screen lit toward whoever sits there."""
    m = "laptopDark" if dark else "laptop"
    Rl = R @ Matrix.Rotation(turn, 3, "Z")
    o = Vector(S(a, b, TZ))
    Q = lambda x, y, z: tuple(o + Rl @ Vector((x, y, z)))
    box(Q(0, 0, 0.03), (0.74, 1.06, 0.05), m, rot=Rl)
    face([Q(-0.2, -0.47, 0.057), Q(0.3, -0.47, 0.057), Q(0.3, 0.47, 0.057), Q(-0.2, 0.47, 0.057)], "keys", normal=(0, 0, 1))
    lean = Rl @ Matrix.Rotation(math.radians(18), 3, "Y")
    hinge = o + Rl @ Vector((0.37, 0, 0.05))
    box(tuple(hinge + lean @ Vector((0, 0, 0.36))), (0.03, 1.06, 0.72), m, rot=lean)
    n = lean @ Vector((-1, 0, 0))
    up = lean @ Vector((0, 0, 1))
    panel(tuple(hinge + lean @ Vector((-0.028, 0, 0.37))), tuple(n), tuple(up), 0.98, 0.62, "screen", LAPTOP)


def sheet(S, R, a, b, turn, k, mat="sheet"):
    """A sheet of paper on the table (the k-th up of a pile)."""
    Rl = R @ Matrix.Rotation(turn, 3, "Z")
    o = Vector(S(a, b, TZ + 0.006 + 0.004 * k))
    q = [o + Rl @ Vector((x, y, 0)) for x, y in ((-0.46, -0.355), (-0.46, 0.355), (0.46, 0.355), (0.46, -0.355))]
    if mat == "sheet":
        # (Its top away from whoever sits there.)
        W_, H_ = ATLAS
        r = SHEET
        st = [(1, 1), (0, 1), (0, 0), (1, 0)]
        uvs = [((r["x"] + s * r["w"]) / W_, 1 - (r["y"] + t * r["h"]) / H_) for s, t in st]
        face([tuple(p) for p in q], mat, normal=(0, 0, 1), uvs=uvs)
    else:
        face([tuple(p) for p in q], mat, normal=(0, 0, 1))


LAPTOP = slot("screen", 2, 256, 160)
SHEET = slot("sheet", 0, 192, 248)


def place(c, R, lean):
    """What one of them has on the table in front of his chair."""
    S = lambda a, b, z: tuple(c + R @ Vector((a, b, z)))
    used = []

    def spot_(lo=1.3, hi=2.5):
        for _ in range(30):
            a, b = rng.uniform(lo, hi), rng.uniform(-1.05, 1.05)
            if all(math.hypot(a - u, b - v) > 0.42 for u, v in used):
                used.append((a, b))
                return a, b
        return None

    if rng.random() < lean:
        b = rng.uniform(-0.25, 0.25)
        laptop(S, R, 1.72, b, rng.uniform(-0.2, 0.2), rng.random() < 0.35)
        used.extend([(1.72, b), (1.72, b - 0.4), (1.72, b + 0.4), (2.1, b)])
    # Stat sheets: a pile or two, fanned.
    for _ in range(rng.choice((1, 1, 2))):
        at = spot_(1.35, 2.2)
        if at:
            t0 = rng.uniform(-0.5, 0.5)
            for k in range(rng.choice((1, 2, 3))):
                sheet(S, R, at[0] + 0.05 * k, at[1] + 0.07 * k, t0 + 0.14 * k, k, "legal" if k == 0 and rng.random() < 0.2 else "sheet")
            used.append((at[0] + 0.3, at[1]))
            used.append((at[0] - 0.3, at[1]))
    if rng.random() < 0.3:
        at = spot_()
        if at:
            Rl = R @ Matrix.Rotation(rng.uniform(-0.5, 0.5), 3, "Z")
            box(S(at[0], at[1], TZ + 0.075), (0.95, 0.85, 0.14), rng.choice(("binder", "binderB", "folder")), rot=Rl)
            used.append((at[0] + 0.35, at[1]))
    if rng.random() < 0.55:
        at = spot_()
        if at:
            box(S(at[0], at[1], TZ + 0.02), (0.5, 0.25, 0.03), "phone", rot=R @ Matrix.Rotation(rng.uniform(-0.6, 0.6), 3, "Z"))
    if rng.random() < 0.6:
        at = spot_()
        if at:
            bottle(S(at[0], at[1], TZ + 0.004))
    if rng.random() < 0.45:
        at = spot_()
        if at:
            cup(S(at[0], at[1], TZ + 0.004))
    if rng.random() < 0.6:
        at = spot_()
        if at:
            Rl = R @ Matrix.Rotation(rng.uniform(-1.2, 1.2), 3, "Z")
            box(S(at[0], at[1], TZ + 0.02), (0.46, 0.03, 0.03), "pen", rot=Rl)


# THE CHAIRS ROUND IT, the game's spots in this order: down the far side
# (the TV's) from the board's end, down the near side, the head at the
# board's end, the head at the glass. Each a foot back from the table's
# edge, turned a little as it was left.
GAP = 2.7
ROW = [(-2.5 + k) * GAP for k in range(6)]
SEATS = (
    [(x, -TY - 1.0, -math.pi / 2) for x in ROW]
    + [(x, TY + 1.0, math.pi / 2) for x in ROW]
    + [(-TX - 1.0, 0.0, 0.0), (TX + 1.0, 0.0, math.pi)]
)
for x, gy, yaw in SEATS:
    c, R = exec_chair(x, gy, yaw + rng.uniform(-0.1, 0.1))
    # (His things square to the table, not to how his chair is turned.)
    place(c, Matrix.Rotation(yaw, 3, "Z"), 0.62)

# In the middle of it: the phones everybody talks into, a pile of binders,
# a box of tissues.
for x in (-3.0, 3.0):
    cylinder(P(x, 0.0, TZ + 0.05), 0.42, 0.09, "phone", n=3)
    cylinder(P(x, 0.0, TZ + 0.1), 0.2, 0.04, "keys", n=10)
for k in range(3):
    box(P(1.1, 0.15, TZ + 0.075 + 0.145 * k), (0.95, 0.85, 0.14), ("binder", "binderB", "binder")[k], rot=Matrix.Rotation(math.radians(8 * k - 6), 3, "Z"))
box(P(-1.0, -0.1, TZ + 0.16), (0.75, 0.4, 0.3), "frost")


def cap(c, turn):
    """A cap, set down on its brim's side: the team's."""
    C = Vector(c)
    made = bmesh.ops.create_uvsphere(bm, u_segments=10, v_segments=6, radius=0.3, matrix=Matrix.Translation(C))
    low = [v for v in made["verts"] if v.co.z < C.z - 0.01]
    keep = {f for v in made["verts"] if v not in low for f in v.link_faces}
    bmesh.ops.delete(bm, geom=low, context="VERTS")
    for f in keep:
        if f.is_valid:
            f.material_index = MAT_ID["cap"]
    Rl = Matrix.Rotation(turn, 3, "Z")
    box(tuple(C + Rl @ Vector((0.36, 0, 0.012))), (0.36, 0.44, 0.024), "capBrim", rot=Rl, bevel=0.01, segments=1)


# The caps for whoever it takes tonight (a group: there on draft night).
with group(1):
    for x, gy, t in ((-6.2, 0.55, 0.4), (-5.5, 0.2, -0.3), (-6.0, -0.5, 1.1)):
        cap(P(x, gy, TZ + 0.004), t)

# Chairs along the windows, for whoever has no place at the table.
for x in (-7.5, -4.6, 4.6, 7.5):
    side_chair(x, HY - 1.5, math.pi / 2 + rng.uniform(-0.08, 0.08))

# ---- about the room ---------------------------------------------------------
# A plant in the corner by the windows and the glass; a bin by the board.
PX, PY = HX - 1.9, HY - 1.9
cylinder(P(PX, PY, 0.75), 0.62, 1.5, "pot", n=14, r2=0.8)
ring(P(PX, PY, 1.44), 0.0, 0.76, "soil", n=14, normal=(0, 0, 1))
for k in range(13):
    a = rng.uniform(0, 2 * math.pi)
    r0 = rng.uniform(0.05, 0.45)
    out = rng.uniform(0.25, 1.1)
    tall = rng.uniform(2.0, 3.6)
    wide = rng.uniform(0.22, 0.34)
    base = Vector(P(PX, PY, 1.44)) + Vector((math.cos(a) * r0, math.sin(a) * r0, 0))
    tip = base + Vector((math.cos(a) * out, math.sin(a) * out, tall))
    side = Vector((-math.sin(a), math.cos(a), 0)) * wide
    mid = base + (tip - base) * 0.55
    nrm = Vector((math.cos(a), math.sin(a), 0.3))
    face([tuple(base - side * 0.4), tuple(base + side * 0.4), tuple(mid + side), tuple(mid - side)], "leaf", normal=tuple(nrm))
    face([tuple(mid - side), tuple(mid + side), tuple(tip)], "leaf", normal=tuple(nrm))
cylinder(P(-HX + 1.3, HY - 1.6, 0.75), 0.6, 1.5, "bin", n=14)
ring(P(-HX + 1.3, HY - 1.6, 1.5), 0.42, 0.6, "bin", n=14, normal=(0, 0, 1))
ring(P(-HX + 1.3, HY - 1.6, 1.3), 0.0, 0.42, "caster", n=14, normal=(0, 0, 1))

# WHERE THEY STAND: at the board (two of them, one each side of its
# middle), by the TV on its cart, behind the far side's chairs, at the
# coffee, in at the door.
SPOTS.append({"x": -HX + 2.6, "y": 2.2, "z": 0.0, "angle": math.pi, "kind": "board"})
SPOTS.append({"x": -HX + 3.4, "y": -2.6, "z": 0.0, "angle": math.pi, "kind": "board"})
at = CART + CR @ Vector((4.6, 2.2, 0))
SPOTS.append({"x": at.x, "y": at.y, "z": 0.0, "angle": math.atan2(-to.y, -to.x), "kind": "tv"})
SPOTS.append({"x": 2.0, "y": HY - 4.6, "z": 0.0, "angle": -math.pi / 2, "kind": "stand"})
SPOTS.append({"x": -9.2, "y": HY - CD - 1.5, "z": 0.0, "angle": math.pi / 2, "kind": "coffee"})
door = Vector(RIGHT.at(1.8, DOOR_V, 0))
SPOTS.append({"x": door.x, "y": door.y, "z": 0.0, "angle": math.pi, "kind": "door"})

# ---- the light --------------------------------------------------------------
room = finish("warroom")
TEAM = {"accent": "#16382c", "binder": "#0f4a34", "cap": "#0f4a34"}
materials(room, TEAM)
# Its own: the panels in the ceiling, the small ones down the walls.
for i, (x, gy) in enumerate(LIGHTS):
    area(f"panel{i}", P(x, gy, H - 0.09), (1.8, 1.8), 8.0, (1.0, 0.96, 0.9), (0, 0, 0))
for i, (x, gy) in enumerate(DOWN):
    spot(f"down{i}", P(x, gy, H - 0.06), 4.0, 78, (1.0, 0.92, 0.8), blend=0.8, radius=0.12)
# The day outside, in at the windows ("cove" lights: the game has them by
# themselves, to turn down for a night) - through the shades, and under
# them.
for i in range(BAYS):
    v = W0 + BAY * (i + 0.5)
    rot = tuple((NEAR.R @ Matrix.Rotation(-math.pi / 2, 3, "Y")).to_euler())
    area(f"sky{i}", NEAR.at(0.1, v, (SILL + HEAD) / 2), (HEAD - SILL - 0.6, BAY - 0.5), 7.0, (0.86, 0.92, 1.0), rot, cove=True)
    area(f"under{i}", NEAR.at(0.1, v, (SILL + SHADES[i]) / 2), (SHADES[i] - SILL - 0.2, BAY - 0.5), 8.0, (0.9, 0.95, 1.0), rot, cove=True)
world((0.012, 0.012, 0.014), 1.0)

# THE PICTURES, to put by the photos.
CAMS = {
    "wide": (P(15.2, 9.3, 6.6), P(-5, -3, 3.2), 68),
    "board": (P(4, 6.5, 5.4), P(-17, -1, 4.6), 60),
    "table": (P(12.5, 1.5, 4.6), P(-9, -1.5, 3.2), 58),
    "glass": (P(-14, -6, 5.6), P(17, 3, 4.2), 64),
    "windows": (P(-6, -8.5, 5.6), P(6, 11, 4), 66),
    "top": (P(0, 6, 9.2), P(0, -0.5, 2.5), 80),
    "seat": (P(-1.35, 7.5, 4.3), P(-1.35, -3.6, 3.6), 50),
}
previews(CAMS, "warroom")

# THE GAME'S ROOM (EXPORT): see roomkit. Its anchors: half its length and
# width, how high; the table's half length and width, how high its top.
ANCHORS = [HX, HY, H, TX, TY, TZ]
if EXPORT:
    # (The caps and the boxes - a group each - are there some days only:
    # nothing of them in the table's light.)
    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS, ghost_from=1)
