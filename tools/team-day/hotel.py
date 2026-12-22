# A TOOL, not part of the game: the lobby of the team's hotel on the road,
# the night it gets in, for the team's day in 3D (see src/ui/views/LiveGame/
# court3d/teamDay/) - as the road-trip film has it (the project's
# team-day/refs/road-trip/: hotel-elevators-1, more/p1-hotel-*): a grand
# hotel's lobby - its marble floor polished, in dark and light stripes that
# run out from the elevators; honey-colored wood on its walls and round its
# big plain columns, paintings in white frames; a white ceiling with trays
# let into it, lit from their edges; the front desk along one side. The
# elevators off the other in a hall of their own, its walls cream, in panels
# of thin molding, its doors of brass stamped all over with a small pattern;
# at its mouth a table the team's traveling staff set out for it (the keys
# in their envelopes, water, fruit), the bell carts its bags came in on; by
# the doors in from the night, sofas round a low table.
#
# Built in Blender, its light baked by Cycles into a picture of the light
# alone (see roomkit.py): the team's colors go on its bags when the game
# draws it. Feet; x into the lobby from its doors, y across it (the
# elevators' side over 0), z up.
#
#   python runbpy.py tools/team-day/hotel.py -- <out dir>
#     PREVIEW=wide,lifts,desk: Cycles pictures of it
#     EXPORT=public/img/team-day/hotel.bin: the game's room (see roomkit)
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from roomkit import *  # noqa: E402,F403 (Blender started empty, the mesh, the helpers)

rng = random.Random(61)

MATS = [
    # name, albedo, roughness, emission (color, strength) for the pictures
    ("marbleDark", "#1e1918", 0.12, None),
    ("marbleLight", "#e6dccb", 0.12, None),
    ("veneer", "#dbb486", 0.4, None),
    ("joint", "#7d5a36", 0.6, None),
    ("hall", "#d6cba6", 0.6, None),
    ("hallLine", "#a8996c", 0.6, None),
    ("molding", "#efe6cc", 0.6, None),
    ("ceiling", "#f3ede0", 0.8, None),
    ("tray", "#fbf6ea", 0.8, ("#ffe6bf", 1.2)),
    ("brass", "#a9803f", 0.25, None),
    ("brassDark", "#6b4f28", 0.3, None),
    ("bronze", "#43362a", 0.35, None),
    ("glass", "#1e2a33", 0.05, None),
    ("night", "#05070b", 0.5, ("#1d2a44", 0.6)),
    ("nightWindow", "#05070b", 0.5, ("#c99a5a", 0.6)),
    ("lamp", "#ffffff", 0.5, ("#ffd7a0", 6.0)),
    ("shade", "#ffffff", 0.7, ("#ffe2b8", 2.2)),
    ("deskWood", "#4a2c1a", 0.35, None),
    ("deskLine", "#7a5236", 0.35, None),
    ("deskTop", "#ddd3c2", 0.15, None),
    ("screen", "#15171a", 0.3, None),
    ("sofa", "#8c7a63", 0.8, None),
    ("cushion", "#9b8970", 0.85, None),
    ("pillow", "#7b2f2c", 0.85, None),
    ("rug", "#4c2f2b", 0.95, None),
    ("rugBorder", "#b99a68", 0.95, None),
    ("curtain", "#6f6a3c", 0.9, None),
    ("tableWood", "#3f281a", 0.35, None),
    ("chest", "#191513", 0.2, None),
    ("cloth", "#f2efe8", 0.9, None),
    ("envelope", "#f5f2ea", 0.8, None),
    ("bottle", "#cfe3ef", 0.1, None),
    ("bottleCap", "#2c5fa8", 0.4, None),
    ("fruitA", "#d9812c", 0.5, None),
    ("fruitB", "#a92a2a", 0.45, None),
    ("fruitC", "#8fae3c", 0.5, None),
    ("bowl", "#e8e6e0", 0.2, None),
    ("cup", "#f1ede4", 0.3, None),
    ("bag", "#1f2a52", 0.8, None),
    ("bagTrim", "#141517", 0.6, None),
    ("zip", "#8a8d92", 0.4, None),
    ("pot", "#e2ddd2", 0.5, None),
    ("soil", "#2c211a", 0.9, None),
    ("leaf", "#35522c", 0.7, None),
    ("stem", "#5a6b3a", 0.7, None),
    ("flower", "#f3ecef", 0.7, None),
    ("mirror", "#a9a48f", 0.03, None),
    ("frameWhite", "#f1ede4", 0.5, None),
    ("artA", "#d58b36", 0.8, None),
    ("artB", "#efe4c8", 0.8, None),
    ("artC", "#33606b", 0.8, None),
    ("artD", "#8f3a2c", 0.8, None),
]
set_materials(MATS)

# THE LOBBY: its doors' wall at x 0, its far wall, its two sides, its roof;
# the hall of elevators off its side over 0 (between x LX0 and LX1, back to
# LY); the front desk along its other side.
X1 = 56.0
Y0, Y1 = -22.0, 22.0
H = 17.0
LX0, LX1, LY = 22.0, 36.0, 36.0
LH = 10.5
RAIL = 3.0

# ---- the floor: marble, dark, stripes of light out from the elevators -------
def slab(x0, x1, y0, y1, mat, z=0.0):
    return face([(x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z)], mat, normal=(0, 0, 1))


FLOOR = lends(slab(0, X1, Y0, Y1, "marbleDark"))
PITCH = 3.5
for k in range(16):
    x = 1.75 + PITCH * k
    on(FLOOR, slab(x - 0.8, x + 0.8, Y0 + 0.9, Y1 - 0.9, "marbleLight", 0.006))
# The hall of elevators: light, a dark border.
HALL_FLOOR = lends(slab(LX0, LX1, Y1, LY, "marbleLight"))
for x in (LX0 + 0.5, LX1 - 0.5):
    on(HALL_FLOOR, slab(x - 0.5, x + 0.5, Y1, LY, "marbleDark", 0.006))
on(HALL_FLOOR, slab(LX0 + 1.0, LX1 - 1.0, LY - 1.0, LY, "marbleDark", 0.006))

# ---- the walls ---------------------------------------------------------------
DROP = H - 1.6  # the ceiling, but for its trays


class Wall_:
    """A wall from a to b (x, y), facing `toward`: at(u along, v off it, z)."""

    def __init__(self, a, b, toward):
        self.A, B = Vector((a[0], a[1], 0)), Vector((b[0], b[1], 0))
        self.L = (B - self.A).length
        self.d = (B - self.A).normalized()
        self.n = Vector(toward).normalized()
        self.R = Matrix((self.d, self.n, Vector((0, 0, 1)))).transposed()

    def at(self, u, v, z):
        return tuple(self.A + self.d * u + self.n * v + Vector((0, 0, z)))

    def quad(self, u0, u1, z0, z1, v, mat):
        return face([self.at(u0, v, z0), self.at(u1, v, z0), self.at(u1, v, z1), self.at(u0, v, z1)], mat, normal=tuple(self.n))

    def run(self, u0, u1, prof, mat):
        """A molding along it: its shape (how far off the wall, how high),
        from its foot to its top, open to the wall."""
        rows = [[self.at(u, v, z) for v, z in prof] for u in (u0, u1)]
        for i in range(len(prof) - 1):
            (v0, z0), (v1, z1) = prof[i], prof[i + 1]
            out = self.n * (z1 - z0) + Vector((0, 0, -(v1 - v0)))
            face([rows[0][i], rows[1][i], rows[1][i + 1], rows[0][i + 1]], mat, normal=tuple(out))


def crown(w, h, u0=0.0, u1=None, k=1.0, mat="molding"):
    """The cornice under a ceiling at h, stepped, a hollow in it."""
    w.run(u0, w.L if u1 is None else u1, [(v * k, h + z * k) for v, z in ((0.0, -0.95), (0.14, -0.92), (0.2, -0.6), (0.55, -0.28), (0.7, 0.0))], mat)


def skirting(w, h=0.6, mat="marbleDark"):
    w.run(0.0, w.L, [(0.1, 0.0), (0.1, h - 0.08), (0.04, h), (0.0, h)], mat)


def veneered(a, b, toward, wide=4.6):
    """A wall of the lobby's: big flat sheets of wood, their joints thin and
    dark between them; stone along its foot, a cornice over it."""
    w = Wall_(a, b, toward)
    back = lends(w.quad(0, w.L, 0, DROP, 0.0, "joint"))
    n_ = max(1, round(w.L / wide))
    zs = (0.4, 3.6, 9.6, DROP - 0.3)
    for i in range(n_):
        for z0, z1 in zip(zs, zs[1:]):
            on(back, w.quad(w.L * i / n_ + 0.02, w.L * (i + 1) / n_ - 0.02, z0 + 0.02, z1 - 0.02, 0.008, "veneer"))
    w.back = back
    skirting(w)
    crown(w, DROP)
    return w


def ring(w, u0, u1, z0, z1, wide, v, mat):
    """A line all round a panel on a wall, its corners mitered."""
    a = [(u0, z0), (u1, z0), (u1, z1), (u0, z1)]
    b = [(u0 + wide, z0 + wide), (u1 - wide, z0 + wide), (u1 - wide, z1 - wide), (u0 + wide, z1 - wide)]
    return [face([w.at(*(a[i][0], v, a[i][1])), w.at(a[(i + 1) % 4][0], v, a[(i + 1) % 4][1]), w.at(b[(i + 1) % 4][0], v, b[(i + 1) % 4][1]), w.at(b[i][0], v, b[i][1])], mat, normal=tuple(w.n)) for i in range(4)]


def panelled(w, back, u0, u1, z0, z1, mats=("molding", "hallLine"), v=0.0):
    """A panel of thin molding on a wall (`back`, the face of it): a line
    that catches the light, the shadow of it inside, another finer."""
    on(back, *ring(w, u0, u1, z0, z1, 0.1, v + 0.01, mats[0]))
    on(back, *ring(w, u0 + 0.1, u1 - 0.1, z0 + 0.1, z1 - 0.1, 0.035, v + 0.01, mats[1]))
    if u1 - u0 > 1.0 and z1 - z0 > 1.0:
        on(back, *ring(w, u0 + 0.24, u1 - 0.24, z0 + 0.24, z1 - 0.24, 0.025, v + 0.01, mats[1]))


def hung(w, u, z, wd, hg, seed):
    """A painting in a white frame, colors laid over colors, a brass lamp
    over it."""
    r = random.Random(seed)
    a, b = wd / 2, hg / 2
    back = lends(w.quad(u - a, u + a, z - b, z + b, 0.16, "frameWhite"))
    c = [(u - a, z - b), (u + a, z - b), (u + a, z + b), (u - a, z + b)]
    for i in range(4):
        (ua, za), (ub, zb) = c[i], c[(i + 1) % 4]
        m = w.at((ua + ub) / 2, 0.08, (za + zb) / 2)
        on(back, face([w.at(ua, 0.0, za), w.at(ub, 0.0, zb), w.at(ub, 0.16, zb), w.at(ua, 0.16, za)], "hallLine", toward=tuple(Vector(m) * 2 - Vector(w.at(u, 0.08, z)))))
    iw, ih = a - 0.26, b - 0.26
    on(back, w.quad(u - iw - 0.05, u + iw + 0.05, z - ih - 0.05, z + ih + 0.05, 0.168, "hallLine"))
    on(back, w.quad(u - iw, u + iw, z - ih, z + ih, 0.176, "artB"))
    v = 0.184
    for k in range(9):
        a, b = iw * r.uniform(0.14, 0.5), ih * r.uniform(0.1, 0.42)
        cu, cz = r.uniform(-iw + a, iw - a), r.uniform(-ih + b, ih - b)
        turn = r.uniform(-0.25, 0.25)
        pts = []
        for i in range(14):
            t = 2 * math.pi * i / 14
            x = a * math.copysign(abs(math.cos(t)) ** 0.6, math.cos(t)) * r.uniform(0.9, 1.0)
            y = b * math.copysign(abs(math.sin(t)) ** 0.6, math.sin(t)) * r.uniform(0.9, 1.0)
            pts.append((max(-iw, min(iw, cu + x * math.cos(turn) - y * math.sin(turn))), max(-ih, min(ih, cz + x * math.sin(turn) + y * math.cos(turn)))))
        on(back, face([w.at(u + x, v, z + y) for x, y in pts], ("artA", "artC", "artD", "artA", "hallLine")[r.randrange(5)], normal=tuple(w.n)))
        v += 0.008
    top = z + hg / 2
    tube([w.at(u, 0.05, top + 0.1), w.at(u, 0.3, top + 0.32), w.at(u, 0.6, top + 0.3)], 0.03, "brass", n=5)
    tube([w.at(u - wd * 0.28, 0.62, top + 0.28), w.at(u + wd * 0.28, 0.62, top + 0.28)], 0.075, "brass", n=8)


# The doors' wall (x 0): glass between its posts, the night through it; a
# revolving door in the middle, a door either side.
face([(0, Y1, 0), (0, Y0, 0), (0, Y0, DROP), (0, Y1, DROP)], "veneer", normal=(1, 0, 0))
NIGHT = lends(face([(0.02, 12, 0.6), (0.02, -12, 0.6), (0.02, -12, 11.5), (0.02, 12, 11.5)], "night", normal=(1, 0, 0)))
# (The street through it: lit windows across the way, lamps along it.)
for k in range(60):
    y, z = -11.4 + 0.76 * rng.randrange(31), 5.2 + 0.82 * rng.randrange(8)
    on(NIGHT, face([(0.03, y + 0.17, z), (0.03, y - 0.17, z), (0.03, y - 0.17, z + 0.42), (0.03, y + 0.17, z + 0.42)], "nightWindow", normal=(1, 0, 0)))
for y in (-10.3, -8.6, 8.3, 9.9, 11.2):
    on(NIGHT, face([(0.03, y + 0.15 * math.cos(t), 3.9 + 0.15 * math.sin(t)) for t in (2 * math.pi * i / 8 for i in range(8))], "lamp", normal=(1, 0, 0)))
for y in (-12, -7.5, -4.8, 4.8, 7.5, 12):
    box((0.2, y, 6.05), (0.4, 0.5, 11.0), "brassDark")
box((0.2, 0, 11.6), (0.4, 24.6, 0.4), "brassDark")
box((0.2, 0, 0.3), (0.4, 24.6, 0.6), "brassDark")
for y in (-6.15, 6.15):
    box((0.15, y, 4.2), (0.12, 2.5, 7.6), "glass")
    box((0.28, y - 0.9, 4.0), (0.12, 0.1, 2.4), "brass")
# The revolving door: its drum of glass, its brass top and foot, its four
# wings.
cylinder((0.0, 0.0, 9.6), 4.6, 0.6, "brass", n=28)
cylinder((0.0, 0.0, 0.08), 4.6, 0.16, "brassDark", n=28)
for k in range(28):
    a0, a1 = 2 * math.pi * k / 28, 2 * math.pi * (k + 1) / 28
    if math.cos((a0 + a1) / 2) < 0.15:
        continue
    p0 = (4.5 * math.cos(a0), 4.5 * math.sin(a0))
    p1 = (4.5 * math.cos(a1), 4.5 * math.sin(a1))
    if abs(math.sin((a0 + a1) / 2)) < 0.42:
        continue
    face([(p0[0], p0[1], 0.16), (p1[0], p1[1], 0.16), (p1[0], p1[1], 9.3), (p0[0], p0[1], 9.3)], "glass", toward=(0, 0, 0))
cylinder((0.0, 0.0, 4.7), 0.22, 9.2, "brass", n=10)
for a in (0.4, 0.4 + math.pi / 2):
    d = Vector((math.cos(a), math.sin(a), 0))
    for s in (-1, 1):
        box(tuple(d * s * 2.3 + Vector((0, 0, 4.7))), (4.3, 0.12, 8.6), "glass", rot=Matrix.Rotation(a, 3, "Z"))
        box(tuple(d * s * 2.3 + Vector((0, 0, 3.6))), (4.3, 0.16, 0.14), "brass", rot=Matrix.Rotation(a, 3, "Z"))

# (Curtains drawn back either side of it.)
def curtain(y0, y1, h, x=0.35, folds=7):
    pts = [(x + 0.2 * (1 if k % 2 else -1) * (0.7 + 0.3 * math.sin(k * 2.3)), y0 + (y1 - y0) * k / (folds * 2)) for k in range(folds * 2 + 1)]
    whole, u = new_laid(), 0.0
    for (xa, ya), (xb, yb) in zip(pts, pts[1:]):
        v = u + math.hypot(xb - xa, yb - ya)
        c = [(xa, ya, 0.05), (xb, yb, 0.05), (xb, yb, h), (xa, ya, h)]
        laid(face(c, "curtain", toward=(20.0, (ya + yb) / 2, h / 2)), whole, dict(zip(c, ((u, 0.0), (v, 0.0), (v, h), (u, h)))))
        u = v


for s in (-1, 1):
    curtain(s * 11.9, s * 14.6, 12.3)
    tube([(0.45, s * 11.6, 12.4), (0.45, s * 15.0, 12.4)], 0.09, "brass", n=8)

# The far wall and the two sides (the elevators' side broken by their hall).
FAR = veneered((X1, Y0), (X1, Y1), (-1, 0, 0))
veneered((0, Y1), (LX0 - 1.2, Y1), (0, -1, 0))
veneered((LX1 + 1.2, Y1), (X1, Y1), (0, -1, 0))
DESK_WALL = veneered((X1, Y0), (0, Y0), (0, 1, 0))
FRONT_WALL = Wall_((0, Y0), (0, Y1), (1, 0, 0))
crown(FRONT_WALL, DROP)
hung(FAR, 22.0, 7.0, 7.0, 5.4, 5)
hung(FAR, 8.0, 7.0, 4.2, 5.4, 11)
hung(FAR, 36.0, 7.0, 4.2, 5.4, 12)
hung(Wall_((LX1, Y1), (X1, Y1), (0, -1, 0)), 15.0, 7.0, 4.4, 5.2, 21)
hung(Wall_((0, Y1), (LX0, Y1), (0, -1, 0)), 14.2, 7.0, 4.4, 5.2, 22)
hung(DESK_WALL, X1 - 14.0, 7.0, 5.0, 5.2, 31)

# Over the mouth of the elevators' hall: the wall down to its cased opening,
# its jambs and its head as deep as a man is wide, a panel in each.
MOUTH = Wall_((LX0 - 1.2, Y1), (LX1 + 1.2, Y1), (0, -1, 0))
MOUTH.quad(0, MOUTH.L, LH + 1.1, DROP, 0.0, "veneer")
crown(MOUTH, DROP)
JAMBS = [lends(MOUTH.quad(u, u + 1.2, 0, LH + 1.1, 0.12, "hall")) for u in (0, MOUTH.L - 1.2)]
MOUTH.quad(1.2, MOUTH.L - 1.2, LH, LH + 1.1, 0.12, "hall")
for u in (0.0, MOUTH.L):
    s = 1 if u else -1
    face([MOUTH.at(u, 0, 0), MOUTH.at(u, 0.12, 0), MOUTH.at(u, 0.12, LH + 1.1), MOUTH.at(u, 0, LH + 1.1)], "hall", normal=tuple(MOUTH.d * s))
for u, back in zip((0.16, MOUTH.L - 1.04), JAMBS):
    panelled(MOUTH, back, u, u + 0.88, 1.0, LH + 0.3, v=0.12)
MOUTH.run(-0.25, MOUTH.L + 0.25, [(0.12, LH + 0.75), (0.24, LH + 0.8), (0.24, LH + 0.98), (0.42, LH + 1.12), (0.62, LH + 1.2), (0.62, LH + 1.36), (0.0, LH + 1.42)], "molding")
face([(LX0, Y1 - 0.12, LH), (LX1, Y1 - 0.12, LH), (LX1, Y1, LH), (LX0, Y1, LH)], "hall", normal=(0, 0, -1))
for x, s in ((LX0, 1), (LX1, -1)):
    face([(x, Y1 - 0.12, 0), (x, Y1, 0), (x, Y1, LH), (x, Y1 - 0.12, LH)], "hall", normal=(s, 0, 0))

# THE HALL OF ELEVATORS: two each side facing across it, their doors of
# brass stamped with a small pattern, each in its frame of bronze, the floor
# it is at over it, its call buttons; a mirror on the end wall over a chest,
# flowers on it; its walls in panels, its own low ceiling, lamps in it.
SIDES = [Wall_((LX0, LY), (LX0, Y1), (1, 0, 0)), Wall_((LX1, Y1), (LX1, LY), (-1, 0, 0))]
END_WALL = Wall_((LX1, LY), (LX0, LY), (0, -1, 0))
for w in SIDES + [END_WALL]:
    w.back = lends(w.quad(0, w.L, 0, LH, 0.0, "hall"))
    crown(w, LH, k=0.6)
skirting(END_WALL)
face([(LX0, Y1, LH), (LX1, Y1, LH), (LX1, LY, LH), (LX0, LY, LH)], "ceiling", normal=(0, 0, -1))
LIFTS = []


def lift(w, u):
    """One elevator in the wall w, its middle at u along it."""
    # Its frame: two steps of bronze, the doors set back in it.
    for half, top, v, t in ((2.5, 8.75, 0.16, 0.34), (2.16, 8.41, 0.1, 0.2)):
        for k in (-1, 1):
            box(w.at(u + k * (half - t / 2), v / 2, top / 2), (t, v, top), "bronze", rot=w.R)
        box(w.at(u, v / 2, top - t / 2), (half * 2 - t * 2, v, t), "bronze", rot=w.R)
    for k in (-1, 1):
        a, b = sorted((u + k * 0.02, u + k * 1.96))
        leaf = lends(w.quad(a, b, 0.05, 8.21, 0.03, "brass"))
        # (The pattern: a row of plates, a leaf stamped in each.)
        nu, nz = 4, 9
        for i in range(nu):
            for j in range(nz):
                cu, cz = a + (b - a) * (i + 0.5) / nu, 0.25 + 7.8 * (j + 0.5) / nz
                pts = [w.at(cu + x, 0.036, cz + z) for x, z in ((0, -0.2), (0.13, -0.02), (0, 0.22), (-0.13, -0.02))]
                top = w.at(cu, 0.075, cz)
                for p in range(4):
                    on(leaf, face([pts[p], pts[(p + 1) % 4], top], "brassDark", toward=tuple(Vector(top) + w.n)))
        for j in range(nz + 1):
            z = 0.25 + 7.8 * j / nz
            on(leaf, w.quad(a + 0.04, b - 0.04, z - 0.02, z + 0.02, 0.038, "brassDark"))
    w.quad(u - 0.02, u + 0.02, 0.05, 8.21, 0.034, "screen")
    # Where it is: a dark glass over it, an arrow and a number lit on it.
    box(w.at(u, 0.08, 9.15), (1.3, 0.12, 0.5), "screen", rot=w.R, bevel=0.02, segments=1)
    face([w.at(u - 0.42, 0.15, 9.03), w.at(u - 0.14, 0.15, 9.03), w.at(u - 0.28, 0.15, 9.29)], "lamp", normal=tuple(w.n))
    for a, b, c, d in ((0.12, 0.36, 9.26, 9.3), (0.32, 0.36, 9.16, 9.3), (0.12, 0.36, 9.14, 9.18), (0.12, 0.16, 9.02, 9.16), (0.12, 0.36, 9.0, 9.04)):
        w.quad(u + a, u + b, c, d, 0.15, "lamp")


for w, us, s in ((SIDES[0], (LY - Y1 - 4.2, LY - Y1 - 10.0), 1), (SIDES[1], (4.2, 10.0), -1)):
    for u in us:
        lift(w, u)
        panelled(w, w.back, u - 2.4, u - 0.85, 8.95, 9.75)
        panelled(w, w.back, u + 0.85, u + 2.4, 8.95, 9.75)
    for u in (0.1, w.L - 1.6) if s > 0 else (0.1, w.L - 1.4):
        panelled(w, w.back, u + 0.15, u + 1.3, 1.0, 9.75)
    # (Between the two: the buttons that call them.)
    u = sum(us) / 2
    box(w.at(u, 0.04, 4.0), (0.34, 0.06, 0.95), "brass", rot=w.R, bevel=0.015, segments=1)
    for z in (3.82, 4.18):
        cylinder(w.at(u, 0.08, z), 0.085, 0.05, "lamp", n=10, axis=tuple(w.n))
for x, s in ((LX0, 1), (LX1, -1)):
    for y in (Y1 + 4.2, Y1 + 10.0):
        LIFTS.append((x + s * 2.6, y, -s))
MX = (LX0 + LX1) / 2
# The chest: black lacquer, its drawers lined in brass.
CH = Wall_((MX + 3.2, LY - 1.85), (MX - 3.2, LY - 1.85), (0, -1, 0))
box((MX, LY - 1.0, 1.5), (6.4, 1.7, 2.5), "chest", bevel=0.04, segments=1)
box((MX, LY - 1.0, 2.8), (6.6, 1.84, 0.12), "deskTop", bevel=0.03, segments=1)
CH_FRONT = lends(CH.quad(0.05, CH.L - 0.05, 0.3, 2.72, 0.006, "chest"))
for k in range(3):
    for j in range(2):
        u0, z0 = 0.15 + 2.05 * k, 0.4 + 1.12 * j
        for a, b, c, d in ((u0, u0 + 2.0, z0, z0 + 0.03), (u0, u0 + 2.0, z0 + 1.03, z0 + 1.06), (u0, u0 + 0.03, z0, z0 + 1.06), (u0 + 1.97, u0 + 2.0, z0, z0 + 1.06)):
            on(CH_FRONT, CH.quad(a, b, c, d, 0.012, "brass"))
        cylinder(CH.at(u0 + 1.0, 0.07, z0 + 0.53), 0.07, 0.12, "brass", n=8, axis=(0, 1, 0))
for x in (-3.0, 3.0):
    for y in (-0.7, 0.7):
        cylinder((MX + x, LY - 1.0 + y, 0.13), 0.09, 0.26, "brass", n=8)
# The mirror over it, its frame of brass.
box((MX, LY - 0.07, 6.2), (6.4, 0.12, 5.2), "brassDark", bevel=0.03, segments=1)
box((MX, LY - 0.11, 6.2), (6.0, 0.12, 4.8), "brass", bevel=0.03, segments=1)
face([(MX - 2.86, LY - 0.18, 3.94), (MX + 2.86, LY - 0.18, 3.94), (MX + 2.86, LY - 0.18, 8.46), (MX - 2.86, LY - 0.18, 8.46)], "mirror", normal=(0, -1, 0))
for u in (0.35, END_WALL.L - 3.35):
    panelled(END_WALL, END_WALL.back, u, u + 3.0, 1.0, 9.75)


def petals(at, r, turn, tip):
    """A flower's five petals, cupped round its middle, open along `tip`."""
    T = Vector(tip).normalized()
    a = T.orthogonal().normalized()
    b = T.cross(a)
    C = Vector(at)
    for k in range(5):
        t = turn + 2 * math.pi * k / 5
        d = a * math.cos(t) + b * math.sin(t)
        e = T.cross(d)
        face([tuple(C), tuple(C + d * r * 0.6 + e * r * 0.36 + T * r * 0.2), tuple(C + d * r * 1.05 + T * r * 0.1), tuple(C + d * r * 0.6 - e * r * 0.36 + T * r * 0.2)], "flower", toward=tuple(C + T * 9))


def orchids(c, n=5, k=1.0):
    """Orchids in a low white pot: their long leaves, their stems bent over,
    flowers all down them."""
    x, y, z = c
    lathe(c, [(0.0, 0.0), (0.34 * k, 0.0), (0.46 * k, 0.2 * k), (0.5 * k, 0.62 * k), (0.44 * k, 0.62 * k), (0.42 * k, 0.5 * k), (0.0, 0.5 * k)], "pot", n=16, caps=(False, False))
    for i in range(n * 2):
        a = 2 * math.pi * i / (n * 2) + rng.uniform(-0.2, 0.2)
        d = Vector((math.cos(a), math.sin(a), 0))
        e = Vector((-d.y, d.x, 0)) * 0.11 * k
        p = [Vector((x, y, z + 0.5 * k)) + d * r * k + Vector((0, 0, h * k)) for r, h in ((0.1, 0.0), (0.42, 0.28), (0.8, 0.12))]
        face([tuple(p[0] - e * 0.5), tuple(p[0] + e * 0.5), tuple(p[1] + e), tuple(p[1] - e)], "leaf", normal=(0, 0, 1))
        face([tuple(p[1] - e), tuple(p[1] + e), tuple(p[2])], "leaf", normal=(0, 0, 1))
    for i in range(n):
        a = 2 * math.pi * i / n + rng.uniform(-0.3, 0.3)
        d = Vector((math.cos(a), math.sin(a), 0))
        pts = [Vector((x, y, z + 0.5 * k)) + d * r * k + Vector((0, 0, h * k)) for r, h in ((0.08, 0.0), (0.16, 0.9), (0.34, 1.55), (0.68, 1.85), (1.05, 1.72))]
        tube([tuple(p) for p in pts], 0.02 * k, "stem", n=4)
        for j in range(6):
            t = 2.0 + 2.0 * j / 5
            lo = min(3, int(t))
            p = pts[lo].lerp(pts[lo + 1], t - lo)
            side = Vector((-d.y, d.x, 0)) * (0.11 if j % 2 else -0.11) * k
            petals(tuple(p + side), 0.17 * k, j * 0.7, tuple(d * 0.6 + side * 6 + Vector((0, 0, -0.2))))


def fruit(c, r=0.62, n=9, mats=("fruitA", "fruitB", "fruitC")):
    """A white bowl of fruit."""
    x, y, z = c
    lathe(c, [(0.0, 0.0), (r * 0.45, 0.0), (r * 0.5, 0.06), (r * 0.9, 0.3), (r, 0.42), (r * 0.94, 0.42), (r * 0.8, 0.28), (0.0, 0.2)], "bowl", n=18, caps=(False, False))
    for k in range(n):
        out = k < n - 3
        a = 2 * math.pi * k / (n - 3 if out else 3)
        q = r * (0.58 if out else 0.24)
        made = bmesh.ops.create_uvsphere(bm, u_segments=8, v_segments=6, radius=0.18, matrix=Matrix.Translation(Vector((x + q * math.cos(a), y + q * math.sin(a), z + (0.42 if out else 0.62)))))
        for f in {f for v in made["verts"] for f in v.link_faces}:
            f.material_index = MAT_ID[mats[k % len(mats)]]


orchids((MX, LY - 0.95, 2.86), n=6)
fruit((MX + 2.1, LY - 1.0, 2.86), r=0.6)
for k in range(6):
    bottle((MX - 2.7 + 0.3 * (k % 3), LY - 1.25 + 0.34 * (k // 3), 2.86), h=0.7, r=0.11)
DOWN = []


def downlight(x, y, z):
    """A small round lamp let into the ceiling, its ring."""
    lathe((x, y, z), [(0.24, -0.03), (0.36, 0.0)], "ceiling", n=12, caps=(False, False))
    face([(x + 0.24 * math.cos(2 * math.pi * k / 12), y + 0.24 * math.sin(2 * math.pi * k / 12), z - 0.02) for k in range(12)], "lamp", normal=(0, 0, -1))
    DOWN.append((x, y, z))


for y in (Y1 + 2.0, Y1 + 7.0, Y1 + 12.0):
    for x in (MX - 3.0, MX + 3.0):
        downlight(x, y, LH)

# ---- the columns: big, round, plain, sheets of the same wood round them ------
COLS = [(16.0, 11.5), (16.0, -11.5), (40.0, 11.5), (40.0, -11.5)]
for x, y in COLS:
    lathe((x, y, 0.0), [(1.42, 0.0), (1.42, 0.3), (1.36, 0.34)], "marbleDark", n=36, caps=(False, False))
    lathe((x, y, 0.0), [(1.35, 0.3), (1.35, DROP)], "veneer", n=36, caps=(False, False))
    for z in (5.2, 10.1):
        lathe((x, y, z), [(1.356, -0.022), (1.356, 0.022)], "joint", n=36, caps=(False, False))

# ---- the ceiling: white, two long trays let into it, lit from their edges ----
TRAYS = [(4.5, 25.5, -7.5, 7.5), (30.5, 51.5, -7.5, 7.5)]
xs = [0.0] + [x for t in TRAYS for x in t[:2]] + [X1]
for i, (xa, xb) in enumerate(zip(xs, xs[1:])):
    if i % 2 == 0:
        face([(xa, Y0, DROP), (xb, Y0, DROP), (xb, Y1, DROP), (xa, Y1, DROP)], "ceiling", normal=(0, 0, -1))
    else:
        for ya, yb in ((Y0, -7.5), (7.5, Y1)):
            face([(xa, ya, DROP), (xb, ya, DROP), (xb, yb, DROP), (xa, yb, DROP)], "ceiling", normal=(0, 0, -1))
for x0, x1, y0, y1 in TRAYS:
    # (Its lip: a step of molding round it, turned up; over that the light,
    # out of sight, and the tray wider than its opening.)
    round_ = lambda g, z: [(x0 - g, y0 - g, z), (x1 + g, y0 - g, z), (x1 + g, y1 + g, z), (x0 - g, y1 + g, z)]
    steps = [round_(0.5, DROP - 0.002), round_(0.5, DROP - 0.12), round_(0.12, DROP - 0.12), round_(0.0, DROP), round_(0.0, DROP + 0.45), round_(1.1, DROP + 0.45)]
    mid = ((x0 + x1) / 2, (y0 + y1) / 2)
    ways = ("out", "down", "in", "in", "up")
    for a, b, way in zip(steps, steps[1:], ways):
        for i in range(4):
            j = (i + 1) % 4
            m = sum((Vector(p) for p in (a[i], a[j], b[j], b[i])), Vector()) / 4
            to = {"out": m * 2 - Vector((*mid, m.z)), "down": m + Vector((0, 0, -5)), "in": Vector((*mid, m.z)), "up": m + Vector((0, 0, 5))}[way]
            face([a[i], a[j], b[j], b[i]], "molding", toward=tuple(to))
    a, b = round_(1.1, DROP + 0.45), round_(1.1, H)
    for i in range(4):
        j = (i + 1) % 4
        face([a[i], a[j], b[j], b[i]], "tray", toward=(*mid, H - 0.6))
    face(b, "tray", normal=(0, 0, -1))
for x in (5.0, 11.0, 22.0, 28.0, 34.0, 46.0, 51.0):
    for y in (-17.5, -10.0, 10.0, 17.5):
        downlight(x, y, DROP)
# A light over each tray's middle: three rings of glass rods, one in another.
CHANDELIERS = [(15.0, 0.0), (41.0, 0.0)]
for x, y in CHANDELIERS:
    cylinder((x, y, H - 0.1), 0.5, 0.2, "brass", n=16)
    for r, z0, z1, n in ((2.5, 13.7, 14.7, 32), (1.75, 13.0, 14.1, 24), (1.0, 12.2, 13.4, 14)):
        for z in (z1, z0):
            torus((x, y, z), r, 0.045, "brass", n=24, m=3)
        for k in range(n):
            a = 2 * math.pi * k / n
            cylinder((x + r * math.cos(a), y + r * math.sin(a), (z0 + z1) / 2), 0.055, z1 - z0, "shade", n=4, cap=False)
        for k in range(3):
            a = 2 * math.pi * k / 3 + r
            tube([(x + r * math.cos(a), y + r * math.sin(a), z1), (x + 0.3 * math.cos(a), y + 0.3 * math.sin(a), H - 0.2)], 0.014, "brass", n=3)

# Sconces on the walls: a brass arm, a small shade.
SCONCES = []
for x in (8.0, 25.5, 53.0):
    SCONCES.append((x, Y0, (0, 1)))
for x in (8.0, 45.2, 55.0):
    SCONCES.append((x, Y1, (0, -1)))
for y in (-15.0, -7.0, 7.0, 15.0):
    SCONCES.append((X1, y, (-1, 0)))
for x, y, n in SCONCES:
    A = lambda v, z: (x + n[0] * v, y + n[1] * v, z)
    cylinder(A(0.05, 7.6), 0.22, 0.1, "brass", n=12, axis=(*n, 0))
    tube([A(0.1, 7.6), A(0.35, 7.5), A(0.5, 7.65), A(0.5, 7.95)], 0.035, "brass", n=6)
    lathe(A(0.5, 7.9), [(0.34, 0.0), (0.22, 0.7)], "shade", n=16, caps=(False, False))

# ---- the front desk ------------------------------------------------------------
DX0, DX1, DY = 28.0, 50.0, Y0 + 6.0
DM = (DX0 + DX1) / 2
box((DM, DY, 2.0), (DX1 - DX0, 2.3, 3.7), "deskWood")
box((DM, DY, 0.12), (DX1 - DX0 - 0.3, 2.0, 0.24), "chest")
DF = Wall_((DX1, DY + 1.15), (DX0, DY + 1.15), (0, 1, 0))
DF_FRONT = lends(DF.quad(0, DF.L, 0.16, 3.84, 0.006, "deskWood"))
for k in range(6):
    u0 = 0.25 + (DF.L - 0.3) * k / 6
    panelled(DF, DF_FRONT, u0, u0 + (DF.L - 0.3) / 6 - 0.2, 0.5, 3.6, mats=("deskLine", "chest"), v=0.006)
for k in range(7):
    u = 0.15 + (DF.L - 0.3) * k / 6
    on(DF_FRONT, DF.quad(u - 0.035, u + 0.035, 0.24, 3.84, 0.02, "brass"))
on(DF_FRONT, DF.quad(0, DF.L, 0.16, 0.24, 0.02, "brass"))
box((DM, DY - 0.05, 3.94), (DX1 - DX0 + 0.5, 2.9, 0.2), "deskTop", bevel=0.05, segments=2)
for x in (DX0 + 4.0, DX0 + 11.0, DX0 + 18.0):
    # (A screen to a clerk, its back to the lobby; a keyboard, a pad of
    # paper and a pen for whoever is signing.)
    R = Matrix.Rotation(math.radians(8), 3, "X")
    box((x, DY - 0.75, 4.75), (1.75, 0.09, 1.02), "screen", rot=R, bevel=0.03, segments=1)
    box((x, DY - 0.7, 4.72), (0.7, 0.14, 0.5), "bagTrim", rot=R, bevel=0.03, segments=1)
    box((x, DY - 0.68, 4.25), (0.14, 0.08, 0.5), "bagTrim")
    cylinder((x, DY - 0.68, 4.05), 0.34, 0.03, "bagTrim", n=16)
    box((x, DY - 1.15, 4.06), (1.3, 0.42, 0.04), "bagTrim")
    box((x + 1.6, DY + 0.7, 4.055), (0.55, 0.75, 0.03), "envelope", rot=Matrix.Rotation(0.12, 3, "Z"))
    tube([(x + 1.5, DY + 0.6, 4.09), (x + 1.75, DY + 0.95, 4.09)], 0.015, "chest", n=4)
# (A bell, a phone, a lamp at each end, orchids.)
lathe((DM - 1.9, DY + 0.75, 4.04), [(0.2, 0.0), (0.2, 0.04), (0.16, 0.06), (0.14, 0.14), (0.07, 0.2), (0.02, 0.21), (0.02, 0.26)], "brass", n=14)
LAMPS = [(DX0 + 1.0, DY, 4.04), (DX1 - 1.0, DY, 4.04)]


def table_lamp(c, k=1.0):
    lathe(c, [(0.32 * k, 0.0), (0.32 * k, 0.06), (0.1 * k, 0.12), (0.22 * k, 0.45 * k), (0.24 * k, 0.75 * k), (0.07 * k, 1.15 * k), (0.03 * k, 1.45 * k)], "brass", n=16)
    lathe(tuple(Vector(c) + Vector((0, 0, 1.3 * k))), [(0.66 * k, 0.0), (0.48 * k, 0.95 * k)], "shade", n=20, caps=(False, False))
    cylinder(tuple(Vector(c) + Vector((0, 0, 1.75 * k))), 0.3 * k, 0.3, "lamp", n=8)


for c in LAMPS:
    table_lamp(c)
orchids((DM + 3.4, DY + 0.35, 4.04), n=5, k=0.9)
# The wall behind it: three big paintings, a long shelf under them.
for k, (dx, wd) in enumerate(((-6.6, 5.0), (0.0, 6.6), (6.6, 5.0))):
    hung(DESK_WALL, X1 - (DM + dx), 8.0, wd, 5.0, 41 + k)
box((DM, Y0 + 0.65, 2.9), (17.0, 1.1, 0.16), "deskTop", bevel=0.03, segments=1)
box((DM, Y0 + 0.6, 1.45), (16.6, 1.0, 2.8), "deskWood")

# ---- the sofas by the doors ----------------------------------------------------
SPOTS = []
SPOT_KINDS = ["sofa", "lift", "table", "desk", "stand", "cart", "staff"]
SEAT_Z = 1.45


def stuffed(L, R, w, deep, seats):
    """What a sofa and an armchair are: `w` across, `deep` from its back to
    its front - its frame on short legs, arms rolled over, a back stuffed, a
    cushion a seat and one behind it, soft."""
    for a in (-deep / 2 + 0.3, deep / 2 - 0.3):
        for b in (-w / 2 + 0.3, w / 2 - 0.3):
            lathe(L(a, b, 0.0), [(0.07, 0.0), (0.11, 0.36)], "tableWood", n=8)
    box(L(0, 0, 0.72), (deep - 0.1, w - 0.1, 0.72), "sofa", rot=R, bevel=0.08, segments=2)
    pad(L(-deep / 2 + 0.36, 0, 1.75), (w - 0.1, 0.62, 2.1), "sofa", rot=R @ Matrix(((0, 1, 0), (1, 0, 0), (0, 0, 1))), r=0.22, puff=0.05)
    for s in (-1, 1):
        pad(L(0.02, s * (w / 2 - 0.3), 1.32), (deep, 0.62, 1.42), "sofa", rot=R, r=0.26, puff=0.06)
    each = (w - 1.24) / seats
    for k in range(seats):
        b = -w / 2 + 0.62 + each * (k + 0.5)
        pad(L(0.28, b, 1.24), (deep - 0.8, each - 0.03, 0.42), "cushion", rot=R, r=0.14, puff=0.06)
        # (The one behind him, leant on the back.)
        tilt = R @ Matrix.Rotation(math.radians(76), 3, "Y")
        pad(L(-deep / 2 + 0.82, b, 2.1), (1.4, each - 0.06, 0.36), "cushion", rot=tilt, r=0.18, puff=0.12)


def sofa(cx, cy, yaw, seats=3):
    """A deep sofa turned `yaw` (its front that way), a cushion a seat: the
    seats' spots."""
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(Vector((cx, cy, 0)) + R @ Vector((a, b, z)))
    w = 2.3 * seats + 1.24
    stuffed(L, R, w, 3.0, seats)
    for k in range(seats):
        b = 2.3 * (k - (seats - 1) / 2)
        SPOTS.append({"x": L(0.25, b, 0)[0], "y": L(0.25, b, 0)[1], "z": SEAT_Z, "angle": yaw, "kind": "sofa"})
    # (A pillow thrown in its corner.)
    pad(L(-0.42, w / 2 - 0.95, 2.05), (1.15, 1.15, 0.3), "pillow", rot=R @ Matrix.Rotation(math.radians(-28), 3, "Z") @ Matrix.Rotation(math.radians(70), 3, "Y"), r=0.12, puff=0.14, back=True)


def armchair(cx, cy, yaw):
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(Vector((cx, cy, 0)) + R @ Vector((a, b, z)))
    stuffed(L, R, 3.3, 2.9, 1)
    SPOTS.append({"x": L(0.25, 0, 0)[0], "y": L(0.25, 0, 0)[1], "z": SEAT_Z, "angle": yaw, "kind": "sofa"})


# A rug, a low table on it, a sofa either side, a chair at its end, a lamp
# on a small table at the other.
RX, RY = 9.0, 12.0
for g, mat, z in ((0.0, "rugBorder", 0.012), (0.35, "rug", 0.018), (0.8, "rugBorder", 0.022), (0.95, "rug", 0.026)):
    on(FLOOR, slab(RX - 6.5 + g, RX + 6.5 - g, RY - 5.4 + g, RY + 5.4 - g, mat, z))
for i in range(7):
    for j in range(5):
        x, y = RX - 4.5 + 1.5 * i, RY - 3.4 + 1.7 * j
        on(FLOOR, face([(x - 0.42, y, 0.03), (x, y - 0.5, 0.03), (x + 0.42, y, 0.03), (x, y + 0.5, 0.03)], "rugBorder", normal=(0, 0, 1)))
        on(FLOOR, face([(x - 0.24, y, 0.034), (x, y - 0.3, 0.034), (x + 0.24, y, 0.034), (x, y + 0.3, 0.034)], "pillow", normal=(0, 0, 1)))
box((RX, RY, 1.25), (4.6, 2.4, 0.14), "deskTop", bevel=0.04, segments=2)
for a in (-2.1, 2.1):
    for b in (-1.0, 1.0):
        box((RX + a, RY + b, 0.6), (0.1, 0.1, 1.18), "brass")
    box((RX + a, RY, 0.12), (0.08, 2.0, 0.08), "brass")
for b in (-1.0, 1.0):
    box((RX, RY + b, 1.14), (4.2, 0.08, 0.08), "brass")
sofa(RX, RY - 3.6, math.pi / 2)
sofa(RX, RY + 3.6, -math.pi / 2)
armchair(RX + 5.0, RY, math.pi)
# (On the table: books, a tray, orchids.)
for k, (w_, d_, mat) in enumerate(((1.15, 0.85, "artC"), (1.05, 0.8, "frameWhite"), (0.95, 0.7, "artD"))):
    turn = Matrix.Rotation(0.1 + 0.12 * k, 3, "Z")
    box((RX - 1.4, RY - 0.4, 1.38 + 0.13 * k), (w_, d_, 0.12), mat, rot=turn, bevel=0.015, segments=1)
box((RX + 1.4, RY + 0.35, 1.35), (1.3, 0.85, 0.05), "brass", bevel=0.02, segments=1)
for dx in (-0.25, 0.25):
    cup((RX + 1.4 + dx, RY + 0.35, 1.37), lid=False)
orchids((RX + 0.1, RY, 1.32), n=4, k=0.72)
cylinder((RX - 5.0, RY, 1.95), 1.0, 0.1, "deskTop", n=24)
lathe((RX - 5.0, RY, 0.0), [(0.62, 0.03), (0.6, 0.1), (0.1, 0.2), (0.08, 1.9)], "brass", n=16)
LAMPS.append((RX - 5.0, RY, 2.0))
table_lamp(LAMPS[-1], 1.15)


# Palms in big white pots, in the corners and by the columns.
def palm(x, y, s=1.0):
    lathe((x, y, 0.0), [(0.0, 0.0), (0.72 * s, 0.0), (0.98 * s, 1.0 * s), (1.02 * s, 1.9 * s), (0.94 * s, 1.9 * s), (0.9 * s, 1.7 * s)], "pot", n=20, caps=(False, False))
    face([(x + 0.91 * s * math.cos(2 * math.pi * k / 20), y + 0.91 * s * math.sin(2 * math.pi * k / 20), 1.72 * s) for k in range(20)], "soil", normal=(0, 0, 1))
    for k in range(11):
        a = 2.4 * k + rng.uniform(-0.2, 0.2)
        d = Vector((math.cos(a), math.sin(a), 0))
        e = Vector((-d.y, d.x, 0))
        out, up = (2.7, 3.4) if k < 6 else (2.2, 4.7) if k < 10 else (1.2, 5.8)
        # (Its stalk bent over, a row of leaves down each side of it.)
        at = lambda t: Vector((x, y, 1.7 * s)) + d * out * s * t**1.4 + Vector((0, 0, up * s * (1.75 * t - 1.0 * t * t)))
        line = [at(t) for t in (0.0, 0.25, 0.5, 0.75, 1.0)]
        tube([tuple(p) for p in line], 0.035 * s, "stem", n=3)
        for j in range(8):
            t = 0.32 + 0.68 * j / 7
            p, q = at(t), at(min(1.0, t + 0.05))
            on = (at(t) - at(t - 0.05)).normalized()
            ln = (1.25 - 0.75 * abs(t - 0.55) * 1.6) * s
            for sd in (-1, 1):
                tip = p + (e * sd * 0.86 + on * 0.5).normalized() * ln + Vector((0, 0, -0.32 * ln))
                w_ = on * 0.13 * s
                mid = p.lerp(tip, 0.45) + Vector((0, 0, 0.08 * s))
                face([tuple(p), tuple(mid - w_), tuple(tip), tuple(mid + w_)], "leaf", toward=tuple(mid + Vector((0, 0, 9))))


for x, y in ((3.0, Y0 + 3.0), (X1 - 3.0, Y1 - 3.0), (X1 - 3.0, Y0 + 3.0), (LX0 - 3.0, Y1 - 2.0)):
    palm(x, y)

# ---- the team's: its table, its keys, its bags --------------------------------
TX, TY = 29.0, 16.5
# Its cloth: over its edge and down to the floor, in folds.
def spread(cx, cy, w, d, h, mat):
    n = 96
    base = []
    per = 2 * (w + d)
    for k in range(n):
        t = per * k / n
        for (x0, y0, dx, dy, ln) in ((-w / 2, -d / 2, 1, 0, w), (w / 2, -d / 2, 0, 1, d), (w / 2, d / 2, -1, 0, w), (-w / 2, d / 2, 0, -1, d)):
            if t <= ln:
                base.append((x0 + dx * t, y0 + dy * t, dy, -dx))
                break
            t -= ln
    rings = []
    for z, out, deep in ((h, 0.0, 0.0), (h - 0.05, 0.05, 0.0), (h - 0.5, 0.07, 0.03), (h * 0.45, 0.12, 0.08), (0.04, 0.2, 0.13)):
        rings.append([(cx + x + nx * (out + deep * math.sin(k * 1.9 + 0.6 * math.sin(k * 0.37))), cy + y + ny * (out + deep * math.sin(k * 1.9 + 0.6 * math.sin(k * 0.37))), z) for k, (x, y, nx, ny) in enumerate(base)])
    # (Its light on one strip, all round it.)
    whole, down = new_laid(), [h - r[0][2] for r in rings]
    for (a, b), (za, zb) in zip(zip(rings, rings[1:]), zip(down, down[1:])):
        for i in range(n):
            j = (i + 1) % n
            c = [a[i], a[j], b[j], b[i]]
            nx, ny = base[i][2], base[i][3]
            u0, u1 = per * 1.15 * i / n, per * 1.15 * (i + 1) / n
            laid(face(c, mat, toward=(a[i][0] + nx * 9, a[i][1] + ny * 9, h / 2)), whole, dict(zip(c, ((u0, za), (u1, za), (u1, zb), (u0, zb)))))
    return lends(face(rings[0], mat, normal=(0, 0, 1)))


TOP = spread(TX, TY, 8.0, 2.8, 2.46, "cloth")
# The keys: envelopes laid in rows, a few stacked.
for i in range(7):
    for j in range(3):
        x = TX - 3.5 + 0.62 * i
        y = TY - 0.85 + 0.6 * j
        for k in range(rng.randint(1, 3)):
            turn = Matrix.Rotation(rng.uniform(-0.12, 0.12), 3, "Z")
            at = lambda a, b, z: tuple(Vector((x, y, 0)) + turn @ Vector((a, b, z)))
            z = 2.475 + 0.02 * k
            for w_, d_, up, mat in ((0.27, 0.185, 0.0, "hallLine"), (0.25, 0.165, 0.006, "envelope")):
                on(TOP, face([at(-w_, -d_, z + up), at(w_, -d_, z + up), at(w_, d_, z + up), at(-w_, d_, z + up)], mat, normal=(0, 0, 1)))
# Water, fruit in a bowl.
for k in range(12):
    bottle((TX + 1.15 + 0.3 * (k % 4), TY - 0.85 + 0.32 * (k // 4), 2.46), h=0.7, r=0.11)
fruit((TX + 3.1, TY + 0.3, 2.46), r=0.72, n=11)
for k in range(2):
    folded((TX + 1.6, TY + 0.75, 2.53 + 0.1 * k), (0.8, 0.6, 0.1), "cloth", folds=1)
SPOTS.append({"x": TX - 1.5, "y": TY - 2.3, "z": 0.0, "angle": math.pi / 2, "kind": "table"})
SPOTS.append({"x": TX + 1.5, "y": TY - 2.4, "z": 0.0, "angle": math.pi / 2, "kind": "table"})
# (Behind it, the one handing them out.)
SPOTS.append({"x": TX - 0.5, "y": TY + 2.4, "z": 0.0, "angle": -math.pi / 2, "kind": "staff"})


def cart(cx, cy, yaw):
    """A bell cart: its carpeted deck on big wheels, its brass posts bent
    in to meet over it, a rail between them, a suit bag hung from it - the
    team's bags on it."""
    R = Matrix.Rotation(yaw, 3, "Z")
    L = lambda a, b, z: tuple(Vector((cx, cy, 0)) + R @ Vector((a, b, z)))
    box(L(0, 0, 0.86), (4.4, 2.1, 0.1), "rug", rot=R)
    box(L(0, 0, 0.74), (4.6, 2.3, 0.16), "brass", rot=R, bevel=0.05, segments=2)
    for a in (-1.85, 1.85):
        for b in (-0.85, 0.85):
            cylinder(L(a, b, 0.33), 0.33, 0.13, "bagTrim", n=16, axis=tuple(R @ Vector((0, 1, 0))))
            cylinder(L(a, b, 0.33), 0.2, 0.15, "brass", n=12, axis=tuple(R @ Vector((0, 1, 0))))
            box(L(a, b, 0.62), (0.14, 0.24, 0.16), "brassDark", rot=R)
    for a in (-1, 1):
        for b in (-1, 1):
            pts = [L(a * 2.1, b * 0.95, 0.8), L(a * 2.1, b * 0.95, 4.6)]
            for t in range(1, 7):
                q = math.pi / 2 * t / 6
                pts.append(L(a * (2.1 - 0.9 * (1 - math.cos(q))), b * 0.95 * math.cos(q), 4.6 + 1.5 * math.sin(q)))
            tube(pts, 0.075, "brass", n=6)
        lathe(L(a * 1.2, 0, 6.08), [(0.03, 0.0), (0.12, 0.05), (0.15, 0.16), (0.1, 0.27), (0.0, 0.31)], "brass", n=10)
    tube([L(-1.2, 0, 6.08), L(1.2, 0, 6.08)], 0.07, "brass", n=8)
    # The suit bag: flat, long, its hanger's hook over the rail.
    tube([L(-0.55, 0, 5.62), L(-0.55, 0, 6.05), L(-0.55, 0.09, 6.17)], 0.02, "zip", n=4)
    prof = lambda w, d, z: [L(-0.55 + d * math.sin(t) * 1.0, w * math.cos(t), z) for t in (2 * math.pi * i / 12 for i in range(12))]
    loft([prof(0.12, 0.06, 5.66), prof(0.8, 0.13, 5.32), prof(0.86, 0.17, 4.4), prof(0.84, 0.15, 3.35)], "bagTrim")
    duffel(L(-1.0, 0.05, 0.91), yaw + 0.1, "bag", "bagTrim", size=(2.1, 1.05, 1.0))
    duffel(L(1.15, 0.1, 0.91), yaw + math.pi / 2 - 0.08, "bag", "bagTrim", size=(1.8, 1.0, 0.95))
    duffel(L(-0.75, -0.05, 1.88), yaw - 0.12, "bag", "bagTrim", size=(1.95, 0.95, 0.9))
    case(L(1.2, 0.0, 1.88), yaw, lying=True)
    SPOTS.append({"x": L(0, -2.2, 0)[0], "y": L(0, -2.2, 0)[1], "z": 0.0, "angle": yaw - math.pi / 2, "kind": "cart"})


def case(c, yaw, lying=False, mat="bagTrim"):
    """A hard case on wheels: stood on them, or laid flat."""
    R = Matrix.Rotation(yaw, 3, "Z")
    if lying:
        R = R @ Matrix.Rotation(math.radians(90), 3, "Y")
    up = 0.42 if lying else 1.05
    C = Vector(c) + Vector((0, 0, up))
    L = lambda a, b, z: tuple(C + R @ Vector((a, b, z)))
    box(L(0, 0, 0.0), (0.76, 1.35, 1.9), mat, rot=R, bevel=0.14, segments=2)
    for k in range(5):
        for a in (-0.385, 0.385):
            box(L(a, -0.44 + 0.22 * k, 0.0), (0.03, 0.09, 1.45), mat, rot=R)
    if not lying:
        for a in (-0.25, 0.25):
            for b in (-0.52, 0.52):
                cylinder(L(a, b, -0.98), 0.08, 0.06, "zip", n=8, axis=tuple(R @ Vector((0, 1, 0))))
        for b in (-0.3, 0.3):
            tube([L(-0.3, b, 0.92), L(-0.3, b, 1.95)], 0.025, "zip", n=5)
        box(L(-0.3, 0, 1.97), (0.12, 0.72, 0.1), "bagTrim", rot=R, bevel=0.03, segments=1)


cart(44.0, 15.0, 0.15)
cart(49.0, 9.5, -0.4)
# A few bags on the floor by the elevators, a case or two.
# (Clear of the way in to it.)
duffel((LX1 + 3.2, Y1 - 1.4, 0.0), 0.15, "bag", "bagTrim")
duffel((LX1 - 1.6, Y1 + 12.6, 0.0), 1.4, "bag", "bagTrim", size=(1.9, 0.95, 0.9))
case((LX0 + 1.0, Y1 + 13.0, 0.0), 0.2)

# Where they stand, waiting: in front of each elevator, and about its hall.
for x, y, s in LIFTS:
    SPOTS.append({"x": x, "y": y, "z": 0.0, "angle": 0.0 if s > 0 else math.pi, "kind": "lift"})
# (Down its middle, clear of those at the elevators.)
# (A few out in the lobby: at the desk, at a cart for a bag, by the hall's
# mouth - off its middle, where it is seen into from.)
for x, y, a in ((24.0, 19.5, 1.2), (27.8, 28.5, 0.3), (31.0, 24.5, 2.6), (42.5, 10.5, 0.9), (37.0, -13.2, -math.pi / 2), (20.4, 15.6, 0.4), (37.0, 19.0, 2.4)):
    SPOTS.append({"x": x, "y": y, "z": 0.0, "angle": a, "kind": "stand"})
# The clerk behind the desk.
SPOTS.append({"x": DX0 + 8.0, "y": DY - 2.6, "z": 0.0, "angle": math.pi / 2, "kind": "desk"})
SPOTS.append({"x": DX0 + 15.0, "y": DY - 2.6, "z": 0.0, "angle": math.pi / 2, "kind": "desk"})

# ---- the light --------------------------------------------------------------
room = finish("hotel")
materials(room)
WARM = (1.0, 0.84, 0.66)
SOFT = (1.0, 0.92, 0.8)
for i, (x0, x1, y0, y1) in enumerate(TRAYS):
    # The light along each tray's edges, up into it, and what comes down.
    for y in (y0 - 0.55, y1 + 0.55):
        area(f"cove{i}{y}", ((x0 + x1) / 2, y, DROP + 0.6), (x1 - x0, 0.3), 26.0, SOFT, (math.pi, 0, 0))
    for x in (x0 - 0.55, x1 + 0.55):
        area(f"cove{i}{x}", (x, 0, DROP + 0.6), (0.3, y1 - y0), 18.0, SOFT, (math.pi, 0, 0))
    area(f"tray{i}", ((x0 + x1) / 2, 0, H - 0.05), (x1 - x0, y1 - y0), 150.0, SOFT, (0, 0, 0))
for i, (x, y) in enumerate(CHANDELIERS):
    point(f"chand{i}", (x, y, 11.6), 40.0, WARM, radius=1.0)
for i, (x, y, z) in enumerate(DOWN):
    low = z < DROP - 1
    spot(f"down{i}", (x, y, z - 0.08), 26.0 if low else 34.0, 100 if low else 76, WARM, blend=0.9, radius=0.2)
for i, (x, y, n) in enumerate(SCONCES):
    point(f"sconce{i}", (x + n[0] * 0.5, y + n[1] * 0.5, 8.3), 4.5, WARM, radius=0.15)
for i, c in enumerate(LAMPS):
    point(f"lamp{i}", (c[0], c[1], c[2] + 1.85), 5.0, WARM, radius=0.15)
area("lifts", (MX, (Y1 + LY) / 2, LH - 0.1), (8.0, 10.0), 26.0, SOFT, (0, 0, 0))
# The night at the doors: a little cold light in.
area("night", (0.8, 0, 6.0), (11.0, 24.0), 3.0, (0.55, 0.65, 0.9), (0, math.radians(90), 0))
world((0.02, 0.018, 0.015), 1.0)

CAMS = {
    "wide": ((4.0, -16.0, 9.0), (36.0, 14.0, 4.0), 60),
    "lifts": ((29.0, 6.0, 5.6), (29.0, 30.0, 4.6), 55),
    "out": ((26.0, 33.0, 5.6), (30.0, 4.0, 4.0), 60),
    "desk": ((24.0, 4.0, 5.6), (40.0, -18.0, 4.0), 55),
    "sofas": ((20.0, 4.0, 6.0), (8.0, 13.0, 2.6), 55),
    "doors": ((32.0, -8.0, 6.0), (0.0, 2.0, 4.5), 60),
}
previews(CAMS, "hotel")

ANCHORS = [X1, Y0, Y1, H, LX0, LX1, LY, LH]
if EXPORT:
    # (Its light finest on what the cameras come up to - the sofas, the
    # table, the carts, the elevators - least on the ceiling.)
    def fine(c):
        if c.z > 13:
            return 0.5
        if c.z < 0.02:
            return 0.8
        near = (c.x < 17 and 5 < c.y < 19) or (23 < c.x < 34 and 14 < c.y < 19) or (c.x > 40 and 7 < c.y < 17.5) or c.y > Y1 + 0.2
        return 1.6 if near and c.z < 5 else 1

    export_room(room, EXPORT, SPOTS, SPOT_KINDS, ANCHORS, fine=fine)
