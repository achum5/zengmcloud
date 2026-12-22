# THE REST OF THE WORLD'S CITIES, as cities_na.py has North America's.
import math
import numpy as np
from cities import *
from cities import fly
from cities_nba import GREY, WHITE, CONCRETE, STEEL, SAND, SUNNY, at_m
from cities_na import lookout, wheel, box_at, off, under
from solids import *

TILE = [(160, 112, 90), (148, 100, 82), (172, 126, 102), (138, 96, 80), (166, 130, 108), (154, 116, 96)]
SLATE = [(112, 118, 126), (128, 132, 138), (98, 102, 110), (142, 142, 142), (120, 112, 106)]
# Old Europe under tiles, and under slate and zinc.
SOUTH = {
    "low": [(224, 208, 180), (214, 186, 150), (230, 220, 202), (206, 172, 138), (218, 196, 164), (222, 212, 192)],
    "mid": [(214, 198, 172), (204, 178, 146), (222, 210, 190), (196, 180, 158)],
    "tall": [(206, 196, 178), (190, 180, 164), (216, 210, 198)],
    "glass": [(104, 126, 142), (92, 114, 130), (124, 142, 150)],
    "glassy": 0.5, "roofs": TILE, "pitched": 0.8,
}
NORTH = {
    "low": [(204, 176, 142), (186, 132, 102), (218, 204, 178), (172, 112, 86), (210, 190, 158), (196, 188, 174)],
    "mid": [(196, 184, 164), (178, 150, 126), (208, 200, 186), (168, 160, 150)],
    "tall": [(196, 190, 180), (176, 170, 162), (208, 206, 200)],
    "glass": [(98, 120, 138), (86, 108, 126), (120, 140, 150)],
    "glassy": 0.6, "roofs": [*TILE[:4], *SLATE], "pitched": 0.75,
}
ZINC = {**NORTH, "low": [(222, 208, 182), (214, 198, 170), (228, 218, 198), (206, 190, 164), (218, 204, 180)], "mid": [(216, 202, 176), (206, 194, 172), (224, 214, 196)], "roofs": [*SLATE, (150, 156, 164), (136, 142, 152)]}
BLOCKS = {**BRICK, "low": [(204, 196, 182), (188, 176, 160), (214, 210, 200), (176, 160, 144), (196, 170, 146)], "mid": [(206, 200, 190), (190, 180, 166), (216, 212, 204), (200, 184, 164), (178, 170, 162)], "glassy": 0.6}
DUST = {**SAND, "low": [(202, 182, 150), (188, 164, 132), (212, 196, 168), (176, 152, 122), (196, 172, 142)], "roofs": [(188, 170, 144), (170, 152, 128), (200, 186, 162), (154, 140, 120)]}
GOLD = (214, 172, 78)


# A TOWER OF STEEL LATTICE on four legs: `prof` its (height, half its width,
# how wide a leg - or None from where the legs are one).
def lattice(k, at, turn, prof, color, z=None, w=1.6, step=None):
    g = k.ground(*at) if z is None else z
    c, s = math.cos(turn), math.sin(turn)
    f = lambda x, y, h: (at[0] + x * c - y * s, at[1] + x * s + y * c, g + h)
    col = color if callable(color) else lambda h: color
    for (h0, a0, l0), (h1, a1, l1) in zip(prof, prof[1:]):
        t = w * (0.5 + 0.5 * min(1, a0 / prof[0][1] * 2))
        m = (h0 + h1) / 2
        for sx, sy in ((1, 1), (-1, 1), (-1, -1), (1, -1)):
            if l0 is None:
                k.s.beam(f(sx * a0, sy * a0, h0), f(sx * a1, sy * a1, h1), t, t, col(m), FLOOD)
                p, q = (sx, sy), (-sy, sx)
                k.s.beam(f(p[0] * a0, p[1] * a0, h0), f(q[0] * a1, q[1] * a1, h1), t * 0.6, t * 0.6, col(m), FLOOD)
                k.s.beam(f(q[0] * a0, q[1] * a0, h0), f(p[0] * a1, p[1] * a1, h1), t * 0.6, t * 0.6, col(m), FLOOD)
                k.s.beam(f(p[0] * a1, p[1] * a1, h1), f(q[0] * a1, q[1] * a1, h1), t * 0.6, t * 0.6, col(m), FLOOD)
                continue
            l1_ = l1 or a1 * 0.98
            C0 = [(sx * (a0 - i * l0), sy * (a0 - j * l0)) for i, j in ((0, 0), (1, 0), (1, 1), (0, 1))]
            C1 = [(sx * (a1 - i * l1_), sy * (a1 - j * l1_)) for i, j in ((0, 0), (1, 0), (1, 1), (0, 1))]
            for i in range(4):
                j = (i + 1) % 4
                k.s.beam(f(*C0[i], h0), f(*C1[i], h1), t, t, col(m), FLOOD)
                k.s.beam(f(*C0[i], h0), f(*C1[j], h1), t * 0.6, t * 0.6, col(m), FLOOD)
                k.s.beam(f(*C0[j], h0), f(*C1[i], h1), t * 0.6, t * 0.6, col(m), FLOOD)
                k.s.beam(f(*C1[i], h1), f(*C1[j], h1), t * 0.7, t * 0.7, col(m), FLOOD)


# The same, round: struts crossing about a shaft, by (height, radius).
def mesh(k, at, prof, n, step, color, w=1.2, shaft=None, z=None):
    g = k.ground(*at) if z is None else z
    hs, rs = zip(*prof)
    m = max(1, round((hs[-1] - hs[0]) / step))
    p = lambda i, j: (at[0] + R(j) * math.cos(math.pi * i / n), at[1] + R(j) * math.sin(math.pi * i / n), g + H(j))
    H = lambda j: hs[0] + (hs[-1] - hs[0]) * j / m
    R = lambda j: float(np.interp(H(j), hs, rs))
    for j in range(m):
        for i in range(n):
            a = 2 * i + j % 2
            k.s.beam(p(a, j), p(a + 1, j + 1), w, w, color, FLOOD)
            k.s.beam(p(a, j), p(a - 1, j + 1), w, w, color, FLOOD)
            if j % 2 == 0:
                k.s.beam(p(a, j), p(a + 2, j), w * 0.7, w * 0.7, color, FLOOD)
    if shaft:
        k.s.lathe([(shaft[0], g + hs[0]), (shaft[1], g + hs[-1])], shaft[2], FLOOD, at, 12)


# A MINARET: its shaft, its balconies, its lead cone.
def minaret(k, at, z, top, r, color, cap=(112, 118, 126), n=2):
    prof = [(r, z), (r * 0.9, z + (top - z) * 0.3)]
    for i in range(n):
        h = z + (top - z) * (0.42 + 0.34 * i / max(1, n - 1) if n > 1 else 0.6)
        q = r * (0.86 - 0.12 * i)
        prof += [(q, h), (q * 1.5, h + r), (q * 1.5, h + r * 1.6), (q * 0.85, h + r * 1.7)]
    k.s.lathe(prof + [(r * 0.62, z + (top - z) * 0.84)], color, FLOOD, at, 10)
    k.s.lathe([(r * 0.75, z + (top - z) * 0.84), (0.1, top)], cap, FLOOD, at, 10)


def ams(k):
    # The A'DAM Tower's hat, and the Eye by it: white, bent over the IJ.
    c = np.array(k.xy(52.38440, 4.90060))
    W = (226, 230, 232)
    d = math.radians(8)
    r = lambda L, w, x, z: [(*off(c, d, a + x, b), z) for a, b in ((-L / 2, -w * 0.3), (-L * 0.1, -w / 2), (L / 2, -w * 0.12), (L / 2, w * 0.12), (L * 0.1, w / 2), (-L / 2, w * 0.3))]
    k.s.loft([r(46, 30, 0, 1), r(58, 34, 4, 9)], GLASS, (90, 108, 120))
    k.s.loft([r(70, 38, 6, 9), r(96, 40, 10, 17), r(62, 26, 0, 27)], FLOOD, W)


def beg(k):
    P = k.xy
    # Saint Sava: white marble, its great dome among four, gold crosses.
    c = np.array(P(44.79804, 20.46918))
    g, t = k.ground(*c), math.radians(9)
    M, C = (232, 230, 222), (134, 152, 150)
    for w, d in ((77, 36), (36, 77)):
        box_at(k, c, t, w, d, g - 1, g + 25, M, PIERS)
    box_at(k, c, t, 52, 52, g, g + 36, M, PIERS)
    for x, y in ((1, 0), (0, 1), (-1, 0), (0, -1)):
        q = off(c, t, x * 24, y * 24)
        dome(k, q, g + 25, 14, 4, 12, M, C, 3, 16)
        q = off(c, t, (x - y) * 25, (x + y) * 25)
        box_at(k, q, t, 10, 10, g + 24, g + 40, M, PIERS)
        dome(k, q, g + 40, 4.6, 5, 5, M, C, 7, 12)
    dome(k, c, g + 36, 18.5, 11, 18, M, C, 6, 28)
    for q in ((0.6, 12), (4, 0.6)):
        box_at(k, c, t, q[0], q[0], g + 70, g + 82, GOLD)
    # The Ada Bridge: one white needle, 200 m, its cables down both ways.
    a, b = P(44.79240, 20.42670), P(44.80190, 20.42472)
    d, L, t = along(a, b)
    m = 666
    deck(k, [(*a, k.ground(*a) + 9), (*at_m(a, b, 180), 20), (*at_m(a, b, 940), 20), (*b, max(9, k.ground(*b) + 6))], 44, 4.5, WHITE, piers=80, skip=[(*at_m(a, b, m - 190), 175)])
    c = at_m(a, b, m)
    for sg in (-1, 1):
        s = off(c, t, 0, sg * 9)
        k.s.loft([ring_at(rect(10, 7), -3, s, t), ring_at(rect(9, 6), 40, off(c, t, 0, sg * 7), t), ring_at(rect(8, 5), 98, off(c, t, 0, sg * 2.4), t)], FLOOD, WHITE)
    k.s.lathe([(7, 92), (5, 140), (1.4, 200)], (214, 218, 222), FLOOD, c, 12)
    stays(k, c, 178, d, 240, 20, 14, (222, 224, 226), n=15, low=0.5, back=366, thick=0.8)
    k.lights.append((*c, 202, 1))


def ber(k):
    # The television tower: its shaft, its silver ball, its red and white mast.
    c = k.xy(52.52082, 13.40942)
    lookout(k, c, [(16, 0), (9.5, 12), (6.8, 60), (4.9, 200)], (204, 202, 196), [
        ([(1.6, 250), (1.4, 290), (1.0, 330), (0.3, 368)], (222, 220, 216), FLOOD)], 20)
    g = k.ground(*c)
    ring = [[(c[0] + 16 * math.cos(a) * math.cos(2 * math.pi * i / 24), c[1] + 16 * math.cos(a) * math.sin(2 * math.pi * i / 24), g + 213 + 16 * math.sin(a)) for i in range(24)] for a in np.linspace(-1.35, 1.45, 11)]
    k.s.round(ring, GLASS, (176, 184, 190))
    k.s.lathe([(16.3, g + 209), (16.3, g + 215)], (70, 82, 92), LIT, c, 24)
    k.s.lathe([(4.6, g + 228), (4.2, g + 246)], (190, 190, 186), PLAIN, c, 12)
    for z in (252, 276, 300, 324):
        k.s.lathe([(2.1, g + z), (1.9, g + z + 12)], (196, 52, 44), FLOOD, c, 10)
    k.lights += [(*c, g + 369, 1), (*c, g + 290, 1)]


def bue(k):
    P = k.xy
    # The Women's Bridge: one leaning needle over the dock.
    a, b = P(-34.60794, -58.36425), P(-34.60809, -58.36600)
    d, L, t = along(a, b)
    deck(k, [(*a, 6), (*b, 6)], 6.5, 1.4, WHITE, cars=False)
    c = np.array(at_m(a, b, 62))
    tip = np.array((*(c - d * 34), 39.0))
    for w, o in ((3.0, 0), (1.8, 2)):
        k.s.beam((*(c + d * o), 6), tip, w, w * 1.3, WHITE, FLOOD)
    for i in range(1, 12):
        u = i / 12
        k.s.beam((c + (tip[:2] - c) * u).tolist() + [6 + 33 * u], (*(c + d * (10 + 58 * u)), 6.4), 0.3, 0.3, WHITE)


def cai(k):
    P = k.xy
    # The three pyramids, course on course; Khafre's casing left at its top.
    S = (204, 176, 130)
    for la, lo, w, h, n in ((29.97917, 31.13422, 228, 139, 46), (29.97599, 31.13074, 211, 136, 42), (29.97251, 31.12826, 99, 63, 24)):
        c = P(la, lo)
        g = min(k.ground(*off(c, 0, x * w / 2, y * w / 2)) for x in (-1, 0, 1) for y in (-1, 0, 1))
        h += (k.ground(*c) - g) * 0.4
        f = lambda u: (w * (1 - u) + 1.5)
        top = 0.78 if w == 211 else 1.0
        for i in range(n):
            u, v = i / n, (i + 1) / n
            if u >= top:
                break
            j = 1 + 0.05 * math.sin(i * 7.3)
            box_at(k, c, 0, f(u), f(u), g + h * u - (4 if i == 0 else 0), g + h * v, tuple(int(q * j) for q in S))
        if top < 1:
            u = (n * top // 1 + 1) / n
            k.s.loft([ring_at(rect(q, q), g + z, c, 0) for q, z in ((f(u) + 5, h * u - 3), (0.5, h))], FLOOD, (220, 202, 166))
    # The Sphinx, looking east.
    c = P(29.97528, 31.13759)
    g = k.ground(*c)
    for x, w, d, h in ((-6, 46, 13, 11), (22, 30, 3, 4)):
        for sg in ((0,) if d > 5 else (-1, 1)):
            box_at(k, off(c, 0, x, sg * 5), 0, w, d, g - 2, g + h, S)
    k.s.loft([ring_at(round_rect(9, w, 2.4), g + z, off(c, 0, 12, 0), 0) for z, w in ((9, 7), (13, 10), (19, 9), (20.5, 6))], FLOOD, S)
    # The Cairo Tower: a lotus stalk of lattice, 187 m.
    c = P(30.04590, 31.22430)
    g = k.ground(*c)
    prof = [(0, 8.5), (60, 6.6), (110, 6.0), (138, 6.6), (152, 9)]
    mesh(k, c, prof, 10, 7, (216, 196, 166), 1.0, (5, 5, (176, 156, 130)))
    k.s.lathe([(9, g + 152), (10.5, g + 157), (10.5, g + 162), (7, g + 163), (7, g + 168), (1.4, g + 169), (0.4, g + 187)], (206, 188, 160), FLOOD, c, 16)
    k.lights.append((*c, g + 188, 1))


def cph(k):
    P = k.xy
    # The Circle Bridge's masts, by the canal.
    a, b = P(55.67230, 12.58330), P(55.67250, 12.58420)
    for i, u in enumerate((0.1, 0.35, 0.6, 0.85)):
        c = at_m(a, b, along(a, b)[1] * u)
        k.s.lathe([(6, 3), (6, 4)], (170, 80, 60), PLAIN, c, 14)
        k.s.lathe([(0.3, 4), (0.15, 24)], WHITE, PLAIN, c, 6)


def ist(k):
    P = k.xy
    # The Bosphorus bridge: 1,074 m between two grey towers (165 m).
    p, q = P(41.03926, 29.0410), P(41.05293, 29.02668)
    a, b = at_m(p, q, 365), at_m(p, q, 1439)
    d, L, t = along(a, b)
    S = (176, 184, 190)

    def tower(s, at, turn):
        w = lambda y, z: (at[0] - y * math.sin(turn), at[1] + y * math.cos(turn), z)
        for sg in (-1, 1):
            s.beam(w(sg * 17, 0), w(sg * 15, 165), 7, 5.4, S, FLOOD)
        for z in (56, 108, 161):
            s.beam(w(-16, z), w(16, z), 5, 5, S, FLOOD)
    a, b = np.array(a), np.array(b)
    k.cross(suspension(k.s, a - d * 60, a, b, b + d * 60, 64, 60, 60, 163, 92, 33, 3, S, tower, cable=1.2, step=16, hanger=0.35, truss=False))
    for c, far, sg in ((a - d * 60, 300, -1), (b + d * 60, 430, 1)):
        e = c + d * sg * far
        deck(k, [(*c, 60), (*e, max(56, k.ground(*e) + 2))], 33, 3, S, piers=56)
        o = np.array((-d[1], d[0]))
        for s in (-16.5, 16.5):
            k.s.beam((*((a if sg < 0 else b) + o * s), 163), (*(c + d * sg * 190 + o * s), 61), 1.2, 1.2, S)
    k.lights += [(*a, 168, 1), (*b, 168, 1)]
    # The minarets of Hagia Sophia, the Blue Mosque and the Suleymaniye.
    St = (206, 200, 186)
    for m, z, h, r, n in (
            ([(41.00820, 28.98062), (41.00895, 28.98030), (41.00812, 28.97948), (41.00880, 28.97930)], 0, 60, 2.6, 1),
            ([(41.00575, 28.97645), (41.00590, 28.97722), (41.00505, 28.97655), (41.00520, 28.97735)], 0, 64, 1.9, 3),
            ([(41.01675, 28.96350), (41.01650, 28.96432)], 0, 74, 2.2, 3)):
        for la, lo in m:
            c = P(la, lo)
            minaret(k, c, k.ground(*c) - 2, k.ground(*c) + h, r, St, n=n)


def lag(k):
    P = k.xy
    # The Lekki-Ikoyi bridge: one pylon (90 m), its cables fanned.
    a, b = P(6.45021, 3.4555), P(6.44971, 3.4495)
    d, L, t = along(a, b)
    c = np.array(at_m(a, b, 330))
    deck(k, [(*a, 11), (*(c - d * 160), 12), (*(c + d * 160), 12), (*b, 6)], 24, 2.2, WHITE, piers=45, skip=[(*(c - d * 75), 60)])
    for sg in (-1, 1):
        k.s.beam((*off(c, t, 0, sg * 16), -3), (*off(c, t, 0, sg * 1.2), 90), 4.5, 4.5, WHITE, FLOOD)
    stays(k, c, 88, d, 148, 12, 22, (232, 232, 230), n=10, low=0.62, thick=0.6)
    k.lights.append((*c, 92, 1))


def lis(k):
    P = k.xy
    # The 25th of April: red, 1,013 m between its towers (190 m).
    n, s = np.array(P(38.6940, -9.1781)), np.array(P(38.6850, -9.1761))
    d = along(s, n)[0]
    R = (190, 66, 52)

    def tower(sol, at, turn):
        w = lambda y, z: (at[0] - y * math.sin(turn), at[1] + y * math.cos(turn), z)
        for sg in (-1, 1):
            sol.beam(w(sg * 14, 0), w(sg * 11.5, 190), 6.5, 6, R, FLOOD)
        for z0, z1 in ((12, 62), (84, 119), (119, 154), (154, 187)):
            sol.beam(w(-13, z0), w(13, z1), 2, 2.4, R, FLOOD)
            sol.beam(w(13, z0), w(-13, z1), 2, 2.4, R, FLOOD)
            sol.beam(w(-12, z1), w(12, z1), 3.4, 3.4, R, FLOOD)
        sol.loft([ring_at(round_rect(30, 46, 10), z, at, turn) for z in (-3, 9)], PLAIN, CONCRETE)
    k.cross(suspension(k.s, s - d * 483, s, n, n + d * 483, 74, 70, 70, 190, 106, 22, 10.6, R, tower, cable=1.1, step=16, hanger=0.35))
    e = np.array(P(38.70440, -9.17980))
    z = n + d * 483
    deck(k, [(*z, 70), (*(z + (e - z) * 0.9), 60), (*e, k.ground(*e) + 8)], 21, 4, CONCRETE, piers=72)
    e = np.array(P(38.67935, -9.1757))
    deck(k, [(*(s - d * 483), 70), (*e, max(68, k.ground(*e) + 2))], 21, 4, CONCRETE, piers=50)
    k.lights += [(*s, 193, 1), (*n, 193, 1)]
    # Christ the King over it: his arms wide, 28 m, on a gate of 75.
    c = P(38.67860, -9.17134)
    g = k.ground(*c)
    W = (222, 216, 204)
    for x in (-1, 1):
        for y in (-1, 1):
            k.s.beam((*off(c, 0, x * 9, y * 7), g - 2), (*off(c, 0, x * 6, y * 5), g + 72), 5, 5, W, FLOOD)
    for z0, z1, w in ((52, 58, 19), (68, 75, 22)):
        box_at(k, c, 0, w, w * 0.8, g + z0, g + z1, W)
    christ(k, c, g + 75, math.radians(90), W, 28)


# CHRIST, his arms wide: `h` metres, facing the way `turn` points.
def christ(k, c, z, turn, color, h):
    q = h / 30
    R = lambda x, y, zz: (*off(c, turn, x * q, y * q), z + zz * q)
    n = 24
    rings = []
    for hh, a, b in ((0, 3.6, 4.0), (3, 3.2, 3.6), (9, 2.9, 3.3), (15, 2.7, 3.4), (19, 2.6, 3.9), (22, 2.5, 4.4), (24, 1.7, 3.0), (25.2, 1.0, 1.1)):
        r = []
        for i in range(n):
            t = 2 * math.pi * i / n
            f = 1 + 0.07 * math.sin(t * 8 + hh * 0.1) * (1 - hh / 30)
            r.append(R(a * f * math.cos(t), b * f * math.sin(t), hh))
        rings.append(r)
    k.s.round(rings, FLOOD, color)
    k.s.round([[R(0.5 + a * math.cos(2 * math.pi * i / 12), a * 0.85 * math.sin(2 * math.pi * i / 12), hh) for i in range(12)] for hh, a in ((25, 0.8), (26.2, 1.2), (27.6, 1.5), (29.0, 1.25), (29.8, 0.4))], FLOOD, color)
    # (Each arm, its sleeve hanging open toward the wrist, its hand.)
    for sg in (-1, 1):
        ring = lambda y, a, top, low: [R(x, sg * y, zz) for x, zz in ((-a, top - 0.6), (0, top), (a, top - 0.6), (a, low), (0, low - 0.3), (-a, low))][::-1 if sg < 0 else 1]
        k.s.loft([ring(3.0, 1.7, 23.6, 18.0), ring(7, 1.35, 23.4, 19.9), ring(11.4, 1.15, 23.2, 20.0)], FLOOD, color)
        k.s.loft([ring(11.4, 0.7, 22.6, 21.3), ring(14.2, 0.5, 22.3, 21.6)], FLOOD, color)


def lon(k):
    P = k.xy
    # Tower Bridge: two Gothic towers (65 m), its walks high between, its
    # chains down to the banks.
    a, b = np.array(P(51.50517, -0.07560)), np.array(P(51.50586, -0.07513))
    d, L, t = along(a, b)
    S, B, Wh = (196, 184, 158), (88, 118, 140), (214, 218, 218)
    o = np.array((-d[1], d[0]))
    p0, p1 = a - d * 82, b + d * 82
    e0, e1 = P(51.50384, -0.07649), P(51.50697, -0.07439)
    deck(k, [(*e0, k.ground(*e0) + 5), (*p0, 9), (*a, 10), (*((a + b) / 2), 11), (*b, 10), (*p1, 9), (*e1, k.ground(*e1) + 5)], 18, 2, B)
    for c in (a, b):
        k.s.loft([ring_at(round_rect(28, 54, 11), z, c, t) for z in (-3, 8)], PLAIN, (170, 162, 146))
        for sg in (-1, 1):
            box_at(k, c + o * sg * 8, t, 16, 5.5, 7, 19, S, FLOOD)
        box_at(k, c, t, 16.5, 21.5, 19, 47, S, PIERS)
        box_at(k, c, t, 17.6, 22.6, 45.5, 47.4, S)
        for x in (-1, 1):
            for y in (-1, 1):
                q = off(c, t, x * 8, y * 10.6)
                k.s.lathe([(2.3, 7), (2.3, 51)], S, FLOOD, q, 8)
                k.s.lathe([(2.7, 51), (0.1, 60)], (120, 126, 132), FLOOD, q, 8)
        k.s.loft([ring_at(rect(w, h), z, c, t) for z, w, h in ((47, 14, 18.6), (60, 3.4, 7), (61, 3.4, 7), (65.5, 0.3, 0.3))], FLOOD, (120, 126, 132))
    for sg in (-1, 1):
        A, Z = a + o * sg * 6.5, b + o * sg * 6.5
        k.s.beam((*A, 43.5), (*Z, 43.5), 3.6, 1.2, B, FLOOD)
        k.s.beam((*A, 40), (*Z, 40), 3.6, 0.9, B, FLOOD)
        for i in range(12):
            u, v = A + (Z - A) * i / 12, A + (Z - A) * (i + 1) / 12
            for w in (-1.7, 1.7):
                k.s.beam((*(u + o * w), 40 if i % 2 else 43.5), (*(v + o * w), 43.5 if i % 2 else 40), 0.45, 0.45, Wh, FLOOD)
        # (The chains: trusses, slung from the tower down and up to the bank.)
        for c, far in ((a - d * 8, p0), (b + d * 8, p1)):
            c, far = c + o * sg * 9.4, far + o * sg * 9.4
            pts = [(u, 41 - 29 * math.sin(min(1, u / 0.68) * math.pi / 2) + (max(0, u - 0.68) / 0.32) ** 1.3 * 11) for u in np.linspace(0, 1, 15)]
            th = lambda u: 0.6 + 5.2 * (math.sin(math.pi * min(1, u / 0.68)) if u < 0.68 else 0.45 * math.sin(math.pi * (u - 0.68) / 0.32))
            for (u, z), (v, y) in zip(pts, pts[1:]):
                q, r = c + (far - c) * u, c + (far - c) * v
                k.s.beam((*q, z + th(u)), (*r, y + th(v)), 0.9, 1.1, B, FLOOD)
                k.s.beam((*q, z), (*r, y), 0.9, 1.1, B, FLOOD)
                k.s.beam((*q, z), (*r, y + th(v)), 0.45, 0.45, Wh, FLOOD)
                k.s.beam((*q, z), (*q, 9), 0.4, 0.4, Wh)
    for c in (p0, p1):
        for sg in (-1, 1):
            box_at(k, c + o * sg * 9.4, t, 8, 5.5, -3, 22, S, FLOOD)
            k.s.loft([ring_at(rect(w, w * 0.7), z, c + o * sg * 9.4, t) for z, w in ((22, 7), (28, 0.6))], FLOOD, (120, 126, 132))
        box_at(k, c, t, 6, 16, 14, 20, S)


def mcm(k):
    P = k.xy
    # The station's antennas on its hill, and the cross over it.
    c = P(-77.8530, 166.6870)
    g = k.ground(*c)
    box_at(k, c, 0.4, 0.5, 0.5, g, g + 5, (120, 92, 66))
    box_at(k, c, 0.4, 0.5, 2.6, g + 3.2, g + 3.8, (120, 92, 66))
    for la, lo, h in ((-77.8450, 166.6640, 30), (-77.8437, 166.6720, 24), (-77.8465, 166.6760, 20)):
        q = P(la, lo)
        k.s.lathe([(0.7, k.ground(*q)), (0.3, k.ground(*q) + h)], (190, 74, 60), PLAIN, q, 4)
    q = P(-77.8455, 166.6700)
    dome(k, q, k.ground(*q), 7, 3, 7, (226, 228, 230), (232, 234, 236), n=16)


def mel(k):
    P = k.xy
    # The Arts Centre's spire: white steel, 162 m.
    c = P(-37.82150, 144.96843)
    g = k.ground(*c)
    W = (232, 234, 238)
    mesh(k, c, [(12, 24), (22, 15), (40, 8.4), (70, 5.2), (110, 2.6), (140, 1.2)], 7, 7.5, W, 0.8)
    k.s.lathe([(0.9, g + 60), (0.6, g + 140), (0.15, g + 162)], W, FLOOD, c, 6)
    k.lights.append((*c, g + 163, 1))


def mex(k):
    P = k.xy
    # The Angel of Independence, on its column.
    c = P(19.42700, -99.16767)
    g = k.ground(*c)
    S = (218, 206, 182)
    k.s.lathe([(17, g - 1), (17, g + 2), (12, g + 4), (8, g + 5), (8, g + 9), (3.0, g + 10), (2.2, g + 12), (1.9, g + 33), (2.8, g + 35), (2.8, g + 37), (1.2, g + 38)], S, FLOOD, c, 16)
    k.s.lathe([(1.1, g + 38), (0.7, g + 41.5), (0.6, g + 43), (0.1, g + 45)], GOLD, FLOOD, c, 8)
    for sg in (-1, 1):
        k.s.beam((*c, g + 41), (*off(c, 0.6, -1.4, sg * 2.6), g + 43.6), 0.4, 1.6, GOLD, FLOOD)


def par(k):
    # The Eiffel Tower: 330 m of iron.
    c = k.xy(48.85826, 2.29450)
    g, t = k.ground(*c), math.radians(46)
    I = (134, 110, 88)
    half = lambda z: float(np.interp(z, (0, 14, 28, 42, 57, 72, 86, 100, 115, 135, 155, 175, 195, 215, 235, 256, 276), (62.4, 54.8, 48, 41.6, 35.4, 30.6, 26.4, 22.8, 19.6, 16.4, 14, 12.2, 10.6, 9.2, 7.9, 6.7, 5.4)))
    leg = lambda z: float(np.interp(z, (0, 57, 115, 195), (25, 16.5, 11, 9.4)))
    zs = [0, 14, 28, 42, 57, 72, 86, 100, 115, 128, 141, 154, 167, 181]
    lattice(k, c, t, [(z, half(z), leg(z)) for z in zs], I, w=2.2)
    lattice(k, c, t, [(z, half(z), None) for z in (181, 193, 205, 217, 229, 241, 253, 265, 276)], I, w=3.4)
    # (The legs' irons are close: a core of the same iron in each.)
    for sx, sy in ((1, 1), (-1, 1), (-1, -1), (1, -1)):
        r = lambda z: ring_at(rect(leg(z) * 0.62, leg(z) * 0.62), g + z, off(c, t, sx * (half(z) - leg(z) / 2), sy * (half(z) - leg(z) / 2)), t)
        k.s.loft([r(z) for z in zs], FLOOD, (112, 86, 62))
        box_at(k, off(c, t, sx * 50, sy * 50), t, 27, 27, g - 2, g + 4, (190, 178, 158))
    k.s.loft([ring_at(rect(q, q), g + z, c, t) for z, q in ((181, 11), (276, 6))], FLOOD, (116, 90, 64))
    for z0, z1, w in ((56, 62, 74), (62, 65, 66), (114, 118, 44), (118, 122, 38), (274, 279, 18), (279, 285, 13)):
        box_at(k, c, t, w, w, g + z0, g + z1, I)
    k.s.lathe([(5, g + 285), (4.4, g + 294), (1.6, g + 299), (1.2, g + 312), (0.4, g + 330)], I, FLOOD, c, 10)
    # (An arch between each two legs, under the first floor.)
    for i in range(4):
        a = t + i * math.pi / 2
        for y, w in ((44, 2.2), (40, 1.4)):
            f = [(-37 * math.cos(u), 12 + 38 * math.sin(u)) for u in np.linspace(0, math.pi, 15)]
            for (x0, z0), (x1, z1) in zip(f, f[1:]):
                k.s.beam((*off(c, a, x0, half(z0) - 3), g + z0), (*off(c, a, x1, half(z1) - 3), g + z1), 1.6, 3, I, FLOOD)
    k.lights.append((*c, g + 331, 1))


# A ROW OF ARCHES round part of an oval (a by b), dark within.
def arcade(k, c, turn, a, b, t0, t1, n, levels, color, dark=(74, 60, 48)):
    p = lambda t, q, z: (*off(c, turn, (a + q) * math.cos(t), (b + q) * math.sin(t)), z)
    for i in range(n):
        u = [t0 + (t1 - t0) * (i + e) / n for e in (0, 0.2, 0.8, 1)]
        for z0, z1 in levels:
            m = z0 + (z1 - z0) * 0.74
            for x, y in ((0, 1), (2, 3)):
                k.s.quad(p(u[x], 0, z0), p(u[y], 0, z0), p(u[y], 0, z1), p(u[x], 0, z1), FLOOD, color)
            v = [u[1] + (u[2] - u[1]) * e for e in (0, 0.16, 0.5, 0.84, 1)]
            h = [z0 + (m - z0) * e for e in (0.72, 0.9, 1, 0.9, 0.72)]
            for (x, zx), (y, zy) in zip(zip(v, h), list(zip(v, h))[1:]):
                k.s.quad(p(x, 0, zx), p(y, 0, zy), p(y, 0, z1), p(x, 0, z1), FLOOD, color)
            k.s.quad(p(u[1], -2.5, z0), p(u[2], -2.5, z0), p(u[2], -2.5, m), p(u[1], -2.5, m), PLAIN, dark)
            k.s.quad(p(u[0], 0.8, z1 - 0.9), p(u[3], 0.8, z1 - 0.9), p(u[3], 0.8, z1 + 0.3), p(u[0], 0.8, z1 + 0.3), FLOOD, color)
        z = levels[-1][1]
        k.s.quad(p(u[0], 0.8, z), p(u[3], 0.8, z), p(u[3], -5, z), p(u[0], -5, z), PLAIN, color)
        k.s.quad(p(u[3], -5, levels[0][0]), p(u[0], -5, levels[0][0]), p(u[0], -5, z), p(u[3], -5, z), PUNCHED, color)


def rom(k):
    # The Colosseum: its outer wall (48 m) left standing on the north side,
    # the inner one round it all, its stands down to the arena.
    c = np.array(k.xy(41.89023, 12.49230))
    g, t = k.ground(*c) - 1, math.radians(160)
    T = (204, 180, 146)
    arcade(k, c, t, 94, 78, math.radians(168), math.radians(358), 46, [(g, g + 12.5), (g + 12.5, g + 24.5), (g + 24.5, g + 36)], T)
    p = lambda a, q, b, z: (*off(c, t, q * math.cos(a), b * math.sin(a)), z)
    n = 46
    for i in range(n):
        u, v = (math.radians(168 + 190 * (i + e) / n) for e in (0, 1))
        k.s.quad(p(u, 94, 78, g + 36), p(v, 94, 78, g + 36), p(v, 94, 78, g + 48.5), p(u, 94, 78, g + 48.5), PUNCHED if i % 2 else FLOOD, T)
        k.s.quad(p(v, 90, 74, g + 30), p(u, 90, 74, g + 30), p(u, 90, 74, g + 48.5), p(v, 90, 74, g + 48.5), FLOOD, T)
        k.s.quad(p(u, 94, 78, g + 48.5), p(v, 94, 78, g + 48.5), p(v, 90, 74, g + 48.5), p(u, 90, 74, g + 48.5), PLAIN, T)
    for a in (math.radians(168), math.radians(358)):
        k.s.quad(p(a, 94, 78, g), p(a, 83, 67, g), p(a, 90, 74, g + 48.5), p(a, 94, 78, g + 48.5), FLOOD, T)
    arcade(k, c, t, 83, 67, 0, 2 * math.pi, 72, [(g, g + 12.5), (g + 12.5, g + 25)], T)
    n = 72
    rows = [(78, 62, 25), (66, 50, 17), (64, 48, 13), (53, 38, 7), (51, 36, 2), (43, 28, 0)]
    for i in range(n):
        u, v = 2 * math.pi * i / n, 2 * math.pi * (i + 1) / n
        for j, ((a0, b0, z0), (a1, b1, z1)) in enumerate(zip(rows, rows[1:])):
            q = [p(u, a0, b0, g + z0), p(v, a0, b0, g + z0), p(v, a1, b1, g + z1), p(u, a1, b1, g + z1)]
            c_ = (150, 128, 104) if i % 3 == 0 or j % 2 else (186, 164, 134)
            k.s.quad(*q, PLAIN, c_)
        k.s.tri(p(u, 43, 28, g + 0.2), p(v, 43, 28, g + 0.2), (*c, g + 0.2), PLAIN, (176, 156, 124) if math.cos(u) > -0.4 else (112, 96, 80))


def ath(k):
    # The Parthenon: 8 columns by 17 on its three steps, its pediments and
    # its long sides broken, no roof on it.
    c = np.array(k.xy(37.97150, 23.72662))
    g, t = k.ground(*c), math.radians(13)
    M = (204, 188, 158)
    for w, d, z in ((74, 35, 0.6), (72.5, 33.5, 1.2), (71, 32, 1.8)):
        box_at(k, c, t, w, d, g - 3, g + z, M)
    at = [(-33.6 + 4.2 * i, y) for i in range(17) for y in (-14.6, 14.6)] + [(x, -14.6 + 4.17 * i) for i in range(1, 7) for x in (-33.6, 33.6)]
    for x, y in at:
        k.s.lathe([(1.05, g + 1.8), (0.82, g + 11.2), (1.2, g + 12)], M, FLOOD, off(c, t, x, y), 8)
    for x, y, w, d in ((0, -14.6, 69.6, 2.2), (-22, 14.6, 25, 2.2), (24, 14.6, 21, 2.2), (-33.6, 0, 2.2, 31), (33.6, 0, 2.2, 31)):
        box_at(k, off(c, t, x, y), t, w, d, g + 12, g + 15.2, M)
    for x in (-33.6, 33.6):
        f = lambda y, z, e: (*off(c, t, x + e, y), g + z)
        for sg, far in ((-1, 0.4 if x > 0 else 1), (1, 1)):
            for e in (-0.8, 0.8):
                k.s.tri(f(sg * 15.5, 15.2, e), f(0 if far == 1 else sg * 7, 15.2, e), f(0 if far == 1 else sg * 7, 15.2 + 4 * (1 if far == 1 else 0.5), e), FLOOD, M)
                k.s.tri(f(0 if far == 1 else sg * 7, 15.2, e), f(sg * 15.5, 15.2, e), f(0 if far == 1 else sg * 7, 15.2 + 4 * (1 if far == 1 else 0.5), e), FLOOD, M)
    for x, y, w, d, h in ((-12, 9.6, 34, 1.4, 9), (-14, -9.6, 30, 1.4, 11), (-29, 0, 1.4, 20, 11), (14, 9.6, 14, 1.4, 5), (26, -6, 1.4, 9, 8)):
        box_at(k, off(c, t, x, y), t, w, d, g + 1.8, g + 1.8 + h, M)
    # The Erechtheion, and the Propylaea's columns.
    for la, lo, w, d, h, nx, ny in ((37.97210, 23.72650, 23, 12, 8, 7, 4), (37.97175, 23.72515, 24, 18, 9, 7, 4)):
        q = k.xy(la, lo)
        z = k.ground(*q)
        box_at(k, q, t, w + 1, d + 1, z - 3, z + 1.2, M)
        box_at(k, q, t, w - 5, d - 5, z, z + h, M)
        for i in range(nx):
            for j in range(ny):
                if i in (0, nx - 1) or j in (0, ny - 1):
                    k.s.lathe([(0.6, z + 1), (0.5, z + h)], M, FLOOD, off(q, t, -w / 2 + w * i / (nx - 1), -d / 2 + d * j / (ny - 1)), 6)
        box_at(k, q, t, w + 1, d + 1, z + h, z + h + 1.8, M)
    # The theater of Herodes Atticus, cut into the slope.
    q = k.xy(37.97084, 23.72456)
    z = k.ground(*q)
    for i in range(20):
        a, b = math.radians(8) + math.pi * i / 20, math.radians(8) + math.pi * (i + 1) / 20
        r = lambda t_, e, h: (*off(q, 0, e * math.cos(t_), e * math.sin(t_) - 12), z + h)
        k.s.quad(r(a, 12, -2), r(b, 12, -2), r(b, 38, 13), r(a, 38, 13), PLAIN, (206, 192, 164) if i % 5 else (176, 160, 134))
        k.s.quad(r(b, 39, -6), r(a, 39, -6), r(a, 39, 14), r(b, 39, 14), FLOOD, (196, 176, 142))
    box_at(k, off(q, math.radians(8), 0, -16), math.radians(8), 78, 5, z - 6, z + 15, (200, 178, 142), PUNCHED)


def kyi(k):
    # The Motherland: 62 m of steel on her hill, the sword and the shield up.
    c = k.xy(50.42659, 30.56309)
    g, t = k.ground(*c), 0.0
    k.s.lathe([(58, g - 14), (56, g + 5), (40, g + 9), (26, g + 14), (19, g + 26), (15, g + 40)], (176, 172, 160), PIERS, c, 24)
    S = (186, 192, 196)
    R = lambda x, y, z: (*off(c, t, x, y), g + z)
    n = 24
    rings = []
    for h, a, b in ((40, 6.4, 6.8), (46, 5.6, 6.0), (56, 4.4, 5.0), (64, 3.7, 4.5), (70, 3.2, 3.9), (77, 3.6, 5.2), (81, 2.8, 5.0), (83, 1.3, 1.6)):
        rings.append([R(a * (1 + 0.05 * math.sin(6 * u + h * 0.1)) * math.cos(u), b * (1 + 0.05 * math.sin(6 * u + h * 0.1)) * math.sin(u), h) for u in np.linspace(0, 2 * math.pi, n, endpoint=False)])
    k.s.round(rings, FLOOD, S)
    k.s.round([[R(a * math.cos(u), a * math.sin(u), h) for u in np.linspace(0, 2 * math.pi, 12, endpoint=False)] for h, a in ((82.5, 1.2), (84.5, 2.0), (87, 2.3), (89.5, 1.5), (90, 0.3))], FLOOD, S)
    for sg, top in ((-1, 93), (1, 91)):
        k.s.beam(R(0, sg * 4.4, 79.5), R(0.5, sg * 8.2, 86), 2.5, 2.5, S, FLOOD)
        k.s.beam(R(0.5, sg * 8.2, 86), R(1, sg * 10, top), 2.0, 2.0, S, FLOOD)
    k.s.beam(R(1, -10, 91), R(1, -10.6, 102), 0.7, 1.5, S, FLOOD)
    k.s.beam(R(1, -12, 93.6), R(1, -8.4, 93.4), 0.8, 0.8, S, FLOOD)
    k.s.loft([[R(x, 10 + y, z) for y, z in ((-4, 89), (4, 89), (4, 99), (0, 100.5), (-4, 99))][::1] for x in (1.2, 2.0)], FLOOD, (170, 176, 182))
    k.lights.append((*c, g + 104, 1))


def dlh(k):
    # Humayun's Tomb: red sandstone and white marble on its platform.
    c = k.xy(28.59329, 77.25065)
    g, t = k.ground(*c), math.radians(1)
    R, W = (160, 118, 100), (218, 214, 204)
    box_at(k, c, t, 98, 97, g - 1, g + 7, R, PUNCHED)
    k.s.loft([ring_at(round_rect(52, 52, 9, 1), g + z, c, t) for z in (7, 23)], FLOOD, R)
    k.s.loft([ring_at(round_rect(53, 53, 9, 1), g + z, c, t) for z in (22.4, 23.6)], FLOOD, W)
    for i in range(4):
        a = t + i * math.pi / 2
        box_at(k, off(c, a, 24.6, 0), a, 5, 17, g + 7, g + 27, R)
        for w, z, col in ((12.6, 22.5, W), (10.6, 20.8, (96, 62, 52))):
            q = 27.4 if col == W else 28.1
            f = [(-w / 2, 7.2), (w / 2, 7.2), (w / 2, 15), (0, z), (-w / 2, 15)]
            P = [(*off(c, a, q, y), g + h) for y, h in f]
            for j in (1, 2, 3):
                k.s.tri(P[0], P[j], P[j + 1], PLAIN, col)
        q = off(c, a + math.pi / 4, 24, 0)
        k.s.lathe([(2.6, g + 23.5), (2.6, g + 28)], R, PIERS, q, 8)
        dome(k, q, g + 28, 2.8, 0.4, 2.8, W, W, 1.4, 12)
    dome(k, c, g + 23.5, 11, 6.5, 13, W, W, 6, 28, FLOOD)


def teh(k):
    # The Milad Tower: 435 m, its pod of twelve floors under its mast.
    c = k.xy(35.7447, 51.37527)
    lookout(k, c, [(30, 0), (24, 8), (15, 24), (11.5, 90), (9.6, 200), (9, 252)], (190, 186, 178), [
        ([(9, 246), (17, 262), (27, 276), (29, 281)], (172, 178, 184), GLASS), ([(29, 281), (29, 292)], (110, 128, 142), LIT),
        ([(29, 292), (24, 300), (15, 308), (10, 315)], (150, 162, 172), GLASS),
        ([(3.6, 315), (3.0, 360)], (212, 210, 204), FLOOD), ([(2.3, 360), (1.6, 400)], (190, 78, 62), FLOOD), ([(1.2, 400), (0.3, 435)], (212, 210, 204), FLOOD)], 24)
    k.lights += [(*c, k.ground(*c) + 436, 1), (*c, k.ground(*c) + 316, 1)]
    # The Azadi Tower: white marble, its four feet drawn up into one shaft
    # over an arch.
    c = k.xy(35.69974, 51.33806)
    g, t = k.ground(*c), math.radians(92)
    W = (206, 202, 192)
    zs = (-2, 3, 8, 14, 20, 27)
    out = lambda z: float(np.interp(z, (-2, 3, 8, 14, 20, 27, 45), (33, 28, 22, 16.5, 13, 10.8, 9.6)))
    deep = lambda z: float(np.interp(z, (-2, 3, 8, 14, 20, 27, 45), (21, 18.5, 15.5, 12.6, 10.6, 9, 8.2)))
    inn = lambda z: float(np.interp(z, (-2, 3, 8, 14, 20, 27), (12.5, 12, 11, 8.4, 4.6, 0)))
    for sg in (-1, 1):
        ring = lambda z: [(*off(c, t, sg * x, sg * y), g + z) for x, y in ((inn(z), -deep(z)), (out(z), -deep(z)), (out(z), deep(z)), (inn(z), deep(z)))]
        k.s.loft([ring(z) for z in zs], FLOOD, W)
    k.s.loft([ring_at(rect(out(z) * 2, deep(z) * 2), g + z, c, t) for z in (27, 34, 41)], FLOOD, W)
    box_at(k, c, t, 18, 15, g + 41, g + 46, (150, 160, 164), PIERS)


def rio(k):
    c = k.xy(-22.95191, -43.21050)
    g = max(k.ground(*c), 690)
    box_at(k, c, math.radians(-8), 9, 9, g - 6, g + 8, (150, 142, 132), PLAIN)
    christ(k, c, g + 8, math.radians(-8), (176, 172, 160), 30)


def riy(k):
    P = k.xy
    # The Kingdom Centre: an oval of glass, its top cut through.
    c = np.array(P(24.71135, 46.67441))
    g, t = k.ground(*c), math.radians(27)
    G = (142, 158, 170)
    W, D, H = 39.5, 21, 302
    dep = lambda x, z: D * math.sqrt(max(0.02, 1 - (x / W) ** 2)) * (1 - 0.22 * (z / H) ** 2)
    f = lambda x, y, z: (*off(c, t, x * (1 - 0.10 * (z / H) ** 2), y), g + z)
    n = 20
    xs = [W * math.sin(u) for u in np.linspace(-math.pi / 2, math.pi / 2, n + 1)]
    low = lambda x: 302 if abs(x) > 27 else 196 + 94 * (abs(x) / 27) ** 2.2
    for x0, x1 in zip(xs, xs[1:]):
        for z0, z1 in ((0, 90), (90, 180), (180, None), (290, 302)):
            a, b = (low(x0), low(x1)) if z1 is None else (z1, z1)
            if z0 == 290 and low((x0 + x1) / 2) > 289:
                continue
            for sg in (-1, 1):
                q = [f(x0, sg * dep(x0, z0), z0), f(x1, sg * dep(x1, z0), z0), f(x1, sg * dep(x1, b), b), f(x0, sg * dep(x0, a), a)]
                k.s.quad(*(q if sg < 0 else q[::-1]), GLASS if z0 < 290 else FLOOD, G)
            if z1 is None or z0 == 290:
                k.s.quad(f(x0, -dep(x0, a), a), f(x1, -dep(x1, b), b), f(x1, dep(x1, b), b), f(x0, dep(x0, a), a), LIT if z1 is None else FLOOD, (206, 214, 222))
            if z0 == 290:
                k.s.quad(f(x0, dep(x0, 290), 290), f(x1, dep(x1, 290), 290), f(x1, -dep(x1, 290), 290), f(x0, -dep(x0, 290), 290), LIT, (206, 214, 222))
    k.lights.append((*c, g + 304, 1))
    # The Faisaliah Tower: four curved ribs to a point, a ball of gold glass
    # held between them.
    c = P(24.69020, 46.68501)
    g, t = k.ground(*c), math.radians(-24)
    w = lambda z: 40 * math.sqrt(max(0, 1 - (z / 262) ** 1.7))
    k.s.loft([ring_at(rect(w(z) * 0.86, w(z) * 0.86), g + z, c, t) for z in (0, 40, 80, 120, 160, 190)], BANDS, (166, 172, 176))
    zs = np.linspace(0, 256, 15)
    for x in (-1, 1):
        for y in (-1, 1):
            for z0, z1 in zip(zs, zs[1:]):
                k.s.beam((*off(c, t, x * w(z0) / 2, y * w(z0) / 2), g + z0), (*off(c, t, x * w(z1) / 2, y * w(z1) / 2), g + z1), 3, 3, (196, 200, 202), FLOOD)
    k.s.round([[(c[0] + 11 * math.cos(a) * math.cos(2 * math.pi * i / 16), c[1] + 11 * math.cos(a) * math.sin(2 * math.pi * i / 16), g + 204 + 11 * math.sin(a)) for i in range(16)] for a in np.linspace(-1.4, 1.4, 8)], LIT, (222, 184, 96))
    k.s.lathe([(1.6, g + 246), (0.3, g + 267)], (210, 212, 214), FLOOD, c, 8)
    k.lights.append((*c, g + 268, 1))


def seo(k):
    # The Lotte World Tower, down the river: 555 m, drawn in to its lantern.
    c = k.xy(37.5126, 127.1025)
    g = max(0, k.ground(*c))
    k.s.loft([ring_at(round_rect(w, w, w * 0.3), g + z, c, 0.2) for z, w in ((0, 72), (120, 68), (260, 58), (400, 42), (490, 29))], GLASS, (168, 184, 196))
    k.s.loft([ring_at(rect(w, w * 0.5), g + z, c, 0.2) for z, w in ((490, 28), (555, 10))], FLOOD, (206, 214, 222))
    k.lights.append((*c, g + 556, 1))


def sin_(k):
    P = k.xy
    # Marina Bay Sands: three towers, each of two slabs leaned together,
    # under the map's own park in the sky.
    G = (150, 170, 182)
    for la, lo, L, a in ((1.28267, 103.86018, 58, 56), (1.28359, 103.86069, 60, 65), (1.28449, 103.86097, 60, 74)):
        c, t = P(la, lo), math.radians(a)
        # (Its city side straight up, its sea side splayed.)
        box_at(k, off(c, t, 0, 13), t, L, 13, 0, 193, G, GLASS)
        r = lambda y, d, z: ring_at(rect(L, d), z, off(c, t, 0, y), t)
        k.s.loft([r(-17, 12, 0), r(-9, 12, 45), r(-3.5, 12, 85), r(0.5, 12, 125), r(0.5, 12, 193)], BANDS, (196, 204, 208))
    # The ArtScience Museum: a white lotus of ten fingers.
    c = P(1.28632, 103.85936)
    Wh = (232, 234, 234)
    for i in range(10):
        a = 2 * math.pi * i / 10
        far = 30 + 9 * math.cos(a - 1.1)
        top = 38 + 20 * math.cos(a - 1.1)
        r = lambda x, w, z, h: [(*off(c, a, x, -w), z), (*off(c, a, x + h * 0.4, -w * 0.4), z - h), (*off(c, a, x + h * 0.4, w * 0.4), z - h), (*off(c, a, x, w), z)][::-1]
        k.s.loft([r(4, 1.6, 11, 4), r(far * 0.55, 5.4, 16, 7), r(far * 0.85, 7.4, top * 0.6, 8), r(far, 7.0, top, 5)], FLOOD, Wh)
    k.s.lathe([(12, 1), (9, 9)], GLASS and (120, 140, 150), GLASS, c, 16)
    # The Flyer: 165 m over the bay.
    c = P(1.28944, 103.86316)
    wheel(k, c, 75, 90, math.radians(38), (214, 220, 226), 56, (196, 206, 214), 3)
    k.s.lathe([(48, 0), (52, 14)], (176, 182, 184), GLASS, P(1.28932, 103.86323), 24)
    # The Supertrees of the gardens behind.
    for i, (x, y, h) in enumerate(((0, 0, 50), (26, 14, 42), (-22, 20, 42), (14, -26, 37), (-28, -14, 37), (40, -14, 30), (-8, 38, 30), (-44, 8, 25), (30, 38, 25), (-14, -40, 28), (52, 16, 25))):
        q = off(P(1.28195, 103.86385), 0.4, x, y)
        k.s.lathe([(3.4, 0), (2.2, h * 0.6), (3.4, h * 0.8), (11 + h * 0.1, h), (10 + h * 0.1, h + 0.6)], (132, 92, 116), FLOOD, q, 14)


# A SAIL off a ball of radius `r`: its ridge from `top` (forward, high) back
# to `tail`, its foot at `foot` (forward, out, up).
def sail(k, c, turn, top, tail, foot, z, color, r, glass=None, m=7):
    q = lambda p: (*off(c, turn, p[0], p[1]), z + p[2])
    A, T = np.array((top[0], 0.0, top[1])), np.array((tail[0], 0.0, tail[1]))
    for sg in (-1, 1):
        S = np.array((foot[0], sg * foot[1], foot[2]))
        # (The ball's middle: as far from all three.)
        n = np.cross(T - A, S - A)
        nn = n @ n
        o = A + (np.cross(n, T - A) * ((S - A) @ (S - A)) + np.cross(S - A, n) * ((T - A) @ (T - A))) / (2 * nn)
        up = n / math.sqrt(nn)
        if up[2] > 0 and abs(up[2]) > 1e-6 or (abs(up[2]) <= 1e-6 and up[1] * sg > 0):
            up = -up
        R2 = max(r, 1.02 * np.linalg.norm(A - o))
        O = o + up * math.sqrt(R2 * R2 - (A - o) @ (A - o))
        # (Its ridge: where the ball meets the plane down the middle.)
        O2 = np.array((O[0], 0.0, O[2]))
        a0, a1 = (math.atan2(p[2] - O2[2], p[0] - O2[0]) for p in (A, T))
        if a1 < a0 - math.pi:
            a1 += 2 * math.pi
        if a1 > a0 + math.pi:
            a1 -= 2 * math.pi
        rr = np.linalg.norm(A - O2)
        ridge = [O2 + rr * np.array((math.cos(a0 + (a1 - a0) * i / m), 0, math.sin(a0 + (a1 - a0) * i / m))) for i in range(m + 1)]

        def rib(p):
            u, v = (S - O) / R2, (p - O) / R2
            w = math.acos(max(-1, min(1, u @ v)))
            return [O + R2 * (math.sin((1 - e) * w) * u + math.sin(e * w) * v) / math.sin(w) for e in np.linspace(0, 1, m + 1)]
        ribs = [rib(p) for p in ridge]
        for i in range(m):
            for j in range(m):
                f = [ribs[i][j], ribs[i][j + 1], ribs[i + 1][j + 1], ribs[i + 1][j]]
                ns = [(p - O) / R2 for p in f]
                w = lambda v: (v[0] * math.cos(turn) - v[1] * math.sin(turn), v[0] * math.sin(turn) + v[1] * math.cos(turn), v[2])
                for t in ((0, 1, 2), (0, 2, 3)):
                    if j == 0 and t == (0, 2, 3):
                        continue
                    P, N = [q(f[i_]) for i_ in t], [w(ns[i_]) for i_ in t]
                    if np.cross(np.subtract(P[1], P[0]), np.subtract(P[2], P[0])) @ np.sum(N, 0) < 0:
                        P, N = P[::-1], N[::-1]
                    k.s.tri(*P, FLOOD, color, 0, tuple(N))
                    k.s.tri(*[tuple(np.subtract(p, np.multiply(v, 0.5))) for p, v in zip(P[::-1], N[::-1])], FLOOD, tuple(int(e * 0.8) for e in color), 0, tuple(tuple(-e for e in v) for v in N[::-1]))
        # (Its mouth, glazed.)
        if glass:
            g = np.array((A[0] - glass, 0, A[2] - 3))
            e = [np.array((p[0] - glass, p[1], p[2] - 1)) for p in ribs[0]]
            mid = np.array((foot[0] - glass * 0.2, 0, foot[2]))
            for a, b in zip(e, e[1:]):
                for tri in ((mid, a, b), (b, a, mid)):
                    k.s.tri(*[q(p) for p in tri], LIT, (150, 128, 96))


def syd(k):
    P = k.xy
    # The Opera House: its base, two halls of sails and the restaurant's.
    c = P(-33.85710, 151.21512)
    t = math.radians(77)
    T, W = (190, 164, 142), (240, 236, 226)
    s = math.radians(90 - 13)
    k.s.loft([ring_at([(-92, -58), (62, -58), (88, -30), (92, 0), (88, 30), (62, 58), (-92, 58)], z, c, t) for z in (0, 6)], PLAIN, T)
    k.s.loft([ring_at([(-60, -52), (58, -52), (82, -28), (86, 0), (82, 28), (58, 52), (-60, 52)], z, c, t) for z in (6, 13)], BANDS, T)
    for i in range(7):
        box_at(k, off(c, t, -62 - i * 4, 0), t, 5, 86, 0, 12.4 - i * 1.6, T, PLAIN)
    for y, q, a in ((24, 1.0, 4), (-25, 0.84, -3)):
        h, b = off(c, t, 4 if q == 1 else 2, y), s + math.radians(a)
        S = lambda top, tail, foot, m: sail(k, h, b, *[tuple(v * q for v in p) for p in (top, tail, foot)], 13, W, 75 * q, m * q)
        S((70, 31), (34, 6), (50, 17, 0), 5)
        S((48, 54), (2, 10), (20, 24, 0), 7)
        S((12, 40), (-24, 8), (-8, 21, 0), 6)
        S((-54, 30), (-14, 10), (-34, 18, 0), -5)
    h = P(-33.85757, 151.21470)
    sail(k, h, s, (14, 15), (-3, 2), (6, 8, 0), 9, W, 26, 2)
    sail(k, h, s, (-14, 12), (1, 2), (-7, 7, 0), 9, W, 26, -2)
    # The Harbour Bridge: 503 m, 134 over the water, its four pylons.
    a0, b0 = P(-33.85903, 151.20643), P(-33.84970, 151.21220)
    m = 812 + 33
    a, b = np.array(at_m(a0, b0, m - 251.5)), np.array(at_m(a0, b0, m + 251.5))
    d, L, tt = along(a, b)
    G = (112, 120, 126)
    o = np.array((-d[1], d[0]))
    e = np.array(at_m(a0, b0, 0)), np.array(P(-33.8472, 151.2126))
    deck(k, [(*e[0], k.ground(*e[0]) + 3), (*(a - d * 180), 46), (*a, 53), (*((a + b) / 2), 56), (*b, 53), (*(b + d * 180), 46), (*e[1], k.ground(*e[1]) + 4)], 48, 3, G, piers=58, skip=[(*((a + b) / 2), 262)])
    n = 28
    lo_, hi = lambda u: 10 + 106 * 4 * u * (1 - u), lambda u: 68 + 66 * (4 * u * (1 - u)) ** 0.9
    for sg in (-1, 1):
        q = lambda u, z: (*(a + d * L * u + o * sg * 15), z)
        for i in range(n):
            u, v = i / n, (i + 1) / n
            k.s.beam(q(u, lo_(u)), q(v, lo_(v)), 3, 4, G, FLOOD)
            k.s.beam(q(u, hi(u)), q(v, hi(v)), 2.4, 3, G, FLOOD)
            k.s.beam(q(u, lo_(u)), q(u, hi(u)), 1.6, 1.6, G, FLOOD)
            k.s.beam(q(u, hi(u)) if i < n / 2 else q(u, lo_(u)), q(v, lo_(v)) if i < n / 2 else q(v, hi(v)), 1.6, 1.6, G, FLOOD)
            if i and abs(lo_(u) - 54) > 4:
                k.s.beam(q(u, min(lo_(u), 53)), q(u, max(lo_(u), 53)), 0.9, 0.9, G)
    for i in range(0, n + 1):
        u = i / n
        for f in (lo_, hi):
            k.s.beam((*(a + d * L * u + o * 15), f(u)), (*(a + d * L * u - o * 15), f(u)), 1.2, 1.4, G)
    for c, sg in ((a, -1), (b, 1)):
        for y in (-1, 1):
            q = c + d * sg * 17 + o * y * 30
            k.s.loft([ring_at(rect(w * 1.35, w), z, q, tt) for z, w in ((-3, 17), (52, 15), (80, 13), (89, 11))], FLOOD, (198, 186, 164))
        box_at(k, c + d * sg * 17, tt, 24, 66, -3, 44, (188, 176, 156), PLAIN)
    k.lights += [(*((a + b) / 2), 136, 1)]
    # The Sydney Tower: gold, on its cables, 309 m.
    c = P(-33.87040, 151.20890)
    lookout(k, c, [(3.6, 60), (3.6, 250)], (198, 184, 150), [
        ([(5, 246), (14, 254), (15, 258)], (190, 150, 74), FLOOD), ([(15, 258), (15, 264)], (110, 96, 66), GLASS),
        ([(15, 264), (13, 270), (8, 273), (8, 279), (2, 280)], (206, 168, 86), FLOOD), ([(1.2, 280), (0.3, 309)], WHITE, PLAIN)], 20)
    g = k.ground(*c)
    for i in range(12):
        u, v = 2 * math.pi * i / 12, 2 * math.pi * (i + 5) / 12
        k.s.beam((c[0] + 18 * math.cos(u), c[1] + 18 * math.sin(u), g + 62), (c[0] + 4 * math.cos(v), c[1] + 4 * math.sin(v), g + 248), 0.35, 0.35, (206, 196, 170))
    k.lights.append((*c, g + 310, 1))


def tpe(k):
    # Taipei 101: eight pagodas of green glass on a tapered foot, 508 m.
    c = k.xy(25.03367, 121.56481)
    g = k.ground(*c)
    G = (122, 152, 148)
    r = lambda w, z: ring_at([(-w / 2, -w / 2 + 6), (-w / 2 + 6, -w / 2), (w / 2 - 6, -w / 2), (w / 2, -w / 2 + 6), (w / 2, w / 2 - 6), (w / 2 - 6, w / 2), (-w / 2 + 6, w / 2), (-w / 2, w / 2 - 6)], g + z, c, 0)
    k.s.loft([r(62, 0), r(45, 113)], GLASS, G)
    for i in range(8):
        z = 113 + 34.2 * i
        k.s.loft([r(42, z), r(51, z + 31)], GLASS, G)
        k.s.loft([r(53, z + 31), r(53, z + 33)], FLOOD, (156, 190, 180))
        for a in range(4):
            box_at(k, off(c, a * math.pi / 2, 25.4, 0), a * math.pi / 2, 2.4, 9, g + z + 23, g + z + 31, (196, 204, 190))
    for w, z0, z1 in ((32, 386, 400), (28, 400, 424), (21, 424, 438), (15, 438, 449)):
        k.s.loft([ring_at(round_rect(w, w, 4), g + z, c, 0) for z in (z0, z1)], GLASS if w > 21 else FLOOD, G)
    k.s.lathe([(4, g + 449), (3, g + 470), (1.6, g + 490), (0.3, g + 508)], (186, 204, 200), FLOOD, c, 10)
    k.lights.append((*c, g + 509, 1))
    k.s.loft([ring_at(rect(98, 84), g + z, off(c, 0, -48, 44), 0) for z in (0, 30)], BANDS, (176, 180, 170))


def tyo(k):
    P = k.xy
    # Tokyo Tower: 333 m, orange and white.
    c = P(35.65858, 139.74544)
    g, t = k.ground(*c), math.radians(-34)
    O, W = (222, 76, 34), (236, 232, 224)
    zs = [0, 20, 40, 60, 80, 100, 120, 143]
    half = lambda z: float(np.interp(z, (0, 20, 40, 60, 80, 100, 120, 143, 170, 200, 223, 250), (44, 35.5, 28.5, 23, 18.8, 15.4, 12.8, 10.8, 8.4, 6.2, 4.8, 3.6)))
    band = lambda h: O if h < 143 or int((h - 143) / 27) % 2 else W
    lattice(k, c, t, [(z, half(z), max(4.4, half(z) * 0.34)) for z in zs[:6]], band, w=2)
    lattice(k, c, t, [(z, half(z), None) for z in (100, 112, 124, 143, 156, 170, 183, 197, 210, 223, 237, 250)], band, w=3)
    k.s.loft([ring_at(rect(w, w), g + z, c, t) for z, w in ((100, 13), (143, 10), (250, 3.4))], FLOOD, (206, 96, 58))
    for sx, sy in ((1, 1), (-1, 1), (-1, -1), (1, -1)):
        k.s.loft([ring_at(rect(w, w), g + z, off(c, t, sx * (half(z) - w * 0.7), sy * (half(z) - w * 0.7)), t) for z, w in ((0, 8), (40, 6), (100, 4))], FLOOD, (186, 70, 38))
    for i in range(4):
        a = t + i * math.pi / 2
        f = [(-26 * math.cos(u), 8 + 24 * math.sin(u)) for u in np.linspace(0, math.pi, 11)]
        for (x0, z0), (x1, z1) in zip(f, f[1:]):
            k.s.beam((*off(c, a, x0, half(z0) - 2), g + z0), (*off(c, a, x1, half(z1) - 2), g + z1), 1.4, 2.4, O, FLOOD)
    box_at(k, c, t, 62, 46, g - 1, g + 21, (190, 184, 176), BANDS)
    box_at(k, c, t, 30, 30, g + 143, g + 154, W, BANDS)
    box_at(k, c, t, 27, 27, g + 154, g + 157, O)
    k.s.lathe([(6.5, g + 220), (8.6, g + 224), (8.6, g + 229), (5, g + 231)], W, FLOOD, c, 14)
    for i in range(5):
        k.s.lathe([(1.6 - i * 0.25, g + 250 + i * 16.6), (1.4 - i * 0.25, g + 266.6 + i * 16.6)], W if i % 2 else O, FLOOD, c, 8)
    k.lights += [(*c, g + 334, 1), (*c, g + 251, 1)]
    # The Skytree: 634 m, a three-legged foot drawn up round.
    c = P(35.71005, 139.81071)
    g = k.ground(*c)
    B = (206, 218, 228)
    mesh(k, c, [(0, 33), (60, 27), (150, 20), (260, 15.5), (340, 14)], 12, 12, B, 1.7, (17, 9, (150, 166, 180)))
    k.s.lathe([(14, g + 338), (25, g + 352), (25, g + 357), (17, g + 363), (13, g + 366)], B, FLOOD, c, 24)
    k.s.lathe([(25.3, g + 345), (25.3, g + 351)], (90, 112, 134), LIT, c, 24)
    mesh(k, c, [(366, 12.5), (442, 11)], 10, 12, B, 1.3, (8, 8, (150, 166, 180)))
    k.s.lathe([(11, g + 440), (18, g + 448), (18, g + 453), (12, g + 457), (9, g + 470), (5.4, g + 496), (4, g + 497), (3.4, g + 560), (2.4, g + 600), (0.8, g + 634)], B, FLOOD, c, 20)
    k.lights += [(*c, g + 635, 1), (*c, g + 460, 1), (*c, g + 366, 1)]


CITIES = {
    "ams": {
        "name": "Amsterdam", "at": (52.3760, 4.9000), "corners": 62000, "pitches": 20000, "sea": True, "near": 4600, "far": 60000, "colors": NORTH, "low": 11, "wooded": 0.9, "build": ams, "as": {"Centraal Station": {"roof_color": "#7d848a"}}, "least": 3.0, "beacon": 120, "crowns": 80,
        "faces": {"Westerkerk": (PUNCHED, (178, 122, 92)), "Rijksmuseumgebouw": (PIERS, (178, 112, 84)), "Centraal Station": (PIERS, (164, 116, 98)), "Koninklijk Paleis": (PIERS, (204, 192, 168)), "A'DAM Toren": (BANDS, (64, 66, 70))},
        "shots": [
            # (Over the canals' rings: the Westerkerk, the IJ behind.)
            fly((52.3752, 4.8890, 25), 222, 1050, 150, 50, closer=130),
            # (In off the IJ: Centraal Station, the old town.)
            fly((52.3775, 4.9000, 20), 334, 880, 135, 52, swing=5),
        ],
    },
    "ath": {
        "name": "Athens", "at": (37.9720, 23.7300), "near": 5200, "far": 60000, "farPoints": 225, "colors": {**SUNNY, "low": [(222, 214, 198), (208, 194, 172), (228, 222, 210), (200, 182, 158)], "mid": [(220, 212, 198), (206, 196, 180), (228, 224, 214)]}, "low": 13, "wooded": 0.7, "build": ath, "beacon": 90, "crowns": 500, "sky": {"clear": 1.4}, "gone": ["Παρθενών", "Προπύλαια", "Ωδείο Ηρώδου Αττικού"], "clear": [(37.97195, 23.72585, 55), (37.97195, 23.7253, 40), (37.9721, 23.7266, 30), (37.9715, 23.7282, 85), (37.97125, 23.7277, 60), (37.97126, 23.72684, 14)],
        "faces": {"Βουλή των Ελλήνων": (PUNCHED, (224, 196, 146))},
        "shots": [
            # (The Acropolis, Lykavittos behind it.)
            fly((37.9716, 23.7262, 8), 226, 330, 62, 50, closer=50, swing=10, here=True),
            # (Down off Lykavittos: the city to the Acropolis and the gulf.)
            fly((37.9722, 23.7290, 60), 44, 1500, 190, 44),
        ],
    },
    "bei": {
        "name": "Beijing", "at": (39.9150, 116.4300), "near": 6500, "far": 80000, "farPoints": 225, "colors": {**BLOCKS, "roofs": [(120, 118, 116), (136, 130, 122), (104, 102, 102), (150, 118, 92)], "pitched": 0.8}, "low": 6, "wooded": 0.95, "big": (900, 24), "beacon": 240, "crowns": 180,
        "faces": {"中国尊": (GLASS, (104, 124, 138)), "中央电视台总部大楼": (GLASS, (112, 122, 128)), "太和殿": (FLOOD, (168, 62, 44)), "天安门": (FLOOD, (174, 60, 44)), "国家大剧院": (GLASS, (150, 162, 170)), "人民大会堂": (PIERS, (208, 196, 164)), "中国国际贸易中心三期A座": (GLASS, (124, 140, 150))},
        "crown": {"中国尊": 480},
        "shots": [
            # (The business district: the television headquarters' loop, CITIC Tower.)
            fly((39.9130, 116.4572, 125), 22, 1050, 215, 54, closer=120, swing=6),
            # (Over Tiananmen and the Forbidden City.)
            fly((39.9130, 116.3912, 15), 182, 1150, 235, 50, closer=170),
        ],
    },
    "beg": {
        "name": "Belgrade", "at": (44.8080, 20.4480), "near": 5000, "far": 60000, "over": True, "colors": {**BLOCKS, "roofs": TILE, "pitched": 0.8}, "low": 11, "wooded": 0.95, "build": beg, "beacon": 130, "crowns": 90,
        "gone": ["Храм Светог Саве"], "clear": [(44.79805, 20.46918, 30)],
        "faces": {"Кула Београд": (GLASS, (140, 158, 170)), "Београђанка": (GLASS, (66, 62, 62))},
        "shots": [
            # (Over the mouth of the Sava: the fortress, the old town.)
            fly((44.8190, 20.4530, 55), 292, 1250, 130, 50),
            # (Up the Sava: the Ada Bridge.)
            fly((44.7990, 20.4300, 60), 214, 1250, 150, 52, closer=100, slide=3),
        ],
    },
    "ber": {
        "name": "Berlin", "at": (52.5180, 13.4000), "near": 5000, "far": 60000, "colors": NORTH, "low": 17, "wooded": 0.95, "build": ber, "beacon": 110, "crowns": 90, "gone": ["Berliner Fernsehturm"], "clear": [(52.52082, 13.40942, 12)],
        "faces": {"Brandenburger Tor": (FLOOD, (214, 196, 160)), "Reichstagsgebäude": (PIERS, (186, 174, 154)), "Berliner Dom": (PIERS, (186, 178, 160)), "Rotes Rathaus": (PIERS, (156, 106, 90)), "Park Inn by Radisson Berlin-Alexanderplatz": (GLASS, (120, 146, 168))},
        "shots": [
            # (Over the Spree: the cathedral, the television tower.)
            fly((52.5200, 13.4050, 95), 254, 1000, 125, 54, closer=130),
            # (Over the Reichstag and the Brandenburg Gate, down Unter den Linden.)
            fly((52.5175, 13.3830, 40), 296, 1000, 135, 50, slide=2),
        ],
    },
    "bog": {
        "name": "Bogota", "at": (4.6080, -74.0720), "near": 4800, "far": 60000, "farShape": 1024, "farPoints": 225, "colors": BRICK, "low": 8, "wooded": 0.95, "beacon": 170, "crowns": 110,
        "faces": {"Torre Colpatria": (PIERS, (214, 208, 196)), "BD Bacatá Torre Sur": (GLASS, (128, 148, 160)), "Edificio Avianca": (PIERS, (110, 104, 98))},
        "shots": [
            # (Downtown under Monserrate and the Andes.)
            fly((4.6110, -74.0695, 130), 292, 1900, 210, 46, closer=160),
            # (Along the hills.)
            fly((4.6120, -74.0700, 100), 212, 1500, 250, 48, swing=5),
        ],
    },
    "bru": {
        "name": "Brussels", "at": (50.8620, 4.3500), "near": 5400, "far": 60000, "colors": NORTH, "low": 12, "wooded": 0.9, "beacon": 130, "crowns": 90,
        "faces": {"Atomium": (GLASS, (190, 198, 206)), "Palais de justice - Justitiepaleis": (PIERS, (196, 184, 160))},
        "shots": [
            # (The Atomium.)
            fly((50.8949, 4.3415, 62), 152, 430, 80, 48, closer=60, swing=9),
            # (Over the Grand Place.)
            fly((50.8475, 4.3530, 45), 236, 950, 150, 50),
        ],
    },
    "bue": {
        "name": "Buenos Aires", "at": (-34.6060, -58.3720), "sea": True, "near": 5200, "far": 60000, "colors": PASTEL, "low": 12, "wooded": 0.9, "build": bue, "beacon": 150, "crowns": 110,
        "faces": {"Obelisco": (FLOOD, (232, 228, 218)), "Casa Rosada": (PIERS, (224, 158, 140)), "Torre YPF": (GLASS, (128, 156, 172)), "Congreso de la Nación Argentina": (PIERS, (206, 204, 190)), "Teatro Colón": (PIERS, (212, 188, 146))},
        "shots": [
            # (Puerto Madero's docks, the Women's Bridge.)
            fly((-34.6085, -58.3645, 45), 312, 700, 132, 54, closer=90, slide=2),
            # (Down Corrientes: the Obelisco.)
            fly((-34.6037, -58.3816, 36), 184, 560, 105, 50, closer=90, swing=5),
        ],
    },
    "cai": {
        "name": "Cairo", "at": (30.0125, 31.1790), "near": 6400, "mid": (0, 0), "far": 60000, "colors": DUST, "low": 14, "wooded": 0.8, "wild": 0.02, "build": cai, "beacon": 130, "crowns": 100,
        "gone": ["هرم خوفو", "هرم خفرع", "هرم منقرع", "أبو الهول"], "clear": [(30.04584, 31.22432, 14)],
        "faces": {"مسجد محمد علي": (FLOOD, (206, 192, 164)), "المتحف المصري": (PIERS, (200, 118, 96))},
        "shots": [
            # (The pyramids, the city behind.)
            fly((29.9760, 31.1322, 60), 232, 1350, 190, 46, closer=170, swing=6),
            # (Up the Nile: the Cairo Tower, Gezira.)
            fly((30.0465, 31.2262, 75), 178, 1200, 125, 52, closer=150),
        ],
    },
    "cph": {
        "name": "Copenhagen", "at": (55.6790, 12.5850), "sea": True, "near": 5000, "far": 60000, "colors": NORTH, "low": 14, "wooded": 0.9, "build": cph, "beacon": 130, "crowns": 90,
        "faces": {"Christiansborg Slot": (PIERS, (190, 182, 168)), "Vor Frelsers Kirke": (PIERS, (168, 100, 76)), "Marmorkirken": (PIERS, (200, 192, 174)), "Børsen": (PIERS, (170, 96, 74)), "Operaen": (GLASS, (150, 156, 158)), "Københavns Rådhus": (PIERS, (174, 104, 80))},
        "shots": [
            # (Up the harbor: Christianshavn's spire, Christiansborg.)
            fly((55.6745, 12.5860, 40), 62, 1000, 120, 50, closer=120),
            # (Over Nyhavn to the Marble Church and the Opera.)
            fly((55.6815, 12.5920, 20), 206, 950, 140, 50, swing=-5),
        ],
    },
    "dlh": {
        "name": "Delhi", "at": (28.6140, 77.2200), "near": 5600, "far": 60000, "build": dlh, "gone": ["हुमायूँ का मकबरा"], "colors": {**BRICK, "low": [(206, 182, 156), (190, 142, 114), (216, 204, 184), (176, 126, 100)]}, "low": 8, "wooded": 0.98, "beacon": 100, "crowns": 80,
        "faces": {"d980bbad-56bb-4156-b1f4-c60ba06e5a39": (FLOOD, (206, 176, 138)), "Jama Masjid": (FLOOD, (178, 96, 74)), "North Block": (PIERS, (204, 162, 128)), "South Block": (PIERS, (204, 162, 128))},
        "shots": [
            # (India Gate, the avenue up to the president's house.)
            fly((28.6130, 77.2240, 20), 92, 1150, 130, 46, closer=170),
            # (Humayun's Tomb.)
            fly((28.5933, 77.2507, 14), 218, 300, 62, 50, closer=50, swing=8, here=True),
        ],
    },
    "ist": {
        "name": "Istanbul", "at": (41.0250, 28.9950), "sea": True, "near": 6200, "far": 60000, "farPoints": 225, "colors": {**SOUTH, "mid": [(214, 202, 182), (206, 188, 162), (222, 214, 198), (196, 176, 152)]}, "low": 14, "wooded": 0.9, "build": ist, "beacon": 170, "crowns": 120,
        "faces": {"Ayasofya": (FLOOD, (208, 158, 128)), "Sultanahmet Camii": (FLOOD, (184, 184, 180)), "Süleymaniye Camii": (FLOOD, (198, 192, 176)), "Galata Kulesi": (PUNCHED, (190, 172, 142))},
        "shots": [
            # (In off the Marmara: the Blue Mosque and Hagia Sophia, the Golden Horn.)
            fly((41.0072, 28.9790, 50), 158, 950, 135, 50, closer=120, swing=5),
            # (Up the Bosphorus to the bridge.)
            fly((41.0450, 29.0350, 80), 206, 2000, 170, 50, closer=170),
        ],
    },
    "jkt": {
        "name": "Jakarta", "at": (-6.2058, 106.8230), "sea": True, "near": 6000, "far": 60000, "colors": {**SUNNY, "roofs": TILE, "pitched": 0.7, "glassy": 0.7}, "low": 6, "wooded": 0.98, "beacon": 220, "crowns": 160,
        "faces": {"Monumen Nasional": (FLOOD, (226, 220, 206)), "Autograph Tower": (GLASS, (118, 142, 158)), "Masjid Istiqlal": (PIERS, (220, 220, 216)), "Wisma 46": (GLASS, (120, 150, 172)), "Gama Tower": (GLASS, (110, 138, 158))},
        "shots": [
            # (The national monument, the towers down Thamrin.)
            fly((-6.1800, 106.8265, 95), 12, 1150, 170, 50, closer=140),
            # (Down Sudirman.)
            fly((-6.2060, 106.8210, 160), 208, 2100, 260, 48, swing=5),
        ],
    },
    "joh": {
        "name": "Johannesburg", "at": (-26.2000, 28.0430), "near": 4800, "far": 60000, "colors": BRICK, "low": 6, "wooded": 0.95, "beacon": 130, "crowns": 100,
        "faces": {"Ponte Tower": (PIERS, (170, 158, 146)), "Ponte City": (PIERS, (170, 158, 146)), "Hillbrow Tower": (PIERS, (180, 174, 166)), "Carlton Center": (PIERS, (170, 162, 150)), "ABSA Tower": (GLASS, (120, 140, 156))},
        "shots": [
            # (From the south, over the rail yards: the city, the Hillbrow Tower.)
            fly((-26.2020, 28.0460, 95), 168, 1900, 170, 46, closer=160),
            # (Round Ponte.)
            fly((-26.1920, 28.0530, 85), 84, 1250, 170, 50, swing=6),
        ],
    },
    "kau": {
        "name": "Kaunas", "at": (54.8970, 23.9000), "near": 4400, "far": 60000, "over": True, "colors": {**NORTH, "roofs": TILE}, "low": 9, "wooded": 0.95, "beacon": 100, "crowns": 90,
        "faces": {"Kauno Kristaus prisikėlimo bažnyčia": (PIERS, (232, 230, 224)), "Kauno Rotušė": (PUNCHED, (234, 232, 226))},
        "shots": [
            # (Where the two rivers meet: the castle, the old town.)
            fly((54.8978, 23.8880, 18), 276, 850, 110, 50, closer=110),
            # (The Church of the Resurrection over the new town.)
            fly((54.9020, 23.9150, 45), 196, 950, 140, 48, swing=6),
        ],
    },
    "kyi": {
        "name": "Kyiv", "at": (50.4420, 30.5450), "near": 5200, "far": 60000, "over": True, "colors": {**BLOCKS, "roofs": [*SLATE, (96, 128, 112)], "pitched": 0.6}, "low": 12, "wooded": 0.98, "build": kyi, "clear": [(50.42659, 30.56309, 20)], "beacon": 130, "crowns": 100,
        "faces": {"Михайлівський собор": (FLOOD, (132, 162, 206)), "Софійський собор": (FLOOD, (226, 228, 222)), "Батьківщина-мати": (FLOOD, (196, 200, 204))},
        "shots": [
            # (The Motherland Monument over the Dnipro, the Lavra's domes.)
            fly((50.4275, 30.5625, 52), 138, 520, 95, 52, closer=70, swing=7, here=True),
            # (Saint Michael's and Saint Sophia's.)
            fly((50.4548, 30.5210, 110), 62, 850, 190, 48),
        ],
    },
    "lag": {
        "name": "Lagos", "at": (6.4400, 3.4250), "sea": True, "near": 5600, "far": 60000, "colors": {**SUNNY, "roofs": [(150, 96, 72), (120, 122, 126), (168, 160, 148), (132, 92, 74)], "pitched": 0.7}, "low": 7, "wooded": 0.98, "build": lag, "beacon": 120, "crowns": 90,
        "shots": [
            # (The Lekki-Ikoyi bridge.)
            fly((6.4500, 3.4530, 38), 118, 850, 95, 52, closer=100, swing=6),
            # (Over the lagoon: Lagos Island, the marina.)
            fly((6.4500, 3.3920, 55), 246, 1700, 140, 48),
        ],
    },
    "lim": {
        "name": "Lima", "at": (-12.1100, -77.0300), "sea": True, "near": 5600, "far": 60000, "farPoints": 225, "colors": SUNNY, "low": 8, "wooded": 0.9, "wild": 0.02, "beacon": 120, "crowns": 90,
        "shots": [
            # (In off the Pacific: Miraflores on its cliffs.)
            fly((-12.1290, -77.0300, 85), 226, 1300, 150, 50, closer=140),
            # (Over San Isidro's towers.)
            fly((-12.0950, -77.0250, 150), 206, 1700, 280, 46, swing=5),
        ],
    },
    "lis": {
        "name": "Lisbon", "at": (38.7000, -9.1550), "sea": True, "near": 5600, "far": 60000, "farPoints": 225, "colors": SOUTH, "low": 13, "wooded": 0.85, "build": lis, "beacon": 100, "crowns": 80,
        "gone": ["Santuário Nacional de Cristo Rei", "Pilar Sul", "Pilar Norte"], "clear": [(38.6786, -9.17134, 20)],
        "faces": {"Arco do Triunfo da Rua Augusta": (FLOOD, (226, 216, 194))},
        "shots": [
            # (Christ the King, the bridge, the city over the Tagus.)
            fly((38.6880, -9.1745, 95), 190, 1750, 235, 50, closer=170, slide=-2),
            # (In off the river: the Praca do Comercio, the castle.)
            fly((38.7100, -9.1360, 35), 192, 950, 120, 52, closer=130),
        ],
    },
    "lon": {
        "name": "London", "at": (51.5080, -0.0950), "sea": True, "near": 5200, "far": 60000, "colors": {**NORTH, "low": [(190, 150, 118), (172, 122, 96), (212, 200, 176), (160, 108, 86), (204, 186, 156)], "roofs": SLATE, "glassy": 0.7}, "low": 12, "wooded": 0.9, "build": lon, "beacon": 180, "crowns": 130,
        "clear": [(51.50517, -0.0756, 26), (51.50586, -0.07513, 26)],
        "faces": {"The Shard": (GLASS, (150, 170, 184)), "30 St Mary Axe": (GLASS, (92, 116, 128)), "St Paul's Cathedral": (PIERS, (206, 200, 186)), "Palace of Westminster": (PIERS, (204, 178, 128)), "Elizabeth Tower": (PIERS, (206, 180, 128)), "White Tower": (PUNCHED, (206, 194, 170)), "20 Fenchurch Street": (GLASS, (140, 156, 166)), "22 Bishopsgate Tower": (GLASS, (124, 146, 162)), "The Leadenhall Building": (GLASS, (112, 136, 154)), "Heron Tower": (GLASS, (130, 146, 156))},
        "shots": [
            # (Tower Bridge, the City behind.)
            fly((51.5060, -0.0765, 48), 122, 620, 75, 54, closer=80, swing=6),
            # (Over the Thames: Westminster, the Eye.)
            fly((51.5010, -0.1235, 42), 33, 800, 105, 52, swing=-5),
        ],
    },
    "mad": {
        "name": "Madrid", "at": (40.4400, -3.7000), "corners": 100000, "near": 6000, "far": 80000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": SOUTH, "low": 15, "wooded": 0.9, "beacon": 180, "crowns": 120, "sky": {"clear": 1.8},
        "faces": {"Palacio Real": (PIERS, (222, 214, 196)), "Catedral de la Almudena": (PIERS, (208, 202, 188)), "Torre de Cristal": (GLASS, (128, 150, 164)), "Torre Emperador Castellana": (GLASS, (150, 156, 158)), "Torre PwC": (GLASS, (100, 118, 130)), "Torre Moeve": (GLASS, (150, 154, 156)), "Edificio España": (PIERS, (190, 128, 104)), "Torre de Madrid": (PIERS, (216, 208, 192)), "Puerta de Europa Este": (GLASS, (84, 92, 100)), "Puerta de Europa Oeste": (GLASS, (84, 92, 100))},
        "as": {"Palacio Real": {"height": 25}},
        "shots": [
            # (The royal palace and the cathedral.)
            fly((40.4170, -3.7130, 30), 246, 850, 105, 52, closer=100),
            # (Up the Castellana: the leaning towers, the four over them, the sierra.)
            fly((40.4700, -3.6885, 130), 176, 1700, 210, 46, closer=170),
        ],
    },
    "mnl": {
        "name": "Manila", "at": (14.5700, 121.0100), "sea": True, "near": 6400, "mid": (900, 0), "far": 60000, "farPoints": 225, "colors": {**SUNNY, "roofs": [(150, 96, 72), (120, 122, 126), (168, 160, 148), (110, 130, 116)], "pitched": 0.6}, "low": 7, "wooded": 0.95, "beacon": 230, "crowns": 170,
        "shots": [
            # (Makati.)
            fly((14.5580, 121.0230, 135), 246, 2100, 220, 46, closer=170),
            # (Bonifacio, over the Pasig from the north.)
            fly((14.5560, 121.0480, 135), 338, 2200, 260, 46, swing=5),
        ],
    },
    "mcm": {
        "name": "McMurdo Station", "at": (-77.8470, 166.6720), "sea": True, "near": 3600, "far": 70000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": {**BRICK, "low": [(148, 104, 80), (112, 128, 112), (168, 150, 122), (120, 140, 156), (178, 92, 74), (188, 184, 172)], "roofs": [(150, 152, 156), (176, 178, 182), (128, 118, 110)], "pitched": 0.8}, "low": 6, "wooded": 0, "wild": 0, "leafy": 0, "build": mcm, "beacon": 60, "crowns": 500, "least": 1.2, "sky": {"clear": 3},
        "shots": [
            # (In over the sound: the station under Observation Hill.)
            fly((-77.8495, 166.6800, 70), 312, 1350, 150, 46, closer=130),
            # (From the south: the station, Mount Erebus behind.)
            fly((-77.8440, 166.6720, 110), 196, 1300, 230, 44, closer=110),
        ],
    },
    "mel": {
        "name": "Melbourne", "at": (-37.8170, 144.9640), "sea": True, "near": 5000, "far": 60000, "colors": BRICK, "low": 6, "wooded": 0.95, "build": mel, "beacon": 220, "crowns": 150, "gone": ["Spire"], "clear": [(-37.82150, 144.96843, 12)],
        "faces": {"Eureka Tower": (GLASS, (118, 140, 160)), "Australia 108": (GLASS, (88, 104, 122)), "Prima Pearl Tower": (GLASS, (150, 164, 176)), "120 Collins": (PIERS, (186, 176, 164)), "Rialto Towers": (GLASS, (78, 100, 126)), "101 Collins Street": (PIERS, (190, 182, 170)), "Aurora Melbourne Central": (GLASS, (138, 156, 170))},
        "crown": {"Eureka Tower": 280},
        "shots": [
            # (Down the Yarra: the arts spire, Southbank, the city.)
            fly((-37.8185, 144.9660, 105), 118, 1450, 150, 54, closer=130),
            # (In from the bay side, over Albert Park's end.)
            fly((-37.8170, 144.9620, 130), 206, 2000, 200, 48),
        ],
    },
    "mex": {
        "name": "Mexico City", "at": (19.4290, -99.1550), "near": 5000, "far": 90000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": SUNNY, "low": 9, "wooded": 0.95, "build": mex, "beacon": 190, "crowns": 140, "sky": {"clear": 1.8},
        "faces": {"Palacio de Bellas Artes": (FLOOD, (228, 220, 202)), "Torre Latinoamericana": (GLASS, (120, 148, 172)), "Torre BBVA": (GLASS, (124, 116, 128)), "Torre Mayor": (GLASS, (118, 148, 154)), "Torre Reforma": (PIERS, (176, 170, 160)), "Monumento a la Revolución": (FLOOD, (188, 164, 132)), "Catedral Metropolitana de la Asunción de la Santísima Virgen María a los cielos": (PIERS, (196, 180, 152))},
        "shots": [
            # (Down Reforma: the Angel, the towers by Chapultepec.)
            fly((19.4255, -99.1715, 120), 62, 1450, 190, 50, closer=130),
            # (The Palace of Fine Arts, the Torre Latinoamericana, the Zocalo.)
            fly((19.4345, -99.1390, 60), 292, 900, 170, 50, swing=5),
        ],
    },
    "mos": {
        "name": "Moscow", "at": (55.7520, 37.6000), "near": 5600, "far": 60000, "over": False, "colors": {**BLOCKS, "low": [(220, 204, 168), (206, 180, 142), (226, 220, 206), (200, 166, 132)], "roofs": [*SLATE, (110, 136, 118), (140, 84, 66)], "pitched": 0.7}, "low": 14, "wooded": 0.95, "beacon": 200, "crowns": 150,
        "faces": {"Собор Василия Блаженного": (FLOOD, (158, 104, 84)), "Спасская башня": (FLOOD, (150, 94, 78)), "Храм Христа Спасителя": (FLOOD, (230, 228, 220)), "Башня Федерация": (GLASS, (118, 142, 162)), "Меркурий Сити Тауэр": (GLASS, (164, 130, 104)), "ОКО (Южная башня)": (GLASS, (142, 160, 174))},
        "shots": [
            # (Over the Moskva: Saint Basil's, the Kremlin.)
            fly((55.7517, 37.6200, 35), 134, 780, 100, 52, closer=100, swing=5),
            # (The towers of Moscow City.)
            fly((55.7500, 37.5400, 160), 112, 1500, 180, 50),
        ],
    },
    "par": {
        "name": "Paris", "at": (48.8620, 2.3150), "corners": 100000, "near": 5600, "far": 60000, "over": False, "colors": ZINC, "low": 19, "wooded": 0.95, "build": par, "beacon": 200, "crowns": 150, "gone": ["Tour Eiffel"], "clear": [(48.85826, 2.29450, 30)],
        "faces": {"Arc de Triomphe": (FLOOD, (220, 206, 176)), "Cathédrale Notre-Dame de Paris": (PIERS, (212, 200, 176)), "Église du Dôme": (FLOOD, (216, 198, 150)), "Basilique du Sacré-Cœur": (FLOOD, (234, 232, 224)), "Tour Montparnasse": (GLASS, (72, 72, 78)), "Palais du Louvre": (PIERS, (214, 200, 172))},
        "shots": [
            # (The Eiffel Tower over the Seine, the Trocadero.)
            fly((48.8590, 2.2955, 125), 118, 950, 135, 54, closer=100, swing=8),
            # (Up the Seine: Notre-Dame, the Louvre, the tower far off.)
            fly((48.8545, 2.3440, 30), 108, 950, 130, 50, closer=120),
        ],
    },
    "rio": {
        "name": "Rio de Janeiro", "at": (-22.9510, -43.1850), "sea": True, "near": 5800, "far": 60000, "farTiles": 10, "farShape": 1024, "farPoints": 225, "colors": SUNNY, "low": 9, "wooded": 1.0, "build": rio, "beacon": 120, "crowns": 90, "clear": [(-22.95190, -43.2105, 40)],
        "shots": [
            # (Christ over the bay, the Sugarloaf below.)
            fly((-22.95191, -43.21050, 722), 262, 150, 752, 46, closer=12, swing=16, rise=-4, slide=5),
            # (The Sugarloaf, in off the sea.)
            fly((-22.9490, -43.1600, 170), 78, 2100, 190, 46, closer=170),
        ],
    },
    "riy": {
        "name": "Riyadh", "at": (24.7150, 46.6700), "near": 6800, "mid": (0, 1200), "far": 60000, "colors": DUST, "low": 8, "wooded": 0.7, "wild": 0.02, "build": riy, "beacon": 200, "crowns": 140, "gone": ["برج الفيصلية"], "clear": [(24.71135, 46.67441, 12)],
        "faces": {"برج صندوق الاستثمارات العامة": (GLASS, (128, 146, 158)), "برج مجدول": (GLASS, (150, 164, 172)), "مركز المملكة": (BANDS, (190, 180, 162))},
        "crown": {"برج صندوق الاستثمارات العامة": 360},
        "shots": [
            # (The Kingdom Centre.)
            fly((24.7105, 46.6750, 135), 152, 1500, 210, 50, closer=130, swing=6),
            # (Down Olaya: the Faisaliah, the Kingdom Centre behind.)
            fly((24.6930, 46.6835, 120), 176, 1250, 180, 50),
        ],
    },
    "rom": {
        "name": "Rome", "at": (41.8960, 12.4750), "near": 4800, "far": 60000, "farPoints": 225, "colors": SOUTH, "low": 16, "wooded": 0.85, "build": rom, "gone": ["Colosseo"], "beacon": 200, "crowns": 500,
        "faces": {"Basilica di San Pietro": (PIERS, (220, 208, 182)), "Castel Sant’Angelo": (PUNCHED, (190, 152, 116)), "Altare della Patria": (FLOOD, (236, 234, 226)), "Pantheon": (PIERS, (190, 170, 142))},
        "shots": [
            # (The Colosseum, the forum, the city.)
            fly((41.8903, 12.4920, 16), 72, 390, 150, 54, closer=60, swing=8, here=True),
            # (Saint Peter's over the Tiber, the Castel Sant'Angelo.)
            fly((41.9025, 12.4570, 45), 88, 1250, 125, 38, closer=140),
        ],
    },
    "san": {
        "name": "Santiago", "at": (-33.4200, -70.6100), "near": 5000, "far": 90000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": BLOCKS, "low": 7, "wooded": 0.95, "beacon": 180, "crowns": 90, "sky": {"clear": 2.2},
        "faces": {"Gran Torre Costanera": (GLASS, (124, 150, 168)), "Edificio Titanium La Portada": (GLASS, (112, 138, 156))},
        "crown": {"Gran Torre Costanera": 270},
        "shots": [
            # (The Gran Torre under the Andes.)
            fly((-33.4165, -70.6060, 150), 248, 2100, 200, 46, closer=170),
            # (Up the Mapocho.)
            fly((-33.4150, -70.6030, 110), 338, 1500, 220, 50, swing=5),
        ],
    },
    "seo": {
        "name": "Seoul", "at": (37.5450, 126.9750), "near": 6400, "far": 60000, "farShape": 1024, "farPoints": 225, "colors": BLOCKS, "low": 10, "wooded": 0.95, "build": seo, "beacon": 200, "crowns": 140,
        "faces": {"63빌딩": (GLASS, (196, 158, 92)), "파크원 타워1": (GLASS, (142, 128, 122)), "Three IFC": (GLASS, (140, 164, 180)), "근정전": (FLOOD, (164, 96, 72)), "남산서울타워": (PIERS, (206, 204, 198))},
        "shots": [
            # (Namsan and its tower, downtown, the mountains to the north.)
            fly((37.5540, 126.9870, 175), 186, 1900, 250, 46, closer=160),
            # (Up the Han: Yeouido, the 63 Building.)
            fly((37.5240, 126.9320, 120), 74, 1900, 170, 48, swing=-4),
        ],
    },
    "sin": {
        "name": "Singapore", "at": (1.2850, 103.8550), "sea": True, "near": 4600, "far": 60000, "colors": SUNNY, "low": 9, "wooded": 1.0, "build": sin_, "beacon": 240, "crowns": 170,
        "gone": ["Marina Bay Sands Tower 1", "Marina Bay Sands Tower 2", "Marina Bay Sands Tower 3", "Singapore Flyer"], "clear": [(1.28632, 103.85936, 12)], "hung": ["SkyPark"],
        "faces": {"SkyPark": (FLOOD, (214, 212, 204)), "Esplanade Theatre": (FLOOD, (176, 172, 150)), "CapitaSpring": (GLASS, (150, 164, 160)), "UOB Plaza Tower 1": (PIERS, (196, 194, 188)), "One Raffles Place": (GLASS, (150, 164, 176)), "Republic Plaza": (GLASS, (96, 106, 120)), "Guoco Tower": (GLASS, (124, 146, 160))},
        "shots": [
            # (Marina Bay: the Sands, the lotus.)
            fly((1.2842, 103.8597, 90), 300, 900, 115, 54, closer=110, swing=6),
            # (In past the Flyer: the bay, the towers.)
            fly((1.2845, 103.8560, 110), 56, 1700, 165, 50, closer=140),
        ],
    },
    "sto": {
        "name": "Stockholm", "at": (59.3240, 18.0700), "sea": True, "near": 4800, "far": 60000, "colors": {**NORTH, "low": [(222, 178, 118), (206, 140, 98), (228, 206, 160), (190, 116, 84), (216, 192, 150)], "roofs": [(92, 92, 94), (110, 104, 100), (150, 88, 66), (104, 128, 116)]}, "low": 16, "wooded": 0.95, "beacon": 130, "crowns": 90,
        "faces": {"Stockholms stadshus": (PUNCHED, (156, 104, 86)), "Riddarholmskyrkan": (PIERS, (172, 98, 76)), "Stockholms slott": (PUNCHED, (190, 160, 128)), "Kaknästornet": (PIERS, (168, 160, 150))},
        "shots": [
            # (The city hall, Riddarholmen, the old town.)
            fly((59.3262, 18.0590, 35), 256, 900, 115, 52, closer=110),
            # (In up the Baltic's side: the old town's island.)
            fly((59.3250, 18.0705, 25), 118, 950, 130, 50, swing=-5),
        ],
    },
    "syd": {
        "name": "Sydney", "at": (-33.8590, 151.2110), "sea": True, "near": 5000, "far": 60000, "farPoints": 225, "colors": BRICK, "low": 8, "wooded": 0.95, "build": syd, "beacon": 210, "crowns": 150,
        "gone": ["Sydney Opera House"], "clear": [(-33.8571, 151.21458, 12)],
        "as": {"Westfield Sydney": {"height": 60}},
        "faces": {"Crown Sydney Hotel Resort": (GLASS, (134, 154, 170)), "Salesforce Tower": (GLASS, (122, 144, 158)), "Chifley Tower": (PIERS, (186, 164, 142)), "Governor Phillip Tower": (PIERS, (184, 174, 158)), "Aurora Place": (GLASS, (196, 204, 208)), "Westfield Sydney": (BANDS, (184, 178, 168))},
        "shots": [
            # (The Opera House, the Harbour Bridge behind.)
            fly((-33.8553, 151.2136, 42), 118, 760, 90, 54, closer=90, swing=-6),
            # (Over the bridge: the Opera House, the city.)
            fly((-33.8590, 151.2125, 75), 356, 1400, 200, 54, closer=130, slide=1),
        ],
    },
    "tpe": {
        "name": "Taipei", "at": (25.0360, 121.5500), "near": 5400, "far": 60000, "farShape": 1024, "farPoints": 225, "colors": BLOCKS, "low": 10, "wooded": 1.0, "build": tpe, "beacon": 200, "crowns": 130, "gone": ["台北101"], "clear": [(25.03367, 121.56481, 20)],
        "faces": {"南山廣場": (GLASS, (150, 164, 172)), "新光人壽保險摩天大樓": (PIERS, (196, 178, 166)), "台北天空塔": (GLASS, (160, 164, 162)), "中正紀念堂": (FLOOD, (236, 236, 236)), "主樓": (PIERS, (188, 92, 68))},
        "shots": [
            # (Off Elephant Mountain: Taipei 101.)
            fly((25.0338, 121.5640, 215), 134, 1150, 235, 56, closer=110, swing=7),
            # (From the west, down Xinyi.)
            fly((25.0350, 121.5600, 170), 262, 2300, 220, 46),
        ],
    },
    "teh": {
        "name": "Tehran", "at": (35.7300, 51.3900), "corners": 72000, "near": 6400, "far": 90000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": BLOCKS, "low": 12, "wooded": 0.9, "wild": 0.1, "build": teh, "clear": [(35.7447, 51.37527, 25), (35.69974, 51.33806, 40)], "beacon": 200, "crowns": 130, "sky": {"clear": 1.8},
        "faces": {"برج میلاد": (PIERS, (196, 192, 184)), "برج آزادی": (FLOOD, (232, 230, 222))},
        "shots": [
            # (The Milad Tower under the Alborz.)
            fly((35.7447, 51.3753, 200), 192, 1400, 230, 50, closer=150, swing=5, here=True),
            # (The Azadi Tower.)
            fly((35.6997, 51.3380, 28), 258, 330, 62, 52, closer=50, swing=8, here=True),
        ],
    },
    "tlv": {
        "name": "Tel Aviv", "at": (32.0750, 34.7800), "sea": True, "near": 4800, "far": 60000, "farPoints": 225, "colors": {**SUNNY, "low": [(226, 222, 212), (214, 206, 192), (232, 230, 222), (206, 192, 172)]}, "low": 11, "wooded": 0.95, "beacon": 190, "crowns": 130,
        "faces": {"עזריאלי עגול": (BANDS, (214, 218, 220)), "מגדל הספירלה": (GLASS, (150, 164, 172)), "מגדל משה אביב": (GLASS, (124, 150, 170))},
        "shots": [
            # (In off the sea: the beach, the hotels, the towers.)
            fly((32.0760, 34.7700, 85), 282, 1700, 130, 50, closer=170),
            # (Over the Ayalon: the Azrieli towers.)
            fly((32.0745, 34.7915, 130), 166, 1350, 190, 52, swing=6),
        ],
    },
    "tyo": {
        "name": "Tokyo", "at": (35.6858, 139.7600), "sea": True, "near": 7200, "far": 120000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": BLOCKS, "low": 9, "wooded": 0.95, "build": tyo, "beacon": 170, "crowns": 170, "sky": {"clear": 3},
        "gone": ["東京タワー", "東京スカイツリー"], "clear": [(35.65858, 139.74544, 14), (35.71005, 139.81071, 12)],
        "faces": {"麻布台ヒルズ森JPタワー": (GLASS, (134, 152, 164)), "虎ノ門ヒルズ森タワー": (GLASS, (120, 142, 158)), "ミッドタウンタワー": (GLASS, (142, 154, 162)), "六本木ヒルズ森タワー": (GLASS, (134, 146, 156))},
        "shots": [
            # (Tokyo Tower, Mount Fuji far off behind it.)
            fly((35.6586, 139.7454, 160), 79, 1150, 225, 48, closer=110, swing=-4),
            # (Up the Sumida: the Skytree.)
            fly((35.7095, 139.8085, 230), 250, 2000, 220, 54, closer=150),
        ],
    },
    "war": {
        "name": "Warsaw", "at": (52.2340, 21.0150), "near": 5000, "far": 60000, "colors": {**BLOCKS, "roofs": TILE, "pitched": 0.6, "glassy": 0.75}, "low": 13, "wooded": 0.95, "beacon": 170, "crowns": 120,
        "faces": {"Pałac Kultury i Nauki": (PIERS, (206, 190, 158)), "Varso Tower": (GLASS, (122, 142, 156)), "Złota 44": (GLASS, (136, 156, 170)), "Warsaw Spire": (GLASS, (118, 146, 166)), "Rondo 1": (GLASS, (128, 148, 160)), "Zamek Królewski w Warszawie": (PUNCHED, (196, 106, 82)), "Q22": (GLASS, (130, 152, 168))},
        "crown": {"Pałac Kultury i Nauki": 160},
        "shots": [
            # (The Palace of Culture, the new towers about it.)
            fly((52.2318, 21.0040, 125), 118, 1500, 180, 52, closer=130, swing=6),
            # (Over the Vistula: the old town, the castle.)
            fly((52.2480, 21.0130, 20), 62, 900, 125, 50),
        ],
    },
}
