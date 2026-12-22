# THE LEAGUE'S OTHER CITIES as cities.py has its first three: each one's two
# shots, and what the map does not have of it. Bridges' ends are the map's;
# their heights and spans their builders'.
import math
import numpy as np
from cities import *
from cities import between, brooklyn_tower, steel_tower, fly
from solids import *

GREY, WHITE, CONCRETE, STEEL = (152, 156, 162), (226, 226, 222), (184, 178, 166), (120, 130, 138)
SAND = {
    "low": [(206, 186, 158), (192, 168, 138), (216, 202, 180), (178, 152, 126), (224, 214, 198), (196, 180, 160)],
    "mid": [(200, 182, 156), (182, 160, 134), (214, 202, 184), (168, 146, 124)],
    "tall": [(202, 190, 170), (184, 168, 148), (212, 206, 194), (160, 140, 122)],
    "glass": [(100, 120, 132), (118, 134, 140), (84, 104, 118), (140, 126, 108)],
    "glassy": 0.55,
}
SUNNY = {
    "low": [(206, 200, 188), (198, 182, 160), (212, 208, 198), (186, 166, 142), (204, 188, 170), (176, 164, 150), (190, 150, 124)],
    "mid": [(200, 194, 182), (190, 176, 156), (208, 204, 196), (172, 160, 144), (184, 152, 128)],
    "tall": [(204, 200, 192), (186, 180, 170), (212, 208, 202), (166, 160, 152)],
    "glass": [(100, 136, 154), (118, 150, 164), (84, 118, 140), (140, 164, 172)],
    "glassy": 0.5,
}


def at_m(p, q, m):
    # (`m` metres on from p to q.)
    d, L, _ = along(p, q)
    return tuple(np.array(p, float) + d * m)


def ny_bridges(k):
    s, P = k.s, k.xy
    b, m = np.array(P(40.70430, -73.99462)), np.array(P(40.70766, -73.99890))
    d = (m - b) / np.linalg.norm(m - b)
    k.cross(suspension(s, b - d * 284, b, m, m + d * 284, 41, 24, 24, 82, 39, 26, 5.2, (150, 140, 126), brooklyn_tower, cable=0.9, step=12, hanger=0.3))
    BLUE = (108, 128, 146)
    b, m = np.array(P(40.70490, -73.98958)), np.array(P(40.70913, -73.99188))
    d = (m - b) / np.linalg.norm(m - b)
    b, m = (b + m) / 2 - d * 224, (b + m) / 2 + d * 224
    k.cross(suspension(s, b - d * 221, b, m, m + d * 221, 42, 30, 30, 98, 45, 36, 7.4, BLUE, steel_tower(98, 16, BLUE), cable=1.0, step=16))


def bos(k):
    # The Zakim Bridge: two pylons, 82 m, on two legs each, its middle span
    # 227 m; and the Tobin's trusses, far off.
    P = k.xy
    a, b = P(42.37020, -71.06482), P(42.36728, -71.06149)
    d, L, turn = along(a, b)
    t0, t1 = at_m(a, b, 107), at_m(a, b, 334)
    deck(k, [(*a, 14), (*t0, 17), (*t1, 17), (*b, 14)], 50, 3, (206, 204, 198), piers=60, skip=[(*t0, 40), (*t1, 40), (*at_m(a, b, 220), 80)])
    for t, sg in ((t0, 1), (t1, -1)):
        pylon(k, t, turn, 82, 29, WHITE, "Y", 5.5, waist=0.7)
        stays(k, t, 80, d * sg, 106, 17, 42, WHITE, n=14, low=0.74, back=0.1, thick=0.5)
        stays(k, t, 80, -d * sg, 92, 17, 0.1, WHITE, n=12, low=0.74, back=0.1, planes=(1,), thick=0.6)
    a, b = P(42.37967, -71.05226), P(42.38698, -71.04568)
    G = (112, 138, 124)
    deck(k, [(*a, 40), (*at_m(a, b, 520), 48), (*b, 44)], 22, 3, G, piers=110)
    truss(k, at_m(a, b, 420), at_m(a, b, 960), 44, [(0, 4), (0.26, 30), (0.5, 12), (0.74, 30), (1, 4)], 22, G)


def cle(k):
    # The Detroit-Superior Bridge: concrete arches, and over the river one of
    # steel, 180 m, up through its deck.
    P = k.xy
    a, b = P(41.49187, -81.70629), P(41.49663, -81.69927)
    r0, r1 = at_m(a, b, 232), at_m(a, b, 412)
    arches(k, at_m(a, b, 40), r0, 29, 24, 5, (188, 178, 160))
    arches(k, r1, at_m(a, b, 760), 29, 24, 8, (188, 178, 160))
    deck(k, [(*a, 27), (*r0, 29.4), (*r1, 29.4), (*b, 27)], 25, 2, (170, 164, 150))
    arch(k, r0, r1, 6, 58, 29, 24, (92, 104, 112), w=2.2, h=4.4, n=26)
    a, b = P(41.48773, -81.69610), P(41.49334, -81.68744)
    arches(k, a, b, 28, 26, 13, (196, 180, 150))
    k.cars.append((*a, 29, *b, 29, 22))


def dal(k):
    # The Margaret Hunt Hill Bridge: one white arch, 122 m, across its road,
    # its cables down to the middle of it.
    P = k.xy
    a, b = P(32.78103, -96.81907), P(32.77893, -96.82522)
    d, L, turn = along(a, b)
    z = 14 + k.ground(*a)
    deck(k, [(*a, z), (*b, z)], 37, 3, (222, 222, 220), piers=62)
    c = np.array(at_m(a, b, L / 2))
    side = np.array((-d[1], d[0]))
    n, half, top = 28, 43, 122 + k.ground(*c)
    f = lambda u: (*(c + side * half * (2 * u - 1)), k.ground(*c) - 2 + (top - k.ground(*c)) * (1 - (2 * u - 1) ** 2))
    for i in range(n):
        k.s.beam(f(i / n), f((i + 1) / n), 4.9, 4.9, (236, 236, 234), FLOOD)
    for sg in (-1, 1):
        for i in range(15):
            u = 0.5 + sg * (0.30 - 0.29 * i / 14)
            for e, w in ((-1, 0.4), (1, 0.4)):
                far = 38 + (148 - 38) * (i / 14 if e * sg > 0 else 1 - i / 14)
                k.s.beam(f(u), (*(c + d * e * far), z), w, w, (236, 236, 234), FLOOD)
    k.lights.append((*c, top + 3, 1))


def det(k):
    # The Ambassador Bridge (564 m between towers of 118 m) and, down the
    # river, the Gordie Howe's cable stays (853 m, 220 m).
    P = k.xy
    T = (122, 152, 150)
    b, m = np.array(P(42.3099, -83.0727)), np.array(P(42.3145, -83.0757))
    d = (m - b) / np.linalg.norm(m - b)
    k.cross(suspension(k.s, b - d * 250, b, m, m + d * 250, 46, 36, 36, 118, 56, 17, 6.5, T, steel_tower(118, 10.5, T), cable=0.9, step=16))
    k.lights += [(*b, 121, 1), (*m, 121, 1)]
    for q, e in ((b - d * 250, P(42.30779, -83.07134)), (m + d * 250, P(42.31795, -83.07825))):
        deck(k, [(*q, 36), (*e, k.ground(*e) + 9)], 16, 2.4, T, piers=38)
    a, b = P(42.2850, -83.0941), P(42.2901, -83.1017)
    d, L, turn = along(a, b)
    e0, e1 = np.array(a) - d * 340, np.array(b) + d * 340
    deck(k, [(*e0, 40), (*a, 47), (*b, 47), (*e1, 40)], 37, 3, WHITE, piers=75, skip=[(*at_m(a, b, L / 2), L / 2 - 20)])
    for t in (a, b):
        pylon(k, t, turn, 220, 24, WHITE, "Y", 8, waist=0.6)
        stays(k, t, 214, d, 415, 47, 34, WHITE, n=16, low=0.62, back=320, thick=0.6)


def ind(k):
    # The Soldiers' and Sailors' Monument: an obelisk of limestone, 87 m, its
    # Victory on top.
    c = k.xy(39.76850, -86.15807)
    g = k.ground(*c)
    L = (214, 204, 184)
    s = k.s
    for z0, z1, r in ((0, 1.2, 24), (1.2, 4.5, 15), (4.5, 9, 9.5)):
        s.lathe([(r, g + z0), (r * 0.96, g + z1)], L, FLOOD, c, 16)
    s.loft([ring_at(rect(w, w), g + z, c, 0) for z, w in ((9, 11), (16, 9.6), (17, 8), (66, 5.6), (67, 8.4), (71, 8.4), (71.5, 4.6), (76, 3.6))], FLOOD, L)
    s.lathe([(1.4, g + 76), (1.5, g + 80), (0.9, g + 84), (0.7, g + 86), (0.1, g + 87)], (120, 140, 110), FLOOD, c, 8)
    k.lights.append((*c, g + 60, 0))


def mem(k):
    # The Hernando de Soto Bridge: its two arches, 274 m each.
    P = k.xy
    a, b = P(35.15308, -90.07820), P(35.15309, -90.05863)
    G = (196, 200, 200)
    z = k.ground(*at_m(a, b, 1200)) + 33
    deck(k, ramped(k, a, b, z, 0.3), 28, 3, (170, 168, 160), piers=70, skip=[(*at_m(a, b, 1237), 120), (*at_m(a, b, 1511), 120)])
    p = [at_m(a, b, m) for m in (1100, 1374, 1648)]
    for u, v in zip(p, p[1:]):
        for lo, hi, w in ((0, 50, 2.4), (6, 57, 2.4)):
            arch(k, u, v, z + lo, z + hi, z, 27, G, w=w, h=2.4, n=22, hang=0.6 if lo == 0 else 0.0001, tie=lo == 0)
    # The Frisco, Harahan and Memphis-Arkansas Bridges, down the river.
    for q0, q1, w, c, m0, m1 in ((P(35.13561, -90.08511), P(35.12610, -90.07300), 9, (92, 92, 96), 560, 1440), (P(35.13606, -90.08472), P(35.12670, -90.07280), 12, (104, 104, 106), 580, 1450), (P(35.13264, -90.08230), P(35.12560, -90.07330), 16, (150, 154, 156), 420, 1130)):
        deck(k, ramped(k, q0, q1, z, 0.3), w, 2, c, piers=60, skip=[(*at_m(q0, q1, (m0 + m1) / 2), (m1 - m0) / 2)], cars=w > 13)
        n = 5
        truss(k, at_m(q0, q1, m0), at_m(q0, q1, m1), z, [(i / n / 2, 20 if i % 2 == 0 else 11) for i in range(2 * n + 1)], w, c, step=16)


def mil(k):
    P = k.xy
    # The Hoan Bridge: a steel arch over the harbor's mouth, 183 m.
    a, b = P(43.03260, -87.90120), P(43.00980, -87.89350)
    p0, p1 = P(43.03061, -87.90043), P(43.01705, -87.89652)
    B = (120, 128, 150)
    m0, m1 = at_m(p0, p1, 530), at_m(p0, p1, 713)
    deck(k, [(*p0, 17), (*at_m(p0, p1, 260), 32), (*m0, 38), (*m1, 38), (*at_m(p0, p1, 1050), 32), (*p1, 17)], 32, 3.4, (178, 172, 160), piers=55, skip=[(*at_m(p0, p1, 621), 88)])
    arch(k, m0, m1, 24, 83, 38, 31, (224, 178, 84), w=2.4, h=3.6, n=24, lean=4)
    # The Art Museum by the lake: its glass prow, its white wings out, its
    # mast and the footbridge hung from it.
    c = np.array(P(43.03985, -87.89735))
    g = k.ground(*c) + 2
    W = (238, 238, 236)
    s = k.s
    s.box(-13, -95, g, 13, -12, g + 11, BANDS, W, at=c)
    s.lathe([(17, g), (17, g + 7), (0.6, g + 27)], (150, 176, 190), GLASS, c, 14)
    n = 36
    for sg in (-1, 1):
        for i in range(n):
            u = i / (n - 1)
            y = -17 + 34 * u
            R = 33 * math.sin(math.pi * (0.16 + 0.72 * u)) ** 0.6
            f = [(0, 26 - 5 * abs(u - 0.5)), (0.45, 31), (0.8, 29.5), (1.0, 25)]
            for (x0, z0), (x1, z1) in zip(f, f[1:]):
                s.beam((c[0] + sg * R * x0, c[1] + y, g + z0), (c[0] + sg * R * x1, c[1] + y, g + z1), 0.62, 0.5, W, FLOOD)
    s.beam((c[0] - 16, c[1], g + 4), (c[0] + 20, c[1], g + 60), 1.5, 1.5, W, FLOOD)
    e = np.array(P(43.03900, -87.90020))
    s.beam((c[0] - 14, c[1], g + 6), (*e, g + 8), 5, 1.2, W)
    for i in range(9):
        u = (i + 1) / 9.5
        s.beam((c[0] - 14 + 34 * (0.35 + 0.65 * u), c[1], g + 4 + 56 * (0.35 + 0.65 * u)), (*(np.array((c[0] - 14, c[1])) * (1 - u) + e * u), g + 6.5), 0.22, 0.22, W)


def mpls(k):
    # The Stone Arch Bridge, bending over the river below the falls.
    P = k.xy
    S = (186, 172, 148)
    a, m, b = P(44.98060, -93.25330), P(44.98085, -93.25600), P(44.97930, -93.25060)
    a0, a1, a2 = P(44.98235, -93.25705), P(44.97995, -93.25195), P(44.97905, -93.25085)
    z = k.ground(*P(44.9808, -93.2540)) + 21
    arches(k, a0, a1, z, 9, 19, S, thick=2.4, low=z - 27)
    arches(k, a1, a2, z, 9, 5, S, thick=2.4, low=z - 27)
    # The Third Avenue Bridge.
    a, b = P(44.98197, -93.26211), P(44.98476, -93.25608)
    arches(k, a, b, z + 5, 25, 7, (206, 200, 188), thick=2, low=z - 14)
    k.cars.append((*a, z + 6, *b, z + 6, 22))


def nola(k):
    # The Crescent City Connection: two cantilevers of steel side by side,
    # 480 m between their towers.
    P = k.xy
    G = (136, 140, 144)
    for a, b, lat in ((P(29.93890, -90.05109), P(29.93863, -90.06452), 0), (P(29.93779, -90.05115), P(29.93772, -90.06450), 1)):
        m0, m1 = 385, 865
        deck(k, ramped(k, a, b, 50, 0.22), 26 if lat else 17, 3, G, piers=60, skip=[(*at_m(a, b, (m0 + m1) / 2), 420)])
        truss(k, at_m(a, b, m0 - 180), at_m(a, b, m1 + 180), 50, [(0, 5), (0.214, 56), (0.36, 16), (0.5, 13), (0.64, 16), (0.786, 56), (1, 5)], 26 if lat else 17, G, step=18, w=1.4)
        for m in (m0, m1):
            t = along(a, b)[2]
            for sg in (-1, 1):
                q = at_m(a, b, m)
                w = 12 if lat else 8
                k.s.loft([ring_at(rect(8, 7), z, (q[0] - sg * w * math.sin(t), q[1] + sg * w * math.cos(t)), t) for z in (-3, 47)], PLAIN, CONCRETE)


    # St. Louis Cathedral, on Jackson Square: white, three slate spires.
    c = np.array(P(29.95800, -90.06376))
    t = math.radians(-47)
    f, e = np.array((math.cos(t), math.sin(t))), np.array((-math.sin(t), math.cos(t)))
    W, SL, g = (226, 220, 206), (92, 98, 106), k.ground(*c)
    k.s.loft([ring_at(rect(46, 21), g + z, c, t) for z in (0, 15)], HOMES, W)
    k.s.loft([ring_at(rect(46, w), g + z, c, t) for z, w in ((15, 21), (22, 0.5))], PLAIN, SL)
    for y, w, z0, z1, tip in ((0, 7.5, 22, 30, 52), (-9.5, 5.5, 18, 24, 41), (9.5, 5.5, 18, 24, 41)):
        q = c + f * 21 + e * y
        k.s.loft([ring_at(rect(w, w), g + z, q, t) for z in (0, z1)], FLOOD, W)
        k.s.lathe([(w * 0.52, g + z1), (w * 0.3, g + z1 + 4), (0.1, g + tip)], SL, FLOOD, q, 8)


def okc(k):
    # The Skydance Bridge: its two feathers over the interstate, 60 m.
    c = np.array(k.xy(35.45765, -97.51745))
    g = k.ground(*c)
    for sg in (-1, 1):
        n = 13
        f = lambda u: (c[0] + sg * (4 + 13 * math.sin(u * 2.2)), c[1] + sg * 6 * u, g + 4 + 56 * u)
        for i in range(n):
            k.s.beam(f(i / n), f((i + 1) / n), 2.2 - 1.6 * i / n, 5 - 4 * i / n, (214, 214, 210), FLOOD)
    k.s.beam((c[0], c[1] - 58, g + 7), (c[0], c[1] + 58, g + 7), 6, 1.6, (190, 190, 188))


def phi(k):
    # The Benjamin Franklin Bridge: 533 m between towers of 117 m.
    P = k.xy
    B = (116, 146, 172)
    e, w = np.array(P(39.95190, -75.12851)), np.array(P(39.95404, -75.14072))
    d = (w - e) / np.linalg.norm(w - e)
    c = np.array(at_m(e, w, 512))
    a, b = c - d * 266.5, c + d * 266.5
    k.cross(suspension(k.s, a - d * 218, a, b, b + d * 218, 44, 36, 36, 117, 60, 39, 8, B, steel_tower(117, 17, B), cable=1.1, step=16))
    k.lights += [(*a, 120, 1), (*b, 120, 1)]
    for q, r in ((a - d * 218, a - d * 640), (b + d * 218, b + d * 520)):
        k.s.loft([ring_at(rect(16, 46), z, q, along(e, w)[2]) for z in (-2, 48)], FLOOD, (190, 184, 172))
        deck(k, [(*q, 36), (*r, k.ground(*r) + 7)], 38, 3, B, piers=40)


def pdx(k):
    P = k.xy
    G = (92, 116, 104)
    # The Hawthorne Bridge (trusses, two lift towers), the Steel Bridge.
    a, b = P(45.51388, -122.67346), P(45.51255, -122.66829)
    deck(k, [(*a, 13), (*b, 13)], 22, 2, G, piers=None)
    for m0, m1 in ((18, 92), (92, 166), (166, 240), (240, 314), (314, 388)):
        truss(k, at_m(a, b, m0), at_m(a, b, m1), 13, [(0, 8), (0.3, 12), (0.7, 12), (1, 8)], 22, G, step=9, w=0.9)
        k.s.loft([ring_at(rect(5, 26), z, at_m(a, b, m0), along(a, b)[2]) for z in (-3, 11)], PLAIN, CONCRETE)
    lift(k, at_m(a, b, 92), at_m(a, b, 166), 13, 50, 22, G, w=1.5, cap=(170, 60, 44))
    a, b = P(45.52682, -122.67092), P(45.52827, -122.66778)
    D = (70, 72, 74)
    deck(k, [(*a, 23), (*b, 23)], 21, 2.4, D)
    deck(k, [(*a, 9), (*b, 9)], 14, 2, D, cars=False)
    for m0, m1 in ((14, 104), (112, 177), (185, 273)):
        truss(k, at_m(a, b, m0), at_m(a, b, m1), 9, [(0, 16), (0.2, 25), (0.8, 25), (1, 16)], 21, D, step=12)
        for m in (m0, m1):
            k.s.loft([ring_at(rect(7, 24), z, at_m(a, b, m), along(a, b)[2]) for z in (-3, 8)], PLAIN, CONCRETE)
    lift(k, at_m(a, b, 108), at_m(a, b, 181), 23, 72, 21, D, w=2)
    # The Fremont: a tied arch, 383 m, its crown 116 m up.
    a, b = P(45.53660, -122.68455), P(45.54115, -122.67905)
    deck(k, [(*at_m(a, b, -160), 24), (*at_m(a, b, 60), 53), (*at_m(a, b, 600), 53), (*at_m(a, b, 800), 26)], 24, 4, (150, 160, 158), piers=70, skip=[(*at_m(a, b, 300), 215)])
    arch(k, at_m(a, b, 108), at_m(a, b, 491), 22, 114, 53, 24, (150, 160, 158), w=2, h=3.4, n=30)
    # The Broadway's red trusses, and the Tilikum's white cables.
    a, b = P(45.53216, -122.67379), P(45.53313, -122.67207)
    R = (156, 52, 44)
    a, b = at_m(a, b, -130), at_m(a, b, 170 + 130)
    deck(k, [(*a, 24), (*b, 24)], 20, 2, R, piers=None)
    for i in range(4):
        L = along(a, b)[1] / 4
        truss(k, at_m(a, b, L * i), at_m(a, b, L * (i + 1)), 24, [(0, 7), (0.3, 17), (0.7, 17), (1, 7)], 20, R, step=11)
        k.s.loft([ring_at(rect(8, 24), z, at_m(a, b, L * i), along(a, b)[2]) for z in (-3, 22)], PLAIN, CONCRETE)
    a, b = P(45.50319, -122.66949), P(45.50641, -122.66456)
    d, L, turn = along(a, b)
    deck(k, [(*a, 12), (*at_m(a, b, L / 2), 25), (*b, 12)], 23, 2, WHITE)
    for m in (L / 2 - 119, L / 2 + 119):
        t = at_m(a, b, m)
        pylon(k, t, turn, 55, 13, WHITE, "H", 3.4)
        stays(k, t, 54, d, 108, 22, 20, WHITE, n=10, low=0.5, top_half=11, thick=0.4)


def sac(k):
    # The Tower Bridge: gold, two towers of 49 m, the middle 64 m going up.
    P = k.xy
    Y = (198, 162, 92)
    a, b = P(38.58093, -121.50970), P(38.58030, -121.50731)
    g = k.ground(*at_m(a, b, 110))
    z = g + 11
    d, L, turn = along(a, b)
    deck(k, [(*a, z), (*b, z)], 16, 2, Y)
    for m0, m1, h in ((14, 73, 9), (77, 141, 12), (145, 206, 9)):
        truss(k, at_m(a, b, m0), at_m(a, b, m1), z, [(0, h), (0.5, h + 2), (1, h)], 16, Y, step=8, w=0.9)
        k.s.loft([ring_at(rect(9, 22), zz, at_m(a, b, m0), turn) for zz in (g - 4, z - 2)], PLAIN, CONCRETE)
    for m in (69, 149):
        t = at_m(a, b, m)
        f = lambda y: (t[0] - y * math.sin(turn), t[1] + y * math.cos(turn))
        for sg in (-1, 1):
            k.s.loft([ring_at(rect(8, 4.4), zz, f(sg * 9), turn) for zz in (g - 3, g + 47)], FLOOD, Y)
        k.s.loft([ring_at(rect(8.6, 22), zz, t, turn) for zz in (g + 36, g + 49)], FLOOD, Y)
        k.s.loft([ring_at(rect(6, 14), zz, t, turn) for zz in (g + 49, g + 53)], FLOOD, Y)
        k.lights.append((*t, g + 55, 1))


CITIES = {
    "atl": {
        "name": "Atlanta", "at": (33.7600, -84.3870), "near": 5200, "mid": (400, 1200), "far": 60000, "colors": BRICK, "wooded": 0.95, "beacon": 180, "crowns": 130,
        "as": {"Mercedes-Benz Stadium": {"height": 82, "roof_shape": "dome", "roof_height": 26, "roof_color": "#c9cdd0", "facade_color": "#8d9aa4"}, "State Farm Arena": {"roof_shape": "dome", "roof_height": 14, "height": 42, "roof_color": "#c8c8c4"}},
        "faces": {"Bank of America Plaza": (PIERS, (150, 104, 88)), "The Westin Peachtree Plaza, Atlanta": (GLASS, (92, 110, 122)), "191 Peachtree Tower": (PIERS, (204, 186, 170)), "Truist Plaza Building": (GLASS, (104, 118, 130)), "One Atlantic Center": (PIERS, (208, 180, 160))},
        "crown": {"Bank of America Plaza": 285},
        "shots": [
            # (Over the parkway from the east, the skyline whole.)
            fly((33.7600, -84.3880, 105), 86, 1750, 130, 46, slide=-3),
            # (Down over Piedmont Park: midtown, downtown behind it.)
            fly((33.7780, -84.3860, 90), 32, 2300, 250, 44),
        ],
    },
    "bos": {
        "name": "Boston", "at": (42.3560, -71.0620), "sea": True, "near": 5200, "mid": (-300, 300), "far": 60000, "colors": BRICK, "low": 10, "wooded": 0.7, "build": bos, "clear": [(42.36957, -71.06404, 25), (42.36801, -71.06226, 25)], "beacon": 170,
        "faces": {"200 Clarendon": (GLASS, (124, 152, 172)), "Prudential Tower": (PIERS, (150, 158, 164)), "Four Seasons Hotel One Dalton": (GLASS, (128, 148, 160)), "Custom House Tower": (PIERS, (200, 194, 182)), "One International Place": (PUNCHED, (176, 146, 130)), "Federal Reserve Bank of Boston": (BANDS, (196, 200, 202))},
        "shots": [
            # (Over the Charles to the Back Bay.)
            fly((42.3485, -71.0775, 95), 336, 1480, 130, 52),
            # (Down over the Zakim Bridge, by the Garden, to downtown.)
            fly((42.3600, -71.0590, 60), 335, 1750, 175, 50),
        ],
    },
    "bkn": {
        "name": "Brooklyn", "at": (40.6950, -73.9850), "sea": True, "near": 7000, "mid": (-600, 1500), "far": 60000, "colors": BRICK, "low": 11, "build": ny_bridges, "crowns": 190, "least": 3.4,
        "gone": ["2 World Trade Center", "Saint Peter's Lutheran Church", "The Torch"],
        "faces": {"Empire State Building": (PIERS, (196, 186, 168)), "Chrysler Building": (PIERS, (206, 204, 198)), "One World Trade Center": (GLASS, (128, 154, 176)), "432 Park Avenue": (PUNCHED, (218, 216, 210)), "The Brooklyn Tower": (PIERS, (84, 74, 66)), "Barclays Center": (BANDS, (124, 84, 62))},
        "crown": {"Empire State Building": 320, "Chrysler Building": 255},
        "shots": [
            # (Over the East River to the two bridges and Brooklyn.)
            fly((40.7015, -73.9890, 45), 283, 1150, 135, 54, closer=90, slide=-7),
            # (In over Prospect Heights: downtown Brooklyn, Manhattan behind.)
            fly((40.6920, -73.9840, 130), 148, 2300, 250, 44),
        ],
    },
    "cha": {
        "name": "Charlotte", "at": (35.2270, -80.8430), "near": 4200, "far": 60000, "colors": BRICK, "wooded": 0.95, "beacon": 180, "crowns": 110,
        "faces": {"Bank of America": (PIERS, (196, 176, 160)), "550 South Tryon": (GLASS, (140, 158, 168)), "Truist Center": (GLASS, (118, 128, 132)), "Bank of America Tower": (GLASS, (128, 152, 166)), "301 South College": (PIERS, (190, 170, 154))},
        "crown": {"Bank of America": 225},
        "shots": [
            # (Over the stadium to uptown.)
            fly((35.2262, -80.8468, 60), 242, 1500, 270, 52),
            fly((35.2262, -80.8440, 95), 122, 1550, 150, 46),
        ],
    },
    "chi": {
        "name": "Chicago", "at": (41.8830, -87.6280), "near": 6600, "mid": (900, 600), "far": 70000, "colors": {**STONE, "low": BRICK["low"]}, "low": 9, "wooded": 0.7, "beacon": 230, "crowns": 170,
        "faces": {"Willis Tower": (GLASS, (44, 46, 50)), "875 N Michigan": (GLASS, (48, 48, 50)), "Aon Center": (PIERS, (220, 218, 212)), "Trump International Hotel & Tower Chicago": (GLASS, (150, 168, 178)), "Two Prudential Plaza": (PIERS, (176, 172, 166)), "311 South Wacker Drive": (PIERS, (198, 168, 152)), "Lake Point Tower": (GLASS, (70, 62, 54))},
        "shots": [
            # (In off the lake.)
            fly((41.8835, -87.6230, 165), 88, 2700, 210, 50, closer=220),
            # (Down the shore from the north.)
            fly((41.8920, -87.6250, 190), 12, 2500, 330, 48, closer=180),
        ],
    },
    "cle": {
        "name": "Cleveland", "at": (41.4990, -81.6940), "near": 4400, "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.8, "build": cle, "over": True, "beacon": 180, "crowns": 100,
        "open": ["Huntington Bank Field"],
        "faces": {"Key Tower": (PIERS, (186, 170, 156)), "Terminal Tower": (PIERS, (204, 192, 168)), "200 Public Square": (PUNCHED, (170, 128, 112)), "Sherwin-Williams Tower": (GLASS, (124, 148, 162)), "Rock and Roll Hall of Fame": (GLASS, (150, 170, 180))},
        "crown": {"Terminal Tower": 170, "Key Tower": 250},
        "shots": [
            # (In off Lake Erie, over the stadium and the Hall of Fame.)
            fly((41.5000, -81.6945, 80), 340, 1900, 170, 48),
            # (Up the Cuyahoga, over the Detroit-Superior Bridge.)
            fly((41.4968, -81.6975, 55), 268, 1350, 125, 54, slide=6),
        ],
    },
    "dal": {
        "name": "Dallas", "at": (32.7810, -96.7980), "near": 5000, "mid": (-900, 0), "far": 60000, "dry": ["Trinity River Floodway"], "colors": SAND, "wooded": 0.8, "build": dal, "beacon": 170, "crowns": 120,
        "faces": {"Bank of America Plaza": (GLASS, (74, 92, 96)), "Fountain Place": (GLASS, (92, 132, 130)), "Renaissance Tower": (GLASS, (96, 110, 124)), "Comerica Bank": (PIERS, (186, 172, 156)), "Reunion Tower": (GLASS, (120, 124, 130)), "Chase Tower": (GLASS, (116, 130, 140))},
        "shots": [
            # (Over the Trinity: the Margaret Hunt Hill Bridge, downtown behind.)
            fly((32.7806, -96.8080, 75), 272, 2500, 120, 40),
            # (Round Reunion Tower.)
            fly((32.7805, -96.8000, 110), 226, 1750, 190, 46),
        ],
    },
    "det": {
        "name": "Detroit", "at": (42.3310, -83.0460), "near": 5400, "mid": (-1200, -900), "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.7, "build": det, "over": True, "beacon": 170, "crowns": 100,
        "nodeck": [(42.3122, -83.0742, 250)], "clear": [(42.3145, -83.0757, 40), (42.3099, -83.0727, 40), (42.2901, -83.1017, 50), (42.2850, -83.0941, 50)],
        "faces": {"Renaissance Center": (GLASS, (84, 100, 112)), "Guardian Building": (PIERS, (176, 104, 74)), "Hudson's Detroit": (GLASS, (150, 162, 168)), "Ally Detroit Center": (PIERS, (196, 188, 178)), "Greater Penobscot Building (1928)": (PIERS, (196, 188, 170))},
        "shots": [
            # (Over the river from the Windsor side.)
            fly((42.3305, -83.0450, 85), 158, 1700, 110, 50),
            # (Up the river: the Ambassador Bridge, the city beyond.)
            fly((42.3160, -83.0680, 60), 234, 1700, 135, 46),
        ],
    },
    "hou": {
        "name": "Houston", "at": (29.7590, -95.3680), "near": 5000, "far": 60000, "colors": SAND, "wooded": 0.95, "beacon": 200, "crowns": 130,
        "faces": {"JPMorgan Chase Tower": (GLASS, (134, 142, 148)), "Wells Fargo Plaza": (GLASS, (74, 104, 116)), "Heritage Plaza": (GLASS, (84, 104, 116)), "Bank of America Tower": (GLASS, (128, 150, 164)), "609 Main": (GLASS, (134, 156, 168)), "Pennzoil Place": (GLASS, (64, 56, 52)), "One Shell Plaza": (PIERS, (214, 206, 190)), "TC Energy Center": (PIERS, (176, 118, 100))},
        "as": {"Daikin Park": {"roof_shape": "round", "height": 58, "roof_height": 22, "roof_color": "#b9bfc0"}},
        "shots": [
            # (Over Buffalo Bayou.)
            fly((29.7585, -95.3670, 130), 283, 2200, 150, 44),
            # (Over the ballpark and the arena.)
            fly((29.7570, -95.3650, 120), 118, 1750, 210, 46),
        ],
    },
    "ind": {
        "name": "Indianapolis", "at": (39.7685, -86.1580), "near": 4200, "far": 60000, "colors": BRICK, "wooded": 0.85, "build": ind, "beacon": 150, "crowns": 100,
        "gone": ["Soldiers' and Sailors' Monument", "Soldiers and Sailors Monument"],
        "as": {"Lucas Oil Stadium": {"height": 78, "roof_shape": "gabled", "roof_height": 26, "roof_color": "#9aa4a6", "facade_color": "#a5674e"}},
        "faces": {"Salesforce Tower": (PIERS, (204, 196, 182)), "One America Building": (PIERS, (196, 188, 172)), "Regions Tower": (GLASS, (108, 124, 132)), "Lucas Oil Stadium": (PUNCHED, (166, 106, 80))},
        "shots": [
            # (Round Monument Circle.)
            fly((39.7688, -86.1581, 38), 176, 470, 105, 56, closer=40, swing=10),
            # (In over the stadium.)
            fly((39.7685, -86.1585, 75), 212, 2000, 190, 42),
        ],
    },
    "la": {
        "name": "Los Angeles", "at": (34.0500, -118.2530), "near": 7400, "mid": (-1700, 3000), "far": 90000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": SUNNY, "low": 6, "wooded": 0.6, "wild": 0.7, "beacon": 200, "crowns": 150, "sky": {"clear": 1.6},
        "faces": {"Wilshire Grand Building": (GLASS, (132, 152, 164)), "U.S. Bank Tower": (PIERS, (206, 202, 194)), "Aon Center": (PIERS, (64, 60, 58)), "Gas Company Tower": (GLASS, (92, 104, 122)), "Griffith Observatory": (FLOOD, (230, 224, 210)), "City National Tower": (GLASS, (52, 56, 60)), "Bank of America": (PIERS, (180, 174, 166))},
        "as": {"Crypto.com Arena": {"roof_shape": "dome", "roof_height": 12, "height": 46, "roof_color": "#c4c8ca"}, "Griffith Observatory": {"height": 12}},
        "build": lambda k: griffith(k),
        "shots": [
            # (Downtown, the San Gabriels behind.)
            fly((34.0500, -118.2560, 150), 222, 3900, 230, 34, closer=200),
            # (Over Griffith Observatory, the city to the horizon.)
            {"ms": 4500, "from": (34.1232, -118.3035, 400), "to": (34.1226, -118.3030, 380), "look": (34.1050, -118.2900, 130), "lookTo": (34.1050, -118.2894, 136), "fov": 46},
        ],
    },
    "mem": {
        "name": "Memphis", "at": (35.1470, -90.0530), "near": 4600, "mid": (-900, 0), "far": 60000, "colors": BRICK, "wooded": 0.95, "build": mem, "beacon": 110, "crowns": 90,
        "as": {"Memphis Pyramid": {"height": 98, "roof_shape": "pyramidal", "roof_height": 98, "roof_color": "#a9b3ba"}, "FedExForum": {"roof_shape": "dome", "height": 34, "roof_height": 12, "roof_color": "#b8bcbe"}},
        "faces": {"One Commerce Square": (PIERS, (196, 186, 170)), "Raymond James Tower": (PIERS, (190, 176, 164))},
        "shots": [
            # (Over the Mississippi: the bridge, the Pyramid, downtown.)
            fly((35.1527, -90.0610, 30), 243, 1250, 125, 56, closer=100, slide=2),
            # (Over the Pyramid to downtown.)
            fly((35.1490, -90.0530, 45), 350, 1500, 175, 54, slide=-6),
        ],
    },
    "mia": {
        "name": "Miami", "at": (25.7750, -80.1900), "sea": True, "near": 7000, "mid": (2800, 200), "far": 60000, "colors": SUNNY, "low": 7, "wooded": 0.8, "beacon": 190, "crowns": 150,
        "faces": {"Freedom Tower at Miami Dade College": (PIERS, (226, 196, 140)), "Southeast Financial Center": (PIERS, (206, 206, 202)), "One Thousand Museum": (PIERS, (226, 226, 222)), "Miami Tower": (BANDS, (210, 214, 216)), "Panorama Tower": (BANDS, (226, 228, 228)), "Kaseya Center": (PLAIN, (226, 226, 222))},
        "as": {"Kaseya Center": {"roof_shape": "dome", "height": 42, "roof_height": 14, "roof_color": "#e4e4e0"}},
        "shots": [
            # (In off Biscayne Bay.)
            fly((25.7755, -80.1890, 95), 72, 2700, 150, 48, closer=220),
            # (Over the ocean: South Beach, the skyline across the bay.)
            fly((25.7805, -80.1350, 0), 104, 1500, 175, 50, closer=160),
        ],
    },
    "mil": {
        "name": "Milwaukee", "at": (43.0390, -87.9060), "near": 4600, "mid": (500, 0), "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.8, "build": mil, "over": True, "beacon": 150, "crowns": 100,
        "faces": {"U.S. Bank Center": (PIERS, (222, 220, 212)), "Northwestern Mutual Tower and Commons": (GLASS, (126, 152, 164)), "Milwaukee City Hall": (PIERS, (170, 110, 84)), "100 East Wisconsin": (PIERS, (204, 190, 172))},
        "shots": [
            # (In off Lake Michigan, over the Art Museum.)
            fly((43.0400, -87.9020, 45), 102, 1050, 120, 52, closer=100, swing=5),
            # (Over the harbor: the Hoan Bridge, downtown behind.)
            fly((43.0300, -87.9010, 50), 136, 1500, 140, 50),
        ],
    },
    "min": {
        "name": "Minneapolis", "at": (44.9770, -93.2690), "near": 4600, "mid": (500, 0), "far": 60000, "colors": BRICK, "wooded": 0.9, "build": mpls, "beacon": 170, "crowns": 110,
        "as": {"US Bank Stadium": {"height": 82, "roof_shape": "gabled", "roof_height": 40, "roof_color": "#5a6066", "facade_color": "#5c646c"}},
        "faces": {"IDS Center": (GLASS, (92, 118, 138)), "Capella Tower": (PIERS, (206, 200, 188)), "Wells Fargo Center": (PIERS, (212, 186, 152)), "US Bank Stadium": (GLASS, (84, 96, 106)), "33 South Sixth": (PIERS, (170, 150, 136))},
        "crown": {"Wells Fargo Center": 200},
        "shots": [
            # (Up the Mississippi over the Stone Arch Bridge.)
            fly((44.9790, -93.2640, 70), 72, 1700, 125, 50),
            fly((44.9765, -93.2690, 100), 128, 1750, 170, 46),
        ],
    },
    "nola": {
        "gone": ["Cathedral-Basilica of Saint Louis King of France"],
        "name": "New Orleans", "at": (29.9510, -90.0720), "sea": True, "near": 4800, "mid": (500, 0), "far": 60000, "colors": {**SUNNY, "low": [*SUNNY["low"], (170, 104, 84), (196, 146, 112), (164, 176, 164)]}, "low": 9, "wooded": 0.9, "build": nola, "beacon": 150, "crowns": 100,
        "as": {"Caesars Superdome": {"height": 77, "roof_shape": "dome", "roof_height": 32, "roof_color": "#d8d6cc", "facade_color": "#b09a72"}, "Smoothie King Center": {"height": 40, "roof_shape": "dome", "roof_height": 10, "roof_color": "#b9c2c6"}},
        "faces": {"Caesars Superdome": (BANDS, (182, 154, 108)), "Hancock Whitney Center": (PIERS, (222, 218, 206)), "Place St. Charles": (PIERS, (196, 172, 156))},
        "shots": [
            # (Over the river to Jackson Square and the French Quarter.)
            fly((29.9579, -90.0635, 20), 139, 360, 74, 58, closer=40, swing=9),
            # (Over the Superdome: downtown, the river's bend behind.)
            fly((29.9500, -90.0745, 40), 296, 1550, 210, 48),
        ],
    },
    "okc": {
        "name": "Oklahoma City", "at": (35.4690, -97.5170), "near": 4200, "far": 60000, "colors": BRICK, "wooded": 0.7, "build": okc, "beacon": 130, "crowns": 100, "clear": [(35.45765, -97.51745, 30)],
        "faces": {"Devon Energy Center": (GLASS, (112, 138, 152)), "First National Center": (PIERS, (206, 196, 176)), "Bank of Oklahoma Plaza": (PIERS, (180, 160, 144)), "Paycom Center": (BANDS, (190, 196, 200))},
        "shots": [
            # (Up over Scissortail Park and the Skydance Bridge.)
            fly((35.4670, -97.5178, 85), 182, 1650, 135, 48),
            # (Over Bricktown, the arena on the left.)
            fly((35.4672, -97.5165, 80), 112, 1500, 165, 46),
        ],
    },
    "orl": {
        "name": "Orlando", "at": (28.5410, -81.3790), "near": 4200, "far": 60000, "colors": SUNNY, "low": 7, "wooded": 0.98, "beacon": 120, "crowns": 80,
        "as": {"Kia Center": {"roof_shape": "dome", "height": 40, "roof_height": 10, "roof_color": "#ccd2d4"}},
        "shots": [
            # (Over Lake Eola.)
            fly((28.5425, -81.3775, 40), 78, 1150, 130, 50, swing=6),
            fly((28.5415, -81.3795, 50), 240, 1500, 165, 46),
        ],
    },
    "phi": {
        "name": "Philadelphia", "at": (39.9520, -75.1650), "sea": True, "near": 5200, "mid": (600, 200), "far": 60000, "colors": BRICK, "low": 10, "wooded": 0.8, "build": phi, "beacon": 200, "crowns": 130,
        "clear": [(39.9309, -75.1233, 60)],
        "faces": {"Comcast Technology Center": (GLASS, (140, 156, 164)), "Comcast Center": (GLASS, (132, 150, 160)), "One Liberty Place": (GLASS, (88, 104, 122)), "Two Liberty Place": (GLASS, (92, 108, 124)), "Philadelphia City Hall": (PIERS, (196, 188, 170)), "Philadelphia Museum of Art": (PIERS, (218, 190, 142))},
        "shots": [
            # (Over the Delaware: the Benjamin Franklin Bridge, Center City.)
            fly((39.9530, -75.1480, 85), 77, 2350, 150, 48, slide=-7),
            # (Down the Parkway over the art museum.)
            fly((39.9560, -75.1690, 85), 311, 2000, 150, 44),
        ],
    },
    "phx": {
        "name": "Phoenix", "at": (33.4490, -112.0740), "near": 5200, "mid": (0, 300), "far": 90000, "farShape": 1024, "farPoints": 225, "colors": SAND, "low": 5, "wooded": 0.3, "beacon": 105, "crowns": 80, "sky": {"clear": 2.6},
        "as": {"Chase Field": {"height": 60, "roof_shape": "round", "roof_height": 18, "roof_color": "#b4b8b6", "facade_color": "#9c6a52"}},
        "shots": [
            # (Over the ballpark: downtown, the mountains to the north.)
            fly((33.4500, -112.0720, 60), 160, 2500, 170, 36, closer=160),
            # (From the north, South Mountain behind.)
            fly((33.4500, -112.0740, 50), 14, 2300, 165, 36),
        ],
    },
    "pdx": {
        "name": "Portland", "at": (45.5180, -122.6740), "near": 5200, "mid": (0, 700), "far": 100000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": BRICK, "low": 7, "wooded": 0.98, "build": pdx, "over": True, "beacon": 140, "crowns": 100, "sky": {"clear": 2.4},
        "faces": {"US Bancorp Tower": (GLASS, (206, 160, 142)), "Wells Fargo Center": (PIERS, (222, 218, 210)), "KOIN Tower": (PIERS, (176, 112, 84)), "Fox Tower": (GLASS, (120, 130, 136))},
        "as": {"Moda Center": {"roof_shape": "dome", "height": 38, "roof_height": 12, "roof_color": "#b8bec0"}},
        "shots": [
            # (Off the West Hills: downtown, Mount Hood behind.)
            fly((45.5185, -122.6765, 130), 281.5, 2950, 335, 25, closer=150, swing=0.6),
            # (Up the Willamette over its bridges.)
            fly((45.5225, -122.6715, 20), 174, 1900, 175, 52, slide=-3),
        ],
    },
    "sac": {
        "as": {"California State Capitol": {"roof_color": "#d2cfc4", "facade_color": "#e6e4dc"}},
        "name": "Sacramento", "at": (38.5790, -121.4970), "near": 4200, "far": 90000, "colors": SUNNY, "low": 6, "wooded": 0.98, "build": sac, "beacon": 110, "crowns": 90,
        "faces": {"California State Capitol": (PIERS, (232, 228, 216)), "Golden 1 Center": (PLAIN, (206, 206, 200))},
        "shots": [
            # (Over the river: the Tower Bridge, the Capitol down its mall.)
            fly((38.5803, -121.5058, 18), 238, 720, 80, 54, closer=80, swing=5, slide=-6),
            # (Round the Capitol.)
            fly((38.5767, -121.4940, 25), 264, 440, 105, 52, closer=40, swing=6),
        ],
    },
    "sat": {
        "name": "San Antonio", "at": (29.4240, -98.4900), "near": 4200, "far": 60000, "colors": SAND, "low": 6, "wooded": 0.85, "beacon": 120, "crowns": 80,
        "as": {"Alamodome": {"height": 44, "roof_shape": "gabled", "roof_height": 10, "roof_color": "#c6cac8"}},
        "faces": {"Tower Life Building": (PIERS, (180, 124, 96)), "Frost Tower": (GLASS, (124, 150, 162)), "Tower of the Americas": (PLAIN, (206, 200, 188)), "Weston Centre": (PIERS, (206, 186, 162))},
        "shots": [
            # (By the Tower of the Americas to downtown.)
            fly((29.4230, -98.4875, 95), 134, 1500, 190, 50),
            # (Down from the north, over the river.)
            fly((29.4240, -98.4895, 45), 338, 1250, 150, 48),
        ],
    },
    "slc": {
        "name": "Salt Lake City", "at": (40.7650, -111.8910), "near": 5200, "mid": (0, 300), "far": 90000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": BRICK, "low": 6, "wooded": 0.8, "beacon": 120, "crowns": 90, "sky": {"clear": 2.6},
        "faces": {"Utah State Capitol Building": (PIERS, (222, 220, 212)), "Salt Lake Temple": (FLOOD, (218, 214, 204)), "Wells Fargo Center": (PIERS, (196, 184, 170))},
        "shots": [
            # (Downtown, the Wasatch over it.)
            fly((40.7650, -111.8900, 130), 262, 3900, 165, 27, closer=200),
            # (Down off Capitol Hill, the Temple beyond.)
            fly((40.7735, -111.8895, 60), 14, 1050, 230, 50, closer=80, swing=6),
        ],
    },
    "tor": {
        "name": "Toronto", "at": (43.6450, -79.3830), "near": 5400, "mid": (0, 300), "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.85, "beacon": 190, "crowns": 150,
        "faces": {"CN Tower": (PLAIN, (196, 192, 184)), "Rogers Centre": (BANDS, (206, 206, 200)), "First Canadian Place": (PIERS, (228, 226, 222)), "Scotia Plaza": (PIERS, (150, 74, 62)), "TD Terrace": (GLASS, (130, 150, 162))},
        "shots": [
            # (In off Lake Ontario, over the islands.)
            fly((43.6440, -79.3835, 165), 170, 2700, 165, 48, closer=200),
            # (Round the CN Tower.)
            fly((43.6440, -79.3850, 190), 214, 1500, 250, 56, swing=7),
        ],
    },
    "was": {
        "as": {"United States Capitol": {"roof_color": "#dcdad2", "facade_color": "#e6e4dc"}},
        "name": "Washington", "at": (38.8890, -77.0300), "sea": True, "near": 5000, "mid": (-200, 0), "far": 60000, "colors": STONE, "low": 11, "wooded": 0.95, "crowns": 200, "beacon": 170,
        "faces": {"United States Capitol": (PIERS, (232, 230, 222)), "Lincoln Memorial": (FLOOD, (232, 230, 222)), "Washington Monument": (FLOOD, (226, 222, 212)), "White House": (PUNCHED, (236, 236, 232)), "Thomas Jefferson Memorial": (FLOOD, (232, 230, 222))},
        "shots": [
            # (Over the Lincoln Memorial, down the Mall to the Capitol.)
            fly((38.8893, -77.0430, 25), 270.5, 1050, 105, 44, closer=130, swing=0),
            # (Round the Capitol, the Mall behind.)
            fly((38.8898, -77.0110, 35), 118, 620, 125, 54, closer=50, swing=9),
        ],
    },
}


def griffith(k):
    # Griffith Observatory: three domes on a white hall, over the city.
    c = np.array(k.xy(34.11825, -118.30035))
    g = k.ground(*c)
    for x, y, r, d in ((0, 0, 12.8, 9), (-31, -5, 5.5, 8), (31, -5, 5.5, 8)):
        dome(k, (c[0] + x, c[1] + y), g + 6, r, d, r * 0.95, (230, 224, 210), (126, 150, 134), n=20)
