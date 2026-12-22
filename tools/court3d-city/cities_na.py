# THE REST OF NORTH AMERICA'S CITIES, as cities_nba.py has the league's.
import math
import os
import numpy as np
from cities import *
from cities import steel_tower, fly
from cities_nba import GREY, WHITE, CONCRETE, STEEL, SAND, SUNNY, at_m
from solids import *


# A TOWER TO LOOK FROM: its shaft and its pod, by (radius, height).
def lookout(k, at, prof, color, pods=(), n=16):
    g = k.ground(*at)
    k.s.lathe([(r, g + z) for r, z in prof], color, FLOOD, at, n)
    for ring, c, style in pods:
        k.s.lathe([(r, g + z) for r, z in ring], c, style, at, n)


# A WHEEL standing up, `turn` the way it faces along.
def wheel(k, at, r, hub, turn, color, n=40, cars=(210, 214, 218), wide=3.0):
    g = k.ground(*at)
    d, e = np.array((math.cos(turn), math.sin(turn))), np.array((-math.sin(turn), math.cos(turn)))
    f = lambda a, q, o=0.0: (*(np.array(at) + d * q * math.cos(a) + e * o), g + hub + q * math.sin(a))
    for i in range(n):
        a, b = 2 * math.pi * i / n, 2 * math.pi * (i + 1) / n
        for o in (-wide / 2, wide / 2):
            k.s.beam(f(a, r, o), f(b, r, o), r * 0.02, r * 0.02, color, FLOOD)
        if i % 2 == 0:
            k.s.beam(f(a, 1), f(a, r), 0.25, 0.25, color)
            k.s.lathe([(0.1, f(a, r * 1.05)[2] - 2.2), (2.1, f(a, r * 1.05)[2] - 1), (2.1, f(a, r * 1.05)[2] + 1), (0.1, f(a, r * 1.05)[2] + 2.2)], cars, GLASS, f(a, r * 1.05)[:2], 8)
    for o in (-1, 1):
        for q in (-1, 1):
            p = np.array(at) + d * q * r * 0.42 + e * o * r * 0.14
            k.s.beam((*p, g), f(0, 0, o * wide), r * 0.035, r * 0.035, color, FLOOD)


# ANOTHER CITY'S TALL BUILDINGS, out where this one's far ground is (its
# map's: raw/<key>), those over `least` metres.
def skyline(k, key, least, box=None):
    import pyarrow.parquet as pq
    import shapely
    raw = os.environ.get("CITY_RAW", "/tmp/city/raw")
    top = {}
    for q in pq.read_table(f"{raw}/{key}/building_part.parquet", columns=["building_id", "height"]).to_pylist():
        top[q["building_id"]] = max(top.get(q["building_id"], 0), q["height"] or 0)
    tones = [(168, 164, 158), (132, 146, 158), (150, 140, 130), (112, 128, 142), (186, 180, 170), (96, 112, 126)]
    n = 0
    for b in pq.read_table(f"{raw}/{key}/building.parquet", columns=["id", "name", "height", "num_floors", "g"]).to_pylist():
        h = max(b["height"] or (b["num_floors"] or 0) * 3.4, top.get(b["id"], 0))
        if h < least or h > 560:
            continue
        g = shapely.from_wkb(b["g"])
        c = g.centroid
        if box and not (box[0] < c.y < box[2] and box[1] < c.x < box[3]):
            continue
        ring = [k.xy(y, x) for x, y in g.minimum_rotated_rectangle.exterior.coords[:-1]]
        if len(ring) < 4 or shapely.Polygon(ring).area > 9000:
            continue
        ring = list(shapely.geometry.polygon.orient(shapely.Polygon(ring)).exterior.coords)[:-1]
        m = np.mean(ring, 0)
        at = lambda z, s: [(*(m + (np.array(p) - m) * s), z) for p in ring]
        c = tones[n % len(tones)]
        k.s.loft([at(-2, 0.95), at(h * 0.72, 0.95)], GLASS if n % 2 else PIERS, c)
        k.s.loft([at(h * 0.72, 0.72), at(h, 0.6 if h > 200 else 0.72)], GLASS if n % 2 else PIERS, c)
        n += 1
    print("a skyline off", key, n)


def box_at(k, c, turn, w, d, z0, z1, color, style=FLOOD):
    k.s.loft([ring_at(rect(w, d), z, c, turn) for z in (z0, z1)], style, color)


def off(c, turn, x, y):
    return c[0] + x * math.cos(turn) - y * math.sin(turn), c[1] + x * math.sin(turn) + y * math.cos(turn)


# STEEL ARCHES UNDER A ROAD from p to q, a pier between each two.
def under(k, p, q, z, width, n, color, rise, foot, pier=CONCRETE, low=-3.0, w=1.6):
    d, L, turn = along(p, q)
    deck(k, [(*p, z), (*q, z)], width, 1.8, color)
    for i in range(n + 1):
        box_at(k, at_m(p, q, L * i / n), turn, 6, width + 1, low, z - 1.8, pier, PLAIN)
    for i in range(n):
        u, v = at_m(p, q, L * i / n), at_m(p, q, L * (i + 1) / n)
        arch(k, u, v, foot, foot + rise, z - 2, width - 2, color, w=w, h=w * 1.3, n=14, hang=0.7, tie=False)


def buf(k):
    # City Hall: 32 storeys of sandstone and limestone, stepped up to its
    # tiled crown (121 m).
    c = np.array(k.xy(42.88662, -78.87929))
    t = math.radians(-22)
    g = k.ground(*c)
    S = (206, 176, 138)
    for w, d, z in ((88, 62, 22), (74, 52, 50), (44, 40, 96), (34, 31, 106)):
        box_at(k, c, t, d, w, g, g + z, S, PIERS)
    k.s.loft([ring_at(round_rect(26, 26, 7), g + z, c, t) for z in (106, 113)], FLOOD, (214, 170, 108))
    k.s.loft([ring_at(round_rect(w, w, w * 0.27), g + z, c, t) for z, w in ((113, 22), (121, 9))], FLOOD, (176, 142, 92))
    # The Peace Bridge: five arches of steel, and a truss over the canal.
    P = k.xy
    a, b = P(42.90642, -78.90172), P(42.90779, -78.91213)
    G = (108, 132, 124)
    d, L, _ = along(a, b)
    under(k, at_m(a, b, 130), at_m(a, b, L), 24, 15, 5, G, 14, 6)
    deck(k, [(*at_m(a, b, -160), 13), (*at_m(a, b, 0), 23), (*at_m(a, b, 130), 24)], 15, 2, G)
    truss(k, at_m(a, b, 0), at_m(a, b, 125), 24, [(0, 8), (0.25, 19), (0.5, 22), (0.75, 19), (1, 8)], 15, G)
    e = P(42.9082, -78.9155)
    deck(k, [(*b, 24), (*e, k.ground(*e) + 7)], 15, 2, G)


def cgy(k):
    P = k.xy
    # The Calgary Tower: 191 m, its red pod.
    c = P(51.0443, -114.06314)
    R = (178, 62, 48)
    lookout(k, c, [(7.5, 0), (5, 40), (4.6, 150)], (206, 200, 188), [
        ([(4.8, 146), (11, 153), (13, 157), (13, 161)], R, FLOOD), ([(12.4, 161), (12.4, 165)], (70, 84, 96), GLASS),
        ([(13, 165), (10, 169), (3, 174)], R, FLOOD), ([(1.2, 174), (0.8, 184), (0.2, 191)], (220, 220, 216), PLAIN)])
    k.lights.append((*c, k.ground(*c) + 192, 1))
    # The Saddledome: a saddle of concrete hung in a ring.
    c = np.array(P(51.03739, -114.0520))
    g, n, r = k.ground(*c), 32, 67
    z = lambda a, q: 26 + 11 * (q / r) ** 2 * math.cos(2 * (a - 0.35))
    p = lambda a, q, h: (c[0] + q * math.cos(a), c[1] + q * math.sin(a), g + h)
    for i in range(n):
        a, b = 2 * math.pi * i / n, 2 * math.pi * (i + 1) / n
        k.s.quad(p(a, r * 0.86, 0), p(b, r * 0.86, 0), p(b, r, z(b, r)), p(a, r, z(a, r)), PUNCHED, (176, 170, 160))
        k.s.beam(p(a, r, z(a, r)), p(b, r, z(b, r)), 3, 3, (214, 208, 196))
        for q0, q1 in ((0, r / 3), (r / 3, r * 2 / 3), (r * 2 / 3, r)):
            f = [p(a, q0, z(a, q0) + 0.4), p(a, q1, z(a, q1) + 0.4), p(b, q1, z(b, q1) + 0.4), p(b, q0, z(b, q0) + 0.4)]
            k.s.tri(*f[:3], PLAIN, (222, 220, 212))
            if q0:
                k.s.tri(f[0], f[2], f[3], PLAIN, (222, 220, 212))
    # The Peace Bridge: a red helix over the Bow.
    a, b = P(51.05346, -114.07825), P(51.05437, -114.07956)
    d, L, t = along(a, b)
    s = np.array((-d[1], d[0]))
    zz = max(k.ground(*a), k.ground(*b)) + 3
    n, m = 22, 10
    k.s.beam((*a, zz), (*b, zz), 6, 0.6, (150, 146, 140))
    f = lambda u, a_: (*(np.array(a) + d * L * u + s * 4.2 * math.cos(a_)), zz + 2.4 + 3 * math.sin(a_))
    for sg in (-1, 1):
        for i in range(n):
            for j in range(3):
                u0, u1 = i / n, (i + 1) / n
                w = lambda u: sg * 2 * math.pi * (u * 5.5) + j * 2.1
                k.s.beam(f(u0, w(u0)), f(u1, w(u1)), 0.55, 0.55, (206, 40, 38), FLOOD)
    # The Centre Street Bridge.
    a, b = P(51.05178, -114.06259), P(51.05394, -114.06252)
    zz = k.ground(*b) + 3
    arches(k, a, b, max(zz, k.ground(*a) + 10), 17, 7, (206, 200, 186), low=k.ground(*at_m(a, b, 110)) - 3)
    k.cars.append((*a, zz + 1, *b, zz + 1, 17))


def stone_tower(top, half, color, w=9.0):
    # Two shafts of masonry, an arch between them over the road.
    def tower(s, at, turn):
        for sg in (-1, 1):
            q = off(at, turn, 0, sg * (half + w * 0.3))
            s.loft([ring_at(rect(w * 1.35, w), z, q, turn) for z in (-3, top * 0.82)], PIERS, color)
            s.loft([ring_at(rect(w * 1.1, w * 0.85), z, q, turn) for z in (top * 0.82, top * 0.93)], FLOOD, color)
            s.loft([ring_at(rect(a, a), z, q, turn) for z, a in ((top * 0.93, w * 0.8), (top, 0.6))], FLOOD, (120, 128, 128))
        s.loft([ring_at(rect(w * 1.2, 2 * half + w), z, at, turn) for z in (top * 0.68, top * 0.84)], FLOOD, color)
    return tower


def cin(k):
    P = k.xy
    # The John A. Roebling: blue, two towers of sandstone (70 m), 322 m.
    a, b = P(39.09616, -84.51070), P(39.09032, -84.50921)
    c, d = np.array(at_m(a, b, 336)), along(a, b)[0]
    t0, t1 = c - d * 161, c + d * 161
    B = (84, 128, 172)
    k.cross(suspension(k.s, t0 - d * 90, t0, t1, t1 + d * 90, 26, 23, 23, 62, 34, 13, 5, B, stone_tower(70, 6.5, (178, 158, 126)), cable=1.0, step=10, hanger=0.35))
    for q, r in ((t0 - d * 90, P(39.0970, -84.5109)), (t1 + d * 90, P(39.0893, -84.5089))):
        deck(k, [(*q, 23), (*r, k.ground(*r) + 1)], 13, 2, B, piers=30)
    # The Daniel Carter Beard: two arches of yellow, 183 m.
    a, b = P(39.10560, -84.49680), P(39.09930, -84.49240)
    d, L, _ = along(a, b)
    Y = (232, 190, 62)
    deck(k, [(*a, 22), (*b, 22)], 36, 3, Y, piers=None)
    for off_ in (-9.5, 9.5):
        s = np.array((-d[1], d[0])) * off_
        arch(k, np.array(at_m(a, b, L / 2 - 116)) + s, np.array(at_m(a, b, L / 2 + 116)) + s, 9, 63, 23, 16, Y, w=2, h=3, n=24)
    for m in (L / 2 - 116, L / 2 + 116):
        box_at(k, at_m(a, b, m), along(a, b)[2], 7, 40, -3, 19, CONCRETE, PLAIN)
    # The Taylor-Southgate and the Purple People, trusses, up the river; the
    # Clay Wade Bailey, the railway's and the Brent Spence, down it.
    for q0, q1, z, w, c, spans, h in (
            (P(39.09880, -84.50410), P(39.09377, -84.49877), 24, 18, (206, 206, 200), 3, 24),
            (P(39.10045, -84.49957), P(39.09529, -84.49498), 22, 14, (120, 84, 164), 4, 20),
            (P(39.09596, -84.52112), P(39.08873, -84.51858), 24, 16, (150, 158, 160), 3, 26),
            (P(39.09640, -84.52220), P(39.08810, -84.51930), 25, 11, (84, 84, 88), 3, 26)):
        L = along(q0, q1)[1]
        deck(k, [(*q0, z), (*q1, z)], w, 2, c, cars=w > 15)
        for i in range(spans):
            u, v = at_m(q0, q1, L * i / spans), at_m(q0, q1, L * (i + 1) / spans)
            truss(k, u, v, z, [(0, 7), (0.2, h * 0.8), (0.5, h), (0.8, h * 0.8), (1, 7)], w, c, step=13)
            box_at(k, u, along(q0, q1)[2], 6, w + 2, -3, z - 2, CONCRETE, PLAIN)
    a, b = P(39.09504, -84.52254), P(39.08740, -84.52276)
    L = along(a, b)[1]
    for z in (22, 30):
        deck(k, [(*a, z), (*b, z)], 16, 1.6, (128, 134, 130))
    truss(k, a, b, 22, [(0, 9), (0.3, 42), (0.5, 24), (0.7, 42), (1, 9)], 16, (128, 134, 130), step=14, w=1.4)
    for m in (0.3, 0.7):
        box_at(k, at_m(a, b, L * m), along(a, b)[2], 9, 20, -3, 20, CONCRETE, PLAIN)


def edm(k):
    P = k.xy
    # The High Level: 777 m of black truss, its road under the rails.
    a, b = P(53.53290, -113.50950), P(53.52640, -113.51300)
    K = (74, 78, 80)
    z = max(k.ground(*a), k.ground(*b)) + 1
    d, L, t = along(a, b)
    deck(k, [(*a, z), (*b, z)], 12, 1.6, K)
    deck(k, [(*a, z + 8), (*b, z + 8)], 9, 1.2, K, cars=False)
    n = 14
    for i in range(n):
        u, v = at_m(a, b, L * i / n), at_m(a, b, L * (i + 1) / n)
        truss(k, u, v, z, [(0, 8), (1, 8)], 12, K, step=9, w=0.9)
        gg = min(k.ground(*u), 2)
        if i:
            for sg in (-1, 1):
                q = off(u, t, 0, sg * 5)
                k.s.beam((*q, min(k.ground(*u), z - 6) - 3), (*q, z), 2.6, 2.6, K if i % 3 else CONCRETE)
    # The Walterdale: twin arches of steel, 206 m, 54 m over the river.
    a, b = P(53.52957, -113.50084), P(53.52711, -113.50211)
    z = max(k.ground(*a), k.ground(*b), 6) + 1
    L = along(a, b)[1]
    deck(k, [(*a, z), (*b, z)], 28, 2.4, WHITE)
    arch(k, at_m(a, b, L / 2 - 112), at_m(a, b, L / 2 + 112), 0, 52, z, 36, (232, 232, 230), w=2.6, h=3, n=26, lean=6, hang=0.4)


def jax(k):
    P = k.xy
    # The Main Street Bridge: blue, its middle span between two towers.
    a, b = P(30.32429, -81.65852), P(30.31968, -81.65888)
    B = (62, 116, 176)
    d, L, t = along(a, b)
    deck(k, [(*a, 9), (*at_m(a, b, 90), 14), (*at_m(a, b, L - 90), 14), (*b, 9)], 18, 2, B)
    c = L / 2
    for m0, m1 in ((c - 150, c - 58), (c - 56, c + 56), (c + 58, c + 150)):
        truss(k, at_m(a, b, m0), at_m(a, b, m1), 14, [(0, 9), (0.5, 13), (1, 9)], 18, B, step=10, w=1)
        box_at(k, at_m(a, b, m0), t, 7, 22, -3, 12, CONCRETE, PLAIN)
    lift(k, at_m(a, b, c - 57), at_m(a, b, c + 57), 14, 58, 18, B, w=1.8)
    # The Hart Bridge, green, and the Mathews, red: the river's two
    # cantilevers.
    for q0, q1, m0, m1, z, w, col, hs in (
            (P(30.31100, -81.62405), P(30.31865, -81.62965), 120, 760, 46, 21, (92, 128, 104), [(0, 5), (0.22, 34), (0.5, 40), (0.78, 34), (1, 5)]),
            (P(30.32727, -81.60900), P(30.32715, -81.63420), 1060, 1620, 46, 18, (150, 60, 56), [(0, 5), (0.24, 40), (0.5, 14), (0.76, 40), (1, 5)])):
        deck(k, ramped(k, q0, q1, z, 0.3), w, 2.6, col, piers=70, skip=[(*at_m(q0, q1, (m0 + m1) / 2), (m1 - m0) / 2 - 90)])
        truss(k, at_m(q0, q1, m0), at_m(q0, q1, m1), z, hs, w, col, step=18, w=1.5)


def kc(k):
    P = k.xy
    L = (212, 200, 176)
    # The Liberty Memorial: its shaft, 66 m, over the station.
    c = np.array(P(39.08099, -94.58598))
    g = k.ground(*c) + 8
    k.s.lathe([(7.4, g), (6.2, g + 58), (7, g + 58.2), (7, g + 63), (5, g + 66)], L, FLOOD, c, 16)
    k.lights.append((*c, g + 68, 0))
    # Union Station: a grand hall between two wings.
    c = np.array(P(39.08480, -94.58540))
    t = math.radians(2)
    g = k.ground(*c)
    box_at(k, c, t, 156, 48, g, g + 20, L, PUNCHED)
    box_at(k, c, t, 74, 56, g, g + 32, L, PIERS)
    k.s.loft([ring_at(rect(76, w), g + z, c, t) for z, w in ((32, 57), (39, 30))], PLAIN, (120, 112, 102))
    # Bartle Hall's four pylons, their crowns of aluminum.
    a, b = P(39.09760, -94.58960), P(39.09768, -94.58610)
    for i in range(4):
        q = at_m(a, b, 6 + 96 * i)
        g = k.ground(*q)
        k.s.lathe([(4.6, g), (4, g + 82)], (206, 200, 188), PIERS, q, 8)
        k.s.lathe([(1.2, g + 82), (5.5, g + 85), (2.4, g + 87), (4.2, g + 90), (0.2, g + 97)], (216, 218, 220), FLOOD, q, 10)
    # The Bond Bridge: a diamond of concrete, 96 m, its cables.
    a, b = P(39.12605, -94.56717), P(39.12087, -94.56475)
    d, len_, t = along(a, b)
    m = at_m(a, b, 395)
    deck(k, [(*a, 18), (*b, 21)], 38, 3, WHITE, piers=80, skip=[(*at_m(a, b, 300), 120)])
    f = lambda y, z: (*off(m, t, 0, y), z)
    for sg in (-1, 1):
        k.s.beam(f(sg * 9, -3), f(sg * 24, 20), 5, 6, WHITE, FLOOD)
        k.s.beam(f(sg * 24, 20), f(sg * 2.2, 84), 4.4, 5, WHITE, FLOOD)
    k.s.beam(f(0, 82), f(0, 99), 5.4, 5.4, WHITE, FLOOD)
    k.lights.append((*m, 101, 1))
    stays(k, m, 97, -d, 165, 20, 36, (210, 70, 60), n=13, low=0.84, back=125, thick=0.5)
    # The Heart of America's trusses, the ASB's.
    a, b = P(39.11511, -94.57960), P(39.11140, -94.57890)
    L_ = along(a, b)[1]
    deck(k, [(*a, 20), (*b, 20)], 12, 2, (92, 92, 94), cars=False)
    for i in range(4):
        truss(k, at_m(a, b, L_ * i / 4), at_m(a, b, L_ * (i + 1) / 4), 20, [(0, 17), (1, 17)], 12, (92, 92, 94), step=13)


def lv(k):
    P = k.xy
    # The Eiffel Tower, at half its height.
    c, t = np.array(P(36.11247, -115.17214)), math.radians(0)
    g = k.ground(*c)
    I = (150, 118, 84)
    prof = [(0, 31), (28, 18), (57, 11.5), (90, 6.4), (125, 3.9), (152, 2.6)]
    q = lambda z: float(np.interp(z, *zip(*prof)))
    lv_ = [0, 9, 18, 28, 38, 48, 57, 68, 79, 90, 101, 112, 123, 134, 145, 152]
    for z0, z1 in zip(lv_, lv_[1:]):
        for sx, sy in ((-1, -1), (1, -1), (1, 1), (-1, 1)):
            e = lambda z, a=1, b=1: (c[0] + sx * q(z) * a, c[1] + sy * q(z) * b, g + z)
            w = max(0.7, 2.6 - z0 * 0.02)
            k.s.beam(e(z0), e(z1), w, w, I, FLOOD)
            if z0 < 57:
                f = 1 - 0.42 * (1 - z0 / 75)
                f1 = 1 - 0.42 * (1 - z1 / 75)
                k.s.beam(e(z0, f), e(z1, f1), w * 0.8, w * 0.8, I, FLOOD)
                k.s.beam(e(z0, 1, f), e(z1, 1, f1), w * 0.8, w * 0.8, I, FLOOD)
                k.s.beam(e(z0), e(z1, f1), 0.6, 0.6, I)
                k.s.beam(e(z0), e(z1, 1, f1), 0.6, 0.6, I)
        if z0 >= 57:
            for (ax, ay), (bx, by) in (((-1, -1), (1, -1)), ((1, -1), (1, 1)), ((1, 1), (-1, 1)), ((-1, 1), (-1, -1))):
                k.s.beam((c[0] + ax * q(z0), c[1] + ay * q(z0), g + z0), (c[0] + bx * q(z1), c[1] + by * q(z1), g + z1), 0.55, 0.55, I)
                k.s.beam((c[0] + bx * q(z0), c[1] + by * q(z0), g + z0), (c[0] + ax * q(z1), c[1] + ay * q(z1), g + z1), 0.55, 0.55, I)
    for z, w, h in ((28, 40, 3.5), (57, 26, 3), (138, 10, 5)):
        box_at(k, c, t, w, w, g + z, g + z + h, (166, 132, 94))
    k.s.lathe([(2.4, g + 152), (1.8, g + 156), (0.2, g + 165)], I, FLOOD, c, 8)
    k.lights.append((*c, g + 166, 0))
    # The Stratosphere: three legs, a shaft and its pod, 350 m.
    c = np.array(P(36.14741, -115.15552))
    g = k.ground(*c)
    W = (226, 222, 212)
    for i in range(3):
        a = 2 * math.pi * i / 3 + 0.5
        k.s.path([(c[0] + r * math.cos(a), c[1] + r * math.sin(a), g + z) for z, r in ((0, 27), (30, 17), (60, 11), (92, 7))], 6.5, 6.5, W, FLOOD)
    k.s.lathe([(8, g), (6.6, g + 90), (6, g + 236)], W, FLOOD, c, 14)
    for ring, col, st in (([(6.5, 232), (13, 243), (20, 254), (21, 258)], W, FLOOD), ([(20.4, 258), (20.4, 262)], (70, 80, 92), GLASS), ([(20.4, 262), (17, 266), (17, 270)], W, FLOOD), ([(16.5, 270), (16.5, 274)], (70, 80, 92), GLASS), ([(16.5, 274), (11, 279), (4, 281)], W, FLOOD), ([(3, 281), (2.4, 312), (0.3, 350)], (212, 90, 70), FLOOD)):
        k.s.lathe([(r, g + z) for r, z in ring], col, st, c, 20)
    k.lights.append((*c, g + 351, 1))
    # The High Roller.
    wheel(k, P(36.11770, -115.16815), 79, 85, math.radians(3), (226, 228, 232), n=56, wide=4)


def lou(k):
    P = k.xy
    # The Clark Memorial: a pale cantilever; the Big Four's trusses; the
    # Kennedy's; the Lincoln's three white pylons.
    a, b = P(38.26969, -85.75025), P(38.25727, -85.75315)
    C = (206, 196, 158)
    deck(k, [(*at_m(a, b, -300), k.ground(*at_m(a, b, -300)) + 6), (*a, 30), (*b, 28), (*at_m(a, b, 1500), k.ground(*at_m(a, b, 1500)) + 3)], 14, 2.4, C, piers=60, skip=[(*at_m(a, b, 640), 560)])
    for i, (m0, m1) in enumerate(((90, 345), (345, 595), (595, 845), (845, 1100))):
        truss(k, at_m(a, b, m0), at_m(a, b, m1), 30, [(0, 26), (0.3, 13), (0.7, 13), (1, 26)], 14, C, step=15)
        box_at(k, at_m(a, b, m0), along(a, b)[2], 8, 18, -3, 28, CONCRETE, PLAIN)
    a, b = P(38.26831, -85.74105), P(38.26203, -85.73663)
    L = along(a, b)[1]
    G = (106, 112, 112)
    deck(k, [(*a, 24), (*b, 24)], 9, 1.6, G, cars=False)
    for i in range(6):
        u, v = at_m(a, b, L * i / 6), at_m(a, b, L * (i + 1) / 6)
        truss(k, u, v, 24, [(0, 10), (0.25, 24), (0.75, 24), (1, 10)] if i % 5 else [(0, 14), (1, 14)], 9, G, step=14)
        box_at(k, u, along(a, b)[2], 7, 14, -3, 22, (150, 140, 124), PLAIN)
    a, b = P(38.26958, -85.74609), P(38.26144, -85.74197)
    L = along(a, b)[1]
    W = (190, 194, 190)
    deck(k, [(*a, 31), (*b, 31)], 26, 2.4, W)
    truss(k, at_m(a, b, 60), at_m(a, b, L - 60), 31, [(0, 5), (0.16, 34), (0.34, 14), (0.5, 34), (0.66, 14), (0.84, 34), (1, 5)], 26, W, step=17, w=1.4)
    for m in (0.16, 0.5, 0.84):
        box_at(k, at_m(a, b, 60 + (L - 120) * m), along(a, b)[2], 9, 30, -3, 29, CONCRETE, PLAIN)
    a, b = P(38.26958, -85.74567), P(38.26158, -85.74100)
    d, L, t = along(a, b)
    deck(k, [(*a, 31), (*b, 31)], 30, 2.8, WHITE)
    for m in (L / 2 - 228, L / 2, L / 2 + 228):
        q = at_m(a, b, m)
        pylon(k, q, t, 82, 17, WHITE, "H", 4.6)
        stays(k, q, 80, d, 108, 31, 30, WHITE, n=10, low=0.6, top_half=16.5, thick=0.45)


def mtl(k):
    P = k.xy
    # The Jacques-Cartier: a cantilever of green steel, 334 m between its
    # towers, 104 m up.
    pts = [P(45.52870, -73.55610), P(45.52568, -73.55447), P(45.52463, -73.55099), P(45.52288, -73.54724), P(45.52258, -73.54640), P(45.52078, -73.53606), P(45.52066, -73.53480)]
    G = (110, 138, 122)
    deck(k, [(*p, z) for p, z in zip(pts, (20, 30, 44, 50, 50, 42, 40))], 23, 3, G, piers=75, skip=[(*at_m(pts[1], pts[4], 380), 330)])
    a, b = at_m(pts[1], pts[4], 170), at_m(pts[1], pts[4], 590)
    c, d, t = np.array(at_m(pts[1], pts[4], 390)), *along(pts[1], pts[4])[0::2]
    f = lambda m: tuple(c + d * m)
    truss(k, f(-295), f(295), 48, [(0, 6), (0.217, 58), (0.36, 20), (0.5, 16), (0.64, 20), (0.783, 58), (1, 6)], 23, G, step=17, w=1.6)
    for m in (-167, 167):
        box_at(k, f(m), t, 10, 34, -3, 46, (186, 176, 158), PLAIN)
        k.lights.append((*f(m), 108, 1))
    # Notre-Dame: its two towers, 66 m.
    c, t = np.array(P(45.50443, -73.55599)), math.radians(-37)
    g = k.ground(*c)
    S = (176, 168, 152)
    e = lambda x, y: off(c, t, x, y)
    box_at(k, c, t, 76, 40, g, g + 24, S, PIERS)
    k.s.loft([ring_at(rect(76, w), g + z, c, t) for z, w in ((24, 40), (36, 2))], PLAIN, (120, 134, 126))
    for y in (-15, 15):
        box_at(k, e(40, y), t, 11, 11, g, g + 60, S, PIERS)
        for ax in (-4.6, 4.6):
            for ay in (-4.6, 4.6):
                k.s.lathe([(1.2, g + 60), (0.1, g + 67)], S, FLOOD, e(40 + ax, y + ay), 6)
    # The Old Port's wheel, the Biosphere's own is the map's.
    wheel(k, P(45.50790, -73.54870), 28, 31, math.radians(60), (232, 232, 234), n=42, wide=2.4)


def nash(k):
    P = k.xy
    # The bat's ears: the AT&T Building's two spires.
    c = np.array(P(36.16241, -86.77696))
    t = math.radians(28)
    g = k.ground(*c)
    for sg in (-1, 1):
        q = off(c, t, sg * 19, 0)
        k.s.lathe([(1.6, g + 120), (1.3, g + 160), (0.2, g + 188)], (206, 206, 204), FLOOD, q, 8)
        k.lights.append((*q, g + 189, 1))
    # The Seigenthaler: trusses for walkers. The Korean Veterans: an arch.
    a, b = P(36.16332, -86.77030), P(36.16044, -86.77500)
    L = along(a, b)[1]
    G = (120, 128, 132)
    deck(k, [(*a, 22), (*b, 22)], 11, 1.6, G, cars=False)
    for i in range(4):
        u, v = at_m(a, b, 40 + (L - 80) * i / 4), at_m(a, b, 40 + (L - 80) * (i + 1) / 4)
        truss(k, u, v, 22, [(0, 6), (0.25, 17), (0.75, 17), (1, 6)], 11, G, step=11, w=0.8)
        box_at(k, u, along(a, b)[2], 5, 13, -3, 20, CONCRETE, PLAIN)
    a, b = P(36.16403, -86.76841), P(36.15950, -86.76997)
    L = along(a, b)[1]
    deck(k, [(*a, 21), (*b, 21)], 27, 2.6, (188, 186, 180), piers=None)
    arch(k, at_m(a, b, L / 2 - 88), at_m(a, b, L / 2 + 88), 6, 52, 21, 29, (222, 222, 218), w=1.8, h=2.6, n=22, lean=3)


def nwk(k):
    # The Cathedral Basilica: French Gothic, two towers of 71 m, a copper
    # fleche; and Manhattan, over the meadows.
    c, t = np.array(k.xy(40.75501, -74.17841)), math.radians(-28)
    g = k.ground(*c)
    S, C = (188, 184, 172), (118, 146, 130)
    e = lambda x, y: off(c, t, x, y)
    box_at(k, c, t, 104, 22, g, g + 25, S, PIERS)
    box_at(k, c, t, 100, 38, g, g + 12, S, PUNCHED)
    box_at(k, e(-12, 0), t, 22, 56, g, g + 25, S, PIERS)
    k.s.loft([ring_at(rect(104, w), g + z, c, t) for z, w in ((25, 22), (38, 1))], PLAIN, C)
    k.s.loft([ring_at(rect(w, 56), g + z, e(-12, 0), t) for z, w in ((25, 22), (38, 1))], PLAIN, C)
    k.s.lathe([(2.4, g + 36), (1.8, g + 50), (0.1, g + 79)], C, FLOOD, e(-12, 0), 8)
    for y in (-19, 19):
        box_at(k, e(48, y), t, 15, 15, g, g + 48, S, PIERS)
        k.s.lathe([(6.8, g + 48), (6.2, g + 58), (0.2, g + 71)], S, FLOOD, e(48, y), 8)
    skyline(k, "nyc", 118, (40.698, -74.03, 40.80, -73.93))


def oak(k):
    P = k.xy
    # The port's cranes, booms up.
    W = (228, 230, 230)
    for p, q, n in ((P(37.79430, -122.29800), P(37.79590, -122.32100), 9), (P(37.80600, -122.32600), P(37.81250, -122.31300), 5)):
        d, L, t = along(p, q)
        for i in range(n):
            c = at_m(p, q, L * (i + 0.5) / n)
            g = 3
            f = lambda x, y, z: (*off(c, t, y, x), g + z)
            for y in (-9, 9):
                for x in (-14, 14):
                    k.s.beam(f(x, y, 0), f(x, y, 44), 1.8, 1.8, W)
                k.s.beam(f(-14, y, 14), f(14, y, 14), 1.6, 2, W)
                k.s.beam(f(-14, y, 44), f(14, y, 44), 2, 2.4, W)
                k.s.beam(f(-14, y, 44), f(6, y, 72), 1.4, 1.4, W)
                k.s.beam(f(14, y, 44), f(6, y, 72), 1.4, 1.4, W)
            sg = -1 if n == 9 else 1
            k.s.beam(f(sg * 14, 0, 44), f(-sg * 44, 0, 44), 5, 2.6, W)
            k.s.beam(f(sg * 14, 0, 44), f(sg * 40, 0, 104), 5, 2.6, W)
            k.s.beam(f(6, 0, 72), f(sg * 34, 0, 90), 0.7, 0.7, W)
            k.lights.append((*f(6, 0, 73)[:2], g + 74, 1))
    # The yards: their boxes, stacked.
    r = np.random.default_rng(4)
    for p, q, w in ((P(37.79590, -122.29800), P(37.79770, -122.32050), 6), (P(37.80500, -122.32300), P(37.81150, -122.31050), 4)):
        d, L, t = along(p, q)
        for x in np.arange(20, L - 20, 46):
            for j in range(w):
                if r.random() < 0.82:
                    c = [(150, 62, 48), (64, 96, 138), (196, 190, 178), (52, 112, 92), (190, 116, 54), (96, 98, 104)][int(r.integers(6))]
                    box_at(k, off(at_m(p, q, x), t, 0, (1 if w == 6 else -1) * 34 * j), t, 38, 22, 1, 1 + 2.6 * int(r.integers(2, 6)), c, PLAIN)
    # The Bay Bridge's new span: one white tower, 160 m.
    a, b = P(37.81560, -122.35890), P(37.81840, -122.35180)
    d, L, t = along(a, b)
    m = at_m(a, b, 180)
    e0, e1 = at_m(a, b, 0), at_m(a, b, 565)
    deck(k, [(*e0, 46), (*e1, 44), (*P(37.82170, -122.32900), 20), (*P(37.82250, -122.32050), 6)], 56, 4, WHITE, piers=150, skip=[(*at_m(a, b, 280), 290)])
    box_at(k, m, t, 9, 9, -3, 160, WHITE)
    for e, sg in ((e0, -1), (e1, 1)):
        for w in (-26, 26):
            top = (*m, 158)
            pts = []
            for i in range(9):
                u = i / 8
                p = np.array(m) + (np.array(e) - np.array(m)) * u + np.array((-d[1], d[0])) * w * u
                pts.append((*p, 46 + 112 * (1 - u) ** 1.9))
            k.s.path(pts, 0.9, 0.9, WHITE)
            for p in pts[1:-1]:
                k.s.beam(p, (*p[:2], 45), 0.35, 0.35, WHITE)
    skyline(k, "sf", 105, (37.774, -122.42, 37.81, -122.385))


def oma(k):
    # The Bob Kerrey: an S over the Missouri for walkers, two masts of 64 m.
    P = k.xy
    pts = [P(41.26578, -95.92453), P(41.26555, -95.92363), P(41.26552, -95.92280), P(41.26564, -95.92207), P(41.26549, -95.92119), P(41.26529, -95.92072), P(41.26504, -95.92035), P(41.26421, -95.91962)]
    deck(k, [(*p, 16) for p in pts], 6, 1.4, (206, 206, 202), cars=False)
    for a, b, at in ((pts[1], pts[2], (41.26545, -95.92330)), (pts[3], pts[4], (41.26562, -95.92150))):
        c = np.array(P(*at))
        k.s.lathe([(2.6, -3), (2.2, 40), (0.9, 64)], WHITE, FLOOD, c, 10)
        k.lights.append((*c, 65, 1))
        d = along(a, b)[0]
        for sg in (-1, 1):
            for i in range(9):
                x = 8 + 9.5 * i
                k.s.beam((*c, 34 + 3.2 * i), (*(c + d * sg * x), 16.5), 0.28, 0.28, WHITE)


def ott(k):
    # The Alexandra: a cantilever of dark steel over the Ottawa.
    P = k.xy
    a, b = P(45.42926, -75.70177), P(45.43185, -75.70897)
    G = (96, 104, 106)
    L = along(a, b)[1]
    z = 20
    deck(k, [(*a, z + 3), (*b, z)], 19, 2, G)
    truss(k, at_m(a, b, 20), at_m(a, b, L - 40), z + 2, [(0, 8), (0.17, 15), (0.34, 34), (0.5, 15), (0.66, 34), (0.83, 15), (1, 8)], 13, G, step=13, w=1.2)
    for m in (0.0, 0.17, 0.34, 0.66, 0.83):
        box_at(k, at_m(a, b, 20 + (L - 60) * m), along(a, b)[2], 7, 18, -3, z, (150, 144, 134), PLAIN)


GOLD = (236, 184, 66)


def pit(k):
    P = k.xy
    # The Three Sisters: gold, hung from their own decks, 131 m.
    for p, q in ((P(40.44410, -80.00277), P(40.44755, -80.00404)), (P(40.44468, -80.00089), P(40.44793, -80.00205)), (P(40.44524, -79.99905), P(40.44822, -80.00049))):
        d, L, _ = along(p, q)
        c = np.array(at_m(p, q, L / 2))
        t0, t1 = c - d * 65.5, c + d * 65.5
        def tower(s, at, turn):
            for sg in (-1, 1):
                s.loft([ring_at(rect(a, a * 0.8), z, off(at, turn, 0, sg * 8.2), turn) for z, a in ((8, 4), (34, 3))], FLOOD, GOLD)
            s.loft([ring_at(rect(9, 24), z, at, turn) for z in (-3, 11)], PLAIN, (186, 176, 158))
        k.cross(suspension(k.s, t0 - d * 65, t0, t1, t1 + d * 65, 14, 13, 13, 35, 18, 17, 3, GOLD, tower, cable=1.5, step=9, hanger=0.5))
        for e, f in ((t0 - d * 65, p), (t1 + d * 65, q)):
            deck(k, [(*e, 13), (*f, 11)], 17, 2, GOLD)
    # The Fort Duquesne and the Fort Pitt: arches over two decks, either
    # side of the Point; the West End's arch, down the Ohio.
    for p, q, L0 in ((P(40.44365, -80.00900), P(40.44560, -80.00962), 129), (P(40.43960, -80.01030), P(40.43690, -80.01330), 229)):
        d, L, t = along(p, q)
        c = L / 2
        e0, e1 = at_m(p, q, c - L0 / 2), at_m(p, q, c + L0 / 2)
        deck(k, [(*at_m(p, q, c - L0 / 2 - 90), 13), (*at_m(p, q, c + L0 / 2 + 90), 15)], 27, 2, GOLD)
        deck(k, [(*e0, 22), (*e1, 22)], 27, 1.6, GOLD)
        arch(k, e0, e1, 13, 13 + L0 * 0.2 + 8, 22, 28, GOLD, w=2, h=3.4, n=20, hang=0.8)
        truss(k, e0, e1, 13, [(0, 8), (1, 8)], 27, GOLD, step=11, w=0.9)
        for m in (e0, e1):
            box_at(k, m, t, 8, 32, -3, 12, CONCRETE, PLAIN)
    a, b = P(40.44480, -80.02790), P(40.44900, -80.02550)
    L = along(a, b)[1]
    deck(k, [(*at_m(a, b, -60), 20), (*at_m(a, b, L + 60), 20)], 18, 2, GOLD, piers=None)
    arch(k, at_m(a, b, L / 2 - 119), at_m(a, b, L / 2 + 119), 12, 62, 21, 19, GOLD, w=2, h=4, n=24)
    # The Smithfield Street: its lens-shaped trusses, blue and buff.
    a, b = P(40.43500, -80.00203), P(40.43290, -80.00340)
    L = along(a, b)[1]
    B = (108, 142, 178)
    deck(k, [(*at_m(a, b, -80), 14), (*at_m(a, b, L + 60), 14)], 15, 2, B)
    for i in range(2):
        u, v = at_m(a, b, L * i / 2), at_m(a, b, L * (i + 1) / 2)
        arch(k, u, v, 21, 30, 14, 16, B, w=1.4, h=1.8, n=14, tie=False)
        arch(k, u, v, 21, 14, 14, 16, B, w=1, h=1.2, n=14, tie=False)
    for m in (0, L / 2, L):
        box_at(k, at_m(a, b, m), along(a, b)[2], 6, 20, -3, 12, (176, 160, 134), PLAIN)
        for sg in (-1, 1):
            box_at(k, off(at_m(a, b, m), along(a, b)[2], 0, sg * 8.5), along(a, b)[2], 3, 3, 12, 31, (214, 196, 158))
    # The fountain at the Point.
    c = P(40.44185, -80.01270)
    g = k.ground(*c)
    k.s.lathe([(30, g), (30, g + 0.7)], (196, 210, 216), PLAIN, c, 28)
    k.s.lathe([(3, g), (1.6, g + 18), (3.2, g + 36), (1.6, g + 44), (0.1, g + 45)], (236, 242, 246), FLOOD, c, 10)


def prov(k):
    # The State House: white marble, its dome 71 m up.
    c = np.array(k.xy(41.83089, -71.41495))
    t = math.radians(-14)
    g = k.ground(*c)
    W = (232, 230, 222)
    box_at(k, c, t, 100, 27, g, g + 24, W, PIERS)
    box_at(k, c, t, 36, 54, g, g + 30, W, PIERS)
    dome(k, c, g + 30, 12.5, 15, 14, W, W, lantern=11)
    for x in (-19, 19):
        for y in (-10, 10):
            dome(k, off(c, t, x, y), g + 24, 4, 6, 4.4, W, W, lantern=3, n=12)


def que(k):
    P = k.xy
    # The Chateau Frontenac: brick, steep copper roofs, its great tower 80 m.
    c, t = np.array(P(46.81186, -71.20530)), math.radians(60)
    g = k.ground(*c)
    B, C = (188, 142, 112), (108, 150, 134)
    e = lambda x, y: off(c, t, x, y)
    def wing(x, y, w, d, h, roof, cut=0.35):
        box_at(k, e(x, y), t, w, d, g - 6, g + h, B, PUNCHED)
        k.s.loft([ring_at(rect(w * (1 if i == 0 else 1 - cut * min(1, d / w)), d * (1 if i == 0 else cut)), g + z, e(x, y), t) for i, z in enumerate((h, h + roof))], PLAIN, C)
    wing(0, 0, 32, 30, 56, 20)
    k.s.loft([ring_at(rect(a, b), g + z, e(0, 0), t) for z, a, b in ((76, 12, 9), (80, 10, 7))], FLOOD, C)
    for sx in (-1, 1):
        for sy in (-1, 1):
            q = e(sx * 15.5, sy * 14.5)
            k.s.lathe([(3.2, g + 40), (3.2, g + 58)], B, PUNCHED, q, 10)
            k.s.lathe([(3.7, g + 58), (0.1, g + 70)], C, FLOOD, q, 10)
    for x, y, w, d, h in ((-44, 6, 58, 17, 26), (44, 6, 58, 17, 26), (-66, -20, 17, 52, 26), (66, -20, 17, 52, 26), (0, -40, 116, 16, 22)):
        wing(x, y, w, d, h, 12)
    for x, y in ((-74, 8), (74, 8), (-74, -46), (74, -46), (-24, 14), (24, 14)):
        q = e(x, y)
        k.s.lathe([(6, g - 6), (6, g + 32)], B, PUNCHED, q, 12)
        k.s.lathe([(6.8, g + 32), (0.1, g + 50)], C, FLOOD, q, 12)
    # The Parliament Building: a square of stone, its clock tower 52 m.
    c, t = np.array(P(46.80870, -71.21417)), math.radians(62)
    g = k.ground(*c)
    S, R = (196, 186, 164), (112, 116, 118)
    for x, y, w, d in ((0, 32, 100, 17), (0, -32, 100, 17), (-42, 0, 17, 64), (42, 0, 17, 64)):
        q = off(c, t, x, y)
        box_at(k, q, t, w, d, g, g + 21, S, PUNCHED)
        k.s.loft([ring_at(rect(w * (1 - 0.1 * i), d * (1 - 0.45 * i)), g + 21 + 8 * i, q, t) for i in (0, 1)], PLAIN, R)
    q = off(c, t, 0, -40)
    box_at(k, q, t, 11, 11, g, g + 37, S, PIERS)
    k.s.loft([ring_at(rect(w, w), g + z, q, t) for z, w in ((37, 11.6), (46, 6), (47, 6), (52, 0.5))], FLOOD, R)


def sd(k):
    # The Coronado Bridge: a curve of blue on tall piers, 61 m up over the
    # channel.
    P = k.xy
    pts = [P(32.68780, -117.16420), P(32.68720, -117.16060), P(32.68760, -117.15650), P(32.68890, -117.15360), P(32.69120, -117.15080), P(32.69420, -117.14780), P(32.69720, -117.14540), P(32.69960, -117.14360)]
    z = (6, 20, 40, 56, 62, 50, 30, 10)
    # (Smooth through them.)
    L = np.concatenate(([0], np.cumsum([math.dist(a, b) for a, b in zip(pts, pts[1:])])))
    from scipy.interpolate import PchipInterpolator, CubicSpline
    u = np.linspace(0, L[-1], 40)
    x, y = CubicSpline(L, [p[0] for p in pts])(u), CubicSpline(L, [p[1] for p in pts])(u)
    q = list(zip(x, y, PchipInterpolator(L, z)(u)))
    deck(k, q, 19, 4.2, (70, 120, 176))
    for a, b, c in list(zip(q, q[1:], q[2:]))[::1]:
        d = along(a[:2], c[:2])[2]
        g = min(k.ground(*b[:2]), 0) - 3
        for sg in (-1, 1):
            k.s.beam((*off(b[:2], d, 0, sg * 7), g), (*off(b[:2], d, 0, sg * 5.5), b[2] - 6), 3, 3, (206, 198, 180), FLOOD)
        k.s.beam((*off(b[:2], d, 0, -7), b[2] - 6), (*off(b[:2], d, 0, 7), b[2] - 6), 3, 4, (206, 198, 180), FLOOD)
    # The Hotel del Coronado: white, its red roofs, its great cone.
    c = np.array(P(32.68094, -117.17824))
    W, R = (240, 238, 230), (176, 70, 56)
    t = math.radians(35)
    for x, y, w, d in ((0, 45, 120, 16), (0, -40, 100, 16), (-52, 0, 16, 90), (52, 0, 16, 90)):
        q = off(c, t, x, y)
        box_at(k, q, t, w, d, 2, 18, W, PUNCHED)
        k.s.loft([ring_at(rect(w * (1 - 0.1 * i), d * (1 - 0.8 * i)), 18 + 9 * i, q, t) for i in (0, 1)], PLAIN, R)
    q = off(c, t, -54, -46)
    k.s.lathe([(19, 2), (19, 16)], W, PUNCHED, q, 18)
    k.s.lathe([(20.5, 16), (12, 28), (4.5, 40)], R, FLOOD, q, 18)
    k.s.lathe([(4, 40), (4, 46)], W, FLOOD, q, 12)
    k.s.lathe([(4.6, 46), (0.1, 56)], R, FLOOD, q, 12)


def sea(k):
    P = k.xy
    # The Space Needle: three pairs of legs drawn in, then out to its saucer.
    c = np.array(P(47.62051, -122.3493))
    g = k.ground(*c)
    W = (226, 224, 216)
    prof = [(0, 17.5), (30, 11), (62, 7), (92, 5), (113, 4.6), (134, 7), (150, 12.5)]
    for i in range(3):
        for o in (-0.13, 0.13):
            a = 2 * math.pi * i / 3 + 0.4 + o
            k.s.path([(c[0] + r * math.cos(a), c[1] + r * math.sin(a), g + z) for z, r in prof], 1.7, 2.6, W, FLOOD)
    k.s.lathe([(3.2, g), (3.2, g + 150)], (196, 192, 182), PIERS, c, 6)
    k.s.lathe([(11, g + 29), (15, g + 31), (15, g + 33), (8, g + 34)], W, FLOOD, c, 24)
    for ring, col, st in (([(9, 148), (17, 150.5), (21, 152)], W, FLOOD), ([(18.5, 152), (18.5, 156.5)], (84, 100, 112), GLASS), ([(21, 156.5), (21, 158), (17, 159.5)], W, FLOOD), ([(13, 159.5), (12, 163)], (84, 100, 112), GLASS), ([(14, 163), (6, 167), (2.6, 172)], (214, 178, 110), FLOOD), ([(1.6, 172), (0.2, 184)], (220, 220, 216), PLAIN)):
        k.s.lathe([(r, g + z) for r, z in ring], col, st, c, 32)
    k.lights.append((*c, g + 185, 1))
    wheel(k, P(47.60615, -122.34255), 24, 27, math.radians(-30), (236, 236, 238), n=42, wide=2.4)
    # The Aurora Bridge.
    a, b = P(47.65120, -122.34732), P(47.64316, -122.34721)
    G = (112, 128, 112)
    deck(k, [(*a, 50), (*b, 50)], 21, 2.4, G, piers=45, skip=[(*at_m(a, b, 440), 215)])
    c, L = 440, 122
    truss(k, at_m(a, b, c - 220), at_m(a, b, c + 220), 48, [(0, -8), (0.22, -36), (0.5, -10), (0.78, -36), (1, -8)], 20, G, step=17, w=1.2)


def stl(k):
    P = k.xy
    # The Gateway Arch: stainless steel, 192 m high and wide, its three
    # sides 16.5 m at its feet, 5.2 at its crown.
    n0, s0 = np.array(P(38.62549, -90.18471)), np.array(P(38.62391, -90.18520))
    c, (d, _, t) = (n0 + s0) / 2, along(s0, n0)
    g = k.ground(*c)
    S = (206, 210, 214)
    e = np.array((-d[1], d[0]))
    N = 34
    x = np.linspace(-91.2, 91.2, N + 1)
    z = 190.5 - 20.96 * (np.cosh(0.0329 * x) - 1)
    rings = []
    for i in range(N + 1):
        a, b = max(0, i - 1), min(N, i + 1)
        T = np.array((x[b] - x[a], z[b] - z[a])); T /= np.linalg.norm(T)
        nn = np.array((-T[1], T[0]))  # (Outward, in the arch's own plane.)
        w = 5.2 + (16.5 - 5.2) * (1 - z[i] / 190.5)
        q = lambda o, u: (*(c + d * (x[i] + nn[0] * o) + e * u), g + z[i] + nn[1] * o)
        rings.append([q(w * 0.29, -w / 2), q(w * 0.29, w / 2), q(-w * 0.58, 0)])
    for r0, r1 in zip(rings, rings[1:]):
        for i in range(3):
            j = (i + 1) % 3
            k.s.quad(r0[i], r0[j], r1[j], r1[i], FLOOD, S)
    k.lights.append((*c, g + 193, 1))
    # The Eads: three arches of steel on stone piers.
    a, b = P(38.62930, -90.18251), P(38.62854, -90.17535)
    d, L, t = along(a, b)
    G = (112, 118, 120)
    u, v = at_m(a, b, 60), at_m(a, b, 60 + 3 * 160)
    under(k, u, v, 27, 16, 3, G, 15, 9, pier=(190, 176, 150), w=2)
    arches(k, at_m(a, b, -170), u, 27, 16, 6, (196, 178, 146), low=0)
    arches(k, v, at_m(a, b, 700), 27, 16, 5, (196, 178, 146), low=0)
    k.cars.append((*at_m(a, b, -170), 28, *at_m(a, b, 700), 28, 15))
    # The Martin Luther King's truss.
    a, b = P(38.63126, -90.18265), P(38.63010, -90.17086)
    deck(k, [(*a, 28), (*b, 28)], 13, 2, STEEL, piers=80, skip=[(*at_m(a, b, 420), 200)])
    truss(k, at_m(a, b, 90), at_m(a, b, 750), 28, [(0, 6), (0.21, 32), (0.5, 12), (0.79, 32), (1, 6)], 13, STEEL, step=15, w=1.2)


def tam(k):
    # Plant Hall's minarets, silver, over its brick.
    c = np.array(k.xy(27.94671, -82.46421))
    t = math.radians(80)
    g = k.ground(*c)
    for x in (-72, -44, -14, 14, 44, 72):
        q = off(c, t, x, 0)
        k.s.lathe([(4.2, g + 14), (4, g + 29)], (164, 98, 74), PUNCHED, q, 12)
        k.s.lathe([(4.6, g + 29), (6, g + 33), (5, g + 38), (1.8, g + 42), (0.2, g + 47)], (206, 210, 214), FLOOD, q, 12)


def van(k):
    P = k.xy
    # The Lions Gate: green, 473 m between towers of 111 m.
    a, b = P(49.31203, -123.14178), P(49.32384, -123.13088)
    d, L, t = along(a, b)
    G = (116, 146, 124)
    s0 = np.array(at_m(a, b, 330))
    t0, t1 = s0, s0 + d * 473
    k.cross(suspension(k.s, t0 - d * 187, t0, t1, t1 + d * 187, 66, 62, 60, 111, 41, 12, 4.5, G, steel_tower(111, 7, G), cable=0.8, step=14))
    k.lights += [(*t0, 114, 1), (*t1, 114, 1)]
    e = np.array(P(49.3280, -123.12700))
    deck(k, [(*(t1 + d * 187), 58), (*e, 10)], 12, 2.4, G, piers=36)
    deck(k, [(*(t0 - d * 187), 62), (*P(49.31000, -123.14350), k.ground(*P(49.31000, -123.14350)) + 2)], 12, 2.4, G, piers=40)
    # Canada Place: five sails.
    c0, c1 = P(49.28830, -123.11180), P(49.28950, -123.11020)
    d, L, t = along(c0, c1)
    for i in range(5):
        c = at_m(c0, c1, L * (i + 0.5) / 5)
        w = L / 5
        for sg in (-1, 1):
            f = lambda x, y, z: (*off(c, t, x, y), z)
            r = [(-w / 2, 24), (0, 40), (w / 2, 24)]
            n = 6
            for j in range(n):
                y0, y1 = sg * 26 * j / n, sg * 26 * (j + 1) / n
                h = lambda y, z: 22 + (z - 22) * (1 - 0.55 * abs(y) / 26) ** 1.0
                for (x0, z0), (x1, z1) in zip(r, r[1:]):
                    p = [f(x0, y0, h(y0, z0)), f(x1, y0, h(y0, z1)), f(x1, y1, h(y1, z1)), f(x0, y1, h(y1, z0))]
                    k.s.quad(*(p if sg > 0 else p[::-1]), FLOOD, (240, 240, 236))
        mast(k, off(c, t, 0, 0), 20, 46, 0.7, WHITE)
    # The Burrard: two towers of concrete over its road, trusses under.
    a, b = P(49.27699, -123.13240), P(49.27324, -123.14387)
    L = along(a, b)[1]
    C = (212, 202, 180)
    deck(k, [(*a, 16), (*at_m(a, b, L / 2), 31), (*b, 14)], 24, 3, C, piers=46, skip=[(*at_m(a, b, L / 2), 40)])
    for m in (L / 2 - 46, L / 2 + 46):
        q = at_m(a, b, m)
        for sg in (-1, 1):
            box_at(k, off(q, along(a, b)[2], 0, sg * 13.5), along(a, b)[2], 9, 5, -3, 45, C)
        box_at(k, q, along(a, b)[2], 7, 26, 38, 46, C)
    truss(k, at_m(a, b, L / 2 - 44), at_m(a, b, L / 2 + 44), 31, [(0, 5), (0.5, 12), (1, 5)], 22, (104, 126, 112), step=9, w=0.9)


def vb(k):
    # The fishing pier, out over the surf.
    a, b = k.xy(36.84420, -75.97260), k.xy(36.84440, -75.96900)
    d, L, t = along(a, b)
    W = (152, 134, 112)
    k.s.beam((*a, 7), (*b, 7), 8, 0.8, W)
    for i in range(int(L / 9)):
        for sg in (-1, 1):
            q = off(at_m(a, b, 9 * i), t, 0, sg * 3.4)
            k.s.beam((*q, -3), (*q, 7), 0.7, 0.7, W)
    box_at(k, at_m(a, b, L - 8), t, 24, 18, 6, 7.6, W, PLAIN)
    box_at(k, at_m(a, b, 24), t, 26, 14, 7, 13, (226, 224, 214), PUNCHED)
    for i in range(12):
        k.lamps.append((*at_m(a, b, 30 * i + 5), 12))


def wpg(k):
    # The Esplanade Riel: one leaning mast, 57 m, and its fans of cable.
    a, b = k.xy(49.89114, -97.12513), k.xy(49.89030, -97.12879)
    d, L, t = along(a, b)
    z = 11
    deck(k, [(*a, z), (*b, z)], 8, 1.4, WHITE, cars=False)
    m = np.array(at_m(a, b, L * 0.56))
    s = np.array((-d[1], d[0]))
    top = m + s * 5
    k.s.path([(*(m - s * 5), -3), (*(m - s * 1), 16), (*(top), 57)], 3, 4, WHITE, FLOOD)
    k.lights.append((*top, 58, 1))
    for sg in (-1, 1):
        for i in range(11):
            x = 10 + 9.6 * i
            k.s.beam((*(m + (top - m) * (0.62 + 0.035 * i)), 38 + 1.7 * i), (*(m + d * sg * x), z), 0.35, 0.35, WHITE)
    k.s.lathe([(9, 7), (10, 11), (10, 15), (7, 17)], (206, 216, 220), GLASS, m, 16)
    # The museum's tower of glass: the map's. St. Boniface: its old front.


CITIES = {
    "abq": {
        "name": "Albuquerque", "at": (35.0850, -106.6510), "near": 4600, "mid": (-700, 0), "far": 90000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": SAND, "low": 5, "wooded": 0.5, "beacon": 110, "crowns": 80, "sky": {"clear": 2.8},
        "shots": [
            # (Over the Rio Grande's cottonwoods: downtown, the Sandias.)
            fly((35.0850, -106.6500, 90), 262, 2900, 150, 34, closer=180),
            # (From the south, over the rail yards.)
            fly((35.0860, -106.6515, 45), 158, 1500, 150, 44, swing=6),
        ],
    },
    "anc": {
        "name": "Anchorage", "at": (61.2175, -149.8950), "sea": True, "near": 4800, "mid": (0, 0), "far": 90000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": PASTEL, "low": 6, "wooded": 0.9, "beacon": 85, "crowns": 70, "sky": {"clear": 2.8},
        "shots": [
            # (In off Cook Inlet: downtown under the Chugach.)
            fly((61.2175, -149.8960, 70), 296, 2300, 130, 36, closer=170),
            # (Over Westchester Lagoon.)
            fly((61.2165, -149.8960, 40), 222, 1700, 150, 42, slide=4),
        ],
    },
    "aus": {
        "name": "Austin", "at": (30.2670, -97.7430), "near": 4600, "far": 60000, "colors": SAND, "wooded": 0.95, "beacon": 200, "crowns": 130,
        "faces": {"Frost Bank Tower": (GLASS, (150, 178, 198)), "The Independent": (GLASS, (150, 164, 172)), "The Austonian": (GLASS, (136, 156, 166)), "Texas State Capitol": (PIERS, (206, 162, 142)), "Sixth and Guadalupe": (GLASS, (110, 134, 150)), "Main Building": (PIERS, (222, 210, 186)), "Waterline": (GLASS, (132, 158, 174))},
        "shots": [
            # (Over Lady Bird Lake, the Congress Avenue bridge.)
            fly((30.2655, -97.7445, 115), 182, 1500, 135, 52, slide=-3),
            # (Down over the Capitol.)
            fly((30.2705, -97.7415, 75), 22, 1250, 165, 52, swing=5),
        ],
    },
    "bal": {
        "name": "Baltimore", "at": (39.2860, -76.6120), "sea": True, "near": 5000, "mid": (200, 0), "far": 60000, "colors": BRICK, "low": 10, "wooded": 0.7, "beacon": 150, "crowns": 100, "gone": ["WBFF-DT (Baltimore)"],
        "faces": {"World Trade Center": (PIERS, (196, 188, 174)), "Transamerica": (PIERS, (176, 160, 148)), "10 Light": (PIERS, (206, 184, 150)), "Bromo Seltzer Arts Tower": (PUNCHED, (204, 186, 146)), "Domino Sugar": (PUNCHED, (172, 114, 88)), "Warehouse": (PUNCHED, (158, 92, 70))},
        "crown": {"10 Light": 130},
        "shots": [
            # (Over the Inner Harbor.)
            fly((39.2870, -76.6130, 55), 130, 1050, 105, 54, closer=110),
            # (Over the two ballparks.)
            fly((39.2870, -76.6165, 50), 214, 1750, 175, 48),
        ],
    },
    "boi": {
        "name": "Boise", "at": (43.6150, -116.2020), "near": 4400, "far": 70000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": BRICK, "low": 5, "wooded": 0.98, "beacon": 90, "crowns": 60, "sky": {"clear": 2.4},
        "faces": {"Idaho State Capitol": (PIERS, (222, 212, 194)), "Eighth & Main": (GLASS, (124, 144, 156))},
        "shots": [
            # (Over the river's trees: downtown, the foothills.)
            fly((43.6165, -116.2020, 65), 212, 1950, 140, 40),
            # (Round the Capitol.)
            fly((43.6172, -116.2002, 30), 38, 640, 95, 50, closer=70, swing=5),
        ],
    },
    "buf": {
        "name": "Buffalo", "at": (42.8850, -78.8770), "near": 5200, "mid": (-600, 900), "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.8, "build": buf, "over": True, "beacon": 120, "crowns": 90, "gone": ["Buffalo City Hall"],
        "faces": {"One Seneca Tower": (PIERS, (196, 188, 176)), "Electric Tower": (PIERS, (228, 224, 212)), "Rand Building": (PIERS, (206, 196, 176)), "Liberty Building": (PIERS, (206, 194, 170))},
        "shots": [
            # (In off Lake Erie.)
            fly((42.8840, -78.8775, 55), 250, 1600, 120, 52, closer=140),
            # (Over the Peace Bridge, up the Niagara.)
            fly((42.9030, -78.9030, 30), 327, 1250, 150, 50, closer=100, slide=-4),
        ],
    },
    "cgy": {
        "name": "Calgary", "at": (51.0470, -114.0650), "near": 4800, "far": 110000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": BRICK, "low": 7, "wooded": 0.7, "build": cgy, "beacon": 190, "crowns": 130, "sky": {"clear": 3},
        "gone": ["Calgary Tower", "Scotiabank Saddledome"],
        "faces": {"The Bow": (GLASS, (110, 136, 158)), "Brookfield Place": (GLASS, (128, 152, 168)), "Telus Sky": (GLASS, (120, 140, 156)), "Bankers Hall": (PIERS, (196, 186, 170)), "Suncor Energy Centre - West": (PIERS, (150, 92, 78))},
        "shots": [
            # (Over the Saddledome: downtown, the Rockies far off.)
            fly((51.0450, -114.0635, 85), 129, 1900, 190, 46, closer=150),
            # (Up the Bow, over the Peace Bridge.)
            fly((51.0500, -114.0700, 75), 302, 1150, 110, 54, closer=90, slide=2),
        ],
    },
    "cin": {
        "name": "Cincinnati", "at": (39.1000, -84.5100), "near": 4400, "far": 60000, "colors": BRICK, "low": 9, "wooded": 0.95, "build": cin, "over": True, "beacon": 170, "crowns": 100,
        "faces": {"Great American Tower at Queen City Square": (GLASS, (134, 152, 164)), "Carew Tower": (PIERS, (196, 176, 146)), "PNC Tower": (PIERS, (222, 216, 202)), "Scripps Center at 312 Walnut": (PIERS, (176, 166, 160)), "Cincinnati Union Terminal": (PIERS, (214, 198, 168))},
        "crown": {"Great American Tower at Queen City Square": 160},
        "shots": [
            # (Over the Ohio and the Roebling Bridge.)
            fly((39.0975, -84.5095, 55), 232, 1250, 110, 52, closer=110),
            # (Down the river from the east, over its bridges.)
            fly((39.0975, -84.5090, 50), 106, 1950, 160, 46),
        ],
    },
    "cbus": {
        "name": "Columbus", "at": (39.9620, -83.0010), "near": 4200, "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.9, "beacon": 160, "crowns": 110,
        "faces": {"LeVeque Tower": (PIERS, (218, 204, 178)), "Rhodes State Office Tower": (PIERS, (150, 104, 88)), "Huntington Center": (PIERS, (206, 196, 180)), "William Green Building": (PIERS, (180, 168, 158))},
        "crown": {"LeVeque Tower": 140},
        "shots": [
            # (Over the Scioto.)
            fly((39.9625, -83.0010, 80), 232, 1450, 120, 52),
            # (Down from the arena.)
            fly((39.9635, -83.0010, 70), 340, 1500, 160, 48),
        ],
    },
    "edm": {
        "name": "Edmonton", "at": (53.5400, -113.4980), "near": 4600, "far": 60000, "colors": BRICK, "low": 7, "wooded": 0.95, "build": edm, "over": True, "beacon": 180, "crowns": 120,
        "faces": {"Stantec Tower": (GLASS, (126, 146, 160)), "Alberta Legislature Building": (PIERS, (212, 192, 158)), "Rogers Place": (BANDS, (176, 186, 192)), "Fairmont Hotel MacDonald": (PUNCHED, (206, 192, 166)), "Epcor Tower": (GLASS, (96, 120, 140))},
        "shots": [
            # (Over the river valley: the Walterdale and the High Level.)
            fly((53.5360, -113.4995, 65), 196, 1550, 145, 54, closer=130, slide=-2),
            fly((53.5420, -113.4950, 85), 116, 1900, 165, 46),
        ],
    },
    "hnl": {
        "name": "Honolulu", "at": (21.2800, -157.8300), "sea": True, "near": 5400, "mid": (900, 600), "far": 70000, "colors": SUNNY, "low": 6, "wooded": 0.95, "beacon": 150, "crowns": 120, "sky": {"clear": 1.6}, "least": 2.6,
        "faces": {"Royal Hawaiian Hotel": (PUNCHED, (232, 158, 160))},
        "shots": [
            # (Along Waikiki to Diamond Head.)
            fly((21.2710, -157.8190, 70), 293, 2550, 175, 48, closer=220),
            # (In over the harbor: downtown, the Koolau behind.)
            fly((21.3075, -157.8600, 90), 214, 2300, 170, 46, closer=170),
        ],
    },
    "jax": {
        "name": "Jacksonville", "at": (30.3250, -81.6580), "sea": True, "near": 4800, "mid": (700, 0), "far": 60000, "colors": SUNNY, "low": 6, "wooded": 0.98, "build": jax, "beacon": 150, "crowns": 90,
        "faces": {"Bank of America Tower": (PIERS, (196, 186, 178)), "Wells Fargo Tower": (GLASS, (84, 98, 108)), "TIAA Bank Center": (PIERS, (196, 178, 160))},
        "shots": [
            # (Over the St. Johns: the blue Main Street Bridge.)
            fly((30.3250, -81.6590, 60), 122, 1300, 125, 52),
            # (Up the river from the west.)
            fly((30.3225, -81.6590, 60), 246, 1700, 150, 48),
        ],
    },
    "kc": {
        "name": "Kansas City", "at": (39.0980, -94.5830), "near": 4600, "mid": (0, 400), "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.85, "build": kc, "over": True, "beacon": 150, "crowns": 100, "gone": ["Kansas City Union Station"], "clear": [(39.08099, -94.58598, 30)],
        "as": {"One Kansas City Place": {"height": 193}, "Kauffman Center for Performing Arts": {"height": 34, "roof_shape": "dome", "roof_height": 24, "roof_color": "#c9cfd3"}, "Liberty Memorial": {"height": 8}},
        "faces": {"Kansas City Power and Light Building": (PIERS, (206, 194, 168)), "One Kansas City Place": (GLASS, (88, 108, 128)), "Town Pavilion": (PIERS, (196, 176, 164)), "Kansas City City Hall": (PIERS, (208, 196, 172))},
        "crown": {"Kansas City Power and Light Building": 125},
        "shots": [
            # (Over the Liberty Memorial and Union Station.)
            fly((39.0900, -94.5845, 60), 187, 1650, 165, 48),
            # (Over the Missouri: the Bond Bridge.)
            fly((39.1185, -94.5700, 55), 29, 1500, 135, 48),
        ],
    },
    "lv": {
        "name": "Las Vegas", "at": (36.1150, -115.1720), "near": 5200, "mid": (300, 500), "far": 80000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": SAND, "low": 6, "wooded": 0.6, "build": lv, "beacon": 170, "crowns": 100, "sky": {"clear": 2.8},
        "gone": ["Eiffel Tower", "Stratosphere Tower", "The Strat Thrill Rides"],
        "faces": {"Luxor Las Vegas": (GLASS, (34, 34, 38)), "Wynn Las Vegas": (GLASS, (128, 84, 58)), "Encore Las Vegas": (GLASS, (128, 84, 58)), "Mandalay Bay Resort & Casino": (GLASS, (184, 148, 88)), "Trump International Hotel Las Vegas": (GLASS, (192, 156, 88)), "Sphere": (GLASS, (52, 58, 84)), "Resorts World Las Vegas": (GLASS, (140, 60, 54)), "Hotel MGM Grand Las Vegas": (GLASS, (74, 122, 104)), "Bellagio Las Vegas": (PUNCHED, (222, 208, 180)), "Palazzo Tower": (PUNCHED, (218, 200, 168)), "The Cosmopolitan of Las Vegas": (GLASS, (110, 134, 154)), "The Cosmopolitan Chelsea Tower": (GLASS, (110, 134, 154)), "Caesars Palace Hotel and Casino": (PUNCHED, (224, 216, 200)), "Allegiant Stadium": (GLASS, (40, 42, 48)), "New York New York Hotel and Casino": (PUNCHED, (176, 156, 140)), "Excalibur Hotel & Casino": (PUNCHED, (214, 204, 192)), "Vdara Hotel & Spa": (GLASS, (96, 100, 110))},
        "shots": [
            # (Up the Strip, over the Luxor's pyramid.)
            fly((36.1085, -115.1735, 60), 179, 2250, 260, 46, closer=200),
            # (Over the Bellagio's lake: the Eiffel Tower, the wheel, the Sphere.)
            fly((36.1127, -115.1716, 78), 264, 350, 105, 60, closer=40, swing=14, slide=-9),
        ],
    },
    "lou": {
        "name": "Louisville", "at": (38.2560, -85.7530), "near": 4400, "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.95, "build": lou, "over": True, "beacon": 140, "crowns": 90,
        "as": {"KFC Yum! Center": {"height": 38, "roof_shape": "round", "roof_height": 10, "roof_color": "#b9bfc2"}},
        "faces": {"400 West Market": (PIERS, (212, 196, 180)), "Humana Building": (PIERS, (186, 140, 128)), "PNC Tower": (GLASS, (74, 78, 84)), "Galt House Hotel": (PUNCHED, (196, 180, 160))},
        "shots": [
            # (Over the Ohio from the Indiana side.)
            fly((38.2560, -85.7545, 65), 22, 1750, 130, 50, closer=140),
            # (Down the river, over the bridges.)
            fly((38.2590, -85.7500, 45), 74, 2000, 160, 48),
        ],
    },
    "mtl": {
        "name": "Montreal", "at": (45.5030, -73.5640), "near": 5600, "mid": (600, 500), "far": 60000, "colors": {**BRICK, "low": [*BRICK["low"], (150, 146, 138)]}, "low": 9, "wooded": 0.9, "build": mtl, "over": True, "beacon": 170, "crowns": 130, "gone": ["Basilique Notre-Dame"],
        "faces": {"1000 de la Gauchetière": (PIERS, (186, 160, 146)), "Place Victoria": (PIERS, (96, 90, 84)), "Le 1250 Boulevard René-Lévesque": (GLASS, (120, 140, 150)), "Tour CIBC": (PIERS, (110, 120, 122)), "BMO Nesbitt Burns Wealth Management": (PIERS, (206, 202, 192))},
        "shots": [
            # (Off Mount Royal: downtown, the river.)
            fly((45.5010, -73.5680, 130), 318, 1500, 280, 54),
            # (Over the Jacques-Cartier Bridge, up the river to downtown.)
            fly((45.5180, -73.5525, 60), 36, 1650, 165, 52),
        ],
    },
    "nash": {
        "name": "Nashville", "at": (36.1620, -86.7770), "near": 4400, "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.95, "build": nash, "over": True, "beacon": 190, "crowns": 110,
        "faces": {"AT&T Building": (GLASS, (116, 134, 144)), "Fifth Third Bank Building": (PIERS, (186, 156, 136)), "Bridgestone Tower": (GLASS, (120, 146, 162)), "Pinnacle Building": (GLASS, (128, 150, 160)), "Tennessee State Capitol": (PIERS, (212, 200, 176)), "Bridgestone Arena": (BANDS, (188, 190, 190))},
        "as": {"Bridgestone Arena": {"height": 38, "roof_shape": "dome", "roof_height": 9, "roof_color": "#c4c8ca"}},
        "shots": [
            # (Over the Cumberland from the stadium.)
            fly((36.1620, -86.7770, 80), 74, 1500, 140, 52),
            # (Up the river, over its bridges.)
            fly((36.1625, -86.7755, 70), 146, 1700, 160, 48),
        ],
    },
    "nwk": {
        "name": "Newark", "at": (40.7380, -74.1700), "near": 4600, "mid": (300, 700), "far": 60000, "colors": BRICK, "low": 9, "wooded": 0.8, "build": nwk, "beacon": 100, "crowns": 80, "gone": ["Cathedral Basilica of the Sacred Heart"],
        "faces": {"Prudential Tower": (GLASS, (140, 158, 168)), "Prudential Center": (BANDS, (150, 96, 80))},
        "as": {"Prudential Center": {"height": 34, "roof_shape": "dome", "roof_height": 8, "roof_color": "#b9bfc2"}},
        "shots": [
            # (Downtown Newark, Manhattan over the meadows.)
            fly((40.7370, -74.1690, 95), 266, 2300, 210, 36, closer=150),
            # (Over Branch Brook Park to the Cathedral.)
            fly((40.7545, -74.1775, 45), 308, 620, 95, 50, closer=60, swing=6, slide=3),
        ],
    },
    "oak": {
        "name": "Oakland", "at": (37.8050, -122.2700), "sea": True, "near": 6000, "mid": (-2300, 500), "far": 60000, "colors": SUNNY, "low": 7, "wooded": 0.85, "build": oak, "beacon": 115, "crowns": 90, "sky": {"clear": 1.6},
        "faces": {"Oakland Tribune Tower": (PUNCHED, (172, 112, 88)), "Oakland City Hall": (PIERS, (222, 216, 202)), "Ordway Building": (PIERS, (206, 200, 190)), "Kaiser Center Tower": (BANDS, (206, 206, 200)), "The Cathedral of Christ the Light": (GLASS, (176, 192, 200))},
        "shots": [
            # (Over Lake Merritt: downtown, San Francisco across the bay.)
            fly((37.8060, -122.2660, 85), 92, 1900, 185, 42, slide=-7),
            # (Over the port's cranes, the hills behind.)
            fly((37.7975, -122.3030, 40), 250, 1750, 130, 46, closer=150, slide=-2),
        ],
    },
    "oma": {
        "name": "Omaha", "at": (41.2600, -95.9330), "near": 4200, "far": 60000, "colors": BRICK, "low": 7, "wooded": 0.9, "build": oma, "over": True, "beacon": 170, "crowns": 80,
        "as": {"CHI Health Center Omaha": {"height": 36, "roof_shape": "round", "roof_height": 10, "roof_color": "#c0c6c8"}},
        "faces": {"First National Bank Tower": (GLASS, (146, 160, 168)), "Mutual of Omaha Headquarters Tower": (GLASS, (112, 138, 156)), "Union Pacific Center": (GLASS, (124, 146, 152))},
        "shots": [
            # (Over the Missouri: the Bob Kerrey footbridge.)
            fly((41.2610, -95.9310, 60), 62, 1450, 120, 52, closer=120),
            # (Over the ballpark.)
            fly((41.2600, -95.9340, 70), 14, 1600, 170, 46),
        ],
    },
    "ott": {
        "name": "Ottawa", "at": (45.4240, -75.6980), "near": 4200, "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.9, "build": ott, "over": True, "beacon": 140, "crowns": 100,
        "shots": [
            # (Over the river: Parliament Hill.)
            fly((45.4249, -75.6997, 38), 318, 800, 85, 36, closer=90, swing=7),
            # (By the Alexandra Bridge, the Chateau Laurier.)
            fly((45.4262, -75.6975, 35), 22, 1000, 125, 52, swing=-5),
        ],
    },
    "pit": {
        "name": "Pittsburgh", "at": (40.4410, -80.0010), "near": 4600, "mid": (-200, 200), "far": 60000, "colors": BRICK, "low": 9, "wooded": 0.98, "build": pit, "over": True, "beacon": 200, "crowns": 130,
        "faces": {"U.S. Steel Tower": (PIERS, (78, 66, 58)), "One PPG Place": (GLASS, (98, 124, 140)), "BNY Mellon Center": (PIERS, (176, 172, 170)), "Fifth Avenue Place": (PIERS, (176, 160, 154)), "Gulf Tower": (PIERS, (196, 188, 174)), "Tower at PNC Plaza": (GLASS, (132, 156, 168)), "Koppers Tower": (PIERS, (198, 190, 172))},
        "crown": {"Koppers Tower": 125, "Gulf Tower": 160},
        "shots": [
            # (Off the Ohio to the Point, its three rivers.)
            fly((40.4415, -80.0045, 75), 272, 1650, 165, 50, closer=150),
            # (Up the Allegheny, over the Three Sisters.)
            fly((40.4425, -80.0000, 55), 338, 1250, 135, 54, slide=-3),
        ],
    },
    "prov": {
        "name": "Providence", "at": (41.8250, -71.4120), "sea": True, "near": 4200, "far": 60000, "colors": BRICK, "low": 9, "wooded": 0.9, "build": prov, "beacon": 110, "crowns": 80, "gone": ["Rhode Island State Capitol Building"],
        "faces": {"Industrial National Bank Building": (PIERS, (208, 196, 170)), "One Financial Plaza": (PIERS, (212, 206, 196)), "Textron Tower": (PIERS, (196, 188, 176))},
        "crown": {"Industrial National Bank Building": 105},
        "shots": [
            # (Up the river to downtown.)
            fly((41.8250, -71.4110, 60), 130, 1300, 125, 48),
            # (Over the State House.)
            fly((41.8285, -71.4140, 45), 338, 850, 110, 52, closer=70, swing=6),
        ],
    },
    "que": {
        "name": "Quebec City", "at": (46.8120, -71.2080), "sea": True, "near": 4400, "far": 60000, "farPoints": 225, "colors": STONE, "low": 11, "wooded": 0.85, "build": que, "beacon": 110, "crowns": 80,
        "gone": ["Fairmont Le Château Frontenac", "Hôtel du Parlement"], "clear": [(46.8119, -71.2053, 70)],
        "faces": {"Édifice Price": (PIERS, (206, 194, 170)), "Basilique cathédrale Notre-Dame-de-Québec": (PIERS, (196, 186, 166))},
        "crown": {"Édifice Price": 70},
        "shots": [
            # (Over the St. Lawrence: the Chateau Frontenac on its cliff.)
            fly((46.8120, -71.2055, 82), 118, 900, 110, 38, closer=100, swing=7),
            # (Over the Parliament to the old town.)
            fly((46.8110, -71.2090, 80), 236, 900, 190, 54, swing=-5),
        ],
    },
    "ral": {
        "name": "Raleigh", "at": (35.7770, -78.6390), "near": 4000, "far": 60000, "colors": BRICK, "low": 7, "wooded": 1.0, "beacon": 130, "crowns": 80,
        "faces": {"PNC Plaza": (GLASS, (132, 152, 164)), "Two Hannover Square": (PIERS, (196, 172, 152)), "Wells Fargo Capitol Center": (PIERS, (192, 176, 162))},
        "shots": [
            # (Over the trees from the south.)
            fly((35.7765, -78.6390, 65), 204, 1450, 130, 48),
            # (Down over the Capitol.)
            fly((35.7785, -78.6390, 50), 16, 1050, 130, 50),
        ],
    },
    "sd": {
        "name": "San Diego", "at": (32.7150, -117.1640), "sea": True, "near": 5400, "mid": (0, -1300), "far": 70000, "colors": SUNNY, "low": 7, "wooded": 0.8, "build": sd, "beacon": 145, "crowns": 100, "sky": {"clear": 1.6},
        "gone": ["The Victorian"], "nodeck": [(32.6915, -117.1530, 1500)],
        "faces": {"One America Plaza": (GLASS, (132, 152, 168)), "Emerald Plaza": (GLASS, (120, 148, 146)), "USS Midway Museum": (PLAIN, (120, 126, 132)), "Manchester Grand Hyatt San Diego": (PIERS, (206, 200, 188)), "Symphony Towers": (PIERS, (176, 150, 138))},
        "as": {"San Diego Convention Center": {"roof_color": "#e6e6e0"}},
        "shots": [
            # (In over the bay.)
            fly((32.7130, -117.1650, 80), 236, 2200, 150, 48, closer=200),
            # (Over the Coronado Bridge.)
            fly((32.6985, -117.1590, 40), 148, 2100, 185, 48, closer=160),
        ],
    },
    "sj": {
        "name": "San Jose", "at": (37.3340, -121.8900), "near": 4400, "far": 70000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": SUNNY, "low": 6, "wooded": 0.9, "beacon": 85, "crowns": 60, "sky": {"clear": 1.9},
        "faces": {"SAP Center": (BANDS, (176, 186, 190)), "Bank of Italy Building": (PIERS, (212, 188, 156)), "San José City Hall": (GLASS, (196, 204, 206)), "City Hall Tower": (GLASS, (188, 198, 204))},
        "as": {"SAP Center": {"height": 34, "roof_shape": "gabled", "roof_height": 8, "roof_color": "#c6cccc"}},
        "shots": [
            # (Over the arena: downtown, the Diablo Range.)
            fly((37.3340, -121.8910, 60), 262, 1900, 150, 40),
            # (Over City Hall and its dome.)
            fly((37.3368, -121.8870, 45), 64, 850, 115, 50, swing=6),
        ],
    },
    "sea": {
        "name": "Seattle", "at": (47.6100, -122.3400), "sea": True, "near": 5600, "mid": (300, 300), "far": 120000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": {**BRICK, "low": [*BRICK["low"], *STONE["low"]]}, "low": 8, "wooded": 0.95, "build": sea, "beacon": 210, "crowns": 150, "sky": {"clear": 2.6}, "gone": ["Space Needle"],
        "faces": {"Columbia Center": (GLASS, (34, 36, 42)), "Smith Tower": (PUNCHED, (226, 222, 212)), "1201 Third Avenue": (PIERS, (186, 158, 142)), "Rainier Square": (GLASS, (146, 164, 174)), "Two Union Square": (GLASS, (122, 142, 152)), "Seattle Municipal Tower": (PIERS, (176, 148, 134)), "F5 Tower": (GLASS, (92, 108, 124)), "Safeco Plaza": (PIERS, (60, 56, 54))},
        "crown": {"1201 Third Avenue": 205},
        "shots": [
            # (Off Queen Anne: the Space Needle, downtown, Mount Rainier.)
            fly((47.6145, -122.3432, 130), 331, 1950, 200, 38, closer=110, swing=1),
            # (In off Elliott Bay.)
            fly((47.6060, -122.3370, 90), 238, 1950, 140, 50, closer=170),
        ],
    },
    "stl": {
        "name": "St. Louis", "at": (38.6270, -90.1900), "near": 4400, "far": 60000, "colors": BRICK, "low": 8, "wooded": 0.85, "build": stl, "over": True, "beacon": 170, "crowns": 100, "gone": ["Gateway Arch"],
        "as": {"Enterprise Center": {"height": 34, "roof_shape": "dome", "roof_height": 9, "roof_color": "#b8bec0"}},
        "faces": {"One Metropolitan Square": (PIERS, (196, 178, 164)), "Thomas F. Eagleton Federal Courthouse": (PIERS, (212, 200, 180)), "Old Courthouse": (PIERS, (222, 214, 196)), "909 Chestnut": (PIERS, (176, 172, 168))},
        "shots": [
            # (Over the Mississippi: the Gateway Arch.)
            fly((38.6250, -90.1865, 85), 96, 1350, 120, 50, closer=130),
            # (Round the Arch, over the ballpark's side.)
            fly((38.6265, -90.1870, 90), 164, 1150, 190, 54, swing=-8),
        ],
    },
    "tam": {
        "name": "Tampa", "at": (27.9470, -82.4580), "sea": True, "near": 4600, "far": 60000, "colors": SUNNY, "low": 7, "wooded": 0.95, "build": tam, "beacon": 150, "crowns": 100,
        "faces": {"Bank of America Plaza": (PIERS, (192, 160, 142)), "100 North Tampa": (PIERS, (176, 140, 124)), "Truist Place": (GLASS, (106, 128, 140)), "Rivergate Tower": (PIERS, (212, 200, 174)), "H. B. Plant Hall": (PUNCHED, (164, 98, 74))},
        "shots": [
            # (Up the channel to downtown.)
            fly((27.9465, -82.4570, 75), 196, 1850, 135, 48),
            # (Over Plant Hall's minarets and the Hillsborough.)
            fly((27.9468, -82.4605, 50), 292, 1050, 105, 54, swing=6),
        ],
    },
    "van": {
        "name": "Vancouver", "at": (49.2830, -123.1200), "sea": True, "near": 6200, "mid": (-600, 1700), "far": 70000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": PASTEL, "low": 7, "wooded": 0.98, "build": van, "beacon": 190, "crowns": 140, "sky": {"clear": 1.8}, "least": 3,
        "faces": {"Paradox Vancouver": (GLASS, (132, 156, 168)), "Vancouver House": (GLASS, (166, 176, 180)), "One Wall Centre": (GLASS, (62, 78, 92)), "Wall Centre": (GLASS, (62, 78, 92)), "VPL: Central Library": (PIERS, (196, 152, 124)), "Simon Fraser University Harbour Centre": (PIERS, (196, 188, 176))},
        "as": {"Simon Fraser University Harbour Centre": {"height": 110}},
        "shots": [
            # (Over False Creek: downtown under the North Shore mountains.)
            fly((49.2830, -123.1180, 130), 178, 2700, 200, 38, closer=190),
            # (Over the Lions Gate Bridge, Stanley Park, downtown.)
            fly((49.3110, -123.1360, 50), 318, 1900, 185, 48, closer=130, slide=-3),
        ],
    },
    "vb": {
        "name": "Virginia Beach", "at": (36.8500, -75.9770), "sea": True, "near": 4600, "far": 60000, "colors": PASTEL, "low": 6, "wooded": 1.0, "build": vb, "kinds": {"hotel": 38, "apartments": 24}, "beacon": 70, "crowns": 55,
        "shots": [
            # (Down the oceanfront.)
            fly((36.8540, -75.9778, 30), 17, 1500, 105, 44, closer=150, slide=4),
            # (In over the pier.)
            fly((36.8440, -75.9730, 20), 152, 950, 90, 52, closer=110, swing=-6),
        ],
    },
    "wpg": {
        "name": "Winnipeg", "at": (49.8930, -97.1370), "near": 4200, "far": 60000, "colors": BRICK, "low": 7, "wooded": 0.95, "build": wpg, "over": True, "beacon": 130, "crowns": 90,
        "faces": {"Canadian Museum for Human Rights": (GLASS, (166, 188, 200)), "Winnipeg Square": (GLASS, (124, 146, 160)), "Richardson Building": (PIERS, (176, 168, 158)), "201 Portage": (GLASS, (84, 104, 122)), "Manitoba Legislative Building": (PIERS, (214, 204, 180)), "Canada Life Centre": (BANDS, (166, 110, 90))},
        "shots": [
            # (Over the Red River: the Esplanade Riel, the museum.)
            fly((49.8915, -97.1310, 35), 84, 850, 85, 54, closer=90, swing=7),
            # (Over the Legislature.)
            fly((49.8880, -97.1440, 45), 214, 950, 120, 50),
        ],
    },
}
