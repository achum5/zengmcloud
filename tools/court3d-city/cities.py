# WHAT EACH CITY IS: where its map is centered, its shots (each camera from
# here to there, looking from here to there: latitude, longitude, metres over
# the sea or - inland - over the ground at its center), the colors its
# buildings mostly come in where the map does not say, and what the map does
# not have: its landmarks and its big bridges (built of solids.py's pieces).
# All names are the map's own; nothing is written on any building.
import math
import numpy as np
from solids import *

STONE = {
    "low": [(214, 205, 190), (196, 186, 170), (222, 216, 205), (180, 168, 150), (206, 192, 172), (190, 196, 198)],
    "mid": [(196, 184, 166), (178, 160, 140), (206, 200, 190), (160, 142, 124), (188, 178, 168)],
    "tall": [(200, 194, 184), (182, 172, 158), (210, 206, 200), (166, 160, 152)],
    "glass": [(96, 118, 134), (110, 130, 142), (80, 100, 118), (124, 140, 146)],
    "glassy": 0.5,
}
BRICK = {
    "low": [(150, 96, 76), (134, 84, 68), (172, 122, 98), (188, 170, 148), (120, 80, 66), (200, 190, 174)],
    "mid": [(168, 128, 104), (146, 98, 78), (190, 172, 148), (204, 192, 172), (156, 134, 116), (178, 168, 156)],
    "tall": [(196, 184, 164), (176, 164, 146), (208, 200, 186), (150, 140, 130)],
    "glass": [(90, 112, 130), (104, 126, 142), (72, 92, 110), (120, 138, 148)],
    "glassy": 0.55,
}
DRY = {**BRICK, "low": [*STONE["low"], (142, 104, 86), (156, 122, 102), (128, 96, 82)], "mid": [*STONE["mid"], (150, 112, 92), (164, 132, 112)], "glassy": 0.6}
PASTEL = {
    "low": [(226, 220, 208), (212, 200, 180), (232, 228, 220), (204, 190, 172), (218, 206, 196), (196, 204, 206), (222, 210, 178)],
    "mid": [(214, 204, 188), (198, 186, 170), (224, 220, 212), (186, 172, 156)],
    "tall": [(214, 208, 198), (190, 178, 166), (222, 220, 216), (164, 154, 146)],
    "glass": [(108, 130, 144), (92, 116, 134), (130, 148, 154), (84, 104, 120)],
    "glassy": 0.45,
}


# A SHOT of `at` (latitude, longitude, height looked at) off `bearing`
# degrees round the compass from it, `away` metres off and `up` high: coming
# in `closer`, going round `swing` degrees, up `rise`, as it goes.
def fly(at, bearing, away, up, fov=46, closer=120, swing=3, rise=-8, ms=4500, tilt=4, slide=0, here=False):
    def off(b, d):
        r = math.radians(b)
        return at[0] + d * math.cos(r) / 111132, at[1] + d * math.sin(r) / (111320 * math.cos(math.radians(at[0])))
    # (`slide`: looking so many degrees to the right of it.)
    a, b = off(bearing, away), off(bearing + swing, away - closer)
    k = math.tan(math.radians(slide)) * away
    c = off(bearing - 90, k) if slide else at[:2]
    return {"ms": ms, "from": (*a, up), "to": (*b, up + rise), "look": (*c, at[2]), "lookTo": (*c, at[2] + tilt), "fov": fov, **({"here": True} if here else {})}


def between(p, q, u):
    return (p[0] + (q[0] - p[0]) * u, p[1] + (q[1] - p[1]) * u)


# SAN FRANCISCO.
ORANGE = (192, 62, 44)


def gg_tower(s, at, turn):
    # Two legs, stepped in going up, four portals over the road and
    # crosses under it (227 m).
    steps = [(-4, 0), (68, 0), (112, 1), (152, 2), (190, 3), (227, 4)]
    for side in (-1, 1):
        for (z0, k), (z1, _) in zip(steps[1:], steps[2:] + [(227, 4)]):
            if z1 <= z0:
                continue
            s.loft([ring_at(rect(10.5 - k * 1.1, 8.2 - k * 0.7), z, (at[0] - side * 14 * math.sin(turn), at[1] + side * 14 * math.cos(turn)), turn) for z in (z0, z1)], FLOOD, ORANGE)
        s.loft([ring_at(rect(11.5, 9), z, (at[0] - side * 14 * math.sin(turn), at[1] + side * 14 * math.cos(turn)), turn) for z in (8, 68)], FLOOD, ORANGE)
        s.loft([ring_at(rect(3.2, 3.4), z, (at[0] - side * 14 * math.sin(turn), at[1] + side * 14 * math.cos(turn)), turn) for z in (227, 231)], FLOOD, ORANGE)
    for z, h, d in ((104, 10, 7.5), (145, 9, 6.6), (183, 8, 5.8), (219, 8.5, 5)):
        s.loft([ring_at(rect(d, 20.5), zz, at, turn) for zz in (z, z + h)], FLOOD, ORANGE)
    w = lambda y, z: (at[0] - y * math.sin(turn), at[1] + y * math.cos(turn), z)
    for z0, z1 in ((12, 38), (38, 64)):
        for dx in (-3.5, 3.5):
            o = (dx * math.cos(turn), dx * math.sin(turn))
            f = lambda y, z: (w(y, z)[0] + o[0], w(y, z)[1] + o[1], z)
            s.beam(f(-11, z0), f(11, z1), 1.4, 1.8, ORANGE)
            s.beam(f(11, z0), f(-11, z1), 1.4, 1.8, ORANGE)
        s.beam(w(-11, z1), w(11, z1), 6, 3, ORANGE)
    # (Its pier.)
    s.loft([ring_at(round_rect(28, 50, 12), z, at, turn) for z in (-3, 13)], PLAIN, (176, 170, 160))


def bay_tower(s, at, turn):
    GREY = (164, 170, 174)
    w = lambda y, z, x=0: (at[0] - y * math.sin(turn) + x * math.cos(turn), at[1] + y * math.cos(turn) + x * math.sin(turn), z)
    for side in (-1, 1):
        s.loft([ring_at(rect(a, b), z, w(side * o, 0)[:2], turn) for z, a, b, o in ((6, 9, 6, 13.5), (60, 8, 5.4, 12.6), (158, 6, 4.6, 11))], PLAIN, GREY)
    for z0, z1 in ((10, 48), (72, 100), (100, 128), (128, 155)):
        s.beam(w(-12, z0), w(12, z1), 2, 2.2, GREY)
        s.beam(w(12, z0), w(-12, z1), 2, 2.2, GREY)
        s.beam(w(-12, z1), w(12, z1), 3, 3, GREY)
    s.loft([ring_at(rect(20, 42), z, at, turn) for z in (-3, 8)], PLAIN, (150, 146, 140))


def sf(k):
    s = k.s
    P = lambda la, lo: k.xy(la, lo)
    # The Golden Gate Bridge.
    south, north = P(37.81415, -122.47778), P(37.82556, -122.47931)
    d = np.array(north) - np.array(south)
    d /= np.linalg.norm(d)
    s0 = tuple(np.array(south) - d * 343)
    n0 = tuple(np.array(north) + d * 343)
    k.cross(suspension(s, s0, south, north, n0, 71, 66, 66, 227, 143, 27.4, 7.6, ORANGE, gg_tower, cable=1.1, step=15.2, hanger=0.3))
    k.lights = [(*south, 233, 1), (*north, 233, 1)]
    # (Its approaches: the arch over the fort, then on piers.)
    a = np.array(s0) - d * 98
    s.beam((*s0, 62), (*a, 60), 27, 6, ORANGE)
    arc = [(*(np.array(s0) - d * 98 * u), 10 + 46 * 4 * u * (1 - u)) for u in np.linspace(0, 1, 9)]
    for off in (-12, 12):
        o = np.array((-d[1], d[0])) * off
        pts = [(p[0] + o[0], p[1] + o[1], p[2]) for p in arc]
        s.path(pts, 2, 3, ORANGE)
        for p in pts[1:-1]:
            s.beam(p, (p[0], p[1], 60), 1.2, 1.2, ORANGE)
    e = P(37.8079, -122.47635)
    s.beam((*a, 60), (*e, 58), 27, 5, ORANGE)
    for u in np.linspace(0, 1, 6):
        q = between(a, e, u)
        s.beam((*q, k.ground(*q)), (*q, 58), 16, 5, ORANGE)
    for q in (s0, n0):
        s.loft([ring_at(rect(14, 34), z, q, math.atan2(d[1], d[0])) for z in (0, 74)], PLAIN, (186, 178, 166))
    ne = P(37.8316, -122.4806)
    s.beam((*n0, 63), (*ne, 66), 27, 5, ORANGE)
    # The Bay Bridge's west crossing: two suspension bridges end to end.
    w0, w1 = np.array(P(37.78648, -122.39037)), np.array(P(37.80810, -122.36722))
    L = np.linalg.norm(w1 - w0)
    at = lambda m: tuple(w0 + (w1 - w0) * m / L)
    k0 = L - 2 * (353 + 704 + 353) - 60
    c = k0 + 353 + 704 + 353
    GREY = (164, 170, 174)
    for z0 in (k0, c + 30):
        k.cross(suspension(s, at(z0), at(z0 + 353), at(z0 + 1057), at(z0 + 1410), 68, 62, 62, 160, 70, 20, 9, GREY, bay_tower, cable=0.9, step=20, hanger=0.35))
    s.loft([ring_at(rect(34, 56), z, at(c + 15), math.atan2(*(w1 - w0)[::-1])) for z in (-3, 88)], PLAIN, (178, 174, 166))
    s.beam((*at(0), 48), (*at(k0), 60), 20, 9, GREY)
    # The Transamerica Pyramid: 260 m, its two wings, its aluminum top.
    p = P(37.79517, -122.40279)
    t = math.radians(-9.5)
    white = (228, 224, 214)
    s.loft([ring_at(rect(w, w), z, p, t) for z, w in ((k.ground(*p) + 8, 47), (48, 43.5), (212, 9.6))], BANDS, white, 40)
    s.loft([ring_at(rect(w, w), z, p, t) for z, w in ((212, 9.6), (260, 0.6))], FLOOD, (206, 210, 212))
    for i in range(16):  # (Its crossed feet.)
        u = (i % 4 + 0.5) / 4 - 0.5
        q = ring_at([(u * 46, -23)], 0, (0, 0), (i // 4) * math.pi / 2)[0]
        s.beam((*ring_at([q[:2]], 0, p, t)[0][:2], k.ground(*p)), (*ring_at([q[:2]], 0, p, t)[0][:2], k.ground(*p) + 9), 3.4, 3.4, white)
    for side in (-1, 1):
        s.loft([ring_at([(side * a, -5), (side * b, -5), (side * b, 5), (side * a, 5)][::side], z, p, t) for z, a, b in ((118, 2, 14.6), (212, 2, 9.4), (222, 2, 7.6))], PLAIN, white)
    k.lights += [(*p, 261, 1)]


# NEW YORK.
def brooklyn_tower(s, at, turn):
    TAN = (164, 144, 120)
    # A granite tower with two pointed arches over the roadways (84 m).
    s.loft([ring_at(rect(a, b), z, at, turn) for z, a, b in ((-3, 20, 44), (36, 17, 41))], FLOOD, TAN)
    w = lambda y: (at[0] - y * math.sin(turn), at[1] + y * math.cos(turn))
    for y, d in ((-16.5, 7), (0, 7), (16.5, 7)):
        s.loft([ring_at(rect(15, d), z, w(y), turn) for z in (36, 71)], FLOOD, TAN)
    for y in (-8.2, 8.2):
        for sg in (-1, 1):
            pts = [(sg * 4.9, 58), (sg * 3.4, 65), (0, 71)]
            for (a, z0), (b, z1) in zip(pts, pts[1:]):
                q = lambda x, yy, z: (at[0] + x * math.cos(turn) - yy * math.sin(turn), at[1] + x * math.sin(turn) + yy * math.cos(turn), z)
                for x in (-7.5, 7.5):
                    f = [q(x, y + a, z0), q(x, y + sg * 5, z0), q(x, y + sg * 5, z1), q(x, y + b, z1)]
                    s.quad(*(f if (sg > 0) == (x > 0) else f[::-1]), FLOOD, TAN)
                f = [q(-7.5, y + a, z0), q(7.5, y + a, z0), q(7.5, y + b, z1), q(-7.5, y + b, z1)]
                s.quad(*(f if sg < 0 else f[::-1]), FLOOD, TAN)
    s.loft([ring_at(rect(a, b), z, at, turn) for z, a, b in ((71, 15.5, 41), (78, 15.5, 41), (78.5, 17.5, 43), (84, 17.5, 43))], FLOOD, TAN)


def steel_tower(top, half, color, base=0):
    def draw(s, at, turn):
        w = lambda y, z: (at[0] - y * math.sin(turn), at[1] + y * math.cos(turn), z)
        for side in (-1, 1):
            s.beam(w(side * half, base), w(side * half * 0.92, top), 5.5, 5, color)
        n = 6
        for i in range(n):
            z0, z1 = 45 + (top - 48) * i / n, 45 + (top - 48) * (i + 1) / n
            s.beam(w(-half, z0), w(half, z1), 1.6, 2, color)
            s.beam(w(half, z0), w(-half, z1), 1.6, 2, color)
        s.beam(w(-half, top - 3), w(half, top - 3), 6, 5, color)
        s.loft([ring_at(rect(18, half * 2 + 12), z, at, turn) for z in (-3, 12)], PLAIN, (150, 146, 138))
    return draw


COPPER = (130, 160, 148)


def liberty(s, at, z, turn):
    # The figure, 46 m from her feet to the torch, facing `turn`.
    c, n = COPPER, 36
    R = lambda x, y: (at[0] + x * math.cos(turn) - y * math.sin(turn), at[1] + x * math.sin(turn) + y * math.cos(turn))

    def body(profile, folds=0.0, cx=0.0, cy=0.0):
        rings = []
        for h, a, b, ox, oy in profile:
            r = []
            for i in range(n):
                t = 2 * math.pi * i / n
                f = 1 + folds * (math.sin(t * 9 + h * 0.13) + 0.6 * math.sin(t * 14 - h * 0.2 + 1)) * max(0.15, 1 - h / 30)
                r.append((*R(cx + ox + a * f * math.cos(t), cy + oy + b * f * math.sin(t)), z + h))
            rings.append(r)
        s.round(rings, FLOOD, c)

    # (Her robe, the mantle over her left shoulder, shoulders and neck.)
    body([(0, 4.6, 5.4, 0, 0), (2, 4.5, 5.2, 0, 0), (9, 3.9, 4.7, 0.2, 0), (16, 3.5, 4.4, 0.3, 0), (21, 3.2, 4.2, 0.2, 0), (25, 3.1, 4.3, 0, 0), (28, 2.7, 4.1, 0, 0), (30, 1.7, 2.6, 0, 0), (31, 1.2, 1.3, 0.1, 0)], 0.07)
    body([(9, 1.6, 2.4, 2.6, 2.4), (17, 2.0, 2.6, 2.2, 2.6), (24, 1.9, 2.3, 1.2, 3.0), (28.5, 1.2, 1.5, 0.3, 2.9)], 0.05)
    # (Her head, the crown and its seven rays.)
    body([(30.6, 1.2, 1.2, 0.2, 0), (31.6, 1.7, 1.45, 0.5, 0), (33, 2.0, 1.7, 0.4, 0), (34.4, 1.8, 1.7, 0.1, 0), (35.4, 1.0, 1.0, 0, 0)])
    body([(34.1, 2.3, 2.1, 0.2, 0), (34.9, 2.4, 2.2, 0.2, 0)])
    for i in range(7):
        a = math.radians(-75 + 25 * i)
        p0 = (*R(0.2 + 0.6 * math.cos(1.2), 2.0 * math.sin(a)), z + 34.6 + 1.6 * math.cos(a) * 0.5)
        p1 = (*R(1.4, 5.0 * math.sin(a)), z + 34.8 + 4.4 * math.cos(a))
        s.beam(p0, p1, 0.34, 0.34, c, FLOOD)
    # (Her right arm up, the torch, its flame.)
    A = lambda x, y, h: (*R(x, y), z + h)
    for (a, b, w) in ((A(0, -3.4, 27.5), A(0.4, -4.9, 32.5), 2.6), (A(0.4, -4.9, 32), A(0.5, -5.2, 38.5), 2.0)):
        s.beam(a, b, w, w, c, FLOOD)
    q = R(0.5, -5.3)
    s.lathe([(0.5, z + 37.8), (0.7, z + 40), (1.9, z + 40.8), (1.9, z + 41.5), (0.9, z + 41.6), (0.9, z + 42.4)], c, FLOOD, at=q, n=10)
    s.lathe([(0.6, z + 42.4), (1.0, z + 43.4), (0.7, z + 44.8), (0.1, z + 46)], (214, 176, 96), LIT, at=q, n=8)
    # (The tablet in the crook of her left arm.)
    s.beam(A(1.5, 4.7, 17.5), A(2.4, 5.6, 25), 1.0, 4.2, c, FLOOD)
    s.beam(A(0, 4.0, 26.5), A(2.4, 5.2, 19.5), 2.0, 2.0, c, FLOOD)


def nyc(k):
    s, P = k.s, k.xy
    at = P(40.68925, -74.04450)
    liberty(s, at, 46.9 + max(0, k.ground(*at)), math.radians(-52))
    k.lights = []
    # The Brooklyn, Manhattan and Williamsburg Bridges.
    b, m = np.array(P(40.70430, -73.99462)), np.array(P(40.70766, -73.99890))
    d = (m - b) / np.linalg.norm(m - b)
    k.cross(suspension(s, b - d * 284, b, m, m + d * 284, 41, 24, 24, 82, 39, 26, 5.2, (150, 140, 126), brooklyn_tower, cable=0.9, step=12, hanger=0.3))
    BLUE = (108, 128, 146)
    b, m = np.array(P(40.70490, -73.98958)), np.array(P(40.70913, -73.99188))
    d = (m - b) / np.linalg.norm(m - b)
    b, m = (b + m) / 2 - d * 224, (b + m) / 2 + d * 224
    k.cross(suspension(s, b - d * 221, b, m, m + d * 221, 42, 30, 30, 98, 45, 36, 7.4, BLUE, steel_tower(98, 16, BLUE), cable=1.0, step=16))
    b, m = np.array(P(40.71203, -73.96920)), np.array(P(40.71478, -73.97640))
    d = (m - b) / np.linalg.norm(m - b)
    b, m = (b + m) / 2 - d * 244, (b + m) / 2 + d * 244
    GREY = (150, 152, 158)
    k.cross(suspension(s, b - d * 182, b, m, m + d * 182, 42, 34, 34, 102, 46, 36, 12, GREY, steel_tower(102, 17, GREY), cable=1.0, step=18))


def den(k):
    pass


CITIES = {
    "sf": {
        "name": "San Francisco", "at": (37.7935, -122.4010), "sea": True, "near": 7400, "mid": (-2400, 900),
        "far": 64000, "colors": PASTEL, "wooded": 0.55, "low": 9,
        "landmark": ["Transamerica Pyramid"], "build": sf,
        "gone": ["9969adab-5dd8-467b-b8b6-3886eebf0365"],
        "faces": {"555 California Street": (PIERS, (108, 78, 70)), "Salesforce Tower": (GLASS, (176, 190, 198)),
                  "Coit Tower": (PIERS, (214, 208, 192)), "101 California": (GLASS, (150, 160, 160))},
        "sky": {"fog": 0.5},
        "shots": [
            # (High over the headlands: the bridge, the city between its towers.)
            {"ms": 4600, "from": (37.8300, -122.4862, 268), "to": (37.8291, -122.4846, 236), "look": (37.8172, -122.4714, 95), "lookTo": (37.8172, -122.4706, 100), "fov": 50},
            # (Low in over the bay to downtown.)
            {"ms": 4400, "from": (37.8068, -122.3860, 230), "to": (37.8052, -122.3895, 215), "look": (37.7930, -122.4010, 120), "lookTo": (37.7935, -122.4022, 125), "fov": 46},
        ],
    },
    "nyc": {
        "name": "New York", "at": (40.7130, -74.0060), "sea": True, "near": 9000, "mid": (2400, 5200),
        "far": 60000, "colors": BRICK, "low": 11, "gone": ["2 World Trade Center", "Saint Peter's Lutheran Church"],
        "build": nyc, "trees": 9000, "crowns": 190,
        "faces": {"Statue of Liberty": (FLOOD, (188, 180, 156)), "Empire State Building": (PIERS, (196, 186, 168)), "Chrysler Building": (PIERS, (206, 204, 198)),
                  "One World Trade Center": (GLASS, (128, 154, 176)), "432 Park Avenue": (PUNCHED, (218, 216, 210)),
                  "30 Rockefeller Plaza": (PIERS, (196, 186, 164)), "MetLife Building": (PUNCHED, (188, 182, 172)),
                  "270 Park Avenue": (GLASS, (134, 112, 84)), "30 Hudson Yards": (GLASS, (92, 108, 120)),
                  "10 Hudson Yards": (GLASS, (96, 112, 124)), "Bank of America Tower": (GLASS, (138, 160, 170)),
                  "Central Park Tower": (GLASS, (128, 146, 158)), "Steinway Tower": (PIERS, (170, 150, 128)),
                  "3 World Trade Center": (GLASS, (112, 134, 150)), "28 Liberty": (PIERS, (168, 170, 170))},
        "crown": {"Empire State Building": 320, "Chrysler Building": 255},
        "shots": [
            # (Round the statue, out over the harbor to downtown.)
            {"ms": 4600, "from": (40.68672, -74.04545, 74), "to": (40.68700, -74.04640, 92), "look": (40.7020, -74.0338, 95), "lookTo": (40.7012, -74.0330, 100), "fov": 40},
            # (Up over midtown, the Empire State Building ahead.)
            {"ms": 4400, "from": (40.7365, -73.9925, 430), "to": (40.7384, -73.9916, 415), "look": (40.7530, -73.9834, 250), "lookTo": (40.7540, -73.9824, 255), "fov": 46},
        ],
    },
    "den": {
        "name": "Denver", "at": (39.7450, -104.9930), "near": 5600, "mid": (1700, 200),
        "far": 100000, "farTiles": 9, "farShape": 1024, "farPoints": 225, "colors": DRY, "low": 6, "wooded": 0.7, "trees": 12000, "beacon": 130,
        "build": den, "crowns": 130, "sky": {"clear": 3.6},
        "faces": {"State Capitol Building": (PUNCHED, (190, 192, 192)), "Republic Plaza Building": (PUNCHED, (206, 196, 180)),
                  "Wells Fargo Center": (GLASS, (150, 128, 112)), "1801 California Street Building": (GLASS, (126, 122, 112))},
        "shots": [
            # (Off over City Park on a long lens: downtown, the Rockies behind.)
            {"ms": 4600, "from": (39.7480, -104.9290, 150), "to": (39.7479, -104.9325, 158), "look": (39.7462, -104.9900, 175), "lookTo": (39.7462, -104.9900, 180), "fov": 17.5},
            # (Over the river by the arena, up into downtown.)
            {"ms": 4400, "from": (39.7570, -105.0120, 230), "to": (39.7556, -105.0092, 215), "look": (39.7462, -104.9930, 70), "lookTo": (39.7462, -104.9930, 75), "fov": 50},
        ],
    },
}

import cities_nba  # noqa: E402

CITIES.update(cities_nba.CITIES)
import cities_na  # noqa: E402

CITIES.update(cities_na.CITIES)
import cities_world  # noqa: E402

CITIES.update(cities_world.CITIES)
