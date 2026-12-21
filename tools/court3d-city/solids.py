# The pieces landmarks and bridges are put together from: flat-sided meshes
# in metres (x east, y north, z up), a material and a color a face.
import math
import mapbox_earcut as earcut
import numpy as np

# How a surface is faced (cityGl.ts reads the same numbers).
PLAIN, PUNCHED, GLASS, BANDS, PIERS, HOMES, LIT, FLOOD, CROWN = range(9)


class Solid:
    def __init__(self):
        self.tris = []  # (3x3 points, style, (r, g, b), seed, its points' own ways or None)

    def tri(self, a, b, c, style, color, seed=0, ways=None):
        self.tris.append(((a, b, c), style, color, seed, ways))

    def quad(self, a, b, c, d, style, color, seed=0):
        self.tri(a, b, c, style, color, seed)
        self.tri(a, c, d, style, color, seed)

    # The same, round rather than flat-sided: each point facing out from the
    # middle of what is about it.
    def round(self, rings, style, color, seed=0):
        R = np.array(rings, float)
        du = np.roll(R, -1, 1) - np.roll(R, 1, 1)
        dv = np.gradient(R, axis=0)
        n = np.cross(du, dv)
        n /= np.linalg.norm(n, axis=2, keepdims=True) + 1e-9
        m = R.shape[1]
        for k in range(len(R) - 1):
            for i in range(m):
                j = (i + 1) % m
                self.tri(R[k, i], R[k, j], R[k + 1, j], style, color, seed, (n[k, i], n[k, j], n[k + 1, j]))
                self.tri(R[k, i], R[k + 1, j], R[k + 1, i], style, color, seed, (n[k, i], n[k + 1, j], n[k + 1, i]))
        c = tuple(R[-1].mean(0))
        for i in range(m):
            self.tri(tuple(R[-1, i]), tuple(R[-1, (i + 1) % m]), c, style, color, seed)

    # From one ring of points to the next, all the way up (each ring a list
    # of (x, y, z), the same count, counterclockwise from above).
    def loft(self, rings, style, color, seed=0, cap=True, cap_color=None):
        for lo, hi in zip(rings, rings[1:]):
            n = len(lo)
            for i in range(n):
                j = (i + 1) % n
                self.quad(lo[i], lo[j], hi[j], hi[i], style, color, seed)
        if cap:
            top = rings[-1]
            c = tuple(sum(p[k] for p in top) / len(top) for k in range(3))
            for i in range(len(top)):
                self.tri(top[i], top[(i + 1) % len(top)], c, PLAIN, cap_color or color, seed)

    def box(self, x0, y0, z0, x1, y1, z1, style, color, seed=0, at=(0, 0), turn=0):
        self.loft(
            [ring_at([(x0, y0), (x1, y0), (x1, y1), (x0, y1)], z, at, turn) for z in (z0, z1)],
            style, color, seed)

    # A beam from a to b, `w` across and `h` deep.
    def beam(self, a, b, w, h, color, style=PLAIN, seed=0):
        a, b = np.array(a, float), np.array(b, float)
        d = b - a
        d /= np.linalg.norm(d) or 1
        side = np.cross(d, (0, 0, 1))
        if np.linalg.norm(side) < 1e-3:
            side = np.array((1.0, 0, 0))
        side /= np.linalg.norm(side)
        up = np.cross(side, d)
        s, u = side * w / 2, up * h / 2
        r = [-s - u, s - u, s + u, -s + u]
        A = [tuple(a + q) for q in r]
        B = [tuple(b + q) for q in r]
        for i in range(4):
            j = (i + 1) % 4
            self.quad(A[i], A[j], B[j], B[i], style, color, seed)
        self.quad(*A[::-1], style, color, seed)
        self.quad(*B, style, color, seed)

    def path(self, pts, w, h, color, style=PLAIN):
        for a, b in zip(pts, pts[1:]):
            self.beam(a, b, w, h, color, style)

    def lathe(self, profile, color, style=PLAIN, at=(0, 0), n=16, seed=0):
        self.loft([[(at[0] + r * math.cos(2 * math.pi * i / n), at[1] + r * math.sin(2 * math.pi * i / n), z)
                    for i in range(n)] for r, z in profile], style, color, seed)


def ring_at(pts, z, at=(0, 0), turn=0, scale=1.0):
    c, s = math.cos(turn), math.sin(turn)
    return [(at[0] + scale * (x * c - y * s), at[1] + scale * (x * s + y * c), z) for x, y in pts]


def rect(w, d):
    return [(-w / 2, -d / 2), (w / 2, -d / 2), (w / 2, d / 2), (-w / 2, d / 2)]


def round_rect(w, d, r, n=4):
    out = []
    for cx, cy, a0 in ((w / 2 - r, -d / 2 + r, -90), (w / 2 - r, d / 2 - r, 0),
                       (-w / 2 + r, d / 2 - r, 90), (-w / 2 + r, -d / 2 + r, 180)):
        for i in range(n + 1):
            a = math.radians(a0 + 90 * i / n)
            out.append((cx + r * math.cos(a), cy + r * math.sin(a)))
    return out


def ears(rings):
    pts = np.array([p for r in rings for p in r], dtype=np.float64)
    ends = np.cumsum([len(r) for r in rings]).astype(np.uint32)
    return pts, earcut.triangulate_float64(pts, ends)


# A SUSPENSION BRIDGE between two towers `a` and `b` (x, y), its side spans
# out to `a0` and `b0` (its cables' anchors): decks, cables, hangers, and a
# tower drawn by `tower(solid, at, turn)`. Heights are over the water.
def suspension(s, a0, a, b, b0, deck, deck0, deck1, top, sag, width, depth, color,
               tower, cable=1.0, step=15.0, hanger=0.35, truss=True, color_deck=None,
               road=(70, 70, 74)):
    a0, a, b, b0 = (np.array(p, float) for p in (a0, a, b, b0))
    along = (b - a) / np.linalg.norm(b - a)
    side = np.array((-along[1], along[0]))
    turn = math.atan2(along[1], along[0])
    lamps, cars = [], []

    def span(p, q, zp, zq, cp, cq, dip):
        L = np.linalg.norm(q - p)
        n = max(2, int(round(L / step)))
        for k in range(n):
            u0, u1 = k / n, (k + 1) / n
            P, Q = p + (q - p) * u0, p + (q - p) * u1
            z0, z1 = zp + (zq - zp) * u0, zp + (zq - zp) * u1
            crown = lambda u: 4 * u * (1 - u) * (3.0 if dip > 60 else 0.6)
            z0 += crown(u0); z1 += crown(u1)
            # (The roadway, and its truss down each side.)
            s.quad(*[(*(X + side * w), z) for X, w, z in
                     ((P, -width / 2, z0), (Q, -width / 2, z1), (Q, width / 2, z1), (P, width / 2, z0))],
                   PLAIN, road)
            for w in (-width / 2, width / 2):
                A, B = P + side * w, Q + side * w
                if truss:
                    for dz, t in ((0, 1.1), (-depth, 1.0)):
                        s.beam((*A, z0 + dz), (*B, z1 + dz), 0.8, t, color_deck or color)
                    s.beam((*A, z0), (*A, z0 - depth), 0.6, 0.6, color_deck or color)
                    s.beam((*A, z0 - depth if k % 2 else z0), (*B, z1 if k % 2 else z1 - depth), 0.6, 0.6, color_deck or color)
                else:
                    s.beam((*A, z0 - depth / 2), (*B, z1 - depth / 2), 0.8, depth, color_deck or color)
                c = lambda u: cp + (cq - cp) * u - 4 * dip * u * (1 - u)
                s.beam((*A, c(u0)), (*B, c(u1)), cable, cable, color)
                if k and c(u0) - z0 > 2:
                    s.beam((*A, c(u0)), (*A, z0), hanger, hanger, color)
            if k % 5 == 0 and k < n:
                m = min(n, k + 5)
                e = lambda u: zp + (zq - zp) * u + crown(u) + 1
                cars.append((*(p + (q - p) * k / n), e(k / n), *(p + (q - p) * m / n), e(m / n), width * 0.9))
            if k % 3 == 1:
                lamps.extend([(*(P + side * w), z0 + 9) for w in (-width / 2, width / 2)])

    L = np.linalg.norm(b - a)
    q = lambda p, e: np.linalg.norm(p - e) / L
    span(a, b, deck, deck, top, top, sag)
    span(a0, a, deck0, deck, deck0 + 4, top, sag * q(a0, a) ** 2)
    span(b, b0, deck, deck1, top, deck1 + 4, sag * q(b0, b) ** 2)
    tower(s, tuple(a), turn)
    tower(s, tuple(b), turn)
    return lamps, cars


# WHAT THE OTHER BRIDGES ARE MADE OF. Each takes the city's kit `k` (see
# bake.py) and puts its lamps and its traffic up itself.
def along(p, q):
    d = np.array(q, float) - np.array(p, float)
    return d / np.linalg.norm(d), float(np.linalg.norm(d)), math.atan2(d[1], d[0])


# Its roadway through `pts` (x, y, height), on piers every `piers` metres.
def deck(k, pts, width, depth, color, piers=None, skip=(), step=18.0, road=(70, 70, 74), cars=True, truss=0.0):
    s = k.s
    P = [np.array(p, float) for p in pts]
    run = 0.0
    n = 0
    for p, q in zip(P, P[1:]):
        L = np.linalg.norm(q[:2] - p[:2])
        m = max(1, int(round(L / step)))
        side = np.array((-(q - p)[1], (q - p)[0])) / (L or 1)
        for i in range(m):
            a, b = p + (q - p) * i / m, p + (q - p) * (i + 1) / m
            s.beam((*a[:2], a[2] - depth / 2), (*b[:2], b[2] - depth / 2), width, depth, color)
            s.quad(*[(*(X[:2] + side * w), X[2] + 0.15) for X, w in ((a, -width * 0.46), (b, -width * 0.46), (b, width * 0.46), (a, width * 0.46))], PLAIN, road)
            for w in (-width / 2, width / 2):
                if truss:
                    A, B = a[:2] + side * w, b[:2] + side * w
                    s.beam((*A, a[2] - depth - truss), (*B, b[2] - depth - truss), 0.8, 1.0, color)
                    s.beam((*A, a[2] - depth - (truss if n % 2 else 0)), (*B, b[2] - depth - (0 if n % 2 else truss)), 0.7, 0.7, color)
            if n % 3 == 0:
                k.lamps.extend([(*(a[:2] + side * w * 0.46), a[2] + 9) for w in (-width, width)])
            if cars:
                k.cars.append((*a[:2], a[2] + 1, *b[:2], b[2] + 1, width * 0.9))
            run += L / m
            n += 1
            if piers and run >= piers and not any(np.hypot(*(b[:2] - np.array(c[:2]))) < c[2] for c in skip):
                run = 0.0
                g = min(k.ground(*b[:2]), 1e9) - 3
                if b[2] - depth - truss - g > 3:
                    t = math.atan2(side[1], side[0])
                    s.loft([ring_at(rect(width * 0.75, 3.4), z, b[:2], t) for z in (g, b[2] - depth - truss)], PLAIN, (158, 153, 144))


# Straight up off the ground at both ends, level at `z` between.
def ramped(k, p, q, z, ramp=0.25, n=5):
    p, q = np.array(p, float), np.array(q, float)
    out = []
    g0, g1 = k.ground(*p) + 1.5, k.ground(*q) + 1.5
    for i in range(n + 1):
        u = ramp * i / n
        e = u / ramp
        out.append((*(p + (q - p) * u), g0 + (z - g0) * e * e * (3 - 2 * e)))
    for i in range(n + 1):
        u = 1 - ramp + ramp * i / n
        e = (1 - u) / ramp
        out.append((*(p + (q - p) * u), g1 + (z - g1) * e * e * (3 - 2 * e)))
    return out


# CABLES off a pylon's top down to the deck, both ways.
def stays(k, at, top, d, reach, z, width, color, n=9, low=0.55, planes=(-1, 1), back=None, thick=0.45, top_half=0.0):
    side = np.array((-d[1], d[0]))
    for sg, far in ((1, reach), (-1, back or reach)):
        for i in range(n):
            u = (i + 1) / n
            zt = top * (low + (1 - low) * u) if low < 1 else top
            for w in planes:
                a = np.array(at[:2]) + side * w * top_half
                b = np.array(at[:2]) + d * sg * far * u + side * w * width / 2
                k.s.beam((*a, zt), (*b, z), thick, thick, color)


# A PYLON: 'H' two legs and its ties, 'A' two legs to one point, 'Y' the same
# on a mast, 'I' one mast.
def pylon(k, at, turn, top, half, color, kind="H", w=5.0, base=-3.0, waist=0.62, style=FLOOD):
    s = k.s
    f = lambda y, z: (at[0] - y * math.sin(turn), at[1] + y * math.cos(turn), z)
    if kind == "I":
        s.loft([ring_at(rect(a, a), z, at, turn) for z, a in ((base, w * 1.3), (top * 0.5, w), (top, w * 0.6))], style, color)
    elif kind == "H":
        for sg in (-1, 1):
            s.beam(f(sg * half * 1.12, base), f(sg * half, top), w, w, color, style)
        for z in (top * 0.42, top * 0.96):
            s.beam(f(-half, z), f(half, z), w * 0.8, w * 0.8, color, style)
    else:
        z = top if kind == "A" else top * waist
        for sg in (-1, 1):
            s.beam(f(sg * half, base), f(sg * w * 0.25, z), w, w, color, style)
        if kind == "Y":
            s.loft([ring_at(rect(w * 1.1, w * a), zz, at, turn) for zz, a in ((z - w, 1.4), (top, 0.9))], style, color)
    k.lights.append((*at, top + 2, 1))


# AN ARCH from p to q, up from `z0` to `crown` over the water, its deck at
# `z`: hung from it where it is over it, stood on it where it is under.
def arch(k, p, q, z0, crown, z, width, color, w=2.4, h=3.0, n=22, lean=0.0, hang=0.35, tie=True):
    d, L, _ = along(p, q)
    side = np.array((-d[1], d[0]))
    p = np.array(p, float)
    f = lambda u: z0 + (crown - z0) * 4 * u * (1 - u)
    for sg in (-1, 1):
        o = lambda u: side * sg * (width / 2 - lean * 4 * u * (1 - u))
        for i in range(n):
            a, b = i / n, (i + 1) / n
            k.s.beam((*(p + d * L * a + o(a)), f(a)), (*(p + d * L * b + o(b)), f(b)), w, h, color)
            if i and abs(f(a) - z) > 2 and i % 2 == 0:
                k.s.beam((*(p + d * L * a + o(a)), f(a)), (*(p + d * L * a + side * sg * width / 2), z), hang if f(a) > z else hang * 3, hang if f(a) > z else hang * 3, color)
    if tie:
        for i in range(1, n):
            u = i / n
            if f(u) > z + 7 and i % 2 == 0:
                k.s.beam((*(p + d * L * u + side * (width / 2 - lean * 4 * u * (1 - u))), f(u)), (*(p + d * L * u - side * (width / 2 - lean * 4 * u * (1 - u))), f(u)), 1.2, 1.4, color)


# A TRUSS over the deck from p to q: its height at each part of the way
# (`shape`: (0..1, metres over the deck)), a panel every `step`.
def truss(k, p, q, z, shape, width, color, step=14.0, w=1.1):
    d, L, _ = along(p, q)
    side = np.array((-d[1], d[0]))
    p = np.array(p, float)
    n = max(4, int(round(L / step)))
    us, hs = zip(*shape)
    H = [float(np.interp(i / n, us, hs)) for i in range(n + 1)]
    for sg in (-1, 1):
        at = lambda i, up: (*(p + d * L * i / n + side * sg * width / 2), z + (H[i] if up else 0))
        for i in range(n):
            k.s.beam(at(i, True), at(i + 1, True), w, w * 1.2, color)
            k.s.beam(at(i, False), at(i + 1, False), w, w * 1.4, color)
            k.s.beam(at(i, i % 2 == 1), at(i + 1, i % 2 == 0), w * 0.7, w * 0.7, color)
            if H[i] > 1:
                k.s.beam(at(i, False), at(i, True), w * 0.7, w * 0.7, color)
    for i in range(0, n + 1, 2):
        if H[i] > 6:
            c = p + d * L * i / n
            k.s.beam((*(c - side * width / 2), z + H[i]), (*(c + side * width / 2), z + H[i]), w * 0.8, w * 0.8, color)


# A LIFT BRIDGE's two towers.
def lift(k, p, q, z, top, width, color, w=2.0, cap=None):
    d, L, turn = along(p, q)
    side = np.array((-d[1], d[0]))
    for c, sg in ((np.array(p, float), -1), (np.array(q, float), 1)):
        for a in (0, 9):
            for b in (-width / 2, width / 2):
                o = c + d * sg * a + side * b
                k.s.beam((*o, -3), (*o, top), w, w, color)
        n = max(2, int((top - z - 6) / 9))
        for i in range(n):
            z0, z1 = z + 6 + (top - z - 6) * i / n, z + 6 + (top - z - 6) * (i + 1) / n
            for b in (-width / 2, width / 2):
                u, v = c + side * b, c + d * sg * 9 + side * b
                k.s.beam((*u, z0), (*v, z1), w * 0.5, w * 0.5, color)
                k.s.beam((*u, z1), (*v, z0), w * 0.5, w * 0.5, color)
            for a in (0, 9):
                u, v = c + d * sg * a - side * width / 2, c + d * sg * a + side * width / 2
                k.s.beam((*u, z1), (*v, z1), w * 0.6, w * 0.6, color)
        k.s.loft([ring_at(rect(13, width + 3), zz, c + d * sg * 4.5, turn) for zz in (top, top + 3.5)], PLAIN, cap or color)


# STONE ARCHES, `n` of them, from p to q.
def arches(k, p, q, z, width, n, color, thick=2.0, low=-3.0, road=(120, 112, 100)):
    d, L, turn = along(p, q)
    p = np.array(p, float)
    deck(k, [(*p, z), (*np.array(q, float), z)], width, thick, color, step=L / n, road=road, cars=False)
    side = np.array((-d[1], d[0]))
    B = L / n
    for i in range(n + 1):
        c = p + d * B * i
        k.s.loft([ring_at(rect(B * 0.2, width), zz, c, turn) for zz in (low, z - thick)], FLOOD, color)
        if i == n:
            break
        m = 8
        r = B * 0.4
        top = z - thick
        rise = min(r, (top - low) * 0.75)
        c = p + d * B * (i + 0.5)
        for j in range(m):
            a, b = math.pi * j / m, math.pi * (j + 1) / m
            (xa, za), (xb, zb) = ((r * math.cos(t), top - 0.6 - rise + rise * math.sin(t)) for t in (a, b))
            for sg in (-1, 1):
                e = side * sg * width / 2
                f = [(*(c + d * xa + e), za), (*(c + d * xa + e), top), (*(c + d * xb + e), top), (*(c + d * xb + e), zb)]
                k.s.quad(*(f if sg < 0 else f[::-1]), FLOOD, color)
            k.s.quad((*(c + d * xa - side * width / 2), za), (*(c + d * xb - side * width / 2), zb), (*(c + d * xb + side * width / 2), zb), (*(c + d * xa + side * width / 2), za), PLAIN, color)


# A MAST on a roof, and its red light.
def mast(k, at, z0, z1, w=1.6, color=(200, 200, 204)):
    k.s.lathe([(w, z0), (w * 0.7, z0 + (z1 - z0) * 0.6), (w * 0.2, z1)], color, PLAIN, at, 6)
    k.lights.append((*at, z1 + 1, 1))


# A CHURCH'S SPIRE, on its tower.
def spire(k, at, z0, z1, tip, w, color, roof, n=8, style=FLOOD):
    k.s.loft([ring_at(rect(w, w), z, at, 0) for z in (z0, z1)], style, color)
    k.s.lathe([(w * 0.55, z1), (0.15, tip)], roof, style, at, n)


# A DOME on its drum, and its lantern.
def dome(k, at, z0, r, drum, high, color, roof, lantern=0.0, n=24, ribs=PIERS):
    k.s.lathe([(r, z0), (r, z0 + drum)], color, ribs, at, n)
    prof = [(r * math.cos(t), z0 + drum + high * math.sin(t)) for t in np.linspace(0, 1.45, 8)]
    ring = [[(at[0] + a * math.cos(2 * math.pi * i / n), at[1] + a * math.sin(2 * math.pi * i / n), z) for i in range(n)] for a, z in prof]
    k.s.round(ring, FLOOD, roof)
    if lantern:
        z = z0 + drum + high * 0.99
        k.s.lathe([(r * 0.14, z), (r * 0.14, z + lantern * 0.55), (0.1, z + lantern)], color, FLOOD, at, 8)
