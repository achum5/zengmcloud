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
