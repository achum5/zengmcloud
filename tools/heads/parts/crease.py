# THE FACE'S LINES AS CREASES (eyeLine.py, smileLine.py, miscLine.py): each
# line faces.js draws on a face - a smile line, crow's feet, a forehead
# line - made the crease it stands for: the skin either side of it rolled
# up out of the face, so much each side (a smile line's cheek far more than
# its lip side), so wide, pressed together into a sharp valley down the
# line itself, the crease fading out toward the line's ends; darker down in
# it. A height over the face at each point (a heightfield: skin has no
# overhangs worth the triangles), sampled finely once from the traced
# line, read back smoothly (so its normals are smooth too).
import numpy as np
from scipy.ndimage import gaussian_filter, map_coordinates
from scipy.spatial import cKDTree

RES = 0.25  # (the height's own grid, faces.js units)
BLUR = 1.5
# (So far in from its box's edges it fades in.)
EDGE = 6.0
# (How uneven along it - see _at.)
WOB = 0.3


def strokes(tr):
    """Every line of a drawing (placed coordinates), each a polyline
    resampled every 0.1 unit; and the drawing's offset."""
    off = np.asarray(tr["offset"], float)
    out = []
    for line in tr["lines"]:
        for part in line["parts"]:
            p = np.asarray(part, float) + off
            if len(p) < 2:
                continue
            seg = np.linalg.norm(np.diff(p, axis=0), axis=1)
            s = np.concatenate([[0], np.cumsum(seg)])
            if s[-1] < 0.5:
                continue
            n = max(2, int(s[-1] / 0.1))
            u = np.linspace(0, s[-1], n)
            out.append(np.stack([np.interp(u, s, p[:, 0]), np.interp(u, s, p[:, 1])], axis=1))
    return out


def _side(q, up):
    """+1 or -1: which way across the line (left of its way along) is `up`
    - for the whole line, so the crease's sides never swap along it."""
    t = np.gradient(q, axis=0)
    left = np.stack([t[:, 1], -t[:, 0]], axis=1)
    if callable(up):
        u = up(q)
    else:
        u = np.broadcast_to(np.asarray(up, float), q.shape)
    return 1.0 if np.sum(left * u) >= 0 else -1.0


def _smax(a, b, k=1.0):
    h = np.clip(0.5 + 0.5 * (b - a) / k, 0.0, 1.0)
    return a * (1 - h) + b * h + k * h * (1 - h)


class Crease:
    """lines: [(polyline, spec)]; spec: up (a direction, or a function of
    the line's points to one, toward the side that rolls up most), H (how
    high that side, the other: Hd), W (how wide that side rolls, the
    other: Wd), cut (half the width of its valley), end (how far from each
    end it fades in), dark (how dark down in it), nick (how much of the way
    the valley goes down through the skin rolled up, 1 all). blobs: [(center, radii,
    height)] - a soft round swell (a cheek)."""

    def __init__(self, lines, blobs=(), pad=10.0):
        self.lines = lines
        self.blobs = list(blobs)
        pts = [q for q, _ in lines] + [np.array([[c[0] - r[0], c[1] - r[1]], [c[0] + r[0], c[1] + r[1]]]) for c, r, _ in self.blobs]
        reach = max([max(s["W"], s.get("Wd", s["W"])) * 2.2 for _, s in lines] + [0.0])
        allp = np.concatenate(pts)
        lo = allp.min(axis=0) - reach - pad
        hi = allp.max(axis=0) + reach + pad
        self.x0, self.y0 = lo
        xs = np.arange(lo[0], hi[0] + RES, RES)
        ys = np.arange(lo[1], hi[1] + RES, RES)
        X, Y = np.meshgrid(xs, ys, indexing="ij")
        Pq = np.stack([X.ravel(), Y.ravel()], axis=1)
        h, notch, dark, groove = self._at(Pq)
        # (Its rolls smoothed - no ridge where two meet, inside a corner;
        # then pressed together down each line: a cheek split by it too.)
        h = gaussian_filter(h.reshape(X.shape), BLUR / RES)
        self.H = h * notch.reshape(X.shape) - groove.reshape(X.shape)
        self.D = dark.reshape(X.shape)
        self.top = float(self.H.max())
        self.lo = float(self.H.min())
        self.xs, self.ys = xs, ys

    def _at(self, P):
        rolls = None
        notch = np.ones(len(P))
        dark = np.zeros(len(P))
        groove = np.zeros(len(P))
        for n, (q, s) in enumerate(self.lines):
            tree = cKDTree(q)
            d, i = tree.query(P)
            t = np.gradient(q, axis=0)
            t /= np.maximum(np.linalg.norm(t, axis=1, keepdims=True), 1e-9)
            off = P - q[i]
            sd = (off[:, 0] * t[i, 1] - off[:, 1] * t[i, 0]) * _side(q, s.get("up", (0, -1)))
            # (Faded in from each end: the skin rolled either side of it
            # by how far along it - as long as it is - its valley by how
            # far from the end, smooth all round.)
            e = s.get("end", 6.0)
            L = (len(q) - 1) * 0.1
            a = np.clip(i * 0.1 + off[:, 0] * t[i, 0] + off[:, 1] * t[i, 1], 0, L)
            u = np.clip(np.minimum(a, L - a) / e, 0, 1)
            fade = u * u * (3 - 2 * u)
            pinch = np.ones(len(P))
            for end in (q[0], q[-1]):
                u = np.clip(np.linalg.norm(P - end, axis=1) / e, 0, 1)
                pinch *= u * u * (3 - 2 * u)
            # (Not as even as a drawn line: deeper here, shallower there
            # along it, as skin creases - the same every time.)
            g = np.random.default_rng(17 + 7 * n)
            ph = g.uniform(0, 2 * np.pi, 3)
            wob = 1 + s.get("wob", WOB) * (
                0.55 * np.sin(a / 9.0 + ph[0]) + 0.3 * np.sin(a / 4.3 + ph[1]) + 0.15 * np.sin(a / 2.1 + ph[2])
            )
            fade = fade * wob
            H, Hd = s["H"], s.get("Hd", s["H"])
            W, Wd = s["W"], s.get("Wd", s["W"])
            c = s.get("cut", 1.2)
            # (Which side, smoothly across the line itself.)
            up = 0.5 + 0.5 * np.tanh(sd / c)
            r = (up * H * np.exp(-((d / W) ** 2)) + (1 - up) * Hd * np.exp(-((d / Wd) ** 2))) * fade
            rolls = r if rolls is None else _smax(rolls, r, 0.6)
            notch *= 1 - s.get("nick", 1.0) * pinch * np.clip(wob, 0, 1) * np.exp(-((d / c) ** 2))
            dark = np.maximum(dark, s.get("dark", 0.3) * pinch * wob * np.exp(-((d / s.get("dw", c * 1.4)) ** 2)))
            # (Down into his face along it, as wide as the picture of his
            # face shows - see headGeo.ts DEEP: a valley, not only skin
            # rolled up either side of a line too fine to see.)
            groove = np.maximum(groove, s.get("G", 0.0) * pinch * wob * np.exp(-((d / s.get("cg", 2.0)) ** 2)))
        h = np.zeros(len(P)) if rolls is None else rolls
        for c, r, H in self.blobs:
            u = ((P[:, 0] - c[0]) / r[0]) ** 2 + ((P[:, 1] - c[1]) / r[1]) ** 2
            b = H * np.clip(1 - u, 0, 1) ** 2
            h = _smax(h, b, 0.5) if self.lines else np.maximum(h, b)
        return h, notch, dark, groove

    def _grid(self, A, P):
        gx = (P[..., 0] - self.x0) / RES
        gy = (P[..., 1] - self.y0) / RES
        return map_coordinates(A, [gx.ravel(), gy.ravel()], order=3, mode="nearest").reshape(P.shape[:-1])

    def sculpt(self):
        def field(P):
            return P[..., 2] - self._grid(self.H, P)

        def shade(P):
            return np.clip(self._grid(self.D, P), 0, 1)

        box = (
            (float(self.xs[0]), float(self.xs[-1])),
            (float(self.ys[0]), float(self.ys[-1])),
            (-3.0, self.top + 3.0),
        )
        return field, shade, box

    def grids(self, res=1.0, soft=0.8):
        """Its height and how dark down in it, every `res` units over its
        box (x0, y0 its first point), each smoothed over `soft` first: as
        finely as his face's picture takes it (see headGeo.ts DEEP), not a
        line finer than its pixels (no stair-steps in the light on it)."""
        k = soft / RES
        H = gaussian_filter(self.H, k)
        D = gaussian_filter(self.D, k)
        xs = np.arange(self.xs[0], self.xs[-1], res)
        ys = np.arange(self.ys[0], self.ys[-1], res)
        X, Y = np.meshgrid(xs, ys, indexing="ij")
        P = np.stack([X, Y], axis=-1)
        # (Down to nothing at its box's edges: no step where it ends.)
        e = np.minimum.reduce([X - xs[0], xs[-1] - X, Y - ys[0], ys[-1] - Y]) / EDGE
        win = np.clip(e, 0, 1) ** 2 * (3 - 2 * np.clip(e, 0, 1))
        return float(xs[0]), float(ys[0]), self._grid(H, P) * win, np.clip(self._grid(D, P), 0, 1) * win
