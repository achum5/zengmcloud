# A TOOL, not part of the game: THE MAN EVERY 3D HEAD'S FACE IS SHAPED FROM -
# the head of Blender Studio's "Body Male - Realistic" (its Human Base
# Meshes, CC0), the same man the players' bodies are (see
# tools/court3d-body/human.py): his brow and the sockets under it, his
# cheekbones, the fold from his nose to his mouth, his lips, the hollow
# under them, his chin and the edge of his jaw, as a sculptor made them -
# where headGeo.ts had each a round swell of its own.
#
# The game does not draw this mesh: it is read off as a man's face is a
# height over a drawing of him (see src/ui/views/LiveGame/court3d/manHead.ts),
# and each player's own head is shaped by it, his drawing's eyes, nose,
# mouth, chin and outline each on the man's own - so he costs a phone no
# more to draw than before. Three things are kept out of it, each its own
# object on him: his nose (nose.py: cut from this same man, NOSE here is
# where), his ears (ear.py), his eyeballs (faceReal.ts).
#
#   python3 tools/heads/man.py        (needs pip install bpy scipy)
#
# writes public/img/heads/man.bin: "HMN1", the length of a JSON header (u32),
# the header (padded to 4), then its grids as it lists them. Units: mm - x
# out from his middle, y down from his crown, z forward of his ear canal.
# Rows a mm apart; across, `n` points from his middle to his edge, at
# x = edge * sin(pi/2 * i/(n-1)): closer as he turns away. The back of him
# the same way (`back`), a row every so many mm, fewer points across.
import json
import os
import struct
import urllib.request
import zipfile

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "..", "public", "img", "heads", "man.bin")
CACHE = os.environ.get("HEADS_CACHE", "/tmp/human-base-meshes")
BASE = "human-base-meshes-bundle-v1.4.1"
URL = f"https://download.blender.org/demo/asset-bundles/human-base-meshes/{BASE}.zip"
# His ear canal, forward of where the sculpt has 0 (mm).
CANAL = 49.0
CHIN = 230
N = 91
# The back of him: a row each so many mm, so many points across half of it.
BACK = {"step": 2, "n": 46}

# WHERE HE HAS EACH THING (mm, as read off him).
MARKS = {
    "crown": 0.0,
    "brow": 90.0,
    "eye": 112.5,
    "noseRoot": 99.0,
    "nose": 157.0,
    "mouth": 182.0,
    "chin": 230.0,
    # His eyes: the middle of each, its corners, its lids over and under the
    # line between them.
    "eyeX": 32.9,
    "eyeIn": [18.3, 115.0],
    "eyeOut": [48.7, 112.8],
    # Half his mouth.
    "mouthX": 29.6,
}


def load(cut=0.30):
    """His head and neck (mm), as finely as he is sculpted."""
    kept = os.path.join(CACHE, "head.npz")
    if os.path.exists(kept):
        d = np.load(kept)
        return d["v"], d["t"], d["eyes"]
    import bpy

    blend = os.path.join(CACHE, BASE, "human_base_meshes_bundle.blend")
    if not os.path.exists(blend):
        os.makedirs(CACHE, exist_ok=True)
        zipped = os.path.join(CACHE, f"{BASE}.zip")
        urllib.request.urlretrieve(URL, zipped)
        with zipfile.ZipFile(zipped) as z:
            z.extractall(CACHE)
    bpy.ops.wm.open_mainfile(filepath=blend)
    o = bpy.data.objects["GEO-body_male_realistic"]
    for m in o.modifiers:
        if m.type == "MULTIRES":
            m.levels = m.render_levels = 3
    dg = bpy.context.evaluated_depsgraph_get()
    dg.update()
    me = o.evaluated_get(dg).to_mesh()
    me.calc_loop_triangles()
    v = np.empty(len(me.vertices) * 3, np.float32)
    me.vertices.foreach_get("co", v)
    t = np.empty(len(me.loop_triangles) * 3, np.int32)
    me.loop_triangles.foreach_get("vertices", t)
    M = np.array(o.matrix_world)
    v = v.reshape(-1, 3) @ M[:3, :3].T + M[:3, 3]
    t = t.reshape(-1, 3)
    top = v[:, 2].max()
    t = t[(v[:, 2] > top - cut)[t].all(1)]
    u, inv = np.unique(t, return_inverse=True)
    v, t = v[u].astype(float), inv.reshape(-1, 3)
    eyes = []
    for s in "LR":
        e = bpy.data.objects[f"GEO-body_male_realistic.eye.{s}"]
        W = np.array(e.matrix_world)
        co = np.array([W[:3, :3] @ np.array(p.co) + W[:3, 3] for p in e.data.vertices])
        eyes.append(np.r_[(co.min(0) + co.max(0)) / 2, (np.ptp(co, axis=0) / 2).max()])
    eyes = np.array(eyes)
    mid = eyes[:, 0].mean()
    mm = lambda p: np.c_[(p[:, 0] - mid) * 1000, (top - p[:, 2]) * 1000, -p[:, 1] * 1000 - CANAL]
    v = mm(v)
    eyes = np.c_[mm(eyes[:, :3]), eyes[:, 3] * 1000]
    np.savez(kept, v=v, t=t, eyes=eyes)
    return v, t, eyes


def raster(P, t, W, H):
    """The nearest (largest z) of a mesh at each pixel - P in pixels."""
    z = np.full(W * H, -np.inf)
    a, b, c = P[t[:, 0]], P[t[:, 1]], P[t[:, 2]]
    lo = np.floor(np.minimum(np.minimum(a, b), c)[:, :2]).astype(int)
    hi = np.ceil(np.maximum(np.maximum(a, b), c)[:, :2]).astype(int)
    det = (b[:, 0] - a[:, 0]) * (c[:, 1] - a[:, 1]) - (b[:, 1] - a[:, 1]) * (c[:, 0] - a[:, 0])
    size = (hi - lo).max(1) + 1
    good = np.abs(det) > 1e-9
    for s in np.unique(size[good]):
        for k in np.array_split(np.where(good & (size == s))[0], max(1, int((size == s).sum() * s * s // 3000000 + 1))):
            gx, gy = np.meshgrid(np.arange(s), np.arange(s))
            gx = gx.ravel()[None] + lo[k, 0][:, None]
            gy = gy.ravel()[None] + lo[k, 1][:, None]
            x, y = gx + 0.5, gy + 0.5
            d = det[k][:, None]
            w1 = ((x - a[k, 0:1]) * (c[k, 1:2] - a[k, 1:2]) - (y - a[k, 1:2]) * (c[k, 0:1] - a[k, 0:1])) / d
            w2 = ((b[k, 0:1] - a[k, 0:1]) * (y - a[k, 1:2]) - (b[k, 1:2] - a[k, 1:2]) * (x - a[k, 0:1])) / d
            w0 = 1 - w1 - w2
            on = (w0 >= -1e-6) & (w1 >= -1e-6) & (w2 >= -1e-6) & (gx >= 0) & (gy >= 0) & (gx < W) & (gy < H)
            zz = w0 * a[k, 2:3] + w1 * b[k, 2:3] + w2 * c[k, 2:3]
            np.maximum.at(z, (gy * W + gx)[on], zz[on])
    return z.reshape(H, W)


def smooth(t):
    t = np.clip(t, 0.0, 1.0)
    return t * t * (3 - 2 * t)


# HIS EAR, side on (z, y: mm): what of him is it.
EAR = np.array([[8, 118], [6.5, 128], [8.5, 146], [8, 158], [2, 163], [-8, 160], [-20, 150], [-30, 137],
                [-32.5, 122], [-28, 108], [-18, 101], [-6, 100.5], [4, 107]], float)
# HIS NOSE, from in front (half of it: x, y): what of him is cut out of his
# face and made an object of its own - from between his brows down its
# sides, out round its wings, under it to his lip.
NOSE = np.array([[0, 99], [6, 101], [10.5, 108], [12.5, 116], [15, 124], [19, 133], [24, 141], [26.5, 149],
                 [25.5, 156], [20, 160.5], [12, 162], [5, 161.5], [0, 162]], float)


def inside(poly, x, y):
    out = np.zeros(np.shape(x), bool)
    j = len(poly) - 1
    for i in range(len(poly)):
        xi, yi = poly[i]
        xj, yj = poly[j]
        with np.errstate(divide="ignore", invalid="ignore"):
            out ^= ((yi > y) != (yj > y)) & (x < (xj - xi) * (y - yi) / (yj - yi) + xi)
        j = i
    return out


def filled(z, hole, w=None):
    """`z` with its hole filled as smoothly as the surface round it goes
    (biharmonic: its slope carried in from its edge, not only its height)."""
    from scipy.sparse import coo_matrix, vstack, diags
    from scipy.sparse.linalg import spsolve

    H, W = z.shape
    grow = hole.copy()
    for _ in range(3):
        g = grow.copy()
        g[1:] |= grow[:-1]; g[:-1] |= grow[1:]; g[:, 1:] |= grow[:, :-1]; g[:, :-1] |= grow[:, 1:]
        grow = g
    ids = -np.ones((H, W), int)
    ys, xs = np.where(hole)
    ids[ys, xs] = np.arange(len(ys))
    # (The Laplacian at each point in and just round it, squared.)
    ring = hole.copy()
    ring[1:] |= hole[:-1]; ring[:-1] |= hole[1:]; ring[:, 1:] |= hole[:, :-1]; ring[:, :-1] |= hole[:, 1:]
    ry, rx = np.where(ring & np.isfinite(z) | hole)
    r, c, d = [], [], []
    b = np.zeros(len(ry))
    row = np.arange(len(ry))
    for dy, dx, k in ((0, 0, -4), (1, 0, 1), (-1, 0, 1), (0, 1, 1), (0, -1, 1)):
        y = np.clip(ry + dy, 0, H - 1)
        # (His middle a mirror.)
        x = np.abs(rx + dx)
        x = np.clip(x, 0, W - 1)
        i = ids[y, x]
        on = i >= 0
        r.append(row[on]); c.append(i[on]); d.append(np.full(on.sum(), float(k)))
        b[~on] -= k * z[y, x][~on]
    A = coo_matrix((np.concatenate(d), (np.concatenate(r), np.concatenate(c))), shape=(len(ry), len(ys))).tocsr()
    good = np.isfinite(b)
    A, b = A[good], b[good]
    out = z.copy()
    out[ys, xs] = spsolve((A.T @ A).tocsc(), A.T @ b)
    return out


def ear_faces(v, t):
    """Which of his triangles are his ear's: side on in its outline, and
    standing out of the side of his head there."""
    c = v[t].mean(1)
    return inside(EAR, c[:, 2], c[:, 1]) & (np.abs(c[:, 0]) > 60)


PX = 4  # (pixels a mm, the front of him.)


def front(v, t, eyes):
    """The front of him as a height (z) over a grid of half of him - both
    halves' mean - PX points a mm, without his ears; and, with his eyes in."""
    W, H = 110 * PX, (CHIN + 6) * PX
    t = t[~ear_faces(v, t)]
    # (His eyeballs, in his eyes' openings: a ball's front.)
    zs = []
    for s in (1, -1):
        P = np.c_[v[:, 0] * s * PX, v[:, 1] * PX, v[:, 2]]
        z = raster(P, t, W, H)
        X, Y = np.meshgrid((np.arange(W) + 0.5) / PX, (np.arange(H) + 0.5) / PX)
        ex, ey, ez, r = eyes[0 if s > 0 else 1]
        q = r * r - (X - abs(ex)) ** 2 - (Y - ey) ** 2
        ball = np.where(q > 0, ez + np.sqrt(np.maximum(q, 0)), -np.inf)
        zs.append(np.maximum(z, ball))
    return np.where(np.isfinite(zs[0]) & np.isfinite(zs[1]), (zs[0] + zs[1]) / 2, np.maximum(zs[0], zs[1]))


def edge_of(z):
    """Each row's edge: his outline from in front - along his jaw, where
    his face ends over his neck behind it - and how far forward he is there."""
    H, W = z.shape
    edge = np.zeros(CHIN + 1)
    side = np.zeros(CHIN + 1)
    for y in range(CHIN + 1):
        r = z[min(H - 1, y * PX + PX // 2)]
        ok = np.where(np.isfinite(r))[0]
        if len(ok) == 0:
            continue
        x = ok[-1]
        if y >= 186:
            step = -np.diff(r[: x + 1])
            k = np.where(step > 3.0)[0]
            if len(k):
                x = k[0]
        edge[y] = (x + 1) / PX
        side[y] = r[max(0, x - 1)]
    return edge, side


def grid(v, t, eyes):
    """Him as the game has him: his height over his own front, a row a mm
    down him, N points across half of each row (see the top) - his nose and
    his ears not on him; how wide each row is, how far forward its edge."""
    from scipy.ndimage import gaussian_filter, gaussian_filter1d, grey_closing, map_coordinates

    z = front(v, t, eyes)
    # (Into his mouth between his lips, no further than so fine a line.)
    m = np.s_[174 * PX : 191 * PX, : 34 * PX]
    z[m] = grey_closing(np.where(np.isfinite(z[m]), z[m], -99.0), size=(7, 1), mode="nearest")
    edge, side = edge_of(z)
    ys = np.arange(CHIN + 1)
    edge[CHIN] = 9.0
    side[CHIN] = side[CHIN - 1]
    edge[0] = 6.0
    # (Beside his ears: his head's own edge under them, from over them to
    # under them.)
    fit = ((ys > 80) & (ys < 97)) | ((ys > 166) & (ys < 178))
    p = np.polyfit(ys[fit], edge[fit], 3)
    k = smooth((ys - 90) / 10) * (1 - smooth((ys - 165) / 8))
    edge = edge * (1 - k) + np.polyval(p, ys) * k
    keep = (ys < 100) | (ys > 166)
    side = np.interp(
        ys, np.sort(np.r_[ys[keep], 118, 140]), np.r_[side[ys < 100], -4.0, 8.0, side[ys > 166]])
    side = gaussian_filter1d(side, 3.0)
    edge = np.where(ys < 12, edge, gaussian_filter1d(edge, 1.0))
    # (Onto the grid: off a height with nothing past its edge.)
    s = np.sin(np.pi / 2 * np.arange(N) / (N - 1))
    G = np.empty((CHIN + 1, N))
    hole = np.zeros(G.shape, bool)
    for y in ys:
        x = edge[y] * s
        row = np.clip(y * PX + PX // 2, 0, z.shape[0] - 1)
        r = z[row]
        f = np.clip(x * PX - 0.5, 0, len(r) - 1)
        i = np.minimum(np.floor(f).astype(int), len(r) - 2)
        a, b = r[i], r[i + 1]
        g = np.where(np.isfinite(a) & np.isfinite(b), a + (b - a) * (f - i), -np.inf)
        G[y] = g
        # (Past his face's edge there, or his ear's place: not him.)
        bad = (~np.isfinite(g) | (g < side[y] - 0.5)) & (s > 0.6)
        if 98 < y < 166:
            bad |= inside(EAR + [3.0, 0], g, np.full(N, float(y))) & (x > 55)
        first = np.where(bad)[0]
        if len(first):
            hole[y, first[0] :] = True
    G[:, -1] = side
    hole[:, -1] = False
    # (From where he is last read there, as he was going, round to his edge -
    # and smoothly down him.)
    G = np.where(hole | ~np.isfinite(G), np.nan, G)
    for y in ys:
        ok = np.isfinite(G[y])
        i0 = np.where(ok[:-1])[0][-1] - 1
        if i0 >= N - 3:
            G[y] = np.interp(np.arange(N), np.where(ok)[0], G[y][ok])
            continue
        inner = ok & (np.arange(N) <= i0)
        G[y] = np.interp(np.arange(N), np.where(inner)[0], G[y][inner])
        m = G[y, i0] - G[y, i0 - 1]
        span = N - 1 - i0
        q = np.arange(span + 1) / span
        a, b = G[y, i0], side[y]
        end = (b - a) / span * 1.2
        G[y, i0:] = (
            (2 * q**3 - 3 * q**2 + 1) * a + (q**3 - 2 * q**2 + q) * m * span
            + (3 * q**2 - 2 * q**3) * b + (q**3 - q**2) * end * span
        )
        hole[y, i0 + 1 :] = True
    w = gaussian_filter((hole & (ys[:, None] > 94) & (ys[:, None] < 172)).astype(float), 1.5)
    G = G * (1 - w) + gaussian_filter(G, (8.0, 3.0)) * w
    # HIS NOSE out of his face: what is left as a man's face is where his
    # nose is none - and it by itself, how far out of that each point is.
    X = edge[:, None] * s[None]
    nose = inside(NOSE, X, np.broadcast_to(ys[:, None], X.shape).astype(float))
    face = filled(np.where(nose, 0, G), nose)
    # HIS MOUTH SET BACK: this man's lips stand 8 mm out past the line from the
    # foot of his nose to his chin, further than most men's (3.5 upper, 2.2
    # lower, Legan and Burstone's; up to 6 in Black men's norms, Flynn) - on
    # every head, under many a smaller nose than his, that was a muzzle. The
    # arch of his teeth so far back, all of it, easing out to his cheeks.
    face = face - SET_BACK * np.exp(-(((ys[:, None] - 183) / 15.0) ** 4)) * np.exp(-((s[None] / 0.6) ** 4))
    # HIS LIPS: laid straight - the line between them a level one, for the
    # game to lay along his own (see manHead.ts) - and how much of each
    # point is lip.
    Yg = np.broadcast_to(ys[:, None], X.shape).astype(float)
    line = np.interp(X, *LIPS["line"]) - MARKS["mouth"]
    off = line * np.exp(-(((Yg - MARKS["mouth"]) / 11) ** 2))
    at = [Yg + off, np.broadcast_to(np.arange(N)[None], X.shape)]
    face = map_coordinates(face, at, order=3, mode="nearest")
    Ys = Yg + off
    top = np.interp(X, *LIPS["top"])
    low = np.interp(X, *LIPS["low"])
    lip = smooth((Ys - top) / 1.4 + 0.5) * smooth((low - Ys) / 1.4 + 0.5) * smooth((MARKS["mouthX"] + 0.6 - X) / 2.0)
    return dict(whole=G, face=face, edge=edge, side=side, nose=nose, X=X, lip=lip)


# HIS NECK IS HIS BODY'S (see meshBody.ts), up into his head: the back of him
# here his own down to so far (mm down him) - his skull, in under it to the
# nape of his neck, the cords of his neck behind his jaw - and from there in
# under the neck's, forward to his throat and along under his jaw to his
# chin's foot: so much of the way back from his jaw's edge to his nape.
NAPE = ([0, 155, 170, 180, 187, 195, 203, 212, 222, 228, 230], [1, 1, 0.96, 0.89, 0.81, 0.69, 0.52, 0.35, 0.17, 0.07, 0.04])


def behind(v, t, g):
    """The back of him, over the same rows and as far across as his front:
    how far forward he is there (mm, under 0 behind his ear canal)."""
    from scipy.ndimage import gaussian_filter

    W, H = 110 * PX, (CHIN + 6) * PX
    t = t[~ear_faces(v, t)]
    a, b = (raster(np.c_[v[:, 0] * s * PX, v[:, 1] * PX, -v[:, 2]], t, W, H) for s in (1, -1))
    z = -np.where(np.isfinite(a) & np.isfinite(b), (a + b) / 2, np.maximum(a, b))
    n = BACK["n"]
    s = np.sin(np.pi / 2 * np.arange(n) / (n - 1))
    out = np.empty((CHIN + 1, n))
    for y in range(CHIN + 1):
        side = g["side"][y]
        x = g["edge"][y] * s
        r = z[y * PX + PX // 2]
        r = r[np.clip((x * PX).astype(int), 0, W - 1)]
        # (Where it is read: not past him, not through where his ear was.)
        ok = np.isfinite(r) & (r < side - 4) & (s < 0.94)
        ok[0] = True
        r = np.where(np.isfinite(r), r, side)
        out[y] = np.interp(np.arange(n), np.r_[np.where(ok)[0], n - 1], np.r_[r[ok], side])
    out = gaussian_filter(out, (2.5, 0.8), mode="nearest")
    f = np.interp(np.arange(CHIN + 1), *NAPE)[:, None]
    side = g["side"][:, None]
    return side + (np.minimum(out, side) - side) * f


SET_BACK = 3.5
# HIS LIPS' edges and the line between them, out from his middle (x, y: mm).
LIPS = {
    "top": ([0, 2.5, 6.1, 10, 15.5, 22, 28.9], [175.0, 174.0, 172.6, 173.4, 175.6, 178.9, 182.6]),
    "line": ([0, 6, 13, 22, 29, 34], [181.9, 181.7, 181.8, 183.1, 182.9, 182.4]),
    "low": ([0, 9, 15.5, 22, 28.9], [191.7, 190.8, 188.9, 186.4, 183.2]),
}


def rays(n):
    i = np.arange(n) + 0.5
    r = np.sqrt(i / n)
    a = i * np.pi * (3 - np.sqrt(5))
    return np.stack([r * np.cos(a), r * np.sin(a), np.sqrt(1 - r * r)], -1)


# THE LIGHTS OVER THE COURT (see meshGl.ts realLit): from over him, a
# little ahead; as broad as rows of them are.
KEY = np.array([0.0, -1.0, 0.45]) / np.hypot(1.0, 0.45)


def shaded(P, Nn, tree, n=56, near=1.0, reach=45.0, ao=0.62, key=0.4):
    """How dark each point is (0 - 1) for what of him stands over it: how
    much of the light from all round is kept off it, and of the lights over
    the court. Points and tree in mm, `Nn` which way each faces."""
    from mathutils import Vector

    D = rays(n)
    K = rays(20) * [0.5, 0.5, 1]
    kx = np.array([1.0, 0, 0])
    kz = np.cross(KEY, kx)
    K = K[:, :1] * kx + K[:, 1:2] * kz + K[:, 2:] * KEY
    K /= np.linalg.norm(K, axis=1, keepdims=True)
    out = np.zeros(len(P))
    for i, (p, m) in enumerate(zip(P, Nn)):
        a = np.cross(m, [0.0, 1.0, 0.0])
        l = np.linalg.norm(a)
        a = a / l if l > 1e-3 else np.array([1.0, 0, 0])
        b = np.cross(m, a)
        o = Vector(p + m * near * 0.5)
        shut = 0.0
        for q in D:
            hit = tree.ray_cast(o, Vector(q[0] * a + q[1] * b + q[2] * m), reach)
            if hit[0] is not None:
                shut += 1 - (hit[3] / reach) ** 1.5
        dark = 0.0
        # (Facing away from them it has none of them to lose.)
        lit = smooth((m @ KEY + 0.1) / 0.35)
        if lit > 0:
            for q in K:
                hit = tree.ray_cast(o, Vector(q), reach)
                if hit[0] is not None:
                    dark += lit * (1 - (hit[3] / reach) ** 1.5)
        # (An open face keeps a little off itself: from nothing at so much.)
        s = np.clip((shut / n - 0.03) / 0.97, 0, 1)
        out[i] = 1 - (1 - ao * s) * (1 - key * dark / len(K))
    return out


def sheet(g, edge):
    """His front as triangles, both sides of him."""
    Y = np.repeat(np.arange(CHIN + 1.0)[:, None], N, 1)
    X = edge[:, None] * np.sin(np.pi / 2 * np.arange(N) / (N - 1))[None]
    v = np.r_[np.c_[X.ravel(), Y.ravel(), g.ravel()], np.c_[-X.ravel(), Y.ravel(), g.ravel()]]
    i = np.arange(CHIN * N).reshape(CHIN, N)[:, :-1].ravel()
    t = np.r_[np.c_[i, i + 1, i + N], np.c_[i + 1, i + N + 1, i + N]]
    return v, np.r_[t, t[:, ::-1] + (CHIN + 1) * N]


def turned(v, t):
    f = np.cross(v[t[:, 1]] - v[t[:, 0]], v[t[:, 2]] - v[t[:, 0]])
    n = np.zeros_like(v)
    for k in range(3):
        np.add.at(n, t[:, k], f)
    return n / np.maximum(np.linalg.norm(n, axis=1, keepdims=True), 1e-9)


def write(path, g, shade):
    face = np.round(g["face"] * 64).astype("<i2")
    rows = np.round(np.c_[g["edge"], g["side"]] * 64).astype("<i2")
    blobs = {
        "rows": rows.tobytes(),
        "z": face.tobytes(),
        "shade": np.round(np.clip(shade, 0, 1) * 255).astype("u1").tobytes(),
        "lip": np.round(np.clip(g["lip"], 0, 1) * 255).astype("u1").tobytes(),
        "back": np.round(g["back"][:: BACK["step"]] * 64).astype("<i2").tobytes(),
    }
    at, off = {}, 0
    for k, b in blobs.items():
        at[k] = off
        off += len(b) + (-len(b)) % 4
    head = json.dumps({"q": 64, "n": N, "rows": CHIN + 1, "at": at, "marks": MARKS, "back": BACK}, separators=(",", ":")).encode()
    head += b" " * (-len(head) % 4)
    with open(path, "wb") as f:
        f.write(b"HMN1" + struct.pack("<I", len(head)) + head)
        for b in blobs.values():
            f.write(b + b"\0" * (-len(b) % 4))
    print(path, os.path.getsize(path))


def nose_faces(v, t, g):
    """Which of his triangles are his nose's - in NOSE from in front, out of
    his face as it is without it (`up`: how far, for each of his points) -
    not what is behind it."""
    from scipy.sparse import coo_matrix
    from scipy.sparse.csgraph import connected_components

    up = v[:, 2] - on_grid(g, g["face"])(v[:, 0], v[:, 1])
    c = v[t].mean(1)
    on = np.where(inside(NOSE, np.abs(c[:, 0]), c[:, 1]) & (up[t].min(1) > -14))[0]
    f = t[on]
    A = coo_matrix((np.ones(len(f) * 2), (np.r_[f[:, 0], f[:, 1]], np.r_[f[:, 1], f[:, 2]])), shape=(len(v), len(v)))
    lab = connected_components(A, directed=False)[1][f[:, 0]]
    return on[lab == np.bincount(lab).argmax()], up


def on_grid(g, f):
    """What a grid of him has at (x, y), mm."""
    from scipy.interpolate import RegularGridInterpolator

    ys = np.arange(CHIN + 1.0)
    at = RegularGridInterpolator((ys, np.arange(N)), f, bounds_error=False, fill_value=None)
    return lambda x, y: at(np.c_[
        np.clip(y, 0, CHIN), np.arcsin(np.clip(np.abs(x) / np.interp(y, ys, g["edge"]), 0, 1)) / (np.pi / 2) * (N - 1)])


def main():
    import bpy  # noqa: F401 (mathutils comes with it)
    from mathutils.bvhtree import BVHTree
    from scipy.ndimage import distance_transform_edt, gaussian_filter

    v, t, eyes = load()
    g = grid(v, t, eyes)
    V, T = sheet(g["face"], g["edge"])
    # (In the shade of his nose too: his lip under it, his face beside it.)
    on, up = nose_faces(v, t, g)
    on = on[up[t[on]].min(1) > 0.4]
    tree = BVHTree.FromPolygons(np.r_[V, v].tolist(), np.r_[T, t[on] + len(V)].tolist())
    half = (CHIN + 1) * N
    shade = shaded(V[:half], turned(V, T)[:half], tree).reshape(CHIN + 1, N)
    # (Out at his edge as just in from it: what is there is not his face's.)
    shade[:, -9:] = np.median(shade[:, -14:-8], axis=1)[:, None]
    # (Under his nose itself none: his nose has its own. Out from its foot
    # into it, away.)
    under = on_nose(g, v, t, on)
    deep = distance_transform_edt(under)
    near = distance_transform_edt(under, return_indices=True)[1]
    shade = np.where(under, shade[near[0], near[1]] * (1 - smooth((deep - 1) / 3)), shade)
    shade = gaussian_filter(shade, (0.8, 0.8))
    g["shade"] = shade
    g["back"] = behind(v, t, g)
    np.savez(os.path.join(CACHE, "grid.npz"), **g)
    write(OUT, g, shade)


def on_nose(g, v, t, on):
    """Which points of the grid his nose is over."""
    ys = np.broadcast_to(np.arange(CHIN + 1.0)[:, None], g["X"].shape)
    z = raster(np.c_[np.abs(v[:, 0]) * PX, v[:, 1] * PX, v[:, 2]], t[on], 110 * PX, (CHIN + 6) * PX)
    return np.isfinite(z[(ys * PX).astype(int) + PX // 2, np.clip((g["X"] * PX).astype(int), 0, 110 * PX - 1)])


if __name__ == "__main__":
    main()
