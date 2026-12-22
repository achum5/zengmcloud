"""THE SEAMS IN A ROOM'S BAKED LIGHT, CLOSED: python seams.py <room>:<material>,<material> ...
- of what is made of those (all of it, if unsaid) - reads
public/img/team-day/<room>.bin and its -light.webp, writes the picture again.

A room's faces are cut into pieces to lay them out on its light's picture,
and two pieces that meet on a bend that isn't an edge (the funnel round a
plane's window, a rounded soffit) each kept the light of its own texels:
a jagged step where they meet. Here each such meeting is asked to be the
same light on both its sides, and what that changes let out over the whole
of each piece (its own light's shapes kept: least squares on what the light
does from each texel to the next), so no line is left. The same picture, the
same size: nothing more for a phone to hold.
"""

import gzip
import io
import os
import struct
import sys

import numpy as np
from PIL import Image
from scipy.sparse import coo_matrix, diags
from scipy.sparse.linalg import cg

HERE = os.path.dirname(os.path.abspath(__file__))
ROOMS = os.path.join(HERE, "..", "..", "public", "img", "team-day")
# A piece of this many texels keeps its own light; faces that bend less than
# BEND from one to the next are one surface.
BIG = 400.0
BEND = np.cos(np.radians(float(os.environ.get("BEND", "50"))))


def read(path):
    raw = open(path, "rb").read()
    b = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    nv, ni = struct.unpack_from("<II", b, 8)
    unit = struct.unpack_from("<f", b, 20)[0]
    ib, lm, na, nm = struct.unpack_from("<IIII", b, 32)
    at = 60 + na * 4
    mats = b[at:].split(b"\0", nm)[:nm]
    at += sum(len(m) + 1 for m in mats)
    at = (at + 3) // 4 * 4
    raw = np.frombuffer(b, "<i2", nv * 4, at).reshape(-1, 4)
    pos, made = raw[:, :3], [mats[m].decode() for m in raw[:, 3] & 255]
    at += nv * 12
    uv = np.frombuffer(b, "<u2", nv * 2, at).reshape(-1, 2) / 65535.0
    at += nv * 4
    idx = np.frombuffer(b, "<u4" if ib == 4 else "<u2", ni, at).reshape(-1, 3).astype(np.int64)
    return pos.astype(np.int64), pos * unit, uv, idx, np.array(made), lm


def seams(name, only):
    ipos, pos, uv, idx, made, lm = read(f"{ROOMS}/{name}.bin")
    file = f"{ROOMS}/{name}-light.webp"
    pic = np.asarray(Image.open(file).convert("RGB")).astype(np.float64) / 255.0
    n = pic.shape[0]
    # (As it is drawn: the square of what is in the picture is the light.)
    base, cove = pic[:, :n] ** 2, pic[:, n:, :1] ** 2
    light = np.concatenate([base, cove], axis=2).reshape(-1, 4)
    _, weld = np.unique(ipos, axis=0, return_inverse=True)
    weld = weld.reshape(-1)
    if only:
        idx = idx[np.isin(made[idx[:, 0]], only)]
    T = pos[idx]
    nor = np.cross(T[:, 1] - T[:, 0], T[:, 2] - T[:, 0])
    size = np.linalg.norm(nor, axis=1)
    nor /= np.maximum(size, 1e-12)[:, None]
    edges = {}
    for k in range(3):
        a, b = idx[:, k], idx[:, (k + 1) % 3]
        for f, (x, y) in enumerate(zip(a, b)):
            if size[f] < 1e-9 or weld[x] == weld[y]:
                continue
            if weld[x] > weld[y]:
                x, y = y, x
            edges.setdefault((weld[x], weld[y]), []).append((f, x, y))
    A, B = [], []
    for sides in edges.values():
        if len(sides) != 2:
            continue
        (f, a, b), (g, c, d) = sides
        # (Wound either way round: the same surface if they face much the
        # same way.)
        if nor[f] @ nor[g] < BEND:
            continue
        p0, p1, q0, q1 = uv[a], uv[b], uv[c], uv[d]
        if np.abs(p0 - q0).max() * n < 0.3 and np.abs(p1 - q1).max() * n < 0.3:
            continue
        m = int(np.ceil(max(np.abs(p1 - p0).max(), np.abs(q1 - q0).max()) * n * 2)) + 1
        t = (np.arange(m) + 0.5)[:, None] / m
        A.append(p0 + (p1 - p0) * t)
        B.append(q0 + (q1 - q0) * t)
    if not A:
        print(name, "no seams")
        return
    A, B = np.concatenate(A), np.concatenate(B)

    def rows(p):
        x = np.clip(p[:, 0] * n - 0.5, 0, n - 1.001)
        y = np.clip(p[:, 1] * n - 0.5, 0, n - 1.001)
        i, j = np.floor(x).astype(int), np.floor(y).astype(int)
        u, v = x - i, y - j
        at = np.stack([j * n + i, j * n + i + 1, (j + 1) * n + i, (j + 1) * n + i + 1], 1)
        w = np.stack([(1 - u) * (1 - v), u * (1 - v), (1 - u) * v, u * v], 1)
        return at, w

    ra, wa = rows(A)
    rb, wb = rows(B)
    k = len(A)
    row = np.repeat(np.arange(k), 4)
    S = coo_matrix((np.concatenate([wa.ravel(), -wb.ravel()]), (np.concatenate([row, row]), np.concatenate([ra.ravel(), rb.ravel()]))), shape=(k, n * n)).tocsr()
    # Which texels are on the same piece: those a face covers, tied to the
    # next along and the next down.
    owner = np.full((n, n), -1, dtype=np.int64)
    par = np.arange(len(pos))

    def root(v):
        while par[v] != v:
            par[v] = par[par[v]]
            v = par[v]
        return v

    for x, y, z in idx:
        x, y, z = root(x), root(y), root(z)
        par[y] = x
        par[root(z)] = x
    # (A piece in two halves with points of their own but the same place on
    # the picture: one piece.)
    spot = {}
    for v in range(len(pos)):
        key = (weld[v], round(uv[v, 0] * 65535), round(uv[v, 1] * 65535))
        if key in spot:
            par[root(v)] = root(spot[key])
        else:
            spot[key] = v
    P = uv[idx] * n - 0.5
    for f in range(len(idx)):
        t = P[f]
        lo, hi = np.floor(t.min(0)).astype(int) - 1, np.ceil(t.max(0)).astype(int) + 1
        lo, hi = np.maximum(lo, 0), np.minimum(hi, n - 1)
        xs, ys = np.meshgrid(np.arange(lo[0], hi[0] + 1), np.arange(lo[1], hi[1] + 1))
        d = (t[1, 1] - t[2, 1]) * (t[0, 0] - t[2, 0]) + (t[2, 0] - t[1, 0]) * (t[0, 1] - t[2, 1])
        if abs(d) < 1e-9:
            continue
        l0 = ((t[1, 1] - t[2, 1]) * (xs - t[2, 0]) + (t[2, 0] - t[1, 0]) * (ys - t[2, 1])) / d
        l1 = ((t[2, 1] - t[0, 1]) * (xs - t[2, 0]) + (t[0, 0] - t[2, 0]) * (ys - t[2, 1])) / d
        l2 = 1 - l0 - l1
        # (And a texel's width past it: what its edge is drawn with.)
        px = 1.0 * np.array([np.hypot(*(t[1] - t[2])), np.hypot(*(t[2] - t[0])), np.hypot(*(t[0] - t[1]))]) / abs(d)
        inside = (l0 >= -px[0]) & (l1 >= -px[1]) & (l2 >= -px[2])
        core = (l0 >= 0) & (l1 >= 0) & (l2 >= 0)
        r = root(idx[f, 0])
        at = owner[ys, xs]
        owner[ys, xs] = np.where(core | (inside & (at < 0)), r, at)
    o = owner.ravel()
    ids = np.arange(n * n).reshape(n, n)
    pairs = []
    for a, b in ((ids[:, :-1], ids[:, 1:]), (ids[:-1], ids[1:])):
        a, b = a.ravel(), b.ravel()
        same = (o[a] >= 0) & (o[a] == o[b])
        pairs.append((a[same], b[same]))
    a = np.concatenate([p[0] for p in pairs])
    b = np.concatenate([p[1] for p in pairs])
    e = len(a)
    r = np.arange(e)
    G = coo_matrix((np.concatenate([np.ones(e), -np.ones(e)]), (np.concatenate([r, r]), np.concatenate([a, b]))), shape=(e, n * n)).tocsr()
    # The change asked for: the seams closed, as smooth as can be over each
    # piece, as little as can be - the least of all to a big piece, whose
    # own light there is room for (a wall holds, a bevel's strip or a
    # funnel's sliver by it comes to it).
    many = np.bincount(o[o >= 0], minlength=len(pos))
    hold = np.where(o >= 0, 0.004 + np.minimum(1.0, many[o] / BIG) ** 2 * 2.0, 1.0)
    M = 6.0 * (S.T @ S) + G.T @ G + diags(hold)
    D = diags(1 / M.diagonal())
    gap = S @ light
    out = light.copy()
    for c in range(4):
        d, _ = cg(M, -6.0 * (S.T @ gap[:, c]), rtol=1e-4, maxiter=400, M=D)
        out[:, c] = np.maximum(0, light[:, c] + d)
    left = S @ out
    print(f"{name}: {k} places on seams, apart {np.abs(gap[:, :3]).mean():.4f} -> {np.abs(left[:, :3]).mean():.4f}")
    base = np.sqrt(np.clip(out[:, :3], 0, 1)).reshape(n, n, 3)
    cove = np.sqrt(np.clip(out[:, 3:], 0, 1)).reshape(n, n, 1).repeat(3, 2)
    px = (np.concatenate([base, cove], 1) * 255 + 0.5).astype(np.uint8)
    buf = io.BytesIO()
    Image.fromarray(px).save(buf, "WEBP", quality=90, method=6)
    open(os.environ.get("OUT", file), "wb").write(buf.getvalue())
    print(" ", len(buf.getvalue()), "bytes")


for arg in sys.argv[1:]:
    name, _, only = arg.partition(":")
    seams(name, only.split(",") if only else [])
