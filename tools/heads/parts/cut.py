# A PART CUT FROM THE MAN HIMSELF (see ../man.py: a sculptor's head, the one
# every player's face is shaped by): some of his triangles - his nose, his
# ear - bent to a drawing's own shape, made in as many triangles as a level
# of detail has, each point facing as the sculpt does there and as dark as
# the rest of him leaves it.
import os
import sys

import bpy  # noqa: F401 (mathutils comes with it)
import kit
import numpy as np

sys.path.insert(0, os.path.join(kit.HERE, ".."))
import man  # noqa: E402

# (faces.js units to a mm of him; how much of his shade is on him: as
# headGeo.ts MAN_SHADE.)
UNIT = 400 / 230
SHADE = 0.85


def grid():
    kept = os.path.join(man.CACHE, "grid.npz")
    if not os.path.exists(kept):
        man.main()
    return dict(np.load(kept))


def whole():
    """All of him: his points, and his triangles facing out of him (his
    sculpt's up is his picture's down: the other way round)."""
    v, t, _ = man.load()
    return v, t[:, ::-1]


def pieces(v, t):
    """Those points of his used, and the triangles on them."""
    u, inv = np.unique(t, return_inverse=True)
    return u, inv.reshape(-1, 3)


def trimmed(x, y, t, poly):
    """Its cut edge laid along the outline it was cut by, not in steps from
    one of his triangles to the next (nor paid for as they are)."""
    e = np.sort(np.r_[t[:, [0, 1]], t[:, [1, 2]], t[:, [2, 0]]], axis=1)
    e, k = np.unique(e, axis=0, return_counts=True)
    rim = np.unique(e[k == 1])
    best = np.full(len(rim), np.inf)
    x, y = x.copy(), y.copy()
    px, py = x[rim], y[rim]
    for a, b in zip(poly, np.roll(poly, -1, 0)):
        ab = b - a
        if not ab.any():
            continue
        f = np.clip(((px - a[0]) * ab[0] + (py - a[1]) * ab[1]) / (ab @ ab), 0, 1)
        qx, qy = a[0] + f * ab[0], a[1] + f * ab[1]
        d = np.hypot(px - qx, py - qy)
        on = (d < best) & (d < 1.5)
        x[rim[on]], y[rim[on]] = qx[on], qy[on]
        best = np.minimum(best, d)
    return x, y


def from_edge(poly, x, y):
    """How far each point is from an outline."""
    d = np.full(len(x), np.inf)
    for a, b in zip(poly, np.roll(poly, -1, 0)):
        ab = b - a
        t = np.clip(((x - a[0]) * ab[0] + (y - a[1]) * ab[1]) / (ab @ ab), 0, 1)
        d = np.minimum(d, np.hypot(x - a[0] - t * ab[0], y - a[1] - t * ab[1]))
    return d


def shade_of(v, t, u):
    """How dark each point `u` of him is for the rest of him."""
    from mathutils.bvhtree import BVHTree

    tree = BVHTree.FromPolygons(v.tolist(), t.tolist())
    # (As dark as its neighbours, near enough: one in so many worked out.)
    n = man.turned(v, t)
    from scipy.spatial import cKDTree

    few = u[:: max(1, len(u) // 4000)]
    s = man.shaded(v[few], n[few], tree)
    d, i = cKDTree(v[few]).query(v[u], k=6)
    w = 1 / (d + 0.15) ** 2
    return (s[i] * w).sum(1) / w.sum(1)


def lods(v, t, shade, targets):
    """Him in fewer and fewer triangles, each point facing and shaded as
    the finest of him nearest it."""
    from mathutils.bvhtree import BVHTree

    tree = BVHTree.FromPolygons(v.tolist(), t.tolist())
    n = man.turned(v, t)
    out = []
    vv, tt = v, t
    for target in targets:
        vv, tt = kit.decimate(vv, tt, target)
        N, S = [], []
        for p in vv:
            at, _, k, _ = tree.find_nearest(p.tolist())
            a, b, c = v[t[k]]
            q = np.linalg.lstsq(np.vstack([np.c_[a, b, c], np.ones(3)]), np.r_[np.array(at), 1.0], rcond=None)[0]
            m = q @ n[t[k]]
            s = q @ shade[t[k]]
            if not np.linalg.norm(m) > 0.4:
                # (Folded flat there, its sides facing either way: out of him.)
                m, s = np.array([0.0, 0.0, 1.0]), shade[t[k]].max()
            N.append(m)
            S.append(s)
        N = np.array(N)
        out.append((vv, N / np.maximum(np.linalg.norm(N, axis=1, keepdims=True), 1e-9), np.clip(S, 0, 1), tt))
    return out
