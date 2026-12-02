#!/usr/bin/env python3
# THE SCULPTED HEAD the game's 3D heads are shaped from (see
# src/ui/views/LiveGame/court3d/headSculpt.ts): a real man's head - MakeHuman's
# hm08 base mesh, an average young man (its African, European and Asian
# targets a third each: his face's features come from his drawing, not from
# his skin) - his head and the top of his neck, where on it each landmark is,
# his eyeballs, his ears, lips and lids, and the few targets the game still bends
# it by (his ears' size; his nose's depth, hump, tip, wings and bridge; his
# mouth's corners up or down). Three meshes of it,
# fine to plain, each a set of the same points.
#
# MakeHuman's base mesh and targets are CC0 1.0 (MakeHuman LICENSE.md,
# section C: "The base mesh and proxies, Targets and modifiers ... released
# under CC0 1.0 Universal"). Fetched from its repository, kept in a cache.
#
#   python3 tools/heads/sculpt.py [cache dir]
#
# writes public/img/heads/sculpt.bin: "HSB1", the length of a JSON header
# (u32), the header (padded to 4 bytes), then its blocks as it lists them.
import heapq
import json
import os
import struct
import sys
import urllib.request

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "..", "public", "img", "heads", "sculpt.bin")
CACHE = sys.argv[1] if len(sys.argv) > 1 else "/tmp/makehuman-cache"
RAW = "https://raw.githubusercontent.com/makehumancommunity/makehuman/master/makehuman/data/"
RACE = {
    "macrodetails/african-male-young": 1 / 3,
    "macrodetails/caucasian-male-young": 1 / 3,
    "macrodetails/asian-male-young": 1 / 3,
}
EAR_TARGETS = [f"ears/{s}-ear-scale-{k}" for s in "rl" for k in ("incr", "decr")]
NOSE_TARGETS = [
    f"nose/nose-{k}"
    for k in (
        "scale-depth-incr", "scale-depth-decr", "hump-incr", "hump-decr",
        "point-up", "point-down", "point-width-incr", "point-width-decr",
        "flaring-incr", "flaring-decr", "width1-incr", "width1-decr",
        "width2-incr", "width2-decr",
    )
]
MOUTH_TARGETS = ["mouth/mouth-angles-up", "mouth/mouth-angles-down"]
# (Kept with the game: what it bends him by.)
KEPT = EAR_TARGETS + NOSE_TARGETS + MOUTH_TARGETS
# His profile's points: the base mesh's own (the same in every MakeHuman
# head) - nasion, nose tip, subnasale, upper lip, stomion, lower lip, the
# fold under it, pogonion, menton, crown.
PROF = dict(nasion=133, tip=297, sub=5072, ul=455, stomion=474, ll=495,
            fold=491, pog=733, menton=5225, crown=881)
# His neck, kept so far under his chin (dm).
NECK = 0.3
# How many triangles each of his meshes, the finest all of them.
LODS = [None, 2800, 1000]


def fetch(rel):
    path = os.path.join(CACHE, rel)
    if not os.path.exists(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with urllib.request.urlopen(RAW + rel, timeout=60) as r:
            data = r.read()
        with open(path, "wb") as f:
            f.write(data)
    return path


def load_obj():
    V, F, G = [], [], []
    g = None
    for line in open(fetch("3dobjs/base.obj")):
        if line.startswith("v "):
            V.append([float(x) for x in line.split()[1:4]])
        elif line.startswith("g "):
            g = line.split()[1]
        elif line.startswith("f "):
            F.append([int(p.split("/")[0]) - 1 for p in line.split()[1:]])
            G.append(g)
    return np.array(V), F, G


def target(name):
    idx, d = [], []
    for line in open(fetch(f"targets/{name}.target")):
        if line.startswith("#") or not line.strip():
            continue
        p = line.split()
        idx.append(int(p[0]))
        d.append([float(x) for x in p[1:4]])
    return np.array(idx, dtype=int).reshape(-1), np.array(d).reshape(-1, 3)


def tris(faces):
    out = []
    for f in faces:
        out += [[f[0], f[1], f[2]], [f[0], f[2], f[3]]] if len(f) == 4 else [f[:3]]
    return np.array(out)


# WHERE EACH EYE IS OPEN, seen from in front: which of the triangles nearest
# the camera there are his eyeball's, on a grid over it.
def eye_opening(V, lids, ball, c):
    box = (c[0] - 0.25, c[0] + 0.25, c[1] - 0.2, c[1] + 0.2)
    W = 400
    H = int(W * (box[3] - box[2]) / (box[1] - box[0]))
    zb = np.full((H, W), -np.inf)
    ib = np.zeros((H, W), int)
    sx = (V[:, 0] - box[0]) / (box[1] - box[0]) * W
    sy = (box[3] - V[:, 1]) / (box[3] - box[2]) * H
    for T, tid in ((lids, 0), (ball, 1)):
        for t in T:
            x, y, z = sx[t], sy[t], V[t, 2]
            a0, a1 = max(int(x.min()), 0), min(int(x.max()) + 1, W - 1)
            b0, b1 = max(int(y.min()), 0), min(int(y.max()) + 1, H - 1)
            if a1 < a0 or b1 < b0:
                continue
            d = (y[1] - y[2]) * (x[0] - x[2]) + (x[2] - x[1]) * (y[0] - y[2])
            if abs(d) < 1e-12:
                continue
            gx, gy = np.meshgrid(np.arange(a0, a1 + 1) + 0.5, np.arange(b0, b1 + 1) + 0.5)
            a = ((y[1] - y[2]) * (gx - x[2]) + (x[2] - x[1]) * (gy - y[2])) / d
            b = ((y[2] - y[0]) * (gx - x[2]) + (x[0] - x[2]) * (gy - y[2])) / d
            m = (a >= 0) & (b >= 0) & (1 - a - b >= 0)
            zz = a * z[0] + b * z[1] + (1 - a - b) * z[2]
            sub = zb[b0:b1 + 1, a0:a1 + 1]
            m &= zz > sub
            sub[m] = zz[m]
            ib[b0:b1 + 1, a0:a1 + 1][m] = tid
    ys, xs = np.nonzero((ib == 1) & np.isfinite(zb))
    X = lambda px: box[0] + (px + 0.5) / W * (box[1] - box[0])
    Y = lambda py: box[3] - (py + 0.5) / H * (box[3] - box[2])
    cxp = xs.mean()
    col = np.abs(xs - cxp) < 3
    lx, rx = xs.min(), xs.max()
    pl = [X(lx), Y(ys[xs == lx].mean())]
    pr = [X(rx), Y(ys[xs == rx].mean())]
    inner, outer = (pl, pr) if abs(pl[0]) < abs(pr[0]) else (pr, pl)
    return dict(inner=inner, outer=outer, top=Y(ys[col].min()), bot=Y(ys[col].max()),
                cx=X(cxp), cy=Y(ys.mean()))


# FEWER TRIANGLES (a mesh's points kept, some of them): edges collapsed one
# end into the other, the cheapest first by how far from the planes round
# them it takes them (Garland and Heckbert) - its open edges (his neck, his
# eyes' openings) kept where they are; no triangle turned over.
def simplify(V, T, want):
    n = len(V)
    T = [list(t) for t in T]
    alive = [True] * len(T)
    vt = [set() for _ in range(n)]
    for k, t in enumerate(T):
        for v in t:
            vt[v].add(k)
    Q = np.zeros((n, 4, 4))

    def plane(t):
        a, b, c = V[t[0]], V[t[1]], V[t[2]]
        nn = np.cross(b - a, c - a)
        ar = np.linalg.norm(nn)
        if ar < 1e-15:
            return None, 0
        nn /= ar
        return np.r_[nn, -nn @ a], ar

    for t in T:
        p, ar = plane(t)
        if p is not None:
            K = np.outer(p, p) * ar
            for v in t:
                Q[v] += K
    # (Open edges: a steep plane along each, through it.)
    count = {}
    for t in T:
        for i in range(3):
            e = tuple(sorted((t[i], t[(i + 1) % 3])))
            count[e] = count.get(e, 0) + 1
    border = set(e for e, c in count.items() if c == 1)
    on_border = np.zeros(n, bool)
    for t in T:
        for i in range(3):
            a, b = t[i], t[(i + 1) % 3]
            if tuple(sorted((a, b))) in border:
                p, ar = plane(t)
                if p is None:
                    continue
                d = V[b] - V[a]
                q = np.cross(d, p[:3])
                ql = np.linalg.norm(q)
                if ql < 1e-15:
                    continue
                q /= ql
                pp = np.r_[q, -q @ V[a]]
                K = np.outer(pp, pp) * 1e3 * (d @ d)
                Q[a] += K
                Q[b] += K
                on_border[a] = on_border[b] = True

    def nbrs(v):
        s = set()
        for k in vt[v]:
            s.update(T[k])
        s.discard(v)
        return s

    ver = [0] * n
    heap = []

    def cost(u, v):
        p = np.r_[V[v], 1.0]
        return float(p @ (Q[u] + Q[v]) @ p)

    def push(u):
        for v in nbrs(u):
            heapq.heappush(heap, (cost(u, v), u, v, ver[u], ver[v]))

    for u in range(n):
        if vt[u]:
            push(u)
    left = sum(alive)
    gone = [False] * n
    while left > want and heap:
        c, u, v, vu, vv = heapq.heappop(heap)
        if gone[u] or gone[v] or ver[u] != vu or ver[v] != vv:
            continue
        # (An open edge's end only along it, into the other end of it.)
        if on_border[u] and tuple(sorted((u, v))) not in border:
            continue
        shared = vt[u] & vt[v]
        # (Two triangles meet along it inside him, one at his edge; no more.)
        if len(shared) != (1 if tuple(sorted((u, v))) in border else 2):
            continue
        # (The ends' neighbours in common: only those across the triangles
        # on it - else the mesh would pinch.)
        common = nbrs(u) & nbrs(v)
        if len(common) != len(shared):
            continue
        ok = True
        for k in vt[u] - shared:
            t = T[k]
            p0, _ = plane(t)
            t2 = [v if x == u else x for x in t]
            p1, _ = plane(t2)
            if p0 is None or p1 is None or p0[:3] @ p1[:3] < 0.3:
                ok = False
                break
        if not ok:
            continue
        for k in shared:
            alive[k] = False
            for x in T[k]:
                vt[x].discard(k)
            left -= 1
        for k in list(vt[u]):
            T[k] = [v if x == u else x for x in T[k]]
            vt[v].add(k)
        vt[u] = set()
        gone[u] = True
        Q[v] += Q[u]
        if on_border[u]:
            for x in nbrs(v):
                e = tuple(sorted((u, x)))
                if e in border:
                    border.discard(e)
                    border.add(tuple(sorted((v, x))))
        ver[v] += 1
        push(v)
        for x in nbrs(v):
            ver[x] += 1
            push(x)
    return np.array([T[k] for k in range(len(T)) if alive[k]])


def main():
    V, F, G = load_obj()
    for name, w in RACE.items():
        i, d = target(name)
        if len(i):
            V[i] += w * d
    groups = {}
    for f, g in zip(F, G):
        groups.setdefault(g, []).append(f)
    body = tris(groups["body"])
    menton = V[PROF["menton"]]
    keep = V[:, 1] > menton[1] - NECK
    T = body[keep[body].all(1)]
    used = np.unique(T)
    remap = -np.ones(len(V), int)
    remap[used] = np.arange(len(used))
    Vh = V[used]
    Th = remap[T]

    # His eyes: where each is open (seen from in front, through his lids),
    # and his eyeball's middle and how big round - the drawing's left first
    # (his right, -x).
    eyes, balls = [], []
    for s in "rl":
        ball = tris(groups[f"helper-{s}-eye"])
        bv = np.unique(ball)
        c = V[bv].mean(0)
        near = (np.abs(V[:, 0] - c[0]) < 0.35) & (np.abs(V[:, 1] - c[1]) < 0.3) & (V[:, 2] > c[2] - 0.1)
        lids = body[near[body].all(1)]
        eyes.append(eye_opening(V, lids, ball, c))
        balls.append(dict(c=c.tolist(), r=float(np.linalg.norm(V[bv] - c, axis=1).mean())))

    ids = lambda a: [int(remap[j]) for j in np.atleast_1d(a) if remap[j] >= 0]
    # His mouth's corners; his nose's wings.
    i, d = target("mouth/mouth-angles-up")
    a = np.linalg.norm(d, axis=1)
    sel = i[a >= a.max() * 0.95]
    mouth = [ids(sel[V[sel, 0] < 0]), ids(sel[V[sel, 0] > 0])]
    i, d = target("nose/nose-nostrils-width-incr")
    a = np.abs(d[:, 0])
    sel = i[a >= a.max() * 0.95]
    alar = [ids(sel[V[sel, 0] < 0]), ids(sel[V[sel, 0] > 0])]
    # His lips, how much each point is one (their fullness targets: how far
    # each moves, against the most).
    lip = np.zeros(len(Vh))
    for name in ("mouth/mouth-upperlip-volume-incr", "mouth/mouth-lowerlip-volume-incr"):
        i, d = target(name)
        a = np.linalg.norm(d, axis=1)
        ok = remap[i] >= 0
        lip[remap[i[ok]]] = np.maximum(lip[remap[i[ok]]], np.clip(a[ok] / (0.5 * a.max()), 0, 1))
    # His ears: the points they move as they stand further out from his
    # head (the rest of him, round them, not at all).
    ear = np.zeros(len(Vh), bool)
    for s in "rl":
        i, d = target(f"ears/{s}-ear-wing-incr")
        a = np.linalg.norm(d, axis=1)
        ok = remap[i] >= 0
        ear[remap[i[ok]]] |= a[ok] >= 0.02 * a.max()

    # His lids' edges round his eyes (each eye's opening in him, its rim):
    # his lashes along the upper, fewer along the lower.
    lash = np.zeros(len(Vh))
    count = {}
    for t in Th:
        for k in range(3):
            e = tuple(sorted((t[k], t[(k + 1) % 3])))
            count[e] = count.get(e, 0) + 1
    rim = set(j for e, c in count.items() if c == 1 for j in e)
    for b in balls:
        c = np.array(b["c"])
        for j in rim:
            if np.linalg.norm(Vh[j] - c) < 0.3:
                lash[j] = 1.0 if Vh[j, 1] > c[1] - 0.01 else 0.35

    lods = []
    for want in LODS:
        Tl = Th if want is None else simplify(Vh, Th, want)
        is_ear = ear[Tl].all(1)
        lods.append(np.r_[Tl[~is_ear], Tl[is_ear]])
        print("mesh", len(Tl), "triangles,", int(is_ear.sum()), "of them his ears")

    blocks = []
    header = dict(
        note="MakeHuman hm08 base mesh and targets, CC0 1.0 - baked by tools/heads/sculpt.py",
        units="dm: across (his left +), up, forward",
        nV=len(Vh),
        lods=[dict(n=len(L), ears=int(ear[L].all(1).sum())) for L in lods],
        prof={k: int(remap[i]) for k, i in PROF.items()},
        mouth=mouth,
        alar=alar,
        eyes=eyes,
        balls=balls,
        targets={},
    )
    blocks.append(Vh.astype("<f4").tobytes())
    for L in lods:
        blocks.append(L.astype("<u2").tobytes())
    blocks.append(np.round(lip * 255).astype("u1").tobytes())
    blocks.append(ear.astype("u1").tobytes())
    blocks.append(np.round(lash * 255).astype("u1").tobytes())
    for name in KEPT:
        i, d = target(name)
        ok = remap[i] >= 0
        key = name.split("/")[-1]
        header["targets"][key] = int(ok.sum())
        blocks.append(remap[i[ok]].astype("<u2").tobytes())
        blocks.append(d[ok].astype("<f4").tobytes())
    # (Each block on a 4-byte boundary.)
    body_bytes = b""
    for b in blocks:
        body_bytes += b + b"\0" * (-len(b) % 4)
    js = json.dumps(header, separators=(",", ":")).encode()
    js += b" " * (-len(js) % 4)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "wb") as f:
        f.write(b"HSB1" + struct.pack("<I", len(js)) + js + body_bytes)
    print("wrote", os.path.normpath(OUT), 8 + len(js) + len(body_bytes), "bytes")


if __name__ == "__main__":
    main()
