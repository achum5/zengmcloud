# A TOOL, not part of the game: the heads of the people in the seats on the
# floor (see courtsidePeople.py), made in Blender from a sculpted man's and a
# sculpted woman's (Blender Studio's "Body Male/Female - Realistic" of its
# Human Base Meshes v1.4.1, CC0 1.0 - as the players' bodies are, see
# tools/court3d-body/human.py): each somewhere between the two, his face's
# own proportions, his brows, lips, eyes and beard on it, his hair - laid on
# him a lock at a time -, a cap.
#
# Meters, in Blender's frame (x his left, y his back, z up), round the
# point between his eyes on the man's own.
import math
import os
import urllib.request
import zipfile

import bpy
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

HUMAN_BASE = "human-base-meshes-bundle-v1.4.1"
CACHE = os.environ.get("BODY_CACHE", os.path.expanduser("~/.cache/court3d-body"))
# (Where the middle of his skull is, from between his eyes; his eyeballs.)
SKULL = np.array([0.0, 0.086, 0.028])
EYE = 0.03293
EYE_R = 0.012


def smooth(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1)
    return t * t * (3 - 2 * t)


def bump(x, c, w):
    return np.exp(-(((x - c) / w) ** 2))


_base = None


def base():
    """The two sculpts' heads (the same points in both) and their eyes."""
    global _base
    if _base:
        return _base
    path = os.path.join(CACHE, HUMAN_BASE, "human_base_meshes_bundle.blend")
    if not os.path.exists(path):
        os.makedirs(CACHE, exist_ok=True)
        zipped = os.path.join(CACHE, HUMAN_BASE + ".zip")
        urllib.request.urlretrieve(f"https://download.blender.org/demo/asset-bundles/human-base-meshes/{HUMAN_BASE}.zip", zipped)
        with zipfile.ZipFile(zipped) as z:
            z.extractall(CACHE)
    bpy.ops.wm.open_mainfile(filepath=path, use_scripts=False)
    got = {}
    for sex in ("male", "female"):
        ob = bpy.data.objects[f"GEO-body_{sex}_realistic"]
        for m in ob.modifiers:
            if m.type == "MULTIRES":
                m.levels = 1
        if ob.name not in bpy.context.scene.collection.objects:
            bpy.context.scene.collection.objects.link(ob)
        bpy.context.view_layer.update()
        me = ob.evaluated_get(bpy.context.evaluated_depsgraph_get()).to_mesh()
        V = np.empty(len(me.vertices) * 3)
        me.vertices.foreach_get("co", V)
        V = V.reshape(-1, 3)
        faces = [tuple(p.vertices) for p in me.polygons]
        balls = []
        for side in "LR":
            e = bpy.data.objects[f"GEO-body_{sex}_realistic.eye.{side}"]
            balls.append((np.array([list(e.matrix_local @ v.co) for v in e.data.vertices]), [tuple(p.vertices) for p in e.data.polygons]))
        mid = (balls[0][0].mean(0) + balls[1][0].mean(0)) / 2
        got[sex] = (V - mid, faces, [(b - mid, f) for b, f in balls])
    M, F, balls = got["male"]
    W = got["female"][0]
    # (His head and his neck, down to its foot.)
    keep = (M[:, 2] > -0.152) & (np.abs(M[:, 0]) < 0.1) & (np.abs(M[:, 1] - 0.07) < 0.15)
    F = [f for f in F if keep[list(f)].all()]
    used = np.unique([i for f in F for i in f])
    re = -np.ones(len(M), dtype=int)
    re[used] = np.arange(len(used))
    bpy.ops.wm.read_factory_settings(use_empty=True)
    _base = (M[used], W[used], [tuple(re[list(f)]) for f in F], balls)
    return _base


# WHO THEY ARE: how much a woman (0 - 1); his face's own proportions (how
# wide his skull, his jaw, his nose, his mouth; how long his chin; how full
# his cheeks); his hair and what is on it; his beard, how much of it.
HEADS = [
    dict(name="crop", w=0.0, hair="crop", jaw=1.03, nose=1.0, beard=("stubble", 0.35)),
    dict(name="fade", w=0.05, hair="buzz", nose=1.28, lips=1.35, wide=1.0, jaw=1.0, beard=("goatee", 0.75)),
    dict(name="bald", w=0.0, hair="bald", nose=1.08, jaw=1.08, cheeks=1.0, beard=("full", 0.85)),
    dict(name="part", w=0.0, hair="part", nose=1.04, jaw=0.98, chin=1.05, cheeks=0.5),
    dict(name="curly", w=0.1, hair="afro", nose=1.25, lips=1.3, jaw=0.96, beard=("stubble", 0.3)),
    dict(name="cap", w=0.0, hair="short", cap=True, nose=1.05, jaw=1.05, cheeks=0.6, beard=("full", 0.6)),
    dict(name="wavy", w=0.1, hair="wavy", nose=0.95, jaw=0.94, wide=0.98),
    dict(name="headset", w=0.0, hair="crop", headset=True, nose=1.1, jaw=1.04, cheeks=0.7),
    dict(name="older", w=0.0, hair="ring", nose=1.12, jaw=1.02, cheeks=0.8, chin=0.97),
    dict(name="long", w=1.0, hair="long", nose=0.95),
    dict(name="ponytail", w=1.0, hair="ponytail", nose=1.0, jaw=0.97),
    dict(name="bun", w=0.95, hair="bun", nose=1.2, lips=1.3, wide=1.0),
    dict(name="curls", w=0.95, hair="curls", nose=1.18, lips=1.25),
    dict(name="bob", w=0.95, hair="bob", nose=0.93, wide=1.02, cheeks=0.4),
    dict(name="capLong", w=1.0, hair="long", cap=True, nose=0.98),
    dict(name="beanie", w=0.05, hair="buzz", beanie=True, nose=1.1, jaw=1.0, beard=("full", 0.7)),
]


def shaped(P, h):
    """His own proportions of it."""
    P = P.copy()
    x, y, z = P[:, 0], P[:, 1], P[:, 2]
    front = smooth(0.06, -0.01, y)
    jaw = smooth(-0.02, -0.075, z) * smooth(-0.15, -0.115, z)
    x = x * (1 + (h.get("wide", 1.0) - 1) * smooth(-0.13, -0.05, z))
    x = x * (1 + (h.get("jaw", 1.0) - 1) * jaw)
    # (His cheeks fuller, under his chin too.)
    full = h.get("cheeks", 0.0)
    out = full * 0.0065 * bump(z, -0.066, 0.035) * front * bump(np.abs(x), 0.052, 0.024)
    x = x + np.sign(x) * out
    P[:, 2] -= full * 0.008 * bump(z, -0.112, 0.016) * bump(x, 0, 0.045) * bump(y, 0.03, 0.035)
    # His nose, wider toward its foot; his lips fuller; his chin.
    on = bump(z, -0.034, 0.013) * bump(np.abs(x), 0.012, 0.012) * smooth(-0.008, -0.02, y)
    x = x + x * (h.get("nose", 1.0) - 1) * 1.1 * on
    lip = bump(z, -0.066, 0.012) * bump(x, 0, 0.022) * smooth(0.004, -0.012, y)
    y = y - 0.0045 * (h.get("lips", 1.0) - 1) / 0.35 * lip
    P[:, 2] += (z + 0.066) * (h.get("lips", 1.0) - 1) * 0.6 * lip
    P[:, 2] += (z + 0.075) * (h.get("chin", 1.0) - 1) * smooth(-0.08, -0.105, z) * front
    P[:, 0], P[:, 1] = x, y
    return P


def around(P):
    """How far round his head from its front each is (0 - pi)."""
    return np.arctan2(np.abs(P[:, 0]), -(P[:, 1] - SKULL[1]))


def hairline(a, h):
    """Where his hair begins, that far round him (heights)."""
    w = h["w"]
    style = h["hair"]
    top = 0.071 - 0.004 * w
    if style == "ring":
        top = 0.2
    #    front, his temples back a little, down before his ears, over them,
    #    down behind them to his nape.
    A = [0.0, 0.35, 0.62, 0.86, 1.05, 1.2, 1.45, 1.75, 2.0, 2.4, math.pi]
    Z = [top, top + 0.002, top + 0.004 * (1 - w), 0.05, 0.03, -0.004, 0.012, 0.016, -0.028, -0.05, -0.056]
    if style == "ring":
        Z = [0.2, 0.2, 0.2, 0.12, 0.045, 0.004, 0.018, 0.02, -0.026, -0.05, -0.056]
    return np.interp(a, A, Z)


def beard(P, h):
    """How much of his beard is there (0 - 1)."""
    kind, much = h.get("beard", ("none", 0))
    if kind == "none":
        return np.zeros(len(P))
    x, y, z = np.abs(P[:, 0]), P[:, 1], P[:, 2]
    a = around(P)
    # (Under a line from before his ear down across his cheek to the corner
    # of his lip; over one round under his jaw.)
    line = np.interp(a, [0.0, 0.25, 0.42, 0.75, 1.05, 1.2, 1.3], [-0.045, -0.045, -0.062, -0.058, -0.03, 0.0, 0.0])
    low = np.interp(y, [-0.02, 0.02, 0.06, 0.1], [-0.124, -0.13, -0.112, -0.06])
    m = smooth(0.004, -0.004, z - line) * smooth(-0.006, 0.004, z - low) * smooth(1.32, 1.24, a)
    if kind == "goatee":
        m = m * smooth(0.034, 0.027, x)
    # (Not his lips; bare a little under the lower one and before the
    # corners of his mouth.)
    m = m * (1 - lips(P, h, 1.25))
    # (His philtrum's foot down: under his nose, not on it.)
    m = m * (1 - smooth(-0.016, -0.024, y) * smooth(-0.05, -0.044, z) * smooth(0.02, 0.014, x))
    return m * much


def lips(P, h, k=1.0):
    x, y, z = np.abs(P[:, 0]), P[:, 1], P[:, 2]
    full = 1 + (h.get("lips", 1.0) - 1) * 0.7
    wide = 0.0255 * (0.96 if h["w"] > 0.5 else 1.0) * k
    up = 0.0088 * full * k * np.clip(1 - (x / wide) ** 2, 0, 1) ** 0.7
    down = 0.0108 * full * k * np.clip(1 - (x / wide) ** 2, 0, 1) ** 0.6
    d = z + 0.0665
    e = np.where(d > 0, d / np.maximum(up, 1e-5), -d / np.maximum(down, 1e-5))
    return smooth(1.18, 0.86, e) * (x < wide) * smooth(0.02, 0.0, y)


def brows(P, h):
    x, y, z = np.abs(P[:, 0]), P[:, 1], P[:, 2]
    w = h["w"]
    t = np.clip((x - 0.0125) / 0.04, 0, 1)
    mid = 0.0165 + 0.0045 * w + (0.0085 + 0.002 * w) * np.sin(t * 2.2) - 0.004 * t
    thick = (0.0047 - 0.0018 * w) * (1 - 0.62 * t)
    return smooth(1.35, 0.6, np.abs(z - mid) / thick) * smooth(0.011, 0.0145, x) * smooth(0.0535, 0.048, x) * smooth(0.02, 0.0, y) * (0.9 - 0.2 * w)


def skin(h):
    """His head's skin: points, faces, and what is on each point - how much
    of it is his hair's color, how much grey (his eyes' whites), how much red
    (his lips), how light."""
    M, W, F, balls = base()
    P = shaped(M + (W - M) * h["w"], h)
    n = len(P)
    hair = np.maximum(brows(P, h), beard(P, h))
    a = around(P)
    # (Under his hair, its color - no skin through it; a buzz cut's painted.)
    if h["hair"] != "bald":
        hair = np.maximum(hair, smooth(-0.004, 0.004, P[:, 2] - hairline(a, h)) * (0.86 if h["hair"] == "buzz" else 1.0) * (P[:, 1] > -0.05))
    red = lips(P, h) * (0.75 + 0.25 * h["w"])
    # (A little on his cheeks, his nose's tip.)
    red = np.maximum(red, 0.22 * bump(np.abs(P[:, 0]), 0.045, 0.018) * bump(P[:, 2], -0.035, 0.02) * smooth(0.03, 0.0, P[:, 1]))
    grey = np.zeros(n)
    light = np.ones(n)
    # The edge of his lids: his lashes.
    for s in (1, -1):
        d = np.linalg.norm(P - np.array([s * EYE, 0, 0]), axis=1)
        lash = smooth(EYE_R + 0.0022, EYE_R + 0.0006, d) * (P[:, 1] < -0.002)
        up = P[:, 2] > 0
        light = np.minimum(light, 1 - lash * np.where(up, 0.8, 0.35 + 0.2 * h["w"]))
    # Between his lips.
    light = np.minimum(light, 1 - 0.55 * bump(P[:, 2], -0.0662, 0.0012) * (np.abs(P[:, 0]) < 0.024) * (P[:, 1] < 0.004))
    faces = list(F)
    pts, H_, G_, R_, L_ = [P], [hair], [grey], [red], [light]
    for k, (b, bf) in enumerate(balls):
        c = b.mean(0)
        d = (b - c) / np.linalg.norm(b - c, axis=1)[:, None]
        # (Looking down at the floor a little.)
        look = np.array([0.0, -math.cos(0.1), -math.sin(0.1)])
        off = np.arccos(np.clip(d @ look, -1, 1))
        iris = smooth(0.56, 0.5, off)
        pupil = smooth(0.27, 0.22, off)
        faces += [tuple(i + n for i in f) for f in bf]
        pts.append(b)
        H_.append(iris)
        G_.append(1 - iris)
        R_.append(np.zeros(len(b)))
        L_.append(np.where(iris > 0.5, 1.15, 0.92) * (1 - 0.85 * pupil))
        n += len(b)
    ch = np.stack([np.concatenate(v) for v in (H_, G_, R_, L_)], -1)
    return np.concatenate(pts), faces, ch


def mesh_from(P, F, name="m"):
    me = bpy.data.meshes.new(name)
    me.from_pydata([tuple(p) for p in P], [], [tuple(int(i) for i in f) for f in F])
    me.validate()
    return me


def solid(V, F, voxel, soften=2):
    """All of it joined into one skin (a voxel remesh), softened."""
    me = mesh_from(V, F)
    ob = bpy.data.objects.new("solid", me)
    bpy.context.scene.collection.objects.link(ob)
    m = ob.modifiers.new("r", "REMESH")
    m.mode = "VOXEL"
    m.voxel_size = voxel
    if soften:
        s = ob.modifiers.new("s", "SMOOTH")
        s.factor = 0.5
        s.iterations = soften
    bpy.context.view_layer.update()
    ev = ob.evaluated_get(bpy.context.evaluated_depsgraph_get()).to_mesh()
    P = np.empty(len(ev.vertices) * 3)
    ev.vertices.foreach_get("co", P)
    out = P.reshape(-1, 3), [tuple(p.vertices) for p in ev.polygons]
    bpy.data.objects.remove(ob)
    return out


def tubes(paths, radii, sides=6):
    """Each path a tube, closed at its ends."""
    V, F = [], []
    for pts, rad in zip(paths, radii):
        base_ = len(V)
        n = len(pts)
        for i in range(n):
            t = pts[min(i + 1, n - 1)] - pts[max(i - 1, 0)]
            t = t / (np.linalg.norm(t) + 1e-9)
            ref = np.array([1.0, 0, 0]) if abs(t[0]) < 0.8 else np.array([0, 1.0, 0])
            u = np.cross(t, ref)
            u /= np.linalg.norm(u)
            v = np.cross(t, u)
            for k in range(sides):
                c = 2 * math.pi * k / sides
                V.append(pts[i] + (u * math.cos(c) + v * math.sin(c)) * rad[i])
        for i in range(n - 1):
            for k in range(sides):
                a, b = base_ + i * sides + k, base_ + i * sides + (k + 1) % sides
                F.append((a, b, b + sides, a + sides))
        F.append(tuple(base_ + k for k in reversed(range(sides))))
        F.append(tuple(base_ + (n - 1) * sides + k for k in range(sides)))
    return V, F


def scalp(P, F, h, over=0.0):
    """The faces of his skin his hair grows on."""
    a = around(P)
    on = (P[:, 2] > hairline(a, h) + over) & (P[:, 1] > -0.06)
    # (His ears no part of it.)
    ear = (np.abs(P[:, 0]) > 0.0795) & (P[:, 2] < 0.022) & (P[:, 1] > 0.05) & (P[:, 1] < 0.115)
    on &= ~ear
    return [f for f in F if on[list(f)].all()], on


def normals(P, F):
    N = np.zeros_like(P)
    for f in F:
        q = P[list(f)]
        c = np.cross(q[2] - q[0], q[-1] - q[1]) if len(f) > 3 else np.cross(q[1] - q[0], q[2] - q[0])
        N[list(f)] += c
    return N / (np.linalg.norm(N, axis=1)[:, None] + 1e-12)


def hair(h, P, F, rng):
    """His hair, a solid of its own over his skin: laid on him a lock at a
    time, each from its root the way it is combed, over his head and what is
    under it; joined into one."""
    style = h["hair"]
    if h.get("cap") and style in ("crop", "short"):
        style = "short"
    if style in ("bald", "buzz"):
        return None
    n0 = len(base()[0])
    head = [f for f in F if max(f) < n0]
    N = normals(P[:n0], head)
    grow, on = scalp(P[:n0], head, h, 0.002)
    roots = np.unique([i for f in grow for i in f])
    a = around(P[:n0])
    # (Long hair falls over his ears, flat to his head, not round them.)
    Q = P[:n0].copy()
    hangs = style in ("long", "curls", "bob")
    if hangs:
        ear = (np.abs(Q[:, 0]) > 0.074) & (Q[:, 1] > 0.045) & (Q[:, 1] < 0.12) & (Q[:, 2] < 0.024) & (Q[:, 2] > -0.05)
        Q[ear, 0] = np.sign(Q[ear, 0]) * (0.074 + 0.12 * (np.abs(Q[ear, 0]) - 0.074))
    # (And hangs clear of his neck and shoulders by itself: see lay.)
    high = [f for f in head if not hangs or min(Q[i][2] for i in f) > -0.1]
    bvh = BVHTree.FromPolygons([tuple(p) for p in Q], high)
    # (Under it all: his scalp itself, a little out, so nothing of him is
    # seen between two locks.)
    edge = smooth(0.0, 0.03, P[:n0, 2] - hairline(a, h))
    thick = dict(crop=0.007, short=0.004, part=0.009, wavy=0.011, afro=0.027, ring=0.004, long=0.008, ponytail=0.005, bun=0.005, curls=0.01, bob=0.01)[style]
    up = smooth(0.03, 0.09, P[:n0, 2])
    lift = thick * (0.25 + 0.75 * edge) * (0.45 + 0.55 * up if style in ("crop", "short", "part", "wavy") else 1.0)
    V = [P[i] + N[i] * lift[i] for i in range(n0)]
    V += [P[i] - N[i] * 0.006 for i in range(n0)]
    FF = [tuple(f) for f in grow] + [tuple(i + n0 for i in reversed(f)) for f in grow]
    seen = {}
    for f in grow:
        for i in range(len(f)):
            e = (f[i], f[(i + 1) % len(f)])
            seen[e] = True
    for i, j in list(seen):
        if (j, i) not in seen:
            FF.append((j, i, i + n0, j + n0))
    paths, radii = [], []

    def comb(p, n):
        """The way a lock at p lies (along his skin)."""
        side = 1.0 if p[0] >= 0 else -1.0
        if style in ("crop", "short", "ring"):
            # (Brushed up off his forehead; back and down his sides.)
            f = float(smooth(0.045, 0.06, p[2]))
            d = np.array([(0.15 + 0.5 * f) * side, 0.35 + 0.25 * f, -1.0 + 1.25 * f])
        elif style == "part":
            # (Parted on his left, over to his right and back.)
            s = 1.0 if p[0] > 0.028 else -1.0
            d = np.array([s * 1.0, 0.45, -0.1 if p[2] > 0.06 else -0.9])
        elif style in ("ponytail", "bun"):
            d = np.array([0.0, 0.17, 0.045]) - p
        else:
            s = 1.0 if p[0] > 0.006 else -1.0
            # (To either side of his parting; behind him, down.)
            f = float(smooth(0.13, 0.05, p[1]))
            d = np.array([s * 0.9 * f + p[0] * 2 * (1 - f), 0.35, -0.55 - 0.5 * (1 - f)])
        d = d - n * d.dot(n)
        return d / (np.linalg.norm(d) + 1e-9)

    def lay(p, n, long, r, out, wave=0.0, curl=0.0, drop=None):
        """A lock from p: along his head, then down as it hangs."""
        step = 0.009
        q = p + n * out
        d = comb(p, n)
        pts = [p.copy(), q.copy()]
        ph = rng.random() * 6.28
        k = 0
        while k * step < long:
            k += 1
            near = bvh.find_nearest(Vector(q))
            m, nn, dist = np.array(near[0]), np.array(near[1]), near[3]
            hang = smooth(0.012, 0.04, dist - out)
            want = np.array([0, 0, -1.0])
            along = d - nn * d.dot(nn) if hang < 1 else d
            d2 = along * (1 - 0.35 * hang) + want * (0.22 + 0.5 * hang)
            d = d2 / (np.linalg.norm(d2) + 1e-9)
            if hangs and q[2] < -0.045:
                # (Off his head: straight down, in toward his neck a little.)
                d = d * 0.55 + np.array([-q[0] * 1.2, (0.075 - q[1]) * 1.2, -1.0]) * 0.45
                d = d / np.linalg.norm(d)
            q = q + d * step
            # (Never into him: out over his skin; clear of his neck; out
            # over his shoulders.)
            near = bvh.find_nearest(Vector(q))
            m, nn, dist = np.array(near[0]), np.array(near[1]), near[3]
            inside = (q - m).dot(nn)
            if inside < out and not (hangs and q[2] < -0.07):
                q = q + nn * (out - inside)
            if q[2] < -0.05:
                c = np.array([0, 0.075])
                v = q[:2] - c
                rr = np.linalg.norm(v * np.array([1, 1.0]))
                least = 0.073 + 0.02 * smooth(-0.1, -0.15, q[2])
                if rr < least:
                    q[:2] = c + v / (rr + 1e-9) * least
            s = q.copy()
            if wave or curl:
                side = np.cross(d, nn)
                s = s + side * wave * math.sin(ph + k * 0.75) + nn * curl * math.cos(ph + k * 1.5) + side * curl * math.sin(ph + k * 1.5)
            pts.append(s)
        m = len(pts)
        rad = [r * (0.75 + 0.25 * math.sin(math.pi * min(1, i / (m - 1) + 0.25))) * (1 - 0.65 * smooth(0.7, 1.0, i / (m - 1))) for i in range(m)]
        paths.append(np.array(pts))
        radii.append(rad)

    def pick(count, where=None):
        r = roots if where is None else roots[where[roots]]
        return rng.choice(r, size=min(count, len(r)), replace=False)

    z = P[:n0, 2]
    if style in ("crop", "short"):
        big = 1.0 if style == "crop" else 0.55
        for i in pick(420):
            t = float(up[i]) * big
            lay(P[i], N[i], 0.012 + 0.02 * t, 0.0036 + 0.0015 * t, 0.003 + 0.007 * t)
    elif style == "ring":
        for i in pick(260):
            lay(P[i], N[i], 0.015, 0.0036, 0.003)
    elif style == "part":
        for i in pick(420):
            t = float(up[i])
            lay(P[i], N[i], 0.016 + 0.055 * t, 0.0045 + 0.0015 * t, 0.004 + 0.01 * t)
    elif style == "wavy":
        for i in pick(420):
            t = float(smooth(-0.02, 0.07, z[i]))
            lay(P[i], N[i], 0.03 + 0.05 * t, 0.0055, 0.006 + 0.012 * t, wave=0.004, curl=0.002)
    elif style == "afro":
        for i in pick(2200):
            r = 0.007 + 0.003 * rng.random()
            o = 0.012 + 0.024 * float(edge[i])
            paths.append(np.array([P[i], P[i] + N[i] * o * 0.6, P[i] + N[i] * o]))
            radii.append([r, r, r * 0.8])
    elif style == "long":
        for i in pick(520):
            t = float(a[i] / math.pi)
            # (Down behind her shoulders, some before them.)
            lay(P[i], N[i], 0.235 + 0.02 * rng.random() - 0.01 * t, 0.0068, 0.007 + 0.007 * float(up[i]), wave=0.0022)
    elif style == "curls":
        for i in pick(430):
            lay(P[i], N[i], 0.165 + 0.03 * rng.random(), 0.0075, 0.01 + 0.01 * float(up[i]), wave=0.004, curl=0.007)
    elif style == "bob":
        for i in pick(480):
            lay(P[i], N[i], max(0.03, float(z[i]) * 1.45 + 0.125), 0.0064, 0.009 + 0.007 * float(up[i]), wave=0.001)
    elif style in ("ponytail", "bun"):
        for i in pick(420):
            lay(P[i], N[i], 0.05, 0.0042, 0.004)
        if style == "bun":
            c = np.array([0.0, 0.178, 0.06])
            for _ in range(60):
                u = rng.normal(size=3)
                u /= np.linalg.norm(u)
                e = np.cross(u, rng.normal(size=3))
                e /= np.linalg.norm(e)
                arc = [c + (u * math.cos(t) + e * math.sin(t)) * np.array([0.033, 0.026, 0.03]) for t in np.linspace(0, 2.4, 9)]
                paths.append(np.array(arc))
                radii.append([0.0065] * 9)
        else:
            for _ in range(60):
                o = rng.normal(size=2) * 0.008
                arc = []
                for t in np.linspace(0, 1, 16):
                    w = 1 + 1.3 * math.sin(math.pi * min(1, t * 1.15)) if t < 0.87 else 1.1 - (t - 0.87) * 5
                    arc.append(np.array([o[0] * w, 0.146 + 0.055 * math.sin(min(1.0, t * 2.2) * math.pi / 2) - 0.03 * t + o[1] * w * 0.6, 0.052 + 0.02 * math.sin(t * 5) * (t < 0.6) - 0.235 * t**1.25 + o[1] * w * 0.5]))
                paths.append(np.array(arc))
                radii.append([0.0062] * 14 + [0.0045, 0.003])
    tv, tf = tubes(paths, radii)
    o = len(V)
    V = V + list(tv)
    FF = FF + [tuple(i + o for i in f) for f in tf]
    if style in ("afro", "curls"):
        # (Tight curls all over it.)
        V, FF = solid(np.array(V), FF, 0.0034, 1)
        N = normals(V, FF)
        w = 330.0 if style == "afro" else 230.0
        j = [np.sin(V @ (rng.normal(size=3) * w) + rng.random() * 6) for _ in range(9)]
        return V + N * (np.sum(j, 0) * 0.0009)[:, None], FF
    return solid(np.array(V), FF, 0.0034 if style not in ("long", "curls") else 0.004, 1)


def cap(h, P, F, beanie=False):
    """A ball cap on him (its crown over his skull, its peak out over his
    brow), or a beanie pulled down over his ears' tops."""
    n0 = len(base()[0])
    head = [f for f in F if max(f) < n0]
    bvh = BVHTree.FromPolygons([tuple(p) for p in P[:n0]], head)
    V, FF = [], []
    rows, cols = 16, 48
    over = 0.0085 if not beanie else 0.0095

    def low(az):
        c = math.cos(az)
        # (Before him over his brow, over his ears, down behind him.)
        return (0.04 - 0.006 * (1 - c)) if not beanie else 0.034 - 0.012 * (1 - c)

    def at(az, el_t, out):
        """Out from his skull's middle, that far round and up from its foot."""
        z0 = low(az)
        el0 = math.atan2(z0 - SKULL[2], 0.1)
        el = el0 + (math.pi / 2 - el0) * el_t
        d = np.array([math.sin(az) * math.cos(el), -math.cos(az) * math.cos(el), math.sin(el)])
        hit = bvh.ray_cast(Vector(SKULL + d * 0.4), Vector(-d))
        p = np.array(hit[0]) if hit[0] else SKULL + d * 0.1
        # (A cap's crown stands up off the front of his head.)
        lift = 0.0 if beanie else 0.0065 * math.sin(math.pi * min(1, el_t * 1.1)) * (0.6 + 0.6 * max(0, math.cos(az)))
        return p + d * (out + lift)

    for inner in (False, True):
        o = len(V)
        for r in range(rows + 1):
            for c in range(cols):
                V.append(at(2 * math.pi * c / cols, r / rows, over - (0.004 if inner else 0) + (0.0035 if beanie and r < 4 else 0)))
        for r in range(rows):
            for c in range(cols):
                q = [o + r * cols + c, o + r * cols + (c + 1) % cols, o + (r + 1) * cols + (c + 1) % cols, o + (r + 1) * cols + c]
                FF.append(tuple(reversed(q)) if inner else tuple(q))
    m = (rows + 1) * cols
    for c in range(cols):
        FF.append((c, c + m, (c + 1) % cols + m, (c + 1) % cols))
    if not beanie:
        # Its peak: out before him, round at its edge, bent down at its sides.
        o = len(V)
        n, deep = 20, 6
        for face in (0, 1):
            for i in range(n + 1):
                az = -1.08 + 2.16 * i / n
                e = at(az, 0.02, over - 0.002)
                reach = 0.074 * max(0.0, math.cos(az * 1.42)) ** 0.55
                for j in range(deep + 1):
                    t = j / deep
                    V.append(e + np.array([math.sin(az) * 0.15 * reach * t, -reach * t, -0.012 * t - 0.02 * abs(math.sin(az)) ** 1.6 * (0.4 + 0.6 * t) - 0.003 * face]))
        w = deep + 1
        k = (n + 1) * w
        for i in range(n):
            for j in range(deep):
                q = (o + i * w + j, o + i * w + j + 1, o + (i + 1) * w + j + 1, o + (i + 1) * w + j)
                FF.append(q)
                FF.append(tuple(k + v for v in reversed(q)))
            FF.append((o + i * w + deep, o + i * w + deep + k, o + (i + 1) * w + deep + k, o + (i + 1) * w + deep))
    return np.array(V), FF


def headset(h, P, F):
    """What the people at the scorer's table have on: its band over the top
    of his head, a cup on each ear, its microphone at his mouth's corner."""
    n0 = len(base()[0])
    head = [f for f in F if max(f) < n0]
    bvh = BVHTree.FromPolygons([tuple(p) for p in P[:n0]], head)
    c = np.array([0.0, 0.082, -0.012])
    band = []
    for t in np.linspace(-1.5, 1.5, 25):
        d = np.array([math.sin(t), 0.0, math.cos(t)])
        hit = bvh.ray_cast(Vector(c + d * 0.4), Vector(-d))
        band.append(np.array(hit[0]) + d * 0.013)
    V, FF = tubes([np.array(band)], [[0.0055] * 25], 8)
    for s in (1, -1):
        cup = [np.array([s * (0.083 + k), 0.082, -0.014]) for k in (0.0, 0.006, 0.018, 0.024)]
        v, f = tubes([np.array(cup)], [[0.026, 0.033, 0.033, 0.024]], 16)
        o = len(V)
        V += v
        FF += [tuple(i + o for i in q) for q in f]
    a, b, m = np.array([0.098, 0.07, -0.03]), np.array([0.095, -0.01, -0.075]), np.array([0.03, -0.034, -0.073])
    boom = [a * (1 - t) ** 2 + b * 2 * t * (1 - t) + m * t * t for t in np.linspace(0, 1, 12)]
    v, f = tubes([np.array(boom)], [[0.0024] * 10 + [0.006, 0.005]], 6)
    o = len(V)
    return np.array(V + v), FF + [tuple(i + o for i in q) for q in f]


def build(k):
    """The k-th: [(what of him it is, its points, its faces, what is on each
    point or none)]."""
    h = HEADS[k]
    P, F, ch = skin(h)
    rng = np.random.default_rng(100 + k)
    out = [("skin", P, F, ch)]
    q = hair(h, P, F, rng)
    if q:
        V, FF = q
        if h.get("cap"):
            # (What of it is under his cap, in under it.)
            n0 = len(base()[0])
            bvh = BVHTree.FromPolygons([tuple(p) for p in P[:n0]], [f for f in F if max(f) < n0])
            for i in np.nonzero(V[:, 2] > 0.012)[0]:
                m, nn, _, far = bvh.find_nearest(Vector(V[i]))
                t = float(smooth(0.012, 0.034, V[i, 2]))
                if far > 0.005 and (Vector(V[i]) - m).dot(nn) > 0:
                    V[i] = V[i] * (1 - t) + np.array(m + nn * 0.005) * t
        out.append(("hair", V, FF, None))
    if h.get("cap"):
        out.append(("cap", *cap(h, P, F), None))
    if h.get("beanie"):
        out.append(("cap", *cap(h, P, F, True), None))
    if h.get("headset"):
        out.append(("black", *headset(h, P, F), None))
    return out
