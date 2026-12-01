# A TOOL, not part of the game: the players' hands, built in Blender and
# baked for the court - src/ui/views/LiveGame/court3d/handMesh.meta.ts
# (its bones, as the court poses them) and handMesh.data.ts (the mesh,
# fetched with the body's and put on it at its wrists - see meshBody.ts).
#
#   python3 tools/court3d-body/hand.py src/ui/views/LiveGame/court3d/bodyMesh.data.ts
#
# (Run after the body is baked: the hand is made to go over the end of his
# forearm as it is.)
#
# The hand (handshape.py: a distance field of its bones and the flesh over
# them) is made as Blender's modelers make one: a cage of four sided faces
# - rings round the palm, a tube out of it for each finger and the thumb -
# made smooth (Catmull-Clark, once), and each point of it laid onto the
# hand's surface along its normal, evened out over it. Its right hand only:
# the court mirrors it for his left.
#
# Each point is held by his forearm, his hand and the bones of his fingers
# and thumb (three each) as a rigger weights them: all of a bone's in the
# middle of it, the two either side of a joint shared across it. And with
# each point: where on the hand it is at rest (the court paints its nails,
# palm and tape there), and how much of the light round it the rest of the
# hand leaves it.
import base64
import math
import os
import sys

import bpy  # (before bmesh and mathutils, which come with it)
import bmesh
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import handshape as HS  # noqa: E402
import rest  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else sys.argv[1:]
BODY = argv[0]
OUT = BODY.replace("bodyMesh.data.ts", "handMesh.data.ts")
META = OUT.replace(".data.ts", ".meta.ts")
body = rest.Body(BODY)

# ---- his forearm's end, as baked -----------------------------------------------
# Its radius (the widest way round) here and there back from his wrist,
# along his hand: the sleeve of the hand made that much bigger over it.
h0, a0, f0, s0 = body.FR["handR"]
foreK = body.KINDS.index("foreR")
foreT = body.tris[body.kind == foreK]
tree = BVHTree.FromPolygons([tuple(p) for p in body.P], [tuple(int(x) for x in t) for t in foreT])
xs = np.linspace(-0.034, 0.0, 10)
rs = []
for x in xs:
    o = h0 + a0 * x
    best = 0.0
    for th in np.linspace(0, 2 * math.pi, 48, endpoint=False):
        hit = tree.ray_cast(Vector(o), Vector(f0 * math.cos(th) + s0 * math.sin(th)), 0.1)
        if hit[0] is not None:
            best = max(best, hit[3])
    rs.append(best)
k1, k0 = np.polyfit(xs, rs, 1)
HS.FORE = [(xs[0], k0 + k1 * xs[0]), (0.0, k0)]
print("forearm radius at", [(round(float(x), 4), round(float(r), 5)) for x, r in HS.FORE], file=sys.stderr)
fore_axis = body.J["wristR"] - body.J["elbowR"]
off = math.degrees(math.acos(min(1.0, fore_axis.dot(a0) / np.linalg.norm(fore_axis))))
assert off < 3, f"his forearm and hand are {off:.1f} degrees apart at rest"
# The forearm's faces past here (along his hand) are the hand's now: cut
# off it, and the sleeve's open end, here, joined to what is left of it
# face to face (see meshBody.ts withHands).
FORE_CUT = HS.OPEN_AT

# ---- the cage ----------------------------------------------------------------
verts = []
quads = []


def V(p):
    verts.append(np.asarray(p, float))
    return len(verts) - 1


# The palm: rings of ten round it (back of the hand from his thumb's side
# to his little finger's, then the palm back), from the sleeve's open end
# to the knuckles - the last its four fingers' four bases.
BOUND = [0.0218, 0.0109, 0.0003, -0.0098, -0.0194]
XS = [HS.OPEN_AT, -0.0080, 0.0055, 0.0225, 0.0335, 0.0435]
CW = [0.80, 0.40, 0.0, -0.40, -0.80]
YC = 0.0005
OUTSET = 1.06


def ring_cols(x):
    o = np.array([x, YC, 0.0005])
    zp = HS.march(o, np.array([0, 0, 1.0]))
    zm = HS.march(o, np.array([0, 0, -1.0]))
    zc = (zp - zm) / 2 + 0.0005
    hw = (zp + zm) / 2
    t = np.clip((x - 0.020) / 0.023, 0, 1)
    cols = [zc + hw * c for c in CW]
    # (Toward the knuckles, over to the fingers' bounds.)
    return [c + (b * 0.96 - c) * t for c, b in zip(cols, BOUND)]


rings = []
for r, x in enumerate(XS):
    cols = ring_cols(x)
    if r == len(XS) - 1:
        cols = [c + (b - c) * 0.5 for c, b in zip(cols, BOUND)]
    d, p = [], []
    for j, z in enumerate(cols):
        o = np.array([x, YC, z])
        if HS.hand_sdf(o[None])[0] > 0:
            o = np.array([x, YC, z * 0.85])
        td = HS.march(o, np.array([0, -1.0, 0]))
        tp = HS.march(o, np.array([0, 1.0, 0]))
        side = 0.0
        if j in (0, 4):
            # (Its edge columns out on its edges, round.)
            sg = 1 if j == 0 else -1
            side = sg * HS.march(o, np.array([0, 0, sg * 1.0])) * 0.45
        d.append(V([x, YC - td * OUTSET, o[2] + side]))
        p.append(V([x, YC + tp * OUTSET, o[2] + side]))
    rings.append(d + p[::-1])


def bridge(a, b, skip=()):
    n = len(a)
    for k in range(n):
        if k not in skip:
            quads.append([a[k], a[(k + 1) % n], b[(k + 1) % n], b[k]])


# (Each ring: back d0..d4, palm p4..p0 - the side d0..p0 its edge 9. The
# thumb comes out of that side between the third ring and the fourth.)
THUMB_RING = 2
for r in range(len(rings) - 1):
    bridge(rings[r], rings[r + 1], skip=(9,) if r == THUMB_RING else ())


def frame_of(a, up):
    a = HS.unit(a)
    up = HS.unit(up - a * a.dot(up))
    return a, up, np.cross(a, up)


def tube(base, centers, axes, up_ref, tip, scale=1.08):
    """Rings of four round each point of its axis, out of the quad `base`
    - each corner the same way round (in each ring's frame) as the base's
    are round its middle - closed over at the tip."""
    bc = np.mean([verts[i] for i in base], 0)
    q = [verts[i] for i in base]
    nb = HS.unit(np.cross(q[2] - q[0], q[3] - q[1]))
    if nb.dot(axes[0]) < 0:
        nb = -nb
    a0_, u0, s0_ = frame_of(nb, up_ref)
    angs = []
    for i in base:
        o = verts[i] - bc
        o = o - a0_ * a0_.dot(o)
        angs.append(np.arctan2(o.dot(s0_), o.dot(u0)))
    turn = np.angle(np.exp(1j * (angs[1] - angs[0])))
    sgn = 1.0 if turn > 0 else -1.0
    th0 = np.round((angs[0] - np.pi / 4) / (np.pi / 2)) * (np.pi / 2) + np.pi / 4
    dirs = [(np.cos(th0 + sgn * k * np.pi / 2), np.sin(th0 + sgn * k * np.pi / 2)) for k in range(4)]
    prev = base
    for c, ax in zip(centers, axes):
        a, u, s = frame_of(ax, up_ref)
        ring = []
        for du, ds in dirs:
            w = HS.unit(u * du + s * ds)
            ring.append(V(c + w * HS.march(c, w) * scale))
        bridge(prev, ring)
        prev = ring
    # Its tip: a smaller ring nearly at the end, a quad over it.
    a = HS.unit(axes[-1])
    lastc = centers[-1]
    near = lastc + (tip - lastc) * 0.62
    ring = []
    for i in prev:
        o = verts[i] - lastc
        ring.append(V(near + (o - a * a.dot(o)) * 0.78))
    bridge(prev, ring)
    tipq = [V(tip + a * 0.0004 + (verts[i] - near) * 0.42) for i in ring]
    bridge(ring, tipq)
    quads.append(tipq[::-1])


last = rings[-1]
dl = last[:5]
pl = last[5:][::-1]
for i in range(4):
    J = HS.FINGERS[i]
    cs = [J[0] + (J[1] - J[0]) * 0.38, J[1], J[2], J[2] + (J[3] - J[2]) * 0.6]
    axs = [J[1] - J[0], J[2] - J[0], J[3] - J[1], J[3] - J[2]]
    a = HS.unit(J[3] - J[2])
    tube([dl[i], dl[i + 1], pl[i + 1], pl[i]], cs, axs, np.array([0, 1.0, 0]), J[2] + a * HS.march(J[2], a))
r3, r4 = rings[THUMB_RING], rings[THUMB_RING + 1]
J = HS.THUMB
cs = [J[0] + (J[1] - J[0]) * 0.78, J[1], J[2], J[2] + (J[3] - J[2]) * 0.6]
axs = [J[1] - J[0], J[2] - J[0], J[3] - J[1], J[3] - J[2]]
a = HS.unit(J[3] - J[2])
tube([r3[0], r4[0], r4[9], r3[9]], cs, axs, HS.THUMB_PAD, J[2] + a * HS.march(J[2], a))

# ---- made smooth, laid onto the hand -------------------------------------------
bpy.ops.wm.read_factory_settings(use_empty=True)
me = bpy.data.meshes.new("cage")
me.from_pydata([tuple(v) for v in verts], [], [tuple(int(i) for i in q) for q in quads])
me.validate()
bm = bmesh.new()
bm.from_mesh(me)
bmesh.ops.recalc_face_normals(bm, faces=bm.faces[:])
bm.to_mesh(me)
bm.free()
ob = bpy.data.objects.new("cage", me)
bpy.context.scene.collection.objects.link(ob)
sub = ob.modifiers.new("smooth", "SUBSURF")
sub.levels = sub.render_levels = 1
sub.boundary_smooth = "PRESERVE_CORNERS"
ev = ob.evaluated_get(bpy.context.evaluated_depsgraph_get()).to_mesh()
P0 = np.array([v.co[:] for v in ev.vertices])
Q = np.array([list(p.vertices) for p in ev.polygons])
bm = bmesh.new()
bm.from_mesh(ev)
bm.verts.ensure_lookup_table()
open_edge = np.array([v.is_boundary for v in bm.verts])
bm.free()
E = 2e-5


def normals(P):
    N = np.zeros_like(P)
    for q in Q:
        a, b, c, d = P[q]
        N[q] += np.cross(c - a, d - b)
    return N / np.maximum(np.linalg.norm(N, axis=1, keepdims=True), 1e-12)


def onto(P, N, clamp, step=0.0008, rounds=8):
    """Each point along its normal onto the hand's surface."""
    t = np.zeros(len(P))
    for _ in range(rounds):
        X = P + N * t[:, None]
        f = HS.hand_sdf(X)
        df = (HS.hand_sdf(X + N * E) - f) / E
        ok = np.abs(df) > 0.2
        t = np.clip(t - np.clip(np.where(ok, f / np.where(ok, df, 1.0), 0.0), -step, step), -clamp, clamp)
    return P + N * t[:, None]


P = onto(P0, normals(P0), 0.006, 0.0015, 10)
edges = np.concatenate([Q[:, [0, 1]], Q[:, [1, 2]], Q[:, [2, 3]], Q[:, [3, 0]]], 0)
edges = np.unique(np.concatenate([edges, edges[:, ::-1]], 0), axis=0)
deg = np.bincount(edges[:, 0], minlength=len(P))[:, None]


def mids(P):
    acc = np.zeros_like(P)
    np.add.at(acc, edges[:, 0], P[edges[:, 1]])
    return acc / np.maximum(deg, 1)


# Evened out over it, kept on it.
for _ in range(6):
    Ps = P + (mids(P) - P) * 0.5
    Ps[open_edge] = P[open_edge]
    P = onto(Ps, normals(Ps), 0.004)
    P[open_edge] = Ps[open_edge]


def folded(P, lim=0.25):
    c = P[Q].mean(1)
    n = np.cross(P[Q[:, 2]] - P[Q[:, 0]], P[Q[:, 3]] - P[Q[:, 1]])
    n /= np.linalg.norm(n, axis=1, keepdims=True) + 1e-12
    return (n * HS.gradient(c)).sum(1) < lim


# Where a face has folded over (the web of a finger's floor), its points
# and those round them evened out.
for _ in range(6):
    bad = folded(P)
    if not bad.any():
        break
    sel = np.zeros(len(P), bool)
    sel[Q[bad].ravel()] = True
    for _ in range(3):
        sel[edges[sel[edges[:, 0]], 1]] = True
    sel &= ~open_edge
    for _ in range(8):
        P[sel] += (mids(P)[sel] - P[sel]) * 0.6
        # (Back onto the surface straight across it: a folded face's
        # normals are no guide.)
        for _ in range(3):
            X = P[sel]
            P[sel] = X - HS.hand_sdf(X)[:, None] * HS.gradient(X)
print("folds left", int(folded(P).sum()), file=sys.stderr)
# (Its open end a ring square to his forearm.)
P[open_edge, 0] = P0[open_edge, 0]
n = len(P)

# ---- onto his forearm as baked, where the two are joined ----------------------
# The sleeve's open end on the forearm's own faces, and its points from
# there toward his wrist going over from those to the hand's own round:
# nothing to see where one ends and the other begins.
HUG_TO = -0.008


def smooth(a, b, x):
    t = np.clip((x - a) / (b - a), 0.0, 1.0)
    return t * t * (3 - 2 * t)


for i in range(n):
    x = P[i, 0]
    if x >= HUG_TO:
        continue
    r = math.hypot(P[i, 1], P[i, 2])
    th = math.atan2(P[i, 2], P[i, 1])
    hit = tree.ray_cast(Vector(h0 + a0 * x), Vector(f0 * math.cos(th) + s0 * math.sin(th)), 0.1)
    assert hit[0] is not None, f"no forearm round the sleeve at {x:.4f}"
    w = 1.0 if open_edge[i] else smooth(HUG_TO, HS.OPEN_AT, x)
    P[i, 1:] *= (r + (hit[3] - r) * w) / r
# (The ring of it, round his forearm: see meshBody.ts withHands.)
OPEN = np.nonzero(open_edge)[0]
OPEN = OPEN[np.argsort(np.arctan2(P[OPEN, 2], P[OPEN, 1]))]
print("open end", len(OPEN), "points", file=sys.stderr)

# Three to a face, each quad across its shorter diagonal - round the same
# way as the body's faces (see gpu/men.ts: which way is out of him).
d02 = np.linalg.norm(P[Q[:, 0]] - P[Q[:, 2]], axis=1)
d13 = np.linalg.norm(P[Q[:, 1]] - P[Q[:, 3]], axis=1)
T = np.concatenate([
    np.where((d02 <= d13)[:, None], Q[:, [0, 1, 2]], Q[:, [0, 1, 3]]),
    np.where((d02 <= d13)[:, None], Q[:, [0, 2, 3]], Q[:, [1, 2, 3]]),
])
fn = np.cross(P[T[:, 1]] - P[T[:, 0]], P[T[:, 2]] - P[T[:, 0]])
out = (fn * HS.gradient(P[T].mean(1))).sum(1)
T[out < 0] = T[out < 0][:, ::-1]
bt = body.tris
bn = np.cross(body.P[bt[:, 1]] - body.P[bt[:, 0]], body.P[bt[:, 2]] - body.P[bt[:, 0]])
bN = np.zeros_like(body.P)
for k in range(3):
    np.add.at(bN, bt[:, k], bn)
if (bN[:, :2] * body.P[:, :2]).sum() < 0:
    T = T[:, ::-1]
print("points", n, "faces", len(T), file=sys.stderr)

# ---- its bones ---------------------------------------------------------------
# His forearm, his hand, then three bones each of his thumb (from where it
# leaves his wrist) and his fingers (from the knuckle): each at rest, in
# the hand's frame - where it starts, along it, out of its palm side.
CHAINS = [("thumb", HS.THUMB, HS.THUMB_PAD)] + [
    (name, HS.FINGERS[i], np.array([0, 1.0, 0])) for i, name in enumerate(["index", "middle", "ring", "little"])
]
NAMES = ["fore", "hand"]
FRAMES = []
for name, Jc, pad in CHAINS:
    for k in range(3):
        a = HS.unit(Jc[k + 1] - Jc[k])
        f = HS.unit(pad - a * a.dot(pad))
        NAMES.append(f"{name}{k + 1}")
        FRAMES.append((Jc[k], a, f, np.cross(a, f)))

# ---- each point's bones, and how much of it each holds ---------------------------
# Along each chain (0 where the bone starts, 1 its next joint ... 3 the
# tip), and how far from it for its thickness there.
RAD = [np.array([0.0080, 0.0064, 0.0058, 0.0050])] + [
    HS.FR[0] * HS.FK[i] * np.array([1.0, 0.93, 0.82, 0.74]) for i in range(4)
]


def along(Pt, Jc):
    """Where along the chain each point is nearest (0 - 3, and on past
    its ends), and how far from it."""
    best_u = np.zeros(len(Pt))
    best_d = np.full(len(Pt), np.inf)
    for k in range(3):
        a, b = Jc[k], Jc[k + 1]
        ab = b - a
        t = ((Pt - a) @ ab) / ab.dot(ab)
        t = np.clip(t, -1.5 if k == 0 else 0.0, 1.5 if k == 2 else 1.0)
        d = np.linalg.norm(Pt - (a + np.outer(t, ab)), axis=1)
        better = d < best_d
        best_u[better] = (k + t)[better]
        best_d[better] = d[better]
    return best_u, best_d


U = np.zeros((n, 5))
D = np.zeros((n, 5))
for c, (_, Jc, _) in enumerate(CHAINS):
    U[:, c], d = along(P, Jc)
    r = np.interp(np.clip(U[:, c], 0, 3), [0, 1, 2, 3], RAD[c])
    D[:, c] = d / r
chain = np.argmin(D, 1)
W = np.zeros((n, len(NAMES)))
for i in range(n):
    c = chain[i]
    u = U[i, c]
    first = 2 + 3 * c
    # Its knuckle (or where the thumb leaves the palm), each joint after.
    if c == 0:
        w1 = smooth(0.05, 0.55, u) * smooth(2.4, 1.2, D[i, c])
    else:
        w1 = smooth(-0.3, 0.25, u) * smooth(2.6, 1.4, D[i, c])
    w2 = smooth(0.85, 1.15, u) if c == 0 else smooth(0.85, 1.12, u)
    w3 = smooth(1.86, 2.12, u) if c == 0 else smooth(1.88, 2.1, u)
    W[i, first + 2] = w1 * w3
    W[i, first + 1] = w1 * w2 * (1 - w3)
    W[i, first] = w1 * (1 - w2)
    # The rest his hand's - his forearm's, back of his wrist.
    rest_w = 1 - w1
    wh = smooth(-0.012, 0.004, P[i, 0])
    W[i, 1] = rest_w * wh
    W[i, 0] = rest_w * (1 - wh)
# Evened out a little across the webs between his fingers and round his
# knuckles (not along his fingers: each keeps its own).
near = U.max(1) < 0.7
for _ in range(2):
    acc = np.zeros_like(W)
    np.add.at(acc, edges[:, 0], W[edges[:, 1]])
    W[near] = W[near] * 0.5 + (acc / np.maximum(deg, 1))[near] * 0.5
# At most four to a point, made whole again.
order = np.argsort(-W, 1)
for i in range(n):
    W[i, order[i, 4:]] = 0
W[W < 0.02] = 0
W /= W.sum(1, keepdims=True)

# ---- where each point is held in each of its bones' frames -------------------------
# (In the hand's frame his forearm's and hand's are their rest frames in
# the body's - see meshBody.ts REST - put into the hand's.)
Mh = np.stack([a0, f0, s0])  # body -> hand frame


def to_hand(fr):
    h, a, f, s = fr
    return ((h - h0) @ Mh.T, a @ Mh.T, f @ Mh.T, s @ Mh.T)


BONE_FR = [to_hand(body.FR["foreR"]), (np.zeros(3), np.eye(3)[0], np.eye(3)[1], np.eye(3)[2])] + FRAMES
rows = []
for i in range(n):
    for b in np.nonzero(W[i])[0]:
        h, a, f, s = BONE_FR[b]
        d = P[i] - h
        rows.append((i, b, W[i, b], d @ a, d @ f, d @ s))
counts = np.bincount([r[0] for r in rows], minlength=n).astype(np.uint8)
STEP = max(abs(x) for r in rows for x in r[3:]) / 32000
bone = np.array([r[1] for r in rows], np.uint8)
wq = np.array([max(1, round(r[2] * 255)) for r in rows], np.uint8)
lq = np.round(np.array([r[3:] for r in rows]) / STEP).astype(np.int16)

# ---- where on the hand each point is, at rest -----------------------------------
# (The body's faces have where on his face a point is - see bake.py; the
# hand's are marked -10 (x 8), then where each point is in the hand's frame:
# along it (x 8000), out of the palm and to the thumb's side (x 400000).)
face = np.round(np.stack([np.full(n, -10.0), P[:, 0] * 1000, P[:, 1] * 400, P[:, 2] * 400], 1) * np.array([8, 8, 1000, 1000]))
assert np.abs(face).max() < 32767
face = face.astype(np.int16)

# ---- the light the rest of the hand leaves each point ------------------------------
RAYS = int(os.environ.get("RAYS", "256"))
i_ = np.arange(RAYS) + 0.5
rr = np.sqrt(i_ / RAYS)
ph = i_ * math.pi * (3 - math.sqrt(5))
HEMI = np.stack([rr * np.cos(ph), rr * np.sin(ph), np.sqrt(1 - rr * rr)], 1)
htree = BVHTree.FromPolygons([tuple(p) for p in P], [tuple(int(x) for x in t) for t in T])
Nt = np.cross(P[T[:, 1]] - P[T[:, 0]], P[T[:, 2]] - P[T[:, 0]])
NP = np.zeros_like(P)
for k in range(3):
    np.add.at(NP, T[:, k], Nt)
NP /= np.maximum(np.linalg.norm(NP, axis=1, keepdims=True), 1e-12)
if (NP * HS.gradient(P)).sum() < 0:
    NP = -NP
keep = np.ones(n)
for i in range(n):
    nn = NP[i]
    t1 = np.cross(nn, [1.0, 0, 0] if abs(nn[0]) < 0.9 else [0, 1.0, 0])
    t1 /= np.linalg.norm(t1)
    t2 = np.cross(nn, t1)
    o = Vector(P[i] + nn * 0.0004)
    hit = 0
    for x, y, z in HEMI:
        d = t1 * x + t2 * y + nn * z
        if htree.ray_cast(o, Vector(d), 0.05)[0] is not None:
            hit += 1
    keep[i] = 1 - hit / RAYS
for _ in range(1):
    acc = np.zeros(n)
    np.add.at(acc, edges[:, 0], keep[edges[:, 1]])
    keep = keep * 0.5 + acc / np.maximum(deg[:, 0], 1) * 0.5
# (Softer than all of it: the rods of meshOcclude.ts take the rest.)
shade = np.round(np.clip(1 - (1 - keep) * 0.8, 0, 1) * 255).astype(np.uint8)

# ---- written ------------------------------------------------------------------
b64 = lambda a: base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
r5 = lambda v: [round(float(x), 5) for x in v]
HEAD = (
    "// THE PLAYERS' HANDS, BAKED by tools/court3d-body/hand.py - built in\n"
    "// Blender (handshape.py) and rigged there, to go on the body at its\n"
    "// wrists (see meshBody.ts). Do not edit: bake it again.\n"
)
chains = {
    name: {"joints": [r5(j) for j in Jc], "pad": r5(pad)} for name, Jc, pad in CHAINS
}
with open(META, "w") as o:
    o.write(HEAD)
    o.write("export const HAND_META = {\n")
    o.write(f"\tpoints: {n},\n")
    o.write(f"\tbones: {NAMES[2:]!r},\n".replace("'", '"'))
    o.write("\t// Each of them at rest in the hand's frame: where it starts, along it,\n")
    o.write("\t// out of its palm side.\n")
    o.write("\trest: [\n")
    for h, a, f, _ in FRAMES:
        o.write(f"\t\t{{ h: {r5(h)}, a: {r5(a)}, f: {r5(f)} }},\n")
    o.write("\t],\n")
    o.write("\t// The thumb's and fingers' joints at rest (where each leaves the palm, its\n")
    o.write("\t// two joints, its tip), and which way its pad faces.\n")
    o.write("\tchains: {\n")
    for name, c in chains.items():
        o.write(f"\t\t{name}: {{ joints: {c['joints']}, pad: {c['pad']} }},\n")
    o.write("\t},\n")
    o.write("\t// How far each finger's joints are bent at rest (radians: its knuckle, its\n")
    o.write("\t// two joints), how far each finger is turned out from the hand's middle\n")
    o.write("\t// (toward his thumb), and how thick each bone is at its end (the thumb's,\n")
    o.write("\t// then the fingers').\n")
    o.write(f"\trestBend: {r5(HS.REST_BEND)},\n\tspread: {r5(HS.SPREAD)},\n")
    o.write(f"\tends: {[r5(RAD[c][1:]) for c in range(5)]},\n")
    o.write("\t// Where his forearm's own faces end (along his hand), and the points of\n")
    o.write("\t// the sleeve's open end there, in turn round it.\n")
    o.write(f"\tforeCut: {FORE_CUT},\n")
    o.write(f"\topen: {[int(i) for i in OPEN]},\n")
    o.write(f"\tlocalStep: {float(STEP)!r},\n")
    o.write("} as const;\n")
with open(OUT, "w") as o:
    o.write(HEAD)
    o.write("export const HAND_DATA = {\n")
    o.write(f'\tcounts: "{b64(counts)}",\n\tbone: "{b64(bone)}",\n\tweight: "{b64(wq)}",\n')
    o.write(f'\tlocal: "{b64(lq)}",\n\ttris: "{b64(T.astype(np.uint16))}",\n')
    o.write(f'\tface: "{b64(face)}",\n\tshade: "{b64(shade)}",\n')
    o.write("};\n")
if os.environ.get("HAND_NPZ"):
    np.savez(os.environ["HAND_NPZ"], V=P, T=T, W=W, names=np.array(NAMES), shade=shade)
print(f"bytes {len(open(OUT).read())} + {len(open(META).read())}", file=sys.stderr)
