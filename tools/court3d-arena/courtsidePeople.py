"""The people sat courtside and behind the scorer's table (what
gpu/courtsidePeople.ts draws): the players' own sculpted body in the clothes
made for the bench and the staff, posed by the game itself
(courtsidePeople.tool.test.ts), with somebody else's head on (courtsideHeads.py).
Their light is worked out here, for every pose, so a phone only has to put
them where they are.

  COURT3D_PEOPLE_OUT=<poses> npx vitest run courtsidePeople.tool
  python courtsidePeople.py <poses> <work> body 0      (0 - 11: ~1 min each)
  python courtsidePeople.py <poses> <work> head 0      (0 - 15)
  python courtsidePeople.py <poses> <work> pack <out>  (the game's own files)

Needs bpy, numpy, scipy, pillow and meshoptimizer.
"""

import json
import os
import sys
import time

import numpy as np
from scipy import sparse
import scipy.sparse.linalg
from scipy.spatial import cKDTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# What of him each point is (its color is the man's own: see REGION in
# gpu/courtsidePeople.ts).
SKIN, TOP, TOP2, PANTS, HAIR, SHOES, CAP, EXTRA, BLACK, WHITE = range(10)

# WHO THEY ARE: his build (as the game posed them), what he has on, what is
# drawn on it, and how much a woman; `belly` in feet; `slope` how much
# narrower his shoulders are than a player's.
BODIES = [
    dict(name="suit", build="man", outfit="suit", art="suit", slope=0.05),
    dict(name="crew", build="man", outfit="crew jeans", art="crew", slope=0.06),
    dict(name="zip", build="big", outfit="quarterZip", art="zip", slope=0.05, belly=0.16),
    dict(name="jersey", build="man", outfit="ref", art="jersey", slope=0.05, number="1"),
    dict(name="teeW", build="woman", outfit="ref", art="tee", w=1),
    dict(name="denimW", build="woman", outfit="denim jeans", art="denim", w=1),
    dict(name="hoodie", build="man", outfit="hoodie jeans", art="hoodie", slope=0.06),
    dict(name="tee", build="big", outfit="ref", art="tee", slope=0.05, belly=0.2),
    dict(name="crewW", build="woman", outfit="crew jeans", art="crew", w=1),
    dict(name="bomber", build="slim", outfit="bomber jeans", art="bomber", slope=0.04),
    dict(name="polo", build="slim", outfit="ref", art="polo", slope=0.04),
    dict(name="jerseyW", build="woman", outfit="ref", art="jersey", w=1, number="7"),
]
# The faces kept at each distance (gpu/courtsidePeople.ts draws the coarsest
# that is no more than a part of a pixel off).
BODY_FACES = (2600, 1050, 340, 140)
# What no light gets to in any of his poses (the lit side of him being about
# 1) is under his clothes or his hair: left out of him. Kept, and him made of
# a few hundred faces, it came through them - black, for want of any light.
HIDDEN = 0.06
HEAD_FACES = (1600, 480, 160, 60)
# Feet a meter of the sculpted head's, on somebody `H` feet tall.
HEAD_UP = 0.134 / 0.226


def smooth(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1)
    return t * t * (3 - 2 * t)


def normals(P, F):
    n = np.cross(P[F[:, 1]] - P[F[:, 0]], P[F[:, 2]] - P[F[:, 0]])
    N = np.zeros_like(P)
    for k in range(3):
        np.add.at(N, F[:, k], n)
    return N / (np.linalg.norm(N, axis=1)[:, None] + 1e-12)


def edges(F):
    e = np.sort(np.concatenate([F[:, [0, 1]], F[:, [1, 2]], F[:, [2, 0]]]), 1)
    return np.unique(e, axis=0)


def compact(F, *cols):
    """Only the points its faces use."""
    used, back = np.unique(F, return_inverse=True)
    return (back.reshape(F.shape), used, *[c[used] for c in cols])


# --- Him, posed -------------------------------------------------------------


class Poses:
    def __init__(self, at, build):
        J = json.load(open(at + "/people.json"))
        self.J = J
        self.n = J["points"]
        self.F = np.fromfile(at + "/tris.u16", np.uint16).reshape(-1, 3).astype(int)
        self.kind = np.fromfile(at + "/kind.u8", np.uint8)
        self.face = np.fromfile(at + "/face.i16", np.int16).reshape(-1, 4)
        self.P = np.fromfile(f"{at}/{build}.f32", np.float32).reshape(-1, self.n, 3).astype(float)
        b = next(b for b in J["builds"] if b["build"] == build)
        self.H = b["H"]
        self.names = [p["name"] for p in b["poses"]]
        # [frame][bone]: where it begins, then its own up, forward and side.
        self.bones = np.array([p["bones"] for p in b["poses"]]).reshape(len(self.names), -1, 4, 3)
        self.hands = np.array([p["hands"] for p in b["poses"]]).reshape(len(self.names), 2, 2, 3)

    def bone(self, name):
        return self.bones[:, self.J["bones"].index(name)]

    def dressed(self, outfit):
        """His faces in this outfit, and what each is made of (-1 himself)."""
        J, F = self.J, self.F
        shown = np.array(J["shown"][outfit], bool)
        m = len(shown)
        f = self.face[F[:m, 0]]
        cloth = np.where((f[:, 1] == 0) & (f[:, 0] >= 128), f[:, 0] // 8, -1)
        # (His neck and the top of his chest go on down inside his collar.)
        up = self.P[self.names.index("up")]
        neck = self.bone("neck1")[self.names.index("up"), 0]
        own = (cloth < 0) & np.isin(self.kind[:m], [J["kinds"].index(k) for k in ("neck", "torso")])
        near = np.linalg.norm(up[F[:m]].mean(1) - neck, axis=1) < 0.62
        # (Not under a shirt that is open at his neck: that shows it all.)
        if outfit == "ref":
            shown &= ~own | (np.linalg.norm(up[F[:m]].mean(1) - neck, axis=1) < 0.5)
            own[:] = False
        # (Nor any of what his trousers are over.)
        hips = [i for i, k in enumerate(J["kinds"]) if k[:4] in ("shor", "thig")]
        shown &= ~((cloth < 0) & np.isin(self.kind[:m], hips))
        take = shown | (own & near & (F[:m].max(1) < J["staffFrom"]))
        return F[:m][take], cloth[take], self.kind[:m][take]


def into(B, P):
    """Points in a bone's own frame ([frames, points]: up, forward, side)."""
    return np.einsum("fij,fpj->fpi", B[:, 1:], P - B[:, None, 0])


def outof(B, Q):
    return np.einsum("fij,fpi->fpj", B[:, 1:], Q) + B[:, None, 0]


def shape(b, S, P, cloth, kinds, up):
    """A player's body made into theirs: shoulders, waist, hips, a belly."""
    w = b.get("w", 0)
    H = S.H
    C = S.bone("chest")
    Q = into(C, P)
    q = Q[up]
    z = P[up][:, 2] / H
    s0 = 0.108 * H
    legs = np.isin(kinds, [i for i, k in enumerate(S.J["kinds"]) if k[:4] in ("shoe", "shin", "thig")])
    trousers = np.isin(cloth, (24, 48, 49, 50))
    trunk = ~legs & ~trousers
    # How far down him: 1 at his shoulders.
    high = smooth(0.6, 0.76, z)
    arm = trunk * smooth(0.95, 1.12, np.abs(q[:, 2]) / s0)
    narrow = b.get("slope", 0) + 0.075 * w
    in_s = np.sign(q[:, 2]) * np.minimum(np.abs(q[:, 2]), s0) * narrow
    k = np.where(trunk, np.maximum(high, arm), 0)
    move = np.zeros_like(Q)
    move[..., 2] = -in_s * k
    # His waist in, his hips out (cloth over them), round the line up him.
    body = (1 - arm) * (~legs)
    waist = np.exp(-(((z - 0.615) / 0.055) ** 2)) * body
    hips = np.exp(-(((z - 0.5) / 0.05) ** 2)) * body * (z > 0.44)
    g = w * (-0.13 * waist + 0.09 * hips)
    move[..., 2] += q[:, 2] * g
    move[..., 1] += (q[:, 1]) * g * 0.8
    if w:
        for side in (-1, 1):
            m = np.exp(-(((z - 0.722) / 0.026) ** 2) - ((q[:, 2] - side * 0.052 * H) / (0.034 * H)) ** 2)
            move[..., 1] += w * 0.028 * H * m * smooth(0, 0.2, q[:, 1]) * trunk * (1 - arm)
    if b.get("belly"):
        m = np.exp(-(((z - 0.595) / 0.07) ** 2) - (q[:, 2] / (0.1 * H)) ** 2)
        move[..., 1] += b["belly"] * m * smooth(-0.02, 0.22, q[:, 1]) * ~legs * (1 - arm)
    return outof(C, Q + move)


def mend(P, F, cloth, up):
    """Where his cloth is pulled apart (the seam at an armhole, half of it
    gone up with his arm; a corner of a cuff): those points laid again, the
    smoothest way between the ones about them that are where they should be."""
    Fc = F[cloth >= 0]
    pts = np.unique(Fc)
    # (Points at one place in every pose are one point.)
    key = np.round(P[[up, 0, len(P) // 2]][:, pts] * 1000).astype(np.int64).transpose(1, 0, 2)
    _, one = np.unique(key.reshape(len(pts), -1), axis=0, return_inverse=True)
    one = one.reshape(-1)
    m = one.max() + 1
    where = np.full(P.shape[1], -1)
    where[pts] = one
    e = edges(where[Fc])
    e = e[e[:, 0] != e[:, 1]]
    first = np.zeros(m, int)
    first[one] = pts
    at = P[up][first]
    rest = np.linalg.norm(at[e[:, 0]] - at[e[:, 1]], axis=1)
    A = sparse.csr_matrix(
        (np.ones(len(e) * 2), (np.r_[e[:, 0], e[:, 1]], np.r_[e[:, 1], e[:, 0]])), shape=(m, m)
    )
    A.data[:] = 1
    deg = np.maximum(np.asarray(A.sum(1)).ravel(), 1)
    Lap = sparse.diags(np.ones(m)) - sparse.diags(1 / deg) @ A
    for k in range(len(P)):
        X = P[k][first].copy()
        X0 = X.copy()
        L = np.linalg.norm(X[e[:, 0]] - X[e[:, 1]], axis=1)
        bad = np.zeros(m, bool)
        bad[e[(L > rest * 1.6 + 0.02)].ravel()] = True
        if not bad.any():
            continue
        for _ in range(2):
            bad = bad | (A @ bad.astype(float) > 0)
        free = np.nonzero(bad)[0]
        held = np.nonzero(~bad)[0]
        # (Smooth across it, and no fuller than it has to be.)
        M = sparse.vstack([Lap, Lap[free] * 0.35]).tocsr()
        Mf, Mh = M[:, free], M[:, held]
        N = (Mf.T @ Mf + sparse.eye(len(free)) * 1e-6).tocsc()
        X[free] = sparse.linalg.spsolve(N, -(Mf.T @ (Mh @ X[held])))
        P[k][pts] += (X - X0)[one]
    return P


def cuffs(S, P, F, pc, up):
    """What of a sleeve the cloth's own fall left stood off his forearm, laid
    back on it with the rest."""
    out = S.names.index("cheer")
    f = weld(F, P[up])[F[pc[F[:, 0]] >= 0]]
    e, c = np.unique(np.sort(np.concatenate([f[:, [0, 1]], f[:, [1, 2]], f[:, [2, 0]]]), 1), axis=0, return_counts=True)
    inside = np.zeros(P.shape[1], bool)
    rim = np.isin(weld(F, P[up]), e[c == 1])
    for side in "RL":
        B = S.bone("fore" + side)
        long = np.linalg.norm(S.bone("hand" + side)[up, 0] - B[up, 0])
        Q = into(B, P)
        # (His forearm's: where they are on it whatever it does.)
        on = (pc >= 0) & (np.linalg.norm(Q[up] - Q[out], axis=1) < 0.12)
        q = Q[up][on]
        if len(q) < 20:
            q = np.zeros((1, 3))
        mid = np.array([np.median(q[:, 1]), np.median(q[:, 2])])
        d = q[:, 1:] - mid
        r = np.hypot(d[:, 0], d[:, 1])
        along = np.clip(q[:, 0] / long, 0, 1.1)
        most = np.interp(along, [0, 0.35, 0.8, 1.1], [0.33, 0.27, 0.205, 0.2]) * S.H / 5.68
        k = np.where(r > most, most / np.maximum(r, 1e-6), 1)[:, None]
        end = np.percentile(q[:, 0], 97)
        for f in range(len(P)):
            g = Q[f][on]
            g[:, 1:] = mid + (g[:, 1:] - mid) * k
            # (Its end level round his wrist.)
            g[:, 0] = np.where(rim[on] & (along > 0.6), end, np.minimum(g[:, 0], end))
            Q[f][on] = g
        P[:, on] = outof(B, Q[:, on])
        # (His arm inside it isn't seen.)
        if end > 0.6 * long:
            arm = (pc < 0) & (np.linalg.norm(Q[up] - Q[out], axis=1) < 0.2) & (np.hypot(*Q[up][:, 1:].T) < 0.45)
            inside |= arm & (Q[up][:, 0] < end - 0.07) & (Q[up][:, 0] > -0.2)
    return P, inside


def cut(P, F, v, which, *by):
    """Its faces (those of `which`) cut where `v` (a number a point) is
    nothing, in every pose: gives the points, faces and what goes with them."""
    P = P.copy()
    over = v > 0
    k = over[F].sum(1)
    todo = which & (k > 0) & (k < 3)
    made, new, faces, src = {}, [], [], []
    n = P.shape[1]

    def mid(a, b):
        q = (min(a, b), max(a, b))
        if q not in made:
            t = v[q[0]] / (v[q[0]] - v[q[1]])
            made[q] = n + len(new)
            new.append(P[:, q[0]] * (1 - t) + P[:, q[1]] * t)
        return made[q]

    for i in np.nonzero(todo)[0]:
        f = F[i]
        o = over[f]
        j = int(np.nonzero(o)[0][0] if o.sum() == 1 else np.nonzero(~o)[0][0])
        a, b, c = f[j], f[(j + 1) % 3], f[(j + 2) % 3]
        ab, ac = mid(a, b), mid(a, c)
        faces += [(a, ab, ac), (ab, b, c), (ab, c, ac)]
        src += [i, i, i]
    if new:
        P = np.concatenate([P, np.stack(new, 1)], 1)
        v = np.concatenate([v, np.zeros(len(new))])
        F = np.concatenate([F[~todo], np.array(faces)])
        by = [np.concatenate([x[~todo], x[src]]) for x in by]
    return (P, F, v, *by)


def neck_in(S, P, mine, k_head):
    """His neck, up inside the head that goes on it: as wide as that is
    where it ends, and no further up. Gives which points are above it."""
    B = S.bone("neck1")
    Q = into(B, P)
    q = Q[S.names.index("up")]
    cut = CUT * S.H
    r = np.hypot(q[:, 1] - NECK_F * S.H, q[:, 2])
    # (What it is wide at its cut, his own.)
    at = mine & (np.abs(q[:, 0] - cut) < 0.09) & (r < 0.5)
    wide = np.median(r[at]) if at.any() else NECK_R * S.H
    want = NECK_R * S.H * k_head
    t = smooth(cut - 0.3, cut - 0.02, q[:, 0]) * (mine & (r < 0.55))
    # Under the cut a hair wider than the head's, over it narrower.
    by = 1 + (want / wide * np.interp(q[:, 0] - cut, [-0.05, 0.04], [1.03, 0.88]) - 1) * t
    for c, o in ((1, NECK_F * S.H), (2, 0)):
        Q[..., c] = o + (Q[..., c] - o) * by
    return outof(B, Q), mine & (q[:, 0] > cut + 0.02) & (r < 0.6)


# Where the sculpted neck ends, up from the bone his neck turns on, and how
# wide it is there and how far ahead its middle (parts of his height).
CUT = 0.032
NECK_R = 0.0338
NECK_F = -0.002


def head_at(S):
    """[frames, 12]: where his head's middle is, and its up, its front and
    its side."""
    B = S.bone("head")
    up, f, s = B[:, 1], B[:, 2], B[:, 3]
    return B[:, 0] + up * EYES * S.H + f * AHEAD * S.H, up, f, s


# His eyes, up from there and ahead of it.
EYES = CUT + 0.152 * HEAD_UP - 0.006
AHEAD = 0.041


def body_at(at, k):
    b = BODIES[k]
    S = Poses(at, b["build"])
    F, cloth, kinds = S.dressed(b["outfit"])
    F, used = compact(F)
    P = S.P[:, used]
    # (By point: what its faces are.)
    pc = np.full(len(used), -1)
    pk = np.zeros(len(used), int)
    for i in range(3):
        pc[F[:, i]] = cloth
        pk[F[:, i]] = kinds
    up = S.names.index("up")
    P, inside = cuffs(S, mend(P, F, cloth, up), F, pc, up)
    P = shape(b, S, P, pc, pk, up)
    trunk = np.isin(pk, [S.J["kinds"].index(x) for x in ("neck", "torso")]) & (pc < 0)
    P, over = neck_in(S, P, trunk, 0.94 if b.get("w") else 1)
    keep = ~over[F].any(1) & ~inside[F].all(1)
    F, cloth, kinds = F[keep], cloth[keep], kinds[keep]
    F, used = compact(F)
    P = P[:, used]
    return b, S, *regions(b, S, P, F, cloth, kinds)


def regions(b, S, P, F, cloth, kinds):
    """What each face is, his collar and his shirt's hem cut to a clean
    line."""
    up = S.names.index("up")
    H = S.H
    K = S.J["kinds"]
    chest = np.isin(kinds, [K.index("neck"), K.index("torso")]) & (cloth < 0)
    shoe = np.isin(kinds, [K.index("shoeL"), K.index("shoeR")]) & (cloth < 0)
    pants = np.isin(cloth, (24, 48, 49, 50))
    what = np.where(cloth >= 0, np.where(pants, PANTS, TOP), np.where(shoe, SHOES, SKIN))
    what[cloth == 28] = TOP2
    art = b["art"]
    # Round his neck: what shows inside the cloth is more of it, up to a line
    # that dips in front (a suit's shirt goes up to its collar).
    q = into(S.bone("neck1"), P)[up]
    line = q[:, 0] - NECKLINE.get(art, 0.0) * H - np.clip(q[:, 1], -0.2, 0.4) * DIP.get(art, -0.32)
    if art not in ("jersey", "polo"):
        P, F, line, what, cloth, chest = cut(P, F, line, chest, what, cloth, chest)
        under = chest & (line[F].min(1) < -1e-6)
        what[under] = TOP2 if art == "suit" else TOP
    if b["outfit"] == "ref":
        P, F, what = sleeves(S, P, F, what, up)
    # A shirt worn out over his jeans.
    if b["outfit"] == "ref" and art != "polo":
        P, F, what = worn_out(S, P, F, what, up)
    F, P, what = split(F, P, what)
    return P, F, what


def sleeves(S, P, F, what, up):
    """His short sleeves made again, each a piece of its own on his upper
    arm (their cloth, half of it his chest's, tore as his arm went up)."""
    C = into(S.bone("chest"), P)
    high = S.names.index("cheer")
    gone = np.linalg.norm(C[up] - C[high], axis=1) > 0.3
    n = P.shape[1]
    pts, faces, drop = [P], [], np.zeros(len(F), bool)
    nu, nv = 16, 7
    for side, sign in (("R", -1), ("L", 1)):
        B = S.bone("upper" + side)
        Q = into(B, P)
        q = Q[up]
        mine = (what == TOP) & (gone[F].any(1)) & (np.sign(P[up][F[:, 0], 1]) == sign)
        of = np.unique(F[mine])
        of = of[np.linalg.norm(q[of] - Q[high][of], axis=1) < 0.25]
        if len(of) < 12:
            continue
        drop |= mine
        end = np.percentile(q[of, 0], 96)
        mid = np.array([np.median(q[of, 1]), np.median(q[of, 2])]) * 0.5
        a = np.arctan2(q[of, 2] - mid[1], q[of, 1] - mid[0])
        d = np.hypot(q[of, 1] - mid[0], q[of, 2] - mid[1])
        A = np.arange(nu) / nu * 2 * np.pi
        Z = np.linspace(0.02, end, nv - 2)
        R = np.zeros((len(Z), nu))
        for j, z in enumerate(Z):
            for i, w in enumerate(A):
                t = np.abs((a - w + np.pi) % (2 * np.pi) - np.pi) * 0.3
                near = np.exp(-((t / 0.12) ** 2) - (((q[of, 0] - z) / 0.12) ** 2)) + 1e-9
                R[j, i] = (near * d).sum() / near.sum()
        for _ in range(2):
            R = (np.roll(R, 1, 1) + np.roll(R, -1, 1) + 2 * R) / 4
        R = np.maximum(R, 0.17 * S.H / 5.68)
        # (Its end rounded over his shoulder, in under the shirt.)
        Z = np.r_[Z[0] - 0.26, Z[0] - 0.15, Z]
        R[0] *= 0.93
        R = np.concatenate([R[:1] * 0.3, R[:1] * 0.74, R])
        G = np.stack([np.repeat(Z[:, None], nu, 1), mid[0] + R * np.cos(A), mid[1] + R * np.sin(A)], 2).reshape(-1, 3)
        pts.append(outof(B, np.repeat(G[None], len(P), 0)))
        for j in range(nv - 1):
            for i in range(nu):
                e = [j * nu + i, j * nu + (i + 1) % nu, (j + 1) * nu + (i + 1) % nu, (j + 1) * nu + i]
                t = [(e[0], e[1], e[2]), (e[0], e[2], e[3])]
                faces += [tuple(x + n for x in f) for f in t]
        n += len(G)
    if not faces:
        return P, F, what
    P = np.concatenate(pts, 1)
    F = np.concatenate([F[~drop], np.array(faces)])
    return P, F, np.r_[what[~drop], np.full(len(faces), TOP)]


def worn_out(S, P, F, what, up):
    """His shirt from under his chest down, made again: hung from there down
    over his belt to its hem (it was made to be tucked in)."""
    H = S.H
    top, end = 0.635 * H, HEM * H
    # (But his sleeves: what goes up with his arms.)
    C = into(S.bone("chest"), P)
    sleeve = np.linalg.norm(C[up] - C[S.names.index("cheer")], axis=1) > 0.3
    shirt = (what == TOP) & ~sleeve[F].any(1)
    level = P[up][:, 2] - top
    P, F, level, what, shirt = cut(P, F, level, shirt, what, shirt)
    under = shirt & (level[F].max(1) < 1e-6)
    n = P.shape[1]
    p = P[up]
    # How far out he is each way round (what of him it hangs over).
    of = np.unique(F[(what == TOP) | (what == PANTS)])
    sleeve = np.r_[sleeve, np.zeros(n - len(sleeve), bool)]
    of = of[(p[of, 2] > end - 0.1) & (p[of, 2] < top + 0.12) & ~sleeve[of]]
    f0 = 0.02
    r = np.hypot(p[of, 0] - f0, p[of, 1])
    a = np.arctan2(p[of, 1], p[of, 0] - f0)
    nu, nv = 56, 12
    A = np.arange(nu) / nu * 2 * np.pi
    Z = np.linspace(top, end, nv)
    R = np.zeros((nv, nu))
    for j, z in enumerate(Z):
        for i, w in enumerate(A):
            d = np.abs((a - w + np.pi) % (2 * np.pi) - np.pi) * 0.5
            near = np.exp(-((d / 0.07) ** 2) - (((p[of, 2] - z) / (0.03 if j == 0 else 0.09)) ** 2))
            # (The outermost there.)
            q = near * np.exp(r * (3 if j == 0 else 14))
            R[j, i] = (q * r).sum() / q.sum()
    for j in range(1, nv):
        drop = Z[j - 1] - Z[j]
        R[j] = np.maximum(R[j] + 0.03 * smooth(0, 3, j), R[j - 1] - 0.22 * drop)
    for _ in range(3):
        R[1:] = (np.roll(R[1:], 1, 1) + np.roll(R[1:], -1, 1) + 2 * R[1:]) / 4
        R[1:-1] = (R[:-2] + R[2:] + 2 * R[1:-1]) / 4
    # (Folds it hangs in, more toward its hem.)
    R += 0.014 * (np.linspace(0, 1, nv) ** 1.5)[:, None] * np.sin(A * 9 + 1.3 * np.sin(A * 2))
    G = np.stack([f0 + R * np.cos(A), R * np.sin(A), np.repeat(Z[:, None], nu, 1)], 2).reshape(-1, 3)
    d, near = cKDTree(p[of]).query(G, k=10)
    w = 1 / (d + 0.03) ** 2
    w /= w.sum(1, keepdims=True)
    moved = np.einsum("fgkj,gk->fgj", P[:, of[near]] - p[of[near]], w)
    # (Its top edge is in under the shirt's own, there where it was cut, in
    # every pose: a little up from it, a little in.)
    e = np.unique(F[(what == TOP) & ~under])
    e = e[np.abs(level[e]) < 1e-6]
    ea = np.arctan2(p[e, 1], p[e, 0] - f0)
    e, ea = e[np.argsort(ea)], np.sort(ea)
    e, ea = np.r_[e[-1], e, e[0]], np.r_[ea[-1] - 2 * np.pi, ea, ea[0] + 2 * np.pi]
    want = (A + np.pi) % (2 * np.pi) - np.pi
    i = np.clip(np.searchsorted(ea, want), 1, len(ea) - 1)
    t = ((want - ea[i - 1]) / np.maximum(ea[i] - ea[i - 1], 1e-6))[None, :, None]
    edge = into(S.bone("chest"), P[:, e[i - 1]] * (1 - t) + P[:, e[i]] * t)
    edge = outof(S.bone("chest"), edge * [1, 0.985, 0.985] + [0.05, 0, 0])
    pull = edge - (G[:nu] + moved[:, :nu])
    # (And the rest under it follows, less the further down.)
    for j in range(4):
        moved[:, j * nu : (j + 1) * nu] += pull * (1 - j / 4)
    faces = []
    for j in range(nv - 1):
        for i in range(nu):
            q = [j * nu + i, j * nu + (i + 1) % nu, (j + 1) * nu + (i + 1) % nu, (j + 1) * nu + i]
            faces += [(q[0], q[2], q[1]), (q[0], q[3], q[2])]
    # (His jeans' top, in under it, goes.)
    hid = (what == PANTS) & (p[F][:, :, 2].min(1) > end + 0.12)
    keep = ~under & ~hid
    F = np.concatenate([F[keep], np.array(faces) + n])
    what = np.r_[what[keep], np.full(len(faces), TOP)]
    return np.concatenate([P, G + moved], 1), F, what


def split(F, P, what):
    """Its own points for each thing he has on."""
    key = F * 16 + what[:, None]
    u, back = np.unique(key, return_inverse=True)
    return back.reshape(F.shape), P[:, u // 16], what


HEM = 0.462
NECKLINE = dict(suit=0.012, crew=0.004, hoodie=0.004, tee=0.0, denim=0.006, bomber=0.01, zip=-0.03)
DIP = dict(suit=-0.15)


# --- Fewer faces ------------------------------------------------------------


def simplify(F, P, extra, faces, prune=False, hold=None):
    """`F` in about `faces` faces, a part of the same points: as near as they
    go to where he is (P) and to `extra` (him in other poses, his light).
    `hold`: the points to be left where they are."""
    import ctypes as ct

    import meshoptimizer as mo
    from meshoptimizer._loader import lib

    # (The package leaves this one's kinds out.)
    fp, up, z = ct.POINTER(ct.c_float), ct.POINTER(ct.c_uint), ct.c_size_t
    lib.meshopt_simplifyWithAttributes.argtypes = [
        *(up, up, z, fp, z, z, fp, z, fp, z),
        *(ct.POINTER(ct.c_ubyte), z, ct.c_float, ct.c_uint, fp),
    ]
    lib.meshopt_simplifyWithAttributes.restype = z

    # (Only the points it has: one left out at the same place holds another.)
    held = np.zeros(len(P), np.uint8) if hold is None else hold.astype(np.uint8)
    F, used, P, held, *extra = compact(F, P, held, *extra)
    size = (P.max(0) - P.min(0)).max()
    at = ((P - P.min(0)) / size).astype(np.float32)
    ex = np.concatenate([e / size if i == 0 else e for i, e in enumerate(extra)], 1).astype(np.float32)
    w = np.concatenate([np.full(e.shape[1], [0.5, 0.25][min(i, 1)]) for i, e in enumerate(extra)]).astype(np.float32)
    idx = F.astype(np.uint32).ravel().copy()
    out = np.zeros(len(idx), np.uint32)
    n = mo.simplify_with_attributes(
        out,
        idx,
        np.ascontiguousarray(at),
        np.ascontiguousarray(ex),
        w,
        vertex_lock=np.ascontiguousarray(held),
        target_index_count=faces * 3,
        target_error=1.0,
        options=mo.SIMPLIFY_PRUNE if prune else 0,
    )
    return used[out[:n].reshape(-1, 3)]


def weld(F, *cols):
    """Points alike in all of `cols` made one: each one's stand-in."""
    key = np.concatenate([np.round(np.asarray(c).reshape(len(c), -1) * 2000) for c in cols], 1).astype(np.int64)
    _, first, back = np.unique(key, axis=0, return_index=True, return_inverse=True)
    return first[back.reshape(-1)]


def whole(F):
    """Without the faces that are only a line."""
    return F[(F[:, 0] != F[:, 1]) & (F[:, 1] != F[:, 2]) & (F[:, 0] != F[:, 2])]


def unwrap(P, F, N_front=None):
    """Each corner's place on a picture of him ([faces, 3, 2], 0 - 1)."""
    import bpy

    bpy.ops.wm.read_factory_settings(use_empty=True)
    me = bpy.data.meshes.new("u")
    me.from_pydata(P.tolist(), [], F.tolist())
    ob = bpy.data.objects.new("u", me)
    bpy.context.scene.collection.objects.link(ob)
    bpy.context.view_layer.objects.active = ob
    ob.select_set(True)
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    bpy.ops.uv.smart_project(angle_limit=1.5, island_margin=0.004, area_weight=0.4)
    if N_front is not None:
        # (His face the most of the picture: it is what is looked at.)
        bpy.ops.object.mode_set(mode="OBJECT")
        uv = np.zeros(len(F) * 6, np.float32)
        me.uv_layers.active.data.foreach_get("uv", uv)
        uv = uv.reshape(-1, 3, 2)
        isl = islands(F, uv)
        for i in np.unique(isl):
            on = isl == i
            uv[on] *= N_front(P[F[on]])
        me.uv_layers.active.data.foreach_set("uv", uv.ravel())
        bpy.ops.object.mode_set(mode="EDIT")
        bpy.ops.mesh.select_all(action="SELECT")
    bpy.ops.uv.select_all(action="SELECT")
    bpy.ops.uv.pack_islands(rotate=True, margin_method="FRACTION", margin=0.006)
    bpy.ops.object.mode_set(mode="OBJECT")
    uv = np.zeros(len(F) * 6, np.float32)
    me.uv_layers.active.data.foreach_get("uv", uv)
    assert len(me.polygons) == len(F)
    return uv.reshape(-1, 3, 2).astype(float)


def islands(F, uv):
    key = np.c_[F.ravel(), np.round(uv.reshape(-1, 2) * 4096).astype(np.int64)]
    _, k = np.unique(key, axis=0, return_inverse=True)
    k = k.reshape(F.shape)
    m = k.max() + 1
    g = sparse.coo_matrix((np.ones(len(k) * 2), (np.r_[k[:, 0], k[:, 0]], np.r_[k[:, 1], k[:, 2]])), shape=(m, m))
    return sparse.csgraph.connected_components(g, directed=False)[1][k[:, 0]]


# --- His light --------------------------------------------------------------

GREY = 0.5


def baked(P, F, others, samples=48):
    """The light on each of his points in each pose ([poses, points]): the
    building's lamps over the court ahead of him, the floor's own light back
    up, a little from the stands behind. `others`: what stands in its way in
    each pose ((points, faces, how light) a list a pose)."""
    import bpy

    bpy.ops.wm.read_factory_settings(use_empty=True)
    sc = bpy.context.scene

    def matte(name, c):
        m = bpy.data.materials.new(name)
        m.use_nodes = True
        q = m.node_tree.nodes["Principled BSDF"].inputs
        q["Base Color"].default_value = (*c, 1)
        q["Roughness"].default_value = 1
        q["Specular IOR Level"].default_value = 0
        return m

    def add(name, V, f, m, smooth_=True):
        me = bpy.data.meshes.new(name)
        me.from_pydata(np.stack([V[:, 1], -V[:, 0], V[:, 2]], 1).tolist(), [], np.asarray(f).tolist())
        me.materials.append(m)
        me.polygons.foreach_set("use_smooth", [smooth_] * len(f))
        o = bpy.data.objects.new(name, me)
        sc.collection.objects.link(o)
        return o

    him = matte("him", (GREY, GREY, GREY))
    m, n = len(P), P.shape[1]
    gap = 12.0
    way = np.array([[0, (k % 6) * gap, 0] for k in range(m)], float)
    way[:, 0] = [-(k // 6) * 30.0 for k in range(m)]
    V = (P + way[:, None]).reshape(-1, 3)
    FF = (F[None] + np.arange(m)[:, None, None] * n).reshape(-1, 3)
    ob = add("him", V, FF, him)
    for k, o in enumerate(others):
        for i, (v, f, c) in enumerate(o):
            add(f"o{k}_{i}", v + way[k], f, matte("o", (c, c, c)))
    floor = matte("floor", (0.42, 0.3, 0.18))
    add("floor", np.array([[-300, -300, 0], [300, -300, 0], [300, 300, 0], [-300, 300, 0]], float), [(0, 1, 2, 3)], floor)
    w = bpy.data.worlds.new("w")
    w.use_nodes = True
    w.node_tree.nodes["Background"].inputs[0].default_value = (0.33, 0.34, 0.36, 1)
    sc.world = w
    from mathutils import Vector

    for to, strength, soft in (((0.62, -0.25, 1.0), 2.1, 0.45), ((0.35, 0.5, 1.0), 1.0, 0.5), ((-0.7, 0.1, 0.9), 0.55, 0.6)):
        lamp = bpy.data.lights.new("l", "SUN")
        lamp.energy = strength
        lamp.angle = soft
        lo = bpy.data.objects.new("l", lamp)
        # (Blender's own way round: his side, and out behind him.)
        lo.rotation_euler = Vector((to[1], -to[0], to[2])).to_track_quat("Z", "Y").to_euler()
        sc.collection.objects.link(lo)
    at = ob.data.color_attributes.new("light", "FLOAT_COLOR", "POINT")
    ob.data.color_attributes.active_color = at
    sc.render.engine = "CYCLES"
    sc.cycles.samples = samples
    sc.cycles.max_bounces = 3
    sc.render.threads_mode = "FIXED"
    sc.render.threads = int(os.environ.get("THREADS", "4"))
    bpy.context.view_layer.objects.active = ob
    ob.select_set(True)
    bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target="VERTEX_COLORS")
    a = np.zeros(m * n * 4, np.float32)
    at = ob.data.color_attributes["light"]
    at.data.foreach_get("color", a)
    c = a.reshape(m, n, 4)[..., :3]
    return (c @ np.array([0.2126, 0.7152, 0.0722])).astype(float)


T0 = time.time()


def say(*a):
    print(f"{time.time() - T0:.0f}s", *a, flush=True)


def kept(at, P, make):
    """His light as last worked out, while he is still the same."""
    if os.path.exists(at + ".npz"):
        q = np.load(at + ".npz")
        if q["P"].shape == P.shape and np.abs(q["P"] - P).max() < 1e-3:
            return q["L"]
    say("light")
    L = make()
    say("lit")
    np.savez(at, P=P.astype(np.float32), L=L)
    return L


def soften(F, n, v, times=2):
    """A number a point, evened with its neighbours' (the bake's grain)."""
    e = edges(F)
    A = sparse.csr_matrix((np.ones(len(e) * 2), (np.r_[e[:, 0], e[:, 1]], np.r_[e[:, 1], e[:, 0]])), shape=(n, n))
    d = np.maximum(np.asarray(A.sum(1)).ravel(), 1)
    for _ in range(times):
        v = v * 0.5 + (A @ v.T).T / d * 0.5 if v.ndim == 2 else v * 0.5 + (A @ v) / d * 0.5
    return v


def nearest(X, N, W, P, F, M, what, big):
    """For each point (its normal N, what it is W): the face of (P, F) it is
    nearest to, of the same thing and facing its way, and where on it (`big`:
    how big all of it is)."""
    A, B, C = P[F[:, 0]], P[F[:, 1]], P[F[:, 2]]
    ab, ac = B - A, C - A
    n = np.cross(ab, ac)
    n /= np.linalg.norm(n, axis=1)[:, None] + 1e-12
    d00, d01, d11 = (ab * ab).sum(1), (ab * ac).sum(1), (ac * ac).sum(1)
    den = d00 * d11 - d01 * d01 + 1e-18
    best = np.zeros(len(X), int)
    bary = np.zeros((len(X), 3))
    for w in np.unique(W):
        f = np.nonzero(what == w)[0]
        x = np.nonzero(W == w)[0]
        if not len(f):
            f = np.arange(len(F))
        # (Only among those whose middles are near.)
        mid = (A[f] + B[f] + C[f]) / 3
        k = min(24, len(f))
        _, near = cKDTree(np.c_[mid, n[f] * big * 0.014]).query(np.c_[X[x], N[x] * big * 0.014], k=k)
        g = f[near.reshape(len(x), k)]
        v = X[x][:, None] - A[g]
        d20, d21 = (v * ab[g]).sum(2), (v * ac[g]).sum(2)
        b1 = (d11[g] * d20 - d01[g] * d21) / den[g]
        b2 = (d00[g] * d21 - d01[g] * d20) / den[g]
        b = np.clip(np.stack([1 - b1 - b2, b1, b2], 2), 0, None)
        b /= b.sum(2, keepdims=True)
        q = b[..., :1] * A[g] + b[..., 1:2] * B[g] + b[..., 2:] * C[g]
        off = np.linalg.norm(q - X[x][:, None], axis=2) + 0.01 * big * (1 - (n[g] * N[x][:, None]).sum(2))
        i = off.argmin(1)
        r = np.arange(len(x))
        best[x] = g[r, i]
        bary[x] = b[r, i]
    return best, bary


def texels(uv, F, size):
    """Which face each pixel of his picture is on, and where on it (those
    just off an edge are the edge's)."""
    face = np.full((size, size), -1)
    bary = np.zeros((size, size, 3))
    T = uv.copy() * size - 0.5
    T[..., 1] = size - 1 - T[..., 1]
    for grow in (0.0, 0.8, 1.6):
        for i, t in enumerate(T):
            x0, y0 = np.floor(t.min(0) - grow).astype(int)
            x1, y1 = np.ceil(t.max(0) + grow).astype(int)
            x0, y0, x1, y1 = max(x0, 0), max(y0, 0), min(x1, size - 1), min(y1, size - 1)
            if x1 < x0 or y1 < y0:
                continue
            X, Y = np.meshgrid(np.arange(x0, x1 + 1), np.arange(y0, y1 + 1))
            a, b, c = t
            d = (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])
            if abs(d) < 1e-9:
                continue
            b1 = ((X - a[0]) * (c[1] - a[1]) - (Y - a[1]) * (c[0] - a[0])) / d
            b2 = ((b[0] - a[0]) * (Y - a[1]) - (b[1] - a[1]) * (X - a[0])) / d
            w = np.stack([1 - b1 - b2, b1, b2], 2)
            if grow:
                cl = np.clip(w, 0, None)
                cl /= cl.sum(2, keepdims=True)
                q = cl @ t
                ok = np.hypot(q[..., 0] - X, q[..., 1] - Y) <= grow
                w = cl
            else:
                ok = (w >= -1e-6).all(2)
            s = (slice(y0, y1 + 1), slice(x0, x1 + 1))
            ok &= face[s] < 0
            face[s] = np.where(ok, i, face[s])
            bary[s] = np.where(ok[..., None], w, bary[s])
    return face, bary


def filled(img, on, times=10):
    """Its pixels grown out over the empty ones."""
    img, on = img.copy(), on.copy()
    for _ in range(times):
        s = np.zeros_like(img)
        c = np.zeros(on.shape)
        for dy, dx in ((0, 1), (0, -1), (1, 0), (-1, 0), (1, 1), (-1, -1), (1, -1), (-1, 1)):
            o = np.roll(on, (dy, dx), (0, 1))
            s += np.roll(img, (dy, dx), (0, 1)) * o[..., None]
            c += o
        new = ~on & (c > 0)
        img[new] = s[new] / c[new][:, None]
        on |= new
    return img


# --- What is drawn on it ----------------------------------------------------


def noise(p, every, seed=0):
    """-1 to 1, by place."""
    q = p / every
    i = np.floor(q).astype(np.int64)
    f = q - i
    f = f * f * (3 - 2 * f)
    out = 0
    for dx in (0, 1):
        for dy in (0, 1):
            for dz in (0, 1):
                h = (i[:, 0] + dx) * 73856093 ^ (i[:, 1] + dy) * 19349663 ^ (i[:, 2] + dz) * 83492791 ^ seed * 2654435
                h = (h ^ (h >> 13)) * 1274126177 & 0x7FFFFFFF
                r = (h % 20011) / 10005 - 1
                w = (f[:, 0] if dx else 1 - f[:, 0]) * (f[:, 1] if dy else 1 - f[:, 1]) * (f[:, 2] if dz else 1 - f[:, 2])
                out = out + r * w
    return out


def line(d, wide, soft=0.006):
    return 1 - smooth(wide / 2, wide / 2 + soft, np.abs(d))


def glyph(text, u, v):
    """Letters, by place (u across 0 - 1, v up 0 - 1)."""
    from PIL import Image, ImageDraw, ImageFont

    im = Image.new("L", (256, 256), 0)
    font = ImageFont.load_default(300)
    d = ImageDraw.Draw(im)
    x0, y0, x1, y1 = d.textbbox((0, 0), text, font=font, stroke_width=9)
    t = Image.new("L", (int(x1 - x0), int(y1 - y0)), 0)
    ImageDraw.Draw(t).text((-x0, -y0), text, 255, font=font, stroke_width=9)
    im = np.asarray(t.resize((256, 256))) / 255
    x = np.clip((u * 256).astype(int), 0, 255)
    y = np.clip(((1 - v) * 256).astype(int), 0, 255)
    return im[y, x] * ((u > 0) & (u < 1) & (v > 0) & (v < 1))


def drawn(b, S, p, n, what, collar, edge):
    """What is on each place of him (stood up, feet: ahead, side, up): how
    light over its own color, its partner color's share, and white or red."""
    H = S.H
    up = S.names.index("up")
    art = b["art"]
    f, s, z = p.T
    zz = z / H
    front = smooth(0.0, 0.25, n[:, 0]) * smooth(-0.05, 0.05, f)
    back = smooth(0.0, 0.25, -n[:, 0])
    mul = 1 + 0.035 * noise(p, 0.03, 1) + 0.03 * noise(p, 0.12, 2)
    share = np.zeros(len(p))
    neu = np.zeros(len(p))
    top, top2, pants, shoes, skin = (what == k for k in (TOP, TOP2, PANTS, SHOES, SKIN))
    wrist = np.minimum(*[np.linalg.norm(p - S.bone("hand" + d)[up, 0], axis=1) for d in "RL"])
    long = b["outfit"] != "ref"
    arm = np.abs(s) > 0.105 * H
    hem = z - (HEM * H if not long else 0)

    # Trousers, jeans.
    side = np.sign(s)
    hip = np.interp(zz, [0, 0.24, 0.45, 0.6], [0.44, 0.43, 0.33, 0.33]) * H / 5.68
    a = np.arctan2(np.abs(s) - hip, f - 0.03)
    if art in ("suit", "zip", "polo"):
        press = line((a - 0.05) * 0.3, 0.02, 0.03) * pants * front
        mul *= 1 + 0.16 * press
    else:
        streak = noise(np.stack([f, s, z * 0.12], 1), 0.022, 5)
        worn = np.exp(-(((zz - 0.36) / 0.08) ** 2)) * front + 0.6 * np.exp(-(((zz - 0.24) / 0.035) ** 2)) * front
        m = 1 + 0.1 * streak + 0.3 * worn
        for at in (1.5, -1.62):
            d = (a - at) * 0.3
            m *= 1 - 0.32 * line(d, 0.012) + 0.12 * line(np.abs(d) - 0.028, 0.01)
        # (Its pockets: the front ones' curve, the back ones' own seams.)
        d = np.hypot(np.abs(s) - 0.62, z - 0.585 * H) - 0.34
        m *= 1 - 0.35 * line(d, 0.014) * front * (zz > 0.44)
        u, v = (np.abs(s) - 0.33) / 0.2, (zz - 0.487) / 0.045
        box = np.maximum(np.abs(u), np.abs(v) - 0.25 * (1 - np.abs(u)) * (v < 0))
        m *= 1 - 0.32 * line(box - 1, 0.08, 0.05) * back * (zz > 0.42)
        m *= 1 - 0.3 * line(s, 0.014) * (zz > 0.44)
        m *= 1 + 0.25 * line(z - 0.21, 0.02, 0.02)
        mul = np.where(pants, mul * m, mul)

    # Shoes: their soles.
    sole = shoes & (z < 0.115)
    neu = np.where(sole, 0.75, neu)
    mul = np.where(sole, mul * (1 - 0.3 * line(z - 0.11, 0.02, 0.01)), mul)
    # Hands: what is between his fingers is by the light.

    # What he has on over it.
    def ribs(on, d, every=0.035, much=0.16):
        return 1 - much * on * (0.5 + 0.5 * np.cos(d / every * 2 * np.pi))

    round_ = np.arctan2(s, f) * 0.45
    neckband = smooth(-0.085, -0.075, collar) * (collar < 0.4)
    low = np.min(z[top]) if top.any() else 0
    m = np.ones(len(p))
    if art in ("crew", "hoodie", "bomber"):
        cuff = smooth(0.4, 0.38, wrist) * arm
        band = smooth(0.17, 0.155, z - low) * ~arm
        neck = neckband * ~arm
        on = np.maximum(np.maximum(cuff, band), neck)
        m *= ribs(np.maximum(band, neck), round_) * ribs(cuff, np.arctan2(n[:, 0], n[:, 1]) * 0.2)
        for d in ((wrist - 0.39) * arm + 9 * ~arm, (z - low - 0.163) + 9 * arm, (collar + 0.08) + 9 * arm):
            m *= 1 - 0.3 * line(d, 0.014)
        if art == "bomber":
            share = np.maximum(share, on)
    if art in ("tee", "polo", "jersey"):
        m *= 1 - 0.22 * line(collar + 0.075, 0.014) * ~arm
    if art == "tee":
        m *= 1 - 0.18 * line(hem - 0.07, 0.012)
    if art == "crew" or art == "tee":
        # The ball on his chest.
        r = 0.054 * H
        u, v = s / r, (zz - 0.66) * H / r
        q = np.hypot(u, v)
        ball = 1 - smooth(0.97, 1.03, q)
        seam = np.maximum.reduce(
            [line(u, 0.1, 0.05), line(v, 0.1, 0.05), line(np.hypot(u - 1.45, v) - 1.05, 0.1, 0.05), line(np.hypot(u + 1.45, v) - 1.05, 0.1, 0.05)]
        )
        share = np.maximum(share, ball * (1 - seam) * (front > 0.3) * (f > 0))
    if art == "hoodie":
        pocket = np.maximum(np.abs(s) / 0.42, np.abs(zz - 0.535) / 0.045)
        slant = np.abs(s) + np.clip(z - 0.51 * H, 0, 1) * 0.55
        m *= 1 - 0.3 * line(np.maximum(slant - 0.44, np.abs(zz - 0.54) * H - 0.24), 0.018) * front
        cord = line(np.abs(s) - 0.12 - 0.02 * np.sin(z * 9), 0.024) * smooth(0.665, 0.67, zz) * smooth(-0.02, -0.04, collar) * front
        neu = np.maximum(neu, cord * 0.85 * top)
        m *= 1 - 0.35 * line(np.abs(s) - 0.142 - 0.02 * np.sin(z * 9), 0.012) * (zz > 0.665) * front
        # (Its name across: a bar with an arch to it.)
        arch = zz * H - 0.71 * H + 0.35 * s * s
        letters = (np.abs(arch) < 0.1) & (np.abs(s) < 0.4) & (np.abs((s / 0.115 + 50) % 1 - 0.5) < 0.38)
        holes = (np.abs(arch) < 0.045) & (np.abs((s / 0.115 + 50) % 1 - 0.5) < 0.14)
        share = np.maximum(share, letters * ~holes * (front > 0.3))
    if art == "zip":
        zipped = line(s, 0.035, 0.008) * (zz > 0.665) * front
        neu = np.maximum(neu, zipped * 0.35)
        m *= 1 - 0.5 * line(np.abs(s) - 0.03, 0.016) * (zz > 0.66) * front
        m *= 1 - 0.3 * line(zz - 0.662, 0.004, 0.003) * (np.abs(s) < 0.05) * front
        m *= 1 - 0.2 * line(z - low - 0.1, 0.014) * ~arm
        mark = np.maximum(np.abs(s - 0.27) / 0.055, np.abs(zz - 0.695) / 0.004)
        share = np.maximum(share, (mark < 1) * front)
    if art == "bomber":
        neu = np.maximum(neu, line(s, 0.028, 0.008) * front * 0.55 * top)
        m *= 1 - 0.45 * line(np.abs(s) - 0.035, 0.022) * front
        m *= 1 - 0.3 * line((np.abs(s) - 0.38) * 0.6 + (zz - 0.53) * H, 0.02) * (np.abs(zz - 0.53) < 0.035) * front
    if art == "denim":
        streak = noise(np.stack([f, s, z * 0.15], 1), 0.024, 6)
        m *= 1 + 0.1 * streak
        m *= 1 - 0.3 * line(np.abs(s) - 0.055, 0.012) * front
        m *= 1 - 0.3 * line(zz - 0.735, 0.0025, 0.0015) * (1 - arm)
        m *= 1 - 0.28 * line(np.abs(s) - 0.17 - (zz - 0.55) * 0.9, 0.012) * (zz < 0.735) * front
        u, v = (np.abs(s) - 0.29) / 0.13, (zz - 0.7) / 0.026
        box = np.maximum(np.abs(u), np.abs(v) - 0.25 * (1 - np.abs(u)) * (v < 0))
        m *= 1 - 0.32 * line(box - 1, 0.1, 0.05) * front
        m *= 1 - 0.3 * line(v - 0.45, 0.12, 0.05) * (np.abs(u) < 1) * front
        dots = np.hypot(s, ((z / 0.3) % 1 - 0.5) * 0.3)
        neu = np.maximum(neu, (dots < 0.024) * front * 0.6 * top)
        m *= 1 - 0.25 * line(wrist - 0.36, 0.014) * arm
        m *= 1 - 0.25 * line(z - low - 0.1, 0.014) * ~arm
    if art == "polo":
        m *= 1 - 0.25 * line(np.abs(s) - 0.055, 0.012) * (zz > 0.69) * front
        m *= 1 - 0.3 * line(zz - 0.69, 0.003, 0.002) * (np.abs(s) < 0.055) * front
        for at in (0.71, 0.735):
            neu = np.maximum(neu, (np.hypot(s, (zz - at) * H) < 0.018) * front * 0.7)
        mark = np.maximum(np.abs(s - 0.26) / 0.08, np.abs(zz - 0.7) / 0.011)
        share = np.maximum(share, np.maximum((mark < 1) * front, neckband * ~arm))
        belt = pants & (z > np.max(z[pants]) - 0.13)
        mul = np.where(belt, mul * 0.45, mul)
        neu = np.where(belt & (np.abs(s) < 0.09) & (f > 0), 0.6, neu)
    if art == "jersey":
        # The jersey over a T-shirt: its armholes, their trim, his number.
        hole = np.abs(s) - np.interp(zz, [0.6, 0.64, 0.68, 0.76, 0.82], [0.17, 0.128, 0.11, 0.098, 0.09]) * H
        sleeve = smooth(-0.006, 0.006, hole)
        trim = np.maximum(line(hole + 0.03, 0.05), neckband * ~arm)
        share = np.maximum(share, np.maximum(sleeve, trim))
        m *= 1 - 0.28 * line(hole, 0.014)
        for face, on, mid, tall, wide in ((1, front * (f > 0), 0.625, 0.5, 0.34), (-1, back * (f < 0), 0.655, 0.72, 0.46)):
            t = b["number"]
            w = wide * (0.62 if t == "1" else 1)
            share = np.maximum(share, glyph(t, 0.5 + face * s / w, 0.5 + (z - mid * H) / tall) * (on > 0.2) * (1 - sleeve))
        m *= 1 - 0.18 * line(hem - 0.06, 0.012)
    if art == "suit":
        # Its lapels, by where it is open.
        d = np.abs(s) - edge
        rise = np.clip((zz - 0.6) / (0.795 - 0.6), 0, 1)
        lapel = 0.05 + 0.2 * smooth(0, 0.75, rise)
        notch = (np.abs(zz - 0.755) < 0.006) & (d > lapel * 0.45) & (d < lapel)
        on = front * (zz > 0.6) * top * ~arm
        m *= 1 - 0.42 * line(d - lapel, 0.02) * on
        m *= 1 + 0.12 * (d < lapel) * on
        m *= 1 - 0.45 * notch * on
        m *= 1 - 0.35 * line(zz - 0.52, 0.006, 0.002) * (np.abs(np.abs(s) - 0.5) < 0.16) * front * top
        square = np.maximum(np.abs(s - 0.33) / 0.055, np.abs(zz - 0.698) / 0.0028)
        neu = np.maximum(neu, (square < 1) * front * 0.9 * top)
        for at in (0.597, 0.555):
            m *= 1 - 0.5 * (np.hypot(s - 0.03, (zz - at) * H) < 0.026) * front * top
        # His tie, down his shirt.
        wide = np.interp(zz, [0.58, 0.62, 0.775, 0.79, 0.8], [0.13, 0.125, 0.055, 0.075, 0.075])
        tie = smooth(wide + 0.008, wide - 0.004, np.abs(s)) * (zz < 0.806) * (f > 0) * top2
        share = np.maximum(share, tie)
        m = np.where(top2, m * (1 - 0.35 * line(np.abs(s) - wide, 0.018) * (zz < 0.806)), m)
        m = np.where(top2, m * (1 - 0.25 * line(zz - 0.778, 0.004, 0.002) * (tie > 0.5)), m)
        m = np.where(top2 & (tie > 0.5), m * (1 - 0.13 * (((s + z) * 14) % 1 < 0.3)), m)
    worn = top | top2
    mul = np.where(worn, mul * m, mul)
    if art != "suit":
        share = share * top
    else:
        share = share * top2
    mul = np.where(skin, 1 + 0.02 * noise(p, 0.05, 3), mul)
    return mul, np.clip(share, 0, 1), np.clip(neu, -1, 1)


# --- One of them, worked out ------------------------------------------------

BODY_PX = 512
HEAD_PX = 256


def finish(P, F, what, L, sizes, px, draw, front=None, up=0, others=(), shaped=(), rim=None):
    """The points, faces at each distance, picture and light of him: `P`
    [poses, points, 3], `L` his light on them, `draw(p, n, what, tri, w)` what
    is on him there. `others`: the poses he is to look like himself in however
    few his faces; `shaped`: those his limbs are to keep their girth in;
    `rim`: his points round his collar, kept clean up close - with a few big
    faces there it is torn, the inside of his shirt and his neck through it."""
    dark = L.max(0) < HIDDEN
    seen = dark[F].sum(1) < 2
    print("  under his clothes", int((~seen).sum()), "of", len(F), "faces", flush=True)
    F, what = F[seen], what[seen]
    # (And the last of what is left going in under there, lit as what it is
    # the edge of.)
    e = edges(F)
    A = sparse.csr_matrix((np.ones(len(e) * 2), (np.r_[e[:, 0], e[:, 1]], np.r_[e[:, 1], e[:, 0]])), shape=(L.shape[1],) * 2)
    lit = (~dark).astype(float)
    L = np.where(dark, (A @ (L * lit).T).T / np.maximum(A @ lit, 1), L)
    n = P.shape[1]
    big = (P[up].max(0) - P[up].min(0)).max()
    W = np.zeros(n, int)
    for i in range(3):
        W[F[:, i]] = what
    # (What is drawn on him, at his own points.)
    N = normals(P[up], F)
    some = np.zeros(n, int)
    for i in range(3):
        some[F[:, i]] = np.arange(len(F))
    m_, s_, n_ = draw(P[up], N, W, F[some], (F[some] == np.arange(n)[:, None]) * 1.0)
    marks = soften(F, n, np.stack([m_, s_, n_]), 1).T
    # The faces up close, and where each is on his picture.
    ex = [np.concatenate([P[o] for o in others], 1)] if len(others) else [np.zeros((n, 1))]
    F0 = simplify(F, P[up], ex + [np.concatenate([L.mean(0)[:, None] * 0.3, marks * 0.25], 1)], sizes[0], hold=rim)
    uv = unwrap(P[up], F0, front)
    say("unwrapped")
    key = np.c_[F0.ravel(), np.round(uv.reshape(-1, 2) * 8192).astype(np.int64)]
    _, first, back = np.unique(key, axis=0, return_index=True, return_inverse=True)
    V0 = F0.ravel()[first]
    UV = uv.reshape(-1, 2)[first]
    T0 = back.reshape(-1, 3)
    # Then the ones farther off: the next still on the picture, the others by
    # their points' own colors.
    X = P[:, V0]
    e2 = [np.concatenate([X[o] for o in others], 1)] if len(others) else [np.zeros((len(V0), 1))]
    lm = L.mean(0)[V0][:, None] * 0.3
    T1 = simplify(T0, X[up], e2 + [np.concatenate([lm, marks[V0] * 0.25], 1)], sizes[1])
    # (Without the picture: one skin of points, each face its own thing.)
    same = weld(T0, X[up], *([X[others[0]]] if len(others) else []))
    G = whole(same[T0])
    # (And the way each point faces: without it an arm's few faces were best
    # spent on its length, all of it drawn out to a point - a spike, held up.)
    e3 = [np.concatenate([X[o] for o in others[:4]], 1)] if len(others) else e2
    faces = np.concatenate([normals(X[o], G) for o in (up, *shaped)], 1) * 0.6
    kinds = np.eye(10)[W[V0]] * 0.5
    T = [T0, T1]
    w0 = W[V0]
    have = {}
    for i in range(len(V0)):
        have.setdefault((same[i], w0[i]), i)
    more = []
    has = np.zeros((len(V0), 10))
    has[same, w0] = 1
    fN = N
    for k in (1, 2, 3):
        G = simplify(G, X[up], e3 + [np.concatenate([lm, kinds, marks[V0] * [0.3, 1, 1], faces], 1)], sizes[k], k == 3, None if rim is None or k > 1 else rim[V0])
        # What each face is: what he is at its middle.
        g = np.cross(X[up][G[:, 1]] - X[up][G[:, 0]], X[up][G[:, 2]] - X[up][G[:, 0]])
        g /= np.linalg.norm(g, axis=1)[:, None] + 1e-12
        c = X[up][G].mean(1)
        _, near = cKDTree(np.c_[P[up], fN * big * 0.018]).query(np.c_[c, g * big * 0.018], k=5)
        # (Of what its corners are the edge or the middle of.)
        at = has[G].sum(1) * 10 + np.stack([(W[near] == i).sum(1) for i in range(10)], 1)
        w = at.argmax(1)
        t = np.zeros_like(G)
        for i in range(len(G)):
            for j in range(3):
                q = (G[i, j], w[i])
                if q not in have:
                    have[q] = len(V0) + len(more)
                    more.append(q)
                t[i, j] = have[q]
        T.append(t)
    if more:
        q = np.array(more)
        V0 = np.r_[V0, V0[q[:, 0]]]
        UV = np.r_[UV, UV[q[:, 0]]]
        W0 = np.r_[w0, q[:, 1]]
    else:
        W0 = w0
    print("  faces", [len(t) for t in T], "points", [len(np.unique(np.concatenate(T[k:]))) for k in range(5)], flush=True)
    # The coarsest's points first.
    order, seen = [], np.zeros(len(V0), bool)
    for t in reversed(T):
        u = np.unique(t)
        u = u[~seen[u]]
        seen[u] = True
        order.append(u)
    order = np.concatenate(order)
    back = np.full(len(V0), -1)
    back[order] = np.arange(len(order))
    T = [back[t] for t in T]
    V0, UV = V0[order], UV[order]
    X, w0 = P[:, V0], W0[order]
    # Their light: what, spread over the faces up close, is nearest his own.
    N = normals(P[up], F)
    M = normals(X[up], T[0])
    fwhat = w0[T[0][:, 0]]
    tri, b = nearest(P[up], N, W, X[up], T[0], M, fwhat, big)
    m = len(V0)
    B = sparse.csr_matrix((b.ravel(), (np.repeat(np.arange(n), 3), T[0][tri].ravel())), shape=(n, m))
    area = np.zeros(n)
    fa = np.linalg.norm(np.cross(P[up][F[:, 1]] - P[up][F[:, 0]], P[up][F[:, 2]] - P[up][F[:, 0]]), axis=1)
    for i in range(3):
        np.add.at(area, F[:, i], fa)
    D = sparse.diags(area / area.mean())
    lam = 0.15
    A = (B.T @ D @ B + sparse.eye(m) * lam).tocsc()
    l0 = np.linalg.solve(A.toarray(), (B.T @ D @ L.T) + lam * L[:, V0].T).T
    l0 = np.clip(l0, 0, None)
    say("shared out")
    # Farther off, without his picture, the light and what is drawn on him
    # are his points' alone, few and far between: what, spread over THOSE
    # faces, is nearest his own.
    A2, b2 = sparse.eye(m) * 0.02, 0.02 * np.c_[L.mean(0)[V0][:, None].repeat(len(L), 1), marks[V0]]
    mine = np.c_[L.T, m_, s_, n_]
    for t, much in zip(T[2:], (1, 0.5, 0.25)):
        w_ = w0[t[:, 0]]
        tri2, bb = nearest(P[up], N, W, X[up], t, normals(X[up], t), w_, big)
        C = sparse.csr_matrix((bb.ravel(), (np.repeat(np.arange(n), 3), t[tri2].ravel())), shape=(n, m))
        A2 = A2 + much * (C.T @ D @ C)
        b2 = b2 + much * (C.T @ D @ mine)
    far = np.linalg.solve(A2.toarray(), b2)
    light_far = np.clip(far[:, : len(L)].T, 0, None)
    vert_far = np.clip(far[:, len(L) :], [0.3, 0, -1], [1.7, 1, 1])
    # His picture: at each pixel, what is there on him as he was made.
    size = px
    face, bw = texels(UV[T[0]], T[0], size)
    on = face >= 0
    fi, bi = face[on], bw[on]
    x = np.einsum("pk,pkj->pj", bi, X[up][T[0][fi]])
    nn = np.einsum("pk,pkj->pj", bi, M[T[0][fi]])
    nn /= np.linalg.norm(nn, axis=1)[:, None] + 1e-12
    tr, tb = nearest(x, nn, fwhat[fi], P[up], F, N, what, big)
    hi = np.einsum("pk,pk->p", tb, L.mean(0)[F[tr]])
    lo = np.einsum("pk,pk->p", bi, l0.mean(0)[T[0][fi]])
    q = np.einsum("pk,pkj->pj", tb, P[up][F[tr]])
    qn = np.einsum("pk,pkj->pj", tb, N[F[tr]])
    mul, share, neu = draw(q, qn, fwhat[fi], F[tr], tb)
    img = np.zeros((size, size, 3))
    img[on, 0] = np.clip((hi + 0.02) / (lo + 0.02), 0.55, 1.5) * mul
    img[on, 1] = share
    img[on, 2] = neu
    img = filled(img, on)
    say("drawn")
    return dict(X=X, UV=UV, what=w0, light=l0, T=T, img=img, light_far=light_far, vert=vert_far)


def chair_at(S, k):
    """The chair he is sat in (its pan and its back), what it hides him of."""

    def box(a, b):
        v = np.array([[(a, b)[i][0], (a, b)[j][1], (a, b)[m][2]] for i in (0, 1) for j in (0, 1) for m in (0, 1)], float)
        return v, [(0, 1, 3, 2), (4, 6, 7, 5), (0, 4, 5, 1), (2, 3, 7, 6), (0, 2, 6, 4), (1, 5, 7, 3)], 0.05

    if S.names[k].startswith("sat"):
        return [box((-0.45, -0.75, 1.15), (0.95, 0.75, 1.4)), box((-0.85, -0.75, 1.3), (-0.6, 0.75, 2.9))]
    return [box((-1.2, -0.75, 1.15), (-0.3, 0.75, 1.4)), box((-1.45, -0.75, 1.3), (-1.2, 0.75, 2.9))]


def head_on(S, k, parts):
    """Some head's parts, on him in pose k."""
    O, u, f, s = head_at(S)
    out = []
    for kind, V, FF, ch in parts:
        V = np.asarray(V) * HEAD_UP * S.H
        out.append((O[k] + V[:, 2:3] * u[k] - V[:, 1:2] * f[k] + V[:, :1] * s[k], triangles(FF)))
    return out


def triangles(FF):
    return np.array([(q[0], q[a], q[a + 1]) for q in FF for a in range(1, len(q) - 1)])


def body(at, work, k):
    import courtsideHeads

    b, S, P, F, what = body_at(at, k)
    print(b["name"], len(F), "faces", P.shape, flush=True)
    # (Whose head, for its shade on him: any, in few faces.)
    parts = []
    for kind, v, ff, _ in courtsideHeads.build(9 if b.get("w") else 0):
        t = simplify(triangles(ff), np.asarray(v, float), [np.zeros((len(v), 1))], 900)
        # (His neck is his body's own here.)
        t = t[np.asarray(v)[t][:, :, 2].min(1) > -0.128]
        t, _, v = compact(t, np.asarray(v, float))
        parts.append((kind, v, t.tolist(), None))
    P, F, what = things(S, P, F, what)
    others = []
    for i in range(len(P)):
        o = chair_at(S, i)
        if not os.environ.get("NOHEAD"):
            o += [(v, f, 0.35) for v, f in head_on(S, i, parts)]
        others.append(o)
    L = kept(f"{work}/light-body{k}", P, lambda: baked(P, F, others, int(os.environ.get("SAMPLES", "32"))))
    L = soften(F, P.shape[1], L)
    up = S.names.index("up")
    q = into(S.bone("neck1"), P)[up]
    collar = q[:, 0] - NECKLINE.get(b["art"], 0.0) * S.H - np.clip(q[:, 1], -0.2, 0.4) * DIP.get(b["art"], -0.32)
    if b["art"] not in ("suit", "zip"):
        collar = to_edge(P[up], F, what)
    # (Where a jacket is open: how far out its edge is, by how high.)
    j = np.unique(F[what == TOP])
    pj = P[up][j]
    edge = np.zeros(P.shape[1])
    if b["art"] == "suit":
        zs = np.linspace(0.5, 0.84, 40) * S.H
        e = [np.min(np.abs(pj[(np.abs(pj[:, 2] - z) < 0.09) & (pj[:, 0] > 0.05)][:, 1]), initial=0.6) for z in zs]
        edge = np.interp(P[up][:, 2], zs, e)

    def draw(p, n, w, tri, tb):
        c = (collar[tri] * tb).sum(1)
        e = (edge[tri] * tb).sum(1)
        return drawn(b, S, p, n, w, c, e)

    others = [S.names.index(x) for x in ("sat", "cheer", "satClap", "rise1", "satPhone", "towel")]
    d = finish(P, F, what, L, BODY_FACES, BODY_PX, draw, up=up, others=others, shaped=others[1:2], rim=round_neck(P[up], F, what))
    O, u, f, s = head_at(S)
    np.savez_compressed(f"{work}/body{k}.npz", H=S.H, head=np.stack([O, u, f, s], 1), names=S.names, **{x: v for x, v in d.items() if x != "T"}, **{f"T{i}": t for i, t in enumerate(d["T"])})


def round_neck(p, F, what):
    """The points round his shirt's collar."""
    f = F[what == TOP]
    e = np.sort(np.concatenate([f[:, [0, 1]], f[:, [1, 2]], f[:, [2, 0]]]), 1)
    # (By place: his clothes' own seams are no edge.)
    same = weld(f, p)
    e = np.sort(same[e], 1)
    u, c = np.unique(e, axis=0, return_counts=True)
    rim = np.unique(u[c == 1])
    rim = rim[(p[rim, 2] > p[:, 2].max() * 0.86) & (np.hypot(p[rim, 0], p[rim, 1]) < 0.5)]
    on = np.zeros(len(p), bool)
    on[rim] = True
    return on[same] if len(same) == len(p) else on


def to_edge(p, F, what):
    """How far each point is in from its shirt's collar (less than nothing)."""
    return -cKDTree(p[round_neck(p, F, what)]).query(p)[0]


def things(S, P, F, what):
    """His phone and the towel he swings, each a point in his hand till he
    has it."""
    P2, F2, W2 = [], [], []
    n = P.shape[1]

    def add(shape_at, faces, w):
        nonlocal n
        pts = np.stack([shape_at(k) for k in range(len(P))])
        P2.append(pts)
        F2.append(np.asarray(faces) + n)
        W2.append(np.full(len(faces), w))
        n += pts.shape[1]

    def held(k, side):
        # (Between his palm and his fingers' ends.)
        return S.hands[k][side].mean(0)

    box = np.array([(x, y, z) for x in (-1, 1) for y in (-1, 1) for z in (-1, 1)], float)
    quads = [(0, 1, 3, 2), (4, 6, 7, 5), (0, 4, 5, 1), (2, 3, 7, 6), (0, 2, 6, 4), (1, 5, 7, 3)]

    def phone(k):
        c = (held(k, 0) + held(k, 1)) / 2
        if S.names[k] != "satPhone":
            return np.tile(held(k, 0), (8, 1))
        face = S.bone("head")[k, 0] + S.bone("head")[k, 1] * 0.7 - c
        face /= np.linalg.norm(face)
        across = np.array([0.0, 1, 0])
        tall = np.cross(face, across)
        tall /= np.linalg.norm(tall)
        return c + face * 0.05 + box[:, :1] * across * 0.125 + box[:, 1:2] * tall * 0.25 + box[:, 2:] * face * 0.014

    add(phone, triangles(quads), BLACK)
    nu, nv = 5, 8
    g = np.array([(i / (nu - 1) - 0.5, j / (nv - 1)) for j in range(nv) for i in range(nu)])
    cells = [(j * nu + i, j * nu + i + 1, (j + 1) * nu + i + 1, (j + 1) * nu + i) for j in range(nv - 1) for i in range(nu - 1)]

    def towel(k):
        # (In the hand that is up the higher.)
        side = int(S.hands[k][1][0][2] > S.hands[k][0][0][2])
        c = held(k, side)
        if S.names[k] not in ("towel", "towelOut"):
            return np.tile(c, (len(g), 1))
        out = -1 if S.names[k] == "towel" else 1
        v = g[:, 1]
        way = c + np.stack([0.25 * v + 0.12 * np.sin(v * 7), out * (1.5 * v - 0.25 * v * v), 0.55 * v - 1.25 * v * v], 1)
        wide = 0.12 + 0.75 * smooth(0, 0.6, v)
        return way + np.stack([g[:, 0] * wide, 0.05 * np.sin(g[:, 0] * 9 + v * 5), g[:, 0] * wide * 0.5], 1)

    add(towel, triangles(cells), WHITE)
    return np.concatenate([P, *P2], 1), np.concatenate([F, *F2]), np.concatenate([what, *W2])


def head(at, work, k):
    import courtsideHeads

    parts = courtsideHeads.build(k)
    h = courtsideHeads.HEADS[k]
    b, S, P, F, what = body_at(at, 8 if h["w"] > 0.5 else 1)
    up = S.names.index("up")
    O, u, f, s = (x[up] for x in head_at(S))
    size = HEAD_UP * S.H
    V, T, W, C = [], [], [], []
    n = 0
    for kind, v, ff, ch in parts:
        v = np.asarray(v, float)
        t = triangles(ff)
        V.append(v)
        T.append(t + n)
        W.append(np.full(len(t), dict(skin=SKIN, hair=HAIR, cap=CAP, black=BLACK)[kind]))
        C.append(np.asarray(ch) if ch is not None else np.tile([0, 0, 0, 1.0], (len(v), 1)))
        n += len(v)
    V, T, W, C = np.concatenate(V), np.concatenate(T), np.concatenate(W), np.concatenate(C)
    print(h["name"], len(T), "faces", len(V), "points", flush=True)
    # (All of him but the end of his neck, that is in this one's.)
    q = into(S.bone("neck1"), P)[up]
    end = (q[:, 0] > (CUT - 0.012) * S.H) & (np.hypot(q[:, 1], q[:, 2]) < 0.5)
    F = F[~end[F].any(1)]
    Q = O + V[:, 2:3] * size * u - V[:, 1:2] * size * f + V[:, :1] * size * s
    L = kept(f"{work}/light-head{k}", Q, lambda: baked(Q[None], T, [[(P[up], F, 0.35)]], int(os.environ.get("SAMPLES", "64"))))
    L = soften(T, len(V), L, 1)
    # Here on in his head's own (feet on somebody a foot tall): ahead, side, up.
    X = np.stack([-V[:, 1], V[:, 0], V[:, 2]], 1) * HEAD_UP

    def draw(p, n, w, tri, tb):
        c = np.einsum("pk,pkj->pj", tb, C[tri])
        mul = c[:, 3] * (1 + 0.02 * noise(p, 0.004, 2))
        hair = w == HAIR
        streak = noise(np.stack([p[:, 0] * 3, p[:, 1] * 3, p[:, 2] * 0.35], 1), 0.0045, 4)
        mul = np.where(hair, mul * (1 + 0.2 * streak), mul)
        cap = w == CAP
        a = np.arctan2(p[:, 1], p[:, 0] + 0.03)
        seam = line(((a / (np.pi / 3) + 60.5) % 1 - 0.5) * 0.05, 0.0015, 0.0015) * (p[:, 2] > 0.02)
        mul = np.where(cap, mul * (1 - 0.25 * seam), mul)
        # (What is on the front of it.)
        mark = (np.hypot(p[:, 1] / 0.016, (p[:, 2] - 0.038) / 0.012) < 1) & (p[:, 0] > 0.02) & cap
        return mul, np.where(w == SKIN, c[:, 0], mark * 1.0), c[:, 1] - c[:, 2]

    def bigger(tri):
        # An island of his face, by how much it is in front.
        c = tri.reshape(-1, 3).mean(0)
        return 1.9 if c[0] > 0.0 and -0.075 < c[2] < 0.045 and abs(c[1]) < 0.03 else 1.0

    d = finish(X[None], T, W, L, HEAD_FACES, HEAD_PX, draw, front=bigger)
    np.savez_compressed(f"{work}/head{k}.npz", **{x: v for x, v in d.items() if x != "T"}, **{f"T{i}": t for i, t in enumerate(d["T"])})


# --- Into the game's own files ----------------------------------------------

UNIT = 1 / 300
LIGHT = 110.0
HEAD_UNIT = 1 / 12000
ATLAS = 2048


def spread_over(X, T, every):
    """Points all over a mesh, evenly."""
    a, b, c = X[T[:, 0]], X[T[:, 1]], X[T[:, 2]]
    area = np.linalg.norm(np.cross(b - a, c - a), axis=1) / 2
    n = max(int(area.sum() / every**2), 500)
    r = np.random.default_rng(1)
    i = r.choice(len(T), n, p=area / area.sum())
    u, v = r.random(n), r.random(n)
    u, v = np.where(u + v > 1, 1 - u, u), np.where(u + v > 1, 1 - v, v)
    return a[i] + u[:, None] * (b - a)[i] + v[:, None] * (c - a)[i]


def off_by(X, T0, T, every):
    """How far a coarser one of him is off the finest (most of it)."""
    a, b = spread_over(X, T0, every), spread_over(X, T, every)
    # (Asked of so many of them.)
    n = max(len(a) // 15000, 1)
    d = np.r_[cKDTree(b).query(a[::n])[0], cKDTree(a).query(b[::n])[0]]
    # (Less what two such spreads of the same are off each other.)
    return max(float(np.percentile(d, 97)) - every * 0.8, 0.0)


def names_of(d):
    return [str(x) for x in d["names"]]


def put_together(at, frames_of, feet, art=None):
    """One body's or head's points and faces, whole numbers."""
    d = dict(np.load(at))
    T = [d[f"T{i}"] for i in range(5)]
    unit = UNIT if frames_of == "body" else HEAD_UNIT
    X = d["X"].copy()
    if feet is not None:
        X[..., 0] += feet[:, None]
    q = np.round(X / unit).astype(int)
    li, far = (np.clip(np.round(np.sqrt(np.clip(d[x], 0, None)) * LIGHT), 0, 255).astype(int) for x in ("light", "light_far"))
    base = max(int(t.max()) for t in T[2:]) + 1
    every = 0.03 if frames_of == "body" else 0.001
    # (Feet off, on somebody six feet tall - in whichever is worst: sat, on
    # his feet, his arms up.)
    held = [names_of(d).index(x) for x in ("sat", "up", "cheer")] if frames_of == "body" else [0]
    off = [0.0] + [max(off_by(X[p], T[0], t, every) for p in held) * (1 if frames_of == "body" else 6) for t in T[1:]]
    # (What is drawn small on him - a ball, a cord, the whites of his eyes -
    # is no more than a smear on faces this few: left off him, but for a
    # jersey's sleeves, a tie, his soles.)
    v = d["vert"].copy()
    if art is None:
        v[:, 2] *= 0.3
    else:
        worn = np.isin(d["what"], (TOP, TOP2))
        v[worn, 2] = 0
        if art not in ("suit", "jersey"):
            v[worn, 1] = 0
    aux = np.stack(
        [
            d["what"],
            np.clip(np.round(v[:, 0] * 128), 0, 255),
            np.clip(np.round(v[:, 1] * 255), 0, 255),
            np.clip(np.round(v[:, 2] * 127 + 128), 0, 255),
        ],
        1,
    ).astype(np.uint8)
    return dict(q=q, light=li, far=far, T=T, base=base, off=off, aux=aux, uv=d["UV"], img=d["img"], d=d)


def nearest_before(p, start=0):
    """For each point, one near it among those before it: what it is told by
    (how far it is from that one, in every pose, is a small number)."""
    n = len(p)
    out = np.zeros(n, int)
    step = 64
    for a in range(1, n, step):
        b = min(a + step, n)
        d = ((p[a:b, None] - p[None, :b]) ** 2).sum(2).astype(float)
        d[np.arange(b)[None] >= np.arange(a, b)[:, None]] = np.inf
        out[a:b] = d.argmin(1)
    return out


def coded(m, a, b):
    """His points a to b, small numbers: each by how far it is from the one
    near it before it, and how that has changed since the pose before."""
    pv = np.c_[m["q"], m["light" if a else "far"][..., None]]
    near = nearest_before(m["q"][min(12, len(pv) - 1)])
    r = pv - pv[:, near]
    r[:, 0] = pv[:, 0]
    r = r[:, a:b]
    r = np.concatenate([r[:1], np.diff(r, axis=0)])
    z = np.where(r < 0, -2 * r - 1, 2 * r).astype(np.uint16)
    # (Each axis of each pose on its own, low bytes then high.)
    z = z.transpose(2, 0, 1)
    return near[a:b].astype("<u2").tobytes() + (z & 255).astype(np.uint8).tobytes() + (z >> 8).astype(np.uint8).tobytes()


def pack(work, out):
    import gzip

    from PIL import Image

    models = []
    joints = []
    names = None
    for k, b in enumerate(BODIES):
        f = f"{work}/body{k}.npz"
        d = np.load(f)
        names = [str(x) for x in d["names"]]
        # Up, his feet are where they were as he sat.
        X = d["X"]
        w = d["what"]
        shoe = X[:, w == SHOES][..., 0].mean(1)
        sat = np.array([n.startswith("sat") for n in names])
        rest = shoe[names.index("sat")] - 0.12
        feet = np.where(sat, 0, rest - shoe)
        m = put_together(f, "body", feet, b["art"])
        m["name"] = b["name"]
        h = d["head"].copy()
        h[:, 0, 0] += feet
        q = np.concatenate([np.round(h[:, 0] / UNIT), np.round(h[:, 1:3].reshape(len(names), -1) * 32000)], 1)
        joints.append(q.astype("<i2"))
        m["H"] = float(d["H"])
        models.append(m)
    import courtsideHeads

    for k, h in enumerate(courtsideHeads.HEADS):
        m = put_together(f"{work}/head{k}.npz", "head", None)
        m["name"] = h["name"]
        models.append(m)

    # His picture's place on the one they are all in.
    atlas = np.zeros((ATLAS, ATLAS, 3), np.uint8)
    for k, m in enumerate(models):
        body_ = k < len(BODIES)
        px = BODY_PX if body_ else HEAD_PX
        j = k if body_ else k - len(BODIES)
        if body_:
            x, y = (j % 4) * px, (j // 4) * px
        else:
            x, y = (j % 8) * px, 3 * BODY_PX + (j // 8) * px
        i = m["img"]
        atlas[y : y + px, x : x + px] = np.stack(
            [np.clip(i[..., 0] * 128, 0, 255), np.clip(i[..., 1] * 255, 0, 255), np.clip(i[..., 2] * 127 + 128, 0, 255)], 2
        ).round()
        u = m["uv"]
        m["uv"] = np.stack([(x + u[:, 0] * px) / ATLAS, (y + (1 - u[:, 1]) * px) / ATLAS], 1)

    def file(name, a, b, levels, more):
        meta = dict(
            unit=UNIT,
            headUnit=HEAD_UNIT,
            light=LIGHT,
            frames=names,
            models=[
                dict(
                    name=m["name"],
                    **(dict(tall=round(m["H"], 4)) if "H" in m else {}),
                    n=b(m) - a(m),
                    levels=[len(m["T"][i]) * 3 for i in levels],
                    off=[round(m["off"][i], 4) for i in levels],
                )
                for m in models
            ],
        )
        j = json.dumps(meta, separators=(",", ":")).encode()
        j += b" " * (-len(j) % 4)
        parts = [b"CSPL", np.array([1, len(j)], "<u4").tobytes(), j]
        for m in models:
            p = coded(m, a(m), b(m))
            aux = m["aux"][a(m) : b(m)].T.tobytes()
            tri = np.concatenate([m["T"][i].ravel() for i in levels]).astype("<u2")
            if more:
                # (The light on the first ones as they are up close: from
                # one pose to the next.)
                li = m["light"][:, : a(m)]
                parts.append((np.concatenate([li[:1], np.diff(li, axis=0)]) & 255).astype(np.uint8).tobytes())
            parts += [p, aux, (tri & 255).astype(np.uint8).tobytes(), (tri >> 8).astype(np.uint8).tobytes()]
            if more:
                parts.append(np.round(m["uv"] * 65535).astype("<u2").T.tobytes())
        if not more:
            parts += [q.tobytes() for q in joints]
        raw = b"".join(parts)
        z = gzip.compress(raw, 9, mtime=0)
        open(f"{out}/{name}", "wb").write(z)
        print(name, len(raw), "->", len(z), "points", sum(b(m) - a(m) for m in models))

    file("courtside-people.bin", lambda m: 0, lambda m: m["base"], (2, 3, 4), False)
    file("courtside-people-fine.bin", lambda m: m["base"], lambda m: m["q"].shape[1], (0, 1), True)
    Image.fromarray(atlas).save(f"{out}/courtside-people.webp", lossless=True, method=6)
    print("picture", os.path.getsize(f"{out}/courtside-people.webp"))
    for m in models:
        print(m["name"], m["base"], m["q"].shape[1], [len(t) for t in m["T"]], [round(o, 3) for o in m["off"]])


if __name__ == "__main__":
    at, work, job, arg = sys.argv[1:5]
    os.makedirs(work, exist_ok=True)
    if job == "body":
        body(at, work, int(arg))
    elif job == "head":
        head(at, work, int(arg))
    else:
        pack(work, arg)
