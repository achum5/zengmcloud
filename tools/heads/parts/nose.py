# THE NOSES (faces.js's 17 - see kit.py, README.md): each sculpted from its
# drawing traced (traces/nose.json): where it starts and ends down the face,
# how wide its wings are drawn, and, for a nose drawn from the side, its
# profile itself - a bridge swept down it, a tip, two wings, a columella,
# its nostrils pressed up under it, all smoothly joined, filleted into the
# face. Units: faces.js's, from where faces.js centers a nose, (200, 370).
import numpy as np

from kit import ellipsoid, pressed, smin

PART = "nose"
# (Skin, the drawing's lines on it where it faces ahead; standing out of
# the face's own shape; the face's own nose relief left off under it -
# see faceParts.ts.)
HEAD = {"paint": "skin", "rest": "face", "replaces": ["nose"]}
LODS = [1400, 450, 140]
AT = np.array([200.0, 370.0, 0.0])


def along(pts, y):
    pts = sorted(pts)
    ys = np.array([p[0] for p in pts], float)
    zs = np.array([p[1] for p in pts], float)
    return np.interp(y, ys, zs)


# THE NOSES. Each: `root` where its bridge starts (y), `tip` its tip (y,
# how far out), `sub` where it meets the lip (y); `profile` the bridge's
# height down it (y, z) - traced for a nose drawn from the side - else a
# straight bridge with `hump` (under 0 a scoop) and `rise` (how fast it
# comes out of the face, 1 straight); `bridge` half its width at the root
# and near the tip; `lobe` its tip's radii (x, y, z); `wing` each wing
# (x out, y, rx, ry, rz, height); `nostril` (x, y, rx, ry, rz); `up` the
# tip turned up (its underside back to the lip rising so much).
AVG = dict(
    root=-50,
    rootZ=3,
    tip=(8, 30),
    sub=16,
    hump=0.0,
    rise=1.0,
    bridge=(6.5, 9),
    lobe=(9, 8, 9),
    wing=(17, 11, 8, 8, 9, 12),
    nostril=(7, 14, 4.5, 2.2, 6),
    col=4.5,
    up=0.0,
)


def spec(**kw):
    s = dict(AVG)
    s.update(kw)
    return s


IDS = NOSES = {
    # A long, narrow nose, its tip a big round bulb (a tall U).
    "honker": spec(
        root=-50, tip=(16, 40), sub=30, hump=0.05, rise=1.1, bridge=(10, 13),
        lobe=(15, 13, 15), wing=(13, 20, 7, 9, 8, 13), nostril=(6.5, 26, 4.2, 2.2, 6),
    ),
    # Wide and flat: its wings far apart, low, a short nose.
    "nose1": spec(
        root=-50, tip=(-1, 25), sub=7, rise=0.85, bridge=(7, 10),
        lobe=(11, 9, 9), wing=(24, 0, 10, 8, 9, 13), nostril=(10, 5, 5.5, 2.5, 6),
    ),
    # Drawn from the side: a long straight nose, its tip round.
    "nose2": spec(
        root=-46, tip=(12, 32), sub=27,
        profile=[(-46, 3), (-32, 6), (-22, 12), (-11, 19), (-1, 26), (8, 31), (12, 32)],
        bridge=(6.5, 8.5), lobe=(9, 9, 10), wing=(17, 21, 8, 9, 9, 12),
        nostril=(7, 23, 4.5, 2.2, 6),
    ),
    # A pointed tip (a V).
    "nose3": spec(
        root=-50, tip=(6, 31), sub=13, bridge=(6, 7.5),
        lobe=(6.5, 7, 8), wing=(18, 6, 8, 7, 8, 11), nostril=(6.5, 10, 4, 2, 5),
        up=0.1,
    ),
    # Drawn from the side: small, turned up.
    "nose4": spec(
        root=-42, tip=(12, 23), sub=22,
        profile=[(-42, 3), (-25, 5), (-12, 8), (-1, 13), (7, 19), (12, 23)],
        bridge=(6, 8), lobe=(8.5, 7.5, 8), wing=(15, 17, 7, 7, 7, 10),
        nostril=(6, 19, 4, 2, 5), up=0.35,
    ),
    # Wide nostrils, its wings flared.
    "nose5": spec(
        root=-48, tip=(1, 27), sub=11, rise=0.9, bridge=(7, 10),
        lobe=(11, 9, 9.5), wing=(26, 0, 11, 9, 9, 14), nostril=(11, 7, 6, 2.6, 6),
    ),
    # A big nose all drawn: its bridge's sides, its wide wings round a bulb.
    "nose6": spec(
        root=-46, tip=(24, 36), sub=37, rise=1.05, bridge=(10, 13.5),
        lobe=(13, 11, 12), wing=(21, 24, 10, 10, 10, 15), nostril=(10, 33, 5.5, 2.5, 7),
    ),
    # A straight bridge down to it (the line drawn) over small wings.
    "nose7": spec(
        root=-50, tip=(13, 31), sub=21, bridge=(5.5, 7.5),
        lobe=(8, 7.5, 8.5), wing=(16, 17, 7.5, 7.5, 8, 11), nostril=(6.5, 18, 4, 2, 5),
    ),
    # Small: a short bridge (drawn) over a round little tip.
    "nose8": spec(
        root=-46, tip=(6, 25), sub=16, bridge=(5, 7),
        lobe=(8, 7.5, 8), wing=(12, 11, 6.5, 7, 7, 10), nostril=(5.5, 12, 3.6, 2, 5),
        up=0.15,
    ),
    # Drawn from the side: a little hook to it.
    "nose9": spec(
        root=-46, tip=(12, 28), sub=22,
        profile=[(-46, 3), (-22, 6), (-16, 10), (-10, 15), (-4, 19), (2, 23), (7, 26), (12, 28)],
        bridge=(6, 8), lobe=(8.5, 8, 9), wing=(15, 18, 7, 7.5, 8, 11),
        nostril=(6.5, 19, 4, 2, 5.5), up=-0.15,
    ),
    # A little button.
    "nose10": spec(
        root=-46, tip=(-2, 22), sub=6, rise=0.9, bridge=(5.5, 7),
        lobe=(8, 7, 7.5), wing=(13, -1, 6.5, 6.5, 7, 9), nostril=(6, 3, 3.5, 1.8, 4.5),
        up=0.2,
    ),
    # Round nostrils, wings round them.
    "nose11": spec(
        root=-50, tip=(4, 28), sub=15, bridge=(6.5, 9.5),
        lobe=(10, 8.5, 9.5), wing=(22, 6, 9.5, 9, 9, 13), nostril=(9.5, 11, 5, 2.4, 6),
    ),
    # A big long nose: its bridge drawn down it, a broad bulb, wide wings.
    "nose12": spec(
        root=-48, tip=(12, 38), sub=25, rise=1.05, bridge=(7.5, 11),
        lobe=(13, 11, 12.5), wing=(24, 12, 11, 10, 10, 15), nostril=(10.5, 20, 5.5, 2.6, 7),
    ),
    # Drawn from the side: a big round nose, a hook down its bridge.
    "nose13": spec(
        root=-46, tip=(14, 42), sub=30,
        profile=[(-46, 3), (-32, 4), (-25, 12), (-18, 21), (-9, 31), (3, 39), (14, 42)],
        bridge=(7.5, 11), lobe=(12, 11, 12), wing=(20, 24, 9.5, 10, 10, 14),
        nostril=(8.5, 27, 5, 2.4, 6.5), up=-0.1,
    ),
    # Tiny, turned up (an arch seen from below).
    "nose14": spec(
        root=-44, tip=(-2, 21), sub=10, rise=0.85, bridge=(5, 6.5),
        lobe=(8.5, 7.5, 8.5), wing=(10, 2, 5.5, 5.5, 6, 8.5), nostril=(5, 6, 3, 1.8, 4.5),
        up=0.35,
    ),
    # Drawn from the side: long and pointed, out far, its tip turned up -
    # a real long nose (see LONGEST), not the drawing's spike.
    "pinocchio": spec(
        root=-48, tip=(-2, 44), sub=14, hump=0.08, rise=1.05, bridge=(5.5, 7),
        lobe=(7, 7, 8), wing=(14, 9, 7, 8, 7, 10), nostril=(5.5, 11, 3.6, 2, 5),
        up=0.25, col=3.8, long=True,
    ),
    # Small (a crescent under it).
    "small": spec(
        root=-46, tip=(2, 24), sub=10, rise=0.9, bridge=(5.5, 7.5),
        lobe=(8.5, 7.5, 8), wing=(17, 2, 7.5, 7, 7.5, 10), nostril=(7, 7, 4, 2, 5),
        up=0.15,
    ),
}

def smooth(t):
    t = np.clip(t, 0.0, 1.0)
    return t * t * (3 - 2 * t)


def lerp(a, b, t):
    return a + (b - a) * t


def above0(a, k):
    """`a`, or the face (0) where it is under it - smoothly, a fillet so
    round between."""
    return -smin(-a, np.zeros_like(a), k)


# HOW A REAL NOSE IS BUILT (Farkas; Daniel's "Aesthetic and functional
# anatomy of the nose"): its BRIDGE a narrow ridge, flat across its top
# between two lines down it (the dorsal lines - where the light on it
# turns), its SIDES walls falling to his cheeks - low and broad at its
# root, into the corners of his eyes, steep down its lower half; its TIP a
# lobule of two domes side by side, a little proud of the bridge just
# over it (the supratip break), rolling under to its COLUMELLA, the strip
# down between his nostrils to his lip; its WINGS (alae) thick curved
# lobes round each side of its foot, a crease over each where it meets
# the tip (the alar groove) and a sharp one where it meets his cheek (the
# alar-facial groove); his NOSTRILS openings under it between its wings
# and its columella, dark inside. Out of his face so far as a man's (the
# tip about 0.6 of the nose's length out from his cheek, Goode) - more
# than a drawing shows, for nothing of it changes from in front.


def frame(s):
    root, rootZ = s["root"], s["rootZ"]
    tipY, proj = s["tip"]
    lx, ly, lz = s["lobe"]
    sub = s["sub"]
    # (The bridge's top line ends a little under the tip's top: the domes
    # stand out of it - the supratip break.)
    top_end = tipY - ly * 0.45
    endZ = proj - max(1.8, lz * 0.22)
    if "profile" in s:
        pts = sorted(s["profile"])
        ys = np.array([p[0] for p in pts], float)
        zs = np.array([p[1] for p in pts], float)
        zs = zs * (endZ / max(zs[-1], 1e-6)) ** smooth((ys - ys[0]) / max(ys[-1] - ys[0], 1e-6))
        top_end = ys[-1]

        def prof(y):
            return np.interp(y, ys, zs)

    else:

        def prof(y):
            t = np.clip((y - root) / (top_end - root), 0, 1)
            return rootZ + (endZ - rootZ) * (t ** s["rise"] + s["hump"] * np.sin(np.pi * t))

    def zc(y):
        z = prof(y)
        # (Out of his nasion above its root...)
        z = np.where(y < root, prof(root) * smooth((y - (root - 22)) / 22), z)
        # (...under its tip back in to his lip, its base.)
        u = np.clip((y - top_end) / max(sub + 1 - top_end, 1e-6), 0, 1)
        z = np.where(y > top_end, endZ * (1 - u ** (1.5 - s["up"])) ** 0.75, z)
        return z

    return dict(root=root, tipY=tipY, proj=proj, lobe=(lx, ly, lz), sub=sub, top_end=top_end, zc=zc)


def dorsum(s):
    """Its bridge and sides, a height over the face (x across, y down)."""
    fr = frame(s)
    root, tipY, top_end, zc = fr["root"], fr["tipY"], fr["top_end"], fr["zc"]
    lx = fr["lobe"][0]
    wx, wrx = s["wing"][0], s["wing"][2]
    b0, b1 = s["bridge"]

    def H(x, y):
        z = zc(y)
        t = np.clip((y - root) / max(tipY - root, 1e-6), 0, 1)
        # (Its top, flat across between its dorsal lines: narrow at the
        # bones, a little wider down to the tip; under the tip, its base.)
        w = lerp(b0, b1, t)
        u = np.clip((y - top_end) / max(s["sub"] - top_end, 1e-6), 0, 1)
        k = smooth((y - (top_end - 10)) / 10)
        w = lerp(w, lerp(np.maximum(b1, lx * 0.8), lx * 0.9, u), k)
        # (Where its sides reach his face: broad and low at its root, into
        # the corners of his eyes; down its length as a real nose's - so
        # far out from its top, however far out it stands (a long nose is
        # not a broad one); its wings its foot.)
        broad = 12 * (1 - smooth(t * 2.4))
        spread = np.minimum(z * 0.7, SPREAD) + broad
        R = w + np.maximum(spread, 3.0)
        d = np.abs(x)
        # (Across it: round over its top, its walls falling to his cheeks,
        # turning out into them at their foot - a rounded shoulder, a
        # hollow foot, no edges.)
        u = np.clip((d - w * 0.35) / np.maximum(R - w * 0.35, 1e-6), 0, 1)
        g = 1 - u * u * u * (u * (u * 6 - 15) + 10)
        top = z * g - z * 0.06 * np.minimum(d / R, 1) ** 2 - np.maximum(d - R, 0)
        # (Its lower part one mass round its foot, out to its wings - its
        # tip and wings on it, not balls side by side.)
        ly = fr["lobe"][1]
        low = smooth((y - (tipY - ly * 1.3 - 12)) / 16)
        Rl = np.maximum(wx + wrx * 0.3, w + 3)
        ul = np.clip(d / Rl, 0, 1)
        dome = z * np.clip(1 - ul * ul * ul * (ul * (ul * 6 - 15) + 10), 0, 1) ** 0.8 - np.maximum(d - Rl, 0)
        top = lerp(top, np.maximum(top, dome), low)
        top = top - 4.0 * (1 - smooth(z / 3.0))
        # (Into his face round its foot, a soft fillet.)
        return above0(top, 2.5)

    return H, fr


# (How far its walls reach out from its top at most, either side.)
SPREAD = 19.0


def heightfield(H, P, e=0.25):
    x, y, z = P[..., 0], P[..., 1], P[..., 2]
    h = H(x, y)
    gx = (H(x + e, y) - H(x - e, y)) / (2 * e)
    gy = (H(x, y + e) - H(x, y - e)) / (2 * e)
    return (z - h) / np.sqrt(1 + gx * gx + gy * gy)


def cone(P, a, b, ra, rb, sy=1.0):
    """A rod from a to b, so thick at each end (taller than thick by sy)."""
    sc = np.array([1.0, 1.0 / sy, 1.0])
    a = np.asarray(a, float) * sc
    b = np.asarray(b, float) * sc
    Q = P * sc
    ab = b - a
    t = np.clip(np.sum((Q - a) * ab, axis=-1) / max(np.dot(ab, ab), 1e-9), 0, 1)
    c = a + t[..., None] * ab
    return np.linalg.norm(Q - c, axis=-1) - lerp(ra, rb, t)


def bezier(a, c, b, n):
    a, c, b = (np.asarray(v, float) for v in (a, c, b))
    ts = np.linspace(0, 1, n + 1)
    return [(1 - t) ** 2 * a + 2 * (1 - t) * t * c + t * t * b for t in ts]


def wing_at(s, fr, side):
    """Each wing: a thick egg of a lobe round its side of the foot, its
    big end back on his cheek, its small end forward into the side of the
    tip, half in his face."""
    wx, wy, rx, ry, rz, wh = s["wing"]
    c = (side * wx * 0.8, wy - ry * 0.05, wh * 0.4)
    r = (rx * 1.55, ry * 1.0, rz * 0.56)
    return c, r


def turned(P, c, side, a):
    """Points round c turned so much (about up and down) - its front end
    in toward his middle."""
    Q = P - np.asarray(c, float)
    ca, sa = np.cos(a * side), np.sin(a * side)
    x = Q[..., 0] * ca - Q[..., 2] * sa
    z = Q[..., 0] * sa + Q[..., 2] * ca
    return np.stack([x, Q[..., 1], z], axis=-1)


WING_TURN = 0.62
# (How soft the crease over each wing, where it meets the tip.)
WING_JOIN = 4.0


def nostril_at(s, H, fr, side):
    """Each nostril: a teardrop opening up under it, as long front to back
    as a real one (about twice as long as wide), between its columella and
    its wing - pressed up into it, not cut through (see kit.pressed)."""
    nx, ny, rx, ry, rz = s["nostril"]
    # (Smaller as its tip turns up and shows them - not holes punched in
    # the front of it.)
    k = 1 - 0.4 * max(s["up"], 0)
    r = (rx * NOSTRIL[0] * k, ry * NOSTRIL[1], rz * NOSTRIL[2] * k)
    x = max(nx, s["col"] * 0.95 + r[0] * 0.75)
    z = float(H(np.array(x), np.array(ny + ry))) * 0.5 + s["up"] * 2
    return (side * x, ny + ry * 0.7, z), r


# (How much bigger than the spec's, across, up and front to back.)
NOSTRIL = (1.25, 1.7, 1.9)
NOSTRIL_DEEP = 6.0


def tilt(P, c, side, a=0.38):
    """Points round a nostril, its long way turned (front end in toward
    the columella, back end out to the wing)."""
    Q = P - np.asarray(c, float)
    ca, sa = np.cos(a * side), np.sin(a * side)
    x = Q[..., 0] * ca - Q[..., 2] * sa
    z = Q[..., 0] * sa + Q[..., 2] * ca
    return np.stack([x, Q[..., 1], z], axis=-1)


# (Room round it.)
FILLET = 2.5


# (Its tip's half width at least so much of its wings'.)
TIP_OF_WINGS = 0.44
# (The longest real nose, out from his face.)
LONGEST = 58.0


# (Out of the face as far as a real nose: a drawing gives none.)
DEPTH = 1.4


def deeper(s):
    s = dict(s)
    # (Its tip as broad as a real one is for its wings: about half as wide
    # as they are, all told - a broad nose's tip broad, not a little ball
    # between two big ones.)
    lx, ly, lz = s["lobe"]
    s["lobe"] = (max(lx, (s["wing"][0] + s["wing"][2]) * TIP_OF_WINGS), ly, lz)
    s["tip"] = (s["tip"][0], s["tip"][1] * DEPTH)
    if "profile" in s:
        s["profile"] = [(y, z * DEPTH) for y, z in s["profile"]]
    # (A nose drawn as a caricature's - Pinocchio's - out only as far as
    # the longest real ones: long, not a spike.)
    if s.get("long"):
        s["tip"] = (s["tip"][0], LONGEST)
    wx, wy, rx, ry, rz, wh = s["wing"]
    s["wing"] = (wx, wy, rx, ry, rz, wh * (1 + (DEPTH - 1) * 0.5))
    return s


def build(id):
    s = deeper(NOSES[id])
    H, fr = dorsum(s)
    tipY, proj = fr["tipY"], fr["proj"]
    lx, ly, lz = fr["lobe"]
    sub, col, up = s["sub"], s["col"], s["up"]
    wings = [wing_at(s, fr, side) for side in (-1, 1)]
    holes = [nostril_at(s, H, fr, side) for side in (-1, 1)]
    cz = min(proj, 40.0)

    def field(P):
        P = P - AT
        d = heightfield(H, P)
        # (Its tip: the lobule, and its two domes.)
        tip = ellipsoid(P, (0.0, tipY, proj - lz), (lx, ly, lz))
        for side in (-1, 1):
            tip = smin(
                tip,
                ellipsoid(P, (side * lx * 0.36, tipY - ly * 0.05, proj - lz * 0.6), (lx * 0.55, ly * 0.62, lz * 0.6)),
                1.6,
            )
        d = smin(d, tip, 3.0)
        # (Its columella, from under its tip down to his lip.)
        c0 = (0.0, tipY + ly * 0.55, proj - lz * 0.85)
        c1 = (0.0, sub - col * 0.4 - up * 3, cz * 0.12)
        d = smin(d, cone(P, c0, c1, col * 0.8, col * 1.05, 1.15), 2.4)
        # (Its wings, round its foot: a crease over each.)
        for (c, r), side in zip(wings, (-1, 1)):
            d = smin(d, ellipsoid(turned(P, c, side, WING_TURN), (0, 0, 0), r), WING_JOIN)
        # (His nostrils, up under it.)
        for (c, r), side in zip(holes, (-1, 1)):
            q = tilt(P, c, side)
            d = d + pressed(q, (0, 0, 0), r, NOSTRIL_DEEP)
        return d

    return field, fr, holes


def _dirs(n=40):
    """So many ways out over a hemisphere, as much as light comes from
    each (cosine weighted), round +z."""
    i = np.arange(n) + 0.5
    r = np.sqrt(i / n)
    a = i * np.pi * (3 - np.sqrt(5))
    return np.stack([r * np.cos(a), r * np.sin(a), np.sqrt(1 - r * r)], -1)


# THE LIGHT ON IT: the arena's lights over him, a little toward the
# camera (meshGl.ts realLit K: up, toward 0.35 - the left of it left out,
# both ways alike), as a soft disc; how far round.
KEY = np.array([0.0, -1.0, 0.35]) / np.hypot(1.0, 0.35)
KEY_SOFT = 0.45


def _cone(n=16):
    i = np.arange(n) + 0.5
    r = np.sqrt(i / n) * KEY_SOFT
    a = i * np.pi * (3 - np.sqrt(5))
    t1 = np.array([1.0, 0.0, 0.0])
    t2 = np.cross(KEY, t1)
    W = KEY[None] + r[:, None] * (np.cos(a)[:, None] * t1 + np.sin(a)[:, None] * t2)
    return W / np.linalg.norm(W, axis=1, keepdims=True)


def _trace(field, O, W, reach, steps=40):
    """Each way from each point: how near (0 - 1, 0 none) it is stopped."""
    t = np.full(W.shape[:2], 0.5)
    hit = np.zeros(W.shape[:2])
    live = np.ones(W.shape[:2], bool)
    for _ in range(steps):
        X = O + W * t[..., None]
        d = field(X.reshape(-1, 3)).reshape(t.shape)
        stop = live & (d < 0.08)
        # (Stopped by it, not by the face plane round it: a real face
        # curves away there.)
        now = stop & (X[..., 2] > 1.2)
        hit[now] = 1 - (t[now] / reach) ** 1.5
        live &= ~stop
        t = np.where(live, t + np.maximum(d * 0.9, 0.25), t)
        live &= t < reach
        if not live.any():
            break
    return hit


def ao(field, P, N, reach=26.0):
    """How shut in each point is (0 open - 1): how much of the light from
    all round it the rest of it (and the face) stops, each way out from
    it traced through the field - a nearer stop darker."""
    D = _dirs()
    t1 = np.cross(N, np.array([0.0, 1.0, 0.0]))
    bad = np.linalg.norm(t1, axis=1) < 1e-3
    t1[bad] = np.cross(N[bad], np.array([1.0, 0.0, 0.0]))
    t1 /= np.linalg.norm(t1, axis=1, keepdims=True)
    t2 = np.cross(N, t1)
    W = D[None, :, 0:1] * t1[:, None] + D[None, :, 1:2] * t2[:, None] + D[None, :, 2:3] * N[:, None]
    O = P[:, None, :] + N[:, None, :] * 0.4
    return _trace(field, O, W, reach).mean(axis=1)


def in_shadow(field, P, N, reach=34.0):
    """How much of the lights over him it keeps off each point (0 - 1) -
    softer the further it falls (the lights are rows of them, broad, and
    his lip stands out into the light under it)."""
    W = np.broadcast_to(_cone()[None], (len(P), 16, 3))
    O = P[:, None, :] + N[:, None, :] * 0.4
    return np.clip(_trace(field, O, W, reach).mean(axis=1) * 1.25, 0, 1)


# (How dark shut in, and inside his nostrils.)
SHADE = {"ao": 0.6, "ao_from": 0.04, "nostril": 0.7, "shadow": 0.35}
# (On his face round it: so dark shut in, in its shadow; every so many units.)
FACE = {"ao": 0.45, "shadow": 0.42, "res": 2.0, "soft": 1.4}


def sculpt(id, tr):
    """Its field and shade (placed coordinates) and the box round it."""
    field, fr, holes = build(id)
    s = deeper(NOSES[id])

    def shade(P):
        from kit import normals

        N = normals(field, P)
        a = ao(field, P, N)
        # (Round its foot as on his face round it - see face_shade - no
        # edge between them.)
        up = smooth(P[:, 2] / 5.0)
        on = SHADE["ao"] * smooth((a - SHADE["ao_from"]) / (1 - SHADE["ao_from"])) ** 0.8
        sh = lerp(FACE["ao"] * a, on, up)
        lit = np.sum(N * KEY, axis=1) > 0
        k = lerp(FACE["shadow"], SHADE["shadow"] * lit, up)
        sh = 1 - (1 - sh) * (1 - k * in_shadow(field, P, N))
        Q = P - AT
        for (c, r), side in zip(holes, (-1, 1)):
            q = tilt(Q, c, side)
            k = np.sum((q / (np.asarray(r, float) * 1.05)) ** 2, axis=-1)
            sh = np.maximum(sh, SHADE["nostril"] * np.clip(1 - k, 0, 1) ** 0.4)
        return sh

    tipY, proj = fr["tipY"], fr["proj"]
    x1 = max(s["wing"][0] + s["wing"][2], s["bridge"][1] + SPREAD + 12, fr["lobe"][0]) + FILLET + 8
    y0 = s["root"] - 30
    y1 = max(s["sub"], s["wing"][1] + s["wing"][3], tipY + fr["lobe"][1]) + FILLET + 9
    box = ((AT[0] - x1, AT[0] + x1), (AT[1] + y0, AT[1] + y1), (-3.0, proj + 4))
    return field, shade, box


def face_shade(id, field, box):
    """What it does to his face round it (see kit.pack relief): no height
    of its own there (its mesh is it), only the shade it leaves - shut in
    round its foot, and its shadow down under it from the lights over him.
    Every FACE.res units over its box and down to his lip."""
    from scipy.ndimage import gaussian_filter

    (x0, x1), (y0, y1), _ = box
    res = FACE["res"]
    xs = np.arange(x0, x1 + res, res)
    ys = np.arange(y0, y1 + 26 + res, res)
    X, Y = np.meshgrid(xs, ys, indexing="ij")
    P = np.stack([X.ravel(), Y.ravel(), np.full(X.size, 0.3)], -1)
    out = field(P) > 0.05
    N = np.tile([0.0, 0.0, 1.0], (len(P), 1))
    D = np.zeros(len(P))
    Pe, Ne = P[out], N[out]
    a = ao(field, Pe, Ne)
    sh = in_shadow(field, Pe, Ne)
    D[out] = 1 - (1 - FACE["ao"] * a) * (1 - FACE["shadow"] * sh)
    D = gaussian_filter(D.reshape(X.shape), FACE["soft"] / res)
    # (Down to nothing at its edges.)
    e = np.minimum.reduce([X - xs[0], xs[-1] - X, Y - ys[0], ys[-1] - Y]) / 8
    D *= smooth(e)
    return float(xs[0]), float(ys[0]), res, np.zeros_like(D), np.clip(D, 0, 1)
