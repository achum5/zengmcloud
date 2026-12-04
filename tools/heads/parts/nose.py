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
        root=-44, tip=(-3, 20), sub=7, rise=0.85, bridge=(5, 6.5),
        lobe=(7.5, 6.5, 7), wing=(10, 1, 5.5, 5.5, 6, 8.5), nostril=(5, 4, 3, 1.8, 4.5),
        up=0.45,
    ),
    # Drawn from the side: long and pointed, out far, its tip turned up.
    "pinocchio": spec(
        root=-36, tip=(-14, 66), sub=16,
        profile=[(-36, 3), (-30, 14), (-25, 26), (-20, 40), (-17, 55), (-14, 66)],
        bridge=(6, 5), lobe=(5.5, 5.5, 6), wing=(13, 10, 7, 8, 7, 10),
        nostril=(5, 12, 3.5, 2, 5), up=0.2, col=3.5, long=True,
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


def dorsum(s):
    """Its back, a height over the face (x across, y down): the bridge's
    line down it (`profile`, or straight with `hump` and `rise`), round
    across, its sides sloping out to the cheeks; under its tip back down
    to the lip. Smooth all over - no pieces strung down it."""
    root, rootZ = s["root"], s["rootZ"]
    tipY, proj = s["tip"]
    lobe = s["lobe"]
    sub = s["sub"]
    wx, wy, wrx = s["wing"][0], s["wing"][1], s["wing"][2]
    top_end = tipY - lobe[1] * 0.35
    # (A little lower just over its tip: the tip stands out of it.)
    endZ = proj - 1.5
    if "profile" in s:
        pts = sorted(s["profile"])
        ys = np.array([p[0] for p in pts], float)
        zs = np.array([p[1] for p in pts], float)
        zs = zs * (endZ / max(zs[-1], 1e-6)) ** smooth((ys - ys[0]) / max(ys[-1] - ys[0], 1e-6))

        def prof(y):
            return np.interp(y, ys, zs)

        top_end = ys[-1]
    else:

        def prof(y):
            t = np.clip((y - root) / (top_end - root), 0, 1)
            return rootZ + (endZ - rootZ) * (t ** s["rise"] + s["hump"] * np.sin(np.pi * t))

    base = max(wy + 2.0, tipY + 2.0)

    def zd(y):
        z = prof(y)
        # (Out of his brow above its root...)
        z = np.where(y < root, prof(root) * smooth((y - (root - 20)) / 20), z)
        # (...back to his lip under its tip, a little turned up.)
        u = np.clip((y - top_end) / max(sub + 1 - top_end, 1e-6), 0, 1)
        z = np.where(y > top_end, endZ * (1 - u ** (1.6 - s["up"])) ** 0.8, z)
        return z

    def half(y, z):
        t = np.clip((y - root) / max(base - root, 1e-6), 0, 1)
        w = s["bridge"][0] + (s["bridge"][1] - s["bridge"][0]) * t
        # (Its sides out to the cheeks; widest at its wings; broad and low
        # at its root, into the corners of his eyes.)
        reach = np.minimum(w + 0.85 * z + 7 * (1 - smooth(t * 2.5)), wx + wrx * 0.6)
        return np.maximum(reach, w + 1.0)

    def H(x, y):
        z = zd(y)
        W = half(y, z)
        u = np.clip(np.abs(x) / W, 0, 1)
        return z * (1 - u * u) ** 1.5

    return H


def heightfield(H, P, e=0.25):
    x, y, z = P[..., 0], P[..., 1], P[..., 2]
    h = H(x, y)
    gx = (H(x + e, y) - H(x - e, y)) / (2 * e)
    gy = (H(x, y + e) - H(x, y - e)) / (2 * e)
    return (z - h) / np.sqrt(1 + gx * gx + gy * gy)


def pieces(s):
    """Round pieces on its back: its tip (two domes, as a real tip has),
    its wings, its columella."""
    tipY, proj = s["tip"]
    lx, ly, lz = s["lobe"]
    out = []
    out.append((("e", (0.0, tipY, proj - lz), (lx, ly, lz)), 3.5))
    for side in (-1, 1):
        out.append(
            (("e", (side * lx * 0.32, tipY + ly * 0.1, proj - lz * 0.55), (lx * 0.55, ly * 0.7, lz * 0.55)), 2.5)
        )
    # (Its wings low and long, grown into its sides, not balls on it.)
    wx, wy, rx, ry, rz, wh = s["wing"]
    for side in (-1, 1):
        out.append((("e", (side * wx * 0.95, wy, wh * 0.7 - rz * 0.75), (rx, ry * 1.1, rz * 0.8)), 5.0))
    sub, col, up = s["sub"], s["col"], s["up"]
    cp = min(proj, 34.0)
    out.append(
        (("e", (0.0, sub - col * 0.8 - up * 4, cp * 0.22), (col * 0.8, col * 0.9, cp * 0.42)), 3.5)
    )
    return out


def nostrils(s):
    nx, ny, rx, ry, rz = s["nostril"]
    tipY, proj = s["tip"]
    z = proj * 0.3 + s["up"] * 3
    return [((side * nx, ny, z), (rx, ry * 1.3, rz)) for side in (-1, 1)]


# (Room round it.)
FILLET = 2.5


# (Out of the face as far as a real nose: a drawing gives none.)
DEPTH = 1.15


def deeper(s):
    s = dict(s)
    s["tip"] = (s["tip"][0], s["tip"][1] * DEPTH)
    if "profile" in s:
        s["profile"] = [(y, z * DEPTH) for y, z in s["profile"]]
    return s


def sculpt(id, tr):
    """Its field and shade (placed coordinates) and the box round it."""
    s = deeper(NOSES[id])
    H = dorsum(s)
    ps = pieces(s)
    holes = nostrils(s)

    def field(P):
        P = P - AT
        d = heightfield(H, P)
        for (_, c, r), k in ps:
            d = smin(d, ellipsoid(P, c, r), k)
        for c, r in holes:
            d = d + pressed(P, c, r, 2.4)
        # (Its back already the face round it: no more face to join - a
        # second one, smoothly joined, would stand the whole face up.)
        return d

    def shade(P):
        P = P - AT
        sh = np.zeros(len(P))
        for c, r in holes:
            q = np.sum(((P - np.asarray(c, float)) / (np.asarray(r, float) * 1.1)) ** 2, axis=-1)
            sh = np.maximum(sh, 0.85 * np.clip(1 - q, 0, 1) ** 0.5)
        return sh

    tipY, proj = s["tip"]
    x1 = max(s["wing"][0] + s["wing"][2], s["bridge"][1] + 2, s["lobe"][0]) + FILLET + 8
    y0 = s["root"] - 18
    y1 = max(s["sub"], s["wing"][1] + s["wing"][3], tipY + s["lobe"][1]) + FILLET + 8
    box = ((AT[0] - x1, AT[0] + x1), (AT[1] + y0, AT[1] + y1), (-3.0, proj + 4))
    return field, shade, box
