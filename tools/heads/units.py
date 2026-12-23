# A TOOL, not part of the game: HOW A FACE'S MUSCLES MOVE IT, for every 3D
# head (see src/ui/views/LiveGame/court3d/faceUnits.ts). Each unit is one
# thing a face can do - his inner brows up, one cheek raised, a corner of his
# mouth back - as how far it moves the skin at each point of the front of
# him, off MakeHuman's face units (Mika Suominen, CC0: the 52 of ARKit, the
# same ones faces on film are read in) on MakeHuman's man (CC0). The game
# lays them on each player's own face, his brows, eyes and mouth on the
# man's.
#
#   python3 tools/heads/units.py        (needs pip install numpy scipy)
#
# writes public/img/heads/face.bin (gzipped): "FCU1", the length of a JSON header
# (u32), the header (padded to 4), then what it lists. mm on the man: x out
# from his middle, y up, z out of his face.
#
# THE MAP: half a face, COLS across from his middle, rows down him at `rows`
# (closer together at his lips and his lids) - his upper lip and all over it
# first, then his lower lip and all under it, each going on past the line
# between his lips as if the other were not there, so the two come apart
# cleanly. A unit of one side only is kept for that side, and laid the other
# way round for the other's.
#
# THE CREASES: how deep the skin folds where it is pushed together - drawn
# here line by line (LINES), as they are on real faces: `a` across his
# forehead, from his nose round his mouth, at the corners of his eyes, under
# them, on his chin; `b` between his brows, over his nose, on his lips. What
# they show for each unit, and where, is FOLDS.
import gzip
import io
import json
import os
import struct
import urllib.request
import zipfile

import numpy as np
from scipy.ndimage import gaussian_filter, distance_transform_edt

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "..", "public", "img", "heads", "face.bin")
CACHE = os.environ.get("HEADS_CACHE", "/tmp/face-units")
UNITS_URL = "https://files.makehumancommunity.org/functional/faceunits01.zip"
MAN_URL = "https://files.makehumancommunity.org/plugins/mpfb2-latest.zip"

# WHERE THE MAN HAS EACH THING (mm, as read off him).
MARKS = {
    "brow": 754.0,
    "eye": 729.0,
    "eyeX": 32.0,
    "nose": 680.0,
    "mouth": 660.8,
    "mouthX": 25.5,
    "chin": 617.0,
}
COLS = 48
ACROSS = 1.5


def rows_of(*spans):
    out = []
    for top, bottom, step in spans:
        n = round((top - bottom) / step)
        out += [top - (top - bottom) * i / n for i in range(n)]
    return out


UPPER = rows_of((818, 768, 3.6), (768, 716, 1.8), (716, 682, 2.4), (682, 655, 1.35))
LOWER = rows_of((666, 640, 1.3), (640, 603, 2.4))

# EACH UNIT (its name in the game): the man's own, and - of one side - his
# left's. How it is laid on: `k` so much of it.
UNITS = [
    ("browIn", "browInnerUp", False),
    ("browOut", "browOuterUpLeft", True),
    ("browDown", "browDownLeft", True),
    ("squint", "eyeSquintLeft", True),
    ("cheek", "cheekSquintLeft", True),
    ("sneer", "noseSneerLeft", True),
    ("smile", "mouthSmileLeft", True),
    ("frown", "mouthFrownLeft", True),
    ("dimple", "mouthDimpleLeft", True),
    ("stretch", "mouthStretchLeft", True),
    ("upper", "mouthUpperUpLeft", True),
    ("lower", "mouthLowerDownLeft", True),
    ("press", "mouthPressLeft", True),
    ("puff", "cheekPuff", False),
    ("funnel", "mouthFunnel", False),
    ("pucker", "mouthPucker", False),
    ("rollUp", "mouthRollUpper", False),
    ("rollLow", "mouthRollLower", False),
    ("shrugUp", "mouthShrugUpper", False),
    ("shrugLow", "mouthShrugLower", False),
    ("thrust", "jawForward", False),
    ("aside", "mouthLeft", None),
]

# (How soft each is made - see filled: his cheeks and his jaw move as broad
# as they are.)
SOFT = {
    "browIn": 2.0,
    "browOut": 2.5,
    "browDown": 2.0,
    "squint": 2.4,
    "cheek": 3.0,
    "sneer": 1.8,
    "smile": 1.9,
    "frown": 1.7,
    "dimple": 1.7,
    "stretch": 1.9,
    "press": 1.6,
    "funnel": 1.8,
    "pucker": 2.4,
    "puff": 3.0,
    "thrust": 3.5,
    "aside": 2.5,
}


def fetch(url, name):
    os.makedirs(CACHE, exist_ok=True)
    at = os.path.join(CACHE, name)
    if not os.path.exists(at):
        with urllib.request.urlopen(url) as r, open(at + ".part", "wb") as f:
            f.write(r.read())
        os.rename(at + ".part", at)
    return zipfile.ZipFile(at)


def the_man():
    z = fetch(MAN_URL, "man.zip")
    name = next(n for n in z.namelist() if n.endswith("data/3dobjs/base.obj"))
    v, faces, group = [], [], ""
    for line in io.TextIOWrapper(z.open(name)):
        if line.startswith("v "):
            v.append([float(a) for a in line.split()[1:4]])
        elif line.startswith("g "):
            group = line.split()[1]
        elif line.startswith("f ") and group == "body":
            f = [int(a.split("/")[0]) - 1 for a in line.split()[1:]]
            faces += [f[:3], [f[0], *f[2:]]]
    v = np.array(v) * 100
    faces = np.array(faces)
    c = v[faces].mean(1)
    return v, faces[(c[:, 1] > 560) & (c[:, 2] > -20)]


def unit(name, n):
    z = fetch(UNITS_URL, "units.zip")
    at = next(a for a in z.namelist() if a.endswith(f"/{name}.target"))
    d = np.zeros((n, 3))
    for line in io.TextIOWrapper(z.open(at)):
        a = line.split()
        if len(a) == 4 and not line.startswith("#"):
            d[int(a[0])] = [float(b) * 100 for b in a[1:]]
    return d


# THE MAN SEEN FROM IN FRONT, a mm a pixel over half of him (and a little
# past his middle): which of his faces is there, and where on it.
X0, X1, Y0, Y1, PX = -84, 84, 590, 830, 2


def seen(v, faces):
    w, h = (X1 - X0) * PX, (Y1 - Y0) * PX
    p = np.stack([(v[:, 0] - X0) * PX - 0.5, (Y1 - v[:, 1]) * PX - 0.5], 1)
    depth = np.full((h, w), -1e9)
    face = np.full((h, w), -1)
    on = np.zeros((h, w, 3))
    for i, t in enumerate(faces):
        a, b, c = p[t]
        area = (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])
        if area >= 0:
            continue
        lo = np.maximum(np.ceil(np.min([a, b, c], 0)).astype(int), 0)
        hi = np.minimum(np.floor(np.max([a, b, c], 0)).astype(int), [w - 1, h - 1])
        if (hi < lo).any():
            continue
        x, y = np.meshgrid(np.arange(lo[0], hi[0] + 1), np.arange(lo[1], hi[1] + 1))
        w1 = ((x - a[0]) * (c[1] - a[1]) - (y - a[1]) * (c[0] - a[0])) / area
        w2 = ((b[0] - a[0]) * (y - a[1]) - (b[1] - a[1]) * (x - a[0])) / area
        k = np.stack([1 - w1 - w2, w1, w2], -1)
        z = k @ v[t, 2]
        s = (slice(lo[1], hi[1] + 1), slice(lo[0], hi[0] + 1))
        m = (k >= -1e-6).all(-1) & (z > depth[s])
        depth[s] = np.where(m, z, depth[s])
        face[s] = np.where(m, i, face[s])
        on[s] = np.where(m[..., None], k, on[s])
    return face, on, depth


# (Filled in where it is not had, from what is nearest, then as soft as his
# skin is: so far round, mm.)
def filled(d, had, soft):
    at = distance_transform_edt(~had, return_distances=False, return_indices=True)
    d = d[at[0], at[1]]
    return np.stack([gaussian_filter(d[..., i], soft * PX, mode="nearest") for i in range(3)], -1)


def step(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1)
    return t * t * (3 - 2 * t)


def maps(v, faces):
    face, on, depth = seen(v, faces)
    h, w = face.shape
    X, Y = np.meshgrid(X0 + (np.arange(w) + 0.5) / PX, Y1 - (np.arange(h) + 0.5) / PX)
    had = face >= 0
    # (His eye's opening is not his skin: his lids are their own - see
    # faceRig.ts.)
    had &= ((X - 32) / 13) ** 2 + ((Y - 728.8) / 5) ** 2 > 1
    # (Nor the back of his throat, between his lips.)
    had &= (depth > 100) | (np.abs(X) > 40)
    # (Nor are his nostrils.)
    had &= ((np.abs(X) - 9) / 7) ** 2 + ((Y - 682.5) / 4) ** 2 > 1
    ax = np.abs(X)
    # (The line between his lips: where, his jaw open, one goes and the other
    # stays.)
    open_ = (unit("jawOpen", len(v))[faces[face]] * on[..., None]).sum(2)[..., 1]
    near = (Y > 655) & (Y < 667)
    fall = np.where(near[1:] & near[:-1], open_[:-1] - open_[1:], -1e9)
    lip = Y[:, 0][np.argmax(fall, 0)] - 0.5 / PX
    lip = np.where(ax[0] < 24, lip, MARKS["mouth"] + 0.7)[None, :]
    over = had & ((Y > lip + 0.4) | (ax > MARKS["mouthX"]))
    under = had & ((Y < lip - 0.4) | (ax > MARKS["mouthX"]))
    # (To nothing out to his edge, and up to his hair.)
    fade = step(72, 60, ax) * step(818, 800, Y)
    out = []
    for name, theirs, side in UNITS:
        d = unit(theirs, len(v))
        if side is None:
            # (All of him one way: as much each side of him, sideways the
            # same way - so the same for either half.)
            d2 = unit(theirs.replace("Left", "Right"), len(v))
            d = np.stack([d[:, 0] - d2[:, 0], d[:, 1] * 0, d[:, 2] * 0], 1) / 2
        t = faces[face]
        there = (d[t] * on[..., None]).sum(2)
        if name == "upper":
            # (His lip thins as it goes up off his teeth, its edge more than
            # its top - 8.6 mm for 7.3 on film, NBA players smiling.)
            there[..., 1] *= 1 + 0.3 * np.exp(-(((Y - 661) / 4) ** 2))
        soft = SOFT.get(name, 1.3)
        halves = []
        # (Past the corners of his mouth, the two are one.)
        whole = filled(there, had, soft)
        past = step(19, 25.5, ax)[..., None]
        for part, ys in ((over, UPPER), (under, LOWER)):
            f = filled(there, part, soft)
            f = (f + (whole - f) * past) * fade[..., None]
            if side:
                # (One side's moves the other's near his middle: laid here
                # with what the other's moves of this one, for both at once -
                # one alone fades across his middle, see faceRig.ts.)
                f = f + f[:, ::-1] * np.array([-1, 1, 1])
            grid = np.zeros((len(ys), COLS, 3))
            for r, y in enumerate(ys):
                j = min(max(int(round((Y1 - y) * PX - 0.5)), 0), h - 1)
                for c in range(COLS):
                    i = int(round((c * ACROSS - X0) * PX - 0.5))
                    grid[r, c] = f[j, min(i, w - 1)]
            halves.append(grid)
        g = np.concatenate(halves)
        if side is False:
            g[:, 0, 0] = 0
        out.append(g)
    return out


# WHERE EACH UNIT FOLDS HIS SKIN (which creases, `a` or `b`; blobs: middle
# across and up, how far round each way, how much).
FOLDS = {
    "browIn": ("a", [(6, 790, 26, 26, 1.0)]),
    "browOut": ("a", [(36, 788, 24, 26, 1.0)]),
    "browDown": ("b", [(3, 752, 16, 18, 1.0)]),
    "squint": ("a", [(54, 728, 13, 14, 0.7), (30, 716, 18, 8, 0.7)]),
    "cheek": ("a", [(54, 726, 14, 15, 1.0), (32, 713, 20, 9, 0.8), (24, 680, 14, 16, 0.4)]),
    "sneer": ("b", [(6, 712, 16, 16, 1.0)]),
    "smile": ("a", [(32, 671, 18, 24, 1.0), (54, 724, 13, 13, 0.35)]),
    "frown": ("a", [(29, 647, 10, 14, 1.0)]),
    "dimple": ("a", [(30, 664, 12, 14, 1.0)]),
    "stretch": ("a", [(31, 660, 14, 20, 0.7)]),
    "upper": ("a", [(20, 682, 14, 16, 0.8)]),
    "lower": ("a", [(6, 640, 22, 7, 0.4)]),
    "press": ("a", [(28, 658, 9, 10, 0.6)]),
    "pucker": ("b", [(4, 661, 22, 13, 1.0)]),
    "shrugLow": ("a", [(5, 638, 26, 24, 1.0)]),
    "shrugUp": ("a", [(24, 672, 10, 12, 0.3)]),
}


def fold(name):
    kind, blobs = FOLDS.get(name, ("a", []))
    X, Y = np.meshgrid(np.arange(COLS) * ACROSS, np.array(UPPER + LOWER))
    f = np.zeros_like(X, float)
    for x, y, rx, ry, k in blobs:
        f = np.maximum(f, k * np.exp(-(((X - x) / rx) ** 2) - ((Y - y) / ry) ** 2))
    return kind, f


# THE CREASES' LINES (mm): each through its points, so deep (0 - 1, along
# it), so wide; `lip`, the skin beside it standing up on one side of it (its
# left as it goes, + ; or its right).
FINE = {"w": 144, "h": 432, "px": 2.2, "top": 816.0}
LINES = {
    "a": [
        # Across his forehead: four, none quite straight, broken a little.
        dict(at=[(0, 771), (14, 772.5), (30, 776), (46, 775), (58, 769)], deep=[0.6, 0.8, 0.8, 0.6, 0], wide=1.5),
        dict(at=[(0, 780), (12, 780.5), (28, 784.5), (45, 784), (59, 778)], deep=[1, 1, 1, 0.7, 0], wide=1.6),
        dict(at=[(0, 789.5), (15, 790.5), (32, 794), (48, 792)], deep=[0.9, 1, 0.8, 0], wide=1.6),
        dict(at=[(0, 799), (12, 799.5), (30, 802.5), (42, 802)], deep=[0.6, 0.7, 0.5, 0], wide=1.5),
        # From his nose's wing out round the corner of his mouth.
        dict(at=[(17.5, 692), (23, 685), (29.5, 676), (35, 666), (38, 656), (37.5, 646)], deep=[0.35, 0.8, 0.85, 0.7, 0.4, 0], wide=3.1, lip=-1.0),
        # Beside it, a second when he grins hard.
        dict(at=[(43, 676), (47, 667), (48.5, 657), (47, 648)], deep=[0, 0.3, 0.28, 0], wide=2.8, lip=-0.5),
        # The corners of his mouth, down.
        dict(at=[(26, 659), (28.5, 653), (29.5, 645), (29, 638)], deep=[0.3, 0.7, 0.5, 0], wide=2.3, lip=-0.5),
        # Crow's feet.
        dict(at=[(47.5, 731), (54, 735), (61, 738.5)], deep=[0.5, 0.8, 0], wide=1.1),
        dict(at=[(48.5, 728), (56, 729), (64, 730)], deep=[0.7, 1, 0], wide=1.1),
        dict(at=[(47.5, 725), (54, 722), (61, 718)], deep=[0.6, 0.9, 0], wide=1.1),
        dict(at=[(45, 722), (51, 717.5), (57, 712.5)], deep=[0, 0.6, 0], wide=1.1),
        # Under his eyes.
        dict(at=[(19, 725), (25, 720), (33, 718), (42, 719.5), (48, 723)], deep=[0.4, 0.9, 0.9, 0.6, 0], wide=1.5, lip=-0.4),
        dict(at=[(20, 719), (27, 713.5), (35, 711), (43, 712)], deep=[0.5, 0.7, 0.5, 0], wide=1.7, lip=-0.4),
        # Under his lower lip, over his chin.
        dict(at=[(0, 646.5), (9, 646), (18, 643.5), (24, 639)], deep=[1, 0.9, 0.5, 0], wide=2.4, lip=-0.5),
    ],
    "b": [
        # Between his brows.
        dict(at=[(5.5, 743), (6.2, 751), (8.0, 759), (9.5, 767)], deep=[0.3, 1, 0.9, 0], wide=1.8, lip=-0.5),
        dict(at=[(12.5, 752), (13.2, 759), (15, 766)], deep=[0, 0.5, 0], wide=1.5),
        # Across the top of his nose, and down beside it.
        dict(at=[(0, 738), (5, 738.4), (10, 740.5)], deep=[0.9, 0.7, 0], wide=1.4),
        dict(at=[(0, 732), (5, 732.4), (10, 734.5)], deep=[0.7, 0.6, 0], wide=1.3),
        dict(at=[(6, 726), (9.5, 719), (13, 712)], deep=[0, 0.9, 0], wide=1.3),
        dict(at=[(9.5, 727), (13, 720), (17, 713)], deep=[0, 0.7, 0], wide=1.3),
        # Down his lips, pursed.
        *[
            dict(at=[(x, 670 - 0.09 * x), (x * 0.97, 661), (x * 1.02, 651 + 0.12 * x)], deep=[0, 0.5 + 0.3 * ((i * 7) % 3) / 2, 0], wide=0.9)
            for i, x in enumerate([1.6, 5, 8.7, 12, 15.4, 18.6])
        ],
    ],
}


def curve(at, n=160):
    p = np.array(at, float)
    s = np.concatenate([[0], np.cumsum(np.hypot(*np.diff(p, axis=0).T))])
    t = np.linspace(0, s[-1], n)
    # (Catmull-Rom through its points, by how far along.)
    m = np.gradient(p, s, axis=0)
    k = np.clip(np.searchsorted(s, t, "right") - 1, 0, len(p) - 2)
    h = (s[k + 1] - s[k])[:, None]
    u = ((t - s[k]) / h[:, 0])[:, None]
    q = (
        (2 * u**3 - 3 * u**2 + 1) * p[k]
        + (u**3 - 2 * u**2 + u) * h * m[k]
        + (3 * u**2 - 2 * u**3) * p[k + 1]
        + (u**3 - u**2) * h * m[k + 1]
    )
    return q, t / s[-1]


def creases(kind):
    w, h, px = FINE["w"], FINE["h"], FINE["px"]
    X, Y = np.meshgrid((np.arange(w) + 0.5) / px, FINE["top"] - (np.arange(h) + 0.5) / px)
    out = np.zeros((h, w))
    for line in LINES[kind]:
        q, t = curve(line["at"])
        n = len(line["deep"])
        d = np.interp(t, np.linspace(0, 1, n), line["deep"])
        tang = np.gradient(q, axis=0)
        tang /= np.linalg.norm(tang, axis=1, keepdims=True)
        best = np.full((h, w), 1e9)
        deep = np.zeros((h, w))
        side = np.zeros((h, w))
        for i in range(len(q)):
            dx, dy = X - q[i, 0], Y - q[i, 1]
            r = np.hypot(dx, dy)
            m = r < best
            best = np.where(m, r, best)
            deep = np.where(m, d[i], deep)
            side = np.where(m, dx * tang[i, 1] - dy * tang[i, 0], side)
        wide = line["wide"]
        # (A fold: sharp down in it, its skin swelling up either side.)
        r = best / wide
        cut = -np.exp(-np.abs(r) ** 1.35) + 0.32 * np.exp(-(((r - 1.9) / 1.1) ** 2))
        lip = line.get("lip", 0)
        if lip:
            cut += 0.45 * abs(lip) * np.exp(-(((r - 2.6) / 1.9) ** 2)) * step(-0.6, 0.6, side * np.sign(lip) / wide)
        out += cut * deep
    return np.clip(out, -1, 0.6)


def main():
    v, faces = the_man()
    laid = maps(v, faces)
    ys = UPPER + LOWER
    blob, units, at = [], [], 0
    for (name, _, side), g in zip(UNITS, laid, strict=True):
        kind, f = fold(name)
        q = 127 / max(np.abs(g).max(), 0.01)
        part = np.concatenate([np.round(g * q), np.round(f * 127)[..., None]], -1)
        rows = np.nonzero(np.abs(part).max((1, 2)) > 0)[0]
        r0, r1 = int(rows[0]), int(rows[-1]) + 1
        b = part[r0:r1].astype(np.int8).transpose(2, 0, 1).tobytes()
        units.append({"name": name, "side": side is True, "fold": kind, "q": round(float(q), 4), "rows": [r0, r1], "at": at})
        blob.append(b)
        at += len(b)
    fine = {**FINE, "at": at}
    for kind in "ab":
        b = np.round(creases(kind) * 127).astype(np.int8).tobytes()
        blob.append(b)
        at += len(b)
    head = json.dumps(
        {
            "cols": COLS,
            "across": ACROSS,
            "upper": len(UPPER),
            "rows": [round(y, 2) for y in ys],
            "marks": MARKS,
            "units": units,
            "fine": fine,
        },
        separators=(",", ":"),
    ).encode()
    head += b" " * (-len(head) % 4)
    with open(OUT, "wb") as f:
        f.write(gzip.compress(b"FCU1" + struct.pack("<I", len(head)) + head + b"".join(blob), 9, mtime=0))
    print(f"{os.path.getsize(OUT) / 1024:.0f} KB, {len(units)} units, {len(ys)} rows")


if __name__ == "__main__":
    main()
