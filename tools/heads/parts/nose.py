# THE NOSES (faces.js's 17 - see cut.py, README.md): the sculpted man's own
# nose - its bridge between its dorsal lines, its walls into his cheeks, the
# two domes of its tip, its wings and the crease over each, its columella,
# its nostrils - bent to each drawing: as wide as its wings are drawn, out
# as far, its tip as big and as high, its foot where it is drawn. Bridges
# straight (Alex, 12-06: never humped or hooked). In faces.js's units, from
# where faces.js centers a nose, (200, 370).
import cut
import numpy as np

man = cut.man
PART = "nose"
# (Skin, the drawing's lines on it where it faces ahead; standing out of
# his face; his face's own nose left off under it - see faceParts.ts.)
HEAD = {"paint": "skin", "rest": "face", "replaces": ["nose", "root"]}
LODS = [1400, 450, 130, 56]
AT = np.array([200.0, 370.0])

# EACH, as drawn: `wide` how far out its wings are, `out` how far out its tip
# is, `foot` where it meets his lip (down from AT), `lobe` half its tip's
# width, `bridge` half its bridge's, `up` how much its tip turns up.
IDS = {
    # A long, narrow nose, its tip a big round bulb (a tall U).
    "honker": dict(wide=20, out=40, foot=30, lobe=15, bridge=11.5),
    # Wide and flat: its wings far apart, low, a short nose.
    "nose1": dict(wide=34, out=25, foot=7, lobe=11, bridge=8.5),
    # Drawn from the side: a long straight nose, its tip round.
    "nose2": dict(wide=25, out=32, foot=27, lobe=9, bridge=7.5),
    # A pointed tip (a V).
    "nose3": dict(wide=26, out=31, foot=13, lobe=6.5, bridge=6.7, up=0.1),
    # Drawn from the side: small, turned up.
    "nose4": dict(wide=22, out=23, foot=22, lobe=8.5, bridge=7, up=0.35),
    # Wide nostrils, its wings flared.
    "nose5": dict(wide=37, out=27, foot=11, lobe=11, bridge=8.5),
    # A big nose all drawn: its bridge's sides, its wide wings round a bulb.
    "nose6": dict(wide=31, out=36, foot=37, lobe=13, bridge=11.7),
    # A straight bridge down to it (the line drawn) over small wings.
    "nose7": dict(wide=23.5, out=31, foot=21, lobe=8, bridge=6.5),
    # Small: a short bridge (drawn) over a round little tip.
    "nose8": dict(wide=18.5, out=25, foot=16, lobe=8, bridge=6, up=0.15),
    # Drawn from the side: a little hook to it.
    "nose9": dict(wide=22, out=28, foot=22, lobe=8.5, bridge=7, up=-0.15),
    # A little button.
    "nose10": dict(wide=19.5, out=22, foot=6, lobe=8, bridge=6.2, up=0.2),
    # Round nostrils, wings round them.
    "nose11": dict(wide=31.5, out=28, foot=15, lobe=10, bridge=8),
    # A big long nose: its bridge drawn down it, a broad bulb, wide wings.
    "nose12": dict(wide=35, out=38, foot=25, lobe=13, bridge=9.2),
    # Drawn from the side: a big round nose.
    "nose13": dict(wide=29.5, out=42, foot=30, lobe=12, bridge=9.2, up=-0.1),
    # Tiny, turned up (an arch seen from below).
    "nose14": dict(wide=15.5, out=21, foot=10, lobe=8.5, bridge=5.7, up=0.35),
    # Drawn from the side: long and pointed, out far, its tip turned up - a
    # real long nose, not the drawing's spike.
    "pinocchio": dict(wide=21, out=54, foot=14, lobe=7, bridge=6.2, up=0.25),
    # Small (a crescent under it).
    "small": dict(wide=24.5, out=24, foot=10, lobe=8.5, bridge=6.5, up=0.15),
}
# WHAT THEY COME TO ON A MAN (mm, the least to the most drawn): half as wide
# at its wings (real men's 16 - 24.5), its tip out from his cheek (a man's 17
# or more past the foot of it - flatter, turned up, is an ape's).
WIDE = ((15.5, 16.2), (37, 24.5))
OUT = ((21, 18.8), (42, 24.5), (54, 28.5))
# THE SCULPT'S OWN (mm): its wings, its tip out, its root and foot down him.
OWN = {"wide": 19.6, "out": 20.8, "root": 99.0, "foot": 157.0, "tip": 143.0}

smooth = man.smooth
kept = {}


def his():
    """His nose: its points (x, y, how far out of his face), triangles,
    how dark each is."""
    if not kept:
        v, t = cut.whole()
        g = cut.grid()
        on, up = man.nose_faces(v, t, g)
        u, f = cut.pieces(v, t[on])
        s = cut.SHADE * cut.shade_of(v, t, u)
        # (Over what is on his face under it already - see man.py.)
        face = cut.SHADE * man.on_grid(g, g["shade"])(v[u, 0], v[u, 1])
        half = man.NOSE
        whole = np.r_[half, (half * [-1, 1])[::-1]]
        x, y = cut.trimmed(v[u, 0], v[u, 1], f, whole)
        kept["nose"] = np.c_[x, y, up[u]], f, np.clip(1 - (1 - s) / (1 - face), 0, 1)
    return kept["nose"]


def through(v, pts):
    return np.interp(v, *zip(*pts))


def build(id, tr):
    d = {"up": 0.0, **IDS[id]}
    p, f, shade = his()
    x, y, h = p[:, 0].copy(), p[:, 1].copy(), p[:, 2].copy()
    low = smooth((y - 122) / 20)
    wide = through(d["wide"], WIDE) / OWN["wide"]
    bridge = 0.9 + 0.4 * (d["bridge"] - 5.7) / 6
    # (Its tip: how much bigger round than his, for how wide its wings are.)
    lobe = np.clip((0.8 + (d["lobe"] - 6.5) * 0.07) / wide**0.5, 0.75, 1.35)
    tip = np.exp(-((x / 9) ** 2) - ((y - 145) / 10) ** 2) * smooth((h - 9) / 7)
    x *= (bridge * (1 - low) + wide * low) * (1 + (lobe - 1) * tip)
    out = through(d["out"], OUT) / OWN["out"]
    fall = smooth((y - OWN["root"]) / (OWN["tip"] - OWN["root"]))
    h = np.where(h > 0, h * (1 + (out - 1) * fall), h)
    # (Up in his nostrils no further back than his face under them.)
    ax = np.abs(p[:, 0])
    into = smooth((p[:, 1] - 140) / 4) * smooth((156 - p[:, 1]) / 2.5) * smooth((15 - ax) / 3) * smooth((ax - 1.5) / 2)
    deep = into * smooth((5 - h) / 4)
    h = np.where(h < 2.2, h + (2.2 + (h - 2.2) * 0.08 - h) * into, h)
    # (Dark in them: what little light gets in goes on in.)
    hole = 1 - ((ax - 7.2) / 5) ** 2 - ((p[:, 1] - 151.5) / 4.5) ** 2
    hole = smooth(hole / 0.45) * smooth((shade - 0.2) / 0.12)
    shade = np.maximum(shade, 0.74 * np.maximum(deep, hole))
    # (Turned up, or down: as far as it is out.)
    # (No man's further round than to 115 degrees off his lip.)
    y = y - d["up"] * 6.5 * smooth(h / 24) * low
    U = cut.UNIT
    Y = AT[1] + d["foot"] + (y - OWN["foot"]) * U
    v = np.c_[AT[0] + x * U, Y, h * U]
    off = np.array([*tr["offset"], 0.0])
    # (Where its middle, its root and its foot are, for the game to lay it on
    # his own face's: see headGeo.ts noseOn.)
    root = AT[1] + d["foot"] - (OWN["foot"] - OWN["root"]) * U
    pins = [AT[0] - off[0], root - off[1], AT[1] + d["foot"] - off[1]]
    return [(a - off, n, s, i) for a, n, s, i in cut.lods(v, f, shade, LODS)], {"pins": [round(float(k), 2) for k in pins]}
