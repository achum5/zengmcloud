# A TOOL, not part of the game: the crowd's pictures (public/img/arena/
# fans-0.webp .. fans-2.webp, bowlFanModels.ts) - the same people as those in
# the seats on the floor (courtsidePeople.py: a sculpted body in clothes made
# for it, a sculpted head, its own hair), for the thousands up in the stands.
# Each is drawn here once in each way he is, from each side he is seen from,
# so what he is made of costs the game nothing: it draws the same small
# pictures however fine the people in them are.
#
# Three numbers a pixel in each of the three pictures: how much of the pixel
# is him, then for each part of him (REGIONS) its share of the pixel times
# the light on it there (over SHADE_MAX). The game puts each fan's own colors
# on them (bowlGl.ts FANBAKE).
#
#   python courtsidePeople.py <poses> <work> body 0 .. 11, head 0 .. 15
#   python fansPeople.py <work> draw 0/4 .. 3/4   (four at a time: ~1 min)
#   python fansPeople.py <work> lay               (then format the two .ts)
#   python fansPeople.py <work> look out.png      (a few, in colors)
#
# Needs numpy and pillow.
import os
import random
import sys
import zlib

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "../..")
PICS = os.environ.get("EXPORT", os.path.join(ROOT, "public/img/arena"))
GAME = os.environ.get("GAME", os.path.join(ROOT, "src/ui/views/LiveGame/court3d"))
MODELS_TS, SMALL_TS = (os.path.join(GAME, f) for f in ("bowlFanModels.ts", "bowlFanSmall.ts"))

SKIN, TOP, TOP2, PANTS, HAIR, SHOES, CAP, EXTRA, BLACK, WHITE = range(10)
REGIONS = ["skin", "top", "top2", "pants", "hair", "shoes", "cap", "extra"]
# The color drawn on each part (courtsidePeople.py `drawn`: a print on his
# shirt, his beard, the badge on his cap) - which part's it is. A suit's tie
# is his cap's: nobody has both.
OTHER = np.array([HAIR, TOP2, CAP, PANTS, HAIR, SHOES, EXTRA, EXTRA, BLACK, WHITE])

BODIES = ["suit", "crew", "zip", "jersey", "teeW", "denimW", "hoodie", "tee", "crewW", "bomber", "polo", "jerseyW"]
HEADS = ["crop", "fade", "bald", "part", "curly", "cap", "wavy", "headset", "older", "long", "ponytail", "bun", "curls", "bob", "capLong", "beanie"]

# WHO THE CROWD IS: his body, his head, what is on his shirt (ART), and what
# the game knows him by: his build, what he has on, his hair, a cap or not.
MODELS = [
    # In a shirt.
    ("tee", "bald", "word", "big", "tee", "bald", False),
    ("tee", "older", "plain", "big", "tee", "short", False),
    ("tee", "crop", "badge", "big", "tee", "short", False),
    ("crew", "fade", "word", "man", "tee", "buzz", False),
    ("crew", "curly", "plain", "man", "tee", "curly", False),
    ("hoodie", "wavy", "own", "man", "tee", "short", False),
    ("hoodie", "fade", "plain", "man", "tee", "buzz", False),
    ("polo", "part", "own", "man", "tee", "short", False),
    ("tee", "cap", "word", "big", "tee", "short", True),
    ("hoodie", "cap", "badge", "man", "tee", "short", True),
    ("crew", "beanie", "badge", "man", "tee", "buzz", True),
    ("teeW", "long", "word", "slight", "tee", "long", False),
    ("teeW", "ponytail", "plain", "slight", "tee", "long", False),
    ("crewW", "bun", "badge", "slight", "tee", "bun", False),
    ("crewW", "bob", "band", "slight", "tee", "long", False),
    ("teeW", "capLong", "badge", "slight", "tee", "long", True),
    # His team's jersey.
    ("jersey", "crop", "own", "man", "jersey", "short", False),
    ("jersey", "curly", "own", "man", "jersey", "curly", False),
    ("jersey", "cap", "own", "man", "jersey", "short", True),
    ("jerseyW", "curls", "own", "slight", "jersey", "long", False),
    # A jacket.
    ("zip", "crop", "own", "big", "zip", "short", False),
    ("zip", "older", "own", "big", "zip", "short", False),
    ("bomber", "part", "own", "man", "zip", "short", False),
    ("bomber", "beanie", "own", "man", "zip", "buzz", True),
    ("denimW", "curls", "own", "slight", "zip", "long", False),
    # A suit.
    ("suit", "part", "own", "man", "suit", "short", False),
    ("suit", "older", "own", "man", "suit", "short", False),
    # Boys and girls.
    ("teeW", "wavy", "badge", "kid", "tee", "short", False),
    ("teeW", "ponytail", "word", "kid", "tee", "long", False),
    ("jerseyW", "cap", "own", "kid", "jersey", "short", True),
]
# (As tall as the crowd has always been drawn here - the building's seats and
# rows are set to it - which is a little under those down at courtside.)
TALL = 0.91
KID = 0.76
KID_HEAD = 1.2

# Each picture of him: what the game calls it (bowlFans.ts FAN_POSES, then
# those with a towel and a phone), and how he is in it (courtsidePeople's
# poses), a model at a time round them.
SAT = ["sat", "satLean", "satFold", "sat", "satClap", "satLean", "satFold"]
CLAP = ["satClap", "satClapOut"]
CELLS = [
    ("sat", SAT, 0),
    # (Never one arm high out to his side: a pump of the fist, stopped in a
    # picture, is a salute.)
    ("up", ["upClap", "fist", "upClapOut", "upClap"], 0),
    ("wave", ["cheerOut", "cheer"], 0),
    ("clap", CLAP, 0),
    ("still", ["up", "up", "upClap", "up", "up", "up", "upClap", "up", "up", "up", "upHead"], 0),
    ("upTowel", ["towel"], 0),
    ("waveTowel", ["towelOut"], 0),
    ("satPhone", ["satPhone"], 0),
    ("sat45", SAT, 45),
    ("sat90", SAT, 84),
    ("clap45", CLAP, 45),
    ("satPhone45", ["satPhone"], 45),
    ("satPhone90", ["satPhone"], 84),
]

# THE SHEETS: a computer's, and a phone's (public/img/arena/fans-small-*,
# bowlFanSmall.ts) - so many px to a foot, sat and up on his feet (he is
# moving then, a few seconds at a time, and takes the most room). As big as
# the game draws him from: it copies him px for px (bowlGl.ts bakeLayout).
# How big they may be is what they cost the card: bowlFans.test.ts holds them
# to it.
SHEETS = {
    "fans": dict(sat=float(os.environ.get("PX", "13.9")), up=float(os.environ.get("PX_UP", "9")), wide=2048, gap=4),
    "fans-small": dict(sat=float(os.environ.get("SMALL", "7.8")), up=float(os.environ.get("SMALL_UP", "5.5")), wide=1024, gap=2),
}
# (Drawn at so many looks to a foot, then brought down to those; and to this
# many, to see how much of each there is anybody in.)
RES = 84
EDGE_PX = 28
# How high his seat's pan is off the step he stands on; how far under it his
# picture starts, up and sat (to under his feet, seen from over them).
PAN = 1.45
UNDER, UNDER_SAT = 0.3, 1.925
FRAME_W, FRAME_H = 8.0, 8.0
ELEV, ELEV_SAT = np.radians(8), np.radians(16)
SHADE_MAX = 2.0
# HOW DEEP THE SHADE ON HIM IS: the building's light is soft (and the game
# softens it more: fanPictures.ts FAN_SOFT), he is a dozen px across, and it
# is his folds, the sockets of his eyes and what is under his chin that make
# him somebody. So his shade is so much deeper than baked, his face's own
# (his eyes, brows, lips) more still; and skin gives back less than a shirt.
DEEP, DEEP_FACE, FACE_INK = 1.3, 1.6, 1.8
SKIN_LIGHT = 0.82
# How light the crowd is over all (the middle of what is on them, of the
# brightest): the stands' light on it is set by that (standsLight.ts).
MIDDLE = float(os.environ.get("MIDDLE", "0.574"))


def sat(cell):
    return cell.startswith(("sat", "clap"))


def smooth(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1)
    return t * t * (3 - 2 * t)


def normals(P, F):
    n = np.cross(P[F[:, 1]] - P[F[:, 0]], P[F[:, 2]] - P[F[:, 0]])
    N = np.zeros_like(P)
    for k in range(3):
        np.add.at(N, F[:, k], n)
    return N / (np.linalg.norm(N, axis=1)[:, None] + 1e-12)


# WHAT IS ON HIS SHIRT, by where on him it is (stood up: feet to his side, so
# high of his height): its partner color's share.
def blocks(s, z, rows, wide, tall, mid):
    """Letters, near enough: so many strokes and gaps across, in so many
    rows."""
    on = np.zeros(len(s), bool)
    for k in range(rows):
        up = z - mid + (k - (rows - 1) / 2) * tall * 1.35
        row = (np.abs(up) < tall / 2) & (np.abs(s) < wide / 2 * (1 - 0.25 * k))
        cell = (s / (tall * 0.8) + 50.5) % 1
        hole = (np.abs(up) < tall * 0.17) & (np.abs(cell - 0.5) < 0.16)
        on |= row & (np.abs(cell - 0.5) < 0.38) & ~hole
    return on


def art_on(art, s, z, front, H):
    if art == "word":
        return blocks(s, z, 1, 0.86, 0.25, 0.665 * H) * front
    if art == "badge":
        r = np.hypot(s, z - 0.66 * H)
        return ((r < 0.27) & ~((r > 0.17) & (r < 0.215))) * front
    if art == "band":
        return np.abs(z - 0.66 * H) < 0.16
    return np.zeros(len(s))


class Person:
    def __init__(self, work, m):
        body, head, self.art, self.build = MODELS[m][:4]
        self.kid = self.build == "kid"
        b = np.load(f"{work}/body{BODIES.index(body)}.npz")
        h = np.load(f"{work}/head{HEADS.index(head)}.npz")
        self.b, self.h = {k: b[k] for k in b.files}, {k: h[k] for k in h.files}
        self.names = [str(x) for x in b["names"]]
        self.H = float(b["H"])
        up = self.b["X"][self.names.index("up")]
        self.up = up
        self.upN = normals(up, self.b["T0"])
        n = len(up)
        self.F = np.concatenate([self.b["T0"], self.h["T0"] + n])
        self.n = n
        self.what = np.concatenate([self.b["what"], self.h["what"]])

    def posed(self, name, cell):
        """His points (feet: ahead, his left, up) and the light on them."""
        k = self.names.index(name)
        O, u, f, s = self.b["head"][k]
        # (No two men's heads quite the same way up or round.)
        X = self.h["X"][0] * self.H * (KID_HEAD if self.kid else 1)
        P = np.concatenate([self.b["X"][k], O + X[:, :1] * f + X[:, 1:2] * s + X[:, 2:] * u])
        if self.kid:
            at = PAN if sat(cell) else 0.0
            P = (P - [0, 0, at]) * KID + [0, 0, at]
        P = (P - [0, 0, PAN if sat(cell) else 0]) * TALL + [0, 0, PAN if sat(cell) else 0]
        L = np.concatenate([self.b["light"][k], self.h["light"][0]])
        return P, L

    def draw(self, name, cell, turn):
        """[rows, cols, 9]: how much of each px is him, each part's share of
        it times the light on it there."""
        res = RES
        P, L = self.posed(name, cell)
        e = ELEV_SAT if sat(cell) else ELEV
        a = np.radians(turn)
        toward = P[:, 1] * np.sin(a) + P[:, 0] * np.cos(a)
        x = P[:, 1] * np.cos(a) - P[:, 0] * np.sin(a)
        mid = PAN - UNDER_SAT + FRAME_H / 2
        y = FRAME_H / 2 + (P[:, 2] - mid) * np.cos(e) - toward * np.sin(e)
        near = toward * np.cos(e) + P[:, 2] * np.sin(e)
        W, Hh = int(FRAME_W * res), int(FRAME_H * res)
        px, py = (x + FRAME_W / 2) * res - 0.5, Hh - y * res - 0.5
        F = self.F
        # (What he hasn't in this one is a point: no size, never drawn.)
        depth = np.full((Hh, W), -1e9)
        tri = np.full((Hh, W), -1)
        bary = np.zeros((Hh, W, 2), np.float32)
        X, Y, Z = px[F], py[F], near[F]
        det = (X[:, 1] - X[:, 0]) * (Y[:, 2] - Y[:, 0]) - (X[:, 2] - X[:, 0]) * (Y[:, 1] - Y[:, 0])
        x0, x1 = np.ceil(X.min(1)).astype(int), np.floor(X.max(1)).astype(int)
        y0, y1 = np.ceil(Y.min(1)).astype(int), np.floor(Y.max(1)).astype(int)
        for t in np.nonzero((np.abs(det) > 1e-6) & (x1 >= x0) & (y1 >= y0))[0]:
            xa, xb, ya, yb = max(x0[t], 0), min(x1[t], W - 1) + 1, max(y0[t], 0), min(y1[t], Hh - 1) + 1
            if xa >= xb or ya >= yb:
                continue
            gx = np.arange(xa, xb) - X[t, 0]
            gy = (np.arange(ya, yb) - Y[t, 0])[:, None]
            v = (gx * (Y[t, 2] - Y[t, 0]) - gy * (X[t, 2] - X[t, 0])) / det[t]
            w = (gy * (X[t, 1] - X[t, 0]) - gx * (Y[t, 1] - Y[t, 0])) / det[t]
            z = Z[t, 0] + v * (Z[t, 1] - Z[t, 0]) + w * (Z[t, 2] - Z[t, 0])
            d = depth[ya:yb, xa:xb]
            on = (v >= 0) & (w >= 0) & (v + w <= 1) & (z > d)
            if on.any():
                d[on] = z[on]
                tri[ya:yb, xa:xb][on] = t
                bary[ya:yb, xa:xb][on] = np.stack([v, w], -1)[on]
        on = tri >= 0
        t = tri[on]
        v, w = bary[on].T
        B = np.stack([1 - v - w, v, w], 1)
        f = F[t]
        out = np.zeros((on.sum(), 9), np.float32)
        out[:, 0] = 1
        light = (L[f] * B).sum(1)
        what = self.what[f[:, 0]]
        mul, share, neu = np.ones(len(t)), np.zeros(len(t)), np.zeros(len(t))
        for part, his in ((self.b, f[:, 0] < self.n), (self.h, f[:, 0] >= self.n)):
            g = f[his] - (0 if part is self.b else self.n)
            uv = np.einsum("pk,pkj->pj", B[his], part["UV"][g])
            img = part["img"]
            n = len(img)
            i = np.clip((uv[:, 0] * n).astype(int), 0, n - 1)
            j = np.clip(((1 - uv[:, 1]) * n).astype(int), 0, n - 1)
            mul[his], share[his], neu[his] = img[j, i].T
        body = f[:, 0] < self.n
        if self.art != "own":
            g = f[body]
            at = np.einsum("pk,pkj->pj", B[body], self.up[g])
            nn = np.einsum("pk,pkj->pj", B[body], self.upN[g])
            top = what[body] == TOP
            front = (nn[:, 0] > 0.25) & (np.abs(at[:, 1]) < 0.115 * self.H)
            share[body] = np.where(top, art_on(self.art, at[:, 1], at[:, 2], front, self.H), share[body])
            neu[body] = np.where(top, 0, neu[body])
        face = ~body & (what[: len(t)] == SKIN)
        mul = np.where(face, np.clip(mul, 0.02, None) ** FACE_INK, mul)
        light = np.clip(light, 1e-3, None) ** np.where(face, DEEP_FACE, DEEP) * np.where(what == SKIN, SKIN_LIGHT, 1)
        # (White on him: his own color, that much lighter. Red: his lips'.)
        light = light * mul * np.where(neu > 0, 1 + 0.9 * neu, 1 + 0.55 * neu)
        share = np.clip(share, 0, 1)
        other = OTHER[what]
        what, other = (np.where(x == WHITE, EXTRA, x) for x in (what, other))
        dark = what == BLACK
        # (Black: his phone is what he holds; a pupil his skin's, unlit.)
        what = np.where(dark, EXTRA if name == "satPhone" else SKIN, what)
        light = np.where(dark & body, light + 0.05, np.where(dark, light * 0.1, light))
        k = np.arange(len(t))
        np.add.at(out, (k, 1 + what), light * (1 - share))
        np.add.at(out, (k, 1 + np.where(other == BLACK, what, other)), light * share)
        big = np.zeros((Hh, W, 9), np.float32)
        big[on] = out
        return big


def brought_down(a, px):
    """A picture of him at so many px to a foot: each all it covers - from
    the frame's left edge, and up from its foot."""
    k = RES / px
    a = np.moveaxis(a[::-1], 1, 0)
    for _ in range(2):
        n = int(len(a) / k + 1e-6)
        edge = np.arange(n + 1) * k
        sums = np.concatenate([np.zeros((1, *a.shape[1:])), np.cumsum(a, 0, dtype=np.float64)])
        i = np.minimum(edge.astype(int), len(a) - 1)
        at = sums[i] + (sums[i + 1] - sums[i]) * (edge - i)[:, None, None]
        a = np.moveaxis((at[1:] - at[:-1]) / k, 1, 0)
    return np.moveaxis(a, 1, 0)[::-1].astype(np.float32)


def px_of(sheet, cell):
    return SHEETS[sheet]["sat" if sat(cell) else "up"]


def pose_of(c, m):
    names = CELLS[c][1]
    return names[(m * 3 + 1) % len(names)] if len(names) > 3 else names[m % len(names)]


def draw_part(work, part, of):
    got = {}
    for m in range(len(MODELS)):
        if m % of != part:
            continue
        him = Person(work, m)
        for c, (cell, _, turn) in enumerate(CELLS):
            big = him.draw(pose_of(c, m), cell, turn)
            got[f"on_{c}_{m}"] = brought_down(big[..., :1], EDGE_PX) > 0.3
            for sheet in SHEETS:
                got[f"{sheet}_{c}_{m}"] = brought_down(big, px_of(sheet, cell))
    np.savez(f"{work}/fans-{part}.npz", **got)


def look(work, out):
    """A few of them as the game colors them (FANBAKE), big."""
    from PIL import Image

    got = load(work)
    rng = random.Random(3)
    rows = []
    for c in (0, 8, 9, 3, 7, 1, 2, 4, 5, 6):
        row = []
        for m in range(len(MODELS)):
            g = got[(c, m)]
            cols = [rng.choice(["#e0b090", "#8d5a3b", "#c98e6b", "#5a3a28", "#f0c8a8"]), rng.choice(["#0e6b3a", "#2b5fb3", "#5a5f66", "#c8102e", "#e8e8e8", "#22252b"]), "#f2f2f2", rng.choice(["#20242c", "#3b4a63", "#7a6a55"]), rng.choice(["#16120f", "#3d2b1c", "#7a5a3a"]), "#ececec", "#1d428a", "#f4f4f4"]
            C = np.array([[int(x[i : i + 2], 16) / 255 for i in (1, 3, 5)] for x in cols]) ** 2.2
            a = np.maximum(g[..., :1], 1e-3)
            l = np.maximum(g[..., 1:].sum(-1, keepdims=True) / a, 1e-4)
            rgb = (g[..., 1:] @ C) / a * l**-0.25 * 0.85
            back = np.array([0.02, 0.022, 0.028])
            row.append(rgb * g[..., :1] + back * (1 - g[..., :1]))
        rows.append(np.concatenate(row, 1))
    wide = max(r.shape[1] for r in rows)
    rows = [np.pad(r, ((0, 0), (0, wide - r.shape[1]), (0, 0)), constant_values=0.02) for r in rows]
    a = np.clip(np.concatenate(rows, 0), 0, 1) ** (1 / 2.2)
    im = Image.fromarray((a * 255).astype(np.uint8))
    im.save(out)


def load(work, sheet="fans"):
    got = {}
    for k in range(16):
        f = f"{work}/fans-{k}.npz"
        if os.path.exists(f):
            z = np.load(f)
            got.update({tuple(int(v) for v in n.split("_")[1:]): z[n] for n in z.files if n.split("_")[0] == sheet})
    return got


# LAID OUT: each way a block of everybody in it, as small as holds them all,
# the blocks on shelves across the picture - as short as it comes to of a few
# thousand ways to cut them.
def boxes(got, sheet, holds=None):
    out = []
    for c, (cell, _, _) in enumerate(CELLS):
        px = px_of(sheet, cell)
        cover = np.max([got[(c, m)][..., 0] for m in range(len(MODELS))], 0) > 0.02
        ys, xs = np.nonzero(cover)
        H, W = cover.shape
        x0, x1 = xs.min() - 1, xs.max() + 2
        y0 = ys.min() - 1
        # (Its foot: the frame's, or - up - as far over it as his picture is
        # to start: his shins are behind the row in front.)
        up = 0 if sat(cell) else int((UNDER_SAT - UNDER) * px)
        if holds:
            # (All of what is drawn of him: FAN_EDGES.)
            e = np.array(holds[cell])
            x0 = min(x0, int((e[:, 1].min() + FRAME_W / 2) * px))
            x1 = max(x1, int(np.ceil((e[:, 2].max() + FRAME_W / 2) * px)))
            y0 = min(y0, H - int(np.ceil((e[:, 0].max() + UNDER_SAT) * px)))
        assert x0 >= 0 and x1 <= W and y0 >= 0, cell
        y1 = H - up
        out.append(dict(cell=cell, x0=x0, y0=y0, wPx=x1 - x0, hPx=y1 - y0, left=x0 / px - FRAME_W / 2, w=(x1 - x0) / px, h=(y1 - y0) / px, under=UNDER_SAT - up / px))
    return out


def shelves(blocks, cols, wide, gap):
    n = len(MODELS)
    dims = [(c, c * (b["wPx"] + gap), -(-n // c) * (b["hPx"] + gap)) for b, c in zip(blocks, cols)]
    if max(d[1] for d in dims) > wide + gap:
        return None
    x = y = shelf = 0
    at = {}
    for k in sorted(range(len(blocks)), key=lambda k: -dims[k][2]):
        c, w, h = dims[k]
        if x + w > wide + gap:
            x, y, shelf = 0, y + shelf, 0
        at[k] = (x, y, c)
        x += w
        shelf = max(shelf, h)
    return y + shelf - gap, at


def laid(blocks, wide, gap):
    rng = random.Random(7)
    best = None
    for _ in range(60000):
        s = shelves(blocks, [rng.choice([3, 4, 5, 6, 8, 10, 15, 30]) for _ in blocks], wide, gap)
        if s and (best is None or s[0] < best[0]):
            best = s
    return best


def light_of(got):
    l = np.concatenate([(g[..., 1:].sum(-1) / np.maximum(g[..., 0], 1e-3))[g[..., 0] > 0.9] for (c, _), g in got.items() if sat(CELLS[c][0])])
    return (MIDDLE / np.mean(l**0.75)) ** (1 / 0.75)


r4 = lambda v: f"{v:.4f}".rstrip("0").rstrip(".")


def sheet_of(work, name, light, holds=None):
    """One of the SHEETS put down, and what the game is told of it."""
    from PIL import Image

    got = load(work, name)
    wide, gap = SHEETS[name]["wide"], SHEETS[name]["gap"]
    blocks = boxes(got, name, holds)
    tall, at = laid(blocks, wide, gap)
    sheet = np.zeros((tall, wide, 9), np.float32)
    for (c, m), g in got.items():
        b = blocks[c]
        x, y, cols = at[c]
        x += (m % cols) * (b["wPx"] + gap)
        y += (m // cols) * (b["hPx"] + gap)
        g = g[b["y0"] : b["y0"] + b["hPx"], b["x0"] : b["x0"] + b["wPx"]]
        sheet[y : y + b["hPx"], x : x + b["wPx"]] = np.concatenate([g[..., :1], g[..., 1:] * light / SHADE_MAX], -1)
    q = np.clip(np.round(sheet * 255), 0, 255).astype(np.uint8)
    # (Hardly anything of him there: nothing. The game leaves it out.)
    q[q[..., 0] < 2] = 0
    for k in range(3):
        Image.fromarray(np.ascontiguousarray(q[..., 3 * k : 3 * k + 3])).save(os.path.join(PICS, f"{name}-{k}.webp"), lossless=True, quality=100, method=6, exact=True)
    print(name, wide, "x", tall)
    cells = "\n".join(
        f'{{ cell: "{b["cell"]}", x: {at[k][0]}, top: {at[k][1]}, wPx: {b["wPx"]}, hPx: {b["hPx"]}, cols: {at[k][2]}, '
        f'left: {r4(b["left"])}, w: {r4(b["w"])}, h: {r4(b["h"])}, under: {r4(b["under"])} }},'
        for k, b in enumerate(blocks)
    )
    return f"""size: [{wide}, {tall}],
version: "{zlib.crc32(q.tobytes()) & 0xFFFFFFFF:08x}",
gap: {gap},
cells: [
{cells}
],"""


# HOW MUCH OF EACH HE IS IN (FAN_EDGES): two trapezoids round everybody in
# that way, one on the other. A fan is drawn as those, not as his whole
# picture: half of it is nobody, and every pixel of it costs the card as much
# as one of him.


def least(ext, b, k):
    """Where the line through k at b has to be at row 0 to clear ext[:b]."""
    y = np.arange(b)
    need = 0.0
    for s in (y, y + 1):
        t = 1 - s / b
        ok = t > 1e-9
        need = max(need, (k + (ext[:b][ok] - k) / t[ok]).max())
    return max(need, 0.0)


def side(ext, b):
    hi = max(ext[b - 1], ext[b])
    best = None
    for k in np.arange(hi, ext.max() * 1.4 + 1, 1.0):
        t = least(ext, b, k)
        f = least(ext[::-1], len(ext) - b, k)
        a = (t + k) / 2 * b + (k + f) / 2 * (len(ext) - b)
        if best is None or a < best[0]:
            best = (a, t, k, f)
    return best


def edges_of(work):
    on = load(work, "on")
    out = {}
    for c, (cell, _, _) in enumerate(CELLS):
        him = np.max([on[(c, m)][..., 0] for m in range(len(MODELS))], 0)
        # (As far down as his picture goes; a little all round him to spare -
        # 2 of these px, .07 of a foot: he fades out over it.)
        foot_at = 0 if sat(cell) else int((UNDER_SAT - UNDER) * EDGE_PX)
        him = him[: len(him) - foot_at]
        for _ in range(2):
            him = np.pad(him, 1)
            him = him[2:] | him[1:-1] | him[:-2]
            him = (him | np.roll(him, 1, 1) | np.roll(him, -1, 1))[:, 1:-1]
        h, w = him.shape
        px, under = EDGE_PX, UNDER_SAT - foot_at / EDGE_PX
        mid = int(np.argmax(him.sum(0)))
        x = np.arange(w)
        left = np.array([mid - x[r].min() if r.any() else 0 for r in him])
        right = np.array([x[r].max() + 1 - mid if r.any() else 0 for r in him])
        left, right = np.maximum(left, 0), np.maximum(right, 0)
        top = int(np.argmax(him.any(1)))
        foot = h - int(np.argmax(him.any(1)[::-1]))
        left, right = left[top:foot], right[top:foot]
        n = len(left)
        a, k, l, r = min((side(left, k)[0] + side(right, k)[0], k, side(left, k), side(right, k)) for k in range(8, n - 8, 2))
        fx = lambda v: np.clip(mid + v, 0, w) / px - FRAME_W / 2
        fy = lambda row: (h - top - row) / px - under
        # (Up from his seat: his foot, the middle, his top - each its left,
        # right.)
        out[cell] = [[fy(n), fx(-l[3]), fx(r[3])], [fy(k), fx(-l[2]), fx(r[2])], [fy(0), fx(-l[1]), fx(r[1])]]
        print(f"  {cell}: {a / px / px:.1f} square feet")
    return out


def lay(work):
    light = light_of(load(work))
    print("light x", round(float(light), 3))
    drawn = edges_of(work)
    sheet = sheet_of(work, "fans", light, drawn)
    models = "\n".join(f'{{ build: "{b}", outfit: "{o}", hair: "{h}", cap: {"true" if cap else "false"} }},' for _, _, _, b, o, h, cap in MODELS)
    parts = "\n".join(f'"{r}",' for r in REGIONS)
    open(MODELS_TS, "w").write(f"""// MADE BY tools/court3d-arena/fansPeople.py - don't edit: run it again.
//
// The crowd's pictures (public/img/arena/fans-0.webp .. fans-2.webp): the
// people made in Blender for the seats on the floor, a cell for each way a
// fan is (bowlFans.ts FAN_POSES, then up with a towel, waving one, sat with
// his phone; sat, from half way round to his side and off it: ...45, ...90),
// a picture of each model in each. Three numbers a pixel in each picture:
// how much of the pixel is him, then for each part of him (FAN_PARTS) its
// share of the pixel times the light on it there (over shadeMax).
export const FAN_PARTS = [
{parts}
] as const;
export type FanModel = {{
build: "man" | "big" | "slight" | "kid";
outfit: "tee" | "jersey" | "zip" | "suit";
hair: "short" | "buzz" | "bald" | "curly" | "long" | "bun";
cap: boolean;
}};
export const FAN_MODELS: readonly FanModel[] = [
{models}
];
export const FAN_SHEET = {{
{sheet}
shadeMax: {SHADE_MAX},
models: FAN_MODELS,
}} as const;
""")
    edges = "\n".join(f"{n}: [{', '.join('[' + ', '.join(map(r4, p)) + ']' for p in e)}]," for n, e in drawn.items())
    small = sheet_of(work, "fans-small", light, drawn)
    open(SMALL_TS, "w").write(f"""// MADE BY tools/court3d-arena/fansPeople.py - don't edit: run it again.

// A phone's copy of the crowd's pictures (public/img/arena/fans-small-0.webp
// .. -2.webp: see bowlFanModels.ts): the same people, the same ways, the
// same way round - fewer pixels to a foot.
export const FAN_SHEET_SMALL = {{
{small}
}} as const;

// How much of each picture there is anybody in: across him at his foot, at his
// widest and at his top - how far up from his seat (feet), and from where to
// where (from his middle).
export const FAN_EDGES = {{
{edges}
}} as const;
""")


if __name__ == "__main__":
    work, do = sys.argv[1:3]
    if do == "draw":
        draw_part(work, *(int(x) for x in sys.argv[3].split("/")))
    elif do == "lay":
        lay(work)
    elif do == "look":
        look(work, sys.argv[3])
