# Lay hair cards for the knotted cuts - locs (dreads), cornrows - on the
# reference skull (faces.js units: x across, y down, z forward). Same
# cards.json as groom.py (pack.py packs it), laid with the "knots" picture
# (loc_tiles.py: tiles 0-1 a loc's rope, seamless along it; 2-3 its end;
# 4-5 a braid, seamless along it).
#
# - dreads ("locs tied up on top"): each loc a rope from its root over his
#   scalp up to where they are tied, high on top of his head, then out of
#   the tie - a fountain of their ends, up and falling over all round; a
#   few wound round the tie. A rope is two cards round its middle, each
#   half of it round (seen from anywhere), card after card along it, so
#   its picture is not stretched.
# - cornrows: rows of braids straight back over his head, from his
#   hairline to his nape, close to his scalp; between them his scalp, his
#   skin (hairCards.ts CARD_FILES `bare`).
#
# usage: python groom_knots.py ref-scalp.json cut out.json
import sys, json, math, os
import numpy as np

D = json.load(open(sys.argv[1]))['scalp'][0]
CUT = sys.argv[2]
C = np.array(D['C'])
dirs = np.array(D['dirs']).reshape(-1, 3)
rs = np.array(D['rs'])
dens = np.array(json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'big-cuts.json')))[CUT]['dens'])

def near(d, k=4):
    d = d / np.linalg.norm(d, axis=-1, keepdims=True)
    dots = d @ dirs.T
    idx = np.argpartition(-dots, k, axis=-1)[..., :k]
    w = np.take_along_axis(dots, idx, -1)
    w = np.maximum(w - w.min(-1, keepdims=True) * 0.999, 1e-6) ** 4
    return idx, w / w.sum(-1, keepdims=True)
def at(arr, d):
    idx, w = near(d)
    return (arr[idx] * w).sum(-1)
def skull(d):
    d = d / np.linalg.norm(d, axis=-1, keepdims=True)
    return C + d * at(rs, d)[..., None]
def normal(d, e=0.02):
    d = d / np.linalg.norm(d)
    a = np.cross(d, [0.0, 1.0, 0.0])
    if np.linalg.norm(a) < 1e-3: a = np.cross(d, [1.0, 0, 0])
    a /= np.linalg.norm(a); b = np.cross(d, a)
    pa = skull(d + a * e) - skull(d - a * e); pb = skull(d + b * e) - skull(d - b * e)
    n = np.cross(pa, pb); n /= np.linalg.norm(n)
    return n if n @ d > 0 else -n
def sm(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1); return t * t * (3 - 2 * t)
def unit(v):
    return v / max(np.linalg.norm(v), 1e-9)

rng = np.random.default_rng(5)
TILES = 6

def to_pts(P, us, vs, outs):
    # 3D points -> (way out of the middle of the skull, height off it).
    d = P - C; l = np.linalg.norm(d, axis=-1)
    dd = d / l[:, None]
    h = np.maximum(l - at(rs, dd), 0.0)
    return [[*dd[i], float(h[i]), float(us[i]), float(vs[i]), float(outs[i])] for i in range(len(P))]

def resample(path, step):
    """A polyline cut into pieces so long (the last as long as is left)."""
    path = np.array(path)
    seg = np.linalg.norm(np.diff(path, axis=0), axis=1)
    cum = np.r_[0, np.cumsum(seg)]
    n = max(1, int(round(cum[-1] / step)))
    ts = np.linspace(0, cum[-1], n + 1)
    pts = np.stack([np.interp(ts, cum, path[:, k]) for k in range(3)], 1)
    return pts, cum[-1]

def rope(path, R, rows, across, seg_len, tip=True, outs=(0.8, 1.0), flat=False, thick=1.0):
    """A rope along a polyline: card after card along it, each two cards
    round it (half of it round each) - or, `flat`, crossed flat cards."""
    pts, total = resample(path, 2.0)
    n_seg = max(1, int(round(total / seg_len)))
    cum = np.r_[0, np.cumsum(np.linalg.norm(np.diff(pts, axis=0), axis=1))]
    cards = []
    # (Its frame carried along it, not spun: no twist where it bends.)
    t0 = unit(pts[1] - pts[0])
    e1 = unit(np.cross(t0, [0.13, 0.97, 0.21]))
    rot = rng.uniform(0, 2 * math.pi)
    def frame_at(s):
        nonlocal e1
        i = min(len(pts) - 2, int(np.searchsorted(cum, s, 'right') - 1))
        f = (s - cum[i]) / max(cum[i + 1] - cum[i], 1e-6)
        p = pts[i] * (1 - f) + pts[i + 1] * f
        t = unit(pts[i + 1] - pts[i])
        e1 = unit(e1 - t * (e1 @ t)); e2 = np.cross(t, e1)
        return p, e1.copy(), e2
    frames = [frame_at(s) for s in np.linspace(0, total, n_seg * (rows - 1) + 1)]
    for k in range(n_seg):
        last = k == n_seg - 1
        for half in range(2):
            tile = (2 + rng.integers(0, 2)) if (last and tip) else rng.integers(0, 2)
            P, U, V, O = [], [], [], []
            for r in range(rows):
                p, a1, a2 = frames[k * (rows - 1) + r]
                s = (k + r / (rows - 1)) / n_seg
                Rr = R * (1 - 0.25 * max(0.0, (s - 0.85) / 0.15)) if tip else R
                # (Out of his scalp thinner, not cut off blunt.)
                Rr *= (0.45 + 0.55 * sm(0, 0.08, s)) * thick if tip else 1.0
                for i in range(across):
                    u = i / (across - 1)
                    if flat:
                        a = rot + half * math.pi / 2
                        q = p + (a1 * math.cos(a) + a2 * math.sin(a)) * (u - 0.5) * 2 * Rr
                    else:
                        a = rot + half * math.pi + u * math.pi
                        q = p + (a1 * math.cos(a) + a2 * math.sin(a)) * Rr
                    P.append(q); U.append(tile + u); V.append(1 - r / (rows - 1))
                    O.append(outs[0] + (outs[1] - outs[0]) * s)
            cards.append(to_pts(np.array(P), U, V, O))
    return cards

def poisson(space, pred):
    pts, roots = [], []
    for i in rng.permutation(len(dirs)):
        if dens[i] <= 0.3:
            continue
        d = dirs[i]; p = skull(d)
        if not pred(p):
            continue
        if pts and np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < space:
            continue
        pts.append(p); roots.append(d)
    return roots

def lods(build):
    out = dict(cut=CUT, tiles=TILES, lods=[build(0), build(1), build(2)])
    for l in out['lods']:
        print('lod cards', len(l['cards']), 'tris', len(l['cards']) * (l['rows'] - 1) * (l['across'] - 1) * 2)
    json.dump(out, open(sys.argv[3], 'w'))

if CUT == 'dreads':
    # (Where they are tied: high on top of his head, a little back.)
    TIE = np.array([0.0, -236.0, -22.0])
    R = 9.0
    roots = poisson(29.0, lambda p: True)
    print('locs', len(roots))
    def loc_path(d0):
        # (Over his scalp, a little off it, up toward the tie.)
        d = d0 / np.linalg.norm(d0)
        path = []
        bump = np.sin(np.arange(80) * rng.uniform(0.3, 0.7) + rng.uniform(0, 6)) * 0.25
        wig = np.sin(np.arange(80) * rng.uniform(0.25, 0.5) + rng.uniform(0, 6)) * rng.uniform(1.0, 3.0)
        side_ = np.zeros(3)
        for k in range(80):
            p = skull(d); n = normal(d)
            # (Out of his scalp at its root, lying on it after - not evenly:
            # each a little off it here, down on it there, wandering a
            # little side to side.)
            q = p + n * R * (0.25 + (0.65 + bump[k % len(bump)]) * sm(0, 3, k)) + side_ * wig[k % len(wig)]
            path.append(q)
            to = TIE - q
            if np.linalg.norm(to[[0, 2]]) < 26 or q[1] < TIE[1] + 26:
                break
            t = to - n * (to @ n); t = unit(t)
            side_ = np.cross(n, t)
            nxt = p + t * 7.0
            d = unit(nxt - C)
        # (Into the tie, each to a spot of its own round its middle.)
        az = math.atan2(d0[0], d0[2])
        tie = TIE + np.array([math.sin(az) * 9, rng.uniform(-3, 3), math.cos(az) * 9])
        last = path[-1]
        for s in np.linspace(0.25, 1.0, 4):
            path.append(last * (1 - s) + tie * s + np.array([0, -6 * math.sin(math.pi * s), 0]))
        # (Out of it: up, then over and down, all round - a fountain of
        # their ends.)
        out = unit(np.array([math.sin(az), 0, math.cos(az)]) + rng.normal(0, 0.25, 3) * [1, 0, 1])
        up_ = rng.uniform(34, 62); fall = rng.uniform(50, 90)
        spread = rng.uniform(0.3, 0.85); drop = rng.uniform(0.5, 1.3)
        for s in np.linspace(0.08, 1.0, 12):
            # (Up out of the tie, then out, over a little - each its own
            # way, some near straight up, some out and over: a pineapple,
            # its ends sprouting.)
            rise = up_ * math.sin(min(1.0, s * 1.8) * math.pi / 2) - fall * drop * max(0.0, s - 0.45) ** 2
            path.append(tie + out * (s * fall * spread) + np.array([0, -rise, 0]))
        return path
    paths = [loc_path(d) for d in roots]
    # (Some locs thicker than others.)
    thicks = rng.uniform(0.8, 1.15, len(paths))
    # (A few wound round the tie: what holds them.)
    wraps = []
    for k in range(5):
        a0 = rng.uniform(0, 2 * math.pi); r0 = rng.uniform(13, 17)
        wraps.append([TIE + np.array([math.cos(a0 + s) * r0, 6 - k * 3.2 + s * 0.6, math.sin(a0 + s) * r0])
                      for s in np.linspace(0, 2 * math.pi * 1.1, 24)])
    def build(lod):
        cards = []
        rows, across = (3, 3) if lod == 0 else (3, 2)
        for i, pth in enumerate(paths):
            if lod == 2 and i % 2:
                continue
            cards += rope(pth, R * (1.25 if lod == 2 else 1.0), rows, across, 52.0 * (1.5 if lod else 1.0),
                          flat=lod > 0, thick=thicks[i])
        for w in wraps:
            cards += rope(w, R, rows, across, 52.0 * (1.5 if lod else 1.0), tip=False, outs=(0.7, 0.8), flat=lod > 0)
        return dict(rows=rows, across=across, cards=cards)
    lods(build)

elif CUT == 'cornrows':
    # Rows of braids straight back from his hairline to his nape, so many,
    # so far apart at his brow (closer at his nape), each so wide; lying on
    # his scalp, its middle so far off it.
    N = 18
    WIDE = 17.0
    LIFT = 4.5
    TIP = math.radians(27.0)
    def row_path(x0, keep=0.4):
        pts, ds = [], []
        for a in np.linspace(1.75, -2.5, 400):
            # (Across so far - narrower toward his nape; round over his
            # head front to back.)
            k = 1 - 0.3 * sm(-0.6, -2.3, a)
            d = unit(np.array([x0 * k / 95.0, -math.cos(a), math.sin(a)]))
            # (His side rows round his ears: their middle tipped down to
            # his ear, the more the further out.)
            f = TIP * (abs(x0) / 200.0) ** 2
            sg = 1.0 if x0 >= 0 else -1.0
            d = np.array([d[0] * math.cos(f) - sg * d[1] * math.sin(f),
                          sg * d[0] * math.sin(f) + d[1] * math.cos(f), d[2]])
            pts.append(skull(d) + normal(d) * LIFT); ds.append(at(dens, d[None])[0])
        # (From his hairline to his nape: where his hair grows, its first
        # to its last - not stopping in a gap his drawing leaves between
        # two rows.)
        ok = np.where(np.array(ds) >= keep)[0]
        return pts[ok[0]:ok[-1] + 1] if len(ok) else []
    # (Down the sides too, over his temples and above his ears.)
    xs = np.sign(np.linspace(-1, 1, N)) * np.abs(np.linspace(-1, 1, N)) ** 0.85 * 200.0
    # (Down his sides the rows reach on to his temples, where his drawing's
    # hair thins out to his hairline, and round in front of his ears.)
    xs = np.r_[xs, -250.0, 250.0, -310.0, 310.0]
    paths = [row_path(x, 0.4 if abs(x) < 120 else 0.15) for x in xs]
    paths = [p for p in paths if len(p) > 10]
    print('rows', len(paths), [len(p) for p in paths])
    def braid(path, rows, across, seg_len, lod):
        pts, total = resample(path, 2.0)
        cum = np.r_[0, np.cumsum(np.linalg.norm(np.diff(pts, axis=0), axis=1))]
        n_seg = max(1, int(round(total / seg_len)))
        cards = []
        for k in range(n_seg):
            tile = 4 + rng.integers(0, 2)
            P, U, V, O = [], [], [], []
            for r in range(rows):
                s = (k + r / (rows - 1)) / n_seg * total
                i = min(len(pts) - 2, int(np.searchsorted(cum, s, 'right') - 1))
                f = (s - cum[i]) / max(cum[i + 1] - cum[i], 1e-6)
                p = pts[i] * (1 - f) + pts[i + 1] * f
                t = unit(pts[i + 1] - pts[i])
                dn = unit(p - C)
                b = unit(np.cross(dn, t))
                # (Narrower at its ends: his hairline, his nape.)
                w = WIDE * (0.65 + 0.35 * sm(0, 30, s) * sm(total, total - 40, s))
                for j in range(across):
                    u = j / (across - 1)
                    # (Round across: its middle up off his scalp, its edges
                    # down on it.)
                    q = p + b * (u - 0.5) * w - dn * LIFT * 0.8 * (2 * u - 1) ** 2
                    P.append(q); U.append(tile + u); V.append(1 - r / (rows - 1)); O.append(0.85 + 0.1 * (1 - (2 * u - 1) ** 2))
            cards.append(to_pts(np.array(P), U, V, O))
        return cards
    def build(lod):
        rows, across = (4, 3) if lod == 0 else (3, 3) if lod == 1 else (3, 2)
        cards = []
        for pth in paths:
            # (A card its picture's length: twice as long as wide.)
            cards += braid(pth, rows, across, WIDE * 2.0 * (1, 1.5, 2)[lod], lod)
        return dict(rows=rows, across=across, cards=cards)
    lods(build)
else:
    raise SystemExit('no such knotted cut: ' + CUT)
