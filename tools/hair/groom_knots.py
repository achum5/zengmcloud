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
# - cornrows (and cornrows-curved, each row an S): rows of braids straight back over his head, from his
#   hairline to his nape, round and raised off his scalp, close together;
#   between them a narrow part, his skin (hairCards.ts CARD_FILES `bare`).
#
# usage: python groom_knots.py ref-scalp.json cut out.json
import sys, json, math, os
import numpy as np

D = json.load(open(sys.argv[1]))['scalp'][0]
CUT = sys.argv[2]
C = np.array(D['C'])
dirs = np.array(D['dirs']).reshape(-1, 3)
rs = np.array(D['rs'])
HERE = os.path.dirname(os.path.abspath(__file__))
# (How much grows at each root: its own drawing's, dens/<cut>.json - as the
# game has it, cornrows' rows drawn whole (faces.ts rowsWhole) - or as
# big-cuts.json has it.)
OWN = os.path.join(HERE, 'dens', CUT + '.json')
dens = np.array(json.load(open(OWN)) if os.path.exists(OWN)
                else json.load(open(os.path.join(HERE, 'big-cuts.json')))[CUT]['dens'])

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

elif CUT in ('cornrows', 'cornrows-curved'):
    # Rows of braids straight back from his hairline to his nape, as real
    # cornrows are (Iverson's, say): so many of them ear to ear over his
    # head, each braid near four times as wide as the part between it and
    # the next, round and raised off his scalp; closer together toward his
    # nape, and each braid narrower with them.
    def grows(P):
        """How much grows there (dens/cornrows.json: his drawing's rows
        whole, his hairline - the game cuts each braid at it)."""
        P = np.atleast_2d(P)
        return at(dens, P - C)
    # (Round his head from the middle one, so far apart - rows past his
    # hairline the game drops; their middle tipped down to his ear, the
    # more the further out.)
    STEP = math.radians(8.0)
    PHIS = np.arange(-11, 12) * STEP
    TIP = math.radians(27.0)
    # (Each braid so wide, of the way to the next - the rest his part;
    # and so high, of its width: a braid is round.)
    FILL = (0.97, 1.02, 1.1)
    HIGH = 0.36
    # (Curved: every row an S on its way back over him, all of them together.)
    CURVE = math.radians(13.0) if CUT == 'cornrows-curved' else 0.0
    def row_path(phi):
        pts = []
        t = math.tan(phi)
        f = TIP * min((t / 2.1) ** 2, 2.4)
        sg = 1.0 if phi >= 0 else -1.0
        for a in np.linspace(1.95, -2.7, 480):
            k = 1 - 0.3 * sm(-0.6, -2.3, a)
            d = unit(np.array([t * k, -math.cos(a), math.sin(a)]))
            if CURVE:
                w = CURVE * math.sin((a + 0.2) * 2.4) * float(sm(-2.1, -1.2, a)) * (1 - 0.55 * abs(phi) / PHIS[-1])
                d = np.array([d[0] * math.cos(w) - d[1] * math.sin(w), d[0] * math.sin(w) + d[1] * math.cos(w), d[2]])
            d = np.array([d[0] * math.cos(f) - sg * d[1] * math.sin(f),
                          sg * d[0] * math.sin(f) + d[1] * math.cos(f), d[2]])
            pts.append(skull(d))
        return np.array(pts)
    full = [row_path(phi) for phi in PHIS]
    # (How far to the next row, each side, all along each: each braid as
    # wide as the two allow - a little wider than the nearer, where the
    # rows fan out round his ear, so its part the other side is no wider.)
    def gap(P, Q):
        return np.array([np.min(np.linalg.norm(Q - p, axis=1)) for p in P])
    pitch = []
    for i, P in enumerate(full):
        g = [gap(P, full[j]) for j in (i - 1, i + 1) if 0 <= j < len(full)]
        lo = np.minimum.reduce(g)
        g = np.minimum(np.mean(g, axis=0), 1.2 * lo)
        # (Smooth along it: no braid fat here, thin there.)
        g = np.convolve(np.pad(g, 12, mode='edge'), np.ones(25) / 25, 'valid')
        pitch.append(g)
    # (From his hairline to his nape: where it grows, the longest stretch
    # of it - laid out both ways from its middle, so the game cuts each
    # end at his hairline clean, row by row of its last card.)
    rows_ = []
    for P, g in zip(full, pitch):
        ok = grows(P) >= 0.12
        best, run = None, None
        for i, o in enumerate(np.r_[ok, False]):
            if o and run is None:
                run = i
            elif not o and run is not None:
                if best is None or i - run > best[1] - best[0]:
                    best = (run, i)
                run = None
        if best is None or best[1] - best[0] < 12:
            continue
        a, b = best
        P, g = P[a:b], g[a:b]
        # (Its middle: the top of his head, or as near it as it comes.)
        m = int(np.argmin(P[:, 1] - 0.4 * P[:, 2]))
        m = min(max(m, 6), len(P) - 7)
        rows_.append((P[m::-1], g[m::-1], True))
        rows_.append((P[m:], g[m:], False))
    print('rows', len(PHIS), 'halves', len(rows_),
          'pitch', [round(float(np.median(g)), 1) for _, g, fwd in rows_ if not fwd])
    def braid(path, g, fwd, rows, across, along, fill, base):
        """Card after card along a braid, each its picture's length (or so
        many times it, far off), round across."""
        seg = np.linalg.norm(np.diff(path, axis=0), axis=1)
        cum = np.r_[0, np.cumsum(seg)]
        total = cum[-1]
        W = fill * g
        n_seg = max(1, int(round(total / (2.0 * along * float(np.median(W))))))
        cards = []
        for k in range(n_seg):
            tile = 4 + rng.integers(0, 2)
            P, U, V, O = [], [], [], []
            for r in range(rows):
                s = (k + r / (rows - 1)) / n_seg * total
                i = min(len(path) - 2, int(np.searchsorted(cum, s, 'right') - 1))
                f = (s - cum[i]) / max(cum[i + 1] - cum[i], 1e-6)
                p = path[i] * (1 - f) + path[i + 1] * f
                w = W[i] * (1 - f) + W[i + 1] * f
                t = unit(path[i + 1] - path[i])
                dn = unit(p - C)
                b = unit(np.cross(dn, t))
                for j in range(across):
                    u = j / (across - 1)
                    # (Round across: its middle up off his scalp, down to it
                    # at its edges - a plait lying on him; flat far off, two
                    # points across, half way up it.)
                    bulge = max(0.0, 1 - (2 * u - 1) ** 2) ** 0.6 if across > 2 else 0.5
                    q = p + b * (u - 0.5) * w + dn * (base + HIGH * w * bulge)
                    P.append(q); U.append(tile + u)
                    # (Its picture the same way along it, whichever way it is
                    # laid from its middle.)
                    v = r / (rows - 1)
                    V.append(v if fwd else 1 - v)
                    # (Its sides down in the part, in the shade of it.)
                    O.append(0.6 + 0.35 * bulge)
            cards.append(to_pts(np.array(P), U, V, O))
        return cards
    def build(lod):
        rows, across = (4, 5) if lod == 0 else (4, 3) if lod == 1 else (4, 2)
        cards = []
        for path, g, fwd in rows_:
            # (Its edges so far off his scalp: the longer each piece of a
            # card, the further its middle sinks toward him.)
            cards += braid(path, g, fwd, rows, across, (1, 1.5, 2)[lod], FILL[lod], (0.6, 1.2, 1.8)[lod])
        return dict(rows=rows, across=across, cards=cards)
    lods(build)
else:
    raise SystemExit('no such knotted cut: ' + CUT)
