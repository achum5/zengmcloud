# LOCS AND BRAIDS AS CARDS, along a line each: card after card along it, two
# round it (each half of it round, seen from anywhere) - far off, two flat
# ones crossed. Laid with the "knots" picture (loc_tiles.py: tiles 0-1 a loc's
# rope, seamless along it; 2-3 its end; 4-5 a braid, seamless along it).
import json, math
import numpy as np

TILES = 6
def unit(v):
    return v / (np.linalg.norm(v) + 1e-9)
def sm(a, b, x):
    t = min(1.0, max(0.0, (x - a) / (b - a))); return t * t * (3 - 2 * t)

def rope(P, O, R, rows, across, seg_len, rng, plait=False, flat=False):
    """Cards along P (points), O how far out of his hair each is."""
    seg = np.r_[0, np.cumsum(np.linalg.norm(np.diff(P, axis=0), axis=1))]
    total = seg[-1]
    if total < 10:
        return []
    n_seg = max(1, int(round(total / seg_len)))
    e1 = unit(np.cross(unit(P[1] - P[0]), [0.13, 0.97, 0.21]))
    rot = rng.uniform(0, 2 * math.pi)
    frames = []
    for s in np.linspace(0, total, n_seg * (rows - 1) + 1):
        i = min(len(P) - 2, max(0, int(np.searchsorted(seg, s, 'right') - 1)))
        f = (s - seg[i]) / max(seg[i + 1] - seg[i], 1e-6)
        t = unit(P[i + 1] - P[i])
        # (Its frame carried along it, not spun: no twist where it bends.)
        e1 = unit(e1 - t * (e1 @ t))
        o = O[i] * (1 - f) + O[i + 1] * f if (O[i] > 1.15) == (O[i + 1] > 1.15) else (O[i] if f < 0.5 else O[i + 1])
        frames.append((P[i] * (1 - f) + P[i + 1] * f, e1.copy(), np.cross(t, e1), o, s))
    cards = []
    for k in range(n_seg):
        last = k == n_seg - 1
        for half in range(2):
            tile = 4 + rng.integers(0, 2) if plait else 2 + rng.integers(0, 2) if last else rng.integers(0, 2)
            c = []
            for r in range(rows):
                p, a1, a2, o, s = frames[k * (rows - 1) + r]
                # (Out of his scalp thinner, and to its end.)
                Rr = R * (0.5 + 0.5 * sm(0, 24, s)) * (1 - (0.45 if plait else 0.2) * sm(total - (24 if plait else 40), total, s))
                for i in range(across):
                    u = i / (across - 1)
                    if flat:
                        a = rot + half * math.pi / 2
                        q = p + (a1 * math.cos(a) + a2 * math.sin(a)) * (u - 0.5) * 2 * Rr
                    else:
                        a = rot + half * math.pi + u * math.pi
                        q = p + (a1 * math.cos(a) + a2 * math.sin(a)) * Rr
                    c.append((q, tile + u, 1 - r / (rows - 1), o))
            cards.append(c)
    return cards

# RINGLETS: a lock of curl, laid with the "curls" picture (tiles 8-11, one
# coil each, root to tip) card over card along it, two crossed; its last one's
# end the lock's own.
CURL_TILES = 16
def ringlet(P, O, R, rows, seg_len, rng, crossed):
    seg = np.r_[0, np.cumsum(np.linalg.norm(np.diff(P, axis=0), axis=1))]
    total = seg[-1]
    if total < 10:
        return []
    n = max(1, int(round(total / seg_len)))
    def at(s):
        i = min(len(P) - 2, max(0, int(np.searchsorted(seg, s, 'right') - 1)))
        f = min(1.0, max(0.0, (s - seg[i]) / max(seg[i + 1] - seg[i], 1e-6)))
        o = O[i] * (1 - f) + O[i + 1] * f if (O[i] > 1.15) == (O[i + 1] > 1.15) else (O[i] if f < 0.5 else O[i + 1])
        return P[i] * (1 - f) + P[i + 1] * f, unit(P[i + 1] - P[i]), o
    cards = []
    turn = rng.uniform(0, math.pi)
    for k in range(n):
        a, b = total * k / n, total * (k + 1) / n
        # (Each under the start of the next: no gap where its picture thins.)
        b = min(total, b + (b - a) * 0.45)
        for half in range(2 if crossed else 1):
            tile = 8 + int(rng.integers(0, 4)); c = []
            for r in range(rows):
                q, t, o = at(a + (b - a) * r / (rows - 1))
                e1 = unit(np.cross(t, [0.13, 0.21, 0.97])); e2 = np.cross(t, e1)
                w = turn + half * math.pi / 2
                side_ = e1 * math.cos(w) + e2 * math.sin(w)
                for u in (0.0, 1.0):
                    c.append((q + side_ * (u - 0.5) * 2 * R, tile + u, 1 - r / (rows - 1), o))
            cards.append(c)
    return cards

def hooked(P):
    """Turned hard down over 24 units of it, past where it comes out of his
    scalp: laid round his temple, then off the side of him."""
    P = np.array(P); seg = np.r_[0, np.cumsum(np.linalg.norm(np.diff(P, axis=0), axis=1))]
    ss = np.arange(0, seg[-1], 6.0)
    if len(ss) < 20:
        return False
    q = np.stack([np.interp(ss, seg, P[:, k]) for k in range(3)], 1)
    d = q[4:] - q[:-4]
    d /= np.linalg.norm(d, axis=1)[:, None] + 1e-9
    turn = np.sum(d[4:] * d[:-4], 1)[8:]
    return bool((turn[q[12:-4][:, 1] < 250] < -0.2).any())

def long_cut(name, cut, paths, rng, C, skull_r, out_file):
    """A long cut's (groom_long.py) every lock a rope, its cards.json."""
    ro = cut['ropes']; R = ro['r']; plait = ro.get('plait', False)
    # (None that turns back on itself: pushed round his ear, it would stand
    # out of the side of him as a hook.)
    ps = [(p[0], p[1]) for p in paths if p is not None and not hooked(p[0])]
    thick = rng.uniform(0.92, 1.08, len(ps)) if plait else rng.uniform(0.82, 1.15, len(ps))
    def pack(c):
        v = []
        for q, u, vv, o in c:
            d = q - C; l = np.linalg.norm(d); dd = d / l
            v.append([*dd, float(max(l - skull_r(dd), 0.0)), float(u), float(vv), float(o)])
        return v
    lods = []
    for lod in range(3):
        rows, across = ((4, 2), (3, 2), (3, 2))[lod] if ro.get('curl') else ro['laid'][lod] if 'laid' in ro else (3, 3) if lod == 0 else (3, 2)
        cards = []
        for i, (P, O) in enumerate(ps):
            if lod == 2 and i % 2:
                continue
            if ro.get('curl'):
                cards += [pack(c) for c in ringlet(P, O, R * thick[i] * (1, 1.2, 1.7)[lod], rows, R * (5.8, 7.0, 10.0)[lod], rng, lod < 2)]
                continue
            L = 5.6 * R * ((1.5, 2.9, 4.6) if plait else (1, 1.9, 3.2))[lod]
            cards += [pack(c) for c in rope(P, O, R * thick[i] * (1.3 if lod == 2 else 1.0), rows, across, L, rng, plait, lod > 0)]
        lods.append(dict(rows=rows, across=across, cards=cards))
        print('ropes', len(ps), 'of', len(paths), 'lod cards', len(cards), 'tris', len(cards) * (rows - 1) * (across - 1) * 2)
    json.dump(dict(cut=name, tiles=CURL_TILES if ro.get('curl') else TILES, lods=lods), open(out_file, 'w'))
