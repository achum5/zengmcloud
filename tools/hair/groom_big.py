# Lay hair cards for the cuts that stand well off the head (afros, high
# tops, faux hawks, spikes) on the reference skull (faces.js units: x
# across, y down, z forward). Same cards.json as groom.py (pack.py packs it).
#
# What a big cut is: a mass of hair whose outer shape the barber cut (an
# afro round, a high top flat on top and straight up its sides) - so many
# units off the skull at each root (big-cuts.json `thick`, the cut's own
# shape from its drawing's outline, as hairMass.ts works it out; `dens`, how
# much grows at each root, its hairline). A mass that thick is not one
# layer of cards lying on the scalp: it is layers of them, one over the
# other out to its outer shape - each rising out of the one under it, as
# its hair does - the inner ones darker (in the shade of the rest), the
# outer ones its surface, and over that a few standing out of it, their
# ragged ends its fuzzy edge.
#
# usage: python groom_big.py ref-scalp.json cut out.json
import sys, json, math, os
import numpy as np

D = json.load(open(sys.argv[1]))['scalp'][0]  # tools/hair/ref-scalp.json
CUT = sys.argv[2]
C = np.array(D['C'])
dirs = np.array(D['dirs']).reshape(-1, 3)
rs = np.array(D['rs'])
_here = os.path.dirname(os.path.abspath(__file__))
_one = os.path.join(_here, 'dens', CUT + '.json')
if os.path.exists(_one):
    # (Its own drawing's, on its own: dens/<cut>.json.)
    dens = np.array(json.load(open(_one)), float)
    thick = np.zeros(len(dens))
else:
    _own = json.load(open(os.path.join(_here, 'big-cuts.json')))[CUT]
    dens = np.array(_own['dens'])
    thick = np.array(_own['thick'])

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

SWEPT = [0, -150, 150]
CROWN = [8, -170, -70]
# THE CUTS: `layer`, how thick each layer of cards (units off the skull);
# `space`, its roots apart in its outer layer (`inner` times that in the
# ones under it); `width`, `run` (along the scalp, units); `comb`, how much
# its cards run the way it is combed (0: any way - an afro has no way);
# `stand`, so many of its outer layer standing out of it (its fuzz) and how
# far past its shape; `least`, its least length (where its shape is
# thinner than its hair); `tiles`, of its picture.
# (`up`: picked up, its cards running up his head into its top - a high
# top's - not every way.)
COILY = dict(layer=14.0, space=12.0, inner=1.35, width=24.0, run=34.0, comb=0.0, whorl=CROWN,
             stand=(0.3, 0.12), least=4.0, tiles=[0, 1, 2, 3], atlas=4, rows0=4, minRoot=0.3)
def coily(**k):
    return {**COILY, **k}
CUTS = {
    # (An afro: round all over, a ball of hair round his head - its top over
    # his crown, out past his ears, as far behind as over his brow.)
    'afro': coily(shape=dict(kind='ellipsoid', c=(0, -92, -5), r=(166, 162, 192)), side=14.0),
    # (Picked out: bigger, its edge ragged.)
    'afro2': coily(shape=dict(kind='ellipsoid', c=(0, -96, -5), r=(176, 170, 200)), side=14.0, stand=(0.5, 0.22)),
    # (High tops: sculpted - flat on top, its sides straight up from his
    # temples, crisp; short round the sides under it.)
    'high': coily(up=True, layer=12.0, stand=(0, 0), crisp=True, side=7.0, space=10.5,
                  shape=dict(kind='box', top=-252, half=124, depth=158, zc=-6)),
    # (Juice: a high top, its flat top slanting up to one side.)
    # (Its part shaved in along the side of his head, where its top meets
    # his short sides, under the ledge of it: out so far to his side, so
    # high, half as wide, back to - see parted.)
    'juice': coily(up=True, layer=12.0, stand=(0, 0), crisp=True, side=7.0, space=10.5, part=(-60, -96, 4.0, -40.0),
                   shape=dict(kind='box', top=-260, slant=-16, half=124, depth=158, zc=-6, bot=-104)),
    'tall-fade': coily(up=True, layer=12.0, stand=(0, 0), crisp=True, side=5.0,
                       shape=dict(kind='box', top=-262, half=118, depth=152, zc=-6)),
    # (A short afro, round on top, faded down his sides.)
    'mini-afro': coily(shape=dict(kind='ellipsoid', c=(0, -84, -6), r=(140, 150, 170)), side=5.0, layer=12.0, minRoot=0.12),
    # (A frohawk: a strip of afro over his head front to back, high and
    # round, cut to nothing round his ears.)
    'frohawk': coily(shape=dict(kind='ellipsoid', c=(0, -108, -10), r=(160, 146, 186)), side=3.0, layer=15.0, space=14.0, minRoot=0.3),
}
# SPIKY CUTS: short hair lying all over (`base`, flat cards, as long as
# `side`/`nape` round the sides and back, `top` on top), and out of it,
# where it is long, spikes - hair gelled up into points, each a pair of
# cards crossed (seen from anywhere), `len` long on top, `front` over his
# brow, leaning `lean` (radians) the way it is combed (`toward`: forward,
# up, back) - `ridge`: only so far either side of his middle (a faux
# hawk), longest along it; `mess`: leaning every way.
SPIKY = dict(spiky=True, space=13.0, width=22.0, base_space=9.0, base_width=24.0, whorl=CROWN,
             tiles=[0, 1, 2, 3], base_tiles=[4, 5, 6, 7], atlas=8, rows0=4, minRoot=0.3,
             lean=0.3, toward='forward', mess=0.25, least=3.0)
def spiky(**k):
    return {**SPIKY, **k}
CUTS.update({
    # (Spiked up all over, its spikes tall and upright.)
    'spike': spiky(top=48.0, front=42.0, side=6.0, nape=4.0, base=6.0, space=16.0, width=32.0, lean=0.12, mess=0.12),
    # (Short spikes: a textured crop, its spikes small, many, close.)
    'spike2': spiky(top=19.0, front=18.0, side=5.0, nape=3.5, base=6.0, space=9.5, width=13.0, lean=0.2, mess=0.3),
    # (Spiky and wide: its spikes splayed out every way off his head, out
    # over his ears too - longer round the sides.)
    'spike3': spiky(top=34.0, front=24.0, side=24.0, nape=10.0, base=8.0, mess=0.35, sideSpikes=True, splay=True,
                    lean=0.75, space=14.0, width=24.0),
    # (A spiky fringe: short on top, its front pulled forward over his brow
    # into points.)
    # (Its front spiked up: a row of tall points along his hairline,
    # standing up off his brow and a little forward, the rest of it short
    # - the drawing's fringe flipped up into points.)
    'spike4': spiky(top=16.0, front=54.0, side=6.0, nape=4.0, base=6.0, lean=0.2, frontLean=0.4, mess=0.12,
                    width=28.0, space=12.0, frontBand=True, spikeMin=20.0,
                    fill=(15.0, 15.0)),
    # (Messy: piecey chunks pushed every which way, more lying than standing.)
    'messy-short': spiky(top=28.0, front=30.0, side=5.0, nape=3.5, base=7.0, mess=1.0, lean=0.6, frontLean=1.0, space=14.0, width=24.0),
    # (A faux hawk: a ridge of it down the middle, peaked over his crown,
    # its sides swept up into it; short round the sides.)
    # (Its sides short all over - drawn lighter than its ridge, not thinned
    # out: hairCards.ts CARD_FILES `lift`), roots down to where its drawing
    # has the least of them.)
    'faux-hawk': spiky(top=54.0, front=42.0, side=4.0, nape=3.0, base=5.0, ridge=44.0, ridgeBase=16.0, lean=0.2,
                       space=8.0, width=32.0, minRoot=0.1),
    'fauxhawk-fade': spiky(top=48.0, front=38.0, side=3.0, nape=2.5, base=4.0, ridge=36.0, ridgeBase=14.0, lean=0.2,
                           space=8.0, width=30.0, minRoot=0.05),
})
cut = CUTS[CUT]

# ITS OUTER SHAPE, worked out for what the drawing stands for (not its 2D
# outline taken literally - see each cut's `shape`): a ray out from the
# middle of the skull, how far past the skull it leaves the shape.
def shape_in(P, sh):
    x, y, z = P[..., 0], P[..., 1], P[..., 2]
    if sh['kind'] == 'ellipsoid':
        cx, cy, cz = sh['c']; ax, ay, az = sh['r']
        return ((x - cx) / ax) ** 2 + ((y - cy) / ay) ** 2 + ((z - cz) / az) ** 2 <= 1
    if sh['kind'] == 'box':
        # (A high top: flat on top - a slant across it if it has one - its
        # sides straight up, its corners round; straight down to below the
        # skull's widest, where his sides are cut short.)
        top = sh['top'] + sh.get('slant', 0) * x / 100
        a, b, zc = sh['half'], sh['depth'], sh['zc']
        p = sh.get('corner', 4.0)
        cross = (np.abs(x) / a) ** p + (np.abs(z - zc) / b) ** p
        c = 200.0
        q = sh.get('flat', 6.0)
        v = np.clip((y - (top + c)) / c, -10, 10)
        return (cross ** (q / p) + np.abs(np.minimum(v, 0)) ** q <= 1) & (y <= sh.get('bot', -105))
    raise ValueError(sh)
def shape_len(sh):
    P0 = C + dirs * rs[:, None]
    out = np.zeros(len(dirs))
    inside = np.ones(len(dirs), bool)
    for t in np.arange(0.0, 260.0, 1.0):
        now = shape_in(P0 + dirs * t, sh)
        out = np.where(inside & now, t, out)
        inside &= now
    return out
# (At its hairline coming down round onto the skull, as hair does: so far
# in from where little grows - as hairMass.ts has it.)
def edge_of(T):
    P0 = C + dirs * rs[:, None]
    bare = P0[dens < 0.5]
    inBy = np.zeros(len(dirs))
    for i in np.where(dens >= 0.5)[0]:
        inBy[i] = np.sqrt(((bare - P0[i]) ** 2).sum(-1).min())
    R = np.clip(T * 0.65, 5, 32)
    e = np.minimum(1, inBy / R)
    return np.sqrt(np.maximum(0, 1 - (1 - e) ** 2)) * (dens >= 0.5)
if cut.get('shape'):
    _T = np.maximum(shape_len(cut['shape']), cut.get('side', cut['least']))
    thick = np.maximum(_T * edge_of(_T), 0)

def length(p):
    return np.maximum(cut['least'], at(thick, p - C) * cut.get('scale', 1.0))

def flow(p, n):
    w = p - np.array(cut['whorl'], float)
    t = w - n * (w @ n)
    l = np.linalg.norm(t)
    return t / l if l > 1e-6 else np.cross(n, [1.0, 0, 0])

rng = np.random.default_rng(7)
hairy = dens > cut['minRoot']
cand = dirs[hairy]

def region(p, top, front, side, nape):
    # (Long on top, short round the sides, shorter to the nape - as groom.py.)
    y = p[..., 1]; z = p[..., 2]
    back = sm(-20, -110, z)
    low = side + (nape - side) * back * sm(-30, 90, y)
    up = top + (front - top) * sm(40, 120, z)
    return low + (up - low) * sm(-70, -160, y)

def to_card(P, R, us, tiles_u, vs, outs):
    # 3D points -> (way out of the middle of the skull, height off it).
    d = P - C; l = np.linalg.norm(d, axis=-1)
    dd = d / l[..., None]
    # (None under his skull: what of it would be is on it, out of sight.)
    h = np.maximum(l - at(rs, dd), 0.0)
    return [[*dd[i], float(h[i]), float(tiles_u[i]), float(vs[i]), float(outs[i])] for i in range(len(P))]

if cut.get('spiky'):
    def poisson2(space, pred):
        pts, roots = [], []
        for i in rng.permutation(len(cand)):
            d = cand[i]; p = skull(d)
            if not pred(p):
                continue
            if pts and np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < space:
                continue
            pts.append(p); roots.append(d)
        return roots
    def spike_len(p):
        L = region(p, cut['top'], cut['front'], cut['side'] * (1 if cut.get('sideSpikes') else 0.3), 0)
        if cut.get('frontBand'):
            # (Only its front tall: along his hairline, a band of it.)
            L = cut['top'] + (L - cut['top']) * sm(70, 115, p[2])
        if cut.get('ridge'):
            # (Longest along its middle; out to its sides shorter, swept up
            # into it.)
            L = L * (1 - 0.55 * sm(cut['ridge'] * 0.35, cut['ridge'], abs(p[0]))) * (1 - sm(cut['ridge'], cut['ridge'] * 1.5, abs(p[0])))
        return L
    base_roots = poisson2(cut['base_space'], lambda p: True)
    spike_roots = poisson2(cut['space'], lambda p: spike_len(p) > cut.get('spikeMin', 7))
    # (Fill: a second set of spikes between the first, shorter.)
    spike_roots2 = []
    if cut.get('fill'):
        # (Short points all over the rest of it: a textured crop, not a
        # smooth cap.)
        spike_roots2 = poisson2(cut['fill'][0], lambda p: spike_len(p) <= cut.get('spikeMin', 7) and p[1] < -60)
    print('base', len(base_roots), 'spikes', len(spike_roots), len(spike_roots2))
    def base_len(p):
        L = max(cut['least'], float(region(p, cut['base'], cut['base'], cut['side'], cut['nape'])))
        if cut.get('ridge'):
            # (Under a faux hawk's ridge: its hair swept up into it, the
            # mass of it longer the nearer its middle.)
            L += (cut.get('ridgeBase', L) - L) * (1 - sm(cut['ridge'] * 0.6, cut['ridge'] * 1.25, abs(p[0]))) * sm(-90, -150, p[1])
        return L
    def flat_card(d0, wide, rows, across):
        # A card of the short hair under the spikes, lying over the scalp
        # (as groom.py's short cuts).
        p0 = skull(d0); n0 = normal(d0)
        Lb = base_len(p0)
        run = max(Lb * 1.6, 14) * rng.uniform(0.85, 1.2) + 5
        # (Combed one way: neighbors' strands - their sheen - alike.)
        jit = rng.normal(0, 0.15)
        tile = rng.choice(cut['base_tiles'])
        W = cut['base_width'] * wide * rng.uniform(0.85, 1.15)
        d = d0 / np.linalg.norm(d0); path = []
        steps = 8
        for k in range(steps + 1):
            p = skull(d); n = normal(d)
            t = flow(p, n); c, s_ = math.cos(jit), math.sin(jit); b = np.cross(n, t)
            t = t * c + b * s_; b = np.cross(n, t)
            path.append((p, b))
            q = p + t * (run / steps); d = q - C; d /= np.linalg.norm(d)
        f0 = rng.uniform(0.3, 0.7); slope = rng.uniform(0.15, 0.35)
        verts = []
        for r in range(rows):
            s_ = r / (rows - 1); kk = s_ * steps; i0 = min(int(kk), steps - 1); f = kk - i0
            p = path[i0][0] * (1 - f) + path[i0 + 1][0] * f
            b = path[i0][1] * (1 - f) + path[i0 + 1][1] * f; b /= np.linalg.norm(b)
            h = Lb * min(1.1, f0 + s_ * slope)
            for a_ in range(across):
                u = a_ / (across - 1)
                q = p + b * (u - 0.5) * W
                dq = q - C; dq /= np.linalg.norm(dq)
                # (All of it its surface, as lit: no card darker than the
                # next - no patches.)
                verts.append([*dq, h, tile + u, 1 - s_, 0.8 + 0.1 * s_])
        return verts
    def lean_dir(p, n):
        # (The way it leans: forward (toward his brow), up, or every way.)
        t = flow(p, n)
        fwd = np.array([0, -0.35, 1.0]); fwd = fwd - n * (fwd @ n)
        if np.linalg.norm(fwd) > 1e-3:
            fwd /= np.linalg.norm(fwd)
        else:
            fwd = t
        if cut.get('fringe') and p[2] > 40:
            # (A fringe: over his brow, its points out over it - pulled
            # forward, a little up.)
            dn = np.array([0, -0.25, 1.0]); dn = dn - n * (dn @ n)
            k = sm(40, 110, p[2])
            fwd = fwd * (1 - k) + dn / max(np.linalg.norm(dn), 1e-6) * k
            fwd = fwd - n * (fwd @ n); fwd /= max(np.linalg.norm(fwd), 1e-6)
        if cut.get('splay'):
            # (Splayed: out from the middle of his head, round it.)
            out_ = np.array([p[0], min(0.0, p[1] - C[1]) * 0.3, p[2] - C[2]])
            out_ = out_ - n * (out_ @ n)
            if np.linalg.norm(out_) > 1e-3:
                fwd = out_ / np.linalg.norm(out_)
        if cut.get('ridge'):
            # (A faux hawk: its sides up toward its middle.)
            side = np.array([-np.sign(p[0]) if abs(p[0]) > 4 else 0.0, -0.2, 0.0])
            fwd = fwd * 0.6 + side * (0.8 + 1.2 * sm(cut['ridge'] * 0.3, cut['ridge'], abs(p[0])))
            fwd = fwd - n * (fwd @ n); fwd /= max(np.linalg.norm(fwd), 1e-6)
        ang = rng.normal(0, cut['mess'] * math.pi)
        b = np.cross(n, fwd)
        return fwd * math.cos(ang) + b * math.sin(ang)
    def spike_cards(d0, scale, wide, rows, across):
        p0 = skull(d0); n0 = normal(d0)
        Ls = (float(spike_len(p0)) * scale if scale > 0 else -scale) * rng.uniform(0.8, 1.15)
        lv = lean_dir(p0, n0)
        lean = cut['lean'] + (cut.get('frontLean', cut['lean']) - cut['lean']) * sm(60, 140, p0[2])
        if cut.get('ridge'):
            # (Its sides leaning in over its middle: a peak, a fin of it.)
            lean += 0.75 * sm(cut['ridge'] * 0.3, cut['ridge'] * 1.2, abs(p0[0]))
        lean = max(0.0, lean + rng.normal(0, 0.12))
        ax = n0 * math.cos(lean) + lv * math.sin(lean); ax /= np.linalg.norm(ax)
        if cut.get('frontBand'):
            # (Its front points standing up off his brow, whichever way his
            # scalp faces there - seen from in front, not end on.)
            k = sm(55, 95, p0[2])
            upf = np.array([rng.normal(0, 0.15), -1.0, 0.35]); upf /= np.linalg.norm(upf)
            ax = ax * (1 - k) + upf * k * 1.5; ax /= np.linalg.norm(ax)
        W = cut['width'] * wide * rng.uniform(0.85, 1.2) * (0.75 + 0.25 * min(1, Ls / 20))
        out = []
        # (A clump is round: its two cards each half of it round, front and
        # back - a cone of hair, seen from anywhere, even from above - its
        # point its picture's.)
        rot = rng.uniform(0, 2 * math.pi)
        e1 = np.cross(ax, lv); e1 /= max(np.linalg.norm(e1), 1e-6); e2 = np.cross(ax, e1)
        for k in range(2):
            tile = rng.choice(cut['tiles'])
            P, U, V, O = [], [], [], []
            for r in range(rows):
                s_ = r / (rows - 1)
                # (Rooted a little down in the short hair; bending over as
                # it goes - more, the more it leans.)
                c = p0 + ax * (s_ * Ls - 2.0) + lv * (s_ ** 2) * Ls * 0.15 * math.sin(lean)
                R = W / 2 * (1 - 0.45 * s_)
                for i in range(across):
                    u = i / (across - 1)
                    a_ = rot + k * math.pi + u * math.pi
                    P.append(c + (e1 * math.cos(a_) + e2 * math.sin(a_)) * R); U.append(tile + u); V.append(1 - s_); O.append(min(1.2, 0.3 + 0.8 * s_))
            out.append(to_card(np.array(P), None, U, np.array(U), V, O))
        return out
    def build_spiky(step, wide, rows, across):
        cards = []
        for i, d in enumerate(base_roots):
            if step > 1 and i % step:
                continue
            cards.append(flat_card(d, wide, rows, across))
        for roots, scale in ((spike_roots, 1.0), (spike_roots2, -cut.get('fill', (0, 0))[1])):
            for i, d in enumerate(roots):
                if step > 1 and i % step:
                    continue
                cards += spike_cards(d, scale, min(1.3, wide), rows, across)
        return dict(rows=rows, across=across, cards=cards)
    out = dict(cut=CUT, tiles=cut['atlas'], lods=[build_spiky(1, 1.0, cut['rows0'], 3), build_spiky(2, 1.35, 4, 2), build_spiky(4, 1.8, 3, 2)])
    for l in out['lods']:
        print('lod cards', len(l['cards']), 'tris', len(l['cards']) * (l['rows'] - 1) * (l['across'] - 1) * 2)
    json.dump(out, open(sys.argv[3], 'w'))
    sys.exit(0)

# (A part shaved in, from his hairline back over the top of his head to
# so far back - not out the back of it, where his hair closes over it: no
# roots so near it, the hair either side of it combed along it; its sides
# walls of his hair - see walls - its floor his skin, shaved: see
# hairCards.ts CARD_FILES `part`.)
def parted(p, wide=1.0):
    pt = cut.get('part')
    return (pt is not None and p[0] * np.sign(pt[0]) > abs(pt[0]) and abs(p[1] - pt[1]) < pt[2] * wide
            and p[2] > pt[3])
def poisson(space, pred=None):
    pts, roots = [], []
    for i in rng.permutation(len(cand)):
        d = cand[i]; p = skull(d)
        if (pred is not None and not pred(p)) or parted(p):
            continue
        if pts and np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < space:
            continue
        pts.append(p); roots.append(d)
    return roots

# LAYERS: each a set of roots of its own; a root's cards only where the cut
# is that thick there.
T_all = length(skull(cand))
K = int(max(1, math.ceil(T_all.max() / cut['layer'])))
layers = []
for k in range(K):
    outer = k == K - 1
    sp = cut['space'] * (1 if outer else cut['inner'])
    layers.append(poisson(sp))
print('layers', K, [len(l) for l in layers])

def up_of(p, n):
    # (Up his head, toward the middle of its top.)
    t = np.array([-p[0] * 0.004, -1.0, -p[2] * 0.004]); t = t - n * (t @ n)
    l = np.linalg.norm(t)
    return t / l if l > 1e-3 else flow(p, n)
def card(d0, h0f, h1f, runL, wide, rows, across, tile):
    """A card from its root's way d0, from h0f to h1f of the cut's length,
    run so far over the scalp."""
    p0 = skull(d0); n0 = normal(d0)
    jit = rng.uniform(-math.pi, math.pi) if rng.random() > cut['comb'] else rng.normal(0, 0.3)
    if cut.get('up'):
        jit = rng.normal(0, 0.35)
    pt = cut.get('part')
    if pt is not None and parted(p0, 4.0):
        # (Beside its part: along it, front to back - its edge straight.)
        jit = None
    W = cut['width'] * wide * rng.uniform(0.85, 1.15) * (0.55 if jit is None else 1.0)
    path = []; d = d0 / np.linalg.norm(d0)
    steps = 10
    for k in range(steps + 1):
        p = skull(d); n = normal(d)
        if jit is None:
            t = np.array([0, 0, -1.0]); t = t - n * (t @ n); t /= np.linalg.norm(t)
        else:
            t = flow(p, n) if not cut.get('up') else up_of(p, n)
            c, s = math.cos(jit), math.sin(jit)
            b = np.cross(n, t)
            t = t * c + b * s
        b = np.cross(n, t)
        path.append((p, b))
        q = p + t * (runL / steps)
        d = q - C; d /= np.linalg.norm(d)
    verts = []
    for r in range(rows):
        s = r / (rows - 1)
        kk = s * steps; i0 = min(int(kk), steps - 1); f = kk - i0
        p_a, b_a = path[i0]; p_b, b_b = path[i0 + 1]
        p = p_a * (1 - f) + p_b * f; b = b_a * (1 - f) + b_b * f; b /= np.linalg.norm(b)
        Ls = float(length(p))
        # (Its height: from h0f to h1f of the cut there, rising out of the
        # layer under it - steeply at first, then lying over.)
        e = 1 - (1 - s) ** 1.6
        hf = h0f + (h1f - h0f) * e
        h = Ls * hf
        for a in range(across):
            u = a / (across - 1)
            q = p + b * (u - 0.5) * W
            dq = q - C; dq /= np.linalg.norm(dq)
            hh = h + (1 - (2 * u - 1) ** 2) * min(3.0, W * 0.08, Ls * 0.2) * s
            # (Sculpted: packed so close its inside is as lit as its face - no
            # darker card showing in a gap, a flake of shade.)
            o_ = min(1.2, hh / max(Ls, 1))
            if cut.get('crisp'):
                o_ = max(o_, 0.88)
            verts.append([*dq, hh, (tile + u), 1 - s, o_])
    return verts

def crosses(verts):
    # (Any of it over its part.)
    pt = cut.get('part')
    if pt is None:
        return False
    v = np.array(verts)
    d = v[:, :3]
    P = C + d * (at(rs, d) + v[:, 3])[:, None]
    on = (P[:, 0] * np.sign(pt[0]) > abs(pt[0]) - 8) & (P[:, 2] > pt[3] - 8)
    if not on.any():
        return False
    # (Over it, or from one side of it to the other.)
    dy = P[on, 1] - pt[1]
    return bool(np.any(np.abs(dy) < pt[2]) or (dy.min() < 0 < dy.max()))
def build(scale_space, wide, rows, across):
    cards = []
    for k, roots in enumerate(layers):
        outer = k == K - 1
        for i, d in enumerate(roots):
            if scale_space > 1 and (i % scale_space):
                continue
            p0 = skull(d); T = float(length(p0))
            nk = max(1, math.ceil(T / cut['layer']))
            # (Only as many layers as it is thick there: its outer layer the
            # cut's surface, wherever it is.)
            # (Sculpted, its face shingled whole: only that - nothing seen
            # of what is under it.)
            if not outer and (k >= nk - 1 or cut.get('crisp')):
                continue
            kk = k if not outer else nk - 1
            h0 = kk / nk * 0.92 + rng.uniform(0, 0.06)
            h1 = min(1.06, (kk + 1) / nk + rng.uniform(0.0, 0.08))
            if cut.get('crisp'):
                h1 = min(1.0, (kk + 1) / nk + rng.uniform(-0.02, 0.0))
                if outer:
                    # (Its surface sculpted: its outer cards lying along it,
                    # shingled over each other - one even, matte face of
                    # coils, not cards standing out of it, each its own
                    # patch of light and shade.)
                    # (Each at a height of its own, so far under its face,
                    # rising a little root to tip as shingles do: no two
                    # at one depth, fighting over which is seen.)
                    dn = rng.uniform(1.0, 6.0)
                    h0 = max(0.4, 1 - dn / max(T, 1))
                    h1 = 1 + min(1.0, 3.0 - dn * 0.4) / max(T, 1)
            tile = rng.choice(cut['tiles'])
            # (Its face shingled whole: bigger cards, overlapping more.)
            big = 1.5 if outer and cut.get('crisp') else 1.0
            c_ = card(d, h0, h1, cut['run'] * big * rng.uniform(0.85, 1.15), wide * big, rows, across, tile)
            if crosses(c_):
                continue
            cards.append(c_)
            # (Its fuzz: some of its outer layer standing out of it, short,
            # past its shape.)
            if outer and rng.random() < cut['stand'][0]:
                tile = rng.choice(cut['tiles'])
                cards.append(card(d, 0.82, 1.0 + cut['stand'][1] + rng.uniform(0, 0.05), cut['run'] * 0.35, wide * 0.8, rows, across, tile))
    return dict(rows=rows, across=across, cards=cards)

out = dict(cut=CUT, tiles=cut['atlas'], lods=[build(1, 1.0, cut['rows0'], 3), build(2, 1.35, 4, 2), build(4, 1.8, 3, 2)])
for l in out['lods']:
    print('lod cards', len(l['cards']), 'tris', len(l['cards']) * (l['rows'] - 1) * (l['across'] - 1) * 2)
json.dump(out, open(sys.argv[3], 'w'))
