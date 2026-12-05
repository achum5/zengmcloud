# Lay hair cards on the reference skull (faces.js units: x across, y down, z forward).
# usage: python groom.py dump.json cut out.json
import sys, json, math
import numpy as np

D = json.load(open(sys.argv[1]))['scalp'][0]  # tools/hair/ref-scalp.json
CUT = sys.argv[2]
C = np.array(D['C'])
dirs = np.array(D['dirs']).reshape(-1, 3)
rs = np.array(D['rs']); dens = np.array(D['dens'])
ear = D['ear']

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
    a = np.cross(d, [0.0, 1.0, 0.0]);
    if np.linalg.norm(a) < 1e-3: a = np.cross(d, [1.0, 0, 0])
    a /= np.linalg.norm(a); b = np.cross(d, a)
    pa = skull(d + a * e) - skull(d - a * e); pb = skull(d + b * e) - skull(d - b * e)
    n = np.cross(pa, pb); n /= np.linalg.norm(n)
    return n if n @ d > 0 else -n

def sm(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1); return t * t * (3 - 2 * t)

# THE CUT: how long at each point of the scalp (its outer shape), how it is combed.
# (Short cuts share one picture of short hair - short_tiles.py: tiles 0-3
# straight, 4-7 coiled; the game takes the coiled half for a man whose hair
# coils - see hairCards.ts. Their roots where the cut's own drawing grows
# hair - dens-short.json, its scalp as scalpOf has it for the same head -
# down to so little of it: down a fade.)
SHORT = dict(layer2=0, rise=0.9, run=0.8, width=24.0, space=11.0, tiles=[0, 1, 2, 3], atlas=8, least=0.12,
             f0=(0.35, 0.75), f1=(0.55, 0.95), slope=(0.12, 0.3), jit=0.35, whorlFill=40.0, rows0=3)
def short(**k):
    return {**SHORT, **k}
CURLY = dict(whorl=[8, -170, -70], rise=0.95, run=0.85, width=26.0, space=12.0, tiles=[0, 1, 2], atlas=4, fadeRun=True, crown=-190)
def curly(**k):
    return {**CURLY, **k}
# (Their own locks - loose ringlets, tight coils, twists, a picked-out
# blowout - four tiles each in one picture, curls: curl_tiles.py STYLES.)
CURLS = dict(atlas=16)
CUTS = {
    'curly': dict(top=34.0, side=11.0, nape=6.0, front=30.0, whorl=[8, -170, -70],
                  rise=0.95, run=0.85, width=26.0, space=12.0, tiles=[0, 1, 2], edge_tile=3),
    # (Curly cuts laid with curly's picture - its locks; atlas: their roots
    # where their own drawing grows hair, dens/<cut>.json. Faded: shorter
    # and fewer down the fade, as the short ones.)
    'curly2': curly(top=66.0, side=34.0, nape=30.0, front=60.0, width=30.0, space=13.0, **CURLS, tiles=[0, 1, 2, 3],
                    run=1.1, slope=(0.2, 0.45), jit=1.6, crown=-140),
    'curly3': curly(top=34.0, side=14.0, nape=9.0, front=30.0, width=25.0, space=12.5, jit=0.5, **CURLS, tiles=[4, 5, 6, 7],
                    crown=-175),
    'curlyFade1': curly(top=36.0, side=9.0, nape=6.0, front=32.0, fade=0.9, least=0.12),
    'curlyFade2': curly(top=40.0, side=9.0, nape=6.0, front=36.0, fade=0.9, least=0.12, **CURLS, tiles=[8, 9, 10, 11],
                        run=0.3, f0=(0.0, 0.1), slope=(0.95, 1.1), width=13.0, space=12.0, cross=True, layer2=999),
    'blowoutFade': curly(top=86.0, side=9.0, nape=6.0, front=76.0, fade=0.9, least=0.12, **CURLS, tiles=[12, 13, 14, 15],
                         run=0.7, slope=(0.5, 0.8), jit=1.6, whorl=[0, -215, 0]),
    'short': short(top=7.5, side=5.5, nape=3.5, front=7.0, whorl=[8, -175, -75]),
    'short2': short(top=15.0, side=7.0, nape=4.5, front=13.0, whorl=[14, -175, -80]),
    'short3': short(top=5.0, side=4.0, nape=3.0, front=5.0, whorl=[4, -170, -85], run=0.9),
    'crop': short(top=17.0, side=6.0, nape=4.0, front=14.0, whorl=[6, -180, -85]),
    'crop-fade': short(top=15.0, side=5.0, nape=3.5, front=12.0, whorl=[6, -180, -85], fade=0.9),
    'crop-fade2': short(top=11.0, side=4.5, nape=3.5, front=9.0, whorl=[6, -178, -80], fade=0.9),
    'short-fade': short(top=4.0, side=3.5, nape=3.0, front=3.5, whorl=[4, -172, -80], run=1.0, fade=0.9),
    'short-fade-2': short(top=4.0, side=3.5, nape=3.0, front=3.5, whorl=[4, -172, -80], run=1.0, fade=0.9),
    'short-bald': short(top=4.5, side=4.5, nape=3.5, front=4.5, whorl=[4, -172, -80], run=1.0, fade=0.9),
}
cut = CUTS[CUT]
import os
_here = os.path.dirname(os.path.abspath(__file__))
_dens = os.path.join(_here, 'dens-short.json')
_one = os.path.join(_here, 'dens', CUT + '.json')
if os.path.exists(_one):
    # (Its own drawing's, on its own: dens/<cut>.json.)
    dens = np.array(json.load(open(_one)))
elif cut.get('atlas') and os.path.exists(_dens):
    _own = json.load(open(_dens)).get(CUT)
    if _own:
        dens = np.array(_own)
def thin(p):
    # (Down a fade, shorter as it thins: as long as its drawing grows so
    # much of it there - dens, the cut's own; all of it from so much.)
    if not cut.get('fade'):
        return 1.0
    d = p - C
    k = np.clip(at(dens, d) / cut['fade'], 0, 1)
    return 0.12 + 0.88 * k ** 0.8

def length(p):
    return length0(p) * thin(p)

def length0(p):
    # p: root point. Long on top, short round the sides, shorter to the nape.
    y = p[..., 1]; z = p[..., 2]
    back = sm(-20, -110, z)          # 1 at the back of his head
    low = cut['side'] + (cut['nape'] - cut['side']) * back * sm(-30, 90, y)
    top = cut['top'] + (cut['front'] - cut['top']) * sm(40, 120, z)
    # (Its top so long from so high: rounder, the higher.)
    return low + (top - low) * sm(-70, cut.get('crown', -160), y)

def flow(p, n):
    w = p - np.array(cut['whorl'], float)
    t = w - n * (w @ n)
    l = np.linalg.norm(t)
    return t / l if l > 1e-6 else np.cross(n, [1.0, 0, 0])

# ROOTS: Poisson disc over the scalp where hair grows.
rng = np.random.default_rng(7)
hairy = dens > cut.get('least', 0.3)
cand = dirs[hairy]
order = rng.permutation(len(cand))
roots = []
pts = []
for i in order:
    d = cand[i]
    p = skull(d)
    if pts and np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < cut['space'] * (1 if p[1] < -60 else 0.85):
        continue
    pts.append(p); roots.append(d)
# extra fill between (jittered second pass at the same spacing gives a looser second layer)
roots2 = []
for i in rng.permutation(len(cand)):
    d = cand[i]; p = skull(d)
    if length(p) < cut.get('layer2', 8) or np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < cut['space'] * 0.6:
        continue
    pts.append(p); roots2.append(d)
# (Round its whorl, where its hair goes every way, more of it: no gaps.)
if cut.get('whorlFill'):
    wh = np.array(cut['whorl'], float)
    for i in rng.permutation(len(cand)):
        d = cand[i]; p = skull(d)
        if np.linalg.norm(p - wh) > cut['whorlFill'] or np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < cut['space'] * 0.45:
            continue
        pts.append(p); roots2.append(d)
print('roots', len(roots), len(roots2))

ROWS, ACROSS = 5, 3
def card(d0, rank, wide=1.0, rows=ROWS, across=ACROSS, turn=None):
    p0 = skull(d0); n0 = normal(d0)
    L = length(p0)
    # (Down a fade, shorter: as long as it is there - not hanging down over
    # the fade from the longer hair above it, its ends a line.)
    tk = thin(p0) if cut.get('fadeRun') else 1.0
    run = (max(L * cut['run'], 14 * tk) * rng.uniform(0.85, 1.2) + 5) * tk
    f0 = rng.uniform(*cut.get('f1', (0.25, 0.85))) if rank > 0 else rng.uniform(*cut.get('f0', (0.0, 0.6)))   # starts this far out (layers)
    slope = rng.uniform(*cut.get('slope', (0.3, 0.6)))
    jit = rng.normal(0, (0.25 + 0.6 * sm(-80, -170, p0[1])) * cut.get('jit', 1.0))
    # (Round the whorl its hair goes every way, so it fills the middle of it.)
    if np.linalg.norm(p0 - np.array(cut['whorl'], float)) < 30:
        jit = rng.uniform(-math.pi, math.pi)
    # (Crossed: so turned, the two cards of one lock standing up.)
    if turn is not None:
        jit = turn
    W = cut['width'] * wide * rng.uniform(0.85, 1.15) * (0.8 + 0.2 * min(1, L / 25)) * (0.4 + 0.6 * tk)
    # walk along the flow over the scalp
    path = []; d = d0 / np.linalg.norm(d0)
    steps = 12
    for k in range(steps + 1):
        p = skull(d); n = normal(d)
        t = flow(p, n)
        c, s = math.cos(jit), math.sin(jit)
        b = np.cross(n, t)
        t = t * c + b * s; b = np.cross(n, t)
        path.append((d.copy(), p, n, t, b))
        # step on the scalp
        q = p + t * (run / steps)
        d = q - C; d /= np.linalg.norm(d)
    verts = []
    tile = rng.choice(cut['tiles'])
    for r in range(rows):
        s = r / (rows - 1)
        k = s * steps; i0 = min(int(k), steps - 1); f = k - i0
        d_a, p_a, n_a, t_a, b_a = path[i0]; d_b, p_b, n_b, t_b, b_b = path[i0 + 1]
        p = p_a * (1 - f) + p_b * f; b = b_a * (1 - f) + b_b * f; b /= np.linalg.norm(b)
        # height: from f0 of the cut out to the cut (a little past it, its ends)
        Ls = length(p)
        h = Ls * min(1.1, f0 + s * slope)
        for a in range(across):
            u = a / (across - 1)
            q = p + b * (u - 0.5) * W
            dq = q - C; dq /= np.linalg.norm(dq)
            # the card bends a little: its middle further out than its edges
            hh = h + (1 - (2 * u - 1) ** 2) * min(3.0, W * 0.08, Ls * 0.2) * s
            verts.append([*dq, hh, (tile + u), 1 - s, min(1.2, hh / max(Ls, 1))])
    return verts

def lod(scale_space, wide, rows, across):
    cards = []
    for i, d in enumerate(roots):
        if scale_space > 1 and (i % scale_space): continue
        if cut.get('cross'):
            # (Each a lock on its own standing up off his scalp - a twist:
            # two cards across each other, seen from any side.)
            j = rng.uniform(-0.4, 0.4)
            cards.append(card(d, 0, wide, rows, across, turn=j))
            cards.append(card(d, 0, wide, rows, across, turn=j + math.pi / 2))
            continue
        cards.append(card(d, 0, wide, rows, across))
    for i, d in enumerate(roots2):
        if scale_space > 1 and (i % scale_space): continue
        cards.append(card(d, 1, wide, rows, across))
    return dict(rows=rows, across=across, cards=cards)

out = dict(cut=CUT, tiles=cut.get('atlas', 4), lods=[lod(1, 1.0, cut.get('rows0', 4), ACROSS), lod(2, 1.35, 4, 2), lod(4, 1.8, 3, 2)])
for l in out['lods']:
    print('lod cards', len(l['cards']), 'tris', len(l['cards']) * (l['rows'] - 1) * (l['across'] - 1) * 2)
json.dump(out, open(sys.argv[3], 'w'))
