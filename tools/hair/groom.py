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
# Combed cuts (hair a few inches long, lying the way it is combed - side
# and middle parts, combed back, fringes, shags): one picture of locks,
# "lock" (lock_tiles.py: tiles 0-3 straight, 4-7 wavy), long strips lying
# along his scalp from the part out (`reach`, how far a card runs over the
# scalp; the length above how far out of his skull the hair stands, its
# mass), combed out from its part (`part`: a line over his head its hair
# goes out from either side of, and on round past its ends) and falling
# (`fall`, toward his feet) and back (`back`). Roots where the cut's own
# drawing grows hair (dens/<cut>.json).
LOCK = dict(layer2=12.0, rise=1.0, run=1.0, width=26.0, space=18.0, tiles=[0, 1, 2, 3], atlas=8, least=0.3,
            f0=(0.6, 0.85), f1=(0.3, 0.55), slope=(1.5, 2.5), jit=0.1, under=0.75, edgeRoot=18.0, pre=10.0, whorlFill=22.0, rows0=6, lock=True,
            fall=0.0, back=0.0, droop=0.12, partGap=3.0, chunk=0.0)
def lock(**k):
    return {**LOCK, **k}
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
    # (Side part over his left brow: the most of it swept across the top
    # and back, the little side down over his ear.)
    'parted': lock(partGap=0.0, lift=0.3, top=26.0, side=12.0, nape=8.0, front=32.0, whorl=[-38, -200, 80], part=[[-28, -185, 140], [-24, -215, -10]], sweep=0.5,
                   reach=dict(top=120, side=65, nape=50, front=110), back=0.35, fall=0.15),
    'middle-part': lock(partGap=1.5, top=22.0, side=13.0, nape=8.0, front=20.0, whorl=[0, -205, 80], part=[[0, -185, 140], [0, -218, -20]],
                        reach=dict(top=110, side=70, nape=45, front=95), back=0.1, fall=0.5),
    # (Combed straight back off his forehead.)
    'hair': lock(top=24.0, side=11.0, nape=7.0, front=32.0, whorl=[0, -120, 420], part=None,
                 reach=dict(top=100, side=55, nape=40, front=90), back=0.6, fall=0.05),
    # (A long fringe swept down across his brow from his crown.)
    'emo': lock(chunk=0.2, top=22.0, side=13.0, nape=9.0, front=14.0, whorl=[60, -205, -20], part=None,
                reach=dict(top=110, side=65, nape=50, front=110), back=0.0, fall=0.35, tiles=[0, 1, 2, 3]),
    'shortBangs': lock(chunk=0.2, top=18.0, side=11.0, nape=8.0, front=10.0, whorl=[8, -175, -70], part=None,
                       reach=dict(top=85, side=50, nape=40, front=70), back=0.0, fall=0.3, tiles=[4, 5, 6, 7], jit=0.2),
    # (Shags: tousled, down over his ears and his brow.)
    'shaggy1': lock(chunk=0.35, top=26.0, side=18.0, nape=12.0, front=18.0, whorl=[8, -175, -70], part=None,
                    reach=dict(top=100, side=85, nape=70, front=80), back=0.0, fall=0.5, tiles=[4, 5, 6, 7], jit=0.3),
    'shaggy2': lock(chunk=0.35, top=24.0, side=15.0, nape=11.0, front=14.0, whorl=[8, -175, -70], part=None,
                    reach=dict(top=95, side=70, nape=60, front=75), back=0.0, fall=0.45, tiles=[4, 5, 6, 7], jit=0.3),
    # (Messy: a textured top pushed up and forward every which way, short
    # round the sides.)
    'messy': lock(chunk=0.4, top=26.0, side=10.0, nape=7.0, front=24.0, whorl=[8, -175, -70], part=None,
                  reach=dict(top=85, side=50, nape=38, front=70), back=0.0, fall=0.05, tiles=[0, 4, 5, 1], jit=0.28,
                  f0=(0.6, 0.85), f1=(0.3, 0.55), slope=(1.5, 2.5)),
    # (Swept up off her brow and back, full and piecey on top, cut short to
    # her ears - a long pixie.)
    'female11': lock(chunk=0.35, top=34.0, side=14.0, nape=10.0, front=46.0, whorl=[0, -120, 420], part=None,
                     reach=dict(top=95, side=60, nape=45, front=90), back=0.55, fall=0.0, tiles=[0, 4, 5, 1], jit=0.28),
    # (Loose curls left long on top, the front of them down over his brow,
    # faded sides.)
    'curly-fringe': curly(top=46.0, side=9.0, nape=6.0, front=50.0, whorl=[0, -205, -45], fade=0.9, least=0.12, **CURLS, tiles=[0, 1, 2, 3],
                          run=1.15, slope=(0.3, 0.6), jit=1.0, width=30.0, space=13.0, crown=-150),
    # (Twists: each a lock on its own, longer than a sponge's, out every way.)
    'twists-fade': curly(top=60.0, side=9.0, nape=6.0, front=52.0, whorl=[0, -215, -10], fade=0.9, least=0.12, **CURLS, tiles=[8, 9, 10, 11],
                         run=0.45, f0=(0.0, 0.1), slope=(0.95, 1.1), width=17.0, space=14.0, cross=True, layer2=999),
    # (Slicked straight back, flat to his head, its strands all one way.)
    'slick-back': lock(top=15.0, side=9.0, nape=7.0, front=18.0, whorl=[0, -120, 420], part=None,
                       reach=dict(top=130, side=80, nape=45, front=130), back=0.9, fall=0.05, jit=0.04, droop=0.05),
    # (Swept up off his brow and back, high in front, faded sides.)
    'quiff': lock(chunk=0.2, top=36.0, side=6.0, nape=5.0, front=66.0, whorl=[-60, -120, 420], part=None, fade=0.9, least=0.12,
                  reach=dict(top=100, side=35, nape=30, front=105), back=0.55, fall=0.0, jit=0.12),
    # (Combed all over to one side from a part shaved in low on the other,
    # faded sides.)
    'comb-over': lock(partGap=5.0, lift=0.45, top=26.0, side=7.0, nape=5.0, front=36.0, whorl=[-75, -170, 60], part=[[-74, -120, 120], [-80, -170, -40]],
                      sweep=0.6, fade=0.9, least=0.12, reach=dict(top=125, side=40, nape=30, front=120), back=0.3, fall=0.0),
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
    l = length0(p) * thin(p)
    if cut.get('lift') and cut.get('part'):
        # (Its big side fuller, swept up off the part.)
        l = l * (1 + cut['lift'] * sm(cut['part'][0][0], cut['part'][0][0] + 60, p[..., 0]) * sm(-100, -170, p[..., 1]))
    return l

def length0(p):
    # p: root point. Long on top, short round the sides, shorter to the nape.
    y = p[..., 1]; z = p[..., 2]
    back = sm(-20, -110, z)          # 1 at the back of his head
    low = cut['side'] + (cut['nape'] - cut['side']) * back * sm(-30, 90, y)
    top = cut['top'] + (cut['front'] - cut['top']) * sm(40, 120, z)
    # (Its top so long from so high: rounder, the higher.)
    return low + (top - low) * sm(-70, cut.get('crown', -160), y)

def reach(p):
    # (How far a card runs over his scalp - a combed cut's.)
    R = cut['reach']; y = p[..., 1]; z = p[..., 2]
    back = sm(-20, -110, z)
    low = R['side'] + (R['nape'] - R['side']) * back * sm(-30, 90, y)
    top = R['top'] + (R['front'] - R['top']) * sm(40, 120, z)
    return low + (top - low) * sm(-70, -160, y)

def flow(p, n):
    if cut.get('lock'):
        # (Out from its part, or its whorl; then falling and back.)
        if cut.get('part'):
            a, b = (np.array(v, float) for v in cut['part'])
            t = np.clip((p - a) @ (b - a) / ((b - a) @ (b - a)), 0, 1)
            w = p - (a + t * (b - a))
        else:
            w = p - np.array(cut['whorl'], float)
        w = w / (np.linalg.norm(w) + 1e-6) + np.array([0.0, cut['fall'], -cut['back']])
        if cut.get('sweep') and cut.get('part') and p[0] > cut['part'][0][0]:
            # (Its big side swept on across his head.)
            w = w + np.array([cut['sweep'], 0.0, 0.0])
        t = w - n * (w @ n)
        l = np.linalg.norm(t)
        return t / l if l > 1e-6 else np.cross(n, [1.0, 0, 0])
    w = p - np.array(cut['whorl'], float)
    t = w - n * (w @ n)
    l = np.linalg.norm(t)
    return t / l if l > 1e-6 else np.cross(n, [1.0, 0, 0])

# ROOTS: Poisson disc over the scalp where hair grows.
rng = np.random.default_rng(7)
hairy = dens > cut.get('least', 0.3)
if cut.get('part'):
    # (Its part a clean line: no hair rooted right on it.)
    _a, _b = (np.array(v, float) for v in cut['part'])
    _P = skull(dirs)
    _t = np.clip((_P - _a) @ (_b - _a) / ((_b - _a) @ (_b - _a)), 0, 1)
    _d = np.linalg.norm(_P - (_a + _t[:, None] * (_b - _a)), axis=1)
    hairy &= _d > cut['partGap']
cand = dirs[hairy]
# (A combed cut's cards rooted near its edges - its hairline, its part -
# start down at his scalp, not floating over it: no trench under them.)
_edgeP = skull(dirs[dens <= cut.get('least', 0.3)]) if cut.get('lock') else None
def edge_near(p):
    # (How far to its hairline; and to its part.)
    d = np.min(np.linalg.norm(_edgeP - p, axis=1)) if _edgeP is not None and len(_edgeP) else 1e9
    dp = 1e9
    if cut.get('part'):
        a, b = (np.array(v, float) for v in cut['part'])
        t = np.clip((p - a) @ (b - a) / ((b - a) @ (b - a)), 0, 1)
        dp = np.linalg.norm(p - (a + t * (b - a)))
    return d, dp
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
    run = (reach(p0) * rng.uniform(0.75, 1.1) if cut.get('lock') else
           (max(L * cut['run'], 14 * tk) * rng.uniform(0.85, 1.2) + 5) * tk)
    f0 = rng.uniform(*cut.get('f1', (0.25, 0.85))) if rank > 0 else rng.uniform(*cut.get('f0', (0.0, 0.6)))   # starts this far out (layers)
    slope = rng.uniform(*cut.get('slope', (0.3, 0.6)))
    if cut.get('lock'):
        de, dp = edge_near(p0)
        k = sm(0, cut['edgeRoot'], de)
        # (At its part half way out already: it parts in a thin line.)
        kp = sm(0, cut['edgeRoot'], dp)
        f0 = f0 * k * (0.55 + 0.45 * kp) if de < cut['edgeRoot'] else f0 * (0.55 + 0.45 * kp)
        slope = slope * k + max(6.0, run / 8.0) * (1 - k)
    jit = rng.normal(0, (0.25 + 0.6 * sm(-80, -170, p0[1])) * cut.get('jit', 1.0))
    # (Round the whorl its hair goes every way, so it fills the middle of it.)
    if np.linalg.norm(p0 - np.array(cut['whorl'], float)) < (18 if cut.get('lock') and not cut.get('part') else 30 if not cut.get('lock') else -1):
        jit = rng.uniform(-math.pi, math.pi)
    chunk = 1 + cut.get('chunk', 0) * rng.uniform(-0.5, 1.0) if cut.get('lock') else 1
    # (Crossed: so turned, the two cards of one lock standing up.)
    if turn is not None:
        jit = turn
    W = cut['width'] * wide * rng.uniform(0.85, 1.15) * (0.8 + 0.2 * min(1, L / 25)) * (0.4 + 0.6 * tk)
    # walk along the flow over the scalp
    path = []; d = d0 / np.linalg.norm(d0)
    if cut.get('pre'):
        # (Started a little back of its root, under the hair there: no
        # gap between the roots, at its part, round its whorl.)
        t0 = flow(p0, n0)
        d = p0 - t0 * cut['pre'] - C; d /= np.linalg.norm(d)
        run += cut['pre']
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
        Ls = length(p) * chunk
        h = Ls * min(1.1, f0 + s * slope)
        if cut.get('lock'):
            # (Lying out along it at the outside of the cut, its ends down
            # a little toward his head.)
            h = Ls * min(1.0, f0 + s * slope) * (1 - cut['droop'] * sm(0.6, 1.0, s)) * (cut['under'] if rank > 0 else 1.0)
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
