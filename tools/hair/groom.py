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
CUTS = {
    'curly': dict(top=34.0, side=11.0, nape=6.0, front=30.0, whorl=[8, -170, -70],
                  rise=0.95, run=0.85, width=26.0, space=12.0, tiles=[0, 1, 2], edge_tile=3),
}
cut = CUTS[CUT]
def length(p):
    # p: root point. Long on top, short round the sides, shorter to the nape.
    y = p[..., 1]; z = p[..., 2]
    back = sm(-20, -110, z)          # 1 at the back of his head
    low = cut['side'] + (cut['nape'] - cut['side']) * back * sm(-30, 90, y)
    top = cut['top'] + (cut['front'] - cut['top']) * sm(40, 120, z)
    return low + (top - low) * sm(-70, -160, y)

def flow(p, n):
    w = p - np.array(cut['whorl'], float)
    t = w - n * (w @ n)
    l = np.linalg.norm(t)
    return t / l if l > 1e-6 else np.cross(n, [1.0, 0, 0])

# ROOTS: Poisson disc over the scalp where hair grows.
rng = np.random.default_rng(7)
hairy = dens > 0.3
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
    if length(p) < 8 or np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < cut['space'] * 0.6:
        continue
    pts.append(p); roots2.append(d)
print('roots', len(roots), len(roots2))

ROWS, ACROSS = 5, 3
def card(d0, rank, wide=1.0, rows=ROWS, across=ACROSS):
    p0 = skull(d0); n0 = normal(d0)
    L = length(p0)
    run = max(L * cut['run'], 14) * rng.uniform(0.85, 1.2) + 5
    f0 = rng.uniform(0.25, 0.85) if rank > 0 else rng.uniform(0.0, 0.6)   # starts this far out (layers)
    slope = rng.uniform(0.3, 0.6)
    jit = rng.normal(0, 0.25 + 0.6 * sm(-80, -170, p0[1]))
    # (Round the whorl its hair goes every way, so it fills the middle of it.)
    if np.linalg.norm(p0 - np.array(cut['whorl'], float)) < 30:
        jit = rng.uniform(-math.pi, math.pi)
    W = cut['width'] * wide * rng.uniform(0.85, 1.15) * (0.8 + 0.2 * min(1, L / 25))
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
            hh = h + (1 - (2 * u - 1) ** 2) * min(3.0, W * 0.08) * s
            verts.append([*dq, hh, (tile + u), 1 - s, min(1.2, hh / max(Ls, 1))])
    return verts

def lod(scale_space, wide, rows, across):
    cards = []
    for i, d in enumerate(roots):
        if scale_space > 1 and (i % scale_space): continue
        cards.append(card(d, 0, wide, rows, across))
    for i, d in enumerate(roots2):
        if scale_space > 1 and (i % scale_space): continue
        cards.append(card(d, 1, wide, rows, across))
    return dict(rows=rows, across=across, cards=cards)

out = dict(cut=CUT, tiles=4, lods=[lod(1, 1.0, 4, ACROSS), lod(2, 1.35, 4, 2), lod(4, 1.8, 3, 2)])
for l in out['lods']:
    print('lod cards', len(l['cards']), 'tris', len(l['cards']) * (l['rows'] - 1) * (l['across'] - 1) * 2)
json.dump(out, open(sys.argv[3], 'w'))
