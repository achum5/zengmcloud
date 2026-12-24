# LONG HAIR as hair cards: each card a lock from its root over his scalp the
# way it is combed, off his head where it turns under, then hanging - falling
# as a lock of hair does (stiff at first, then straight down), kept off his
# head, his face, his neck and his shoulders (resting on them, sliding down
# his back or over the front of his shoulder) - to where it is cut.
# usage: python groom_long.py ref-scalp.json <cut> out.json
# (faces.js units: x across, y down, z forward; the middle of his face 0.)
#
# Each cut worked out for what its drawing stands for as a real hairstyle
# (not its outline taken literally) - see CUTS: how long (`to`, its ends
# at his back; `front`, how much longer or shorter at his face), how full
# (`vol`, how far off his head it stands; `flare`, how much wider it gets as
# it falls), its ends (`flip` out, or under; `ragged`), waves or curls, a
# fringe, a part, tucked behind his ears or framing his face, over one
# shoulder, pulled back into a ponytail.
import sys, json, math
import numpy as np

D = json.load(open(sys.argv[1]))['scalp'][0]
CUT = sys.argv[2]
C = np.array(D['C'])
dirs = np.array(D['dirs']).reshape(-1, 3)
rs = np.array(D['rs'])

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
    return v / (np.linalg.norm(v) + 1e-9)
def azim(p):
    # degrees round from straight ahead of his face (0) to behind him (180)
    return math.degrees(math.atan2(abs(p[0]), p[2] - C[2]))

# HIS BODY, as far as his hair cares: his neck, leaning back as it goes
# down; his shoulders and back, a rounded box under it. Its numbers (and the
# cuts' lengths below his chin) are as first laid on the court's old build,
# his head 0.084 of his height (OLD); `on_body` takes them onto the body
# the game draws now (NOW: poses.ts ATHLETE `head` and `neck`, read from the
# code; GIRTH): a smaller head on the same body, so in
# these units his neck and shoulders bigger and further down. Groom the long
# cuts again (and bump their CARD_FILES `v`) when those change.
import os, re
SRC = os.path.join(os.path.dirname(os.path.abspath(__file__)), '../../src/ui/views/LiveGame/court3d')
def _num(f, pat):
    return float(re.search(pat, open(os.path.join(SRC, f)).read(), re.S).group(1))
_ATH = r'export const ATHLETE: Proportions = \{.*?\n\t%s: ([0-9.]+),'
_NOW_HEAD = _num('poses.ts', _ATH % 'head')
_NOW_NECK = _num('poses.ts', _ATH % 'neck')
OLD = dict(head=0.084, neck=0.056)
NOW = dict(head=_NOW_HEAD, neck=_NOW_NECK)
# (His neck now so many times as thick as the old build's.)
GIRTH = 0.92
UNIT = 400.0 / 2.45  # (units a head radius: crown to chin 400, 2.45 of them)
JOINT = 0.15 * UNIT  # (his head's joint so far under its middle)
GROW = OLD['head'] / NOW['head']
def on_body(y):
    # (How far down him a point of his body is: below his chin, the same
    # way down his body, not his head - his chin and up, as it is.)
    hR = (y - JOINT) / UNIT * OLD['head'] - (OLD['neck'] + OLD['head'])
    b = JOINT + UNIT * (hR + NOW['neck'] + NOW['head']) / NOW['head']
    return y + (b - y) * sm(230.0, 300.0, y)
NECK = dict(top=np.array([0.0, 57.0, -10.0]), r=85.0 * GROW * GIRTH, lean=0.25)
TORSO = dict(c=np.array([0.0, on_body(640.0), -40.0 * GROW]), r=np.array([370.0, 310.0, 160.0]) * GROW, p=2.6)
def neck_push(q, pad):
    ax = np.array([0.0, math.cos(NECK['lean']), -math.sin(NECK['lean'])])
    v = q - NECK['top']; t = v @ ax
    if t < -40: return q, False
    rad = v - ax * t; l = np.linalg.norm(rad)
    if l >= NECK['r'] + pad: return q, False
    return NECK['top'] + ax * t + rad / (l + 1e-9) * (NECK['r'] + pad), True
def torso_f(q):
    d = np.abs(q - TORSO['c']) / TORSO['r']
    return (d ** TORSO['p']).sum() ** (1 / TORSO['p'])
def torso_push(q, pad):
    # (Out to its surface, `pad` off it: along its gradient, a few steps.)
    hit = False
    for _ in range(6):
        f = torso_f(q)
        scale = 1 + pad / TORSO['r'].min()
        if f >= scale: break
        e = 1.0
        g = np.array([(torso_f(q + np.eye(3)[i] * e) - torso_f(q - np.eye(3)[i] * e)) / (2 * e) for i in range(3)])
        q = q + unit(g) * (scale - f) / (np.linalg.norm(g) + 1e-9)
        hit = True
    return q, hit
def torso_normal(q):
    e = 1.0
    return unit(np.array([(torso_f(q + np.eye(3)[i] * e) - torso_f(q - np.eye(3)[i] * e)) / (2 * e) for i in range(3)]))

# WHERE HAIR GROWS: his own hairline (a woman's or long-haired man's,
# whatever the drawing paints down over his face): up over his brow, down
# at his temples, in front of his ear to his sideburn, his nape.
HAIRLINE = [(0, -88), (20, -84), (35, -52), (50, -12), (65, 6), (80, 28), (100, 30), (110, 30), (160, 150), (180, 150)]
def hairline(az):
    xs, ys = zip(*HAIRLINE)
    return float(np.interp(az, xs, ys))

# THE CUTS. Lengths are y of the ends (his chin 200, his shoulders ~350-450
# as laid on the old build: see on_body).
BASE = dict(top=14.0, side=10.0, vol=12.0, flare=0.08, to=420.0, front=0.0, ragged=14.0, flip=0.0, wave=(0.0, 90.0), curl=0.0,
            frame=62.0, tuck=False, over=0.0, tail=None, fringe=None, part=None, whorl=[0, -205, 80],
            sweep=0.0, fall=0.45, back=0.0, space=19.0, width=34.0, widen=1.5, tiles=[0, 1, 2, 3], rows=(16, 9, 6),
            under=0.55, lean=0.0, nape=75.0, stiff=0.7, partGap=3.0, swoop=None, lockover=None, ends=(60, 170))
MID = [[0, -185, 140], [0, -218, -20]]
# (Right from his hairline: the hair in front of it goes off to its side too,
# along his brow - not straight down it, out from where the part begins.)
FRONT = [[0, -80, 196], [0, -120, 188], [0, -160, 164], [0, -195, 110], [0, -218, -20], [0, -205, -90]]
def side(x):
    return [[x, -185, 140], [x * 0.85, -215, -10]]
def cut_(**k):
    return {**BASE, **k}
CUTS = {
    # (Men's shoulder-length "flow": a middle part, the front swept back
    # off his face to the sides as curtains, full, its ends flipping out
    # just at his shoulders.)
    'longHair': cut_(to=345, front=-40, vol=16, flare=0.12, flip=10, part=MID, fall=0.35, back=0.25, ragged=18, frame=70,
                     wave=(5.0, 110.0), over=0.15, top=16),
    # (Long ringlets under a blunt fringe: curls from his ears down, the
    # whole of it wider the further down - a triangle of curls.)
    'female1': cut_(to=455, front=-20, vol=14, flare=0.3, curl=17.0, wave=(0.0, 62.0), width=24.0, widen=1.0, part=None, whorl=[0, -150, -60],
                    fringe=dict(y=-46, az=42, w=1.0), tiles=[4, 5, 6, 7], over=0.45, ragged=24, frame=58, rows=(22, 12, 7)),
    # (Long, big soft waves from a side part, full and wide.)
    'female2': cut_(to=470, front=-10, vol=18, flare=0.22, wave=(20.0, 105.0), part=side(-30), sweep=0.35, tiles=[0, 1, 2, 3],
                    over=0.5, ragged=20, frame=60, top=16, rows=(18, 10, 6)),
    # (Slicked back tight into a high ponytail at his crown, hanging down
    # behind his head.)
    'female3': cut_(nape=140.0, to=330, vol=4, top=8, side=6, part=None, whorl=[0, -120, 420], back=0.9, fall=0.0,
                    tail=dict(at=[0.0, -190.0, -95.0], r=56.0, to=330.0), ragged=16, flare=0.05, frame=95),
    # (A long bob just above his shoulders, a deep side part, its front
    # swept up and across his brow in a big soft swoop; its ends turned under.)
    'female4': cut_(to=305, front=-8, vol=15, flare=0.06, flip=-12, part=side(-36), sweep=0.6, fall=0.3, ragged=8,
                    swoop=dict(h=30.0, y=-70.0), frame=66, over=0.2, top=18),
    # (Shoulder-length waves, a soft side part, the ends flipping out on
    # his shoulders.)
    'female5': cut_(to=380, front=-14, vol=16, flare=0.18, wave=(15.0, 120.0), flip=14, part=side(22), tiles=[0, 1, 2, 3],
                    over=0.35, ragged=16, frame=64, rows=(18, 10, 6)),
    # (A rounded bob to his jaw, a full fringe parted a little in the
    # middle, its ends turned under.)
    'female6': cut_(to=212, front=-4, vol=20, flare=0.0, flip=-14, part=None, whorl=[0, -160, -70],
                    fringe=dict(y=-50, az=40, w=1.0, split=10.0), ragged=6, frame=60, top=18, side=16, rows=(12, 8, 5)),
    # (Very long and straight, a heavy blunt fringe, the front of it over
    # his shoulders down his chest; its ends one straight line.)
    'female7': cut_(to=530, front=0, vol=8, flare=0.03, part=None, whorl=[0, -150, -60], fringe=dict(y=-42, az=46, w=1.0),
                    over=0.65, ragged=5, frame=56, stiff=0.6),
    # (Long and straight from a middle part, sleek, tucked behind his ears,
    # down his back.)
    'female9': cut_(to=480, front=-30, vol=7, flare=0.03, part=MID, fall=0.3, back=0.2, tuck=True, over=0.15, ragged=12,
                    frame=96, top=10, side=8),
    # (Long, from a deep side part, its top swept over and all of it down
    # over one shoulder in front.)
    'female10': cut_(to=500, front=10, vol=12, flare=0.1, part=side(-40), sweep=0.9, fall=0.25, over={1: 1.6, -1: -0.8}, lean=0.45,
                     wave=(7.0, 120.0), ragged=18, frame=60, swoop=dict(h=26.0, y=-60.0), top=16),
    # (A mullet: short over his brow, tapering down round his ears, long
    # behind.)
    'mullet': cut_(to=262, front=-268, ends=(98, 160), vol=9, top=20, side=8, flare=0.03, flip=8, part=None, whorl=[8, -180, -60], fall=0.35,
                   fringe=dict(y=-70, az=40, w=1.0, ragged=13.0), tiles=[4, 5, 6, 7], wave=(5.0, 110.0), ragged=24, frame=84, over=-0.3, byHang=True),
    # (Long ringlets down to his shoulders, a middle part, full: each a rope of
    # curl - see ropes.py `curl`.)
    'long-curls': cut_(to=205, front=-10, vol=42, flare=0.1, wave=(11.0, 120.0), loose=True, part=FRONT, fall=0.35, back=0.1,
                       over=0.45, ragged=34, frame=58, top=40, side=38, space=22.5, stiff=0.75, ropes=dict(r=18.5, curl=True)),
    # (All of it combed up tight to a bun on top of his head.)
    'man-bun': cut_(nape=140.0, to=330, vol=5, top=9, side=7, part=None, whorl=[0, -120, 420], back=0.0, fall=0.0,
                    tail=dict(at=[0.0, -222.0, -34.0], bun=33.0), frame=95),
    # (LOCS AND BRAIDS HANGING: `ropes`, each root a rope of cards falling
    # as a lock of hair does - so thick (`r`), a loc or a braid (`plait`) -
    # laid with the "knots" picture, see ropes.py.)
    'locs-long': cut_(to=300, front=-20, vol=14, top=13, flare=0.08, part=FRONT, fall=0.35, back=0.1, over=0.5, ragged=38, frame=64,
                      wave=(4.5, 120.0), loose=True, space=29.5, stiff=0.6, ropes=dict(r=10.2)),
    'braids-long': cut_(to=350, front=-10, vol=10, top=9, flare=0.06, part=FRONT, fall=0.35, back=0.1, over=0.5, ragged=16, frame=64,
                        space=29.5, stiff=0.55, ropes=dict(r=8.3, plait=True)),
    # (Down to his ears and just over his brow, out from his crown, each its
    # own way and its own length.)
    'locs-short': cut_(to=80, front=-36, vol=15, top=15, flare=0.1, part=None, whorl=[-14, -205, -30], fall=0.4, ragged=46, frame=60,
                       wave=(5.0, 90.0), loose=True,
                       fringe=dict(y=-66, az=44, w=1.0, ragged=34.0), space=28.5, stiff=0.65, ropes=dict(r=11.6)),
    # (The ends of cornrows hanging behind his neck, one braid to a row -
    # laid as cornrows are, to go in one mesh with them.)
    'cornrow-tails': cut_(to=196, front=99, nape=112.0, vol=6, top=6, side=6, flare=0.0, part=None, whorl=[0, -120, 420], fall=0.8, back=0.0, over=0.4,
                          ragged=22, frame=120, behind=(-14.0, 118.0, 26.0), space=25.0, stiff=0.6, ropes=dict(r=7.6, plait=True, laid=[(4, 5), (4, 3), (4, 2)])),
    # (On top only, thrown forward and to one side over the fade.)
    'locs-fade': cut_(to=-84, front=56, ends=(20, 110), vol=17, top=16, flare=0.1, part=None, whorl=[-80, -200, -40], fall=0.2, ragged=34, wave=(5.0, 80.0), loose=True, frame=50,
                      fringe=dict(y=-72, az=36, w=1.0, ragged=34.0), above=-112.0, space=25.0, stiff=0.65, ropes=dict(r=11.0)),
    'female12': cut_(to=245, front=48, vol=12, flare=0.04, flip=-8, part=side(-18), sweep=0.5, ragged=6, frame=58,
                     lockover=dict(x=26.0, y=40.0), top=14, rows=(14, 8, 5)),
}
cut = CUTS[CUT]

# ROOTS: Poisson disc over his scalp inside his hairline (his part a clean
# line: none right on it).
rng = np.random.default_rng(11)
S = skull(dirs)
AZ = np.degrees(np.arctan2(np.abs(S[:, 0]), S[:, 2] - C[2]))
HL = np.interp(AZ, *zip(*HAIRLINE))
# (Down his nape behind his ears, a little lower.)
hairy = (S[:, 1] < HL) & (S[:, 1] < 30 + (cut['nape'] - 30) * np.clip((AZ - 110) / 50, 0, 1))
if cut.get('behind'):
    # (Along his nape only, where his rows end: from so high, so far round, to so low.)
    lo, round_, hi = cut['behind']
    hairy &= (S[:, 1] > lo) & (S[:, 1] < hi) & (AZ > round_)
if cut.get('above') is not None:
    # (On top only, the rest of him faded.)
    hairy &= S[:, 1] < cut['above']
def part_at(p):
    # (The point of his part nearest.)
    v = np.array(cut['part'], float); best = None
    for a, b in zip(v[:-1], v[1:]):
        t = np.clip((p - a) @ (b - a) / ((b - a) @ (b - a)), 0, 1)
        q = a + t * (b - a)
        if best is None or np.linalg.norm(p - q) < np.linalg.norm(p - best): best = q
    return best
def part_d(p):
    if not cut['part']:
        return 1e9
    return np.linalg.norm(p - part_at(p))
if cut['part']:
    hairy &= np.array([part_d(p) > cut['partGap'] for p in S])
cand = dirs[hairy]
pts = []; roots = []; roots2 = []
if cut.get('ropes') and cut['part']:
    # (First a row of them close along each side of his part, as it is
    # combed out: what grows by it goes away from it, none lying over it.)
    v = np.array(cut['part'], float); seg = np.r_[0, np.cumsum(np.linalg.norm(np.diff(v, axis=0), axis=1))]
    row = cut['space'] * 0.6
    for s_ in np.arange(row / 2, seg[-1], row):
        q = np.array([np.interp(s_, seg, v[:, k]) for k in range(3)])
        for sd in (-1.0, 1.0):
            e = unit(skull(unit(q - C)) + np.array([sd * (cut['ropes']['r'] * 0.6 + 2), 0, 0]) - C)
            p = skull(e)
            if p[1] < hairline(azim(p)) - 4: pts.append(p); roots.append(e)
for i in rng.permutation(len(cand)):
    p = skull(cand[i])
    # (Locs and braids closer together over the top of him, where they are
    # seen from above, one row deep.)
    if pts and np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < cut['space'] * (1 - 0.3 * sm(-90, -170, p[1]) if cut.get('ropes') else 1):
        continue
    pts.append(p); roots.append(cand[i])
for i in rng.permutation(len(cand)):
    if cut.get('ropes'):
        # (Each loc or braid thick, out of a square of scalp of its own: none
        # between.)
        break
    p = skull(cand[i])
    if np.min(np.linalg.norm(np.array(pts) - p, axis=1)) < cut['space'] * 0.62:
        continue
    pts.append(p); roots2.append(cand[i])
print('roots', len(roots), len(roots2))

def edge_d(p):
    # (How far inside his hairline.)
    return hairline(azim(p)) - p[1]

def flow(p, n):
    # Which way it is combed over his scalp: out from its part (or whorl),
    # falling and back; swept on across from the part; to the ponytail.
    if cut['tail']:
        w = np.array(cut['tail']['at']) - p
    elif cut['part']:
        w = unit(p - part_at(p))
        if cut['sweep'] and p[0] > cut['part'][0][0]:
            w = w + np.array([cut['sweep'], 0.0, 0.0])
    else:
        w = unit(p - np.array(cut['whorl'], float))
    w = unit(w) + np.array([0.0, cut['fall'], -cut['back']])
    if cut['fringe'] and p[2] > C[2] + 40 and azim(p) < cut['fringe']['az'] + 15:
        # (The fringe combed forward, straight down over his brow.)
        w = np.array([0.0, 0.3, 1.0])
        if cut['fringe'].get('split'):
            w = w + np.array([math.copysign(0.25, p[0]), 0, 0])
    t = w - n * (w @ n)
    l = np.linalg.norm(t)
    return t / l if l > 1e-6 else np.cross(n, [1.0, 0, 0])

def ends_y(az, rank):
    # (Where it is cut: at his back `to`, at his face `to + front`;
    # uneven by `ragged`; the layer under a little shorter.)
    k = sm(*cut['ends'], az)
    y = on_body(cut['to'] + cut['front'] * (1 - k))
    return y + rng.uniform(-1, 1) * cut['ragged'] - (14 if rank else 0)

def frame_az(y):
    # How far round toward his face hanging hair may come at this height
    # (degrees from straight ahead): round his face, beside his cheeks; below
    # his chin, on over his chest if it falls there.
    f = cut['frame']
    if cut['tuck']:
        # (Tucked behind his ears: none in front of them, down to his jaw.)
        return f - (f - 40) * sm(150, 230, y)
    return f - (f - 30) * sm(170, 260, y)

def vol_at(q, rank):
    # How far off his skull the outside of the cut stands here: fuller over
    # the top than round the sides; a swoop over his brow.
    v = cut['vol'] + (cut['top'] - cut['vol']) * sm(-60, -160, q[1])
    if cut['swoop']:
        sw = cut['swoop']; px = cut['part'][0][0]
        v += sw['h'] * sm(C[2] + 40, C[2] + 120, q[2]) * sm(sw['y'] + 40, sw['y'] - 40, q[1]) * (1 - sm(30, 150, abs(q[0] - px - 60)))
    return v * (1.0 if rank == 0 else cut['under'])

# (Locs and braids lie as low as his hairline: no bare band along it.)
FACE_PAD = 4.0 if cut.get('ropes') else 22.0
def in_face(q):
    # How far into his face a point is (degrees round, + inside): his face
    # is in front of him, below his hairline, within `frame` of the middle.
    if q[2] <= C[2] or q[1] < -150 or q[1] > 300:
        return -99.0
    az = azim(q)
    if q[1] < hairline(az) - FACE_PAD:
        return -99.0
    return frame_az(q[1]) - az

def over_of(x_side):
    ov = cut['over']
    return ov.get(int(x_side), 0.0) if isinstance(ov, dict) else ov

def fall(q, d, to, rank, x_side, face=True, tail=None):
    # A lock falling from q, going way d at first: stiff, bending down as it
    # goes; lying on his head where it falls onto it (as far out as the cut
    # stands there), off it where his head turns under; kept out of his face
    # (steered round it), off his neck and shoulders (resting on them, on
    # down over them). Its points and how far along each.
    out = []
    step = 6.0
    g = np.array([0.0, 1.0, 0.0])
    walked = 0.0
    ov = over_of(x_side)
    for k in range(500):
        if tail is None:
            # (Which way it would hang from here: down - wider as it falls,
            # out from the middle of him; brought forward over his shoulder,
            # or back behind it.)
            ge = g.copy()
            if q[1] > -20:
                rad = np.array([q[0], 0.0, q[2] - C[2]]); rl = np.linalg.norm(rad)
                if rl > 1: ge = ge + rad / rl * cut['flare'] * (1 - sm(200, on_body(450.0), q[1]))
                if q[1] > 150 and ov and azim(q) < 140:
                    ge = ge + np.array([0.0, 0.0, 0.3 * ov])
                if cut['lean'] and q[1] > 60:
                    # (All of it toward the one shoulder.)
                    ge = ge + np.array([cut['lean'] * (1 - sm(150, on_body(320.0), q[1])), 0.0, 0.0])
            ge = unit(ge)
            st = cut['stiff'] + (0.93 - cut['stiff']) * (1 - sm(0, 50, walked))
            d = unit(d * st + ge * (1 - st))
        # (Which side of his face it is on now.)
        if abs(q[0]) > 6:
            x_side = 1.0 if q[0] > 0 else -1.0
        if face:
            f = in_face(q + d * 24)
            if f > -14:
                # (Steered round his face: on round his head, away from it.)
                k_ = sm(-14, 6, f)
                rad = np.array([q[0], 0.0, q[2] - C[2]]); rad = unit(rad)
                tg_ = np.array([x_side * rad[2], 0.0, -abs(rad[0])])
                d = unit(d + tg_ * 0.45 * k_)
        if tail is not None:
            d = unit(d * 0.4 + unit(tail - q) * 0.6)
        q = q + d * step
        walked += step
        # on his head: no nearer it than the cut stands
        dq = q - C; dl = np.linalg.norm(dq); dd = dq / dl
        h = vol_at(q, rank) * min(1.0, 0.3 + walked / 18.0)
        rr = at(rs, dd) + h
        # (Over the top of his head it lies on it - combed, pressed down by
        # the rest: not flying off it where his head curves away under it.)
        if dl < rr or (dl < rr + 30 and q[1] < (10 if cut.get('ropes') or cut.get('byHang') else -25) and tail is None):
            q = C + dd * rr
            d = unit(d - dd * (d @ dd))
        if face and in_face(q) > 0:
            # (Never in his face: round to the side of it.)
            fa = frame_az(q[1]); a_ = math.radians(fa) * x_side
            r = math.hypot(q[0], q[2] - C[2])
            q = np.array([r * math.sin(a_), q[1], C[2] + r * math.cos(a_)])
            if (cut.get('ropes') or cut.get('byHang')) and q[1] < 60:
                # (As far off his head there as it was in front: he is
                # narrower at the side, it stood out of him there.)
                dq = q - C; dl = np.linalg.norm(dq); dd = dq / dl
                q = C + dd * min(dl, at(rs, dd) + h)
        q, hn = neck_push(q, 6 + vol_at(q, rank) * 0.4)
        q, ht = torso_push(q, 5 + (0 if rank else 4))
        if ht:
            # (Resting on him: on down over him, not out along his shoulder.)
            n = torso_normal(q)
            d = d - n * min(0.0, d @ n)
            d[0] *= 0.35
            d = unit(d + g * 0.3)
        out.append((q.copy(), walked))
        if q[1] >= to or (tail is not None and np.linalg.norm(q - tail) < 12):
            break
    return out

def mark(walked, rank):
    # (How far out of his hair: near its root as it rises off his scalp, 0 -
    # 1; past that 1.2 - 1.9, in the shade of the rest to out in the light -
    # never faded out where his drawing has no hair.)
    shade = 1.0 if rank == 0 else 0.35
    return min(1.0, 0.3 + walked / 18.0) if walked < 22 else 1.2 + 0.7 * shade

def card_pts(d0, rank):
    # The middle of the card, root to tip (faces.js units), and how far out
    # of his hair each point is (see mark).
    p0 = skull(d0); n0 = normal(d0)
    x_side = 1.0 if p0[0] >= 0 else -1.0
    if abs(p0[0]) < 2: x_side = 1.0 if rng.uniform() < 0.5 else -1.0
    az_r = azim(p0)
    to = ends_y(az_r, rank)
    fr = cut['fringe']
    tail = cut['tail']
    # (Starts a little back of its root, under the hair there: no gaps.)
    t0 = flow(p0, n0)
    jit = rng.normal(0, 0.08)
    b0 = np.cross(n0, t0); t0 = unit(t0 * math.cos(jit) + b0 * math.sin(jit))
    is_fringe0 = fr and p0[2] > C[2] + 40 and az_r < fr['az'] + 15 and not tail
    if not is_fringe0 and not tail and not cut.get('ropes') and edge_d(p0) < 40 and az_r < 70 and p0[2] > C[2]:
        # (Its front, at his hairline: combed back off his face to the side,
        # not down over it.)
        rad = unit(np.array([p0[0], 0.0, p0[2] - C[2]]))
        away = np.array([x_side * rad[2], 0.0, -abs(rad[0])]) + np.array([0, 0, -0.5])
        w = t0 + away * 1.2 * (1 - sm(10, 40, edge_d(p0)))
        t0 = unit(w - n0 * (w @ n0))
    q0 = skull(unit(p0 - t0 * 8 - C))
    is_fringe = fr and p0[2] > C[2] + 40 and az_r < fr['az'] + 15 and not tail
    if is_fringe:
        # (A fringe: combed forward over his brow, down to where it is cut,
        # a little out off it.)
        yf = fr['y'] + rng.uniform(-1, 1) * fr.get('ragged', 3 if cut['ragged'] < 8 else 6)
        path = [(q0, 0.3)]
        d = unit(t0 + n0 * 0.3)
        q = q0; walked = 0.0
        for k in range(80):
            d = unit(d * 0.8 + np.array([0, 1.0, 0.15]) * 0.2)
            q = q + d * 5.0; walked += 5.0
            dq = q - C; dl = np.linalg.norm(dq); dd = dq / dl
            h = vol_at(q, rank) * min(1.0, 0.3 + walked / 18) * (1 - 0.5 * sm(-110, fr['y'], q[1]))
            rr = at(rs, dd) + h
            if dl < rr:
                q = C + dd * rr; d = unit(d - dd * min(0.0, d @ dd))
            path.append((q.copy(), mark(walked, rank)))
            if q[1] >= yf: break
        return path, None
    if tail:
        # (Combed back tight to the band of the ponytail.)
        T = np.array(tail['at'])
        pts = fall(q0, unit(T - q0), 1e9, rank, x_side, face=False, tail=T)
        return [(q0, 0.3)] + [(q, min(1.0, 0.3 + w / 18.0)) for q, w in pts], None
    d = unit(t0 + n0 * 0.1)
    pts = fall(q0, d, to, rank, x_side)
    if cut.get('byHang'):
        # (Cut by where it hangs, not by where it grows: hair off his crown
        # that comes down in front of the long part is cut short with the
        # rest there, not left as a strand or two past his ears.)
        rag = rng.uniform(-1, 1) * cut['ragged']
        for k, (q, w) in enumerate(pts):
            y = on_body(cut['to'] + cut['front'] * (1 - sm(*cut['ends'], azim(q)))) + rag
            if q[1] > y:
                pts = pts[:max(k, 2)]
                break
    return [(q0, 0.3)] + [(q, mark(w, rank)) for q, w in pts], None

def bun_paths():
    # A BUN on top of his head: cards wound round a ball of it over its tie,
    # each its own way round.
    tl = cut['tail']; r = tl['bun']
    M = np.array(tl['at']) + np.array([0.0, -r * 0.72, 0.0])
    out = []
    for k in range(44):
        ax = unit(rng.normal(0, 1, 3) * np.array([1.0, 0.5, 1.0]))
        e1 = unit(np.cross(ax, [0.21, 0.4, 0.89])); e2 = np.cross(ax, e1)
        a0 = rng.uniform(0, 2 * math.pi); rk = r * rng.uniform(0.86, 1.0)
        path = []
        for a in np.linspace(0, 2.4, 14):
            q = M + (e1 * math.cos(a0 + a) + e2 * math.sin(a0 + a)) * rk * np.array([1.0, 0.88, 1.0])
            path.append((q, 0.7 + 0.3 * (rk / r - 0.86) / 0.14))
        out.append((path, np.repeat(M[None], len(path), 0)))
    return out

def tail_paths():
    # A PONYTAIL: out of its band at his crown, back off his head, then down
    # behind him - a round lock of hair: cards round it, full out of the
    # band, narrowing to its end.
    tl = cut['tail']; T = np.array(tl['at'])
    A = np.array([q for q, w in fall(T + np.array([0, -4.0, -8.0]), unit(np.array([0, -0.35, -1.0])), on_body(tl['to']), 0, 1.0, face=False)])
    A = np.r_[[T], A]
    seg = np.r_[0, np.cumsum(np.linalg.norm(np.diff(A, axis=0), axis=1))]; L = seg[-1]
    def rad(s):
        return tl['r'] * (0.45 + 0.55 * sm(0, 40, s) - 0.55 * sm(L * 0.55, L, s))
    for it in range(3):
        for i in range(len(A)):
            # (Off his head and his back by as much as it is thick there.)
            dq = A[i] - C; dl = np.linalg.norm(dq); dd = dq / dl
            rr = at(rs, dd) + rad(seg[i]) + 3
            if dl < rr: A[i] = C + dd * rr
            A[i], _ = neck_push(A[i], rad(seg[i]) + 3)
            A[i], _ = torso_push(A[i], rad(seg[i]) + 3)
    out = []
    n = 28
    for k in range(n * 2):
        rank = 0 if k < n else 1
        th = 2 * math.pi * (k % n) / n + rng.uniform(-0.1, 0.1) + (0.14 if rank else 0)
        rk = 1.0 if rank == 0 else 0.55
        path = []
        for i in range(len(A)):
            tg = unit(A[min(i + 1, len(A) - 1)] - A[max(i - 1, 0)])
            e1 = unit(np.cross(tg, [1.0, 0, 0])); e2 = np.cross(tg, e1)
            tw = th + seg[i] * 0.004
            q = A[i] + (e1 * math.cos(tw) + e2 * math.sin(tw)) * rad(seg[i]) * rk
            path.append((q, 1.2 + 0.7 * (1.0 if rank == 0 else 0.3) if seg[i] > 8 else 1.0))
        out.append((path, A))
    return out

def lock_over():
    # ONE LONG LOCK down over his eye from the part: across his brow, over
    # the eye, its end at his cheek, standing off his face.
    lo = cut['lockover']; px = cut['part'][0][0]
    out = []
    for k in range(7):
        x0 = px + 8 + rng.uniform(0, 14)
        path = []
        for s in np.linspace(0, 1, 36):
            x = x0 + (lo['x'] - x0) * s ** 0.8 + rng.uniform(-1, 1)
            y = -150 + (lo['y'] + 150) * s
            for zz in np.linspace(280, -50, 200):
                pp = np.array([x, y, zz])
                dq = pp - C; dl = np.linalg.norm(dq)
                if dl < at(rs, dq / dl) + 8 + 6 * (1 - s):
                    break
            path.append((np.array([x, y, zz]), 1.0 if s < 0.15 else 1.9))
        out.append((path, None))
    return out

def ends_y(az, rank):
    # (Where it is cut: at his back `to`, at his face `to + front`;
    # uneven by `ragged`; the layer under a little shorter.)
    k = sm(*cut['ends'], az)
    y = on_body(cut['to'] + cut['front'] * (1 - k))
    return y + rng.uniform(-1, 1) * cut['ragged'] - (14 if rank else 0)

def shape(path, axis):
    P = np.array([a for a, _ in path]); O = np.array([o for _, o in path])
    if len(P) < 2:
        return None
    # (Waves and curls: side to side and in and out as it hangs - the
    # waves of a section of hair together, not each lock its own; ends
    # flipped out or turned under.)
    hang_i = np.where(O > 1.15)[0]
    if len(hang_i) > 4 and axis is None:
        # (No sharp bends where it came down on his shoulders: smoothed,
        # then kept off him again.)
        for it in range(4):
            Q = P.copy()
            Q[hang_i[1]:-1] = 0.5 * P[hang_i[1]:-1] + 0.25 * (P[hang_i[1] - 1:-2] + P[hang_i[1] + 1:])
            P = Q
            for j in hang_i:
                dq = P[j] - C; dl = np.linalg.norm(dq); dd = dq / dl
                rr = at(rs, dd) + 2
                if dl < rr: P[j] = C + dd * rr
                P[j], _ = torso_push(P[j], 4.0)
                P[j], _ = neck_push(P[j], 5.0)
    if len(hang_i) > 2 and axis is None:
        i0 = hang_i[0]
        seg = np.r_[0, np.cumsum(np.linalg.norm(np.diff(P[i0:], axis=0), axis=1))]
        L = seg[-1]
        amp, wl = cut['wave']
        az0 = math.atan2(P[i0][0], P[i0][2] - C[2])
        if cut['curl']:
            ph = rng.uniform(0, 2 * math.pi); wl2 = wl * rng.uniform(0.85, 1.15)
        else:
            ph = az0 * 1.5 + rng.uniform(-0.25, 0.25); wl2 = wl
            if cut.get('loose'):
                # (Locs: each bends its own way.)
                ph = rng.uniform(0, 2 * math.pi); wl2 = wl * rng.uniform(0.7, 1.4)
        a2 = amp * rng.uniform(0.9, 1.1)
        for j in range(i0, len(P)):
            s = seg[j - i0]
            if j + 1 < len(P): tg = unit(P[j + 1] - P[j])
            o = np.array([P[j][0], 0.0, P[j][2] - C[2]]); o = unit(o - tg * (o @ tg))
            sd = unit(np.cross(tg, o))
            ramp = sm(0, 60, s)
            off = np.zeros(3)
            if a2 > 0:
                w = 2 * math.pi * (P[j][1] if not cut['curl'] else s) / wl2 + ph
                off += sd * a2 * 0.55 * math.sin(w) * ramp + o * a2 * math.cos(w) * ramp
            if cut['curl']:
                c_ = cut['curl'] * rng.uniform(0.9, 1.1) * sm(0, 70, s) * (0.6 + 0.4 * s / max(L, 1))
                w = 2 * math.pi * s / wl2 + ph
                off += (sd * math.cos(w) + o * math.sin(w)) * c_
            if cut['flip']:
                off += o * cut['flip'] * sm(L - 50, L, s)
            P[j] = P[j] + off
            P[j], _ = torso_push(P[j], 3.0)
            P[j], _ = neck_push(P[j], 4.0)
    return P, O, axis

def finish(PO, rows, across, W0, tile):
    if PO is None:
        return None
    P, O, axis = PO
    seg = np.r_[0, np.cumsum(np.linalg.norm(np.diff(P, axis=0), axis=1))]
    total = seg[-1]
    if total < 4:
        return None
    verts = []
    for r in range(rows):
        sv = r / (rows - 1)
        x = sv * total
        i = min(np.searchsorted(seg, x, 'right') - 1, len(P) - 2); f = (x - seg[i]) / max(seg[i + 1] - seg[i], 1e-6)
        c = P[i] * (1 - f) + P[i + 1] * f
        o = O[i] * (1 - f) + O[i + 1] * f if (O[i] > 1.15) == (O[i + 1] > 1.15) else (O[i] if f < 0.5 else O[i + 1])
        tg = unit(P[min(i + 1, len(P) - 1)] - P[i])
        if axis is not None:
            # (A ponytail's cards face out of the tail.)
            oc = unit(c - (axis[i] * (1 - f) + axis[min(i + 1, len(axis) - 1)] * f))
        else:
            oc = c - C; oc[1] *= 0.3; oc = unit(oc)
            if o > 1.15 and c[2] > C[2]:
                # (Hanging beside his face: turned to face forward, a
                # curtain of it, not its edge to him.)
                oc = unit(oc + np.array([0.0, 0.0, 0.9]) * (1 - sm(60, 110, azim(c))))
        b = unit(np.cross(oc, tg))
        hanging = o > 1.15
        W = W0 * (1 + (cut['widen'] - 1) * (sm(0, 0.5, sv) if hanging and axis is None else 0)) * (1 - 0.3 * sm(0.85, 1.0, sv))
        if axis is not None:
            W = W0 * 0.75
        for a in range(across):
            u = a / (across - 1) if across > 1 else 0.5
            qv = c + b * (u - 0.5) * W
            dq = qv - C; dl = np.linalg.norm(dq); dd = dq / dl
            hh = max(0.5, dl - at(rs, dd))
            verts.append([*dd, hh, (tile + u), 1 - sv, float(o)])
    return verts

paths = [card_pts(d, 0) for d in roots] + [card_pts(d, 1) for d in roots2]
if cut['tail']:
    paths += bun_paths() if cut['tail'].get('bun') else tail_paths()
if cut['lockover']:
    paths += lock_over()
paths = [shape(p, ax) for p, ax in paths]
print('paths', len(paths))

def lod(every, wide, rows, across):
    cards = []
    for i, path in enumerate(paths):
        if every > 1 and i % every:
            continue
        v = finish(path, rows, across, cut['width'] * wide * rng.uniform(0.85, 1.15), int(rng.choice(cut['tiles'])))
        if v: cards.append(v)
    return dict(rows=rows, across=across, cards=cards)

if cut.get('ropes'):
    import ropes
    ropes.long_cut(CUT, cut, paths, rng, C, lambda d: at(rs, d), sys.argv[3])
    sys.exit()
R = cut['rows']
out = dict(cut=CUT, tiles=8, lods=[lod(1, 1.0, R[0], 2), lod(2, 1.4, R[1], 2), lod(4, 1.9, R[2], 2)])
for l in out['lods']:
    print('lod cards', len(l['cards']), 'tris', len(l['cards']) * (l['rows'] - 1) * (l['across'] - 1) * 2)
json.dump(out, open(sys.argv[3], 'w'))
