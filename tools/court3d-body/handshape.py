# A TOOL, not part of the game: the shape of the players' right hand, as a
# distance field - the bones of it, and the flesh over them - for hand.py
# to lay its mesh onto. (His left is the same hand, mirrored.)
#
# Heights (his height 1), the hand's own frame (see meshBody.ts handFrame):
# x along it from his wrist toward his fingertips, y out of his palm, z to
# his thumb's side. The hand as it hangs at rest: fingers a little apart
# and a little curled, the thumb out to the side and forward.
import numpy as np

# The hand's length, and each finger's (of it) and each bone's (of the
# finger) - as sculpt.ts has them (HAND_L, FINGER_LENS, FINGER_BONES).
L = 0.118
LENS = [0.4, 0.44, 0.41, 0.33]
BONES = [0.47, 0.3, 0.23]


def unit(v):
    v = np.asarray(v, float)
    return v / np.linalg.norm(v)


def smin(a, b, k):
    if k <= 0:
        return np.minimum(a, b)
    h = np.clip(0.5 + 0.5 * (b - a) / k, 0.0, 1.0)
    return b + (a - b) * h - k * h * (1.0 - h)


def rot(axis, ang):
    x, y, z = unit(axis)
    c, s = np.cos(ang), np.sin(ang)
    C = 1 - c
    return np.array([
        [c + x * x * C, x * y * C - z * s, x * z * C + y * s],
        [y * x * C + z * s, c + y * y * C, y * z * C - x * s],
        [z * x * C - y * s, z * y * C + x * s, c + z * z * C],
    ])


def seg_ellipse(P, a, b, ra, rb, up, wa=None, wb=None):
    """A tapered capsule from a to b, its section an ellipse: `ra`/`rb`
    across at each end, `wa`/`wb` through it (along `up`; round if none).
    Near enough a distance."""
    a = np.asarray(a, float)
    b = np.asarray(b, float)
    ax = b - a
    l = np.linalg.norm(ax)
    ax = ax / l
    up = np.asarray(up, float)
    up = unit(up - ax * up.dot(ax))
    side = np.cross(ax, up)
    d = P - a
    t = np.clip(d @ ax / l, 0.0, 1.0)
    c = d - np.outer(t * l, ax)
    r = ra + (rb - ra) * t
    wa = ra if wa is None else wa
    wb = rb if wb is None else wb
    w = wa + (wb - wa) * t
    k = r / w
    q = np.sqrt((c @ ax) ** 2 + (c @ side) ** 2 + ((c @ up) * k) ** 2)
    return (q - r) * np.minimum(1.0, w / r)


def ellipsoid(P, c, r, R=None):
    d = P - np.asarray(c, float)
    if R is not None:
        d = d @ R
    r = np.asarray(r, float)
    k0 = np.linalg.norm(d / r, axis=1)
    k1 = np.linalg.norm(d / (r * r), axis=1)
    return k0 * (k0 - 1.0) / np.maximum(k1, 1e-9)


# ---- his bones, at rest -------------------------------------------------------
# Where each finger's knuckle is (index, middle, ring, little), how far each
# is turned out from the middle of the hand (about y), and how far each of
# its joints is bent at rest (knuckle, middle joint, end joint: radians).
MCP = np.array([
    [0.0572, 0.0004, 0.0162],
    [0.0598, 0.0004, 0.0056],
    [0.0580, 0.0004, -0.0050],
    [0.0532, 0.0008, -0.0146],
])
SPREAD = np.radians([11.0, 2.5, -6.0, -15.0])
REST_BEND = np.radians([5.0, 7.0, 4.0])
# A finger's half widths at its knuckle, across it and through it, and
# each finger's size of that.
FR = [0.0054, 0.0049]
FK = [1.0, 1.02, 0.96, 0.84]
# The thumb: where it leaves his wrist, which way it goes at rest (out to
# his thumb's side, along his hand, a little out of his palm), its three
# bones' lengths and how far each joint is bent at rest.
THUMB_CMC = np.array([0.0105, 0.0050, 0.0115])
THUMB_DIR = unit([0.80, 0.30, 0.52])
THUMB_LENS = [0.0300, 0.0215, 0.0175]
THUMB_BEND = np.radians([0.0, 10.0, 8.0])


def finger_joints(i):
    """Knuckle, middle joint, end joint and tip of finger i at rest."""
    lens = [k * L * LENS[i] for k in BONES]
    d = rot([0, 1, 0], -SPREAD[i]) @ np.array([1.0, 0, 0])
    n = np.array([0, 1.0, 0])
    pts = [MCP[i]]
    phi = x = y = 0.0
    for k, l in enumerate(lens):
        phi += REST_BEND[k]
        x += l * np.cos(phi)
        y += l * np.sin(phi)
        pts.append(MCP[i] + d * x + n * y)
    return np.array(pts)


def thumb_joints():
    """The thumb's joints (where it leaves his wrist, its knuckle, its end
    joint, its tip), and the way its pad faces."""
    pad = unit(np.cross(THUMB_DIR, [1.0, 0, 0]))
    if pad[1] < 0:
        pad = -pad
    pts = [THUMB_CMC]
    phi = x = y = 0.0
    for k, l in enumerate(THUMB_LENS):
        phi += THUMB_BEND[k]
        x += l * np.cos(phi)
        y += l * np.sin(phi)
        pts.append(THUMB_CMC + THUMB_DIR * x + pad * y)
    return np.array(pts), pad


FINGERS = [finger_joints(i) for i in range(4)]
THUMB, THUMB_PAD = thumb_joints()


# ---- the flesh over them ------------------------------------------------------
def finger_sdf(P, i):
    J = FINGERS[i]
    k = FK[i]
    up = np.array([0, 1.0, 0])
    w0, t0 = FR[0] * k, FR[1] * k
    # Its half widths across and through at its knuckle, middle joint, end
    # joint and tip.
    W = [w0, w0 * 0.93, w0 * 0.82, w0 * 0.74]
    T = [t0, t0 * 0.92, t0 * 0.80, t0 * 0.68]
    ends = [J[0] - (J[1] - J[0]) * 0.15, J[1], J[2], J[3]]
    d = None
    for s in range(3):
        e = seg_ellipse(P, ends[s], ends[s + 1], W[s], W[s + 1], up, T[s], T[s + 1])
        d = e if d is None else np.minimum(d, e)
    # The pad of its tip, fuller than the rest of it.
    ax = unit(J[3] - J[2])
    n = unit(up - ax * ax.dot(up))
    pad = J[2] + (J[3] - J[2]) * 0.6 + n * T[2] * 0.22
    d = smin(d, ellipsoid(P, pad, [W[2] * 0.55, T[2] * 0.62, W[2] * 0.78]), 0.0015)
    # The pads of its other two bones.
    for a, b, w, t in ((0, 1, W[1], T[1]), (1, 2, W[2], T[2])):
        ax = unit(ends[b] - ends[a] if a else J[1] - J[0])
        n = unit(up - ax * ax.dot(up))
        c = (J[a] + J[b]) / 2 + n * t * 0.28
        d = smin(d, ellipsoid(P, c, [np.linalg.norm(J[b] - J[a]) * 0.33, t * 0.55, w * 0.72]), 0.0015)
    # Its knuckles on the back, only a little proud.
    for j, s in ((1, 0.40), (2, 0.32)):
        kn = J[j] - up * T[j] * 0.62
        d = smin(d, ellipsoid(P, kn, [W[j] * 0.42, T[j] * s, W[j] * 0.52]), 0.0012)
    return d


def thumb_sdf(P):
    J = THUMB
    up = THUMB_PAD
    d = seg_ellipse(P, J[0], J[1], 0.0085, 0.0068, up, 0.0080, 0.0058)
    d = smin(d, seg_ellipse(P, J[1], J[2], 0.0068, 0.0062, up, 0.0058, 0.0053), 0.0015)
    d = smin(d, seg_ellipse(P, J[2], J[3], 0.0062, 0.0056, up, 0.0053, 0.0042), 0.0015)
    ax = unit(J[3] - J[2])
    n = unit(up - ax * ax.dot(up))
    R = np.stack([ax, n, np.cross(ax, n)], 1)
    pad = J[2] + (J[3] - J[2]) * 0.55 + n * 0.0012
    return smin(d, ellipsoid(P, pad, [0.0068, 0.0040, 0.0050], R), 0.0016)


def palm_sdf(P):
    # His wrist's bones, the four of his palm out to the knuckles (one palm,
    # their ridges just showing on the back), the palm filled out.
    d = ellipsoid(P, [0.008, 0.0005, 0.0008], [0.015, 0.0102, 0.0172])
    for i in range(4):
        c = np.array([0.010, 0.0, MCP[i][2] * 0.55])
        d = smin(d, seg_ellipse(P, c, MCP[i], 0.0060, 0.0060 * FK[i] + 0.0008, [0, 1.0, 0], 0.0072, 0.0062), 0.007)
    d = smin(d, ellipsoid(P, [0.034, 0.0022, 0.0004], [0.027, 0.0074, 0.0188]), 0.004)
    # The balls of his thumb and of his little finger, and the pads under
    # his knuckles.
    Rt = rot([0, 1, 0], np.radians(-35))
    d = smin(d, ellipsoid(P, [0.020, 0.0055, 0.0110], [0.0175, 0.0070, 0.0095], Rt), 0.004)
    d = smin(d, ellipsoid(P, [0.027, 0.0050, -0.0132], [0.022, 0.0054, 0.0066]), 0.004)
    for i in range(4):
        c = MCP[i] + np.array([-0.0058, 0.0056, 0.0])
        d = smin(d, ellipsoid(P, c, [0.0066, 0.0032, 0.0052 * FK[i]]), 0.003)
    # His knuckles on the back.
    for i in range(4):
        c = MCP[i] + np.array([0.0002, -0.0030, 0.0])
        d = smin(d, ellipsoid(P, c, [0.0046, 0.0030, 0.0044 * FK[i]]), 0.003)
    return d


# His forearm's end, as the body is baked: its radius here and there back
# from his wrist (hand.py measures it), and how much bigger the hand's
# sleeve over it is - none at its open end, back up his forearm, so it
# goes into his forearm with no step.
FORE = [(-0.034, 0.0193), (0.0, 0.0168)]
OVER = 1.0
OPEN_AT = -0.022


def fore_r(x):
    (x0, r0), (x1, r1) = FORE
    return r0 + (r1 - r0) * (x - x0) / (x1 - x0)


def wrist_sdf(P):
    """The hand's sleeve, over the end of his forearm - round over it,
    flatter going into the hand."""
    up = [0, 1.0, 0]
    xa, xb = OPEN_AT - 0.003, OPEN_AT + 0.008
    d = seg_ellipse(P, [xa, 0.0, 0.0], [xb, 0.0, 0.0], fore_r(xa), fore_r(xb) * OVER, up)
    d = np.minimum(d, seg_ellipse(P, [xb, 0.0, 0.0], [0.0, 0.0, 0.0], fore_r(xb) * OVER, fore_r(0.0) * OVER, up))
    r1 = fore_r(0.0) * OVER
    return np.minimum(d, seg_ellipse(P, [0.0, 0.0, 0.0], [0.012, 0.0004, 0.0006], r1, 0.0170, up, r1, 0.0112))


def hand_sdf(P):
    d = palm_sdf(P)
    d = smin(d, wrist_sdf(P), 0.008)
    d = smin(d, thumb_sdf(P), 0.0045)
    # Each finger into the palm (its webs), none into another.
    for i in range(4):
        d = smin(d, finger_sdf(P, i), 0.0028)
    return d


def gradient(P, e=2e-5):
    f = hand_sdf(P)
    g = np.stack([(hand_sdf(P + np.eye(3)[k] * e) - f) / e for k in range(3)], 1)
    return g / np.maximum(np.linalg.norm(g, axis=1, keepdims=True), 1e-12)


def march(o, u, tmax=0.04):
    """How far from o (in the hand) along u its surface is."""
    ts = np.linspace(0.0, tmax, 400)
    f = hand_sdf(o[None, :] + ts[:, None] * u[None, :])
    out = np.nonzero(f > 0)[0]
    if len(out) == 0:
        return tmax
    k = out[0]
    if k == 0:
        return 0.0
    return ts[k - 1] + (ts[k] - ts[k - 1]) * (-f[k - 1]) / (f[k] - f[k - 1])
