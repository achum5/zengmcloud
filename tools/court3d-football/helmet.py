# A TOOL, not part of the game: a football helmet, made in Blender to go on
# the players' own heads (court3d/headGeo.ts), written to
# src/ui/views/LiveGame/field3d/helmet.data.ts:
#
#   blender -b --factory-startup --python tools/court3d-football/helmet.py -- \
#     heads.json src/ui/views/LiveGame/field3d/helmet.data.ts
#
# heads.json: a few heads as the game makes them (their first mesh: `P`,
# eleven numbers a point - headGeo.ts HEAD_POINT - and `idx`), bald, one of
# them in the middle for how wide a head is (`fat` 0.5): every head is as
# tall and as deep as every other, only as wide as he is, so one helmet goes
# on all of them, as much wider.
#
# All of it in the faces.js units his head is in: across, down, forward of
# the middle of his face; 400 of them his head crown to chin, 1.72 a
# millimeter. Its shell and what is on it are one mesh, each kind of
# facemask another over the same points, the shield another; each as fine as
# it is seen (LODS).
import base64
import json
import os
import sys

import bpy
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "court3d-body"))
import clothkit as ck  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
HEADS, OUT = argv[0], argv[1]
# (Made in thousandths of a unit, for clothkit.py, whose own are heights.)
S = 1e-3
G = 4.2
KINDS = ["shell", "mask", "trim", "pad", "strap", "cup", "clip", "visor"]
K = {n: i for i, n in enumerate(KINDS)}

smooth01 = ck.smooth01


def norm(v):
	return v / np.maximum(np.linalg.norm(v, axis=-1, keepdims=True), 1e-9)


# ---- his head --------------------------------------------------------------------
heads = json.load(open(HEADS))
mean = min(heads, key=lambda h: abs(h["fat"] - 0.5))
HEAD_P = np.array(mean["P"]).reshape(-1, 11)[:, :3]
HEAD_T = np.array(mean["idx"]).reshape(-1, 3)
WIDE = float(np.abs(HEAD_P[:, 0]).max())
head_tree = BVHTree.FromPolygons([Vector(p) for p in HEAD_P], [tuple(map(int, t)) for t in HEAD_T])

# ---- the shell --------------------------------------------------------------------
# How far out it is, each way round (across, front, back), from the middle of
# it; how tall over its widest; how square its round is, across and up.
MID = (0.0, -34.0, -6.0)
HALF = dict(x=181.0, front=216.0, back=221.0, up=219.0)
SQUARE, CROWN = 2.3, 2.3
TAPER = 0.13


def outer(X):
	"""How far outside the shell each of X is (units, near enough)."""
	x, y, z = X[:, 0] - MID[0], X[:, 1] - MID[1], X[:, 2] - MID[2]
	d = np.where(z > 0, HALF["front"], HALF["back"])
	k = (np.abs(x / HALF["x"]) ** SQUARE + np.abs(z / d) ** SQUARE) ** (1 / SQUARE)
	up = np.maximum(0, -y) / HALF["up"]
	low = np.maximum(0, y) / 175
	k = k / (1 - TAPER * np.minimum(low, 1.2) ** 2)
	r = (k**CROWN + up**CROWN) ** (1 / CROWN)
	f = (r - 1) * 203
	# (Raised down the middle, front to back, as wide as three fingers, and
	# out over each ear, where its jaw piece hangs.)
	f = f - 4.5 * (1 - smooth01(25, 37, np.abs(x))) * smooth01(-10, 40, -y)
	return f


def way_out(X):
	e = 0.5
	g = np.stack([outer(X + e * a) - outer(X - e * a) for a in np.eye(3)], axis=1)
	return norm(g)


# WHAT IS CUT OUT OF IT: his face, from his brow down, and under its edge -
# as it is from the side (forward, down), its corners round; and a hole at
# each ear; vents over its crown.
SIDE = np.array(
	[
		(420, -480),
		(420, -72),
		(126, -72),
		(112, 0),
		(106, 58),
		(122, 118),
		(104, 158),
		(48, 156),
		(-40, 132),
		(-130, 116),
		(-420, 112),
		(-420, -480),
	],
	float,
)
ROUND = 13.0


def side_grid():
	st = 2.0
	z = np.arange(-440, 440, st)
	y = np.arange(-500, 260, st)
	Y, Z_ = np.meshgrid(y, z, indexing="ij")
	inside = np.zeros(Y.shape, bool)
	n = len(SIDE)
	for i in range(n):
		(z0, y0), (z1, y1) = SIDE[i], SIDE[(i + 1) % n]
		c = (y0 > Y) != (y1 > Y)
		with np.errstate(divide="ignore", invalid="ignore"):
			at = (z1 - z0) * (Y - y0) / (y1 - y0) + z0
		inside ^= c & (Z_ < at)
	d = np.full(Y.shape, 1e9)
	for i in range(n):
		a, b = SIDE[i], SIDE[(i + 1) % n]
		ab = b - a
		t = np.clip(((Z_ - a[0]) * ab[0] + (Y - a[1]) * ab[1]) / (ab @ ab), 0, 1)
		d = np.minimum(d, np.hypot(Z_ - a[0] - t * ab[0], Y - a[1] - t * ab[1]))
	d = np.where(inside, d, -d)
	w = np.exp(-0.5 * (np.arange(-20, 21) * st / ROUND) ** 2)
	w /= w.sum()
	for ax in (0, 1):
		d = np.apply_along_axis(lambda v: np.convolve(np.pad(v, 20, mode="edge"), w, mode="valid"), ax, d)
	return y, z, d, st


GY, GZ, GD, GST = side_grid()


def sided(X):
	fy = np.clip((X[:, 1] - GY[0]) / GST, 0, len(GY) - 1.001)
	fz = np.clip((X[:, 2] - GZ[0]) / GST, 0, len(GZ) - 1.001)
	i, j = fy.astype(int), fz.astype(int)
	a, b = fy - i, fz - j
	return (GD[i, j] * (1 - b) + GD[i, j + 1] * b) * (1 - a) + (GD[i + 1, j] * (1 - b) + GD[i + 1, j + 1] * b) * a


def slot(X, at, long, half):
	"""How far outside a slot (its middle at `at`, across and forward; so long
	forward, so wide) each of X is, from over it."""
	q = np.abs(X[:, [0, 2]] - np.array(at)) - np.array([0, long - half])
	return np.hypot(q[:, 0], np.maximum(q[:, 1], 0)) - half


EAR = (22.0, -14.0, 23.0)
VENTS = [((64, 62), 27, 8), ((82, -92), 30, 9)]


def kept(V, holes):
	f = sided(V)
	if holes:
		f = np.minimum(f, np.where(np.abs(V[:, 0]) > 90, np.hypot(V[:, 1] - EAR[0], V[:, 2] - EAR[1]) - EAR[2], 99))
		for at, long, half in VENTS:
			for sg in (-1, 1):
				f = np.minimum(f, np.where(V[:, 1] < -120, slot(V, (sg * at[0], at[1]), long, half), 99))
	return f


lo, shape, X = ck.grid((-215, -280, -250), (215, 185, 240), G)
FIELD = outer(X).reshape(shape)
SKIN_V, SKIN_T = ck.nets(FIELD.astype(np.float32), lo, shape, G)


def shell(faces, holes):
	V, T = ck.clip(SKIN_V, SKIN_T, kept(SKIN_V, holes))
	V, T = ck.largest(V, T)
	ob = ck.make("shell", V * S, T)
	ck.tidy(ob, faces, smooth=0, longest=0.075 if holes else None)
	V, T = ck.mesh_of(ob)
	V = V / S
	# (Right on it again, and each face the way it faces.)
	for _ in range(3):
		V = V - way_out(V) * outer(V)[:, None]
	n = way_out(V)
	c = np.cross(V[T[:, 1]] - V[T[:, 0]], V[T[:, 2]] - V[T[:, 0]])
	flip = (c * n[T].mean(axis=1)).sum(1) < 0
	T = np.where(flip[:, None], T[:, [0, 2, 1]], T)
	return V, T, n


class Mesh:
	def __init__(self):
		self.V, self.N, self.K, self.T = [], [], [], []

	def add(self, V, N, k, T):
		at = len(self.V)
		self.V += [tuple(v) for v in V]
		self.N += [tuple(v) for v in N]
		self.K += [K[k]] * len(V)
		self.T += [tuple(int(i) + at for i in t) for t in T]

	def grid(self, P, k, flip=False, N=None, close=False):
		"""Rows of points (rows, along, 3) as a sheet."""
		P = np.asarray(P, float)
		r, c = P.shape[:2]
		if N is None:
			du = np.roll(P, -1, 1) - np.roll(P, 1, 1) if close else np.gradient(P, axis=1)
			dv = np.gradient(P, axis=0)
			N = norm(np.cross(du, dv))
			if flip:
				N = -N
		T = []
		for i in range(r - 1):
			for j in range(c if close else c - 1):
				a, b = i * c + j, i * c + (j + 1) % c
				d, e = a + c, b + c
				T += [(a, b, e), (a, e, d)]
		T = np.array(T)
		V, NN = P.reshape(-1, 3), np.asarray(N).reshape(-1, 3)
		cr = np.cross(V[T[:, 1]] - V[T[:, 0]], V[T[:, 2]] - V[T[:, 0]])
		bad = (cr * NN[T].mean(axis=1)).sum(1) < 0
		T = np.where(bad[:, None], T[:, [0, 2, 1]], T)
		self.add(V, NN, k, T)


def loops(T):
	"""Its open edges as loops of points in order, each with a point of the
	face it is the edge of."""
	seen = {}
	for t in T:
		for k in range(3):
			a, b, c = int(t[k]), int(t[(k + 1) % 3]), int(t[(k + 2) % 3])
			seen.setdefault((min(a, b), max(a, b)), []).append((a, b, c))
	nxt = {e[0][0]: (e[0][1], e[0][2]) for e in seen.values() if len(e) == 1}
	out = []
	while nxt:
		a = next(iter(nxt))
		loop = []
		while a in nxt:
			b, c = nxt.pop(a)
			loop.append((a, c))
			a = b
		out.append(loop)
	return out


# ITS EDGE: rounded over, back in under it, and the padding in it on in to
# his head; a hole in it, the dark of its padding a little way in.
def rim(m, V, T, n, steps):
	for loop in loops(T):
		if len(loop) < 5:
			continue
		i = np.array([a for a, _ in loop])
		P, N = V[i], n[i]
		t = norm(np.roll(P, -1, 0) - np.roll(P, 1, 0))
		e = norm(np.cross(t, N))
		inner = V[np.array([c for _, c in loop])] - P
		e = np.where((e * inner).sum(1, keepdims=True) > 0, -e, e)
		big = np.linalg.norm(P.max(0) - P.min(0)) > 150
		# (Out over the edge, in under it.)
		prof = [(0, 0), (2.0, -1.0), (3.4, -4.0), (3.0, -8.5), (0.5, -12)] if steps > 3 else [(0, 0), (3.0, -4), (0.5, -12)] if steps > 1 else [(0, 0), (1.0, -12)]
		rows = [P + e * a + N * b for a, b in prof]
		nr = []
		for k in range(len(prof)):
			a0, b0 = prof[max(0, k - 1)]
			a1, b1 = prof[min(len(prof) - 1, k + 1)]
			d = np.array([a1 - a0, b1 - b0], float)
			d /= np.linalg.norm(d)
			nr.append(norm(e * -d[1] + N * d[0]) if k else norm(N * 0.75 + e * 0.65))
		m.grid(rows, "trim", N=nr, close=True)
		if big:
			# (Its padding: a soft roll, in to near his head.)
			soft = [(0.5, -12), (-1, -20), (-6, -33), (-16, -44)] if steps > 1 else [(0.5, -12), (-10, -42)]
			m.grid([P + e * a + N * b for a, b in soft], "pad", N=[norm(e * 1.0 + N * q) for q in np.linspace(0.6, -0.7, len(soft))], close=True)
		else:
			c = P.mean(0)
			at = len(m.V)
			deep = P - N * 12
			m.add(np.concatenate([deep, [deep.mean(0)]]), np.concatenate([N, [norm(N.mean(0))]]), "pad", [(j, (j + 1) % len(P), len(P)) for j in range(len(P))])
			del c, at


# ---- the facemask ---------------------------------------------------------------
# Each bar round in front of his face: how far down it is, how far forward in
# the middle, where its ends go into the shell (forward), how much lower its
# ends are than its middle.
BAR = 6.4


def across(y, front, back=104.0, dip=0.0, wide=173.0, n=40, to=1.0):
	t = np.linspace(-to, to, n)
	a = t * np.pi / 2
	x = wide * np.sign(a) * np.abs(np.sin(a)) ** 0.92
	z = back + (front - back) * np.maximum(0, np.cos(a)) ** 0.78
	return np.stack([x, y + dip * np.sin(a) ** 2, z], axis=1)


BARS = {
	"brow": across(-47, 238, back=112, dip=10, wide=171),
	"nose": across(66, 268, back=98, dip=-10),
	"mouth": across(108, 273, back=108, dip=0),
	"chin": across(150, 258, back=112, dip=-6, wide=166),
}


def on(bar, x):
	"""Where a bar is, so far across."""
	P = BARS[bar]
	return np.array([x, np.interp(x, P[:, 0], P[:, 1]), np.interp(x, P[:, 0], P[:, 2])])


def strut(a, b, xa, xb, bow=3.0, n=8):
	p, q = on(a, xa), on(b, xb)
	t = np.linspace(0, 1, n)[:, None]
	m = p * (1 - t) + q * t
	out = norm(np.array([[(xa + xb) / 2 / 178, 0, 0.9]]))
	return m + out * bow * np.sin(t * np.pi)


def joins(sg, tops):
	"""The bar down each side, joining the ends of those across."""
	P = np.array([on(b, sg * x) for b, x in tops])
	t = np.linspace(0, len(P) - 1, 12)
	return np.stack([np.interp(t, range(len(P)), P[:, k]) for k in range(3)], axis=1)


SIDES = [joins(sg, [("nose", 155), ("mouth", 156), ("chin", 141)]) for sg in (-1, 1)]
MASKS = {
	"open": [BARS["brow"], BARS["nose"], BARS["mouth"], strut("nose", "mouth", 0, 0), *[strut("nose", "mouth", s * 88, s * 88) for s in (-1, 1)], *[joins(s, [("nose", 155), ("mouth", 156)]) for s in (-1, 1)]],
	"bars": [
		BARS["brow"],
		BARS["nose"],
		BARS["mouth"],
		BARS["chin"],
		*[strut(a, b, s * 58, s * k) for s in (-1, 1) for a, b, k in (("nose", "mouth", 56), ("mouth", "chin", 50))],
		*SIDES,
	],
	"cage": [
		BARS["brow"],
		BARS["nose"],
		BARS["mouth"],
		BARS["chin"],
		strut("brow", "nose", 0, 0, bow=7),
		*[strut("brow", "nose", s * 104, s * 112, bow=5) for s in (-1, 1)],
		*[strut(a, b, s * 58, s * k) for s in (-1, 1) for a, b, k in (("nose", "mouth", 56), ("mouth", "chin", 50))],
		strut("nose", "mouth", 0, 0),
		strut("mouth", "chin", 0, 0),
		*SIDES,
	],
}


def tube(m, P, r, segs, sides, k="mask"):
	d = np.concatenate([[0], np.cumsum(np.linalg.norm(np.diff(P, axis=0), axis=1))])
	n = max(2, int(round(segs * min(1, d[-1] / 420) ** 0.6)) + 1)
	s = np.linspace(0, d[-1], n)
	Q = np.stack([np.interp(s, d, P[:, j]) for j in range(3)], axis=1)
	t = norm(np.gradient(Q, axis=0))
	up = np.array([0, 1.0, 0]) if abs(t[:, 1]).mean() < 0.7 else np.array([0, 0, 1.0])
	u = norm(np.cross(t, up))
	v = np.cross(t, u)
	a = np.arange(sides) / sides * 2 * np.pi
	N = u[:, None] * np.cos(a)[None, :, None] + v[:, None] * np.sin(a)[None, :, None]
	m.grid(Q[:, None] + N * r, k, N=N, close=True)


# ---- his chin strap ----------------------------------------------------------------
CHIN = np.array([0, 118.0, 70.0])


def out_from(at, dirs, off, trees):
	"""How far out of `at` each way it has to be to clear him and his
	helmet."""
	got = []
	for d in dirs:
		far = Vector(at + d * 600)
		r = 0
		for tree in trees:
			hit = tree.ray_cast(far, Vector(-d))
			if hit[0] is not None:
				r = max(r, 600 - hit[3])
		got.append(r + off)
	return np.array(got)


def cup(m, fine):
	rows, cols = (7, 11) if fine > 1 else (4, 6) if fine else (3, 4)
	az = np.linspace(-0.62, 0.62, cols)
	el = np.linspace(0.36, 1.12, rows)
	P = np.zeros((rows, cols, 3))
	for i, e in enumerate(el):
		w = az * (1 - 0.25 * i / (rows - 1))
		d = np.stack([np.sin(w) * np.cos(e), np.full(cols, np.sin(e)), np.cos(w) * np.cos(e)], axis=1)
		P[i] = CHIN + d * out_from(CHIN, d, 8, [head_tree])[:, None]
	c = P.reshape(-1, 3).mean(0)
	N = norm(P - (c * 0.55 + CHIN * 0.45))
	m.grid(P, "cup", N=N)
	# (Its edge, back to his chin.)
	ring = np.concatenate([P[0], P[1:, -1], P[-1, ::-1][1:], P[1:-1, 0][::-1]])
	m.grid([ring, ring + norm(CHIN - ring) * 10], "cup", close=True, N=np.repeat(norm(ring - c)[None], 2, 0))


SNAPS = [((186, 98, -34), (56, 164)), ((183, -26, 74), (62, 146))]


def straps(m, fine, shell_tree):
	n = (15, 8, 4)[2 - fine]
	for sg in (-1, 1):
		for snap, (cx, cy) in SNAPS:
			a = norm(np.array([sg * cx, cy, 172.0]) - CHIN)
			b = norm(np.array([sg * snap[0], snap[1], snap[2]]) - CHIN)
			t = np.linspace(0, 1, n)[:, None]
			d = norm(a * (1 - t) + b * t)
			r = out_from(CHIN, d, 5, [head_tree, shell_tree])
			# (Taut: over whatever stands out along it, not down into a dip.)
			P = CHIN + d * r[:, None]
			for _ in range(60):
				mid = (P[:-2] + P[2:]) / 2
				q = np.maximum(r[1:-1], ((mid - CHIN) * d[1:-1]).sum(1))
				P[1:-1] = CHIN + d[1:-1] * q[:, None]
			along = norm(np.gradient(P, axis=0))
			side = norm(np.cross(along, d))
			N = norm(np.cross(side, along))
			N = np.where((N * d).sum(1, keepdims=True) < 0, -N, N)
			w = 10.5
			m.grid([P - side * w - N * 3, P - side * w, P + side * w, P + side * w - N * 3], "strap", N=[norm(N - side), norm(N - 0.2 * side), norm(N + 0.2 * side), norm(N + side)])
			if fine:
				knob(m, P[-1], N[-1], 8.5, 5, 10 if fine > 1 else 6)


def knob(m, at, n, r, high, sides, k="clip"):
	u = norm(np.cross(n, [0.3, 1, 0.2]))
	v = np.cross(n, u)
	a = np.arange(sides) / sides * 2 * np.pi
	ring = u * np.cos(a)[:, None] + v * np.sin(a)[:, None]
	m.grid([at + ring * r, at + ring * r * 0.9 + n * high, at + ring * 0.01 + n * high * 1.15], k, N=[ring, norm(ring * 0.5 + n), np.repeat(n[None], sides, 0)], close=True)


def clips(m, fine):
	"""What holds the facemask on: two over his brow, one at each side."""
	for sg in (-1, 1):
		for x, y, z, w, h in ((sg * 58, -80, 208, 13, 17), (sg * 170, 66, 92, 15, 12)):
			at = np.array([[x, y, z]], float)
			for _ in range(4):
				at = at - way_out(at) * outer(at)[:, None]
			n = way_out(at)[0]
			up = norm(np.array([0, 1, 0]) - n * n[1])
			side = np.cross(n, up)
			box = []
			for a, b in ((1, 0), (0.8, 5.5)):
				box.append([at[0] + side * i * w * a + up * j * h * a + n * b for i, j in ((-1, -1), (1, -1), (1, 1), (-1, 1))])
			c = at[0] + n * 6
			m.grid(box, "clip", N=[[norm(p - at[0] + n * 0.1) for p in r] for r in box], close=True)
			at0 = len(m.V)
			m.add(box[1], np.repeat(n[None], 4, 0), "clip", [(0, 1, 2), (0, 2, 3)])
			del c, at0


def visor(m, fine):
	"""A shield over his eyes, inside the bars, from under the shell's brow to
	the bar over his nose."""
	rows = 5 if fine else 3
	top, foot = BARS["brow"], BARS["nose"]
	n = (22, 12, 7)[2 - fine]
	i = np.linspace(4, len(top) - 5, n)
	t = np.array([[np.interp(i, range(len(top)), c[:, k]) for k in range(3)] for c in (top, foot)]).transpose(0, 2, 1)
	t[0][:, 1] -= 18
	t[1][:, 1] -= 14
	P = np.array([t[0] * (1 - v) + t[1] * v for v in np.linspace(0, 1, rows)])
	c = np.array([0, 0, 60.0])
	N = norm((P - c) * np.array([1, 0.15, 1]))
	m.grid(P - N * 10, "visor", N=N)


# ---- how finely ------------------------------------------------------------------
LODS = [
	dict(faces=1500, holes=True, rim=4, bar=(20, 7), fat=1.0, fine=2),
	dict(faces=460, holes=True, rim=2, bar=(10, 4), fat=1.1, fine=1),
	dict(faces=130, holes=False, rim=1, bar=(6, 3), fat=1.4, fine=0),
]
made = []
for L in LODS:
	base = Mesh()
	V, T, n = shell(L["faces"], L["holes"])
	base.add(V, n, "shell", T)
	rim(base, V, T, n, L["rim"])
	tree = BVHTree.FromPolygons([Vector(p) for p in V], [tuple(map(int, t)) for t in T])
	cup(base, L["fine"])
	straps(base, L["fine"], tree)
	if L["fine"]:
		clips(base, L["fine"])
	masks = {}
	for name, bars in MASKS.items():
		masks[name] = Mesh()
		for P in bars:
			tube(masks[name], P, BAR * L["fat"], L["bar"][0], L["bar"][1])
	shield = Mesh()
	visor(shield, L["fine"])
	made.append((base, masks, shield))
	print("shell", len(base.T), "masks", {k: len(m.T) for k, m in masks.items()}, "visor", len(shield.T), flush=True)

# ---- what light gets to each point of it --------------------------------------------
RAYS = int(os.environ.get("RAYS", "96"))


def hemisphere(n):
	i = np.arange(n) + 0.5
	z = np.sqrt(1 - i / n)
	a = i * np.pi * (1 + 5**0.5)
	r = np.sqrt(1 - z * z)
	return np.stack([r * np.cos(a), r * np.sin(a), z], axis=1)


HEMI = hemisphere(RAYS)
fine_base = made[0][0]
stops_v = [tuple(v) for v in fine_base.V] + [tuple(v) for v in made[0][1]["bars"].V] + [tuple(v) for v in HEAD_P]
a1, a2 = len(fine_base.V), len(fine_base.V) + len(made[0][1]["bars"].V)
stops_t = list(fine_base.T) + [tuple(i + a1 for i in t) for t in made[0][1]["bars"].T] + [tuple(int(i) + a2 for i in t) for t in HEAD_T]
STOPS = BVHTree.FromPolygons([Vector(v) for v in stops_v], stops_t)


def lit(V, N):
	out = np.ones(len(V))
	for i, (p, n) in enumerate(zip(V, N)):
		n = np.asarray(n)
		u = norm(np.cross(n, [0.31, 0.87, 0.4]))
		B = np.stack([u, np.cross(n, u), n], axis=1)
		hits = 0
		at = Vector(np.asarray(p) + n * 3.5)
		for d in HEMI @ B.T:
			h = STOPS.ray_cast(at, Vector(d), 260)
			hits += h[0] is not None
		out[i] = 1 - hits / RAYS
	return out


# ---- written -------------------------------------------------------------------------
POS = 64


def b64(a):
	return base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()


lods = []
for (base, masks, shield), L in zip(made, LODS):
	V, N, KD, T = list(base.V), list(base.N), list(base.K), list(base.T)
	parts = {"base": [0, len(T) * 3]}
	for name, m in [*masks.items(), ("visor", shield)]:
		at = len(V)
		parts[name] = [len(T) * 3, len(m.T) * 3]
		V += m.V
		N += m.N
		KD += m.K
		T += [tuple(i + at for i in t) for t in m.T]
	V, N = np.array(V), norm(np.array(N))
	ao = lit(V, N)
	P = np.zeros((len(V), 12), np.uint8)
	P[:, :6] = np.round(V * POS).astype("<i2").view(np.uint8).reshape(-1, 6)
	P[:, 6] = KD
	P[:, 7] = np.round(ao * 255)
	P[:, 8:11] = np.round(N * 127).astype(np.int8).view(np.uint8)
	assert np.abs(V * POS).max() < 32767 and len(V) < 65536
	lods.append(dict(points=b64(P), idx=b64(np.array(T, "<u2")), parts=parts))
	print("points", len(V), "bytes", len(lods[-1]["points"]) + len(lods[-1]["idx"]), "ao", ao.mean().round(3), flush=True)

with open(OUT, "w") as f:
	f.write(
		"// A FOOTBALL HELMET, BAKED by tools/court3d-football/helmet.py - made in\n"
		"// Blender round the players' own heads. Do not edit: bake it again. (Each\n"
		"// point twelve bytes: where it is, three whole numbers, `pos` to a unit of\n"
		"// his head; which part it is (`kinds`); how much light gets to it; which way\n"
		"// it faces, three signed bytes. `parts`: where in `idx` each piece is, from\n"
		"// and how many. `wide`: how wide half the head it was made round is.)\n"
		"export const HELMET_DATA = {\n"
		f"\tpos: {POS},\n\twide: {WIDE:.1f},\n\tkinds: {json.dumps(KINDS)},\n\tlods: [\n"
	)
	for x in lods:
		f.write("\t\t{\n\t\t\tparts: " + json.dumps(x["parts"]).replace('"', "") + ",\n")
		f.write(f'\t\t\tpoints:\n\t\t\t\t"{x["points"]}",\n\t\t\tidx:\n\t\t\t\t"{x["idx"]}",\n\t\t}},\n')
	f.write("\t],\n} as const;\n")
np.savez(os.path.join(os.path.dirname(HEADS), "helmet.npz"), **{f"l{i}_{k}": v for i, (b, m, s) in enumerate(made) for k, v in dict(V=np.array(b.V), N=np.array(b.N), K=np.array(b.K), T=np.array(b.T)).items()})
