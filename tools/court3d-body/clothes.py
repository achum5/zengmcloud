# A TOOL, not part of the game: the players' uniform - his jersey and his
# shorts - made in Blender as cloth of its own over the body as baked
# (bake.py, shoes.py), for garments.py to put on him.
#
# Each garment is a solid round him, its skin taken off a grid (surface
# nets, as classic.py takes his): the jersey his trunk let out a little and
# hanging straight down from his chest and his shoulder blades to his
# waistband, gathered in under it; the shorts his hips let out and a leg
# round each thigh, down to the hem. Then cut where the game cuts them (his
# jersey's neck and armholes, sculpt.ts cut; his shorts' waist and hems),
# smoothed and brought down to so many faces - and hung, as cloth, from his
# shoulders and his waist, so it falls and folds as cloth does. Saved as an
# .npz (heights, his own frame: f forward, s his left, u up): each
# garment's points and faces, what each face is (the body's kinds), each
# point's part of it and how far from its open edges, the point of his skin
# under each (for its weights: see garments.py), and where each was as made,
# before it hung (where its print is).
#
#   blender -b --factory-startup --python tools/court3d-body/clothes.py -- \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts out_dir
import os
import sys

import bmesh
import bpy
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import clothkit as ck  # noqa: E402
import cut  # noqa: E402
import rest  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
DATA, OUT = argv[0], argv[1]
os.makedirs(OUT, exist_ok=True)
B = rest.Body(DATA)
J = B.J
HF = cut.H
# Blender's units: meters, for the cloth (his height 6.5 ft).
M = HF * 0.3048
# The grid the solids are taken off (heights).
G = float(os.environ.get("GRID", "0.0028"))
SIM = os.environ.get("SIM", "1") == "1"

# ---- heights up him (his height 1) -------------------------------------------
PELVIS_U = J["pelvis"][2]
WAIST_U = PELVIS_U + cut.CUT["waist"] / HF
BAND_U = WAIST_U + cut.CUT["band"] / HF
THIGH_R = cut.THIGH_R / HF


# (His skin: all of him but his shoes - see in_skin.)
SKIN = ["torso", "neck", "upperR", "upperL", "foreR", "foreL", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"]


def kinds_mask(names):
	return np.array([k in names for k in B.kind_name])


def tree_of(mask):
	tris = B.tris[mask]
	used = np.unique(tris)
	remap = -np.ones(B.N, np.int64)
	remap[used] = np.arange(len(used))
	t = BVHTree.FromPolygons([tuple(p) for p in B.P[used]], [tuple(int(x) for x in f) for f in remap[tris]])
	return t, np.nonzero(mask)[0]


def signed(tree, X, inside=None):
	"""Signed distance (heights) from each of X to the faces in tree, out of him > 0
	- or by `inside` (see in_skin), if given: the open edge of a few of his faces
	(his trunk's, where his arm goes on from it) says nothing of which side of
	them a point beside it is."""
	fn = tree.find_nearest
	d = np.empty(len(X))
	face = np.empty(len(X), np.int64)
	for i, p in enumerate(X):
		loc, nrm, idx, dist = fn(Vector(p))
		if loc is None:
			d[i] = 1.0
			face[i] = -1
			continue
		if inside is not None:
			d[i] = -dist if inside[i] else dist
		else:
			s = (p[0] - loc[0]) * nrm[0] + (p[1] - loc[1]) * nrm[1] + (p[2] - loc[2]) * nrm[2]
			d[i] = dist if s >= 0 else -dist
		face[i] = idx
	return d, face


def in_skin(lo, shape):
	"""Which points of a grid (see grid) are in him - in his skin, closed from
	his ankles up (his neck closed at its top, his forearms at his wrists): an
	odd number of his faces over each, straight up from it."""
	mask = np.isin(B.kind_name, SKIN)
	T = B.tris[mask]
	A, Bq, C = B.P[T[:, 0]], B.P[T[:, 1]], B.P[T[:, 2]]
	# (Each column of the grid a hair off its lines: never through an edge.)
	xs = lo[0] + G * np.arange(shape[0]) + G * 1e-3
	ys = lo[1] + G * np.arange(shape[1]) + G * 2.3e-3
	hits = [[[] for _ in range(shape[1])] for _ in range(shape[0])]
	for a, b, c in zip(A, Bq, C):
		x0, x1 = min(a[0], b[0], c[0]), max(a[0], b[0], c[0])
		y0, y1 = min(a[1], b[1], c[1]), max(a[1], b[1], c[1])
		i0, i1 = np.searchsorted(xs, x0), np.searchsorted(xs, x1)
		j0, j1 = np.searchsorted(ys, y0), np.searchsorted(ys, y1)
		if i1 <= i0 or j1 <= j0:
			continue
		gx, gy = np.meshgrid(xs[i0:i1], ys[j0:j1], indexing="ij")
		den = (b[1] - c[1]) * (a[0] - c[0]) + (c[0] - b[0]) * (a[1] - c[1])
		if abs(den) < 1e-14:
			continue
		l0 = ((b[1] - c[1]) * (gx - c[0]) + (c[0] - b[0]) * (gy - c[1])) / den
		l1 = ((c[1] - a[1]) * (gx - c[0]) + (a[0] - c[0]) * (gy - c[1])) / den
		l2 = 1 - l0 - l1
		on = (l0 >= 0) & (l1 >= 0) & (l2 >= 0)
		z = l0 * a[2] + l1 * b[2] + l2 * c[2]
		for ii, jj in zip(*np.nonzero(on)):
			hits[i0 + ii][j0 + jj].append(z[ii, jj])
	zs = lo[2] + G * np.arange(shape[2])
	out = np.zeros(tuple(shape), bool)
	for i in range(shape[0]):
		for j in range(shape[1]):
			h = np.sort(np.array(hits[i][j]))
			if len(h):
				out[i, j] = (len(h) - np.searchsorted(h, zs)) % 2 == 1
	return out.reshape(-1)


def smin(a, b, k):
	h = np.maximum(k - np.abs(a - b), 0) / k
	return np.minimum(a, b) - h * h * k / 4


def grid(lo, hi):
	lo = np.array(lo, float)
	hi = np.array(hi, float)
	shape = np.ceil((hi - lo) / G).astype(int) + 1
	ax = [lo[d] + G * np.arange(shape[d]) for d in range(3)]
	X = np.stack(np.meshgrid(*ax, indexing="ij"), axis=-1).reshape(-1, 3)
	return lo, shape, X


def nets(F, lo, shape):
	"""Surface nets: the skin where F comes to nothing (classic.py's)."""
	inside = F < 0
	nx, ny, nz = shape
	corner = [(i, j, k) for i in (0, 1) for j in (0, 1) for k in (0, 1)]
	cs = np.zeros((nx - 1, ny - 1, nz - 1), np.int8)
	for i, j, k in corner:
		cs += inside[i : nx - 1 + i, j : ny - 1 + j, k : nz - 1 + k]
	active = (cs > 0) & (cs < 8)
	cells = np.argwhere(active)
	vid = np.full(active.shape, -1, np.int64)
	vid[active] = np.arange(len(cells))
	EDGES = [(a, b) for a in range(8) for b in range(a + 1, 8) if sum(x != y for x, y in zip(corner[a], corner[b])) == 1]
	vals = np.stack([F[cells[:, 0] + i, cells[:, 1] + j, cells[:, 2] + k] for i, j, k in corner], axis=1)
	cpos = np.array(corner, float)
	acc = np.zeros((len(cells), 3))
	cnt = np.zeros(len(cells))
	for a, b in EDGES:
		va, vb = vals[:, a], vals[:, b]
		cross = (va < 0) != (vb < 0)
		t = np.where(cross, va / np.where(cross, va - vb, 1), 0)
		p = cpos[a][None, :] + t[:, None] * (cpos[b] - cpos[a])[None, :]
		acc += p * cross[:, None]
		cnt += cross
	V = lo + G * (cells + acc / cnt[:, None])
	quads = []
	for axis in range(3):
		o = [0, 0, 0]
		o[axis] = 1
		a_in = inside[: nx - o[0], : ny - o[1], : nz - o[2]]
		b_in = inside[o[0] :, o[1] :, o[2] :]
		flip = a_in & ~b_in
		edge = flip | (~a_in & b_in)
		e = np.argwhere(edge)
		u_ax, w_ax = [d for d in range(3) if d != axis]
		keep = (e[:, u_ax] > 0) & (e[:, w_ax] > 0) & (e[:, u_ax] < shape[u_ax] - 1) & (e[:, w_ax] < shape[w_ax] - 1)
		e = e[keep]
		fl = flip[tuple(e.T)]

		def cell(du, dw):
			c = e.copy()
			c[:, u_ax] -= du
			c[:, w_ax] -= dw
			return vid[tuple(c.T)]

		q = np.stack([cell(1, 1), cell(0, 1), cell(0, 0), cell(1, 0)], axis=1)
		q = np.where(fl[:, None] ^ (axis == 1), q[:, ::-1], q)
		quads.append(q)
	Q = np.concatenate(quads)
	Q = Q[(Q >= 0).all(axis=1)]
	return V, Q


def biggest(V, T):
	"""The one piece of (V, T) with the most faces: a garment made round his
	trunk, not what of it went round his arms below his armholes."""
	T = np.asarray(T)
	par = np.arange(len(V))

	def root(x):
		while par[x] != x:
			par[x] = par[par[x]]
			x = par[x]
		return x

	for t in T:
		a, b, c = root(t[0]), root(t[1]), root(t[2])
		par[b] = a
		par[root(c)] = a
	r = np.array([root(t[0]) for t in T])
	keep = r == np.bincount(r).argmax()
	T = T[keep]
	used = np.unique(T)
	remap = -np.ones(len(V), np.int64)
	remap[used] = np.arange(len(used))
	return np.asarray(V)[used], remap[T]


def clip(V, T, f):
	"""The faces of (V, T) where f >= 0, cut exactly where it comes to 0."""
	V = list(map(tuple, V))
	f = list(f)
	cut_at = {}

	def mid(a, b):
		key = (min(a, b), max(a, b))
		if key not in cut_at:
			t = f[a] / (f[a] - f[b])
			pa, pb = np.array(V[a]), np.array(V[b])
			V.append(tuple(pa + (pb - pa) * t))
			f.append(0.0)
			cut_at[key] = len(V) - 1
		return cut_at[key]

	out = []
	for tri in T:
		ins = [f[v] >= 0 for v in tri]
		n = sum(ins)
		if n == 3:
			out.append(tuple(tri))
		elif n == 0:
			continue
		else:
			# Round the face from a corner kept: the polygon of it kept.
			poly = []
			for k in range(3):
				a, b = tri[k], tri[(k + 1) % 3]
				if f[a] >= 0:
					poly.append(a)
				if (f[a] >= 0) != (f[b] >= 0):
					poly.append(mid(a, b))
			for k in range(1, len(poly) - 1):
				out.append((poly[0], poly[k], poly[k + 1]))
	V = np.array(V)
	T = np.array(out, np.int64)
	used = np.unique(T)
	remap = -np.ones(len(V), np.int64)
	remap[used] = np.arange(len(used))
	return V[used], remap[T]


def split(V, T, f, *more):
	"""(V, T) cut along where f comes to 0, both sides kept - each face
	wholly on one side of it - and what else each point carries (`more`, as
	V) carried to the points made on the cut. Which side each face is on."""
	arrs = [list(map(tuple, V))] + [list(map(tuple, m)) for m in more]
	f = list(f)
	cut_at = {}

	def mid(a, b):
		key = (min(a, b), max(a, b))
		if key not in cut_at:
			t = f[a] / (f[a] - f[b])
			for arr in arrs:
				pa, pb = np.array(arr[a]), np.array(arr[b])
				arr.append(tuple(pa + (pb - pa) * t))
			f.append(0.0)
			cut_at[key] = len(f) - 1
		return cut_at[key]

	out, side = [], []
	for tri in T:
		pos = [f[v] > 0 for v in tri]
		neg = [f[v] < 0 for v in tri]
		if not any(pos) or not any(neg):
			out.append(tuple(tri))
			side.append(any(pos))
			continue
		for keep in (True, False):
			poly = []
			for k in range(3):
				a, b = tri[k], tri[(k + 1) % 3]
				if (f[a] > 0) == keep or f[a] == 0:
					poly.append(a)
				if (f[a] > 0 and f[b] < 0) or (f[a] < 0 and f[b] > 0):
					poly.append(mid(a, b))
			for k in range(1, len(poly) - 1):
				out.append((poly[0], poly[k], poly[k + 1]))
				side.append(keep)
	return [np.array(arr) for arr in arrs], np.array(out, np.int64), np.array(side)


# ---- into Blender and back ---------------------------------------------------------
def to_b(P):
	return np.stack([P[:, 1], -P[:, 0], P[:, 2]], axis=1) * M


def from_b(Pb):
	Pb = np.asarray(Pb) / M
	return np.stack([-Pb[:, 1], Pb[:, 0], Pb[:, 2]], axis=1)


def make(name, V, F):
	me = bpy.data.meshes.new(name)
	me.from_pydata(to_b(np.asarray(V)).tolist(), [], [tuple(int(x) for x in f) for f in F])
	me.update()
	ob = bpy.data.objects.new(name, me)
	bpy.context.collection.objects.link(ob)
	return ob


def select_only(ob):
	bpy.ops.object.select_all(action="DESELECT")
	ob.select_set(True)
	bpy.context.view_layer.objects.active = ob


def apply(ob, mod):
	select_only(ob)
	bpy.ops.object.modifier_apply(modifier=mod.name)


def tidy(ob, faces, smooth=2):
	"""Outward, smoothed a touch, brought down to about so many triangles."""
	select_only(ob)
	bpy.ops.object.mode_set(mode="EDIT")
	bpy.ops.mesh.select_all(action="SELECT")
	bpy.ops.mesh.normals_make_consistent(inside=False)
	bpy.ops.object.mode_set(mode="OBJECT")
	if smooth:
		lap = ob.modifiers.new("lap", "LAPLACIANSMOOTH")
		lap.iterations = smooth
		lap.lambda_factor = 0.5
		lap.use_volume_preserve = True
		apply(ob, lap)
	n = len(ob.data.polygons)
	dec = ob.modifiers.new("dec", "DECIMATE")
	dec.ratio = min(1.0, faces / max(1, n))
	apply(ob, dec)
	select_only(ob)
	bpy.ops.object.mode_set(mode="EDIT")
	bpy.ops.mesh.select_all(action="SELECT")
	bpy.ops.mesh.quads_convert_to_tris(quad_method="BEAUTY", ngon_method="BEAUTY")
	bpy.ops.object.mode_set(mode="OBJECT")
	# (Its slivers - what is brought down leaves some, a few of them turned
	# over on their neighbors - turned the better way across: hung, one of
	# them was a fold tucked into his shorts.)
	bm = bmesh.new()
	bm.from_mesh(ob.data)
	for _ in range(3):
		bmesh.ops.beautify_fill(bm, faces=bm.faces[:], edges=[e for e in bm.edges if e.is_manifold], method="AREA")
	bm.to_mesh(ob.data)
	bm.free()


def mesh_of(ob):
	me = ob.data
	V = from_b([v.co[:] for v in me.vertices])
	T = np.array([p.vertices[:] for p in me.polygons], np.int64)
	return V, T


# ---- his jersey --------------------------------------------------------------------
# (Let out from his skin and hung off his chest (see clothkit.chest_round),
# from HANG_TOP down drawn in to his waistband (see clothkit.tucked), a
# little fuller just over it as it hangs (J_BLOUSE: see hang); tucked in
# under the top of it this far - no further: what of it is down inside his
# shorts is held another way than they are, and comes out through them as he
# bends.)
J_EASE = 0.0032
J_BLOUSE = BAND_U + 0.024
J_TUCK = 0.007
J_FACES = int(os.environ.get("J_FACES", "2000"))


def smooth01(a, b, x):
	t = np.clip((x - a) / (b - a), 0, 1)
	return t * t * (3 - 2 * t)


def jersey():
	tree, _ = tree_of(kinds_mask({"torso", "neck"}))
	hem = BAND_U - J_TUCK
	lo, shape, X = grid((-0.16, -0.19, hem - 0.03), (0.16, 0.19, cut.CUT["top"] / HF + PELVIS_U + 0.03))
	print("jersey grid", shape, len(X), flush=True)
	d, _ = signed(tree, X, in_skin(lo, shape))
	body = d - J_EASE
	r = np.hypot(X[:, 0], X[:, 1])
	th = np.arctan2(X[:, 1], X[:, 0])
	u = X[:, 2]
	Rc = ck.chest_round(B, u, th) + J_EASE
	Rw = np.interp(th, ck.THS, ck.ring_at(B, BAND_U)) + J_EASE
	R = np.where(u < ck.HANG_TOP, ck.tucked(Rc, Rw, u, ck.HANG_TOP, BAND_U - 0.004), Rc)
	hang = ck.hung(r, R, u)
	F = smin(body, hang, 0.006).reshape(shape)
	V, Q = nets(F.astype(np.float32), lo, shape)
	T = np.concatenate([Q[:, [0, 1, 2]], Q[:, [0, 2, 3]]])
	# Cut: his neck and armholes, and his hem (tucked).
	U, S, Fw = cut.usf(V, J)
	f = np.minimum(cut.edge(U, S, Fw), (V[:, 2] - hem) * HF)
	V, T = biggest(*clip(V, T, f))
	ob = make("jersey", V, T)
	tidy(ob, J_FACES)
	return ob


# ---- his shorts -------------------------------------------------------------------
# (Hung from his waistband off his hips and his seat and
# round both his thighs; a leg round each thigh, from his hip down to the
# hem - today's, of the way to his knee (shortsEra.ts HEM_TODAY) - as loose
# at its top and at its hem as these, of his thigh's radius, and straight
# down from his hip on its outside: at its hem this much further in than
# his thigh goes, of its length. Their waistband stands this much prouder of
# him: his jersey goes in under it. A skirt, flared from his hips, a ledge
# round him where its legs began, till 2026-12-21.)
S_EASE = 0.0045
S_BAND = 0.0035
HEM = 0.84
LEG_R = (1.0, 1.16)
LEG_IN = 0.045
S_OFF = 0.03
LEG_TOP = 0.16
S_FACES = int(os.environ.get("S_FACES", "1550"))
S_CROTCH = 0.042
# (Stiffer hung than his jersey: a heavier knit, two layers of it - as limp,
# their legs crumpled in on themselves, a fold tucked under another.)
S_BEND = float(os.environ.get("S_BEND", "6.0"))
LEG_FROM = 0.02


def legs_axis(side):
	hip, knee = J["hip" + side], J["knee" + side]
	ax = knee - hip
	L = np.linalg.norm(ax)
	return hip, ax / L, L


def thigh_rings(side, x, y, at):
	"""How far out his thigh is round its middle line at each of `at` (of
	its length), each way (ck.THS, from x toward y)."""
	hip, ax, L = legs_axis(side)
	T = B.tris[kinds_mask(("shorts" + side, "thigh" + side, "shin" + side))]
	rows = []
	for t in at:
		p = ck.crossing(B.P, T, (B.P - hip) @ ax - t * L) - hip
		rows.append(ck.hull_round(ck.hull2(np.stack([p @ x, p @ y], axis=1)), ck.THS))
	return np.stack(rows)


def leg_of(side, X):
	"""How far out of a leg of his shorts each of X is: hung round his thigh
	off what stands out of it higher up - straight down from there, but on
	its inside, where it goes with his thigh - LEG_R of that, and in at its
	outside (LEG_IN); from under his seat (LEG_TOP), not off it."""
	hip, ax, L = legs_axis(side)
	into = np.array([0.0, 1.0 if side == "R" else -1.0, 0.0])
	into -= ax * into.dot(ax)
	into /= np.linalg.norm(into)
	fwd = np.cross(ax, into)
	ts = np.arange(0.0, HEM + 0.12, 0.02)
	R = thigh_rings(side, into, fwd, ts)
	out = smooth01(0.7, -0.3, np.cos(ck.THS))
	R = ck.evenly(R + (np.maximum.accumulate(R) - R) * out, 4)
	R = R * (LEG_R[0] + (LEG_R[1] - LEG_R[0]) * np.clip(ts / HEM, 0, 1))[:, None] + S_EASE
	R -= S_OFF * smooth01(LEG_TOP, 0, ts)[:, None]
	dd = X - hip
	a = dd @ ax / L
	x, y = dd @ into - np.clip(a / HEM, 0, 1) * LEG_IN * L, dd @ fwd
	return np.maximum(np.hypot(x, y) - ck.table(ts, R, a, np.arctan2(y, x)), np.maximum(-a, a - HEM - 0.08) * L)


def shorts():
	knee_u = min(J["kneeR"][2], J["kneeL"][2])
	hip_u = J["hipR"][2]
	hem_u = hip_u + (knee_u - hip_u) * HEM
	lo, shape, X = grid((-0.13, -0.22, hem_u - 0.04), (0.13, 0.22, BAND_U + 0.02))
	print("shorts grid", shape, len(X), flush=True)
	r = np.hypot(X[:, 0], X[:, 1])
	th = np.arctan2(X[:, 1], X[:, 0])
	u = X[:, 2]
	# His seat: from his waistband, snug round him, down over his hips and
	# round both his legs to his crotch.
	crotch_u = hip_u - S_CROTCH
	us = np.arange(crotch_u - 0.04, BAND_U + 0.024, 0.004)
	him = np.stack([ck.ring_at(B, max(x, crotch_u), ("torso", "shortsR", "shortsL")) for x in us])
	him = ck.evenly(ck.over(us, him), 6)
	proud = S_BAND * smooth01(BAND_U - 0.03, BAND_U - 0.014, u)
	off = S_OFF * smooth01(crotch_u + 0.01, crotch_u - 0.03, u)
	F = np.maximum(r - (ck.table(us, him, u, th) + S_EASE + proud - off), crotch_u - 0.03 - u)
	for side in "RL":
		F = smin(F, leg_of(side, X), 0.008)
	F = F.reshape(shape)
	V, Q = nets(F.astype(np.float32), lo, shape)
	T = np.concatenate([Q[:, [0, 1, 2]], Q[:, [0, 2, 3]]])
	# Cut: the top of his waistband, and each hem.
	f = (BAND_U - V[:, 2]) * HF
	for side in "RL":
		hip, ax, L = legs_axis(side)
		a = (V - hip) @ ax / L
		on = V[:, 1] < 0 if side == "R" else V[:, 1] >= 0
		f = np.where(on, np.minimum(f, (HEM - a) * L * HF), f)
	V, T = clip(V, T, f)
	ob = make("shorts", V, T)
	tidy(ob, S_FACES)
	return ob


# ---- his thighs under them ---------------------------------------------------------
# In these a thigh of each, from his hip down to a little past where his own
# is drawn too (today's hem: his own is drawn whatever he wears): his own
# as he was sculpted, in rings (a round tube stood in for it, jutting out of
# the skin under it at the hem, till 2026-12-21).
THIGH_RINGS = 14
THIGH_ROUND = 18
THIGH_A = (0.0, 0.9)


# (So much thinner than his own all the way down: never seen but up the leg
# of his shorts, and as thick as it, bent, it came out through them - at
# its top, through the crease at his hip, most of all.)
THIGH_IN = 0.005
THIGH_TOP = (0.4, 0.1, 0.005)


def thighs():
	V = []
	T = []
	for side in "RL":
		hip, ax, L = legs_axis(side)
		f = np.array([1.0, 0, 0]) - ax * ax[0]
		f /= np.linalg.norm(f)
		s_ = np.cross(ax, f)
		first = len(V)
		ring_a = np.linspace(*THIGH_A, THIGH_RINGS)
		R = thigh_rings(side, f, s_, ring_a)
		for i, a in enumerate(ring_a):
			for k in range(THIGH_ROUND):
				t = 2 * np.pi * k / THIGH_ROUND
				r = np.interp(t if t <= np.pi else t - 2 * np.pi, ck.THS, R[i])
				r -= THIGH_IN + THIGH_TOP[2] * smooth01(THIGH_TOP[0], THIGH_TOP[1], a)
				V.append(hip + ax * a * L + (f * np.cos(t) + s_ * np.sin(t)) * r)
		for i in range(THIGH_RINGS - 1):
			for k in range(THIGH_ROUND):
				a = first + i * THIGH_ROUND + k
				b = first + i * THIGH_ROUND + (k + 1) % THIGH_ROUND
				c, d = a + THIGH_ROUND, b + THIGH_ROUND
				T += [(a, b, d), (a, d, c)]
	ob = make("thighs", np.array(V), np.array(T))
	select_only(ob)
	bpy.ops.object.mode_set(mode="EDIT")
	bpy.ops.mesh.select_all(action="SELECT")
	bpy.ops.mesh.normals_make_consistent(inside=False)
	bpy.ops.object.mode_set(mode="OBJECT")
	return ob


# ---- the body, for the cloth to hang on ------------------------------------------
# (As he is in them: his own shorts off, his thighs under them on.)
def body_ob():
	low = (B.P[B.tris][:, :, 2].max(axis=1) < BAND_U - 0.01) & kinds_mask({"torso"})
	keep = ~kinds_mask({"shortsR", "shortsL"}) & ~low
	ob = make("body", B.P, B.tris[keep])
	for p in ob.data.polygons:
		p.use_smooth = True
	return ob


# ---- hung as cloth ---------------------------------------------------------------
# Each garment let fall from where it is held - the jersey from the tops of
# his shoulders and its tucked hem, the shorts from their waistband - onto
# him (his skin, arms and all, a collision), with gravity, a little fuller
# than it was made where it hangs (so it falls into folds): so many frames
# of a second's 24.
FRAMES = int(os.environ.get("FRAMES", "48"))


def hang(ob, held, fuller, mass=0.12, tension=12.0, bend=float(os.environ.get('BEND', '2.0')), shrink=-0.035):
	V, _ = mesh_of(ob)
	g = ob.vertex_groups.new(name="held")
	f = ob.vertex_groups.new(name="fuller")
	for i, p in enumerate(V):
		w = float(held(p))
		if w > 0:
			g.add([i], w, "REPLACE")
		w = float(fuller(p))
		if w > 0:
			f.add([i], w, "REPLACE")
	cl = ob.modifiers.new("cloth", "CLOTH")
	st = cl.settings
	st.quality = 10
	st.mass = mass
	st.tension_stiffness = tension
	st.compression_stiffness = tension
	st.shear_stiffness = tension * 0.5
	st.bending_stiffness = bend
	st.air_damping = 2.0
	st.vertex_group_mass = "held"
	st.pin_stiffness = 1.0
	st.vertex_group_shrink = "fuller"
	st.shrink_min = shrink
	cs = cl.collision_settings
	cs.use_collision = True
	cs.distance_min = 0.004
	cs.use_self_collision = True
	cs.self_distance_min = 0.003
	cl.point_cache.frame_start = 1
	cl.point_cache.frame_end = FRAMES
	return cl


bpy.ops.wm.read_factory_settings(use_empty=True)
body = body_ob()
col = body.modifiers.new("col", "COLLISION")
body.collision.thickness_outer = 0.003
body.collision.cloth_friction = 5.0
jer = jersey()
sho = shorts()
thi = thighs()
tc = thi.modifiers.new("col", "COLLISION")
thi.collision.thickness_outer = 0.003


def seat_of(sho):
	"""What his shorts' seat hangs on (his hips, in them): the seat as made, a
	little in from it."""
	me = sho.data.copy()
	ob = bpy.data.objects.new("seat", me)
	bpy.context.collection.objects.link(ob)
	bm = bmesh.new()
	bm.from_mesh(me)
	lowest = (J["hipR"][2] - S_CROTCH + 0.01) * M
	bmesh.ops.delete(bm, geom=[v for v in bm.verts if v.co.z < lowest], context="VERTS")
	bm.normal_update()
	for v in bm.verts:
		v.co -= v.normal * 0.005
	bm.to_mesh(me)
	bm.free()
	ob.modifiers.new("col", "COLLISION")
	ob.collision.thickness_outer = 0.002
	return ob


seat = seat_of(sho)
TOP_U = cut.CUT["top"] / HF + PELVIS_U
# (Where each point of each garment was as made, before it hung: its print
# goes there - see garments.py paint.)
made = {ob.name: mesh_of(ob)[0] for ob in (jer, sho, thi)}
if SIM:
	jc = hang(
		jer,
		lambda p: max(smooth01(TOP_U - 0.03, TOP_U - 0.012, p[2]), 1 - smooth01(BAND_U - 0.004, BAND_U + 0.004, p[2])),
		lambda p: smooth01(ck.HANG_TOP, J_BLOUSE, p[2]) * smooth01(BAND_U, J_BLOUSE, p[2]),
	)
	sc = hang(
		sho,
		lambda p: smooth01(BAND_U - 0.02, BAND_U - 0.008, p[2]),
		lambda p: 0.0,
		bend=S_BEND,
	)
	scene = bpy.context.scene
	scene.frame_start = 1
	scene.frame_end = FRAMES
	for fr in range(1, FRAMES + 1):
		scene.frame_set(fr)
	for ob, cl in ((jer, jc), (sho, sc)):
		apply(ob, cl)
	print("hung", FRAMES, "frames", flush=True)
# ---- out --------------------------------------------------------------------------
# Each garment's parts (see sculptGl.ts garb): what the game paints it as.
PART = {"jersey": 16, "shorts": 17, "thighs": 18, "tee": 19}
# The faces of him each is held by (its weights his there - garments.py).
HELD_BY = {
	"jersey": {"torso", "neck"},
	"shorts": {"torso", "shortsR", "shortsL"},
	"thighs": {"shortsR", "shortsL", "thighR", "thighL"},
}


def bound(V, T, names):
	"""The face of him under each point, and where on it (barycentric)."""
	mask = kinds_mask(names)
	faces = np.nonzero(mask)[0]
	tree = BVHTree.FromPolygons([tuple(p) for p in B.P], [tuple(int(x) for x in B.tris[f]) for f in faces])
	bf = np.zeros(len(V), np.int64)
	bc = np.zeros((len(V), 3))
	for i, p in enumerate(V):
		loc, _, idx, _ = tree.find_nearest(Vector(p))
		f = faces[idx]
		a, b, c = B.P[B.tris[f]]
		q = np.array(loc)
		v0, v1, v2 = b - a, c - a, q - a
		d00, d01, d11 = v0 @ v0, v0 @ v1, v1 @ v1
		d20, d21 = v2 @ v0, v2 @ v1
		den = d00 * d11 - d01 * d01
		w1 = (d11 * d20 - d01 * d21) / den
		w2 = (d00 * d21 - d01 * d20) / den
		w = np.clip([1 - w1 - w2, w1, w2], 0, 1)
		bf[i] = f
		bc[i] = w / w.sum()
	return bf, bc


def edge_dist(V, T, from_edge):
	"""How far over the garment each point is from its open edges where
	from_edge(point) (heights; Dijkstra along its edges)."""
	import heapq

	es = {}
	for t in T:
		for k in range(3):
			a, b = int(t[k]), int(t[(k + 1) % 3])
			key = (min(a, b), max(a, b))
			es[key] = es.get(key, 0) + 1
	nb = [[] for _ in range(len(V))]
	for (a, b), n in es.items():
		L = float(np.linalg.norm(V[a] - V[b]))
		nb[a].append((b, L))
		nb[b].append((a, L))
	edge_pts = {v for (a, b), n in es.items() if n == 1 for v in (a, b) if from_edge(V[v])}
	dist = np.full(len(V), 9.0)
	h = [(0.0, v) for v in edge_pts]
	for _, v in h:
		dist[v] = 0.0
	heapq.heapify(h)
	while h:
		d, v = heapq.heappop(h)
		if d > dist[v]:
			continue
		for w, L in nb[v]:
			if d + L < dist[w]:
				dist[w] = d + L
				heapq.heappush(h, (d + L, w))
	return dist


def neighbours(T, n):
	"""Each point's neighbours over the faces, and along its open edge if it
	is on one."""
	es = {}
	for t in T:
		for k in range(3):
			a, b = int(t[k]), int(t[(k + 1) % 3])
			key = (min(a, b), max(a, b))
			es[key] = es.get(key, 0) + 1
	nb = [[] for _ in range(n)]
	rim = [[] for _ in range(n)]
	for (a, b), c in es.items():
		nb[a].append(b)
		nb[b].append(a)
		if c == 1:
			rim[a].append(b)
			rim[b].append(a)
	return nb, rim


def taubin(F, nbs, n, lam=0.5, mu=-0.53):
	"""F (a point's worth each) smoothed over nbs (Taubin: no smaller for
	it); a point with none kept."""
	F = F.copy()
	for _ in range(n):
		for f in (lam, mu):
			L = np.array([F[w].mean(axis=0) - F[v] if w else np.zeros(3) for v, w in enumerate(nbs)])
			F = F + f * L
	return F


SMOOTH = int(os.environ.get("SMOOTH", "10"))


def settled(V, made, T):
	"""The cloth as hung with its crinkles smoothed out, its folds kept -
	and as made with its open edges smoothed along themselves. Only how far
	each point fell from where it was made is smoothed, never where it is
	over the cloth: what is printed on it (painted where it was made - see
	garments.py paint) goes over its folds unbroken."""
	nb, rim = neighbours(T, len(V))
	edge = taubin(made, [r if r else [] for r in rim], SMOOTH)
	V = V + (edge - made)
	made = edge
	fell = taubin(V - made, [r if r else w for w, r in zip(nb, rim)], SMOOTH)
	return made + fell, made


KIND_NAMES = list(B.KINDS)
garments = {}
hip_u = J["hipR"][2]
for ob in (jer, sho, thi):
	for p in ob.data.polygons:
		p.use_smooth = True
	V, T = mesh_of(ob)
	if SIM and ob is not thi:
		V, made[ob.name] = settled(V, made[ob.name], T)
		ob.data.vertices.foreach_set("co", np.asarray(to_b(V), np.float32).ravel())
	name = ob.name
	bf, bc = bound(V, T, HELD_BY[name])
	cen = V[T].mean(axis=1)
	if name == "jersey":
		kind = np.full(len(T), KIND_NAMES.index("torso"))
		dist = edge_dist(V, T, lambda p: p[2] > BAND_U + 0.01)
	elif name == "shorts":
		# (Its legs from just below his hips - each down its own thigh - as the
		# body's shorts are; its seat his trunk's, painted by how high it is.
		# Cut where they meet as made, so that what is painted on each meets
		# what is on the other along a seam, as it is sewn.)
		def leg_a(p):
			out = np.empty(len(p))
			for side in "RL":
				hip, ax, L = legs_axis(side)
				on = (p[:, 1] < 0) if side == "R" else (p[:, 1] >= 0)
				out[on] = ((p[on] - hip) @ ax / L) - LEG_FROM
			return out

		mk = made[name]
		(V, mk), T, _ = split(V, T, mk[:, 1], mk)
		(V, mk), T, leg = split(V, T, leg_a(mk), mk)
		made[name] = mk
		bf, bc = bound(V, T, HELD_BY[name])
		mc = mk[T].mean(axis=1)
		kind = np.where(leg & (mc[:, 1] < 0), KIND_NAMES.index("shortsR"), KIND_NAMES.index("torso"))
		kind = np.where(leg & (mc[:, 1] >= 0), KIND_NAMES.index("shortsL"), kind)
		dist = edge_dist(V, T, lambda p: p[2] < hip_u)
	else:
		kind = np.where(cen[:, 1] < 0, KIND_NAMES.index("thighR"), KIND_NAMES.index("thighL"))
		dist = np.full(len(V), 9.0)
	garments[name] = dict(V=V, T=T, kind=kind, part=np.full(len(V), PART[name]), dist=dist, bface=bf, bary=bc, made=made[name])
	print(name, "points", len(V), "faces", len(T), "kinds", sorted({KIND_NAMES[k] for k in kind}), flush=True)


# ---- a T-shirt under his jersey ----------------------------------------------------
# (Worn by a player whose gear has one - figure.ts Gear.tee: what of it
# shows is its short sleeves out of his armholes, its crew collar round the
# bottom of his neck, and its front in the V of his jersey's neck. His skin
# let out a little, his upper arms each in a sleeve looser than that, out
# to its hem so far down from his shoulder toward his elbow; cut round his
# neck there, and at his waistband - and none of it more than T_UNDER in
# under his jersey kept: nothing of it is seen there, and his skin under it
# is not drawn either (garments.py).)
T_EASE = 0.0012
T_HEM = 0.52
# (How much looser than his arm a sleeve is: from this far down it (none
# above, over his shoulder and in his armpit, where it is his skin let out
# as the rest of it is), and at its hem - and how much more round its hem,
# flared as a sleeve hangs.)
T_SLEEVE = (0.04, 0.22, 0.0035, 0.006)
T_FLARE = 0.0015
# (Its collar: how high at the middle of his neck, how much lower for
# each height forward of it - lower at his throat than at his nape.)
T_NECK = (0.7305, 0.32)
T_UNDER = 0.016
T_FACES = int(os.environ.get("T_FACES", "1800"))
T_SMOOTH = int(os.environ.get("T_SMOOTH", "4"))
T_KINDS = {"torso", "neck", "upperR", "upperL"}


def arm_of(s):
	"""His upper arm's axis: its shoulder, which way, how long."""
	sh, el = J["shoulder" + s], J["elbow" + s]
	ax = el - sh
	L = float(np.linalg.norm(ax))
	return sh, ax / L, L


def along_arm(X, s):
	"""How far along his upper arm (0 his shoulder, 1 his elbow) and how far
	out from its axis each of X is."""
	sh, ax, L = arm_of(s)
	q = X - sh
	a = q @ ax
	r = np.linalg.norm(q - np.outer(a, ax), axis=1)
	return a / L, r


def arm_round(s):
	"""How far his upper arm's skin is from its axis, along it."""
	pts = np.unique(B.tris[kinds_mask({"upper" + s})])
	a, r = along_arm(B.P[pts], s)
	at = np.linspace(-0.1, 0.9, 11)
	rr = np.array([np.median(r[(a >= x - 0.06) & (a < x + 0.06)]) for x in at])
	return at, rr


def sleeve_cut(V):
	"""How far in from each sleeve's hem (heights; less than none, past it),
	for the points of either upper arm."""
	f = np.full(len(V), 9.0)
	for s in "RL":
		_, _, L = arm_of(s)
		a, r = along_arm(V, s)
		mine = (r < 0.09) & ((V[:, 1] < 0) if s == "R" else (V[:, 1] >= 0)) & (a > 0.2)
		f = np.where(mine, (T_HEM - a) * L, f)
	return f


def neck_cut(V):
	return T_NECK[0] - T_NECK[1] * V[:, 0] - V[:, 2]


def under_jersey(V, jer):
	"""How far in under his jersey each of V is (as garments.py's cover):
	the jersey's point nearest it, how far that is from its open edges,
	less how far along it the point is from it."""
	JV, JT, jd = jer["V"], jer["T"], jer["dist"]
	tree = BVHTree.FromPolygons([tuple(p) for p in JV], [tuple(int(x) for x in t) for t in JT])
	out = np.empty(len(V))
	for i, p in enumerate(V):
		loc, nrm, f, dist = tree.find_nearest(Vector(p))
		a, b, c = JV[JT[f]]
		q = np.array(loc)
		v0, v1, v2 = b - a, c - a, q - a
		d00, d01, d11 = v0 @ v0, v0 @ v1, v1 @ v1
		d20, d21 = v2 @ v0, v2 @ v1
		den = d00 * d11 - d01 * d01
		w1 = (d11 * d20 - d01 * d21) / den
		w2 = (d00 * d21 - d01 * d20) / den
		w = np.clip([1 - w1 - w2, w1, w2], 0, 1)
		w /= w.sum()
		off = p - q
		n = np.array(nrm)
		along = np.sqrt(max(0.0, float(off @ off) - float(off @ n) ** 2))
		out[i] = float(w @ jd[JT[f]]) - along
	return out


def tee(jer):
	tree, _ = tree_of(kinds_mask(T_KINDS))
	hem = BAND_U - J_TUCK
	lo, shape, X = grid((-0.085, -0.215, hem - 0.01), (0.085, 0.215, T_NECK[0] + 0.035))
	print("tee grid", shape, len(X), flush=True)
	d, _ = signed(tree, X, in_skin(lo, shape))
	F = d - T_EASE
	for s in "RL":
		at, rr = arm_round(s)
		a, r = along_arm(X, s)
		loose = smooth01(T_SLEEVE[0], T_SLEEVE[1], a) * (
			T_SLEEVE[2] + (T_SLEEVE[3] - T_SLEEVE[2]) * np.clip((a - T_SLEEVE[1]) / (T_HEM - T_SLEEVE[1]), 0, 1)
		)
		loose += T_FLARE * smooth01(T_HEM - 0.2, T_HEM, a)
		R = np.interp(a, at, rr) + T_EASE + loose
		on = ((X[:, 1] < 0) if s == "R" else (X[:, 1] >= 0)) & (a > T_SLEEVE[0]) & (a < T_HEM + 0.15)
		F = np.where(on, smin(F, r - R, 0.004), F)
	V, Q = nets(F.reshape(shape).astype(np.float32), lo, shape)
	T = np.concatenate([Q[:, [0, 1, 2]], Q[:, [0, 2, 3]]])
	# (Smoothed whole, before it is cut: smoothed after, the slivers its
	# cuts leave along its hems were drawn out into spikes.)
	V = taubin(V, neighbours(T, len(V))[0], T_SMOOTH)
	f = np.minimum(np.minimum(neck_cut(V), sleeve_cut(V)), V[:, 2] - hem)
	V, T = clip(V, T, f)
	# (None of it deep in under his jersey.)
	under = under_jersey(V, jer)
	T = T[(under[T] < T_UNDER).any(axis=1)]
	used = np.unique(T)
	remap = -np.ones(len(V), np.int64)
	remap[used] = np.arange(len(used))
	V, T = V[used], remap[T]
	ob = make("tee", V, T)
	tidy(ob, T_FACES, 0)
	for p in ob.data.polygons:
		p.use_smooth = True
	return ob


def tee_edge(V):
	"""Its open edges that are its own - its collar, its sleeves' hems - not
	where it was cut off under his jersey."""
	return lambda p: abs(neck_cut(p[None])[0]) < 0.004 or abs(sleeve_cut(p[None])[0]) < 0.004


if os.environ.get("TEE", "1") == "1":
	te = tee(garments["jersey"])
	V, T = mesh_of(te)
	bf, bc = bound(V, T, T_KINDS)
	dist = edge_dist(V, T, tee_edge(V))
	garments["tee"] = dict(V=V, T=T, kind=np.full(len(T), KIND_NAMES.index("torso")), part=np.full(len(V), PART["tee"]), dist=dist, bface=bf, bary=bc, made=V.copy())
	print("tee points", len(V), "faces", len(T), flush=True)
bpy.ops.wm.save_as_mainfile(filepath=os.path.join(OUT, "clothes.blend"))
np.savez(
	os.path.join(OUT, "clothes.npz"),
	names=np.array(list(garments)),
	**{f"{g}_{k}": v for g, d in garments.items() for k, v in d.items()},
)
print("saved", OUT)
