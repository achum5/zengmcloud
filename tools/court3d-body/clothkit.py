# A TOOL, not part of the game: what making a garment as cloth takes, for
# staff.py (the officials' and the coaches' clothes) - the same ways
# clothes.py makes the players' uniform: a solid round him taken off a grid
# (surface nets), cut where it is cut, smoothed and brought down to so many
# faces in Blender, hung as cloth, its crinkles smoothed out, and the face
# of him under each of its points found (for its weights).
#
# Heights throughout (his height 1), his own frame: f forward, s his left,
# u up from the floor. Run inside Blender (bpy).
import heapq

import bmesh
import bpy
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

# Blender's units: meters (his height 6.5 ft).
M = 6.5 * 0.3048
# The body's own faces, by their wear in the bake (see meshBody.ts WEAR):
# always, bare, and the skin under the tee - not his uniform's (2) or the
# tee's own (4).
BODY_WEAR = (0, 1, 5)


def smooth01(a, b, x):
	t = np.clip((x - a) / (b - a), 0, 1)
	return t * t * (3 - 2 * t)


def smin(a, b, k):
	h = np.maximum(k - np.abs(a - b), 0) / k
	return np.minimum(a, b) - h * h * k / 4


def smax(a, b, k):
	return -smin(-a, -b, k)


# A shirt tucked in - a jersey, an official's shirt - held at the round of
# his chest (his lats, his shoulder blades) and by the waistband it is
# tucked into, drawn in from the one to the other all the way down, as
# cloth held at both is: fuller than a straight line between them, the
# more so the lower, never hung straight down and gathered in only at the
# band - a shelf over it, on a man narrower at his waist than his chest, as
# an athlete is (2026-12-16). How round it is at u (heights), between
# Rc (from `top` up) and Rw (at `band`): the higher this, the sooner it is
# drawn in.
TUCK_FULL = 0.7


def tucked(Rc, Rw, u, top, band):
	x = np.clip((u - band) / (top - band), 0, 1)
	return Rw + (Rc - Rw) * x**TUCK_FULL


def kinds_mask(B, names):
	return np.array([k in names for k in B.kind_name]) & np.isin(B.wear, BODY_WEAR)


def tree_of(B, mask):
	tris = B.tris[mask]
	used = np.unique(tris)
	remap = -np.ones(B.N, np.int64)
	remap[used] = np.arange(len(used))
	return BVHTree.FromPolygons([tuple(p) for p in B.P[used]], [tuple(int(x) for x in f) for f in remap[tris]])


def signed(tree, X):
	"""Signed distance from each of X to the faces in tree, out of him > 0."""
	fn = tree.find_nearest
	d = np.empty(len(X))
	for i, p in enumerate(X):
		loc, nrm, _, dist = fn(Vector(p))
		if loc is None:
			d[i] = 1.0
			continue
		s = (p[0] - loc[0]) * nrm[0] + (p[1] - loc[1]) * nrm[1] + (p[2] - loc[2]) * nrm[2]
		d[i] = dist if s >= 0 else -dist
	return d


def grid(lo, hi, G):
	lo = np.array(lo, float)
	hi = np.array(hi, float)
	shape = np.ceil((hi - lo) / G).astype(int) + 1
	ax = [lo[d] + G * np.arange(shape[d]) for d in range(3)]
	X = np.stack(np.meshgrid(*ax, indexing="ij"), axis=-1).reshape(-1, 3)
	return lo, shape, X


def nets(F, lo, shape, G):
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
	return V, np.concatenate([Q[:, [0, 1, 2]], Q[:, [0, 2, 3]]])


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


def largest(V, T):
	"""Only the biggest connected piece of (V, T): a cut leaves crumbs."""
	parent = np.arange(len(V))

	def find(x):
		while parent[x] != x:
			parent[x] = parent[parent[x]]
			x = parent[x]
		return x

	for t in T:
		a = find(t[0])
		for v in t[1:]:
			b = find(v)
			if a != b:
				parent[b] = a
	roots = np.array([find(t[0]) for t in T])
	keep = roots == np.bincount(roots).argmax()
	T = T[keep]
	used = np.unique(T)
	remap = -np.ones(len(V), np.int64)
	remap[used] = np.arange(len(used))
	return V[used], remap[T]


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


def outward(ob):
	select_only(ob)
	bpy.ops.object.mode_set(mode="EDIT")
	bpy.ops.mesh.select_all(action="SELECT")
	bpy.ops.mesh.normals_make_consistent(inside=False)
	bpy.ops.object.mode_set(mode="OBJECT")


def tidy(ob, faces, smooth=2, longest=None):
	"""Outward, smoothed a touch, brought down to about so many triangles
	(and, if given, none of their edges longer than `longest` - heights:
	where it is flattest it is brought down to a few long thin faces, that
	bend badly and paint badly - those cut in two)."""
	outward(ob)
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
	if longest:
		for _ in range(8):
			bm = bmesh.new()
			bm.from_mesh(ob.data)
			# (Its edges turned first to make its faces as even as they
			# can be: a long thin face cut in two is two more, and so on -
			# over a body with fewer bumps to hold its faces, a T-shirt came
			# out of it with 1.7 times as many faces, 2026-12-16.)
			bmesh.ops.beautify_fill(bm, faces=bm.faces[:], edges=bm.edges[:])
			cut = [e for e in bm.edges if e.calc_length() > longest * M]
			if cut:
				bmesh.ops.subdivide_edges(bm, edges=cut, cuts=1)
				bmesh.ops.triangulate(bm, faces=bm.faces[:], quad_method="BEAUTY", ngon_method="BEAUTY")
			bm.to_mesh(ob.data)
			bm.free()
			if not cut:
				break
		ob.data.update()
	# (No two of its points in one place, no face of no size: cut through
	# where its skin's points are, it can be left with two together - an
	# edge of no length the cloth can't hang from (the jean jacket flew
	# apart round his hips over the human body, 2026-12-16).)
	bm = bmesh.new()
	bm.from_mesh(ob.data)
	bmesh.ops.remove_doubles(bm, verts=bm.verts[:], dist=1e-5 * M)
	bmesh.ops.dissolve_degenerate(bm, edges=bm.edges[:], dist=1e-5 * M)
	bmesh.ops.triangulate(bm, faces=[f for f in bm.faces if len(f.verts) > 3], quad_method="BEAUTY", ngon_method="BEAUTY")
	bm.to_mesh(ob.data)
	bm.free()
	ob.data.update()


def mesh_of(ob):
	me = ob.data
	V = from_b([v.co[:] for v in me.vertices])
	T = np.array([p.vertices[:] for p in me.polygons], np.int64)
	return V, T


def collider(name, V, T, thick=0.003, friction=5.0):
	ob = make(name, V, T)
	for p in ob.data.polygons:
		p.use_smooth = True
	ob.modifiers.new("col", "COLLISION")
	ob.collision.thickness_outer = thick
	ob.collision.cloth_friction = friction
	return ob


def shell_of(ob, name, inset=0.005, below=None):
	"""A collider of a garment as hung (for what goes over it), a little in
	from it - all of it, or only what is above `below` (heights)."""
	me = ob.data.copy()
	sh = bpy.data.objects.new(name, me)
	bpy.context.collection.objects.link(sh)
	bm = bmesh.new()
	bm.from_mesh(me)
	if below is not None:
		bmesh.ops.delete(bm, geom=[v for v in bm.verts if v.co.z < below * M], context="VERTS")
	bm.normal_update()
	for v in bm.verts:
		v.co -= v.normal * inset * M
	bm.to_mesh(me)
	bm.free()
	sh.modifiers.new("col", "COLLISION")
	sh.collision.thickness_outer = 0.002
	return sh


# ---- hung as cloth ---------------------------------------------------------------
# (How far a cloth keeps off what it falls on, of its own: meters.)
CLOTH_GAP = 0.004


def hang(ob, held, fuller, frames, mass=0.12, tension=12.0, bend=2.0, shrink=-0.035, quality=10):
	"""Let a garment fall from where it is held onto him: held(p) how much
	each point is pinned (0 - 1), fuller(p) how much fuller than made it
	hangs there (so it falls into folds)."""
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
	st.quality = quality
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
	cs.distance_min = CLOTH_GAP
	cs.use_self_collision = True
	cs.self_distance_min = 0.003
	cl.point_cache.frame_start = 1
	cl.point_cache.frame_end = frames
	return cl


def run(frames):
	scene = bpy.context.scene
	scene.frame_start = 1
	scene.frame_end = frames
	for fr in range(1, frames + 1):
		scene.frame_set(fr)


# ---- after it hangs ----------------------------------------------------------------
def edges_of(T):
	es = {}
	for t in T:
		for k in range(3):
			a, b = int(t[k]), int(t[(k + 1) % 3])
			key = (min(a, b), max(a, b))
			es[key] = es.get(key, 0) + 1
	return es


def edge_dist(V, T, from_edge):
	"""How far over the garment each point is from its open edges where
	from_edge(point) (Dijkstra along its edges)."""
	es = edges_of(T)
	nb = [[] for _ in range(len(V))]
	for a, b in es:
		L = float(np.linalg.norm(V[a] - V[b]))
		nb[a].append((b, L))
		nb[b].append((a, L))
	dist = np.full(len(V), 9.0)
	h = []
	for (a, b), n in es.items():
		if n == 1:
			for v in (a, b):
				if from_edge(V[v]) and dist[v] > 0:
					dist[v] = 0.0
					h.append((0.0, v))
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
	nb = [[] for _ in range(n)]
	rim = [[] for _ in range(n)]
	for (a, b), c in edges_of(T).items():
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


def settled(V, made, T, n=10):
	"""The cloth as hung with its crinkles smoothed out, its folds kept -
	and as made with its open edges smoothed along themselves. Only how far
	each point fell from where it was made is smoothed: what is printed on
	it (painted where it was made) goes over its folds unbroken."""
	nb, rim = neighbours(T, len(V))
	edge = taubin(made, [r if r else [] for r in rim], n)
	V = V + (edge - made)
	made = edge
	fell = taubin(V - made, [r if r else w for w, r in zip(nb, rim)], n)
	return made + fell, made


def bound(B, V, mask):
	"""The face of him (of those in mask) under each point, and where on it
	(barycentric)."""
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
