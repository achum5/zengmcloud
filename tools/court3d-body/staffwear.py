# A TOOL, not part of the game: the officials' and the coaches' clothes
# (staff.py) put on the baked body (bake.py ... shade.py), written to a file
# of their own - src/ui/views/LiveGame/court3d/staffMesh.data.ts - that the
# court puts after the body's points as it loads (see meshBody.ts).
#
# As garments.py puts the players' uniform on: each point of a garment is
# held by the pieces that hold the skin under it (the face of him staff.py
# found there, its corners' weights by where on it the point is) - none of
# his legs' for what hangs from his trunk (a jacket over his seat is not
# pulled about by his knee coming up), his hips' alone up in his trousers'
# waistband, his shirt where it goes in under them held as they are. On
# each point which garment it is and how far from its open edges (see
# sculptGl.ts garb), and where it was as made, before it hung as cloth (its
# print painted there).
#
# And for each face of the body, which of these garments hide it (a bit
# each, by STAFF_GARMENTS' order): his skin this far under one, never seen
# in it (see garments.py cover) - nor seen in under its open edges (see
# seen.py). And the shade of each garment's creases, baked as shade.py
# bakes the body's - in the outfit it is worn in.
#
#   blender -b --factory-startup --python tools/court3d-body/staffwear.py -- \
#     out/staff.npz src/ui/views/LiveGame/court3d/bodyMesh.data.ts \
#     src/ui/views/LiveGame/court3d/staffMesh.data.ts [spec.py]
#
# (Another set of clothes made the same way - a sport's own uniform: see
# tools/court3d-football/gearwear.py - says in spec.py what is in it: any of
# the names in SPEC below, in place of theirs.)
import base64
import json
import math
import os
import re
import runpy
import sys

import bpy  # noqa: F401 (mathutils comes with it)
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import clothkit as ck  # noqa: E402
import cut  # noqa: E402
import rest  # noqa: E402
import seen  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
NPZ, DATA, OUT = argv[0], argv[1], argv[2]
B = rest.Body(DATA)
assert (B.wear == 2).any(), "the body without its uniform: bake it all again first (see build.sh)"
Z = np.load(NPZ)
HAVE = [str(n) for n in Z["names"]]
# The garments, in this order (their bits in `hide`), and what each outfit
# is made of (see meshBody.ts STAFF_WEAR).
SPEC = {
	"GARMENTS": ["trousers", "refShirt", "jacket", "collar", "quarterZip"],
	"OUTFITS": {
		"ref": ["trousers", "refShirt"],
		"suit": ["trousers", "jacket", "collar"],
		"quarterZip": ["trousers", "quarterZip"],
	},
	# (Which of them is his legs', and which goes in under its waistband.)
	"LEGS": "trousers",
	"TUCKED": "refShirt",
	# What each goes over: the body's kinds it can hide.
	"UNDER": {
		"trousers": {"torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"},
		"refShirt": {"torso", "upperR", "upperL"},
		"jacket": {"torso", "upperR", "upperL", "foreR", "foreL"},
		"collar": set(),
		"quarterZip": {"torso", "upperR", "upperL", "foreR", "foreL"},
	},
	# (All of a face of him this far under it, hidden: see below.)
	"UNDER_IN": 0.01,
	# Its own way of holding a garment's points, or of marking them for the
	# paint (name, Z, W or None): what it gives back in place of what is
	# worked out here (None, that).
	"hold": lambda name, Z, W, B: None,
	"mark": lambda name, Z, B: None,
	"NAME": "STAFF_DATA",
	"SAYS": (
		"// THE OFFICIALS' AND THE COACHES' CLOTHES, BAKED by\n"
		"// tools/court3d-body/staffwear.py - made in Blender as cloth by staff.py, on\n"
		"// the players' body as baked (bodyMesh.data.ts: its points and faces so\n"
		"// many, as `body` has them). Do not edit: bake it again.\n"
	),
}
if len(argv) > 3:
	SPEC.update({k: v for k, v in runpy.run_path(argv[3]).items() if k in SPEC})
GARMENTS, OUTFITS, LEGS, TUCKED = (SPEC[k] for k in ("GARMENTS", "OUTFITS", "LEGS", "TUCKED"))
for g in GARMENTS:
	assert g in HAVE, f"{g} not in {NPZ}: make them all (staff.py, no ONLY)"
BONES = B.BONES
BI = {n: i for i, n in enumerate(BONES)}
PELVIS_U = B.J["pelvis"][2]
BAND_U = PELVIS_U + (cut.CUT["waist"] + cut.CUT["band"]) / cut.H
# (The body's own faces: see clothkit.py BODY_WEAR.)
BARE = np.isin(B.wear, (0, 1, 5))

# ---- what holds each point ------------------------------------------------------
LEG_TO = {}
for s in "RL":
	for b in ("thigh", "shin", "foot"):
		LEG_TO[BI[b + s]] = BI["pelvis"]
# (Their waistband all his hips' and his back's from this far under its
# top, his skin's own way from this far - garments.py BAND_OWN.)
BAND_OWN = (0.055, 0.015)
# (Evened out over the cloth: so many times, each this much of the way to
# the mean of those round it; not this near its open edges, which go as
# the skin beside them does.)
EVEN = (4, 0.5)
EDGE_SKIN = (0.012, 0.05)
# (His shirt where it goes in under his trousers, held as they are there.)
TUCK_AS = 0.02


def smooth(x):
	x = np.clip(x, 0, 1)
	return x * x * (3 - 2 * x)


HOLD = {}
for name in GARMENTS:
	V = Z[name + "_V"]
	T = Z[name + "_T"]
	bface = Z[name + "_bface"]
	bary = Z[name + "_bary"]
	dist = Z[name + "_dist"]
	skin = np.zeros((len(V), len(BONES)))
	mine = np.zeros_like(skin)
	for v in range(len(V)):
		for c, wc in zip(B.tris[bface[v]], bary[v]):
			for b, wb in B.rows(c):
				skin[v, b] += wc * wb
				mine[v, LEG_TO.get(b, b)] += wc * wb
	skin /= skin.sum(axis=1, keepdims=True)
	mine /= mine.sum(axis=1, keepdims=True)
	if name == LEGS:
		own = smooth((Z[name + "_made"][:, 2] - (BAND_U - BAND_OWN[0])) / (BAND_OWN[0] - BAND_OWN[1]))
		W = own[:, None] * mine + (1 - own)[:, None] * skin
	else:
		W = mine
	even = smooth((dist - EDGE_SKIN[0]) / (EDGE_SKIN[1] - EDGE_SKIN[0])) if name != LEGS else np.ones(len(V))
	nb = [set() for _ in V]
	for t in T:
		for k in range(3):
			nb[int(t[k])].update((int(t[(k + 1) % 3]), int(t[(k + 2) % 3])))
	nb = [np.array(sorted(x) or [v], int) for v, x in enumerate(nb)]
	for _ in range(EVEN[0]):
		mean = np.stack([W[x].mean(axis=0) for x in nb])
		W += (EVEN[1] * even)[:, None] * (mean - W)
	own_way = SPEC["hold"](name, Z, W, B)
	HOLD[name] = W if own_way is None else own_way
jv, tv = Z[TUCKED + "_V"], Z[LEGS + "_V"]
ju = Z[TUCKED + "_made"][:, 2]
for v in np.where(ju < BAND_U + TUCK_AS)[0]:
	k = smooth((BAND_U + TUCK_AS - ju[v]) / TUCK_AS)
	near = int(((tv - jv[v]) ** 2).sum(axis=1).argmin())
	HOLD[TUCKED][v] += k * (HOLD[LEGS][near] - HOLD[TUCKED][v])

# ---- what is painted where (see meshBody.ts STAFF_MARK) --------------------------
# A fourth number on each point (heights x 100000), for its paint: on his
# trousers, how far under their top (his belt); on an official's shirt, how
# far from its neck (its V-neck's trim); on a suit's jacket, how far inside
# its lapel's outer edge (less than none, off it) - up each side of its open
# front from the button to the collar, as wide as a lapel is there, and
# round the back of his neck as its collar.
WAIST_U = PELVIS_U + cut.CUT["waist"] / cut.H
JK_BUTTON = WAIST_U + 0.028
TOP_U = cut.CUT["top"] / cut.H + PELVIS_U
LAPEL = (0.006, 0.038, 0.016)


def loops_of(T):
	"""Each open edge of a cloth, as segments (pairs of points) by loop."""
	seen_e = {}
	for t in T:
		for k in range(3):
			a, b = int(t[k]), int(t[(k + 1) % 3])
			e = (min(a, b), max(a, b))
			seen_e[e] = seen_e.get(e, 0) + 1
	edges = [e for e, c in seen_e.items() if c == 1]
	adj = {}
	for a, b in edges:
		adj.setdefault(a, []).append(b)
		adj.setdefault(b, []).append(a)
	loop_of, loops = {}, []
	for v in adj:
		if v in loop_of:
			continue
		k = len(loops)
		stack, got = [v], []
		while stack:
			x = stack.pop()
			if x in loop_of:
				continue
			loop_of[x] = k
			got.append(x)
			stack.extend(adj[x])
		loops.append(got)
	return [np.array([e for e in edges if loop_of[e[0]] == k], int) for k in range(len(loops))]


def seg_dist(P, A, Bq):
	"""Each of P's distance to the nearest of the segments A-B."""
	ab = Bq - A
	l2 = np.maximum((ab * ab).sum(1), 1e-12)
	out = np.full(len(P), 9.0)
	for i in range(0, len(P), 256):
		p = P[i : i + 256, None, :]
		t = np.clip(((p - A[None]) * ab[None]).sum(2) / l2[None], 0, 1)
		q = A[None] + t[..., None] * ab[None]
		out[i : i + 256] = np.sqrt(((p - q) ** 2).sum(2)).min(1)
	return out


MARK = {}
for name in GARMENTS:
	M = Z[name + "_made"]
	T = Z[name + "_T"]
	mark = np.zeros(len(M))
	segs = loops_of(T)
	own_way = SPEC["mark"](name, Z, B)
	if own_way is not None:
		mark = own_way
	elif name == "trousers":
		top = max(segs, key=lambda s: M[s.ravel(), 2].mean())
		mark = np.maximum(0, M[top.ravel(), 2].mean() - M[:, 2])
	elif name == "refShirt":
		neck = max((s for s in segs if np.abs(M[s.ravel(), 1]).mean() < 0.05), key=lambda s: M[s.ravel(), 2].mean())
		mark = seg_dist(M, M[neck[:, 0]], M[neck[:, 1]])
	elif name == "jacket":
		main = max(segs, key=len)
		up = main[(M[main[:, 0], 2] > JK_BUTTON - 0.005) & (M[main[:, 1], 2] > JK_BUTTON - 0.005)]
		d = seg_dist(M, M[up[:, 0]], M[up[:, 1]])
		rise = smooth((M[:, 2] - JK_BUTTON) / 0.1)
		w = np.where(M[:, 0] > 0, LAPEL[0] + (LAPEL[1] - LAPEL[0]) * rise, LAPEL[2])
		# (Narrowing again to the collar over his collarbone.)
		w = np.where(M[:, 0] > 0, np.minimum(w, LAPEL[2] + np.maximum(0, TOP_U - 0.01 - M[:, 2]) * 1.2), w)
		w = np.where(M[:, 2] < JK_BUTTON - 0.004, -1, w)
		mark = w - d
	MARK[name] = np.clip(np.round(mark * 1e5), -32767, 32767).astype(int)
	print(f"{name} marked: {(MARK[name] > 0).sum()} of {len(M)}", file=sys.stderr)

# ---- the points, after the body's -------------------------------------------------
infl, faces4, paint, rows_all = [], [], [], []
T_out, K_out = [], []
ranges = {}
for name in GARMENTS:
	V, T = Z[name + "_V"], Z[name + "_T"]
	first = len(infl)
	tfirst = len(T_out)
	W = HOLD[name]
	for v, p in enumerate(V):
		# (Its four pieces that hold it most, each by how much more than
		# the fifth does - garments.py.)
		# (None of a piece too far from it for the body's step to say where
		# in it it is - a little of his thigh's spread down his trousers to
		# his ankle.)
		Wv = W[v].copy()
		for b in np.nonzero(Wv)[0]:
			if np.abs(B.local_of(b, p) / B.STEP).max() > 32767:
				Wv[b] = 0
		fifth = np.sort(Wv)[-5]
		w = {b: float(x - fifth) for b, x in enumerate(Wv) if x > fifth}
		top = sorted(w.items(), key=lambda x: -x[1])[:4]
		tot = sum(x[1] for x in top)
		top = [(b, x / tot) for b, x in top if x / tot >= 0.02]
		tot = sum(x[1] for x in top)
		q = [int(round(x / tot * 255)) for _, x in top]
		q[0] += 255 - sum(q)
		infl.append([(b, qq, np.round(B.local_of(b, p) / B.STEP)) for (b, _), qq in zip(top, q) if qq > 0])
		rows_all.append([(b, qq / 255) for (b, _), qq in zip(top, q) if qq > 0])
		faces4.append([int(Z[name + "_part"][v]) * 8, 0, int(min(32767, round(float(Z[name + "_dist"][v]) * 1e5))), int(MARK[name][v])])
		paint.append(np.round((Z[name + "_made"][v] - p) / B.STEP))
	T_out += [tuple(int(x) + first for x in t) for t in T]
	K_out += [int(k) for k in Z[name + "_kind"]]
	ranges[name] = dict(points=[first, len(V)], faces=[tfirst, len(T)])
	print(f"{name}: {len(V)} points, {len(T)} faces", file=sys.stderr)
NS = len(infl)
assert B.N + NS < 65536
P_staff = np.concatenate([Z[g + "_V"] for g in GARMENTS])
T_staff = np.array(T_out, np.int64)

# ---- what of him each hides ------------------------------------------------------
# How far under a garment each point of him is, as it hangs (heights; less
# than none, out from under it): the point of the cloth nearest it, how far
# that is from the cloth's open edges, less how far along the cloth the
# point is from it (garments.py cover). A face of him all of it this far
# under, hidden in it.
UNDER = SPEC["UNDER"]
UNDER_IN = SPEC["UNDER_IN"]


def nearest(p, A, Bq, C):
	"""The point nearest p on each triangle (as shares of its corners)."""
	ab, ac, ap = Bq - A, C - A, p - A
	d1, d2 = (ab * ap).sum(1), (ac * ap).sum(1)
	bp = p - Bq
	d3, d4 = (ab * bp).sum(1), (ac * bp).sum(1)
	cp = p - C
	d5, d6 = (ab * cp).sum(1), (ac * cp).sum(1)
	va, vb, vc = d3 * d6 - d5 * d4, d5 * d2 - d1 * d6, d1 * d4 - d3 * d2
	den = va + vb + vc
	den = np.where(den == 0, 1, den)
	w = np.stack([1 - (vb + vc) / den, vb / den, vc / den], 1)
	z = np.zeros(len(A))

	def div(a, b):
		return a / np.where(b == 0, 1, b)

	def put(on, x, y, zz):
		w[on] = np.stack([x, y, zz], 1)[on]

	t = div(d4 - d3, (d4 - d3) + (d5 - d6))
	put((va <= 0) & (d4 - d3 >= 0) & (d5 - d6 >= 0), z, 1 - t, t)
	t = div(d2, d2 - d6)
	put((vb <= 0) & (d2 >= 0) & (d6 <= 0), 1 - t, z, t)
	put((d6 >= 0) & (d5 <= d6), z, z, z + 1)
	t = div(d1, d1 - d3)
	put((vc <= 0) & (d1 >= 0) & (d3 <= 0), 1 - t, t, z)
	put((d3 >= 0) & (d4 <= d3), z, z + 1, z)
	put((d1 <= 0) & (d2 <= 0), z + 1, z, z)
	return w


# (Anything this near his trousers, as they hang: in at their waist.)
TUCK_NEAR = 0.012
TROUSERS = BVHTree.FromPolygons(
	[Vector(p) for p in Z[LEGS + "_V"]], [tuple(int(i) for i in t) for t in Z[LEGS + "_T"]]
)


def tucked(p):
	hit = TROUSERS.find_nearest(Vector(p))
	return hit[0] is not None and hit[3] < TUCK_NEAR


hide = np.zeros(len(B.tris), np.uint8)
covers = {}
for gi, name in enumerate(GARMENTS):
	if not UNDER[name]:
		continue
	V, T = Z[name + "_V"], Z[name + "_T"]
	if name == LEGS:
		# (From its waist too: staff.py measures it from its hems alone, for
		# its print - his shirt tucked in under it - but his chest above it
		# is out from under it, in the V of a jacket.)
		d = ck.edge_dist(V, T, lambda p: True)
	else:
		# (And a shirt's hem gone in under them no open edge of it here.)
		d = ck.edge_dist(V, T, lambda p: not tucked(p))
	A, Bq, C = V[T[:, 0]], V[T[:, 1]], V[T[:, 2]]
	nrm = np.cross(Bq - A, C - A)
	nrm /= np.maximum(np.linalg.norm(nrm, axis=1), 1e-12)[:, None]
	on = BARE & np.isin(np.array(B.kind_name), list(UNDER[name]))
	pts = np.unique(B.tris[on])
	cover = np.full(B.N, -9.0)
	for i in pts:
		pt = B.P[i]
		w = nearest(pt, A, Bq, C)
		q = w[:, :1] * A + w[:, 1:2] * Bq + w[:, 2:] * C
		gap = np.linalg.norm(pt - q, axis=1)
		f = int(gap.argmin())
		off = pt - q[f]
		along = math.sqrt(max(0.0, float(off @ off) - float(off @ nrm[f]) ** 2))
		cover[i] = float(w[f] @ d[T[f]]) - along
	covers[name] = cover
	if name != LEGS:
		# (Under it or his trousers, each outfit having its trousers on.)
		cover = np.maximum(cover, covers[LEGS])
	under = on & (cover[B.tris].min(axis=1) >= UNDER_IN)
	if name == LEGS:
		# (The body's own shorts - out past any trousers - whatever.)
		under |= BARE & np.isin(np.array(B.kind_name), ["shortsR", "shortsL"])
	# (But none of him that can be seen in under it, in any outfit it is
	# worn in: at its collar and its cuffs his skin, not the inside of its
	# back through teeth.)
	look = np.nonzero(under)[0]
	trees = [
		seen.tree([(Z[g + "_V"], Z[g + "_T"]) for g in o] + [(B.P, B.tris[BARE])])
		for o in OUTFITS.values()
		if name in o
	]
	got = seen.seen(trees, B.P, B.tris[look], seen.tree([(V, T)]))
	under[look[got]] = False
	print(f"{name}: {got.sum()} faces of him seen in under it, drawn", file=sys.stderr)
	hide[under] |= 1 << gi
	print(f"{name} hides {under.sum()} faces of him", file=sys.stderr)

# ---- the shade of its creases ----------------------------------------------------
# As shade.py: from each point at rest, rays out all round its normal,
# through the outfit it is worn in - only the parts of him the point is of
# (the pieces that hold PART_HOLD of it) stopping them.
RAYS = int(os.environ.get("RAYS", "256"))
EPS, REACH, PART_HOLD = 0.0009, 0.12, 0.15
TRUNK = r"^(pelvis|spine\d|chest|neck\d|shoulder[LR])$"
PARTS = [
	TRUNK,
	r"^head$",
	r"^(upperR|shoulderR)$",
	r"^(upperL|shoulderL)$",
	r"^(foreR|handR)$",
	r"^(foreL|handL)$",
	r"^thighR$",
	r"^thighL$",
	r"^shinR$",
	r"^shinL$",
	r"^footR$",
	r"^footL$",
]
OF = np.array([[re.match(pat, b) is not None for b in BONES] for pat in PARTS])
bits_of_bone = np.array([sum(1 << k for k in range(len(PARTS)) if OF[k, b]) for b in range(len(BONES))], np.int64)
ALL_P = np.concatenate([B.P, P_staff])
ALL_ROWS = [B.rows(i) for i in range(B.N)] + rows_all
mask = np.zeros(len(ALL_P), np.int64)
most = np.zeros(len(ALL_P), np.int64)
for i, rows in enumerate(ALL_ROWS):
	most[i] = max(rows, key=lambda r: r[1])[0]
	for k in range(len(PARTS)):
		if sum(w for b, w in rows if OF[k, b]) >= PART_HOLD:
			mask[i] |= 1 << k


def fib_hemi(n):
	i = np.arange(n) + 0.5
	r = np.sqrt(i / n)
	ph = i * math.pi * (3 - math.sqrt(5))
	return np.stack([r * np.cos(ph), r * np.sin(ph), np.sqrt(1 - r * r)], 1)


HEMI = fib_hemi(RAYS)


def basis(n):
	a = np.array([1.0, 0, 0]) if abs(n[0]) < 0.9 else np.array([0, 1.0, 0])
	t = np.cross(n, a)
	t /= np.linalg.norm(t)
	return t, np.cross(n, t)


def shade_of(tris, which):
	"""Each of `which` points' share of the light kept, among these faces."""
	P = ALL_P
	tree = BVHTree.FromPolygons([tuple(p) for p in P], [tuple(int(x) for x in t) for t in tris])
	fbits = np.array([bits_of_bone[t[1] if t[1] == t[2] else t[0]] for t in most[tris]], np.int64)
	fn = np.cross(P[tris[:, 1]] - P[tris[:, 0]], P[tris[:, 2]] - P[tris[:, 0]])
	N = np.zeros_like(P)
	for k in range(3):
		np.add.at(N, tris[:, k], fn)
	ln = np.linalg.norm(N, axis=1)
	used = ln > 0
	N[used] /= ln[used, None]
	keep = np.ones(len(P))
	rs = np.random.RandomState(7)
	cast = tree.ray_cast
	for i in which:
		if not used[i]:
			continue
		n = N[i]
		t, b = basis(n)
		a = rs.uniform(0, 2 * math.pi)
		ca, sa = math.cos(a), math.sin(a)
		t2, b2 = t * ca + b * sa, b * ca - t * sa
		dirs = HEMI[:, 0:1] * t2 + HEMI[:, 1:2] * b2 + HEMI[:, 2:3] * n
		org = Vector(P[i] + n * EPS)
		mi = int(mask[i])
		stopped = 0.0
		for d in dirs:
			hit = cast(org, Vector(d), REACH)
			if hit[0] is not None and (int(fbits[hit[2]]) & mi):
				stopped += 1 - hit[3] / REACH
		keep[i] = 1 - stopped / RAYS
	# (Evened out a little over each point's neighbors.)
	tot = keep.copy()
	cnt = np.ones(len(P))
	for a, b in ((0, 1), (1, 2), (2, 0)):
		np.add.at(tot, tris[:, a], keep[tris[:, b]])
		np.add.at(cnt, tris[:, a], 1)
		np.add.at(tot, tris[:, b], keep[tris[:, a]])
		np.add.at(cnt, tris[:, b], 1)
	return np.where(used, tot / cnt, 1.0)


shade = np.ones(NS)
done = set()
for outfit, worn in OUTFITS.items():
	bits = sum(1 << GARMENTS.index(g) for g in worn)
	body = B.tris[BARE & ((hide & bits) == 0)]
	cloth = [T_staff[ranges[g]["faces"][0] : ranges[g]["faces"][0] + ranges[g]["faces"][1]] + B.N for g in worn]
	tris = np.concatenate([body] + cloth)
	which = [B.N + i for g in worn if g not in done for i in range(ranges[g]["points"][0], sum(ranges[g]["points"]))]
	k = shade_of(tris, which)
	for g in worn:
		if g not in done:
			a, n = ranges[g]["points"]
			shade[a : a + n] = k[B.N + a : B.N + a + n]
			done.add(g)
	print(f"shade in the {outfit}: mean kept {shade.mean():.3f}", file=sys.stderr)

# ---- out -------------------------------------------------------------------------
counts_o = np.array([len(r) for r in infl], np.uint8)
bone_o = np.array([b for r in infl for b, _, _ in r], np.uint8)
weight_o = np.array([w for r in infl for _, w, _ in r], np.uint8)
loc = np.array([lq for r in infl for _, _, lq in r], float)
if np.abs(loc).max() > 32767:
	starts = np.concatenate([[0], np.cumsum(counts_o)])
	for i, r in enumerate(infl):
		for b, w, lq in r:
			if np.abs(lq).max() > 32767:
				g = next(n for n in GARMENTS if ranges[n]["points"][0] <= i < sum(ranges[n]["points"]))
				print("far:", g, i, BONES[b], w, P_staff[i].round(3), file=sys.stderr)
assert np.abs(loc).max() <= 32767, "a point too far from its piece for the body's step"
paint_a = np.array(paint, float)
assert np.abs(paint_a).max() <= 32767, "a garment hung too far from where it was made"
q = np.round(np.clip(shade, 0, 1) * 255).astype(np.uint8)


def body_sum():
	"""The body these were made on, as staffWear.ts staffOf checks it: its
	faces' corners and its points' places in their pieces (each as 16 bits),
	one after another, h = h * 31 + x (32 bits) - so a body baked again
	with more after it (another garment) still takes them."""
	h = 0
	n_local = int(B.counts.sum())
	for a in (B.tris.ravel().astype(np.int64), B.local.ravel()[: n_local * 3].astype(np.int64)):
		for x in (a & 0xFFFF).tolist():
			h = (h * 31 + x) & 0xFFFFFFFF
	return h

b64 = lambda a: base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
with open(OUT, "w") as o:
	o.write(SPEC["SAYS"])
	o.write(f"export const {SPEC['NAME']} = {{\n")
	o.write(f"\tbody: {{ points: {B.N}, faces: {len(B.tris)}, sum: {body_sum()} }},\n")
	o.write(f"\tgarments: {json.dumps(GARMENTS)},\n")
	o.write(f"\toutfits: {json.dumps(OUTFITS)},\n")
	o.write("\tranges: {\n")
	for g in GARMENTS:
		r = ranges[g]
		o.write(f"\t\t{g}: {{ points: {json.dumps(r['points'])}, faces: {json.dumps(r['faces'])} }},\n")
	o.write("\t},\n")
	for k, v in (
		("counts", counts_o),
		("bone", bone_o),
		("weight", weight_o),
		("local", loc.astype(np.int16)),
		("tris", np.array(T_out, np.uint16)),
		("kind", np.array(K_out, np.uint8)),
		("face", np.array(faces4, np.int16)),
		("paint", paint_a.astype(np.int16)),
		("shade", q),
		("hide", hide),
	):
		o.write(f'\t{k}: "{b64(v)}",\n')
	o.write("} as const;\n")
print(f"staff: {NS} points, {len(T_out)} faces -> {OUT}", file=sys.stderr)
