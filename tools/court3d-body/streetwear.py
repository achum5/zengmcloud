# A TOOL, not part of the game: a player's street clothes (street.py) put on
# the baked body (bake.py ... shade.py), written to a file of their own -
# src/ui/views/LiveGame/court3d/streetMesh.data.ts - that the court puts
# after the officials' and the coaches' clothes as it loads (see
# meshBody.ts, streetWear.ts). As staffwear.py puts theirs on:
#
# Each point of a garment is held by the pieces that hold the skin under it
# (the face of him street.py found there, its corners' weights by where on
# it the point is) - none of his legs' for a top (its hem over his seat is
# not pulled about by his knee coming up), his hips' alone up in a
# bottom's waistband; a top's lower part put out over the bottoms first
# (see GAP). On each point which garment it is and how far from
# its open edges (see sculptGl.ts garb), what is painted on it there (see
# MARK below), and where it was as made, before it hung as cloth.
#
# And for each face of the body, which of these garments hide it (a bit
# each, by GARMENTS' order - 32 at most): his skin this far under one,
# never seen in it - nor seen in under its open edges (see seen.py). And
# the shade of each garment's creases, baked as shade.py bakes the body's -
# worn with the joggers (a top) or the tee (a bottom).
#
#   blender -b --factory-startup --python tools/court3d-body/streetwear.py -- \
#     out/street.npz src/ui/views/LiveGame/court3d/bodyMesh.data.ts \
#     src/ui/views/LiveGame/court3d/streetMesh.data.ts
import base64
import json
import math
import os
import re
import sys

import bpy  # noqa: F401 (mathutils comes with it)
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cut  # noqa: E402
import rest  # noqa: E402
import seen  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
NPZ, DATA, OUT = argv[0], argv[1], argv[2]
B = rest.Body(DATA)
assert (B.wear == 2).any(), "the body without its uniform: bake it all again first (see build.sh)"
Z = dict(np.load(NPZ))
HAVE = [str(n) for n in Z["names"]]
# The garments, in this order (their bits in `hide`): the tops, then the
# bottoms (see streetWear.ts STREET_TOPS, STREET_BOTTOMS).
TOPS = ["tee", "crew", "hoodie", "track", "bomber", "puffer", "varsity", "denim", "vest", "shooter"]
BOTTOMS = ["joggers", "jeans", "shorts"]
GARMENTS = TOPS + BOTTOMS
assert len(GARMENTS) <= 32
for g in GARMENTS:
	assert g in HAVE, f"{g} not in {NPZ}: make them all (street.py, no ONLY)"
# (The officials' and the coaches' clothes' points go between the body's
# and these: none of these points past what a face's corner can say.)
def staff_points():
	"""How many points the officials' and the coaches' clothes have (their
	file beside this one's)."""
	f = os.path.join(os.path.dirname(OUT), "staffMesh.data.ts")
	if not os.path.exists(f):
		return 0
	got = re.findall(r"points: \[(\d+), (\d+)\]", open(f).read())
	return max((int(a) + int(n) for a, n in got), default=0)


STAFF_POINTS = staff_points()
HAND_POINTS = int(os.environ.get("HAND_POINTS", "1414"))
BONES = B.BONES
BI = {n: i for i, n in enumerate(BONES)}
PELVIS_U = B.J["pelvis"][2]
BAND_U = PELVIS_U + (cut.CUT["waist"] + cut.CUT["band"]) / cut.H
# (The body's own faces: see clothkit.py BODY_WEAR.)
BARE = np.isin(B.wear, (0, 1, 5))
# A top worn over his uniform (street.py: its `over`) goes over what of his
# uniform shows under it - his jersey never does (see meshBody.ts
# streetIn): his uniform's cloth, as baked (wear 2, its points' garb 16 its
# jersey, 17 its shorts - meshBody.ts GARB), and his skin as he shows it in
# his uniform. (His jersey all but hidden under it: only what of it is up
# under its hem, as he bends, is seen - and up top, his skin: see up_top.)
GARB_OF = B.face[:, 0] // 8
KIT_SHORTS = (B.wear == 2) & (GARB_OF[B.tris[:, 0]] == 17)
KIT_JERSEY = (B.wear == 2) & (GARB_OF[B.tris[:, 0]] == 16)
KIT_TOPS = [t for t in TOPS if str(Z.get(t + "_over", "")) == "kit"]


def kit_shorts():
	"""His uniform's shorts as a cloth of their own: its points, its faces."""
	T = B.tris[KIT_SHORTS]
	used = np.unique(T)
	remap = -np.ones(B.N, np.int64)
	remap[used] = np.arange(len(used))
	return B.P[used], remap[T]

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


def smooth(x):
	x = np.clip(x, 0, 1)
	return x * x * (3 - 2 * x)


def nearest_of(P, Q):
	"""Each of P's nearest of Q (its index), and how far."""
	out = np.zeros(len(P), int)
	far = np.zeros(len(P))
	for i in range(0, len(P), 256):
		d = ((P[i : i + 256, None, :] - Q[None]) ** 2).sum(2)
		out[i : i + 256] = d.argmin(1)
		far[i : i + 256] = np.sqrt(d.min(1))
	return out, far


# ---- each top out over the bottoms --------------------------------------------
# (Each made on its own, a top's hem and a bottom's hips all but the same:
# put through each other sat down, its hem ragged - the bottom's showing
# through it in bits. Each point of a top over them - from OVER[0] down,
# eased in over OVER[1]; not its cuffs, his hands down by his hips as made:
# only those no farther than NEAR[0] from the bottoms, eased in over
# NEAR[1] - put out to GAP (a jacket's: GAP_OF) over the roomiest bottom
# under it, level, along that one's way out there (see out_of); the push
# spread to the points round each (so many times) and evened out over the
# top (so many). Sat down in every way a bench man sits, a bottom through
# its top at 7 points of all 27 outfits' 6,000 under one, at most 0.002
# deep, from 797 and 0.013 of the first 9 as made.)
OVER = (BAND_U + 0.01, 0.02)
NEAR = (0.09, 0.02)
GAP = 0.015
# (A top worn over his uniform lies on its shorts, a layer of knit off
# them - street.py KIT_LAYER - and moves as they do, so never goes through
# them: see kit_hold.)
KIT_LAYER = 0.003
# (A quilted jacket, pinched in between its rows; a jean jacket, stiff - as
# made, not hung; a bomber gathered in at its hem.)
GAP_OF = {"puffer": 0.021, "vest": 0.026, "denim": 0.022, "bomber": 0.02}
SPREAD = (3, 8)


def neighbors_of(V, T):
	nb = [set() for _ in V]
	for t in T:
		for k in range(3):
			nb[int(t[k])].update((int(t[(k + 1) % 3]), int(t[(k + 2) % 3])))
	return [np.array(sorted(x) or [v], int) for v, x in enumerate(nb)]


def normals_of(V, T):
	"""Each point's way out (its faces', by their size), pointed away from
	his middle."""
	N = np.zeros_like(V)
	f = np.cross(V[T[:, 1]] - V[T[:, 0]], V[T[:, 2]] - V[T[:, 0]])
	for k in range(3):
		np.add.at(N, T[:, k], f)
	N /= np.maximum(np.linalg.norm(N, axis=1, keepdims=True), 1e-12)
	if (N[:, :2] * V[:, :2]).sum() < 0:
		N = -N
	return N


def out_of(V, T):
	"""Each point's way out, level (a top hangs straight down over it): its
	faces' (normals_of), or - where those face up or down, or in, as at the
	ledge where a waistband meets what hangs below it - straight out from
	his middle."""
	N = normals_of(V, T)
	N[:, 2] = 0
	flat = V[:, :2] / np.maximum(np.hypot(V[:, 0], V[:, 1]), 1e-9)[:, None]
	n = np.linalg.norm(N[:, :2], axis=1)
	ok = (N[:, :2] * flat).sum(1) > 0.3 * np.maximum(n, 1e-9)
	N[:, :2] = np.where((ok & (n > 0.3))[:, None], N[:, :2] / np.maximum(n, 1e-9)[:, None], flat)
	return N


for name in TOPS:
	V = Z[name + "_V"].copy()
	T = Z[name + "_T"]
	need = np.zeros(len(V))
	way = np.zeros_like(V)
	# (Worn over his uniform: over its shorts, not the street bottoms.)
	unders = [kit_shorts()] if name in KIT_TOPS else [(Z[b + "_V"], Z[b + "_T"]) for b in BOTTOMS]
	for Q, QT in unders:
		N = out_of(Q, QT)
		at, far = nearest_of(V, Q)
		gap = KIT_LAYER if name in KIT_TOPS else GAP_OF.get(name, GAP)
		short = (gap - ((V - Q[at]) * N[at]).sum(1)) * smooth((NEAR[0] - far) / NEAR[1])
		take = short > need
		need[take] = short[take]
		way[take] = N[at][take]
	need *= smooth((OVER[0] - V[:, 2]) / OVER[1])
	nb = neighbors_of(V, T)
	for _ in range(SPREAD[0]):
		wider = np.array([need[x].max() for x in nb])
		way = np.where((wider > need)[:, None], np.stack([way[x][need[x].argmax()] for x in nb]), way)
		need = np.maximum(need, wider)
	push = need[:, None] * way
	for _ in range(SPREAD[1]):
		push += 0.5 * (np.stack([push[x].mean(axis=0) for x in nb]) - push)
	Z[name + "_V"] = V + push
	pn = np.linalg.norm(push, axis=1)
	print(f"{name} put out over the bottoms: most {pn.max():.4f}, 95% {np.percentile(pn, 95):.4f}", file=sys.stderr)


# CLOTH ON CLOTH MOVES WITH IT: a top worn over his uniform, wherever it
# lies on its shorts (no farther off them than KIT_HOLD[0], none of it
# from KIT_HOLD[1]), is held as the shorts under it are - his hips at
# their waistband, his thighs down their legs - not his hips alone, as a
# top is (LEG_TO): a knee brought up lifts its hem as it does their leg,
# and they never come through it.
KIT_HOLD = (0.008, 0.02)
# (A HEM IS ONE CLOTH ALL THE WAY ROUND: where it hangs clear of them - across
# the gap between their two legs - it goes as the cloth either side of it
# does, some of the one leg's and some of the other's, not as his back; and
# from the one leg's to the other's over so much of it, not from one point to
# the next: evened out so many times, those that lie on them held to theirs,
# then so many with none held. Gone straight from one to the other it stood
# torn up a leg, the middle of it left hanging: 2026-12-22.)
KIT_EVEN = (400, 24)
KIT_BAND = 0.03


def kit_hold(V):
	"""Each of V's hold from his uniform's shorts under it (rows of BONES),
	and how much of its hold that is (0 - 1)."""
	Q, QT = kit_shorts()
	used = np.unique(B.tris[KIT_SHORTS])
	tree = BVHTree.FromPolygons([tuple(p) for p in Q], [tuple(int(x) for x in t) for t in QT])
	rows = np.zeros((len(V), len(BONES)))
	much = np.zeros(len(V))
	for v, p in enumerate(V):
		at, _, f, d = tree.find_nearest(Vector(p))
		if f is None or d >= KIT_HOLD[1]:
			continue
		a, b, c = (Q[int(x)] for x in QT[f])
		w = bary_of(np.array(at), a, b, c)
		for corner, wc in zip(QT[f], w):
			for bi, wb in B.rows(int(used[corner])):
				rows[v, bi] += wc * wb
		rows[v] /= max(rows[v].sum(), 1e-12)
		much[v] = smooth((KIT_HOLD[1] - d) / (KIT_HOLD[1] - KIT_HOLD[0]))
	return rows, much


def hem_even(V, T, W, much):
	"""A top's hold W with all of it under his waistband evened out (see
	KIT_EVEN)."""
	low = smooth((BAND_U - V[:, 2]) / KIT_BAND)
	held = np.maximum(much, 1 - low)
	near = neighbors_of(V, T)
	n = np.array([len(x) for x in near])
	at = np.repeat(np.arange(len(V)), n)
	to = np.concatenate([np.asarray(list(x)) for x in near])
	kept = W.copy()
	for k in range(sum(KIT_EVEN)):
		mean = np.zeros_like(W)
		np.add.at(mean, at, W[to])
		mean /= n[:, None]
		if k < KIT_EVEN[0]:
			W = held[:, None] * kept + (1 - held)[:, None] * mean
		else:
			W = W + 0.5 * low[:, None] * (mean - W)
	return W


def bary_of(p, a, b, c):
	"""Where p is in triangle abc (its weights, none less than none)."""
	v0, v1, v2 = b - a, c - a, p - a
	d00, d01, d11 = v0 @ v0, v0 @ v1, v1 @ v1
	d20, d21 = v2 @ v0, v2 @ v1
	den = max(d00 * d11 - d01 * d01, 1e-18)
	y = (d11 * d20 - d01 * d21) / den
	z = (d00 * d21 - d01 * d20) / den
	w = np.clip([1 - y - z, y, z], 0, None)
	return w / max(w.sum(), 1e-12)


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
	if name in BOTTOMS:
		own = smooth((Z[name + "_made"][:, 2] - (BAND_U - BAND_OWN[0])) / (BAND_OWN[0] - BAND_OWN[1]))
		W = own[:, None] * mine + (1 - own)[:, None] * skin
	else:
		W = mine
	if name in KIT_TOPS:
		rows, much = kit_hold(V)
		W = much[:, None] * rows + (1 - much)[:, None] * W
		W = hem_even(V, T, W, much)
		print(f"{name} held as his uniform's shorts: {(much > 0.5).sum()} of {len(V)} points", file=sys.stderr)
	even = smooth((dist - EDGE_SKIN[0]) / (EDGE_SKIN[1] - EDGE_SKIN[0])) if name not in BOTTOMS else np.ones(len(V))
	nb = neighbors_of(V, T)
	for _ in range(EVEN[0]):
		mean = np.stack([W[x].mean(axis=0) for x in nb])
		W += (EVEN[1] * even)[:, None] * (mean - W)
	HOLD[name] = W

# ---- what is painted where (see streetWear.ts STREET_PAINT) ----------------------
# A fourth number on each point (heights x 100000), for its paint: on a
# bottom, how far under its top (its waistband); on a hoodie, how far into
# its hood (less than none, not in it: its cowl round his neck and the rest
# of it down his back, as made - street.py hood_mark).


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
	if name in BOTTOMS:
		top = max(loops_of(T), key=lambda s: M[s.ravel(), 2].mean())
		mark = np.maximum(0, M[top.ravel(), 2].mean() - M[:, 2])
	elif name == "hoodie":
		mark = Z[name + "_hood"]
	elif name + "_mark" in Z:
		# (A jacket made with what it is worn over: on that, below -0.1 -
		# street.py inner_mark.)
		mark = Z[name + "_mark"]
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
assert B.N + HAND_POINTS + STAFF_POINTS + NS < 65536, "too many points for a face's corners"
P_staff = np.concatenate([Z[g + "_V"] for g in GARMENTS])
T_staff = np.array(T_out, np.int64)

# ---- what of him each hides ------------------------------------------------------
# How far under a garment each point of him is, as it hangs (heights; less
# than none, out from under it): the point of the cloth nearest it, how far
# that is from the cloth's open edges, less how far along the cloth the
# point is from it (garments.py cover). A face of him all of it this far
# under, hidden in it. (So far in that none of it is bared as he leans or
# reaches and the cloth's edge slides over him: at 0.01, a seated man's neck
# ended in teeth inside his collar. In at the collar, so much farther: his
# neck and his shoulders go their own ways under it as he leans.)
UNDER_IN = 0.02
COLLAR_IN = 0.02
KIT_UNDER_IN = 0.05
# (Farther off the cloth than any hangs off him: not under it, wherever it
# is - his neck was under the top of his waistband, right below it.)
OFF_HIM = 0.08
LEGS = {"torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"}
ARMS = {"torso", "upperR", "upperL", "foreR", "foreL"}
UNDER = {
	"tee": {"torso", "upperR", "upperL"},
	"crew": ARMS,
	"hoodie": ARMS,
	**{j: ARMS for j in ("track", "bomber", "puffer", "varsity", "denim", "vest")},
	# (And his uniform's jersey and its shorts' waistband under it.)
	"shooter": ARMS | {"shortsR", "shortsL"},
	"joggers": LEGS,
	"jeans": LEGS,
	"shorts": {"torso", "shortsR", "shortsL", "thighR", "thighL"},
}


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


# How far over the top of its hem his own leg is still drawn up a leg of the
# shorts (in their color, as a lining would be): looking up a loose leg as he
# sits, you see a leg in there - not a hollow, nor out through it.
SEEN_UP = 0.06


def over_hem(name):
	"""Which faces of him the garment may still hide: for the shorts, those
	whose lowest corner is SEEN_UP or more over the top of their legs' hems;
	for anything else, all of them."""
	if name != "shorts":
		return np.ones(len(B.tris), bool)
	V, d = Z[name + "_V"], Z[name + "_dist"]
	hems = (d < 0.002) & (V[:, 2] < PELVIS_U - 0.05)
	top = float(V[hems, 2].max())
	return B.P[B.tris, 2].min(axis=1) >= top + SEEN_UP


# (What is in the way of seeing him in each outfit - a top and a bottom, or
# a top over his uniform - for seen.py.)
_worn = {}


# HIS JERSEY ONLY ROUND ITS HEM: under a top worn over his uniform his
# jersey is seen only up under its hem as he bends. Nearer the top's collar
# and its cuffs than its hem, it is let go, and his skin under it (wear 1)
# is what the top lies on there, as any top on his bare skin: drawn where it
# is out from under the top or seen in under its collar. Kept there, the
# jersey was cloth painted as his skin past his team's neck cut, crumpled
# round the foot of his neck and stood off it - jagged at the ends of the
# collar, the inside of the top's back through it (Alex, 2026-12-16).
_up = {}


def up_top(top):
	"""Which faces of him (at rest, by their middles) are nearer a top's
	collar and cuffs than its hem."""
	if top not in _up:
		V, T = Z[top + "_V"], Z[top + "_T"]
		loops = loops_of(T)
		k = min(range(len(loops)), key=lambda i: V[loops[i].ravel(), 2].mean())
		rest = np.concatenate([sg for i, sg in enumerate(loops) if i != k])
		mid = B.P[B.tris].mean(axis=1)
		hem = seg_dist(mid, V[loops[k][:, 0]], V[loops[k][:, 1]])
		_up[top] = seg_dist(mid, V[rest[:, 0]], V[rest[:, 1]]) < hem
	return _up[top]


def kit_shown(top):
	"""His faces that may be drawn with a top worn over his uniform: his
	skin as he shows it in his uniform, its shorts, and up top his jersey's
	skin under it in place of the jersey (see up_top)."""
	up = up_top(top)
	return np.isin(B.wear, (0, 5)) | KIT_SHORTS | (KIT_JERSEY & ~up) | ((B.wear == 1) & up)


def worn(top, bottom=None):
	if (top, bottom) not in _worn:
		if bottom is None:
			parts = [(Z[top + "_V"], Z[top + "_T"]), (B.P, B.tris[kit_shown(top)])]
		else:
			parts = [(Z[g + "_V"], Z[g + "_T"]) for g in (top, bottom)] + [(B.P, B.tris[BARE])]
		_worn[(top, bottom)] = seen.tree(parts)
	return _worn[(top, bottom)]


def outfits(name):
	"""What is in the way in each outfit the garment is worn in."""
	if name in KIT_TOPS:
		return [worn(name)]
	if name in TOPS:
		return [worn(name, b) for b in BOTTOMS]
	return [worn(t, name) for t in TOPS if t not in KIT_TOPS]


hide = np.zeros(len(B.tris), np.uint32)
# (Each garment's creases' shade is baked as before, with all of him under it
# left out - his legs up the shorts too.)
hide_shade = np.zeros(len(B.tris), np.uint32)
for gi, name in enumerate(GARMENTS):
	if not UNDER[name]:
		continue
	V, T, d = Z[name + "_V"], Z[name + "_T"], Z[name + "_dist"]
	A, Bq, C = V[T[:, 0]], V[T[:, 1]], V[T[:, 2]]
	if name in TOPS:
		neck = max(loops_of(T), key=lambda sg: V[sg.ravel(), 2].mean())
		d = np.minimum(d, seg_dist(V, V[neck[:, 0]], V[neck[:, 1]]) - COLLAR_IN)
	nrm = np.cross(Bq - A, C - A)
	nrm /= np.maximum(np.linalg.norm(nrm, axis=1), 1e-12)[:, None]
	kit = (KIT_SHORTS | KIT_JERSEY) if name in KIT_TOPS else np.zeros(len(B.tris), bool)
	on = (BARE | kit) & np.isin(np.array(B.kind_name), list(UNDER[name]))
	pts = np.unique(B.tris[on])
	# (His uniform under a top worn over it - nearer it than his skin is, it
	# came out through it as he moved - let go as soon as it is in under it:
	# but kept so far up from its hem, KIT_UNDER_IN, shown up under it as he
	# bends. Up top, none of his jersey: see up_top.)
	kit_pts = np.zeros(B.N, bool)
	kit_pts[B.tris[kit].ravel()] = True
	if kit.any():
		hem = min(loops_of(T), key=lambda sg: V[sg.ravel(), 2].mean())
		d_hem = seg_dist(V, V[hem[:, 0]], V[hem[:, 1]])
	cover = np.full(B.N, -9.0)
	for i in pts:
		pt = B.P[i]
		w = nearest(pt, A, Bq, C)
		q = w[:, :1] * A + w[:, 1:2] * Bq + w[:, 2:] * C
		gap = np.linalg.norm(pt - q, axis=1)
		f = int(gap.argmin())
		if gap[f] > OFF_HIM:
			continue
		off = pt - q[f]
		along = math.sqrt(max(0.0, float(off @ off) - float(off @ nrm[f]) ** 2))
		cover[i] = float(w[f] @ d[T[f]]) - along
		if kit_pts[i]:
			cover[i] = min(cover[i] + UNDER_IN, float(w[f] @ d_hem[T[f]]) - along - (KIT_UNDER_IN - UNDER_IN))
	under = on & (cover[B.tris].min(axis=1) >= UNDER_IN)
	if name in BOTTOMS:
		# (The body's own shorts - out past any bottom - whatever.)
		under |= BARE & np.isin(np.array(B.kind_name), ["shortsR", "shortsL"])
	hide_shade[under] |= np.uint32(1 << gi)
	under &= over_hem(name)
	# (Over his uniform: none of his jersey up top, and none of his skin
	# under his uniform but up top - see up_top.)
	never = np.zeros(len(B.tris), bool)
	if kit.any():
		up = up_top(name)
		never = (KIT_JERSEY & up) | ((B.wear == 1) & ~up)
		under |= never
	# (But none of him that can be seen in under it, in any outfit it is
	# worn in: at its collar and its cuffs his skin, not the inside of its
	# back through teeth.)
	look = np.nonzero(under & ~never)[0]
	got = seen.seen(outfits(name), B.P, B.tris[look], seen.tree([(V, T)]))
	under[look[got]] = False
	hide[under] |= np.uint32(1 << gi)
	print(f"{name}: {got.sum()} faces of him seen in under it, drawn", file=sys.stderr)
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
OUTFITS = {t: [t] if t in KIT_TOPS else [t, "joggers"] for t in TOPS}
OUTFITS.update({b: ["tee", b] for b in BOTTOMS})
for outfit, worn in OUTFITS.items():
	bits = sum(1 << GARMENTS.index(g) for g in worn)
	# (A top worn over his uniform: with what of it shows under it.)
	body = B.tris[(kit_shown(outfit) if outfit in KIT_TOPS else BARE) & ((hide_shade & bits) == 0)]
	cloth = [T_staff[ranges[g]["faces"][0] : ranges[g]["faces"][0] + ranges[g]["faces"][1]] + B.N for g in worn]
	tris = np.concatenate([body] + cloth)
	which = [B.N + i for g in worn if g not in done for i in range(ranges[g]["points"][0], sum(ranges[g]["points"]))]
	k = shade_of(tris, which)
	for g in worn:
		if g not in done:
			a, n = ranges[g]["points"]
			shade[a : a + n] = k[B.N + a : B.N + a + n]
			done.add(g)
	print(f"shade with the {outfit}: mean kept {shade.mean():.3f}", file=sys.stderr)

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
	"""The body these were made on, as streetWear.ts streetOf checks it: its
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
	o.write(
		"// A PLAYER'S STREET CLOTHES, BAKED by tools/court3d-body/streetwear.py -\n"
		"// made in Blender as cloth by street.py, on the players' body as baked\n"
		"// (bodyMesh.data.ts: its points and faces so many, as `body` has them).\n"
		"// Do not edit: bake it again.\n"
	)
	o.write("export const STREET_DATA = {\n")
	o.write(f"\tbody: {{ points: {B.N}, faces: {len(B.tris)}, sum: {body_sum()} }},\n")
	o.write(f"\tgarments: {json.dumps(GARMENTS)},\n")
	o.write(f"\ttops: {json.dumps(TOPS)},\n")
	o.write(f"\tbottoms: {json.dumps(BOTTOMS)},\n")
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
print(f"street: {NS} points, {len(T_out)} faces -> {OUT}", file=sys.stderr)
