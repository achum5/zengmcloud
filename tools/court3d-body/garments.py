# A TOOL, not part of the game: the players' uniform (clothes.py) put on the
# baked body (bake.py, shoes.py) - his jersey, his shorts, and his thighs
# under them, as points and faces of the body's own.
#
# Each point of a garment is held by the pieces that hold the skin under it
# (the face of him clothes.py found there, its corners' weights by where on
# it the point is), his jersey by none of his arm's - its straps go with
# his shoulders. On each point, which garment it is (see sculptGl.ts garb),
# where his head's points have where on his face they are:
#
#   face = (part x 8, 0, how far from its open edges x 100000, 0)
#
# (And on each point of his trunk, in the third of them, how far under his
# uniform it is, x 100000: see `cover` below.)
#
# And where each point of a garment was as made, before it hung as cloth
# (how far from where it hangs, in the body's steps): what is printed on it
# is painted there, so a stripe or a panel goes over its folds as a print
# does, not cut up by them (see gpu/men.ts aPaint). Its points' only - in
# `paint`, after the body's points.
#
# And on each face of him what he wears it in (see meshBody.ts WEAR): 0
# whatever he wears; 1 not in his uniform (his skin under it - his own
# shorts as the body is made, his trunk under his jersey); 2 only in it;
# 4 only in it with a T-shirt under his jersey (the tee: clothes.py); 5
# not in that (his skin under the tee - his shoulders, upper arms, the
# bottom of his neck).
#
#   python3 tools/court3d-body/garments.py clothes.npz src/ui/views/LiveGame/court3d/bodyMesh.data.ts
import base64
import os
import re
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cut  # noqa: E402
import rest  # noqa: E402

NPZ, OUT = sys.argv[1], sys.argv[2]
META = OUT.replace(".data.ts", ".meta.ts")
B = rest.Body(OUT)
assert "wear" not in open(OUT).read(), "the body is in its uniform already: bake it again first"
Z = np.load(NPZ)
NAMES = [str(n) for n in Z["names"]]
BONES = B.BONES
BI = {n: i for i, n in enumerate(BONES)}
BAND_U = B.J["pelvis"][2] + (cut.CUT["waist"] + cut.CUT["band"]) / cut.H

# ---- what of him his uniform covers ------------------------------------------------
# How far under his uniform - his jersey from its neck and armholes, his
# shorts from the top of their waistband - each point of his trunk is, as
# the cloth hangs (heights; less than none, that far out from under it):
# the point of the cloth nearest it, how far that is from the cloth's open
# edge, less how far along the cloth the point is from it. On each of his
# trunk's points (see `face` below), and what of him is this far under it
# is not drawn in it (see meshBody.ts UNDER_IN): a face all of it, never; a
# face part of it, its pixels that are. (A third of EDGE_SKIN's near end:
# his jersey over what of him is still drawn goes just as his skin does.)
UNDER_IN = 0.01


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


def from_edge(V, T, start):
	"""How far over the cloth each of its points is from its open edge's
	points where start(point) (Dijkstra along its edges)."""
	import heapq

	es = {}
	for t in T:
		for k in range(3):
			a, b = int(t[k]), int(t[(k + 1) % 3])
			key = (min(a, b), max(a, b))
			es[key] = es.get(key, 0) + 1
	nb = [[] for _ in range(len(V))]
	for a, b in es:
		L = float(np.linalg.norm(V[a] - V[b]))
		nb[a].append((b, L))
		nb[b].append((a, L))
	d = np.full(len(V), 9.0)
	heap = []
	for (a, b), n in es.items():
		if n == 1:
			for v in (a, b):
				if start(V[v]) and d[v] > 0:
					d[v] = 0.0
					heap.append((0.0, v))
	heapq.heapify(heap)
	while heap:
		dv, v = heapq.heappop(heap)
		if dv > d[v]:
			continue
		for u, L in nb[v]:
			if dv + L < d[u]:
				d[u] = dv + L
				heapq.heappush(heap, (d[u], u))
	return d


trunk = np.zeros(B.N, bool)
for tri, kn in zip(B.tris, B.kind_name):
	if kn == "torso":
		trunk[tri] = True
HIP_U = B.J["hipR"][2]
cover = np.full(B.N, -9.0)
for name, d in (
	("jersey", Z["jersey_dist"]),
	("shorts", from_edge(Z["shorts_V"], Z["shorts_T"], lambda q: q[2] > HIP_U)),
):
	V, T = Z[name + "_V"], Z[name + "_T"]
	A, Bq, C = V[T[:, 0]], V[T[:, 1]], V[T[:, 2]]
	nrm = np.cross(Bq - A, C - A)
	nrm /= np.maximum(np.linalg.norm(nrm, axis=1), 1e-12)[:, None]
	for i in np.where(trunk)[0]:
		pt = B.P[i]
		w = nearest(pt, A, Bq, C)
		q = w[:, :1] * A + w[:, 1:2] * Bq + w[:, 2:] * C
		gap = np.linalg.norm(pt - q, axis=1)
		f = int(gap.argmin())
		off = pt - q[f]
		along = np.sqrt(max(0.0, float(off @ off) - float(off @ nrm[f]) ** 2))
		cover[i] = max(cover[i], float(w[f] @ d[T[f]]) - along)
# (Of his own shorts, the body's: none - but the faces of them that are his
# thigh's, in under their hem, every corner as thin as his thigh. The top
# of his thigh is drawn in his uniform, and without them is a row of teeth:
# every other face of its first ring is the shorts'. They are painted his
# thigh already - meshGl.ts massAt, past the hem.)
THIN = 1.0
thin = np.zeros(B.N, bool)
for s in "RL":
	hip, knee = B.J["hip" + s], B.J["knee" + s]
	ax = knee - hip
	L = np.linalg.norm(ax)
	ax /= L
	d = B.P - hip
	a = d @ ax / L
	r = np.linalg.norm(d - np.outer(d @ ax, ax), axis=1)
	side = B.P[:, 1] < 0 if s == "R" else B.P[:, 1] >= 0
	thin |= side & (a > 0.5) & (r < THIN * cut.THIGH_R / cut.H)
wear = np.zeros(len(B.tris), np.uint8)
kept = 0
for t, (tri, kn) in enumerate(zip(B.tris, B.kind_name)):
	if kn in ("shortsR", "shortsL"):
		wear[t] = 0 if thin[tri].all() else 1
		kept += 1 - wear[t]
	elif kn == "torso" and cover[tri].min() >= UNDER_IN:
		wear[t] = 1
print(f"his thighs' tops: {kept} faces of his shorts kept", file=sys.stderr)
# (Under a T-shirt, as under his jersey: what of him is this far in under
# it from its collar and its sleeves' hems is not drawn in it - his skin
# shown in his uniform, of his trunk, neck and upper arms.)
TEE_ON = {"torso", "neck", "upperR", "upperL"}
if "tee" in NAMES:
	V, T, d = Z["tee_V"], Z["tee_T"], Z["tee_dist"]
	A, Bq, C = V[T[:, 0]], V[T[:, 1]], V[T[:, 2]]
	nrm = np.cross(Bq - A, C - A)
	nrm /= np.maximum(np.linalg.norm(nrm, axis=1), 1e-12)[:, None]
	under_tee = np.full(B.N, -9.0)
	on = np.zeros(B.N, bool)
	for tri, kn in zip(B.tris, B.kind_name):
		if kn in TEE_ON:
			on[tri] = True
	for i in np.where(on)[0]:
		pt = B.P[i]
		w = nearest(pt, A, Bq, C)
		q = w[:, :1] * A + w[:, 1:2] * Bq + w[:, 2:] * C
		gap = np.linalg.norm(pt - q, axis=1)
		f = int(gap.argmin())
		off = pt - q[f]
		along = np.sqrt(max(0.0, float(off @ off) - float(off @ nrm[f]) ** 2))
		under_tee[i] = float(w[f] @ d[T[f]]) - along
	for t, (tri, kn) in enumerate(zip(B.tris, B.kind_name)):
		if wear[t] == 0 and kn in TEE_ON and under_tee[tri].min() >= UNDER_IN:
			wear[t] = 5
	print(f"under his tee: {(wear == 5).sum()} faces of him", file=sys.stderr)

# ---- his garments' points ----------------------------------------------------------
# (None of a jersey with his arm: so much of it as his upper arm, forearm or
# hand would have, the rest of what holds it has (see ARM_ALL) - but for its
# edges, which go as the skin they lie on goes: this near them all his
# skin's, from this far all its own. His skin shows there, and moving
# another way came through it.)
EDGE_SKIN = (0.012, 0.05)
# (His garments' points' holds evened out over the cloth: so many times,
# each this much of the way to the mean of those round it.)
EVEN = (4, 0.5)
ARM_TO = {}
for s in "RL":
	for b in ("upper", "fore", "hand"):
		ARM_TO[BI[b + s]] = BI["shoulder" + s]
# (Nor any with his leg: what of it his thigh would have - the skin of his
# sides has some of it, up past his waist - his hips'. A jersey is not
# pulled about by his knee coming up; nor is the waistband of his shorts,
# all his hips' and his back's from this far under its top, his skin's own
# way from this far.)
LEG_TO = {}
for s in "RL":
	for b in ("thigh", "shin", "foot"):
		LEG_TO[BI[b + s]] = BI["pelvis"]
BAND_OWN = (0.055, 0.015)
OWN_TO = {"jersey": LEG_TO, "shorts": LEG_TO, "thighs": {}, "tee": {}}
# (What his arm would have of a point of his jersey his shoulder's, where
# the rest of what holds it has less than this of it.)
ARM_ALL = 0.25
infl = []
faces4 = []
paint = []
T_out = []
K_out = []
W_out = []
for i in range(B.N):
	s0, s1 = B.start[i], B.start[i + 1]
	infl.append([(int(B.bone[j]), int(B.weight[j]), B.local[j].astype(float)) for j in range(s0, s1)])
	f4 = np.array(B.face[i])
	if trunk[i]:
		assert f4[2] == 0, "a point of his trunk with where on his face it is"
		f4[2] = int(np.clip(round(cover[i] * 1e5), -32767, 32767))
	faces4.append(f4)
T_out += [tuple(t) for t in B.tris]
K_out += list(B.kind)
W_out += list(wear)
HOLD = {}
for name in NAMES:
	V = Z[name + "_V"]
	T = Z[name + "_T"]
	dist = Z[name + "_dist"]
	bface = Z[name + "_bface"]
	bary = Z[name + "_bary"]
	# (How much each piece holds each point: its own - none of his arm's
	# or his leg's, see OWN_TO - from EDGE_SKIN in from a jersey's edges,
	# his skin's nearer them; his shorts' own up in their waistband.)
	W = np.zeros((len(V), len(BONES)))
	own = np.zeros(len(V))
	even = np.ones(len(V))
	if name == "jersey":
		e = np.clip((dist - EDGE_SKIN[0]) / (EDGE_SKIN[1] - EDGE_SKIN[0]), 0, 1)
		own = even = e * e * (3 - 2 * e)
	elif name == "shorts":
		e = np.clip((Z[name + "_made"][:, 2] - (BAND_U - BAND_OWN[0])) / (BAND_OWN[0] - BAND_OWN[1]), 0, 1)
		own = e * e * (3 - 2 * e)
	skin = np.zeros_like(W)
	mine = np.zeros_like(W)
	arms = np.zeros_like(W)
	for v in range(len(V)):
		for c, wc in zip(B.tris[bface[v]], bary[v]):
			for b, wb in B.rows(c):
				skin[v, b] += wc * wb
				if name == "jersey" and b in ARM_TO:
					arms[v, ARM_TO[b]] += wc * wb
				else:
					mine[v, OWN_TO[name].get(b, b)] += wc * wb
	# (What his arm would have of a point of his jersey, the rest of what
	# holds it has, each as much more as it has already - his shoulder's
	# only where his arm has nearly all of it (the rest under ARM_ALL), on
	# the cap of his shoulder: all of it his shoulder's, the cloth down his
	# side under his arm rode up and down as his shoulder turned.)
	for v in range(len(V)):
		if mine[v].sum() < ARM_ALL:
			mine[v] += arms[v]
	mine /= mine.sum(axis=1, keepdims=True)
	skin /= skin.sum(axis=1, keepdims=True)
	W = own[:, None] * mine + (1 - own)[:, None] * skin
	# (Evened out over the cloth: the face of him nearest a point of it is
	# not the one nearest the next point's, where it hangs off him or his
	# skin's own hold changes fast - and a point held another way than
	# those round it comes out of the cloth, or goes in under it, as he
	# moves. Not a jersey's edges: they go as the skin beside them.)
	if name != "thighs":
		nb = [set() for _ in V]
		for t in T:
			for k in range(3):
				nb[int(t[k])].update((int(t[(k + 1) % 3]), int(t[(k + 2) % 3])))
		nb = [np.array(sorted(x) or [v], int) for v, x in enumerate(nb)]
		for _ in range(EVEN[0]):
			mean = np.stack([W[x].mean(axis=0) for x in nb])
			W += (EVEN[1] * even)[:, None] * (mean - W)
	HOLD[name] = W
# (His jersey where it goes in under his waistband, held as his shorts are
# there - the point of them nearest each of its points - from the top of
# the band, to all its own this far above it: so it stays in under them as
# he bends.)
TUCK_AS = 0.02
if "jersey" in HOLD and "shorts" in HOLD:
	jv, sv = Z["jersey_V"], Z["shorts_V"]
	ju = Z["jersey_made"][:, 2]
	for v in np.where(ju < BAND_U + TUCK_AS)[0]:
		k = (BAND_U + TUCK_AS - ju[v]) / TUCK_AS
		k = min(1.0, k)
		k = k * k * (3 - 2 * k)
		near = int(((sv - jv[v]) ** 2).sum(axis=1).argmin())
		HOLD["jersey"][v] += k * (HOLD["shorts"][near] - HOLD["jersey"][v])
for name in NAMES:
	V = Z[name + "_V"]
	T = Z[name + "_T"]
	kind = Z[name + "_kind"]
	part = Z[name + "_part"]
	dist = Z[name + "_dist"]
	made = Z[name + "_made"]
	W = HOLD[name]
	first = len(infl)
	for v, p in enumerate(V):
		# (Its four pieces that hold it most, each by how much more than
		# the fifth does: so that where one point's fourth is not the
		# next's, neither has much of it - cloth held by the four outright
		# tore there, a fifth of one point his thigh's and of the next his
		# shoulder's.)
		fifth = np.sort(W[v])[-5] if len(BONES) > 4 else 0.0
		w = {b: float(x - fifth) for b, x in enumerate(W[v]) if x > fifth}
		top = sorted(w.items(), key=lambda x: -x[1])[:4]
		tot = sum(x[1] for x in top)
		top = [(b, x / tot) for b, x in top if x / tot >= 0.02]
		tot = sum(x[1] for x in top)
		q = [int(round(x / tot * 255)) for _, x in top]
		q[0] += 255 - sum(q)
		infl.append([(b, qq, np.round(B.local_of(b, p) / B.STEP)) for (b, _), qq in zip(top, q) if qq > 0])
		faces4.append(np.array([int(part[v]) * 8, 0, int(min(32767, round(float(dist[v]) * 1e5))), 0]))
		paint.append(np.round((made[v] - p) / B.STEP))
	T_out += [tuple(int(x) + first for x in t) for t in T]
	K_out += [int(k) for k in kind]
	W_out += [4 if name == "tee" else 2] * len(T)
	print(f"{name}: {len(V)} points, {len(T)} faces", file=sys.stderr)

# ---- out -------------------------------------------------------------------------
n = len(infl)
assert n < 65536
counts_o = np.array([len(r) for r in infl], np.uint8)
bone_o = np.array([b for r in infl for b, _, _ in r], np.uint8)
weight_o = np.array([w for r in infl for _, w, _ in r], np.uint8)
loc = np.array([lq for r in infl for _, _, lq in r], float)
assert np.abs(loc).max() <= 32767, "a point too far from its piece for the body's step"
local_o = loc.astype(np.int16)
tris_o = np.array(T_out, np.uint16)
kind_o = np.array(K_out, np.uint8)
wear_o = np.array(W_out, np.uint8)
face_o = np.array(faces4, np.int16)
paint_a = np.array(paint, float)
assert np.abs(paint_a).max() <= 32767, "a garment hung too far from where it was made"
paint_o = paint_a.astype(np.int16)
data = open(OUT).read()
arm_old = re.search(r'arm:\s*"([^"]*)"', data).group(1)
arm_o = np.zeros(n, np.uint8)
arm_o[: B.N] = np.frombuffer(base64.b64decode(arm_old), np.uint8)
# (Kept as they are: his shoes' other cuts - shoes.py shoeLow, shoeHigh,
# shoeCanvas, by his shoes' own points, which stay where they are: his
# uniform's come after all of his.)
KEEP = ("shoeLow", "shoeHigh", "shoeCanvas")
kept = {m.group(1): m.group(2) for m in re.finditer(r'(\w+):\s*"([^"]*)"', data) if m.group(1) in KEEP}
b64 = lambda a: base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
HEAD = (
	"// THE PLAYERS' BODY, BAKED by tools/court3d-body/bake.py - the court's own\n"
	"// player built in Blender on a real man (human.py) and rigged there\n"
	"// (weights.py), his shoes put on by shoes.py (shoe.py), his uniform by\n"
	"// garments.py (clothes.py). Do not edit: bake it again.\n"
)
meta = open(META).read()
meta_o = re.sub(r"points: \d+", f"points: {n}", meta)
meta_o = HEAD + meta_o[meta_o.index("export const BODY_META") :]
with open(META, "w") as o:
	o.write(meta_o)
with open(OUT, "w") as o:
	o.write(HEAD)
	o.write("export const BODY_DATA = {\n")
	o.write(f'\tcounts: "{b64(counts_o)}",\n\tbone: "{b64(bone_o)}",\n\tweight: "{b64(weight_o)}",\n')
	o.write(f'\tlocal: "{b64(local_o)}",\n\ttris: "{b64(tris_o)}",\n\tkind: "{b64(kind_o)}",\n\tarm: "{b64(arm_o)}",\n\tface: "{b64(face_o)}",\n')
	for name, val in kept.items():
		o.write(f'\t{name}: "{val}",\n')
	o.write(f'\twear: "{b64(wear_o)}",\n\tpaint: "{b64(paint_o)}",\n')
	o.write("};\n")
print(
	f"garments: {B.N} -> {n} points, {len(B.tris)} -> {len(tris_o)} faces ({(wear_o == 1).sum()} of his not in his uniform, {(wear_o == 2).sum()} only in it, {(wear_o == 4).sum()} only with his tee, {(wear_o == 5).sum()} not with it)",
	file=sys.stderr,
)
