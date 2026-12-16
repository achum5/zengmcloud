# A TOOL, not part of the game: his jersey's collar - the cloth round the
# bottom of his neck - made again so every real jersey's neck can be cut
# from it as its own is cut (see kitArt.ts KitNeck, sculptGl.ts neckDist).
#
# His jersey as baked (clothes.py, garments.py) is cut at the game's V. A
# jersey cut higher (a crew neck) needs cloth where that V is open; one cut
# deeper or wider, cloth that lies on him there as his skin does - it is
# painted his skin, past the neck it is cut at. So: the jersey's faces
# round his neck, out to past the deepest and widest neck any jersey has
# (OUTER, and MARGIN past it), are let go; in their place, cloth from there
# up to the foot of his neck (ENVELOPE) - rings of it round his neck, each
# a little out from his skin (HUG; at its outer ring as far out as the
# jersey it meets), held as his skin is there. His skin under it is not
# drawn in his uniform, nor his T-shirt (its front in the V is painted on
# the cloth). Only the jersey's own faces round his neck change: the body,
# his shoes, the rest of his uniform and its fold, and every point and face
# index before them, stay as they are - the new points and faces go after
# all of them.
#
#   python3 tools/court3d-body/collar.py \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts
#
# (Run with Blender's Python - pip bpy - for its BVH trees.) Its creases'
# shade is baked again after it (shade.py), the collar's own in it.
import base64
import json
import os
import re
import subprocess
import sys

import bpy  # noqa: F401 (mathutils comes with it)
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cut  # noqa: E402
import rest  # noqa: E402

OUT = sys.argv[1]
META = OUT.replace(".data.ts", ".meta.ts")
B = rest.Body(OUT)
H = cut.H
SW = cut.SW
SIDE = cut.CUT["side"]
# (See sculpt.ts NECK_SIDES.)
NECK_SIDES = 0.15
TOP = cut.CUT["top"]

# The highest, narrowest neck a jersey can be cut at - a crew neck round the
# foot of his neck (0.345 of his shoulders' half-width, his neck itself
# 0.32 of it; 0.01 of his height down in front, as round as a circle):
# real ones, measured from photos, came out as narrow as 0.35 and as high
# as 0.036 (2026-12-05) - and the deepest, widest of any (the pack's neck
# measurements): feet (W his shoulders' half-width, D its scoop's depth
# under the tops of his shoulders, p how round, N its point's depth, V how
# far out its point's sides reach his shoulders).
_NECKS = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "collar.json")))
ENVELOPE = _NECKS["envelope"]
OUTER = _NECKS["outer"]
BACK = 0.036 * H
BACK_W = SW * 0.515
# (Let go this much past the deepest and widest - feet; how far out from
# his skin the collar lies, heights; how far apart its rings are, feet;
# how many points round each.)
MARGIN = 0.07
SHOULDERS = 0.1
MARGIN_UP = 0.12
MIN_STRIP = 3
# (How far from where its open edge should be, feet, its loop may go;
# how much every foot of it costs, more than how far it is from there;
# how near straight behind him it starts, degrees.)
LOOP_NEAR = 0.3
LOOP_EVEN = 0.02
LOOP_START = 20
# (How far up the collar from the jersey where it was made is painted on
# it as the jersey's is, less and less - feet.)
PAINT_FADE = 0.3
# (Nothing let go this far out across him: his straps.)
STRAP_IN = 0.32
HUG = 0.0018
RING_STEP = 0.055
ROUND = 120
# (Under it this far, his T-shirt is let go: it lies on him as near as
# the collar does, which goes over it.)
T_UNDER = 0.002
# (His neck's own shade, this near over its open edge - feet.)
NECK_NEAR = 0.06
# (How many times its shade is evened out with its neighbors'.)
SHADE_EVEN = 4
# (Under his uniform this far, heights, a face of his trunk is not drawn in
# it: garments.py's.)
UNDER_IN = 0.01
JERSEY = 16
TEE = 19


def front_drop(aS, nk):
	"""How far under the tops of his shoulders a neck is cut in front, and
	how steeply, at aS out from his middle (feet). A neck here is the
	highest (or lowest) of many: a table of drops out to its width."""
	xs, ds = np.asarray(nk["xs"], float), np.asarray(nk["ds"], float)
	drop = np.interp(aS, xs, ds, right=0.0)
	slope = np.abs(np.interp(aS, (xs[1:] + xs[:-1]) / 2, np.diff(ds) / np.diff(xs)))
	slope = np.minimum(60, slope)
	W = nk["W"]
	drop = np.where(aS >= W, 0, drop)
	slope = np.where(aS >= W, ds[0] / W, slope)
	return drop, slope


def neck_dist(U, S, F, nk):
	"""How far into the cloth from this neck's edge (feet; < 0, in the hole):
	in front, from the curve of its edge across him, his height against how
	far out; at his back, as every jersey's is cut (sculptGl.ts torsoAt)."""
	U, S, F = (np.asarray(x, float) for x in (U, S, F))
	aS = np.abs(S)
	xs = np.append(np.asarray(nk["xs"], float), nk["W"])
	us = TOP - np.append(np.asarray(nk["ds"], float), 0.0)
	# (Its edge: the curve, then straight up off the tops of his shoulders.)
	xs = np.append(xs, nk["W"])
	us = np.append(us, TOP + 1.0)
	px, pu = aS[..., None], U[..., None]
	ax, au, bx, bu = xs[:-1], us[:-1], xs[1:], us[1:]
	dx, du = bx - ax, bu - au
	t = np.clip(((px - ax) * dx + (pu - au) * du) / np.maximum(dx * dx + du * du, 1e-12), 0, 1)
	dist = np.sqrt((px - ax - t * dx) ** 2 + (pu - au - t * du) ** 2).min(-1)
	fd, _ = front_drop(aS, nk)
	inside = (aS < nk["W"]) & (U > TOP - fd)
	front = np.where(inside, -dist, dist)
	W = BACK_W
	wN = np.minimum(1, aS / W)
	slope = 2 * BACK * wN / W
	below = (TOP - BACK * (1 - wN * wN) - U) / np.sqrt(1 + slope * slope)
	back = np.where(aS >= W, np.maximum(aS - W, below), np.where(below > 0, below, np.maximum(below, aS - W)))
	# (Front and back met at the sides of his neck as the game meets them -
	# sculpt.ts NECK_SIDES: a step there, F >= 0 or not, stood the collar's
	# top up a spike at the tops of his straps, 2026-12-05.)
	t = np.clip((F + NECK_SIDES * SIDE) / (2 * NECK_SIDES * SIDE), 0, 1)
	t = t * t * (3 - 2 * t)
	return back + (front - back) * t


PEL = B.J["pelvis"]


def usf(P):
	r = (np.asarray(P, float) - PEL) * H
	return r[..., 2], r[..., 1], r[..., 0]


def to_P(U, S, F):
	return PEL + np.array([F, S, U], float) / H


part = B.face[:, 0] // 8
# (His own points first, his uniform's after them - each with where it was
# made, see garments.py paint: its first is his jersey's.)
_made = re.search(r'\bpaint:\s*"([^"]*)"', open(OUT).read()).group(1)
nBareFile = B.N - len(base64.b64decode(_made)) // 6
assert nBareFile == int(np.nonzero(part == JERSEY)[0].min()), "his uniform's points not after his own"
body_pt = np.arange(B.N) < nBareFile
U_all, S_all, F_all = usf(B.P)
jersey_pt = part == JERSEY
on_jersey = np.array([jersey_pt[t].all() for t in B.tris]) & (B.wear == 2)

# ---- round his neck: where on him each way out from inside it is --------------------
skin_faces = np.nonzero(np.array([k in ("torso", "neck") for k in B.kind_name]) & ((B.wear == 0) | (B.wear == 1) | (B.wear == 5)))[0]
TREE = BVHTree.FromPolygons([tuple(p) for p in B.P], [tuple(int(x) for x in B.tris[f]) for f in skin_faces])
C_U, C_F = 1.72, -0.015
C = to_P(C_U, 0.0, C_F)


def way(th, ph):
	return np.array([np.cos(ph) * np.cos(th), np.cos(ph) * np.sin(th), -np.sin(ph)])


def hit(th, ph):
	loc, n, idx, _ = TREE.ray_cast(Vector(C), Vector(way(th, ph)))
	if loc is None:
		return None
	return np.array(loc), np.array(n), skin_faces[idx]


def angles(P):
	d = np.asarray(P) - C
	th = np.arctan2(d[..., 1], d[..., 0])
	ph = np.arctan2(-d[..., 2], np.hypot(d[..., 0], d[..., 1]))
	return th, ph


# The open edge they leave: the loop of kept faces' edges round his neck,
# its points in order round it - the way round that goes as the angle does,
# from the one nearest straight behind him.
def open_edge(kept):
	count = {}
	for t in np.nonzero(kept)[0]:
		a, b, c = (int(x) for x in B.tris[t])
		for x, y in ((a, b), (b, c), (c, a)):
			k = (min(x, y), max(x, y))
			count[k] = count.get(k, 0) + 1
	nb = {}
	for (x, y), n in count.items():
		if n == 1:
			nb.setdefault(x, []).append(y)
			nb.setdefault(y, []).append(x)
	loops = []
	seen = set()
	for v in nb:
		if v in seen:
			continue
		loop = []
		todo = [v]
		seen.add(v)
		while todo:
			x = todo.pop()
			loop.append(x)
			for y in nb[x]:
				if y not in seen:
					seen.add(y)
					todo.append(y)
		loops.append(loop)
	# (His neck's: the one nearest the middle across him, highest up - of
	# those round him, never a few faces' hole.)
	loops.sort(key=lambda L: (len(L) < 20, abs(S_all[L].mean()) - U_all[L].mean()))
	L0 = loops[0]
	th_all, _ = angles(B.P[L0])
	walk = [L0[int(np.argmin(th_all))]]
	prev = -1
	while len(walk) < len(L0):
		nxt = [y for y in nb[walk[-1]] if y != prev and y not in walk[-2:]]
		if not nxt:
			raise SystemExit("his neck's edge is not one loop")
		prev = walk[-1]
		walk.append(nxt[0])
	th_w, _ = angles(B.P[walk])
	if np.unwrap(th_w)[len(walk) // 4] < th_w[0]:
		walk = [walk[0]] + walk[1:][::-1]
	return walk, len(loops)


# ---- the jersey's faces round his neck, let go ------------------------------------
# Out to MARGIN past the deepest, widest neck any jersey has (less past it
# up on his shoulders, none at their tops: his straps stay): all inside
# the loop of the jersey's own edges round his neck that lies nearest
# there and goes on round him as the angle does all the way - the
# cheapest such loop, edge by edge. (Where it went back round him, the
# collar's first ring, made round him as the angle goes, lay over the
# jersey there, folded: what is painted on the two drawn in steps along
# the trim, and a spike up at his straps' tops, 2026-12-05. Faces let go
# by their corners left an edge that zigzags so on a jersey of long thin
# faces, and letting more go where it did ate a way through to his arm's
# hole, 2026-12-16.)
taper = np.clip((U_all[jersey_pt].max() - SHOULDERS - U_all) / MARGIN_UP, 0, 1)
want = neck_dist(U_all, S_all, F_all, OUTER) - MARGIN * taper * (F_all > 0)
th_pt = angles(B.P)[0]
jersey_faces = np.nonzero(on_jersey)[0]
edge_faces = {}
for t in jersey_faces:
	a, b, c = (int(x) for x in B.tris[t])
	for x, y in ((a, b), (b, c), (c, a)):
		edge_faces.setdefault((min(x, y), max(x, y)), []).append(t)
nbrs = {}
for x, y in edge_faces:
	if abs(S_all[x]) < STRAP_IN and abs(S_all[y]) < STRAP_IN and min(want[x], want[y]) < LOOP_NEAR:
		nbrs.setdefault(x, []).append(y)
		nbrs.setdefault(y, []).append(x)


def edge_cost(x, y):
	return float(np.linalg.norm(B.P[x] - B.P[y]) * H) * (LOOP_EVEN + (abs(want[x]) + abs(want[y])) / 2)


def loop_from(s):
	"""The cheapest loop round him from s, on round as the angle goes."""
	phi = {v: (th_pt[v] - th_pt[s]) % (2 * np.pi) for v in nbrs}
	dist = {s: 0.0}
	came = {}
	for a in sorted(nbrs, key=phi.get):
		if a not in dist:
			continue
		for b in nbrs[a]:
			step = phi[b] - phi[a]
			if b != s and 0 < step < np.pi and dist[a] + edge_cost(a, b) < dist.get(b, np.inf):
				dist[b] = dist[a] + edge_cost(a, b)
				came[b] = a
	best, last = np.inf, None
	for a in nbrs[s]:
		if a in dist and phi[a] > np.pi and dist[a] + edge_cost(a, s) < best:
			best, last = dist[a] + edge_cost(a, s), a
	if last is None:
		return np.inf, None
	loop = [last]
	while loop[-1] != s:
		loop.append(came[loop[-1]])
	return best, loop[::-1]


starts = [v for v in nbrs if abs(np.angle(np.exp(1j * (th_pt[v] - np.pi)))) < np.radians(LOOP_START)]
cost, loop = min((loop_from(v) for v in starts), key=lambda r: r[0])
if loop is None:
	raise SystemExit("no loop of his jersey's edges round his neck")
on_loop = {(min(x, y), max(x, y)) for x, y in zip(loop, loop[1:] + loop[:1])}
# (Inside it: every face from his neck's hole on, never over the loop.)
hole, _ = open_edge(on_jersey)
todo = [edge_faces[k][0] for k in ((min(x, y), max(x, y)) for x, y in zip(hole, hole[1:] + hole[:1])) if k not in on_loop]
gone = np.zeros(len(B.tris), bool)
gone[todo] = True
while todo:
	t = todo.pop()
	a, b, c = (int(x) for x in B.tris[t])
	for x, y in ((a, b), (b, c), (c, a)):
		k = (min(x, y), max(x, y))
		if k in on_loop:
			continue
		for u in edge_faces[k]:
			if not gone[u]:
				gone[u] = True
				todo.append(u)
kept = on_jersey & ~gone
L0, n_loops = open_edge(kept)
th = np.unwrap(angles(B.P[L0])[0])
if (th < np.maximum.accumulate(th) - 1e-9).any() or set(L0) != set(loop):
	raise SystemExit("his neck's edge still goes back round him")
print(f"jersey: {on_jersey.sum()} faces, {gone.sum()} round his neck let go; open edges {n_loops}: the neck's {len(L0)} points, from U {U_all[L0].min():.2f} to {U_all[L0].max():.2f}", file=sys.stderr)

PH_LO, PH_HI = np.radians(-60), np.radians(80)


def env_ph(th):
	"""The way out at angle th round his neck where the highest neck is cut."""
	def d_at(ph):
		h = hit(th, ph)
		if h is None:
			return None
		return float(neck_dist(*usf(h[0]), ENVELOPE))

	phs = np.linspace(PH_LO, PH_HI, 141)
	vals = [d_at(p) for p in phs]
	for k in range(len(phs) - 1):
		a, b = vals[k], vals[k + 1]
		if a is not None and b is not None and a < 0 <= b:
			lo, hi = phs[k], phs[k + 1]
			for _ in range(30):
				m = (lo + hi) / 2
				v = d_at(m)
				if v is None or v < 0:
					lo = m
				else:
					hi = m
			return hi
	raise SystemExit(f"no edge round his neck at {np.degrees(th):.0f} deg")


th0, ph0 = angles(B.P[L0])
th0 = np.maximum.accumulate(np.unwrap(th0))
THS = np.linspace(-np.pi, np.pi, ROUND, endpoint=False) + np.pi / ROUND
ph_env = np.array([env_ph(t) for t in THS])


def wrap_interp(th, xs, ys):
	xs = np.concatenate([xs - 2 * np.pi, xs, xs + 2 * np.pi])
	ys = np.concatenate([ys, ys, ys])
	return np.interp(th, xs, ys)


ph_l0 = wrap_interp(THS, th0, ph0)
# (Round the back of his neck, where every jersey is cut as he has it now:
# a thin strip still, so the collar is one piece.)
ph_env = np.minimum(ph_env, ph_l0 - np.radians(MIN_STRIP))

# How far out from his skin the jersey is where it meets the collar (heights).
def off_skin(P):
	loc, n, idx, d = TREE.find_nearest(Vector(P))
	return float(d), np.array(n)


l0_off = np.array([off_skin(B.P[v])[0] for v in L0])
off_l0 = wrap_interp(THS, th0, l0_off)

# ---- the rings ----------------------------------------------------------------------
# (Ring 0 is the jersey's own edge; then rings out from his skin, from its
# way out to the collar's open edge, the last.)
gap = np.array([np.linalg.norm(hit(t, a)[0] - hit(t, b)[0]) * H for t, a, b in zip(THS, ph_l0, ph_env)])
K = max(2, int(np.ceil(gap.max() / RING_STEP)))
print(f"collar: {K} rings of {ROUND}, up to {gap.max():.2f} ft deep", file=sys.stderr)
new_P = []
new_face = []
new_hold = []
new_dist = []
# (How much of where the jersey's edge was made - see garments.py paint -
# each point has, as it has of the jersey's way out from his skin: what is
# printed on him goes on over where the two meet, never a step there.)
new_made = []
for k in range(1, K + 1):
	s = k / K
	for t, a, b, o, g in zip(THS, ph_l0, ph_env, off_l0, gap):
		ph = a + (b - a) * s
		h = hit(t, ph)
		if h is None:
			raise SystemExit("a way out that misses him")
		loc, n, f = h
		# (Out from his skin as the jersey is where it meets it, then as
		# little as lies on him.)
		e = HUG + (o - HUG) * max(0.0, 1 - s * g / MARGIN) ** 2
		new_P.append(loc + n * e)
		new_face.append(f)
		new_dist.append((1 - s) * gap.max() / H)
		# (Over PAINT_FADE out from it, evenly: over a strip as narrow as
		# MARGIN, the trim of a neck cut there came out jagged, 2026-12-05.)
		fade = min(1.0, s * g / PAINT_FADE)
		new_made.append(1 - fade * fade * (3 - 2 * fade))
new_P = np.array(new_P)
N0 = B.N
nN = len(new_P)


def ring_ix(k, j):
	return N0 + (k - 1) * ROUND + (j % ROUND)


tris = []
# Ring 0 (the jersey's edge, its own points) to ring 1, by angle round.
i, j = 0, 0
n0 = len(L0)
r1 = THS
while i < n0 or j < ROUND:
	a0, a1 = th0[i % n0] + 2 * np.pi * (i // n0), th0[(i + 1) % n0] + 2 * np.pi * ((i + 1) // n0)
	b0, b1 = r1[j % ROUND] + 2 * np.pi * (j // ROUND), r1[(j + 1) % ROUND] + 2 * np.pi * ((j + 1) // ROUND)
	if j >= ROUND or (i < n0 and a1 <= b1):
		tris.append((L0[i % n0], L0[(i + 1) % n0], ring_ix(1, j)))
		i += 1
	else:
		tris.append((L0[i % n0], ring_ix(1, j + 1), ring_ix(1, j)))
		j += 1
for k in range(1, K):
	for jj in range(ROUND):
		a, b = ring_ix(k, jj), ring_ix(k, jj + 1)
		c, d = ring_ix(k + 1, jj), ring_ix(k + 1, jj + 1)
		tris.append((a, b, d))
		tris.append((a, d, c))
tris = np.array(tris, np.int64)
# (Faces out of him, as the jersey's are.)
allP = np.concatenate([B.P, new_P])
A, Bq, Cq = allP[tris[:, 0]], allP[tris[:, 1]], allP[tris[:, 2]]
nrm = np.cross(Bq - A, Cq - A)
out = (A + Bq + Cq) / 3 - C
kt = np.nonzero(kept)[0][:50]
ref = np.cross(B.P[B.tris[kt, 1]] - B.P[B.tris[kt, 0]], B.P[B.tris[kt, 2]] - B.P[B.tris[kt, 0]])
ref_out = (B.P[B.tris[kt]].mean(axis=1) - C)
jersey_out = np.sign((ref * ref_out).sum(1).mean())
flip = np.sign((nrm * out).sum(1)) != jersey_out
tris[flip] = tris[flip][:, [0, 2, 1]]

# ---- how each new point is held: as his skin under it, blended from the jersey's
# own hold at its edge ---------------------------------------------------------------
NB = len(B.BONES)


def skin_hold(P, f):
	a, b, c = B.P[B.tris[f]]
	v0, v1, v2 = b - a, c - a, P - a
	d00, d01, d11 = v0 @ v0, v0 @ v1, v1 @ v1
	d20, d21 = v2 @ v0, v2 @ v1
	den = d00 * d11 - d01 * d01
	w1 = (d11 * d20 - d01 * d21) / den
	w2 = (d00 * d21 - d01 * d20) / den
	w = np.clip([1 - w1 - w2, w1, w2], 0, 1)
	w /= w.sum()
	W = np.zeros(NB)
	for corner, wc in zip(B.tris[f], w):
		for bn, wb in B.rows(int(corner)):
			W[bn] += wc * wb
	return W / W.sum()


def own_hold(i):
	W = np.zeros(NB)
	for bn, wb in B.rows(i):
		W[bn] += wb
	return W


l0_hold = np.array([own_hold(v) for v in L0])
rows = []
for q in range(nN):
	k = q // ROUND + 1
	t = THS[q % ROUND]
	W = skin_hold(new_P[q], new_face[q])
	# (Its first rings as the jersey's edge is held, so they go together.)
	s = min(1.0, (k - 1) / 2)
	j = int(np.argmin(np.abs(np.angle(np.exp(1j * (th0 - t))))))
	W = (1 - s) * l0_hold[j] + s * W
	fifth = np.sort(W)[-5]
	w = {bn: float(x - fifth) for bn, x in enumerate(W) if x > fifth}
	top = sorted(w.items(), key=lambda x: -x[1])[:4]
	tot = sum(x[1] for x in top)
	top = [(bn, x / tot) for bn, x in top if x / tot >= 0.02]
	tot = sum(x[1] for x in top)
	qq = [int(round(x / tot * 255)) for _, x in top]
	qq[0] += 255 - sum(qq)
	rows.append([(bn, qv, np.round(B.local_of(bn, new_P[q]) / B.STEP)) for (bn, _), qv in zip(top, qq) if qv > 0])

# ---- his shade there: his skin's under it, till shade.py bakes it (at the end) ---------
data = open(OUT).read()


def field(name, dtype):
	m = re.search(rf'\b{name}:\s*"([^"]*)"', data)
	return np.frombuffer(base64.b64decode(m.group(1)), dtype).copy()


shade = field("shade", np.uint8).reshape(-1, 2)
new_shade = np.array([shade[B.tris[f][0]] for f in new_face], np.uint8)

# ---- the body and his T-shirt under it ------------------------------------------------
def under_collar(P):
	"""How far under the collar (heights; < 0 not under it)."""
	th, ph = angles(P)
	lo = wrap_interp(th, THS, ph_env)
	hi = wrap_interp(th, THS, ph_l0)
	U, S, F = usf(P)
	d = neck_dist(U, S, F, ENVELOPE) / H
	return np.where((ph > lo) & (ph < hi + np.radians(2)), d, -1.0)


def past_collar(P):
	"""Out under his jersey past the collar, from his neck."""
	th, ph = angles(P)
	return ph >= wrap_interp(th, THS, ph_l0) + np.radians(2)


face = B.face.copy()
wear = B.wear.copy()
trunk = np.zeros(B.N, bool)
for tri, kn in zip(B.tris, B.kind_name):
	if kn == "torso":
		trunk[tri] = True
trunk &= body_pt
cov = under_collar(B.P)
cover = np.where(trunk, np.maximum(face[:, 2] / 1e5, cov), face[:, 2] / 1e5)
face[trunk, 2] = np.clip(np.round(cover[trunk] * 1e5), -32767, 32767).astype(np.int16)
# (Of him, what is under it all over - or under it and on under his
# jersey past it - is not drawn in his uniform: the collar lies nearer him
# than his jersey does, and as he moves the two do not quite go together -
# his skin came through it in specks.)
hid = 0
in_under = (cov >= 0) | (past_collar(B.P) & (face[:, 2] > 0) & trunk)
for t, (tri, kn) in enumerate(zip(B.tris, B.kind_name)):
	if kn in ("torso", "neck") and wear[t] in (0, 5) and body_pt[tri].all() and in_under[tri].all() and (cov[tri] >= 0).any():
		wear[t] = 1
		hid += 1
		# (Its points as far under his uniform as a face of his trunk not
		# drawn in it - see garments.py UNDER_IN.)
		at = tri[trunk[tri]]
		face[at, 2] = np.maximum(face[at, 2], round(UNDER_IN * 1e5))
# (And so every face of his trunk all that far under it.)
deep = trunk & (face[:, 2] >= round(UNDER_IN * 1e5))
for t, (tri, kn) in enumerate(zip(B.tris, B.kind_name)):
	if kn == "torso" and wear[t] in (0, 5) and deep[tri].all():
		wear[t] = 1
		hid += 1
# (Faces let go are left with all three corners at one point - drawn as
# nothing - so every other face keeps its place: the officials' clothes
# say which of his faces they hide by place, see staffWear.ts.)
dropped = np.zeros(len(B.tris), bool)
tee_gone = 0
tee_pt = part == TEE
for t in np.nonzero(wear == 4)[0]:
	tri = B.tris[t]
	if tee_pt[tri].all() and cov[tri].min() >= T_UNDER:
		dropped[t] = True
		tee_gone += 1
dropped |= gone
# (Points no face is on now, far from every edge: never painted as one.)
on_face = np.zeros(B.N, bool)
on_face[B.tris[~dropped].ravel()] = True
on_face[tris[tris < N0]] = True
orphan = ~body_pt & ~on_face
face[orphan, 2] = 32767
print(f"under it: {hid} faces of him and {tee_gone} of his T-shirt no longer drawn", file=sys.stderr)

# ---- how far each point of his jersey is from its edges ------------------------------
# (As meshBody.ts edgesApart has it, over his jersey's faces, its neck
# - the collar's open edge now - and its armholes apart: the nearer of the
# two baked, which it checks its own against.)
import heapq  # noqa: E402

allP_new = np.concatenate([B.P, new_P])
J_faces = [tuple(int(x) for x in B.tris[t]) for t in np.nonzero(on_jersey & ~dropped)[0]]
J_faces += [tuple(int(x) for x in t) for t in tris]
J_faces = [t for t in J_faces if len(set(t)) == 3 and all(x >= N0 or jersey_pt[x] for x in t)]
ecount = {}
adj = {}
for a, b, c in J_faces:
	for x, y in ((a, b), (b, c), (c, a)):
		k = (min(x, y), max(x, y))
		ecount[k] = ecount.get(k, 0) + 1
		adj.setdefault(x, set()).add(y)
		adj.setdefault(y, set()).add(x)
onb = {}
for (x, y), n in ecount.items():
	if n == 1:
		onb.setdefault(x, []).append(y)
		onb.setdefault(y, []).append(x)
seen = set()
edge_loops = []
for v in onb:
	if v in seen:
		continue
	L = []
	todo = [v]
	seen.add(v)
	while todo:
		x = todo.pop()
		L.append(x)
		for y in onb[x]:
			if y not in seen:
				seen.add(y)
				todo.append(y)
	edge_loops.append(L)
last_ring = set(range(N0 + (K - 1) * ROUND, N0 + K * ROUND))
neck_loop = [L for L in edge_loops if last_ring & set(L)]
U_new = usf(allP_new)[0]
arm_loops = [L for L in edge_loops if not (last_ring & set(L)) and U_new[L].mean() > 1.0]
assert len(neck_loop) == 1 and len(arm_loops) == 2, f"his jersey's edges: {[len(L) for L in edge_loops]}"


def apart(starts):
	d = {v: 0.0 for v in starts}
	h = [(0.0, v) for v in starts]
	while h:
		at, v = heapq.heappop(h)
		if at > d[v]:
			continue
		for y in adj[v]:
			nd = at + float(np.linalg.norm(allP_new[v] - allP_new[y]))
			if nd < d.get(y, np.inf):
				d[y] = nd
				heapq.heappush(h, (nd, y))
	return d


d_neck = apart(neck_loop[0])
d_arm = apart(arm_loops[0] + arm_loops[1])
new_dist = [0.0] * nN
for v in adj:
	q = min(32767, round(min(d_neck.get(v, np.inf), d_arm.get(v, np.inf)) * 1e5))
	if v >= N0:
		new_dist[v - N0] = q / 1e5
	else:
		face[v, 2] = q

# ---- out --------------------------------------------------------------------------------
counts = field("counts", np.uint8)
bone = field("bone", np.uint8)
weight = field("weight", np.uint8)
local = field("local", np.int16).reshape(-1, 3)
arm = field("arm", np.uint8)
paint = field("paint", np.int16)
tris_all = field("tris", np.uint16).reshape(-1, 3)
kind_all = field("kind", np.uint8)
loc = np.array([lq for r in rows for _, _, lq in r], float)
assert np.abs(loc).max() <= 32767, "a point too far from its piece for the body's step"
# (Its points go in before his T-shirt's - those are drawn only on him in
# one, see meshBody.ts teeFrom - and every face's corners after them on by
# as many; its faces after all of them.)
T0 = int(np.nonzero(part == TEE)[0].min())
e0 = int(counts[:T0].sum())
new_counts = np.array([len(r) for r in rows], np.uint8)
ins = lambda arr, at, more: np.concatenate([arr[:at], more, arr[at:]])
counts_o = ins(counts, T0, new_counts)
bone_o = ins(bone, e0, np.array([b for r in rows for b, _, _ in r], np.uint8))
weight_o = ins(weight, e0, np.array([w for r in rows for _, w, _ in r], np.uint8))
local_o = ins(local, e0, loc.astype(np.int16)).ravel()
arm_o = ins(arm, T0, np.zeros(nN, np.uint8))
new_face4 = np.array([[JERSEY * 8, 0, int(min(32767, round(d * 1e5))), 0] for d in new_dist], np.int16)
face_o = ins(face, T0, new_face4).ravel()
made = paint.reshape(-1, 3)[np.asarray(L0) - nBareFile].astype(float)
# (Round it as its edge has it, evened out with its neighbors': its points
# far apart along his jersey's edge, each made a little off its own.)
made = np.stack([wrap_interp(THS, th0, made[:, i]) for i in range(3)], 1)
for _ in range(SHADE_EVEN):
	made = (np.roll(made, 1, 0) + 2 * made + np.roll(made, -1, 0)) / 4
new_paint = made[np.arange(nN) % ROUND] * np.asarray(new_made)[:, None]
paint_o = ins(paint, (T0 - nBareFile) * 3, np.round(new_paint).astype(np.int16).ravel())
shade_o = ins(shade, T0, new_shade).ravel()
assert N0 + nN < 65536


def moved(t):
	t = np.asarray(t, np.int64)
	return np.where(t >= N0, t - N0 + T0, np.where(t >= T0, t + nN, t))


tris_kept = tris_all.copy()
tris_kept[dropped] = tris_kept[dropped][:, :1]
tris_o = np.concatenate([moved(tris_kept), moved(tris)]).astype(np.uint16).ravel()
kind_o = np.concatenate([kind_all, np.full(len(tris), B.KINDS.index("torso"), np.uint8)])
wear_o = np.concatenate([wear, np.full(len(tris), 2, np.uint8)])
b64 = lambda a: base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
NEW = dict(counts=counts_o, bone=bone_o, weight=weight_o, local=local_o, tris=tris_o, kind=kind_o, arm=arm_o, face=face_o, wear=wear_o, paint=paint_o, shade=shade_o)
for name, arr in NEW.items():
	data, n = re.subn(rf'(\b{name}:\s*)"[^"]*"', lambda m: f'{m.group(1)}"{b64(arr)}"', data, count=1)
	assert n == 1, name
data = data.replace("garments.py (clothes.py).", "garments.py (clothes.py), its collar by collar.py.", 1)
open(OUT, "w").write(data)
meta = open(META).read()
meta = re.sub(r"points: \d+", f"points: {N0 + nN}", meta)
meta = meta.replace("garments.py (clothes.py).", "garments.py (clothes.py), its collar by collar.py.", 1)
open(META, "w").write(meta)
# The officials' and coaches' clothes and the street clothes were made on
# his body as it is to its T-shirt (staffwear.py, streetwear.py body_sum):
# so they still are, its points numbered on.
def body_sum(n_pts, n_faces):
	h = 0
	for v in tris_o[: n_faces * 3].astype(np.int64):
		h = (h * 31 + (int(v) & 0xFFFF)) & 0xFFFFFFFF
	ent = int(counts_o[:n_pts].astype(np.int64).sum())
	for v in local_o[: ent * 3].astype(np.int64):
		h = (h * 31 + (int(v) & 0xFFFF)) & 0xFFFFFFFF
	return h


for other in ("staffMesh.data.ts", "streetMesh.data.ts"):
	path = os.path.join(os.path.dirname(OUT), other)
	txt = open(path).read()
	m = re.search(r"body: \{ points: (\d+), faces: (\d+), sum: (\d+) \}", txt)
	txt = txt.replace(m.group(0), f"body: {{ points: {m.group(1)}, faces: {m.group(2)}, sum: {body_sum(int(m.group(1)), int(m.group(2)))} }}", 1)
	open(path, "w").write(txt)
# (The shade in his creases, the collar's own among them: see shade.py.)
subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "shade.py"), OUT], check=True)
# (Up it, more and more as his neck's own just over its open edge is - his
# skin in a deep neck lies on from his neck with no step in its shade.)
data = open(OUT).read()
m = re.search(r'(\bshade:\s*)"([^"]*)"', data)
sh = np.frombuffer(base64.b64decode(m.group(2)), np.uint8).reshape(-1, 2).astype(float)
neck_pts = np.unique(np.concatenate([B.tris[f] for f, kn in enumerate(B.kind_name) if kn == "neck"]))
U_neck = U_all[neck_pts]
top = new_P[(K - 1) * ROUND :]
U_top = usf(top)[0]
own = sh[T0 + (K - 1) * ROUND : T0 + K * ROUND, 1].copy()
at_neck = own.copy()
for j in range(ROUND):
	near = (np.linalg.norm(B.P[neck_pts] - top[j], axis=1) * H < NECK_NEAR) & (U_neck > U_top[j] + 0.005)
	if near.any():
		at_neck[j] = sh[neck_pts[near], 1].mean()
for k in range(1, K + 1):
	s = (k - 1) / (K - 1)
	ix = slice(T0 + (k - 1) * ROUND, T0 + k * ROUND)
	sh[ix, 1] = sh[ix, 1] + (at_neck - own) * s
# (Evened out over it, its rays' grain: its points with their neighbors,
# the jersey's round it as they are.)
mt = re.search(r'\btris:\s*"([^"]*)"', data)
tr = np.frombuffer(base64.b64decode(mt.group(1)), np.uint32 if tris_o.dtype.itemsize == 4 else np.uint16).reshape(-1, 3).astype(np.int64)
mine = np.zeros(len(sh), bool)
mine[T0 : T0 + nN] = True
tr = tr[mine[tr].any(1) & (tr[:, 0] != tr[:, 1])]
for _ in range(SHADE_EVEN):
	tot = sh[:, 1].copy()
	cnt = np.ones(len(sh))
	for a, b in ((0, 1), (1, 2), (2, 0)):
		np.add.at(tot, tr[:, a], sh[tr[:, b], 1])
		np.add.at(cnt, tr[:, a], 1)
		np.add.at(tot, tr[:, b], sh[tr[:, a], 1])
		np.add.at(cnt, tr[:, b], 1)
	sh[mine, 1] = (tot / cnt)[mine]
q = np.round(np.clip(sh, 0, 255)).astype(np.uint8)
data = data[: m.start()] + m.group(1) + '"' + b64(q) + '"' + data[m.end() :]
open(OUT, "w").write(data)
print(f"collar: {N0} -> {N0 + nN} points, {len(B.tris)} -> {len(B.tris) + len(tris)} faces", file=sys.stderr)
