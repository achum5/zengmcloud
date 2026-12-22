# A TOOL, not part of the game: his neck made a man's own - the sculpted man
# his body and his head are both made from (human.py, tools/heads/man.py;
# Blender Studio's Human Base Meshes, CC0).
#
# human.py cuts his neck off short of his head and closes it, a round post up
# into the head the court draws on him: no nape running up into his skull, no
# slope of his shoulders' muscle up the sides of it, no cords from behind his
# ears to his collarbones, and a ledge where the head sat on it. The sculpt's
# own neck fits neither end as it is: his trunk is the sculpt's at one size, his
# head bigger than life at another. So here the sculpt's neck is laid out as his
# trunk is at the bottom, as his head is at the top, and between the two on the
# way up; up under his jaw and behind his ears it goes on in as the court's
# heads do there (neck.json: how far out of him their undersides are, round him
# and up him - half way among 27 of the game's own heads in front and behind, at
# his jaw's corners the narrower ones': a wide jaw goes out past a neck, a neck
# never past a jaw). What was his neck's faces
# are taken off his body, and that skin brought down to as many (each edge
# where it matters most: Garland and Heckbert's quadrics) put in their place:
# the same count of points and faces, each in the old one's place in the file
# nearest it - so nothing else of him changes, nor anybody's clothes.
#
# How it is held: low on it, as his body was; up it, by the pieces of his neck
# and then his skull, as far up as each takes it from (see neck.ts). His jersey's
# top edge, painted his skin, lies as his neck under it does; the officials',
# coaches' and street clothes' collars are let out as far as his neck is further
# out than the one they were made on.
#
#   python3 tools/court3d-body/neck.py \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts
#
# (Run with Blender's Python - pip bpy - and scipy; last of all the bakes, and
# once for each: a body it has been over already would lose a little more of
# what his clothes hide. After it, the coarser bodies again: node
# tools/court3d-body/lods.ts.)
import base64
import heapq
import json
import os
import re
import sys
import urllib.request
import warnings
import zipfile
from collections import Counter

import bpy
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree
from mathutils.geometry import delaunay_2d_cdt
from scipy.interpolate import LinearNDInterpolator, NearestNDInterpolator, RegularGridInterpolator
from scipy.ndimage import gaussian_filter
from scipy.optimize import linear_sum_assignment
from scipy.spatial import cKDTree

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rest  # noqa: E402

OUT = sys.argv[1]
CACHE = os.environ.get("HEADS_CACHE", "/tmp/human-base-meshes")
HUMAN_BASE = "human-base-meshes-bundle-v1.4.1"
B = rest.Body(OUT)

# ---- the sculpt's neck, on him ----------------------------------------------------
# (Meters in the sculpt, heights on him; f, s, u.) Laid out as his trunk is
# (human.py PIECES_AT, as measured back off the body it made), as his head is
# (1 mm of the sculpt 0.000767 of his height), and from the one to the other
# between these heights of the sculpt: the foot of its neck, its jaw.
TRUNK = dict(f=(0.422, -0.007), s=0.55, u=(0.5363, -0.0206))
HEAD = dict(f=(0.767, -0.0291), s=0.767, u=(0.7805, -0.3776))
FROM, TO = 1.395, 1.485
# How far up him a point is, as his neck goes: the foot of it and his skull
# over it both lower in front. Round it from its middle.
TILT = 0.5
MID_F = -0.003
STEP_UP, STEP_ROUND = 0.004, 6
UPS = np.arange(0.700, 0.8161, STEP_UP)
ROUND = np.radians(np.arange(0, 360, STEP_ROUND))


def smooth(x):
	x = np.clip(x, 0, 1)
	return x * x * (3 - 2 * x)


def sculpt():
	path = os.path.join(CACHE, HUMAN_BASE, "human_base_meshes_bundle.blend")
	if not os.path.exists(path):
		os.makedirs(CACHE, exist_ok=True)
		zipped = os.path.join(CACHE, HUMAN_BASE + ".zip")
		urllib.request.urlretrieve(f"https://download.blender.org/demo/asset-bundles/human-base-meshes/{HUMAN_BASE}.zip", zipped)
		with zipfile.ZipFile(zipped) as z:
			z.extractall(CACHE)
	bpy.ops.wm.open_mainfile(filepath=path, use_scripts=False)
	man = bpy.data.objects["GEO-body_male_realistic"]
	for m in man.modifiers:
		if m.type == "MULTIRES":
			m.levels = m.render_levels = 2
	bpy.context.scene.collection.objects.link(man)
	bpy.context.view_layer.update()
	made = man.evaluated_get(bpy.context.evaluated_depsgraph_get()).to_mesh()
	made.calc_loop_triangles()
	V = np.empty(len(made.vertices) * 3)
	made.vertices.foreach_get("co", V)
	V = V.reshape(-1, 3)
	T = np.empty(len(made.loop_triangles) * 3, np.int32)
	made.loop_triangles.foreach_get("vertices", T)
	V = np.stack([-V[:, 1], V[:, 0], V[:, 2]], -1)
	T = T.reshape(-1, 3)
	return V, T[(V[T][:, :, 2] > 1.3).all(1)]


def laid(V, how):
	return np.stack([V[:, 0] * how["f"][0] + how["f"][1], V[:, 1] * how["s"], V[:, 2] * how["u"][0] + how["u"][1]], -1)


def round_it(V, T):
	"""How far out from its middle the skin is, at each of UPS and ROUND."""
	h = V[:, 2] + TILT * V[:, 0]
	out = np.full((len(UPS), len(ROUND)), np.nan)
	for i, y in enumerate(UPS):
		d = h[T] - y
		cut = T[(d > 0).any(1) & ~(d > 0).all(1)]
		q = []
		for a, b in ((0, 1), (1, 2), (2, 0)):
			da, db = h[cut[:, a]] - y, h[cut[:, b]] - y
			on = (da > 0) != (db > 0)
			t = da[on] / (da[on] - db[on])
			q.append(V[cut[on, a]] + (V[cut[on, b]] - V[cut[on, a]]) * t[:, None])
		q = np.concatenate(q)
		th = np.arctan2(q[:, 1], q[:, 0] - MID_F)
		r = np.hypot(q[:, 0] - MID_F, q[:, 1])
		for j, t in enumerate(ROUND):
			near = np.abs(np.mod(th - t + np.pi, 2 * np.pi) - np.pi) < np.radians(3.2)
			if near.any():
				out[i, j] = r[near].max()
	return out


def alike(a):
	"""The same on either side of him."""
	return (a + np.roll(a[..., ::-1], 1, axis=-1)) / 2


V_S, T_S = sculpt()
on_head = smooth((V_S[:, 2] - FROM) / (TO - FROM))[:, None]
SKIN = alike(round_it(laid(V_S, TRUNK) * (1 - on_head) + laid(V_S, HEAD) * on_head, T_S))
# In under the heads: from just under where the two cross (up him, by how far
# round from straight ahead), this much narrower than they are for all it is
# over that; and on so much further up, inside them.
H = json.load(open(os.path.join(HERE, "neck.json")))
half = np.array([[np.nan if x is None else x for x in row] for row in H["head"]])
heads = np.full(SKIN.shape, np.nan)
heads[-len(half) :] = np.concatenate([half, half[:, -2:0:-1]], axis=1)
assert np.allclose(UPS[-len(half) :], H["up"]) and np.allclose(np.degrees(ROUND[: len(H["round"])]), H["round"])
CROSS_ROUND, CROSS_UP = [0, 30, 60, 90, 120, 150, 180], [0.783, 0.789, 0.797, 0.802, 0.799, 0.794, 0.792]
IN, UNDER, ON_UP = 0.75, 0.005, 0.007
ahead = np.minimum(np.degrees(ROUND), 360 - np.degrees(ROUND))
cross = np.interp(ahead, CROSS_ROUND, CROSS_UP)
short = cross[None] - UPS[:, None]
under = heads + IN * short + 8 * np.maximum(0, short - UNDER)
under[np.isnan(under)] = 9
# (Rounded where the one takes over from the other.)
EDGE = 0.0015
least = np.minimum(SKIN, under)
SKIN = least - EDGE * np.log(np.exp(-(SKIN - least) / EDGE) + np.exp(-(under - least) / EDGE))
SKIN_AT = RegularGridInterpolator((UPS, np.append(ROUND, 2 * np.pi)), np.c_[SKIN, SKIN[:, 0]], bounds_error=False, fill_value=None)

# ---- flat: round his neck's middle, further out the lower -----------------------------
TOP, R0, PER = 0.797, 16.0, 400.0


def flat(P):
	r = np.maximum(R0 + (TOP - (P[:, 2] + TILT * P[:, 0])) * PER, 0.01)
	th = np.arctan2(P[:, 1], P[:, 0] - MID_F)
	return np.stack([-r * np.sin(th), r * np.cos(th)], -1)


def back_on(U):
	r = np.hypot(U[:, 0], U[:, 1])
	th = np.mod(np.arctan2(-U[:, 0], U[:, 1]), 2 * np.pi)
	y = TOP - (r - R0) / PER
	q = SKIN_AT(np.stack([np.clip(y, UPS[0], UPS[-1]), th], -1))
	f = MID_F + q * np.cos(th)
	return np.stack([f, q * np.sin(th), y - TILT * f], -1)


def rim(th):
	th = np.mod(np.degrees(th), 360)
	return R0 + (TOP - np.interp(np.minimum(th, 360 - th), CROSS_ROUND, CROSS_UP) - ON_UP) * PER


# ---- what of his body is his neck ----------------------------------------------------
# (And the skin of his back up out of his jersey under it.)
kinds = np.array(B.kind_name)
mids = B.P[B.tris].mean(1)
nape = (kinds == "torso") & (B.wear == 0) & (B.P[B.tris][:, :, 2].min(1) > 0.68) & (mids[:, 0] < -0.012) & (np.abs(mids[:, 1]) < 0.05)
SLOTS = np.nonzero((kinds == "neck") | nape)[0]
edges = Counter()
for a, b, c in B.tris[SLOTS]:
	for x, y in ((a, b), (b, c), (c, a)):
		edges[(x, y)] += 1
after = {a: b for a, b in edges if (b, a) not in edges}
LOOP = [next(iter(after))]
while after[LOOP[-1]] != LOOP[0]:
	LOOP.append(after[LOOP[-1]])
OLD = np.unique(B.tris[SLOTS])
INNER = np.array([v for v in OLD if v not in set(LOOP)])
assert len(LOOP) == len(after) and len(OLD) - len({tuple(sorted(e)) for e in edges}) + len(SLOTS) == 1, "his neck's faces are not one round piece"
U_LOOP = flat(B.P[LOOP])
n = len(LOOP)

# ---- the new skin, close-knit --------------------------------------------------------
CLOSE = 1.3
grid = np.stack(np.meshgrid(np.arange(-70, 70, CLOSE), np.arange(-70, 70, CLOSE)), -1).reshape(-1, 2)
grid = grid[np.hypot(grid[:, 0], grid[:, 1]) > rim(np.arctan2(-grid[:, 0], grid[:, 1])) + 0.7]


def inside(P, loop):
	a, b = loop, np.roll(loop, -1, 0)
	up = (a[:, 1] > P[:, None, 1]) != (b[:, 1] > P[:, None, 1])
	with np.errstate(divide="ignore", invalid="ignore"):
		x = a[:, 0] + (P[:, None, 1] - a[:, 1]) * (b[:, 0] - a[:, 0]) / (b[:, 1] - a[:, 1])
	return (up & (P[:, None, 0] < x)).sum(1) % 2 == 1


along = np.linspace(0, 1, 12)[:, None]
edge = cKDTree(np.concatenate([a + (b - a) * along for a, b in zip(U_LOOP, np.roll(U_LOOP, -1, 0))]))
grid = grid[inside(grid, U_LOOP)]
grid = grid[edge.query(grid)[0] > 0.8]
way = np.radians(np.arange(0, 360, 4))
rims = np.stack([-rim(way) * np.sin(way), rim(way) * np.cos(way)], -1)
assert inside(rims, U_LOOP).all()
# (Closed over the top, in his head: nobody sees it.)
CAPS = ((0.86, 0.86, 0.006), (0.45, 0.5, 0.009))
caps = np.concatenate([rims * r for r, _, _ in CAPS] + [np.zeros((1, 2))])
U = np.concatenate([U_LOOP, grid, rims, caps])
got = delaunay_2d_cdt([Vector(p) for p in U], [(i, (i + 1) % n) for i in range(n)], [], 0, 1e-7, True)
assert len(got[0]) == len(U)
came = np.array([o[0] for o in got[3]])
T = came[np.array(got[2])]
T = T[inside(U[T].mean(1), U_LOOP)]
X = back_on(U)
at_rim = slice(len(U) - len(caps) - len(rims), len(U) - len(caps))
middle = X[at_rim].mean(0)
OUT_OF = np.array([0.46, 0, 0.89])
for k, (_, r, up) in enumerate(CAPS):
	a = len(U) - len(caps) + k * len(rims)
	X[a : a + len(rims)] = middle + (X[at_rim] - middle) * r + OUT_OF * up
X[-1] = middle + OUT_OF * 0.01
# Carried onto his own body's skin where it meets it, less and less further in.
FADE = 14
off = B.P[LOOP] - X[:n]
w = 1 / (np.linalg.norm(U[:, None] - U_LOOP[None], axis=2) + 0.3) ** 3
X += (w / w.sum(1, keepdims=True)) @ off * smooth(1 - edge.query(U)[0] / FADE)[:, None]
X[:n] = B.P[LOOP]
over = np.hypot(U[:, 0], U[:, 1]) - rim(np.arctan2(-U[:, 0], U[:, 1]))
SEEN = np.where(np.arange(len(U)) >= len(U) - len(caps), 0.01, 1.0) * np.where(over < 2.4, 0.15, 1.0)


# ---- brought down to as many faces as there were --------------------------------------
AGAIN = 12


def brought(V, T, held, target, seen):
	V, seen = V.copy(), seen.copy()
	faces = {i: list(t) for i, t in enumerate(T)}
	of = [set() for _ in V]
	Q = np.zeros((len(V), 4, 4))
	for i, t in faces.items():
		for v in t:
			of[v].add(i)
		m = np.cross(V[t[1]] - V[t[0]], V[t[2]] - V[t[0]])
		size = np.linalg.norm(m)
		if size > 1e-14:
			p = np.append(m / size, -(m / size) @ V[t[0]])
			for v in t:
				Q[v] += np.outer(p, p) * size * seen[t].mean()
	turn = np.zeros(len(V), int)
	heap = []

	def ask(a, b, again=0):
		if a < held and b < held:
			return
		q = Q[a] + Q[b]
		between = (V[a] + V[b]) / 2
		if a < held or b < held:
			x = V[min(a, b)]
		else:
			x = np.linalg.solve(q[:3, :3] + np.eye(3) * 1e-10, 1e-10 * between - q[:3, 3])
			if np.linalg.norm(x - between) > np.linalg.norm(V[a] - V[b]):
				x = between
		h = np.append(x, 1)
		cost = h @ q @ h + 1e-9 * np.sum((V[a] - V[b]) ** 2) * (seen[a] + seen[b])
		# (Asked for and not to be had as things are round it: again, later.)
		heapq.heappush(heap, ((abs(cost) + 1e-13) * 3**again, a, b, turn[a], turn[b], again, tuple(x)))

	def shape(o):
		m = np.cross(o[1] - o[0], o[2] - o[0])
		return m, np.linalg.norm(m), max(np.sum((o[i] - o[i - 1]) ** 2) for i in range(3))

	def ask_all():
		for a, b in sorted({(min(x, y), max(x, y)) for t in faces.values() for x, y in ((t[0], t[1]), (t[1], t[2]), (t[2], t[0]))}):
			ask(a, b)

	ask_all()
	assert np.isfinite(V).all()
	alive = np.ones(len(V), bool)
	# (No face turned so far; none a sliver so thin that was not worse. With
	# none left to take away so, not so strict.)
	strict = 1.0
	while len(faces) > target:
		if not heap:
			strict *= 0.8
			assert strict > 0.1, f"{len(faces)} faces, none more to take"
			ask_all()
		_, a, b, ta, tb, again, x = heapq.heappop(heap)
		if not (alive[a] and alive[b]) or turn[a] != ta or turn[b] != tb:
			continue
		near = lambda p: {v for f in of[p] for v in faces[f]} - {p}  # noqa: E731
		both = of[a] & of[b]
		if len(near(a) & near(b)) != len(both) or len(both) != 2:
			if again < AGAIN:
				ask(a, b, again + 1)
			continue
		x = np.array(x)
		bad = False
		for f in (of[a] | of[b]) - both:
			t = faces[f]
			m0, l0, e0 = shape(V[t])
			m1, l1, e1 = shape(np.array([x if v in (a, b) else V[v] for v in t]))
			if (m0 @ m1 < 0.3 * strict * l0 * l1 and l0 / e0 > 0.03) or (l1 < 0.15 * strict * e1 and l1 / e1 < l0 / e0):
				bad = True
				break
		if bad:
			if again < AGAIN:
				ask(a, b, again + 1)
			continue
		V[a] = x
		Q[a] += Q[b]
		seen[a] = max(seen[a], seen[b])
		alive[b] = False
		turn[a] += 1
		for f in both:
			for v in faces[f]:
				of[v].discard(f)
			del faces[f]
		for f in of[b]:
			faces[f] = [a if v == b else v for v in faces[f]]
			of[a].add(f)
		of[b] = set()
		for v in near(a):
			ask(min(a, v), max(a, v))
	kept = np.nonzero(alive)[0]
	at = np.full(len(V), -1)
	at[kept] = np.arange(len(kept))
	print(f"brought down, as strict as {strict:.2f}")
	return V[kept], at[np.array(list(faces.values()))], kept


X2, T2, kept = brought(X, T, n, len(SLOTS), SEEN)
U2 = U[kept]
assert len(T2) == len(SLOTS) and len(X2) - n == len(INNER), f"{len(T2)} faces, {len(X2) - n} points for {len(SLOTS)}, {len(INNER)}"
# (Each the way round his skin faces.)
way_was = np.cross(B.P[B.tris[SLOTS][:, 1]] - B.P[B.tris[SLOTS][:, 0]], B.P[B.tris[SLOTS][:, 2]] - B.P[B.tris[SLOTS][:, 0]])
out_was = np.sign((way_was * (B.P[B.tris[SLOTS]].mean(1) - np.array([MID_F, 0, 0.7]))).sum())
way_is = np.cross(X2[T2[:, 1]] - X2[T2[:, 0]], X2[T2[:, 2]] - X2[T2[:, 0]])
if np.sign((way_is * (X2[T2].mean(1) - np.array([MID_F, 0, 0.7]))).sum()) != out_was:
	T2 = T2[:, ::-1]

# ---- into the old ones' places in the file ---------------------------------------------
U_OLD = flat(B.P)
mine = linear_sum_assignment(np.linalg.norm(U2[n:, None] - U_OLD[INNER][None], axis=2) ** 2)[1]
ids = np.concatenate([LOOP, INNER[mine]])
P = B.P.copy()
P[ids] = X2
place = SLOTS[linear_sum_assignment(np.linalg.norm(U2[T2].mean(1)[:, None] - U_OLD[B.tris[SLOTS]].mean(1)[None], axis=2) ** 2)[1]]
tris = B.tris.copy()
tris[place] = ids[T2]
# (What wore over the old skin there goes over the new: which of the old faces
# are where each new one's corners, the middles of its sides and its own are.
# Hidden under something - his jersey, a collar - only where all of it is.)
TRY = np.array([[1, 0, 0], [0, 1, 0], [0, 0, 1], [0.5, 0.5, 0], [0, 0.5, 0.5], [0.5, 0, 0.5], [1 / 3, 1 / 3, 1 / 3]]) * 0.96 + 0.04 / 3
OLD_A, OLD_B, OLD_C = (U_OLD[B.tris[SLOTS][:, i]] for i in range(3))
at_new = np.einsum("tk,fkx->ftx", TRY, U2[T2])


def cross2(p, q):
	return p[..., 0] * q[..., 1] - p[..., 1] * q[..., 0]


SIZE = cross2(OLD_B - OLD_A, OLD_C - OLD_A)
of_a = cross2(OLD_B - at_new[:, :, None], OLD_C - at_new[:, :, None]) / SIZE
of_b = cross2(OLD_C - at_new[:, :, None], OLD_A - at_new[:, :, None]) / SIZE
among = np.minimum(np.minimum(of_a, of_b), 1 - of_a - of_b).argmax(-1)
over_old = SLOTS[among]


# (garments.py's: so far in under his jersey, 1 / 100000 of his height.)
UNDER_IN = 1000


def under_all(bits):
	"""Of the old faces' bits, those all of each new one has."""
	return np.bitwise_and.reduce(bits[over_old], axis=1)

# ---- held -------------------------------------------------------------------------------
# (Up him, as far as his neck's own go: wholly his shoulders' side of it, each
# of its two pieces, his skull - see neck.ts NECK_PIECES. From as it was held
# low on it, as his jersey still is there, to so: between these over the top
# edge of that.)
HELD = [(0.7, "chest"), (0.742, "neck1"), (0.766, "neck2"), (0.789, "head"), (0.9, "head")]
AS_WAS = (0.001, 0.016)
sewn = Counter()
for a, b, c in B.tris[(B.wear == 2) & (B.P[B.tris][:, :, 2].max(1) > 0.69)]:
	for x, y in ((a, b), (b, c), (c, a)):
		sewn[(x, y)] += 1
edge_of = B.P[sorted({v for e in sewn if e[::-1] not in sewn for v in e})]
edge_of = edge_of[np.hypot(edge_of[:, 0] - MID_F, edge_of[:, 1]) < 0.056]


def round_him(P):
	return np.arctan2(P[..., 1], P[..., 0] - MID_F)


def top_edge(v):
	"""How far up him his jersey's top edge is, straight below or above it."""
	near = np.abs(np.mod(round_him(edge_of) - round_him(P[v]) + np.pi, 2 * np.pi) - np.pi) < np.radians(5)
	return (edge_of[near, 2] + TILT * edge_of[near, 0]).max()


was = np.zeros((len(OLD), len(B.BONES)))
for k, v in enumerate(OLD):
	for b, x in B.rows(v):
		was[k, b] += x
low_on = OLD[B.P[OLD][:, 2] + TILT * B.P[OLD][:, 0] < 0.77]
seat = np.searchsorted(OLD, low_on)
linear, nearest = LinearNDInterpolator(U_OLD[low_on], was[seat]), NearestNDInterpolator(U_OLD[low_on], was[seat])
rows = {}
for v, u in zip(ids[n:], U2[n:]):
	y = P[v, 2] + TILT * P[v, 0]
	new = np.zeros(len(B.BONES))
	for (y0, a), (y1, b) in zip(HELD, HELD[1:]):
		if y0 <= y <= y1:
			t = (y - y0) / (y1 - y0)
			new[B.BONES.index(a)] += 1 - t
			new[B.BONES.index(b)] += t
			break
	old = linear(*u).ravel()
	old = nearest(*u).ravel() if np.isnan(old).any() else old
	t = smooth((y - top_edge(v) - AS_WAS[0]) / (AS_WAS[1] - AS_WAS[0]))
	x = old * (1 - t) + new * t
	x[np.argsort(x)[:-4]] = 0
	x[x < 0.02] = 0
	rows[int(v)] = x / x.sum()

# ---- written -----------------------------------------------------------------------------
data = open(OUT).read()


def field(name, dtype, width=1):
	m = re.search(rf'\b{name}:\s*"([^"]*)"', data)
	a = np.frombuffer(base64.b64decode(m.group(1)), dtype).copy()
	return a.reshape(-1, width) if width > 1 else a


def write(name, a):
	global data
	b64 = base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
	data, k = re.subn(rf'(\b{name}:\s*)"[^"]*"', lambda m: f'{m.group(1)}"{b64}"', data, count=1)
	assert k == 1, name


counts, bone, weight, local = [], [], [], []
for v in range(B.N):
	s0, s1 = B.start[v], B.start[v + 1]
	if v not in rows:
		counts.append(s1 - s0)
		bone += list(B.bone[s0:s1])
		weight += list(B.weight[s0:s1])
		local += list(B.local[s0:s1])
		continue
	bs = np.nonzero(rows[v])[0]
	q = np.round(rows[v][bs] * 255).astype(int)
	q[np.argmax(q)] += 255 - q.sum()
	counts.append(len(bs))
	bone += list(bs)
	weight += list(q)
	local += [np.round(B.local_of(b, P[v]) / B.STEP).astype(int) for b in bs]
	assert np.abs(local[-len(bs) :]).max() < 32768
write("counts", np.array(counts, np.uint8))
write("bone", np.array(bone, np.uint8))
write("weight", np.array(weight, np.uint8))
write("local", np.array(local, np.int16))
write("tris", tris.astype(np.uint16))
kind = field("kind", np.uint8)
kind[place] = kind[over_old[:, -1]]
write("kind", kind)
# (What else each point says, as the old skin had it there.)
like = OLD[cKDTree(U_OLD[OLD]).query(U2[n:])[1]]
for name, dtype, width in (("arm", np.uint8, 1), ("face", np.int16, 4)):
	a = field(name, dtype, width)
	was_so = a.copy()
	a[ids[n:]] = was_so[like]
	if name == "face":
		# (How far in under his jersey each is - garments.py cover - as his old
		# skin was there: a face hidden under it is one all of whose corners
		# are so far in, and that alone.)
		for i, u in zip(ids[n:], U2[n:]):
			x, y = cross2(OLD_B - u, OLD_C - u) / SIZE, cross2(OLD_C - u, OLD_A - u) / SIZE
			k = np.minimum(np.minimum(x, y), 1 - x - y).argmax()
			t = np.clip([x[k], y[k], 1 - x[k] - y[k]], 0, 1)
			a[i, 2] = np.round(was_so[B.tris[SLOTS[k]], 2] @ (t / t.sum()))
		wear = field("wear", np.uint8)
		hides = under_all((wear == 1).astype(np.uint8)) == 1
		while True:
			corners = a[tris[place], 2]
			odd = np.nonzero(~hides & (corners.min(1) >= UNDER_IN))[0]
			if len(odd) == 0:
				break
			# (Of its corners, one that is this neck's own.)
			own = np.isin(tris[place[odd[0]]], ids[n:])
			a[tris[place[odd[0]], np.where(own, corners[odd[0]], 1 << 15).argmin()], 2] = UNDER_IN - 1
		wear[place] = hides & (corners.min(1) >= UNDER_IN)
		write("wear", wear)
	write(name, a)
if re.search(r"\bshade:", data):
	a = field("shade", np.uint8, 2)
	d, near = cKDTree(U_OLD[OLD]).query(U2[n:], k=4)
	w = 1 / (d + 0.5)
	a[ids[n:]] = np.round((a[OLD[near]] * w[..., None]).sum(1) / w.sum(1)[:, None])
	# (In his jersey: in front, his neck and what of the jersey is painted
	# his skin over it as he is without - what is over them there is his skin
	# too, not cloth.)
	on = np.unique(np.concatenate([ids[n:], np.unique(B.tris[B.wear == 2])]))
	q = P[on]
	share = smooth((q[:, 0] + 0.022) / 0.014) * smooth((q[:, 2] - 0.7) / 0.015) * (np.hypot(q[:, 0] - MID_F, q[:, 1]) < 0.056)
	on, q, share = on[share > 0], q[share > 0], share[share > 0]
	d, near = cKDTree(B.P[OLD]).query(q, k=4)
	w = 1 / (d + 1e-4)
	bare = (a[OLD[near], 0] * w).sum(1) / w.sum(1)
	a[on, 1] = np.round(a[on, 1] * (1 - share) + bare * share)
	write("shade", a)
# How his skin lies there: as the close-knit one did, not as so few faces say;
# and his jersey's top edge in front, where it is painted his skin, more and
# more as his neck under it (see top_edge), so the two are lit as one.
fine = np.zeros_like(X)
m = np.cross(X[T[:, 1]] - X[T[:, 0]], X[T[:, 2]] - X[T[:, 0]])
for k in range(3):
	np.add.at(fine, T[:, k], m)
fine = fine[: -len(caps)]
if (fine * (X[: -len(caps)] - [MID_F, 0, 0.7])).sum() < 0:
	fine = -fine
skin = cKDTree(X[: -len(caps)])


def lies(P0):
	d, i = skin.query(P0, k=4)
	q = (fine[i] / np.linalg.norm(fine[i], axis=-1, keepdims=True) / (d[..., None] + 1e-4)).sum(1)
	return q / np.linalg.norm(q, axis=1, keepdims=True), d[:, 0]


BLEND = (0.03, 0.008)
cloth_of = np.unique(B.tris[(B.wear == 2) & (B.P[B.tris][:, :, 2].min(1) > 0.69)])
own = np.zeros_like(P)
worn = B.tris[B.wear == 2]
m = np.cross(P[worn[:, 1]] - P[worn[:, 0]], P[worn[:, 2]] - P[worn[:, 0]])
for k in range(3):
	np.add.at(own, worn[:, k], m)
own = own[cloth_of] / np.maximum(np.linalg.norm(own[cloth_of], axis=1, keepdims=True), 1e-12)
if (own * (P[cloth_of] - [MID_F, 0, 0.7])).sum() < 0:
	own = -own
as_neck, d = lies(P[cloth_of])
q = P[cloth_of]
level = q[:, 2] + 0.137 * q[:, 0]
share = smooth((level - (0.7447 - BLEND[0])) / (BLEND[0] - BLEND[1])) * smooth((q[:, 0] + 0.022) / 0.014) * smooth((0.008 - d) / 0.004)
mine_too = share > 0.01
own = own * (1 - share[:, None]) + as_neck * share[:, None]
bare = ids[n:][X2[n:, 2] + TILT * X2[n:, 0] < TOP + 0.02]
nrm_at = np.concatenate([bare, cloth_of[mine_too]])
nrm = np.concatenate([lies(P[bare])[0], own[mine_too]])
nrm /= np.linalg.norm(nrm, axis=1, keepdims=True)
for name in ("nrmAt", "nrm"):
	if not re.search(rf"\b{name}:", data):
		data = data.rstrip()
		assert data.endswith("};")
		data = data[:-2] + f'\t{name}:\n\t\t"",\n}};\n'
data = data.replace("Its creases' shade by shade.py. Do not\n// edit: bake it again.", "Its creases' shade by shade.py, his\n// neck by neck.py. Do not edit: bake it again.", 1)
write("nrmAt", nrm_at.astype(np.uint16))
write("nrm", np.round(nrm * 127).astype(np.int8))
print(f"{len(bare)} points of his neck and {mine_too.sum()} of his jersey told how they lie")
open(OUT, "w").write(data)


# The officials' and coaches' clothes and the street clothes were made on his
# body (staffwear.py, streetwear.py body_sum): so they still are.
def body_sum(points, faces):
	h = 0
	for v in tris[:faces].reshape(-1):
		h = (h * 31 + (int(v) & 0xFFFF)) & 0xFFFFFFFF
	for v in np.array(local)[: int(np.sum(counts[:points]))].reshape(-1):
		h = (h * 31 + (int(v) & 0xFFFF)) & 0xFFFFFFFF
	return h


# And what of them goes round his neck, made on what was there, is let out by
# as much as his skin there now is further out: the nearer his skin the more,
# so each layer of them stays over the one under it.
def carried(V, t):
	"""His skin as a tree to look out at from his middle, level round him."""
	q = np.stack([V[:, 0], V[:, 1], V[:, 2] + TILT * V[:, 0]], -1)
	return BVHTree.FromPolygons([Vector(x) for x in q], [tuple(map(int, x)) for x in t])


OUT_UP, OUT_ROUND = np.arange(0.68, 0.82, 0.004), np.radians(np.arange(0, 361, 5))


def far_out(tree):
	"""How far out he is at each of OUT_UP and OUT_ROUND: up from where he
	ends, as far as there."""
	r = np.full((len(OUT_UP), len(OUT_ROUND)), np.nan)
	for j, th in enumerate(OUT_ROUND):
		for i, y in enumerate(OUT_UP):
			# (Not dead along an edge of a face, which it can go through.)
			hit = tree.ray_cast(Vector((MID_F, 1e-4, y + 1e-5)), Vector((np.cos(th + 1e-3), np.sin(th + 1e-3), 0)))[3]
			r[i, j] = np.nan if hit is None else hit
			if np.isnan(r[i, j]) and i > 0:
				r[i, j] = r[i - 1, j]
	return r


FAR_WAS, FAR_IS = far_out(carried(B.P, B.tris[SLOTS])), far_out(carried(P, tris[place]))
further = np.nan_to_num(np.maximum(0, FAR_IS - FAR_WAS))
further[:, :-1] = gaussian_filter(further[:, :-1], 1, mode=("nearest", "wrap"))
further[:, -1] = further[:, 0]
WAS_AT, OUT_BY = (RegularGridInterpolator((OUT_UP, OUT_ROUND), np.nan_to_num(q, nan=9.0), bounds_error=False, fill_value=None) for q in (FAR_WAS, further))


def let_out(text):
	got = {}
	for name, dtype in (("counts", np.uint8), ("bone", np.uint8), ("weight", np.uint8), ("local", np.int16)):
		m = re.search(rf'(\b{name}:\s*)"([^"]*)"', text)
		got[name] = np.frombuffer(base64.b64decode(m.group(2)), dtype).copy()
	at = np.append(0, np.cumsum(got["counts"].astype(int)))
	local = got["local"].reshape(-1, 3)
	most = n_out = 0
	for i in range(len(got["counts"])):
		s0, s1 = at[i], at[i + 1]
		h, a, f, s = B.FR[B.BONES[got["bone"][s0]]]
		x = h + (np.stack([a, f, s], -1) @ (local[s0] * B.STEP))
		y, r = x[2] + TILT * x[0], np.hypot(x[0] - MID_F, x[1])
		if y < 0.68 or r > 0.08:
			continue
		th = np.mod(np.arctan2(x[1], x[0] - MID_F), 2 * np.pi)
		at_him = (np.clip(y, OUT_UP[0], OUT_UP[-1]), th)
		by = OUT_BY(at_him).item()
		by *= smooth(1 - (r - WAS_AT(at_him).item()) / (4 * by + 0.01))
		if by < 1e-5:
			continue
		x = np.array([x[0] + by * np.cos(th), x[1] + by * np.sin(th), x[2] - TILT * by * np.cos(th)])
		for k in range(s0, s1):
			# (No further than two bytes say: a hair short, of a piece that
			# hardly holds it.)
			to = np.round(B.local_of(got["bone"][k], x) / B.STEP)
			local[k] = np.clip(to, -32767, 32767)
			assert np.abs(to - local[k]).max() * B.STEP * got["weight"][k] / 255 < 1e-4
		most, n_out = max(most, by), n_out + 1
	print(f"{n_out} points of them let out, {most * 2000:.0f} mm at the most")
	b64 = base64.b64encode(local.tobytes()).decode()
	return re.sub(r'(\blocal:\s*)"[^"]*"', lambda m: f'{m.group(1)}"{b64}"', text, count=1)


for other in ("staffMesh.data.ts", "streetMesh.data.ts"):
	path = os.path.join(os.path.dirname(OUT), other)
	text = open(path).read()
	m = re.search(r"body: \{ points: (\d+), faces: (\d+), sum: (\d+) \}", text)
	points, faces = int(m.group(1)), int(m.group(2))
	text = text.replace(m.group(0), f"body: {{ points: {points}, faces: {faces}, sum: {body_sum(points, faces)} }}", 1)
	m = re.search(r'(\bhide:\s*)"([^"]*)"', text)
	hide = np.frombuffer(base64.b64decode(m.group(2)), np.uint8 if other.startswith("staff") else np.uint32).copy()
	hide[place] = under_all(hide)
	text = text[: m.start()] + m.group(1) + '"' + base64.b64encode(hide.tobytes()).decode() + '"' + text[m.end() :]
	open(path, "w").write(let_out(text))
print(f"neck: {len(INNER)} points and {len(SLOTS)} faces made again, off his skin at its edge by {np.linalg.norm(off, axis=1).max() * 2000:.0f} mm at the most before it was carried on")
