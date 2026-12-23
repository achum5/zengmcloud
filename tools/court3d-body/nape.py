# A TOOL, not part of the game: the back of his jersey's neck as high as a
# real one's.
#
# His jersey as hung (clothes.py, garments.py) is cut at the game's own neck,
# behind him 0.036 of his height under the tops of his shoulders in the
# middle: a scoop halfway down between his shoulder blades, seen as a V. On
# 60 NBA backs of this season (game photos, 2026-12-23) the collar runs all
# but straight across the foot of his neck, its middle 0.06 to 0.08 of its
# width under its ends. So what there is of the jersey round the back of his
# neck is drawn up him: its edge to there (DIP under its ends), the cloth
# under it less and less, down to nothing DOWN below - as far off his skin
# everywhere as it was. The same points and faces, each held as before.
#
# And his skin there, now under it: how it is held goes over to his neck's own
# way (neck.py HELD) only over the new edge, so his neck turns in his collar
# and not through it; and what of it is well in under the jersey is not drawn
# in it (garments.py UNDER_IN).
#
#   python3 tools/court3d-body/nape.py \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts
#
# (numpy and scipy. After neck.py, once for each bake: a neck already so high
# is left alone. After it, the coarser bodies again: node
# tools/court3d-body/lods.ts. The cloth's own movement - clothMoves.data.ts -
# is learned way by way for each point and none of these has much, his collar
# lying on him: it is kept, told the jersey it goes with is this one.)
import base64
import os
import re
import sys
from collections import Counter

import numpy as np
from scipy.ndimage import gaussian_filter, map_coordinates
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import dijkstra
from scipy.spatial import cKDTree

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rest  # noqa: E402

OUT = sys.argv[1]
COURT = os.path.dirname(OUT)
B = rest.Body(OUT)
JERSEY = 16
# (Heights. Its edge's middle this far under its ends; how far down from its
# edge as it was the cloth is drawn up with it; behind what of him is his
# back's edge, and how much further round he is before all of it is.)
DIP = 0.0075
DOWN = 0.085
BACK_FROM, BACK_ALL = -0.012, -0.03
UNDER_IN = 1000
TILT = 0.5


def smooth(x):
	x = np.clip(x, 0, 1)
	return x * x * (3 - 2 * x)


def loops_of(tris):
	"""The open edges of some faces, each a ring of points."""
	e = Counter(tuple(sorted(p)) for t in tris for p in ((t[0], t[1]), (t[1], t[2]), (t[2], t[0])))
	near = {}
	for (a, b), n in e.items():
		if n == 1:
			near.setdefault(a, []).append(b)
			near.setdefault(b, []).append(a)
	left, out = set(near), []
	while left:
		todo, ring = [left.pop()], []
		while todo:
			v = todo.pop()
			ring.append(v)
			for x in near[v]:
				if x in left:
					left.discard(x)
					todo.append(x)
		out.append(np.array(ring))
	return out


on_jersey = np.round(B.face[:, 0] / 8) == JERSEY
on_jersey &= B.face[:, 1] == 0
jersey = B.tris[on_jersey[B.tris].all(1)]
rings = loops_of(jersey)
rings = [r for r in rings if (B.face[r, 2] == 0).all()]
assert len(rings) == 3, "his jersey's edges are not a neck and two armholes"
neck = min(rings, key=lambda r: abs(B.P[r, 1].mean()))

# ---- its new edge ---------------------------------------------------------------
E = B.P[neck]
back = E[E[:, 0] < BACK_FROM]
END_S, END_U = np.abs(back[:, 1]).max(), back[:, 2].max()
middle = back[np.abs(back[:, 1]).argmin(), 2]
print(f"its back's edge: ends at {END_U:.4f}, {END_S:.4f} out; its middle {END_U - middle:.4f} under them")
if END_U - middle < DIP * 1.3:
	sys.exit("already as high as a real one's")


def edge_was(s):
	"""The edge as it is behind him, s out from his middle."""
	o = np.argsort(back[:, 1])
	x, y = back[o, 1], back[o, 2]
	at = np.linspace(-END_S, END_S, 61)
	near = np.array([y[np.abs(x - a) < 0.004].mean() if (np.abs(x - a) < 0.004).any() else np.nan for a in at])
	ok = ~np.isnan(near)
	near = np.interp(at, at[ok], near[ok])
	near = (near + near[::-1]) / 2
	return np.interp(s, at, near)


def edge_is(s):
	return END_U - DIP * np.maximum(0, 1 - (np.abs(s) / END_S) ** 2)


# ---- his skin behind him: how far back it is, s out and u up ---------------------
kinds = np.array(B.kind_name)
skin = B.tris[np.isin(kinds, ["torso", "neck"]) & np.isin(B.wear, [0, 1, 5])]
skin = skin[(B.P[skin][:, :, 0].max(1) < 0.005) & (B.P[skin][:, :, 2].max(1) > 0.6)]


STEP = 0.002
GS, GU = np.arange(-0.09, 0.0901, STEP), np.arange(0.6, 0.8001, STEP)


def skin_backs():
	"""The furthest back of his skin over a grid of them, any gap in it filled."""
	A, C, D = (B.P[skin[:, k]] for k in range(3))
	out = np.full((len(GS), len(GU)), np.nan)
	den = (C[:, 1] - A[:, 1]) * (D[:, 2] - A[:, 2]) - (D[:, 1] - A[:, 1]) * (C[:, 2] - A[:, 2])
	for i, y in enumerate(GS):
		for j, z in enumerate(GU):
			with np.errstate(divide="ignore", invalid="ignore"):
				b = ((y - A[:, 1]) * (D[:, 2] - A[:, 2]) - (D[:, 1] - A[:, 1]) * (z - A[:, 2])) / den
				c = ((C[:, 1] - A[:, 1]) * (z - A[:, 2]) - (y - A[:, 1]) * (C[:, 2] - A[:, 2])) / den
			on = (b >= -1e-6) & (c >= -1e-6) & (b + c <= 1 + 1e-6)
			if on.any():
				out[i, j] = (A[on, 0] + b[on] * (C[on, 0] - A[on, 0]) + c[on] * (D[on, 0] - A[on, 0])).min()
	ok = ~np.isnan(out)
	ij = np.argwhere(ok)
	near = cKDTree(ij).query(np.argwhere(~ok))[1]
	out[~ok] = out[ok][near]
	return gaussian_filter(out, 1.0, mode="nearest")


BACKS = skin_backs()


def skin_back(s, u):
	return map_coordinates(BACKS, [(s - GS[0]) / STEP, (u - GU[0]) / STEP], order=1, mode="nearest")


# ---- the cloth drawn up ----------------------------------------------------------
P = B.P.copy()
J = np.unique(jersey)
q = B.P[J]
s = np.clip(q[:, 1], -END_S, END_S)
under = edge_was(s) - q[:, 2]
# (All of it across his back's edge, less past its ends: none by his straps'
# outer sides.)
across = 1 - smooth((np.abs(q[:, 1]) - END_S) / 0.03)
up = (edge_is(s) - edge_was(s)) * (1 - smooth(under / DOWN)) * smooth((BACK_FROM - q[:, 0]) / (BACK_FROM - BACK_ALL)) * across
moved = np.nonzero(up > 2e-5)[0]
v = J[moved]
was_f, is_f = skin_back(B.P[v, 1], B.P[v, 2]), skin_back(B.P[v, 1], B.P[v, 2] + up[moved])
print(f"{len(v)} points of it drawn up, {up.max() * 2000:.0f} mm at the most")
P[v, 2] += up[moved]
P[v, 0] += is_f - was_f

# ---- how far in from its edges each is, along the cloth as baked (garments.py;
# meshBody.ts edgesApart wants them so) --------------------------------------------
face = B.face.copy()
e = np.unique(np.sort(np.concatenate([jersey[:, [0, 1]], jersey[:, [1, 2]], jersey[:, [2, 0]]]), axis=1), axis=0)
long = np.linalg.norm(P[e[:, 0]] - P[e[:, 1]], axis=1)
web = coo_matrix((long + 1e-12, (e[:, 0], e[:, 1])), (B.N, B.N)).tocsr()
far = dijkstra(web, directed=False, indices=np.concatenate(rings), min_only=True)
face[J, 2] = np.clip(np.round(far[J] * 1e5), 0, 32767)

# ---- his skin under it -----------------------------------------------------------
own = np.unique(skin)
r = B.P[own]
s = np.clip(r[:, 1], -END_S, END_S)
behind = smooth((BACK_FROM - r[:, 0]) / (BACK_FROM - BACK_ALL)) * (1 - smooth((np.abs(r[:, 1]) - END_S) / 0.01))
in_under = edge_is(s) - r[:, 2]
round_it = behind > 0.5
face[own[round_it], 2] = np.maximum(face[own[round_it], 2], np.round(in_under[round_it] * 1e5))
wear = B.wear.copy()
near_nape = np.isin(B.tris, own[round_it]).any(1)
hid = near_nape & np.isin(wear, [0, 5]) & np.isin(kinds, ["torso", "neck"]) & (face[B.tris][:, :, 2].min(1) >= UNDER_IN)
wear[hid] = 1
# (Held as his skin just under the old edge is, over to as it was held over
# the new one.)
BONES = len(B.BONES)


def held(i):
	w = np.zeros(BONES)
	for b, x in B.rows(i):
		w[b] += x
	return w


low = own[(r[:, 2] < edge_was(s)) & (r[:, 2] > edge_was(s) - 0.02) & (r[:, 0] < 0)]
tree = cKDTree(B.P[low][:, 1:2])
rows = {}
for k, i in enumerate(own):
	if behind[k] <= 0 or r[k, 2] <= edge_was(s[k]) or in_under[k] < -0.02:
		continue
	t = 1 - (1 - smooth((-in_under[k] - 0.001) / 0.015)) * behind[k]
	near = tree.query(r[k, 1:2], k=3)[1]
	as_low = np.mean([held(low[n]) for n in near], axis=0)
	w = held(i) * t + as_low * (1 - t)
	w[np.argsort(w)[:-4]] = 0
	w[w < 0.02] = 0
	rows[int(i)] = w / w.sum()
print(f"{len(rows)} points of his nape held as his shoulders are; {hid.sum()} more of its faces not drawn in his jersey")

# ---- how his collar lies ---------------------------------------------------------
# (Its edge is turned over: the last LIP of it faces up, his head all over it,
# as dark as under his chin. As fine a line as it is close up, a coarser body
# has a face from there half down his back: lit as the cloth under it lies -
# neck.py `lies`, meshBody.ts Mesh.lies.)
LIP, UNDER = 0.012, 0.03
own_n = np.zeros_like(P)
m = np.cross(P[jersey[:, 1]] - P[jersey[:, 0]], P[jersey[:, 2]] - P[jersey[:, 0]])
if (m[:, 0] * P[jersey].mean(1)[:, 0]).sum() < 0:
	m = -m
for k in range(3):
	np.add.at(own_n, jersey[:, k], m)
off_neck = dijkstra(web, directed=False, indices=neck, min_only=True)
flat = J[(off_neck[J] > LIP) & (off_neck[J] < UNDER * 2)]
near = cKDTree(P[flat])
lip = J[(off_neck[J] < LIP * 1.5) & (P[J, 0] < BACK_FROM)]
as_under = np.array([own_n[flat[near.query_ball_point(p, UNDER)]].sum(0) for p in P[lip]])
unit = lambda x: x / np.maximum(np.linalg.norm(x, axis=1, keepdims=True), 1e-12)  # noqa: E731
share = (1 - smooth((off_neck[lip] - LIP * 0.5) / LIP)) * smooth((BACK_FROM - P[lip, 0]) / (BACK_FROM - BACK_ALL))
told = unit(unit(own_n[lip]) * (1 - share[:, None]) + unit(as_under) * share[:, None])
lip, told, share = lip[share > 0.01], told[share > 0.01], share[share > 0.01]

# ---- written ---------------------------------------------------------------------
data = open(OUT).read()


def write(name, a):
	global data
	b64 = base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
	data, k = re.subn(rf'(\b{name}:\s*)"[^"]*"', lambda m: f'{m.group(1)}"{b64}"', data, count=1)
	assert k == 1, name


def read(name, dtype):
	return np.frombuffer(base64.b64decode(re.search(rf'\b{name}:\s*"([^"]*)"', data).group(1)), dtype)


changed = set(v.tolist())
counts, bone, weight, local = [], [], [], []
for i in range(B.N):
	s0, s1 = B.start[i], B.start[i + 1]
	if i in rows:
		bs = np.nonzero(rows[i])[0]
		w = np.round(rows[i][bs] * 255).astype(int)
		w[np.argmax(w)] += 255 - w.sum()
	else:
		bs, w = B.bone[s0:s1], B.weight[s0:s1]
	counts.append(len(bs))
	bone += list(bs)
	weight += list(w)
	if i in rows or i in changed:
		local += [np.clip(np.round(B.local_of(b, P[i]) / B.STEP), -32767, 32767).astype(int) for b in bs]
	else:
		local += list(B.local[s0:s1])
counts, bone, weight, local = np.array(counts, np.uint8), np.array(bone, np.uint8), np.array(weight, np.uint8), np.array(local, np.int16)
write("counts", counts)
write("bone", bone)
write("weight", weight)
write("local", local)
write("face", face)
at, nrm = read("nrmAt", np.uint16), read("nrm", np.int8).reshape(-1, 3)
keep = ~np.isin(at, lip)
write("nrmAt", np.concatenate([at[keep], lip]).astype(np.uint16))
write("nrm", np.concatenate([nrm[keep], np.round(told * 127)]).astype(np.int8))
write("wear", wear)
data = data.replace("his\n// neck by neck.py. Do not edit: bake it again.", "his\n// neck by neck.py, his collar's back by nape.py. Do not edit: bake it again.", 1)
open(OUT, "w").write(data)


# The clothes made on his body (staffwear.py, streetwear.py body_sum): still so.
def body_sum(points, faces):
	h = 0
	for x in B.tris[:faces].reshape(-1):
		h = (h * 31 + (int(x) & 0xFFFF)) & 0xFFFFFFFF
	for x in local[: int(counts[:points].astype(int).sum())].reshape(-1):
		h = (h * 31 + (int(x) & 0xFFFF)) & 0xFFFFFFFF
	return h


for other in ("staffMesh.data.ts", "streetMesh.data.ts"):
	path = os.path.join(COURT, other)
	text = open(path).read()
	m = re.search(r"body: \{ points: (\d+), faces: (\d+), sum: (\d+) \}", text)
	points, faces = int(m.group(1)), int(m.group(2))
	open(path, "w").write(text.replace(m.group(0), f"body: {{ points: {points}, faces: {faces}, sum: {body_sum(points, faces)} }}", 1))


# And his jersey's and his shorts' movement as cloth goes with it as it did
# (clothMoves.ts clothKey).
def cloth_key(garments, counts, bone, weight, local):
	start = np.append(0, np.cumsum(counts.astype(int)))
	h = 0x811C9DC5
	for points in garments:
		said = [counts[points]]
		held = [np.arange(start[p], start[p + 1]) for p in points]
		held = np.concatenate(held)
		said += [bone[held], weight[held], local[held].reshape(-1)]
		for x in np.concatenate([np.asarray(q, np.int64) for q in said]):
			x = int(x) & 0xFFFF
			h = ((h ^ (x & 0xFF)) * 0x01000193) & 0xFFFFFFFF
			h = ((h ^ (x >> 8)) * 0x01000193) & 0xFFFFFFFF
	return f"{h:08x}"


path = os.path.join(COURT, "clothMoves.data.ts")
text = open(path).read()
worn = np.round(B.face[:, 0] / 8, 3)
made = [(int(g), int(n), int(w)) for g, n, w in re.findall(r"garb: (\d+), points: (\d+), ways: (\d+)", text)]
garments = [np.nonzero((worn == g) & (B.face[:, 1] == 0))[0] for g, _, _ in made]
key = re.search(r'\bkey: "(\w+)"', text).group(1)
if key == cloth_key(garments, B.counts, B.bone, B.weight, B.local):
	text = text.replace(f'key: "{key}"', f'key: "{cloth_key(garments, counts, bone, weight, local)}"', 1)
	# (And its lip turns as the cloth under it does, as it lies as that lies:
	# turned as the edge it was, it was lit from under him.)
	was = re.search(r'\bnormals:\s*"([^"]*)"', text).group(1)
	turns = np.frombuffer(base64.b64decode(was), np.int8).copy()
	at = 0
	for points, (_, n, ways) in zip(garments, made):
		assert len(points) == n
		own = turns[at : at + ways * n * 3].reshape(ways, n, 3)
		at += ways * n * 3
		row = {int(p): k for k, p in enumerate(points)}
		if int(lip[0]) not in row:
			continue
		had = own.astype(float)
		for p, much in zip(lip, share):
			under = [row[int(q)] for q in flat[near.query_ball_point(P[p], UNDER)]]
			own[:, row[int(p)]] = np.round(had[:, row[int(p)]] * (1 - much) + had[:, under].mean(1) * much)
	text = text.replace(was, base64.b64encode(turns.tobytes()).decode(), 1)
	open(path, "w").write(text)
else:
	print("his cloth's movement was for another jersey: learn it again (cloth/build.sh)")
