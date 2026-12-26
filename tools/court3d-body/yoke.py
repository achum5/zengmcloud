# A TOOL, not part of the game: his jersey's neck and straps laid on him as a
# real one lies.
#
# Its collar as made (collar.py, nape.py) was rings of cloth in front of him
# pressed into next to nothing behind: its open edge stood off his neck over
# his shoulders, in teeth, its back and its front never met in one line, and
# his straps stood a finger's width off his shoulders, narrower than a real
# one's (of six NBA players from in front, 2026-12-26: 0.60 of their
# shoulders' width from strap to strap, his 0.55). So here:
#
# - Its collar made again, all the way round alike: rings of points on his
#   skin from his neck, just over the foot of it, out to past the deepest and
#   widest neck any jersey has (LOW, WIDE) - ROUND points a ring, RINGS of
#   them, the same as there were. The innermost goes in under his skin (TUCK):
#   no edge of it to see; the rest lie HUG off it. How far each is from that
#   innermost along the cloth is how the game cuts the neck behind him and
#   over his shoulders (sculptGl.ts torsoAt).
# - Its straps and the cloth round them laid down on him (LAID), and out over
#   his shoulders to where a real one's end (WIDER).
# - Each point held as his skin under it is, lit and shaded as it is.
# - His skin well in under it not drawn in it, his skin out of it in no shade
#   of a collar that stood off him.
#
#   python3 tools/court3d-body/yoke.py \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts
#
# (numpy and scipy. After nape.py and ankle.py, once for each bake. The same points and
# faces. After it the coarser bodies again - node tools/court3d-body/lods.ts -
# and his jersey as cloth: sh tools/court3d-body/cloth/build.sh.)
import base64
import os
import re
import sys
from collections import Counter

import numpy as np
from scipy.ndimage import gaussian_filter1d
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import dijkstra
from scipy.spatial import cKDTree

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rest  # noqa: E402

OUT = sys.argv[1]
COURT = os.path.dirname(OUT)
B = rest.Body(OUT)
P0 = B.P
KINDS = np.array(B.kind_name)
JERSEY, TEE = 16, 19
ROUND, RINGS = 120, 7
# (Heights. The middle of his neck, what its ways out are told from.)
MID = np.array([-0.008, 0.0, 0.70])
# How high its innermost ring is up his neck: in front, over his shoulders,
# behind.
UP = (0.7445, 0.7560, 0.7520)
# How low its outermost goes, in front and behind, and how far out over his
# shoulders; how square the turn between them.
LOW, WIDE, SQUARE = (0.676, 0.704), 0.052, 3.0
# How far off his skin cloth lies there; how far in under it the innermost.
HUG, TUCK = 0.0013, 0.0016
# (And no further off him than this more, over a hollow.)
BRIDGE = 0.006
# Where its cloth is laid on him: from none of it at the first to all of it
# at the second (heights up him) - and how much wider its straps are.
LAID = (0.655, 0.70)
WIDER, LET_OUT = 0.0095, (0.63, 0.70)
UNDER_IN = 0.01


def smooth(x):
	x = np.clip(x, 0, 1)
	return x * x * (3 - 2 * x)


def unit(x):
	return x / np.maximum(np.linalg.norm(x, axis=-1, keepdims=True), 1e-12)


text = open(OUT).read()


def read(name, dtype):
	return np.frombuffer(base64.b64decode(re.search(rf'\b{name}:\s*"([^"]*)"', text).group(1)), dtype).copy()


garb = np.where(B.face[:, 1] == 0, np.round(B.face[:, 0] / 8), 0).astype(int)
FIRST = int(np.nonzero(garb > 0)[0].min())
MINE = np.arange(int(np.nonzero(garb == TEE)[0].min()) - ROUND * RINGS, int(np.nonzero(garb == TEE)[0].min()))
assert (garb[MINE] == JERSEY).all()
P = P0.copy()
tris = B.tris.copy()
flat = (tris[:, 0] == tris[:, 1]) | (tris[:, 1] == tris[:, 2]) | (tris[:, 0] == tris[:, 2])
on_jersey = (garb[tris] == JERSEY).all(1)

# ---- his skin --------------------------------------------------------------------
bare = np.isin(B.wear, [0, 1, 5]) & (tris < FIRST).all(1) & ~flat
skin = tris[bare & np.isin(KINDS, ["torso", "neck", "upperL", "upperR"])]
skin = skin[P0[skin][:, :, 2].min(1) > 0.6]
SA, SB, SC = (P0[skin[:, k]] for k in range(3))
SN = np.cross(SB - SA, SC - SA)
if (SN * (P0[skin].mean(1) - MID)).sum() < 0:
	SN = -SN
vn = np.zeros_like(P0)
for k in range(3):
	np.add.at(vn, skin[:, k], SN)
vn = unit(vn)
SKIN_TREE = cKDTree(P0[skin].mean(1))
shade = read("shade", np.uint8).reshape(-1, 2).astype(float)


def nearest(p, k=40):
	"""The nearest of his skin to each point: which face, how much of each corner."""
	_, ix = SKIN_TREE.query(p, k=k)
	q = np.repeat(p[:, None], k, 1)
	A, Bq, C = SA[ix], SB[ix], SC[ix]
	ab, ac, ap = Bq - A, C - A, q - A
	dot = lambda x, y: (x * y).sum(-1)  # noqa: E731
	d1, d2 = dot(ab, ap), dot(ac, ap)
	bp, cp = q - Bq, q - C
	d3, d4, d5, d6 = dot(ab, bp), dot(ac, bp), dot(ab, cp), dot(ac, cp)
	va, vb, vc = d3 * d6 - d5 * d4, d5 * d2 - d1 * d6, d1 * d4 - d3 * d2
	den = va + vb + vc
	den = np.where(np.abs(den) < 1e-30, 1e-30, den)
	v, w = vb / den, vc / den
	safe = lambda a, b: a / np.where(np.abs(b) < 1e-30, 1e-30, b)  # noqa: E731
	m = (va <= 0) & (d4 - d3 >= 0) & (d5 - d6 >= 0)
	t = safe(d4 - d3, d4 - d3 + d5 - d6)
	v, w = np.where(m, 1 - t, v), np.where(m, t, w)
	m = (vb <= 0) & (d2 >= 0) & (d6 <= 0)
	v, w = np.where(m, 0, v), np.where(m, safe(d2, d2 - d6), w)
	m = (vc <= 0) & (d1 >= 0) & (d3 <= 0)
	v, w = np.where(m, safe(d1, d1 - d3), v), np.where(m, 0, w)
	for m, a, b in (((d6 >= 0) & (d5 <= d6), 0, 1), ((d3 >= 0) & (d4 <= d3), 1, 0), ((d1 <= 0) & (d2 <= 0), 0, 0)):
		v, w = np.where(m, a, v), np.where(m, b, w)
	at = A + ab * v[..., None] + ac * w[..., None]
	far = np.linalg.norm(at - q, axis=2)
	j = far.argmin(1)
	r = np.arange(len(p))
	v, w = v[r, j], w[r, j]
	return ix[r, j], np.stack([1 - v - w, v, w], 1), at[r, j]


def of_skin(values, f, part):
	return (values[skin[f]] * part[:, :, None]).sum(1)


def out_to(d):
	"""Where ways out from MID meet his skin."""
	e1, e2 = SB - SA, SC - SA
	h = np.cross(d[:, None], e2[None])
	a = (e1[None] * h).sum(2)
	f = 1 / np.where(np.abs(a) < 1e-14, 1e-14, a)
	s = MID - SA
	u = f * (s[None] * h).sum(2)
	q = np.cross(s, e1)
	v = f * (d[:, None] * q[None]).sum(2)
	t = f * (e2 * q).sum(1)[None]
	on = (u >= -1e-6) & (v >= -1e-6) & (u + v <= 1 + 1e-6) & (t > 1e-4)
	t = np.where(on, t, np.inf).min(1)
	return MID + d * t[:, None]


# ---- the ways out round his neck, and each one down him ----------------------------
TH = np.linspace(-np.pi, np.pi, ROUND, endpoint=False) + np.pi / ROUND
PH = np.radians(np.linspace(62, -55, 320))
lines = np.zeros((ROUND, len(PH), 3))
for i, th in enumerate(TH):
	lines[i] = out_to(np.stack([np.cos(PH) * np.cos(th), np.cos(PH) * np.sin(th), np.sin(PH)], 1))
round_him = lambda x, s: gaussian_filter1d(x, s, axis=0, mode="wrap")  # noqa: E731
lines = round_him(lines, 1.2)
c = np.cos(TH)
top_u = np.where(c > 0, UP[1] + (UP[0] - UP[1]) * smooth(c), UP[1] + (UP[2] - UP[1]) * smooth(-c))
low_u = LOW[1] + (LOW[0] - LOW[1]) * smooth(0.5 + c)
start, end = np.zeros(ROUND), np.zeros(ROUND)
for i in range(ROUND):
	u, s = lines[i, :, 2], np.abs(lines[i, :, 1])
	k = int(np.nonzero(u <= top_u[i])[0][0])
	start[i] = PH[k - 1] + (PH[k] - PH[k - 1]) * (top_u[i] - u[k - 1]) / (u[k] - u[k - 1])
	out = (s / WIDE) ** SQUARE + np.clip((0.745 - u) / (0.745 - low_u[i]), 0, None) ** SQUARE
	end[i] = PH[int(np.nonzero((out >= 1) & (np.arange(len(PH)) > k))[0][0])]
start, end = round_him(start, 1.5), round_him(end, 2.5)
rings = np.zeros((RINGS, ROUND, 3))
for i in range(ROUND):
	ph = np.linspace(start[i], end[i], 200)
	line = np.stack([np.interp(-ph, -PH, lines[i, :, k]) for k in range(3)], 1)
	along = np.append(0, np.cumsum(np.linalg.norm(np.diff(line, axis=0), axis=1)))
	want = along[-1] * (np.arange(RINGS) / (RINGS - 1)) ** 1.15
	rings[:, i] = np.stack([np.interp(want, along, line[:, k]) for k in range(3)], 1)
# (The outermost first, as they were numbered.)
rings = rings[::-1]

# ---- the jersey's faces inside the outermost let go ----------------------------------
way = lambda p: (np.arctan2(p[:, 1], p[:, 0] - MID[0]), np.arctan2(p[:, 2] - MID[2], np.hypot(p[:, 1], p[:, 0] - MID[0])))  # noqa: E731
th, ph = way(P0)
edge_ph = np.interp(th, np.concatenate([TH - 2 * np.pi, TH, TH + 2 * np.pi]), np.tile(end, 3))
mine = np.zeros(B.N, bool)
mine[MINE] = True
inside = (garb == JERSEY) & ((ph > edge_ph - np.radians(1.0)) | mine)
slots = np.nonzero((B.wear == 2) & on_jersey & (inside[tris].any(1) | flat))[0]
kept = tris[on_jersey & ~inside[tris].any(1) & ~flat]


def loops_of(faces):
	"""The open edges of some faces, each a ring of points in turn."""
	n = Counter(tuple(sorted(e)) for t in faces for e in ((t[0], t[1]), (t[1], t[2]), (t[2], t[0])))
	near = {}
	for (a, b), k in n.items():
		if k == 1:
			near.setdefault(a, []).append(b)
			near.setdefault(b, []).append(a)
	assert all(len(v) == 2 for v in near.values()), "an edge that forks"
	left, found = set(near), []
	while left:
		v = left.pop()
		ring, last = [v], None
		while True:
			go = [x for x in near[ring[-1]] if x != last]
			last = ring[-1]
			if go[0] == ring[0] or go[0] not in left:
				break
			left.discard(go[0])
			ring.append(go[0])
		found.append(np.array(ring))
	return found


# (Any corner of it left hanging by a point, or a lone piece, goes too.)
while True:
	n = Counter(tuple(sorted(e)) for t in kept for e in ((t[0], t[1]), (t[1], t[2]), (t[2], t[0])))
	open_at = Counter(v for e, k in n.items() if k == 1 for v in e)
	bad = [v for v, k in open_at.items() if k != 2]
	if not bad:
		break
	gone = np.isin(kept, bad).any(1)
	kept = kept[~gone]
old = loops_of(kept)
collar_loop = min(old, key=lambda r: np.abs(way(P0[r])[1]).mean() + 10 * (P0[r, 2].mean() < 0.68))
assert np.ptp(way(P0[collar_loop])[0]) > 6, "his jersey's edge is not one ring round his neck"

# ---- its straps and the cloth round them laid on him ------------------------------------
live = np.unique(kept)
q = P0[live]
laid = smooth((q[:, 2] - LAID[0]) / (LAID[1] - LAID[0]))
wide = smooth((np.abs(q[:, 1]) - 0.05) / 0.02) * smooth((q[:, 2] - LET_OUT[0]) / (LET_OUT[1] - LET_OUT[0]))
to = q.copy()
to[:, 1] += np.sign(q[:, 1]) * WIDER * wide
f, part, on = nearest(q)
f1, part1, on1 = nearest(to)
n1 = unit(of_skin(vn, f1, part1))
off = np.linalg.norm(q - on, axis=1)
P[live] = np.where((np.maximum(laid, wide) > 0)[:, None], on1 * laid[:, None] + (on + (to - q)) * (1 - laid[:, None]) + n1 * (HUG * laid)[:, None] + unit(q - on) * (off * (1 - laid))[:, None], q)
# (Evened out a little, as cloth bridges what is hollow in him - its armholes'
# edges along themselves.)
arms = [r for r in old if r is not collar_loop and P0[r, 2].mean() > 0.6 and P0[r, 2].max() > 0.72]
assert len(arms) == 2, "his jersey's armholes"
web = {}
for t in kept:
	for a, b in ((t[0], t[1]), (t[1], t[2]), (t[2], t[0])):
		web.setdefault(a, set()).add(b)
		web.setdefault(b, set()).add(a)
for r in arms:
	for k, v in enumerate(r):
		web[v] = {r[k - 1], r[(k + 1) % len(r)]}
i = np.array([v for v in web for _ in web[v]])
k = np.array([y for v in web for y in web[v]])
W = coo_matrix((np.ones(len(i)), (i, k)), (B.N, B.N)).tocsr()
many = np.maximum(np.asarray(W.sum(1)).ravel(), 1)
much = np.zeros(B.N)
much[live] = laid
rim = np.concatenate(arms)
along = np.zeros(B.N)
for r in arms:
	along[r] = gaussian_filter1d(np.maximum(much[r], smooth((P0[r, 2] - LET_OUT[0]) / 0.02)), 2, mode="wrap")
	P[r] += (gaussian_filter1d(P[r], 2.5, axis=0, mode="wrap") - P[r]) * along[r][:, None]
for turn in range(6):
	for by in (0.5, -0.52):
		P += (much * by)[:, None] * (np.stack([W @ P[:, a] for a in range(3)], 1) / many[:, None] - P)
	at = live[laid > 0]
	fa, pa, oa = nearest(P[at])
	na = unit(of_skin(vn, fa, pa))
	up = ((P[at] - oa) * na).sum(1)
	want = np.maximum(up, HUG)
	P[at] += na * ((want - up) * much[at])[:, None]

# ---- the rings laid on him, and joined to it ------------------------------------------------
new = rings.reshape(-1, 3)
fr, pr, onr = nearest(new)
nr = unit(of_skin(vn, fr, pr))
lift = np.full(len(new), HUG)
lift[-ROUND:] = -TUCK
grid = (onr + nr * lift[:, None]).reshape(RINGS, ROUND, 3)
# (Over the hollows by his collarbones and down his throat, as cloth is: the
# rings between the first and the last evened out, never nearer him.)
for turn in range(12):
	for by in (0.5, -0.5):
		mean = (np.roll(grid, 1, 1) + np.roll(grid, -1, 1)) / 2
		grid[:-1] += by * (mean - grid)[:-1]
	for by in (0.25, -0.1):
		mean = (grid[:-2] + grid[2:]) / 2
		grid[1:-1] += by * (mean - grid[1:-1])
	flat_ = grid.reshape(-1, 3)
	fr, pr, onr = nearest(flat_)
	nr = unit(of_skin(vn, fr, pr))
	up = ((flat_ - onr) * nr).sum(1)
	flat_ += nr * (np.clip(up, lift, np.maximum(lift, lift + 0.0015)) - up)[:, None]
	grid = flat_.reshape(RINGS, ROUND, 3)
P[MINE] = grid.reshape(-1, 3)
fr, pr, onr = nearest(P[MINE])
nr = unit(of_skin(vn, fr, pr))
faces = []
for r in range(RINGS - 1):
	for j in range(ROUND):
		a, b = r * ROUND + j, r * ROUND + (j + 1) % ROUND
		x, y = a + ROUND, b + ROUND
		# (The shorter way across.)
		if np.linalg.norm(P[MINE[a]] - P[MINE[y]]) < np.linalg.norm(P[MINE[b]] - P[MINE[x]]):
			faces += [(a, b, y), (a, y, x)]
		else:
			faces += [(a, b, x), (b, y, x)]
faces = MINE[np.array(faces)]
# (Its edge and the outermost ring, gone round together.)
lt = np.unwrap(way(P0[collar_loop])[0])
if lt[-1] < lt[0]:
	collar_loop, lt = collar_loop[::-1], lt[::-1]
j0 = int(np.abs(np.angle(np.exp(1j * (TH - lt[0])))).argmin())
L, R = [int(v) for v in collar_loop] + [int(collar_loop[0])], [int(MINE[(j0 + k) % ROUND]) for k in range(ROUND + 1)]
a = b = 0
zip_faces = []
while a < len(L) - 1 or b < ROUND:
	to_l = np.linalg.norm(P[L[a + 1]] - P[R[b]]) if a < len(L) - 1 else np.inf
	to_r = np.linalg.norm(P[L[a]] - P[R[b + 1]]) if b < ROUND else np.inf
	if to_l < to_r:
		zip_faces.append((L[a], L[a + 1], R[b]))
		a += 1
	else:
		zip_faces.append((L[a], R[b + 1], R[b]))
		b += 1
faces = np.concatenate([faces, np.array(zip_faces)])
flip = (np.cross(P[faces[:, 1]] - P[faces[:, 0]], P[faces[:, 2]] - P[faces[:, 0]]) * nr[np.maximum(faces.max(1) - MINE[0], 0)]).sum(1)
turned = (np.cross(P0[kept[:, 1]] - P0[kept[:, 0]], P0[kept[:, 2]] - P0[kept[:, 0]]) * (P0[kept].mean(1) - np.array([0, 0, 0.6]))).sum() > 0
wrong = (flip > 0) != turned
faces[wrong] = faces[wrong][:, [0, 2, 1]]
print(f"{len(faces)} faces into {len(slots)} there were; {wrong.sum()} turned over")
assert len(faces) <= len(slots)
slots = slots[::-1][: len(slots)]
tris[slots] = tris[slots][:, :1]
tris[slots[: len(faces)]] = faces
KIND = B.KINDS.index("torso")
kind = B.kind.copy()
wear = B.wear.copy()
kind[slots], wear[slots] = KIND, 2
jersey = np.concatenate([kept, faces])

# ---- drawn over the hollows of him -----------------------------------------------------------------
# (Between his shoulder blades, down the back of his neck, by his collarbones:
# cloth goes straight across from one side to the other. Each point out off
# his skin toward the middle of those round it, never nearer him.)
e = np.unique(np.sort(np.concatenate([jersey[:, [0, 1]], jersey[:, [1, 2]], jersey[:, [2, 0]]]), axis=1), axis=0)
rims = np.zeros(B.N, bool)
rims[rim] = True
i, k = np.concatenate([e[:, 0], e[:, 1]]), np.concatenate([e[:, 1], e[:, 0]])
on_rim = set(tuple(sorted(x)) for r in arms for x in zip(r, np.roll(r, -1)))
ok = np.array([not rims[a] or tuple(sorted((a, b))) in on_rim for a, b in zip(i, k)])
W = coo_matrix((np.ones(ok.sum()), (i[ok], k[ok])), (B.N, B.N)).tocsr()
many = np.maximum(np.asarray(W.sum(1)).ravel(), 1)
much = np.zeros(B.N)
much[live] = laid
much[MINE[:-ROUND]] = 1
at = np.nonzero(much)[0]
for turn in range(60):
	fa, pa, oa = nearest(P[at], 16)
	na = unit(of_skin(vn, fa, pa))
	d = ((np.stack([W @ P[:, a] for a in range(3)], 1)[at] / many[at, None] - P[at]) * na).sum(1)
	up = ((P[at] - oa) * na).sum(1)
	P[at] += na * (np.clip(up + 0.6 * d, HUG, HUG + BRIDGE) - up)[:, None] * much[at, None]
fr, pr, onr = nearest(P[MINE])
nr = unit(of_skin(vn, fr, pr))

# ---- how far each is from its neck's edge and its armholes', along the cloth --------------------
# (Each on its own - Mesh.face's third and fourth, heights x 100000: a face
# from one to the other across a strap is trim along each edge, what is
# between them the jersey. Out along each way round his neck, evened out with
# those beside it, and from an armhole's edge itself: along the jersey's own
# edges from point to point, its trim went in and out with them.)
e = np.unique(np.sort(np.concatenate([jersey[:, [0, 1]], jersey[:, [1, 2]], jersey[:, [2, 0]]]), axis=1), axis=0)
long = np.linalg.norm(P[e[:, 0]] - P[e[:, 1]], axis=1)
net = coo_matrix((long + 1e-12, (e[:, 0], e[:, 1])), (B.N, B.N)).tocsr()
steps = np.linalg.norm(np.diff(P[MINE].reshape(RINGS, ROUND, 3)[::-1], axis=0), axis=2)
out_from = np.concatenate([np.zeros((1, ROUND)), np.cumsum(steps, axis=0)])
out_from = gaussian_filter1d(out_from, 3, axis=1, mode="wrap")[::-1]
last = dijkstra(net, directed=False, indices=MINE[:ROUND])
from_neck = (last + out_from[0][:, None]).min(0)
from_neck[MINE] = out_from.reshape(-1)
from_arms = dijkstra(net, directed=False, indices=rim, min_only=True)
J = np.unique(jersey)


def to_line(p, ring):
	"""How far each point is from a line of points, gone round."""
	a, b = P[ring], P[np.roll(ring, -1)]
	ab = b - a
	t = np.clip(((p[:, None] - a) * ab).sum(2) / (ab * ab).sum(1), 0, 1)
	return np.linalg.norm(p[:, None] - a - ab * t[..., None], axis=2)


straight = np.min([to_line(P[J], r).min(1) for r in arms], axis=0)
from_arms[J] += (straight - from_arms[J]) * (1 - smooth((straight - 0.02) / 0.02))
from_arms[rim] = 0
face = B.face.copy()
face[garb == JERSEY, 2:] = 32767
face[J, 2] = np.clip(np.round(from_neck[J] * 1e5), 0, 32767)
face[J, 3] = np.clip(np.round(from_arms[J] * 1e5), 0, 32767)


# ---- how each is held: as his skin under it is --------------------------------------------------
BONES = len(B.BONES)
held = np.zeros((B.N, BONES))
for i in range(B.N):
	for b, w in B.rows(i):
		held[i, b] += w
hold = held.copy()
fl, pl, _ = nearest(P[live])
hold[live] = held[live] * (1 - laid[:, None]) + of_skin(held, fl, pl) * laid[:, None]
at_skin = of_skin(held, fr, pr).reshape(RINGS, ROUND, BONES)
hold[MINE] = gaussian_filter1d(at_skin, 2, axis=1, mode="wrap").reshape(-1, BONES)


# (By no more than three pieces, however it is where: the game gives some of
# what his shoulder holds to his collarbone - meshBody.ts collared - and with
# no room for that by a fourth takes another away, so that of two points side
# by side the one jumped. What two pieces far apart on him hold of a point
# between them goes to those between the two, as much of it as they both do -
# and a collar does not turn with his head: his neck's lower piece at most.
# The innermost ring alone just as his skin is, in under it.)
def fewer(w, much):
	b = {n: k for k, n in enumerate(B.BONES)}
	x = w.copy()
	for a, to in (("head", "neck1"), ("neck2", "neck1"), ("spine2", "spine4"), ("spine3", "spine4")):
		x[:, b[to]] += x[:, b[a]]
		x[:, b[a]] = 0
	for s in "RL":
		for a, c, to_a, to_c in (
			("neck1", "spine4", "chest", "chest"),
			("neck1", "upper" + s, "chest", "shoulder" + s),
			("spine4", "upper" + s, "chest", "shoulder" + s),
		):
			m = np.minimum(x[:, b[a]], x[:, b[c]])
			for k, by in ((a, -m), (c, -m), (to_a, m), (to_c, m)):
				x[:, b[k]] += by
	# (In the middle of him by neither shoulder more than by the other.)
	m = np.minimum(x[:, b["shoulderR"]], x[:, b["shoulderL"]])
	for k, by in (("shoulderR", -m), ("shoulderL", -m), ("chest", 2 * m)):
		x[:, b[k]] += by
	return w + (x - w) * much[:, None]


hold[live] = fewer(hold[live], laid)
hold[MINE[:-ROUND]] = fewer(hold[MINE[:-ROUND]], np.ones(ROUND * (RINGS - 1)))
changed = np.zeros(B.N, bool)
changed[live[np.linalg.norm(P[live] - P0[live], axis=1) > 0]] = True
changed[MINE] = True
x = hold[changed]
fifth = np.sort(x, axis=1)[:, -5][:, None]
x = np.maximum(x - fifth, 0)
x /= x.sum(1, keepdims=True)
x[x < 0.02] = 0
hold[changed] = x / x.sum(1, keepdims=True)

# ---- his skin under it --------------------------------------------------------------------------
# How far in under it each point of his is: from its armholes' edges, and
# from where its collar goes in under his skin.
own = np.unique(skin)
own = own[P0[own, 2] > LAID[0]]
JT = cKDTree(np.concatenate([P[jersey].mean(1), P[jersey[:, 0]]]))
r = P0[own]


def from_edge(p, ring):
	a, b = P[ring], P[np.roll(ring, -1)]
	ab = b - a
	t = np.clip(((p[:, None] - a) * ab).sum(2) / (ab * ab).sum(1), 0, 1)
	d = np.linalg.norm(p[:, None] - a - ab * t[..., None], axis=2)
	j = d.argmin(1)
	k = np.arange(len(p))
	# (Which side of it: across it, along the cloth, which way the jersey is.)
	at = a[j] + ab[j] * t[k, j][:, None]
	return d[k, j], at


rim_in = {}
near_rim = {}
for t in jersey:
	hits = np.isin(t, rim)
	if hits.sum() == 2:
		o = t[~hits][0]
		for v in t[hits]:
			rim_in.setdefault(int(v), []).append(P[o] - P[t[hits]].mean(0))
arm_in = np.full(len(own), np.inf)
for ring in arms:
	d, at = from_edge(r, ring)
	inward = np.array([np.sum(rim_in[int(v)], axis=0) for v in ring])
	who = cKDTree(P[ring]).query(at)[1]
	side = ((r - at) * inward[who]).sum(1)
	d = np.where(side >= 0, d, -d)
	arm_in = np.where(np.abs(d) < np.abs(arm_in), d, arm_in)
oth, oph = way(r)
start_ph = np.interp(oth, np.concatenate([TH - 2 * np.pi, TH, TH + 2 * np.pi]), np.tile(start, 3))
neck_in = (start_ph - oph) * np.linalg.norm(r - MID, axis=1)
in_under = np.minimum(arm_in, neck_in)
sure = smooth((r[:, 2] - LAID[0]) / 0.02)
was = face[own, 2] / 1e5
face[own, 2] = np.clip(np.round((was * (1 - sure) + in_under * sure) * 1e5), -32767, 32767)
near_it = np.zeros(B.N, bool)
near_it[own[sure > 0.5]] = True
on_him = np.isin(KINDS, ["torso", "neck", "upperL", "upperR"])
look = bare & np.isin(wear, [0, 1, 5]) & on_him & np.where(KINDS == "torso", near_it[tris].any(1), near_it[tris].all(1))
hid = look & (face[tris][:, :, 2].min(1) >= UNDER_IN * 1e5)
wear[look & (wear == 1)] = 0
wear[hid] = 1
print(f"{(wear[look] == 1).sum()} faces of him under it not drawn, {(B.wear[look] == 1).sum()} before")
# (His neck and shoulders out of it, in no shade of it.)
free = 1 - smooth((face[own, 2] / 1e5 + 0.004) / 0.008)
shade[own, 1] += (np.maximum(shade[own, 1], shade[own, 0]) - shade[own, 1]) * free * sure
bare_shade = of_skin(shade[:, :1], fr, pr)[:, 0]
up_it = np.repeat(np.arange(RINGS), ROUND) / (RINGS - 1)
shade[MINE, 0] = 255
shade[MINE, 1] = 250 * (1 - smooth(up_it * 1.6)) + bare_shade * smooth(up_it * 1.6)

# ---- where what is on it is painted: as it was made, the less the more it is laid ------------------
bare_n = B.N - len(read("paint", np.int16)) // 3
paint = read("paint", np.int16).reshape(-1, 3)
paint[live - bare_n] = np.round(paint[live - bare_n] * (1 - laid[:, None]))
paint[MINE - bare_n] = 0

# ---- how it lies: as his skin under it does -----------------------------------------------------
at, nrm = read("nrmAt", np.uint16), read("nrm", np.int8).reshape(-1, 3)
told_skin = vn.copy()
told_skin[at[at < FIRST]] = unit(nrm[at < FIRST] / 127)
keep = ~np.isin(at, np.nonzero(garb == JERSEY)[0])
told_n = unit(of_skin(told_skin, fr, pr))
at = np.concatenate([at[keep], MINE])
nrm = np.concatenate([nrm[keep], np.round(told_n * 127)])

# ---- written ---------------------------------------------------------------------------------------


def write(name, a):
	global text
	b64 = base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
	text, k = re.subn(rf'(\b{name}:\s*)"[^"]*"', lambda m: f'{m.group(1)}"{b64}"', text, count=1)
	assert k == 1, name


counts, bone, weight, local = [], [], [], []
for i in range(B.N):
	s0, s1 = B.start[i], B.start[i + 1]
	if changed[i]:
		bs = np.nonzero(hold[i])[0]
		w = np.round(hold[i][bs] * 255).astype(int)
		w[np.argmax(w)] += 255 - w.sum()
		loc = [np.round(B.local_of(b, P[i]) / B.STEP).astype(int) for b in bs]
		assert np.abs(loc).max() <= 32767
	else:
		bs, w, loc = B.bone[s0:s1], B.weight[s0:s1], B.local[s0:s1]
	counts.append(len(bs))
	bone += list(bs)
	weight += list(w)
	local += list(loc)
counts, bone, weight, local = np.array(counts, np.uint8), np.array(bone, np.uint8), np.array(weight, np.uint8), np.array(local, np.int16)
for name, a in (
	("counts", counts),
	("bone", bone),
	("weight", weight),
	("local", local),
	("tris", tris.astype(np.uint16)),
	("kind", kind.astype(np.uint8)),
	("face", face.astype(np.int16)),
	("wear", wear.astype(np.uint8)),
	("paint", paint.astype(np.int16)),
	("shade", np.round(np.clip(shade, 0, 255)).astype(np.uint8)),
	("nrmAt", at.astype(np.uint16)),
	("nrm", nrm.astype(np.int8)),
):
	write(name, a)
text = text.replace("his collar's back by nape.py.", "his collar's back by nape.py, his jersey's collar and straps by yoke.py.", 1)
open(OUT, "w").write(text)


# The clothes made on his body (staffwear.py, streetwear.py body_sum): still so.
def body_sum(points, faces):
	h = 0
	for v in tris[:faces].reshape(-1):
		h = (h * 31 + (int(v) & 0xFFFF)) & 0xFFFFFFFF
	for v in local[: int(counts[:points].astype(int).sum())].reshape(-1):
		h = (h * 31 + (int(v) & 0xFFFF)) & 0xFFFFFFFF
	return h


for other in ("staffMesh.data.ts", "streetMesh.data.ts"):
	path = os.path.join(COURT, other)
	made = open(path).read()
	m = re.search(r"body: \{ points: (\d+), faces: (\d+), sum: (\d+) \}", made)
	n_points, n_faces = int(m.group(1)), int(m.group(2))
	open(path, "w").write(made.replace(m.group(0), f"body: {{ points: {n_points}, faces: {n_faces}, sum: {body_sum(n_points, n_faces)} }}", 1))
