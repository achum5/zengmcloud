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
# And where each point of a garment was as made, before it hung as cloth
# (how far from where it hangs, in the body's steps): what is printed on it
# is painted there, so a stripe or a panel goes over its folds as a print
# does, not cut up by them (see gpu/men.ts aPaint). Its points' only - in
# `paint`, after the body's points.
#
# And on each face of him what he wears it in (see meshBody.ts WEAR): 0
# whatever he wears; 1 not in his uniform (his skin under it - his own
# shorts as the body is made, his trunk under his jersey); 2 only in it.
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
HF = cut.H
PELVIS_U = B.J["pelvis"][2]
WAIST_U = PELVIS_U + cut.CUT["waist"] / HF
BAND_U = WAIST_U + cut.CUT["band"] / HF

# ---- what of him his uniform covers ------------------------------------------------
# (His trunk this far inside his jersey's edges, and below the top of his
# shorts' waistband: never seen in it. Nearer its edges, seen through them.)
COVERED_IN = 0.06
U, S, F = cut.usf(B.P, B.J)
E = cut.edge(U, S, F)
wear = np.zeros(len(B.tris), np.uint8)
for t, (tri, kn) in enumerate(zip(B.tris, B.kind_name)):
	if kn in ("shortsR", "shortsL"):
		wear[t] = 1
	elif kn == "torso":
		u = B.P[tri, 2]
		if u.max() < BAND_U - 0.004 or E[tri].min() >= COVERED_IN:
			wear[t] = 1

# ---- his garments' points ----------------------------------------------------------
# (None of a jersey with his arm: so much of it as his upper arm, forearm or
# hand would have, his shoulder's on that side.)
ARM_TO = {}
for s in "RL":
	for b in ("upper", "fore", "hand"):
		ARM_TO[BI[b + s]] = BI["shoulder" + s]
infl = []
faces4 = []
paint = []
T_out = []
K_out = []
W_out = []
for i in range(B.N):
	s0, s1 = B.start[i], B.start[i + 1]
	infl.append([(int(B.bone[j]), int(B.weight[j]), B.local[j].astype(float)) for j in range(s0, s1)])
	faces4.append(B.face[i])
T_out += [tuple(t) for t in B.tris]
K_out += list(B.kind)
W_out += list(wear)
for name in NAMES:
	V = Z[name + "_V"]
	T = Z[name + "_T"]
	kind = Z[name + "_kind"]
	part = Z[name + "_part"]
	dist = Z[name + "_dist"]
	bface = Z[name + "_bface"]
	bary = Z[name + "_bary"]
	made = Z[name + "_made"]
	first = len(infl)
	for v, p in enumerate(V):
		w = {}
		for c, wc in zip(B.tris[bface[v]], bary[v]):
			for b, wb in B.rows(c):
				if name == "jersey":
					b = ARM_TO.get(b, b)
				w[b] = w.get(b, 0.0) + wc * wb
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
	W_out += [2] * len(T)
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
b64 = lambda a: base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
HEAD = (
	"// THE PLAYERS' BODY, BAKED by tools/court3d-body/bake.py - the court's own\n"
	"// Classic player built in Blender (classic.py) and rigged there\n"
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
	o.write(f'\twear: "{b64(wear_o)}",\n\tpaint: "{b64(paint_o)}",\n')
	o.write("};\n")
print(
	f"garments: {B.N} -> {n} points, {len(B.tris)} -> {len(tris_o)} faces ({(wear_o == 1).sum()} of his not in his uniform, {(wear_o == 2).sum()} only in it)",
	file=sys.stderr,
)
