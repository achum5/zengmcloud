# A TOOL, not part of the game: the players' shoes (shoe.py) put on the
# baked body (bake.py) in place of the rounded shoes it was made with.
#
# The body's own shoes' faces go, and the points only they had; where they
# met his shin (its open bottom) is drawn in round his leg and down into
# the new shoe, out of sight. Then the shoe, on his right foot and mirrored
# on his left: each point carried by his foot, the top of the collar and
# the tongue partly by his shin (so they go with his leg as his foot
# points); its faces of the body's kinds shoeR and shoeL; and on each point
# which part of the shoe it is (see sculptGl.ts shoePart), where his head's
# points have where on his face they are:
#
#   face = (part x 8, 0, how far above the outsole's top edge x 1000, 0)
#
# With the same shoe cut low and cut high given too, how far each of its
# points is from this one's in each (shoeLow, shoeHigh - see "its other
# cuts" below), for the men in low-tops and high-tops; and in the body's
# meta, where the shoes' points are (shoe: { from, count }).
#
#   python3 tools/court3d-body/shoes.py shoe-mid.npz src/ui/views/LiveGame/court3d/bodyMesh.data.ts [shoe-low.npz shoe-high.npz]
import base64
import json
import re
import sys

import numpy as np

NPZ, OUT = sys.argv[1], sys.argv[2]
# (The same shoe cut low and cut high - shoe.py's other collars - if given.)
CUTS = dict(zip(("shoeLow", "shoeHigh"), sys.argv[3:5])) if len(sys.argv) >= 5 else {}
META = OUT.replace(".data.ts", ".meta.ts")

# ---- the body as baked ---------------------------------------------------------
meta = open(META).read()
data = open(OUT).read()
uncomma = lambda t: re.sub(r",(\s*[\]}])", r"\1", t)
BONES = json.loads(uncomma(re.search(r"bones: (\[.*?\]),\s*kinds", meta, re.S).group(1)))
KINDS = json.loads(uncomma(re.search(r"kinds: (\[.*?\]),\s*joints", meta, re.S).group(1)))
jt = re.search(r"joints: (\{.*?\}),\s*localStep", meta, re.S).group(1)
J = {k: np.array(v, float) for k, v in json.loads(uncomma(re.sub(r"(\w+):", r'"\1":', jt))).items()}
STEP = float(re.search(r"localStep: ([\d.e-]+)", meta).group(1))


def field(name, dtype):
	return np.frombuffer(base64.b64decode(re.search(name + r':\s*"([^"]*)"', data).group(1)), dtype)


counts = field("counts", np.uint8).astype(np.int64)
bone = field("bone", np.uint8)
weight = field("weight", np.uint8)
local = field("local", np.int16).reshape(-1, 3)
tris = field("tris", np.uint16).reshape(-1, 3).astype(np.int64)
kind = field("kind", np.uint8)
arm = field("arm", np.uint8)
face = field("face", np.int16).reshape(-1, 4)
start = np.concatenate([[0], np.cumsum(counts)])
N = len(counts)


# Each piece's frame at rest (as bake.py has them).
def frame(h, t, foot=False):
	a = t - h
	a = a / np.linalg.norm(a)
	f = np.array([0, 0, 1.0]) if foot else np.array([1.0, 0, 0])
	f = f - a * f.dot(a)
	f = f / np.linalg.norm(f)
	return h, a, f, np.cross(a, f)


FR = {}
for n in ("pelvis", "spine1", "spine2", "spine3", "spine4", "chest"):
	FR[n] = frame(J["pelvis"], J["chest"])
for n in ("neck1", "neck2", "head"):
	FR[n] = frame(J["chest"], J["head"])
for s in "RL":
	FR["shoulder" + s] = frame(J["shoulder" + s], J["elbow" + s])
	FR["upper" + s] = frame(J["shoulder" + s], J["elbow" + s])
	FR["fore" + s] = frame(J["elbow" + s], J["wrist" + s])
	ha = J["handTip" + s] - J["wrist" + s]
	ha = ha / np.linalg.norm(ha)
	hf = J["palm" + s] - J["wrist" + s]
	hf = hf - ha * hf.dot(ha)
	hf /= np.linalg.norm(hf)
	FR["hand" + s] = (J["wrist" + s], ha, hf, np.cross(ha, hf))
	FR["thigh" + s] = frame(J["hip" + s], J["knee" + s])
	FR["shin" + s] = frame(J["knee" + s], J["ankle" + s])
	FR["foot" + s] = frame(J["ankle" + s], J["toe" + s], True)


def at_rest(b, l):
	h, a, f, s = FR[BONES[b]]
	return h + a * l[0] + f * l[1] + s * l[2]


def local_of(b, p):
	h, a, f, s = FR[BONES[b]]
	d = p - h
	return np.array([d.dot(a), d.dot(f), d.dot(s)])


# Each point at rest: where its pieces have it, by their weights.
P = np.zeros((N, 3))
for i in range(N):
	ws = weight[start[i] : start[i + 1]].astype(float)
	ps = [at_rest(bone[j], local[j] * STEP) for j in range(start[i], start[i + 1])]
	P[i] = np.average(ps, axis=0, weights=ws if ws.sum() > 0 else None)

# ---- his old shoes off ---------------------------------------------------------
SHOE_KINDS = [KINDS.index("shoeR"), KINDS.index("shoeL")]
old = np.isin(kind, SHOE_KINDS)
kept = ~old
in_kept = np.zeros(N, bool)
in_kept[tris[kept].ravel()] = True
in_old = np.zeros(N, bool)
in_old[tris[old].ravel()] = True
# (His shin's open bottom - where they met it: drawn in round his leg, and
# down, into the new shoe.)
LEG_IN = 0.86
LEG_DOWN = 0.012
LEG_Y = 0.0085
moved = {}
for i in np.nonzero(in_old & in_kept)[0]:
	side = "R" if P[i, 1] < 0 else "L"
	c = J["ankle" + side] + np.array([0.0, LEG_Y * (1 if side == "R" else -1), 0.0])
	q = P[i].copy()
	q[:2] = c[:2] + (q[:2] - c[:2]) * LEG_IN
	q[2] -= LEG_DOWN
	moved[i] = q
keep_pts = np.nonzero(in_kept)[0]
new_of = -np.ones(N, np.int64)
new_of[keep_pts] = np.arange(len(keep_pts))

# ---- the new ones on --------------------------------------------------------------
Z = np.load(NPZ)
SV = Z["V"]
STRI = Z["tris"]
PART = Z["part_v"]
TREAD = Z["tread_v"]
# (Faces turned out the way the body's are: the shoe's right as made, its
# left mirrored and so turned round.)
nrm = np.cross(SV[STRI[:, 1]] - SV[STRI[:, 0]], SV[STRI[:, 2]] - SV[STRI[:, 0]])
cen = SV[STRI].mean(axis=1)
upper = Z["tri_part"] == list(Z["parts"]).index("upper")
mid = cen[upper].mean(axis=0)
outward = np.sign((nrm[upper] * (cen[upper] - mid)).sum(axis=1)).mean()
assert abs(outward) > 0.8, f"the shoe's faces turned every which way ({outward})"
if outward < 0:
	STRI = STRI[:, [0, 2, 1]]

# How much of a point of the shoe goes with his shin: none, but up its
# collar and its tongue round his leg.
SHIN_MOST = 0.4


def smoothstep(a, b, x):
	t = min(1.0, max(0.0, (x - a) / (b - a)))
	return t * t * (3 - 2 * t)


def shin_part(q, side):
	x = q[0] - J["ankle" + side][0]
	z = q[2]
	return SHIN_MOST * smoothstep(0.046, 0.070, z) * (1 - smoothstep(0.030, 0.045, x))


# ---- out -------------------------------------------------------------------------
infl = []  # per point: [(bone, weight 0-255, local)]
faces4 = []
arms = []
for i in keep_pts:
	row = []
	q = moved.get(i)
	for j in range(start[i], start[i + 1]):
		lq = local[j] if q is None else np.round(local_of(bone[j], q) / STEP)
		row.append((int(bone[j]), int(weight[j]), lq))
	infl.append(row)
	faces4.append(face[i])
	arms.append(arm[i])
T_out = [new_of[t] for t in tris[kept]]
K_out = list(kind[kept])
SHOE_FROM = len(infl)
for side in "RL":
	V = SV.copy()
	tri_s = STRI.copy()
	if side == "L":
		V[:, 1] *= -1
		tri_s = tri_s[:, [0, 2, 1]]
	first = len(infl)
	foot = BONES.index("foot" + side)
	shin = BONES.index("shin" + side)
	for v, q in enumerate(V):
		ws = shin_part(q, side)
		wf = int(round((1 - ws) * 255))
		row = [(foot, wf, np.round(local_of(foot, q) / STEP))]
		if 255 - wf >= 5:
			row.append((shin, 255 - wf, np.round(local_of(shin, q) / STEP)))
		else:
			row[0] = (foot, 255, row[0][2])
		infl.append(row)
		faces4.append(np.array([PART[v] * 8, 0, round(float(np.clip(TREAD[v], -1, 1)) * 1000), 0]))
		arms.append(0)
	T_out += list(tri_s + first)
	K_out += [KINDS.index("shoe" + side)] * len(tri_s)

n = len(infl)
assert n < 65536
SHOE_COUNT = n - SHOE_FROM

# ---- its other cuts ---------------------------------------------------------------
# The same shoe with its collar lower, and higher (shoe.py low, high): made
# point for point as this one, so each is only how far every point of the
# shoe is from where it is here - at rest, in the body's own frame (x
# ahead, y to his left, z up), in the body's steps, three to a point in the
# order the shoe's points are in (his right shoe's, then his left's). A man
# in low-tops or high-tops is drawn with his shoe's points moved by them;
# what holds each point (foot, shin) is this shoe's.
cut_o = {}
for name, path in CUTS.items():
	C = np.load(path)
	assert C["V"].shape == SV.shape, f"{name}: not this shoe's points"
	for k in ("tris", "part_v", "tread_v"):
		assert np.array_equal(C[k], Z[k]), f"{name}: not this shoe's {k}"
	d = C["V"] - SV
	both = []
	for side in "RL":
		ds = d.copy()
		if side == "L":
			ds[:, 1] *= -1
		both.append(ds)
	steps = np.round(np.concatenate(both) / STEP)
	assert len(steps) == SHOE_COUNT
	assert np.abs(steps).max() <= 32767, f"{name}: too far from this shoe for the body's step"
	cut_o[name] = steps.astype(np.int16)
counts_o = np.array([len(r) for r in infl], np.uint8)
bone_o = np.array([b for r in infl for b, _, _ in r], np.uint8)
weight_o = np.array([w for r in infl for _, w, _ in r], np.uint8)
loc = np.array([lq for r in infl for _, _, lq in r], float)
assert np.abs(loc).max() <= 32767, "a point too far from its piece for the body's step"
local_o = loc.astype(np.int16)
tris_o = np.array(T_out, np.uint16)
kind_o = np.array(K_out, np.uint8)
arm_o = np.array(arms, np.uint8)
face_o = np.array(faces4, np.int16)
b64 = lambda a: base64.b64encode(np.ascontiguousarray(a).tobytes()).decode()
HEAD = (
	"// THE PLAYERS' BODY, BAKED by tools/court3d-body/bake.py - the court's own\n"
	"// Classic player built in Blender (classic.py) and rigged there\n"
	"// (weights.py), his shoes put on by shoes.py (shoe.py). Do not edit: bake\n"
	"// it again.\n"
)
meta_o = re.sub(r"points: \d+", f"points: {n}", meta)
# (Where his shoes' points are: the first of them, and how many - after
# localStep, which the tools that read this look for right after joints.)
meta_o = re.sub(r"\tshoe: \{[^}]*\},\n", "", meta_o)
meta_o = re.sub(
	r"(\tlocalStep: [^\n]*\n)",
	lambda m: m.group(1) + f"\tshoe: {{ from: {SHOE_FROM}, count: {SHOE_COUNT} }},\n",
	meta_o,
	count=1,
)
assert "\tshoe: {" in meta_o
meta_o = HEAD + meta_o[meta_o.index("export const BODY_META") :]
with open(META, "w") as o:
	o.write(meta_o)
with open(OUT, "w") as o:
	o.write(HEAD)
	o.write("export const BODY_DATA = {\n")
	o.write(f'\tcounts: "{b64(counts_o)}",\n\tbone: "{b64(bone_o)}",\n\tweight: "{b64(weight_o)}",\n')
	o.write(f'\tlocal: "{b64(local_o)}",\n\ttris: "{b64(tris_o)}",\n\tkind: "{b64(kind_o)}",\n\tarm: "{b64(arm_o)}",\n\tface: "{b64(face_o)}",\n')
	for name, steps in cut_o.items():
		o.write(f'\t{name}: "{b64(steps)}",\n')
	o.write("};\n")
print(f"shoes: {N} -> {n} points, {len(tris)} -> {len(tris_o)} faces ({len(moved)} of his shins' points drawn in)", file=sys.stderr)
for name, steps in cut_o.items():
	moved_pts = int((np.abs(steps).max(axis=1) > 0).sum())
	print(f"shoes: {name}, {moved_pts} of {SHOE_COUNT} points moved, the farthest {np.abs(steps).max() * STEP:.4f} of his height", file=sys.stderr)
