# A TOOL, not part of the game: the players' body built on a real man - an
# athlete sculpted by hand, Blender Studio's "Body Male - Realistic" (its
# Human Base Meshes, CC0: see SCULPT_AT) - stood on the court's own skeleton
# (the probe's masses.json): the same joints, the same lengths, so he is in
# proportion as the court's man always was. Only what he is made of changes:
# his deltoids over his biceps and triceps, the two sides of his forearm,
# his collarbones and the slope of his traps, a kneecap, a calf's two heads -
# where MakeHuman's base mesh, his skin till 2026-12-21, only hinted at them.
#
# Which piece of him holds each point is MakeHuman's (hm08, a young man, its
# African, European and Asian targets a third each, as strong and as lean as
# a player is: its artists' own weights) - that man stood on the sculpt's
# joints, each point of the sculpt held as the skin of him nearest it that
# faces the way it does. Then each goes where its pieces carry it onto the
# court's: so far along each piece - his thigh from his hip to his knee, his
# upper arm from his shoulder to his elbow - as it is along the sculpt's,
# and as far out from it, round it, as a man is (KM: each piece let out or
# taken in to a player's girth). His trunk keeps a man's own shape, from
# his hips to his shoulders; his neck goes on up into his head, which the
# court draws (see heads3d.ts) - his own cut off under it; his hands are the
# court's own (see hand.py), cut off at his wrists.
#
# Saved as classic.py saved its: a .blend and an .npz - points in feet in
# his own frame (f forward, s his left, u up), triangles, what each point is
# (sculpt.ts's kinds), which side, how much of him each of his arms and
# legs holds (MakeHuman's own weights) - for weights.py and bake.py. (His build -
# strength, weight - is the court's own: each piece let out or taken in, as
# it always was: see meshBody.ts poseBones.)
#
# MakeHuman's base mesh, targets and skeleton are CC0 1.0 (MakeHuman
# LICENSE.md, section C; each file says so). Fetched from its repository,
# kept in a cache, as the sculpt is from download.blender.org.
#
#   blender -b --factory-startup --python tools/court3d-body/human.py -- \
#     masses.json out_dir [faces]
import json
import os
import sys
import urllib.request
import zipfile

import bmesh
import bpy
import numpy as np
from mathutils.kdtree import KDTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import handshape as HS  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
SRC, OUT = argv[0], argv[1]
FACES = int(argv[2]) if len(argv) > 2 else 5400
os.makedirs(OUT, exist_ok=True)
D = json.load(open(SRC))
SK = D["sk"]
BODY = D["body"]
CACHE = os.environ.get("MAKEHUMAN_CACHE", "/tmp/makehuman-cache")
RAW = "https://raw.githubusercontent.com/makehumancommunity/makehuman/master/makehuman/data/"


def fetch(rel):
	path = os.path.join(CACHE, rel)
	if not os.path.exists(path):
		os.makedirs(os.path.dirname(path), exist_ok=True)
		with urllib.request.urlopen(RAW + rel, timeout=60) as r:
			data = r.read()
		# (Whole or not at all: two builds at once read one half written.)
		part = f"{path}.{os.getpid()}"
		with open(part, "wb") as f:
			f.write(data)
		os.replace(part, path)
	return path


# ---- the man: hm08 and its targets ---------------------------------------------
def load_obj():
	V, F, G = [], [], []
	g = None
	for line in open(fetch("3dobjs/base.obj")):
		if line.startswith("v "):
			V.append([float(x) for x in line.split()[1:4]])
		elif line.startswith("g "):
			g = line.split()[1]
		elif line.startswith("f "):
			F.append([int(p.split("/")[0]) - 1 for p in line.split()[1:]])
			G.append(g)
	return np.array(V), F, G


def target(name, n):
	out = np.zeros((n, 3))
	for line in open(fetch(f"targets/{name}.target")):
		if line.startswith("#") or not line.strip():
			continue
		p = line.split()
		out[int(p[0])] = [float(x) for x in p[1:4]]
	return out


V0, FACES0, GROUPS = load_obj()
N0 = len(V0)
# (His own skin - not MakeHuman's helpers for clothes, hair, eyes.)
SKIN = np.zeros(N0, bool)
SKIN[[v for f, g in zip(FACES0, GROUPS) if g == "body" for v in f]] = True
RACES = ("african", "caucasian", "asian")
RACE = sum(target(f"macrodetails/{r}-male-young", N0) for r in RACES) / len(RACES)


# MakeHuman's muscle and weight (0 - 1, a half the ordinary man): its
# targets at none, a half and all of each, between them as it has them.
def build(muscle, weight):
	def at(x):
		if x <= 0.5:
			return [("min", 1 - x / 0.5), ("average", x / 0.5)]
		return [("average", 1 - (x - 0.5) / 0.5), ("max", (x - 0.5) / 0.5)]

	d = np.zeros((N0, 3))
	for m, wm in at(muscle):
		for w, ww in at(weight):
			if wm * ww > 0:
				d += wm * ww * target(f"macrodetails/universal-male-young-{m}muscle-{w}weight", N0)
	return d


# A player as MakeHuman has a man: all muscle, a little over the ordinary
# man's weight (it is muscle).
MUSCLE = float(os.environ.get("MUSCLE", "1.0"))
WEIGHT = float(os.environ.get("WEIGHT", "0.55"))


# (MakeHuman: x his left, y up, z forward, decimeters. The court: f, s, u.)
def fsu(p):
	return np.stack([p[..., 2], p[..., 0], p[..., 1]], -1)


VM = fsu(V0 + RACE + build(MUSCLE, WEIGHT))

# ---- the sculpt: his own skin ---------------------------------------------------
# Blender Studio's "Body Male - Realistic" of its Human Base Meshes (CC0 1.0:
# the asset's own license field), an athlete sculpted by hand: his deltoids
# over his biceps and triceps, his forearm's two sides running down to a
# wrist, his kneecap and the muscle over it, his calf's two heads, his
# chest and back - what MakeHuman's 13,000 faces only hint at. Read at
# SCULPT_LEVEL of its multires, in meters, facing the court's way (f, s, u).
HUMAN_BASE = "human-base-meshes-bundle-v1.4.1"
SCULPT_LEVEL = 2


def load_sculpt():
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
			m.levels = SCULPT_LEVEL
	bpy.context.scene.collection.objects.link(man)
	bpy.context.view_layer.update()
	made = man.evaluated_get(bpy.context.evaluated_depsgraph_get()).to_mesh()
	V = np.empty(len(made.vertices) * 3)
	made.vertices.foreach_get("co", V)
	V = V.reshape(-1, 3)
	return np.stack([-V[:, 1], V[:, 0], V[:, 2]], -1), [tuple(p.vertices) for p in made.polygons]


# Where his joints are in him (his left; his right the same across him), in
# meters: the middle of his shoulder's round, of his elbow at its crease, his
# wrist at its thinnest, his hip, his knee behind its cap, his ankle between
# its knobs; his collarbone from beside his throat; which way his thumb is
# from the rest of his hand; and his toes.
SCULPT_AT = dict(
	clav=(0.0, 0.03, 1.375),
	shoulder=(-0.025, 0.18, 1.325),
	elbow=(-0.01, 0.288, 1.09),
	wrist=(0.066, 0.375, 0.875),
	thumb=(0.92, -0.34, 0.19),
	hip=(0.0, 0.09, 0.875),
	knee=(-0.02, 0.137, 0.455),
	ankle=(-0.055, 0.172, 0.085),
	toe=(0.09, 0.215, 0.02),
)

# ---- his pieces, MakeHuman's and the court's ------------------------------------
SKEL = json.load(open(fetch("rigs/default.mhskel")))
WEIGHTS = json.load(open(fetch("rigs/default_weights.mhw")))["weights"]
PIECES = ["torso", "neck"] + [f"{p}{s}" for s in "RL" for p in ("shoulder", "upper", "fore", "hand", "thigh", "shin", "foot")]


def piece_of(bone):
	side = "L" if bone.endswith(".L") else "R" if bone.endswith(".R") else ""
	b = bone.split(".")[0]
	for names, piece in (
		(("clavicle", "shoulder01"), "shoulder"),
		(("upperarm",), "upper"),
		(("lowerarm",), "fore"),
		(("wrist", "metacarpal", "finger"), "hand"),
		(("upperleg",), "thigh"),
		(("lowerleg",), "shin"),
		(("foot", "toe"), "foot"),
	):
		if b.startswith(names):
			return piece + side
	if b.startswith("neck"):
		return "neck"
	# (His trunk - and his head's own, cut off under the court's.)
	return "neck" if b in HEAD_BONES else "torso"


HEAD_BONES = set()
for b in SKEL["bones"]:
	p = b
	while p is not None:
		if p == "head":
			HEAD_BONES.add(b.split(".")[0])
			break
		p = SKEL["bones"][p]["parent"]
MH_HELD = np.zeros((N0, len(PIECES)))
for bone, vw in WEIGHTS.items():
	k = PIECES.index(piece_of(bone))
	for vi, w in vw:
		MH_HELD[vi, k] += w
MH_HELD /= np.maximum(MH_HELD.sum(axis=1, keepdims=True), 1e-9)


def frame(o, tip, fref):
	a = tip - o
	L = np.linalg.norm(a)
	a = a / L
	f = fref - a * fref.dot(a)
	f /= np.linalg.norm(f)
	return o, a, L, f, np.cross(a, f)


def jt(v):
	return np.array([v["f"], v["s"], v["u"]], float)


FWD = np.array([1.0, 0, 0])
UP = np.array([0, 0, 1.0])
# Each piece let out or taken in round it from the man's own (his trunk's
# as his height has it): a player's arms and legs (upper arm 14 inches
# round on a man six and a half feet tall, forearm 12, thigh 24, calf 16 -
# see poses.ts ATHLETE), and his neck as thick as the court's head needs
# under it (see meshBody.ts NECK_GIRTH).
KM = dict(upper=0.94, fore=0.95, thigh=0.97, shin=0.97, neck=1.0)
for x in os.environ.get("KM", "").split(","):
	if x:
		k, v = x.split("=")
		KM[k] = float(v)
# How far over the sculpt's skin a point's hold on him is evened (steps of
# its points), and how much further out than sculpted his muscles stand, off
# what is round them so far each way.
EVEN_HELD = 12
CUT = float(os.environ.get("CUT", "0.4"))
CUT_TRUNK = float(os.environ.get("CUT_TRUNK", "0.15"))
CUT_OVER = 60


# HIS JOINTS, each man's: his hips, shoulders, elbows and so on as points,
# the sculpt's (SCULPT_AT) and MakeHuman's (its skeleton's).
def sculpt_joints():
	J = {}
	for s, m in (("L", 1), ("R", -1)):
		for k, v in SCULPT_AT.items():
			J[k + s] = np.array([v[0], v[1] * m, v[2]])
	return J


def mh_joints(VX):
	at = {k: VX[v].mean(0) for k, v in SKEL["joints"].items()}
	b = lambda n: at[SKEL["bones"][n]["head"]]
	J = {}
	for s in "LR":
		for k, n in (("clav", "clavicle"), ("shoulder", "upperarm01"), ("elbow", "lowerarm01"), ("wrist", "wrist"), ("hip", "upperleg01"), ("knee", "lowerleg01"), ("ankle", "foot")):
			J[k + s] = b(f"{n}.{s}")
		J["thumb" + s] = b(f"finger1-1.{s}") - b(f"finger5-1.{s}")
		J["toe" + s] = (b(f"toe2-1.{s}") + b(f"toe3-1.{s}")) / 2
	return J


# His trunk: from between his hips straight up to his shoulders' height.
def trunk_frame(J):
	hips = (J["hipL"] + J["hipR"]) / 2
	return frame(hips, np.array([hips[0], 0, (J["shoulderL"][2] + J["shoulderR"][2]) / 2]), FWD)


# A man's pieces' frames, off his joints: his trunk's, and each of his arms'
# and legs' along it - his forearm's turned to his thumb.
def limb_frames(J, s):
	return {
		"shoulder": frame(J["clav" + s], J["shoulder" + s], FWD),
		"upper": frame(J["shoulder" + s], J["elbow" + s], FWD),
		"fore": frame(J["elbow" + s], J["wrist" + s], J["thumb" + s]),
		"thigh": frame(J["hip" + s], J["knee" + s], FWD),
		"shin": frame(J["knee" + s], J["ankle" + s], FWD),
		"foot": frame(J["ankle" + s], J["toe" + s], UP),
	}


def carried(VX, held, P):
	out = np.zeros_like(VX)
	for k, name in enumerate(PIECES):
		m, o, kf, ks = P[name][:4]
		back = P[name][4] if len(P[name]) > 4 else (lambda t: 0.0)
		w = held[:, k]
		on = w > 0
		d = VX[on] - m[0]
		t = d @ m[1] / m[2]
		at = o[0] + np.outer(t * o[2], o[1]) + np.outer((d @ m[3] - back(t)) * kf, o[3]) + np.outer(d @ m[4] * ks, o[4])
		out[on] += w[on, None] * at
	return out


# ---- which piece holds how much of the sculpt -----------------------------------
# (MakeHuman's man stood on the sculpt's joints, as thick as he is tall
# beside him: each point of the sculpt held as the points of him nearest it
# are, evened out over its own skin.)
VS, FACES_S = load_sculpt()
NS = len(VS)
EDGE = np.unique(np.sort(np.concatenate([np.stack([np.array([f[i] for f in FACES_S if len(f) == 4]), np.array([f[(i + 1) % 4] for f in FACES_S if len(f) == 4])], 1) for i in range(4)]), axis=1), axis=0)
DEG = np.maximum(np.bincount(EDGE.ravel(), minlength=NS), 1)[:, None]


def evened(X, times, share=1.0):
	"""Each point's X toward its neighbors' over the skin, so many times."""
	for _ in range(times):
		s = np.stack([np.bincount(EDGE[:, 0], X[EDGE[:, 1], c], NS) + np.bincount(EDGE[:, 1], X[EDGE[:, 0], c], NS) for c in range(X.shape[1])], 1)
		X = X + (s / DEG - X) * share
	return X


JS, JM = sculpt_joints(), mh_joints(VM)
TS, TM = trunk_frame(JS), trunk_frame(JM)
k_m = TS[2] / TM[2]
ONTO = {"torso": (TM, TS, k_m, k_m), "neck": (TM, TS, k_m, k_m)}
for s in "RL":
	m, o = limb_frames(JM, s), limb_frames(JS, s)
	for name in m:
		ONTO[name + s] = (m[name], o[name], k_m, k_m)
	ONTO["hand" + s] = ONTO["fore" + s]
VM_ON = carried(VM, MH_HELD, ONTO)
skin = np.nonzero(SKIN)[0]
tree = KDTree(len(skin))
for i, v in enumerate(skin):
	tree.insert(VM_ON[v], i)
tree.balance()
# (Nearest it that face the way it does: his ribs up by his armpit are as
# near the inside of his arm as they are the man's own ribs, and went up
# with his arm, his jersey with them, 2026-12-21.)
FACE_WAY = 0.35


def out_of(V, faces):
	"""Which way the skin faces at each point."""
	n = np.zeros_like(V)
	f = np.array([(q[0], q[1], q[2], q[-1]) for q in faces])
	c = np.cross(V[f[:, 2]] - V[f[:, 0]], V[f[:, 3]] - V[f[:, 1]])
	three = f[:, 2] == f[:, 3]
	c[three] = np.cross(V[f[three, 1]] - V[f[three, 0]], V[f[three, 2]] - V[f[three, 0]])
	for k in range(4):
		np.add.at(n, f[:, k], c)
	return n / np.maximum(np.linalg.norm(n, axis=1, keepdims=True), 1e-12)


N_MH = out_of(VM_ON, [f for f, g in zip(FACES0, GROUPS) if g == "body"])
N_S = out_of(VS, FACES_S)
HELD = np.zeros((NS, len(PIECES)))
for i in range(NS):
	for _, k, dist in tree.find_n(VS[i], 16):
		v = skin[k]
		HELD[i] += MH_HELD[v] * (max(0.0, N_MH[v] @ N_S[i] - FACE_WAY) + 1e-4) / (dist + 0.004) ** 2
HELD = evened(HELD / HELD.sum(axis=1, keepdims=True), EVEN_HELD)

# As cut as a player is: what stands out of the sculpt's skin over so much of
# it round it - each muscle, the lines between them - that much further out
# (his arms and legs; his trunk, mostly under his jersey, less).
of_trunk = HELD[:, [PIECES.index("torso"), PIECES.index("neck")]].sum(axis=1)[:, None]
VS = VS + (VS - evened(VS, CUT_OVER)) * (CUT + (CUT_TRUNK - CUT) * of_trunk)


def smoothed(X, where, times):
	"""X with its skin smoothed where `where` (0 - 1) says, so many times."""
	for _ in range(times):
		X = evened(X, 1, where[:, None])
	return X


def near(X, at, reach):
	"""1 at `at`, 0 so far off it (each way its own) and past."""
	d = np.linalg.norm((X - np.array(at)) / np.array(reach), axis=1)
	x = np.clip(1.5 * (1 - d), 0, 1)
	return x * x * (3 - 2 * x)


# (Plain where his shorts are: a player's compression shorts under them.)
VS = smoothed(VS, near(VS, (0.09, 0.0, 0.79), (0.1, 0.085, 0.13)), 160)


# His trunk as deep as the court's (its Proportions depth) and as far
# forward: the court's men are made round their joints - his spine down the
# middle of him, not at his back as a man's is - and every hand on his
# chest, ball held at it, arm swung past him is where his is. (Made a man's
# own way, his front stood 2 inches further out, his belly folded out over
# his waist as he bent, 2026-12-16.) How far forward of his spine his
# middle is (the sculpt's), and how much his depth is taken in. Up to his
# waist from his hips, less and less of it:
# his hips go on round his legs' joints as a man's do.
TRUNK_FULL = 0.3
O_T = frame(jt(SK["pelvis"]), np.array([0, 0, jt(SK["armL"]["root"])[2]]), FWD)
K_T = O_T[2] / TS[2]


def trunk_fit():
	d = VS - TS[0]
	t, f = d @ TS[1] / TS[2], d @ TS[3]
	on = HELD[:, PIECES.index("torso")] > 0.9
	mids, deep = [], []
	for lo in np.arange(0.35, 0.95, 0.05):
		b = on & (t >= lo) & (t < lo + 0.05)
		if b.sum() > 4:
			mids.append((f[b].max() + f[b].min()) / 2)
			deep.append(f[b].max() - f[b].min())
	return float(np.median(mids)), BODY["depth"] / (max(deep) * K_T)


MIDDLE, K_D = trunk_fit()
print(f"his trunk's middle {MIDDLE:.3f} forward of his spine (the sculpt's), its depth x {K_D:.3f}", flush=True)


def back(t):
	x = np.clip(t / TRUNK_FULL, 0, 1)
	return MIDDLE * x * x * (3 - 2 * x)


# Onto the court's: his trunk so far up the court's, and as much round it as
# that (a man's own shape, as deep as the court's); everything of him that
# his trunk carries the same way.
def court_joints():
	J = {}
	for s in "RL":
		leg, arm = SK["leg" + s], SK["arm" + s]
		d = JS["clav" + s] - TS[0]
		t = d @ TS[1] / TS[2]
		J["clav" + s] = O_T[0] + O_T[1] * t * O_T[2] + (O_T[3] * (d @ TS[3] - back(t)) * K_D + O_T[4] * (d @ TS[4])) * K_T
		J["shoulder" + s], J["elbow" + s], J["wrist" + s] = jt(arm["root"]), jt(arm["mid"]), jt(arm["end"])
		J["hip" + s], J["knee" + s], J["ankle" + s], J["toe" + s] = jt(leg["root"]), jt(leg["mid"]), jt(leg["end"]), jt(leg["tip"])
		# (His hand's thumb up, as the court holds it.)
		J["thumb" + s] = FWD
	return J


JC = court_joints()
PIECES_AT = {"torso": (TS, O_T, K_T * K_D, K_T, back), "neck": (TS, O_T, K_T * KM["neck"] * K_D, K_T * KM["neck"], back)}
for s in "RL":
	m, o = limb_frames(JS, s), limb_frames(JC, s)
	for name in ("shoulder", "upper", "fore", "thigh", "shin"):
		k = K_T * KM.get(name, 1.0)
		PIECES_AT[name + s] = (m[name], o[name], k, k)
	PIECES_AT["hand" + s] = PIECES_AT["fore" + s]
	# His foot as long as the court's, and from his ankle down to his sole as
	# high as its ankle is off the floor.
	sole = VS[HELD[:, PIECES.index("foot" + s)] > 0.5][:, 2].min()
	PIECES_AT["foot" + s] = (m["foot"], o["foot"], JC["ankle" + s][2] / (JS["ankle" + s][2] - sole), K_T * KM["shin"])
P0 = carried(VS, HELD, PIECES_AT)
# (Stood with his arms further out than the sculpt's, the skin from under
# them down his sides eased out again: it stood out as a wing.)
for s, m in (("L", 1), ("R", -1)):
	sh = JC["shoulder" + s]
	P0 = smoothed(P0, near(P0, (0.0, sh[1] + 0.02 * m, sh[2] - 0.75), (0.75, 0.42, 0.72)), 60)

# (His toes as one, as a sock has them: under his shoes, never seen.)
for s in "RL":
	ankle, toe = JC["ankle" + s], JC["toe" + s]
	P0 = smoothed(P0, HELD[:, PIECES.index("foot" + s)] * np.clip((P0[:, 0] - ankle[0]) / (toe[0] - ankle[0]) * 1.6 - 0.6, 0, 1), 60)

# ---- cut: his head off under the court's, his hands at his wrists ----------------
# (His neck cut here - under his jaw, in his drawn head's neck - and gone on
# up, rounding, to so far under his head's middle (head radii), so thick
# and so far forward of his spine (feet), as the drawn head's neck comes
# down into it - see headGeo.ts.)
NECK_CUT = float(os.environ.get("NECK_CUT", "4.84"))
NECK_TOP = 0.2
NECK_R = float(os.environ.get("NECK_R", "0.225"))
NECK_F = float(os.environ.get("NECK_F", "0.03"))
NECK_RINGS = 6
# (His forearm cut so far along it - just short of his wrist, the court's
# hand over its end - and closed, rounded, this far further.)
WRIST_AT = 0.985
SOONER = float(os.environ.get("SOONER", "0.06"))
WRIST_ROUND = 0.03

bpy.ops.wm.read_factory_settings(use_empty=True)
bm = bmesh.new()
used = range(NS)
# (Each point's own in the sculpt, one past it: 0 for what the cuts make.)
MH = bm.verts.layers.int.new("mh")
vmap = {}
for v in used:
	vmap[v] = bm.verts.new(P0[v])
	vmap[v][MH] = v + 1
for f in FACES_S:
	bm.faces.new([vmap[v] for v in f])
bm.verts.ensure_lookup_table()


def boundary_loop(edges):
	"""The edges' points in order round the loop they make."""
	nb = {}
	for e in edges:
		a, b = e.verts
		nb.setdefault(a, []).append(b)
		nb.setdefault(b, []).append(a)
	start = next(iter(nb))
	loop, prev = [start], None
	while True:
		cur = loop[-1]
		nxt = [v for v in nb[cur] if v is not prev]
		if not nxt or nxt[0] is start:
			break
		prev = cur
		loop.append(nxt[0])
	return loop


def cut_and_close(geom, co, no, steps, shape):
	"""Cut what is past the plane (co, no) off `geom` and close the hole:
	`steps` rings of it carried on by shape(i, point, centre), then a fan."""
	res = bmesh.ops.bisect_plane(bm, geom=geom, plane_co=co, plane_no=no, clear_outer=True)
	cut_edges = [e for e in res["geom_cut"] if isinstance(e, bmesh.types.BMEdge) and e.is_boundary]
	loop = boundary_loop(cut_edges)
	c = np.mean([np.array(v.co) for v in loop], axis=0)
	ring = loop
	for i in range(1, steps + 1):
		new = [bm.verts.new(shape(i, np.array(v.co), c)) for v in ring]
		for k in range(len(ring)):
			a, b = ring[k], ring[(k + 1) % len(ring)]
			bm.faces.new([a, b, new[(k + 1) % len(ring)], new[k]])
		ring = new
	tip = bm.verts.new(shape(steps + 1, c, c))
	for k in range(len(ring)):
		bm.faces.new([ring[k], ring[(k + 1) % len(ring)], tip])


# His neck: on up, round, to under his head.
top = jt(SK["head"])[2] - BODY["headR"] * NECK_TOP


def neck_ring(i, p, c):
	t = i / NECK_RINGS
	ease = min(1.0, 2 * t)
	ease = ease * ease * (3 - 2 * ease)
	cf = c[0] + (NECK_F - c[0]) * ease
	if i > NECK_RINGS:
		return np.array([cf, 0.0, top + NECK_R * 0.25])
	d = p[:2] - c[:2]
	r = np.linalg.norm(d)
	rr = r + (NECK_R - r) * ease
	# (Rounded at the top as it closes.)
	if i == NECK_RINGS:
		rr *= 0.75
	return np.array([cf + d[0] / r * rr, d[1] / r * rr, NECK_CUT + (top - NECK_CUT) * t])


cut_and_close(bm.verts[:] + bm.edges[:] + bm.faces[:], (0, 0, NECK_CUT), (0, 0, 1), NECK_RINGS, neck_ring)
for s in "RL":
	arm = SK["arm" + s]
	el, wr = jt(arm["mid"]), jt(arm["end"])
	ax = (wr - el) / np.linalg.norm(wr - el)
	co = el + (wr - el) * WRIST_AT
	hand_k = [PIECES.index("hand" + s), PIECES.index("fore" + s)]
	geom_v = [v for v in bm.verts if v[MH] > 0 and HELD[v[MH] - 1, hand_k].sum() > 0.5]
	gv = set(geom_v)
	geom = geom_v + [e for e in bm.edges if all(x in gv for x in e.verts)] + [f for f in bm.faces if all(x in gv for x in f.verts)]

	def wrist_ring(i, p, c, ax=ax):
		if i > 2:
			return c + ax * WRIST_ROUND
		k = (0.8, 0.45)[i - 1]
		return c + (p - c) * k + ax * WRIST_ROUND * (0.45, 0.85)[i - 1]

	cut_and_close(geom, co, ax, 2, wrist_ring)
for v in [v for v in bm.verts if not v.link_faces]:
	bm.verts.remove(v)

me = bpy.data.meshes.new("classic")
bm.to_mesh(me)
bm.free()
ob = bpy.data.objects.new("classic", me)
bpy.context.collection.objects.link(ob)
bpy.context.view_layer.objects.active = ob
ob.select_set(True)
bpy.ops.object.mode_set(mode="EDIT")
bpy.ops.mesh.select_all(action="SELECT")
bpy.ops.mesh.normals_make_consistent(inside=False)
bpy.ops.object.mode_set(mode="OBJECT")
# Brought down to so many faces, as the court's man always was.
before = len(ob.data.polygons)
tris_before = sum(len(p.vertices) - 2 for p in ob.data.polygons)
dec = ob.modifiers.new("dec", "DECIMATE")
dec.ratio = min(1.0, FACES / max(1, tris_before))
# His faces go where he is seen: his feet (toes and all, under his shoes)
# brought down soonest, his hips and trunk (under his uniform) sooner than
# his arms, his knees and his calves. (MakeHuman's toes took a quarter of
# them, his trunk short, 2026-12-16.)
at = np.zeros(len(me.vertices), np.int32)
me.attributes["mh"].data.foreach_get("value", at)
held = np.where((at > 0)[:, None], HELD[np.maximum(at - 1, 0)], 0)
of = lambda *names: held[:, [PIECES.index(p + s) for p in names for s in "RL"]].sum(axis=1)
soon = 0.56 - 0.26 * np.clip(of("shoulder", "upper", "fore", "shin"), 0, 1) + 0.44 * np.clip(of("foot"), 0, 1)
hem = 0.62 * jt(SK["legL"]["mid"])[2] + 0.38 * jt(SK["legL"]["root"])[2]
soon -= 0.26 * np.clip(of("thigh"), 0, 1) * (np.array([v.co[2] for v in me.vertices]) < hem)
sooner = ob.vertex_groups.new(name="sooner")
for q in np.unique(np.round(soon, 2)):
	sooner.add(np.nonzero(np.round(soon, 2) == q)[0].tolist(), float(q), "REPLACE")
dec.vertex_group = "sooner"
dec.vertex_group_factor = SOONER
bpy.ops.object.modifier_apply(modifier="dec")
bpy.ops.object.mode_set(mode="EDIT")
bpy.ops.mesh.select_all(action="SELECT")
bpy.ops.mesh.quads_convert_to_tris()
bpy.ops.object.mode_set(mode="OBJECT")
# A ring of points round each forearm just short of where the court cuts
# it to put his hand over its end (handshape.py OPEN_AT, along his hand
# from his wrist, heights; see meshBody.ts withHands): what is left of it
# there ends in that one ring. (Its long faces brought down to, from past
# there to well up his forearm, left a slot up it, and no ring to join,
# 2026-12-16.)
bm = bmesh.new()
bm.from_mesh(ob.data)
for s in "RL":
	arm = SK["arm" + s]
	el, wr = jt(arm["mid"]), jt(arm["end"])
	L = np.linalg.norm(wr - el)
	ax = (wr - el) / L
	near_fore = [f for f in bm.faces if all(0.3 * L < (np.array(v.co) - el) @ ax < L + 0.2 and np.linalg.norm((np.array(v.co) - el) - ax * ((np.array(v.co) - el) @ ax)) < 0.4 for v in f.verts)]
	geom = list({x for f in near_fore for x in list(f.verts) + list(f.edges)}) + near_fore
	bmesh.ops.bisect_plane(bm, geom=geom, plane_co=wr + ax * (HS.OPEN_AT - 0.001) * BODY["H"], plane_no=ax)
bmesh.ops.triangulate(bm, faces=[f for f in bm.faces if len(f.verts) > 3])
bm.to_mesh(ob.data)
bm.free()
for p in ob.data.polygons:
	p.use_smooth = True
print(f"faces {before} -> {len(ob.data.polygons)} triangles, points {len(ob.data.vertices)}")

# ---- what each point is ---------------------------------------------------------
# (By the sculpt's point nearest it: the piece that holds it most, and
# where he is, as sculpt.ts's kinds have him - his shorts from his
# waistband down his thighs to their hem.)
P = np.array([v.co[:] for v in ob.data.vertices])
T = np.array([p.vertices[:] for p in ob.data.polygons], np.int32)
tree = KDTree(NS)
for i in range(NS):
	tree.insert(P0[i], i)
tree.balance()
near = np.array([tree.find(p)[1] for p in P])
piece = np.array(PIECES)[HELD[near].argmax(1)]
TORSO, SHORTS, UPPER, FORE, THIGH, SHIN, SHOE, NECK = 0, 1, 2, 3, 5, 6, 7, 8
pel = jt(SK["pelvis"])
TORSO_L = jt(SK["chest"])[2] - pel[2]
WAIST_U = pel[2] + TORSO_L * 0.2 + BODY["H"] * 0.016
# (A little above today's hem: where his own thigh begins, face by face, is
# up in under his shorts, not a ragged edge below them.)
HEM = 0.79
kind = np.full(len(P), TORSO, np.int32)
side = (P[:, 1] >= 0).astype(np.int32)
for s, sd in (("R", 0), ("L", 1)):
	leg, arm = SK["leg" + s], SK["arm" + s]
	hip, knee = jt(leg["root"]), jt(leg["mid"])
	along = (P - hip) @ (knee - hip) / np.sum((knee - hip) ** 2)
	on = lambda n: piece == n + s
	kind[on("thigh")] = np.where(along[on("thigh")] < HEM, SHORTS, THIGH)
	kind[on("shin")] = SHIN
	kind[on("foot")] = SHOE
	kind[on("upper")] = UPPER
	kind[on("fore") | on("hand")] = FORE
	# (The round of his shoulder his arm's, the rest of it his trunk's.)
	sh_s = abs(jt(arm["root"])[1])
	sho = on("shoulder")
	kind[sho] = np.where(np.abs(P[sho, 1]) > sh_s * 0.75, UPPER, TORSO)
kind[piece == "neck"] = NECK
kind[(piece == "torso") & (P[:, 2] < WAIST_U)] = SHORTS
# How much of each point each of his arms and legs holds, by MakeHuman's own
# weights (its artists', not by nearness to a bone - see weights.py).
LIMBS = {f"{limb}{s}": [p + s for p in parts] for limb, parts in (("arm", ("shoulder", "upper", "fore", "hand")), ("leg", ("thigh", "shin", "foot"))) for s in "RL"}
limb = np.stack([HELD[near][:, [PIECES.index(p) for p in parts]].sum(axis=1) for parts in LIMBS.values()], axis=1)
np.savez(os.path.join(OUT, "classic.npz"), P=P, T=T, kind=kind, side=side, group=np.zeros(len(P), np.int32), limb=limb, limbs=np.array(list(LIMBS)))


# His frame (f forward, s his left, u up) in Blender's: facing -y, his left
# toward +x (as classic.py has him, for weights.py).
for v, p in zip(ob.data.vertices, P):
	v.co = (p[1], -p[0], p[2])
bpy.ops.wm.save_as_mainfile(filepath=os.path.join(OUT, "classic.blend"))
print("saved", OUT)
