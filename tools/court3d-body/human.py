# A TOOL, not part of the game: the players' body built on a real man -
# MakeHuman's hm08 base mesh, a young man (its African, European and Asian
# targets a third each, as the heads are: see tools/heads/sculpt.py), as
# strong and as lean as a player is - stood on the court's own skeleton (the
# probe's masses.json): the same joints, the same lengths, so he is in
# proportion as the court's man always was. Only what he is made of changes:
# a real man's collarbones, the slope of his traps, his chest, the round of
# his shoulder, an elbow, a kneecap, a calf - not tubes melted together
# (see classic.py, what he was built from before).
#
# Each point of the base mesh goes where the pieces of MakeHuman's own
# skeleton that hold it (its own weights, CC0 too) carry it onto the
# court's: so far along each piece - his thigh from his hip to his knee,
# his upper arm from his shoulder to his elbow - as it is along MakeHuman's,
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
# kept in a cache.
#
#   blender -b --factory-startup --python tools/court3d-body/human.py -- \
#     masses.json out_dir [faces]
import json
import os
import sys
import urllib.request

import bmesh
import bpy
import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import handshape as HS  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
SRC, OUT = argv[0], argv[1]
FACES = int(argv[2]) if len(argv) > 2 else 6000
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
HELD = np.zeros((N0, len(PIECES)))
for bone, vw in WEIGHTS.items():
	k = PIECES.index(piece_of(bone))
	for vi, w in vw:
		HELD[vi, k] += w
HELD /= np.maximum(HELD.sum(axis=1, keepdims=True), 1e-9)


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
KM = dict(upper=1.1, fore=1.13, thigh=1.05, shin=1.09, neck=1.0)
for x in os.environ.get("KM", "").split(","):
	if x:
		k, v = x.split("=")
		KM[k] = float(v)


def trunk_of(VX):
	J = {k: VX[v].mean(0) for k, v in SKEL["joints"].items()}
	BH = {b: (J[d["head"]], J[d["tail"]]) for b, d in SKEL["bones"].items()}
	# His trunk: from between his hips straight up to his shoulders' height.
	hips = (BH["upperleg01.L"][0] + BH["upperleg01.R"][0]) / 2
	sh = (BH["upperarm01.L"][0] + BH["upperarm01.R"][0]) / 2
	return J, BH, frame(hips, np.array([hips[0], 0, sh[2]]), FWD)


# His trunk as deep as the court's (its Proportions depth) and as far
# forward: the court's men are made round their joints - his spine down the
# middle of him, not at his back as a man's is - and every hand on his
# chest, ball held at it, arm swung past him is where his is. (Made a man's
# own way, his front stood 2 inches further out, his belly folded out over
# his waist as he bent, 2026-12-16.) How far forward of his spine his
# middle is (MakeHuman's), and how much his depth is taken in. Up to his
# waist from his hips, less and less of it:
# his hips go on round his legs' joints as a man's do.
TRUNK_BAND = 0.35
TRUNK_FULL = 0.3


def trunk_fit(VX):
	_, _, m_t = trunk_of(VX)
	d = VX - m_t[0]
	t = d @ m_t[1] / m_t[2]
	f = d @ m_t[3]
	s = d @ m_t[4]
	on = SKIN & (HELD[:, PIECES.index("torso")] > 0.9) & (np.abs(s) < TRUNK_BAND)
	mids, deep = [], []
	for lo in np.arange(0.35, 0.95, 0.05):
		b = on & (t >= lo) & (t < lo + 0.05)
		if b.sum() > 4:
			mids.append((f[b].max() + f[b].min()) / 2)
			deep.append(f[b].max() - f[b].min())
	o_t = frame(jt(SK["pelvis"]), np.array([0, 0, jt(SK["armL"]["root"])[2]]), FWD)
	k_t = o_t[2] / m_t[2]
	return float(np.median(mids)), BODY["depth"] / (max(deep) * k_t)


def pieces_for(VX):
	J, BH, m_t = trunk_of(VX)
	ours = {"pelvis": jt(SK["pelvis"]), "chest": jt(SK["chest"]), "head": jt(SK["head"])}
	# His trunk: so far up the court's, and as much round it as that (a
	# man's own shape, as deep as the court's); everything of him that his
	# trunk carries the same way.
	o_t = frame(ours["pelvis"], np.array([0, 0, jt(SK["armL"]["root"])[2]]), FWD)
	k_t = o_t[2] / m_t[2]
	mid, k_d = TRUNK

	def back(t):
		x = np.clip(t / TRUNK_FULL, 0, 1)
		return mid * x * x * (3 - 2 * x)

	def on_trunk(p):
		d = p - m_t[0]
		t = (d @ m_t[1]) / m_t[2]
		return o_t[0] + o_t[1] * t * o_t[2] + (o_t[3] * (d @ m_t[3] - back(t)) * k_d + o_t[4] * (d @ m_t[4])) * k_t

	P = {"torso": (m_t, o_t, k_t * k_d, k_t, back), "neck": (m_t, o_t, k_t * KM["neck"] * k_d, k_t * KM["neck"], back)}
	for s in "RL":
		leg, arm = SK["leg" + s], SK["arm" + s]
		b = lambda n: BH[f"{n}.{s}"][0]
		# (His forearm's frame turned to his thumb, the court's forward - his
		# hand's thumb up, as the court holds it.)
		thumb = b("finger1-1") - b("finger5-1")
		ku, kf = k_t * KM["upper"], k_t * KM["fore"]
		P["shoulder" + s] = (frame(b("clavicle"), b("upperarm01"), FWD), frame(on_trunk(b("clavicle")), jt(arm["root"]), FWD), k_t, k_t)
		P["upper" + s] = (frame(b("upperarm01"), b("lowerarm01"), FWD), frame(jt(arm["root"]), jt(arm["mid"]), FWD), ku, ku)
		P["fore" + s] = (frame(b("lowerarm01"), b("wrist"), thumb), frame(jt(arm["mid"]), jt(arm["end"]), FWD), kf, kf)
		P["hand" + s] = P["fore" + s]
		kt, ks = k_t * KM["thigh"], k_t * KM["shin"]
		P["thigh" + s] = (frame(b("upperleg01"), b("lowerleg01"), FWD), frame(jt(leg["root"]), jt(leg["mid"]), FWD), kt, kt)
		P["shin" + s] = (frame(b("lowerleg01"), b("foot"), FWD), frame(jt(leg["mid"]), jt(leg["end"]), FWD), ks, ks)
		# His foot as long as the court's, and from his ankle down to his sole
		# as high as its ankle is off the floor.
		toe = (b("toe2-1") + b("toe3-1")) / 2
		sole = VX[HELD[:, PIECES.index("foot" + s)] > 0.5][:, 2].min()
		up = jt(leg["end"])[2] / (b("foot")[2] - sole)
		P["foot" + s] = (frame(b("foot"), toe, UP), frame(jt(leg["end"]), jt(leg["tip"]), UP), up, ks)
	return P


def carried(VX, P):
	out = np.zeros_like(VX)
	for k, name in enumerate(PIECES):
		m, o, kf, ks = P[name][:4]
		back = P[name][4] if len(P[name]) > 4 else (lambda t: 0.0)
		w = HELD[:, k]
		on = w > 0
		d = VX[on] - m[0]
		t = d @ m[1] / m[2]
		at = o[0] + np.outer(t * o[2], o[1]) + np.outer((d @ m[3] - back(t)) * kf, o[3]) + np.outer(d @ m[4] * ks, o[4])
		out[on] += w[on, None] * at
	return out


TRUNK = trunk_fit(VM)
print(f"his trunk's middle {TRUNK[0]:.3f} forward of his spine (MakeHuman's), its depth x {TRUNK[1]:.3f}", flush=True)
PIECES_AT = pieces_for(VM)
P0 = carried(VM, PIECES_AT)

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
FEET_SOONER = float(os.environ.get("FEET_SOONER", "0.03"))
WRIST_ROUND = 0.03

bpy.ops.wm.read_factory_settings(use_empty=True)
bm = bmesh.new()
used = np.nonzero(SKIN)[0].tolist()
# (Each point's MakeHuman point, one past it: 0 for what the cuts make.)
MH = bm.verts.layers.int.new("mh")
vmap = {}
for v in used:
	vmap[v] = bm.verts.new(P0[v])
	vmap[v][MH] = v + 1
for f, g in zip(FACES0, GROUPS):
	if g == "body":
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
# His feet (toes and all, under his shoes: never seen, only what his shoes
# are made round) brought down sooner than the rest of him, so his faces
# go where he is seen. (MakeHuman's toes took a quarter of them, his trunk
# short, 2026-12-16.)
mh_at = np.zeros(len(me.vertices), np.int32)
me.attributes["mh"].data.foreach_get("value", mh_at)
foot_k = [PIECES.index("foot" + s) for s in "RL"]
feet = [i for i, m in enumerate(mh_at.tolist()) if m > 0 and HELD[m - 1, foot_k].sum() > 0.5]
# (Blender never takes a point of no weight away: the rest of him half.)
sooner = ob.vertex_groups.new(name="feet")
sooner.add(list(range(len(me.vertices))), 0.5, "REPLACE")
sooner.add(feet, 1.0, "REPLACE")
dec.vertex_group = "feet"
dec.vertex_group_factor = FEET_SOONER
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
# (By the MakeHuman point nearest it: the piece that holds it most, and
# where he is, as sculpt.ts's kinds have him - his shorts from his
# waistband down his thighs to their hem.)
P = np.array([v.co[:] for v in ob.data.vertices])
T = np.array([p.vertices[:] for p in ob.data.polygons], np.int32)
src = np.array(used)
near = np.empty(len(P), np.int64)
for i in range(0, len(P), 512):
	d = ((P[i : i + 512, None, :] - P0[src][None, :, :]) ** 2).sum(-1)
	near[i : i + 512] = src[d.argmin(1)]
piece = np.array(PIECES)[HELD[near].argmax(1)]
TORSO, SHORTS, UPPER, FORE, THIGH, SHIN, SHOE, NECK = 0, 1, 2, 3, 5, 6, 7, 8
pel = jt(SK["pelvis"])
TORSO_L = jt(SK["chest"])[2] - pel[2]
WAIST_U = pel[2] + TORSO_L * 0.2 + BODY["H"] * 0.016
HEM = 0.84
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
