# A TOOL, not part of the game: how much of the light each point of the body
# really gets, posed as the game poses him - rays cast from every point of
# him through the rest of him (Blender's own ray caster), for the card's
# quick reckoning of it (meshOcclude.ts, gpu/men.ts) to be set against and
# tuned to (see occluded_fit.py).
#
# The poses come from the game itself:
#
#   COURT3D_OCCLUDED_OUT=poses.json npx vitest run --project basketball \
#     src/ui/views/LiveGame/court3d/meshOccluded.tool.test.ts
#   python3 tools/court3d-body/occluded.py poses.json truth.npz
#
# For each pose, each point of him:
#   ao_far / ao_near   so much of the light from all round it (cosine
#                      weighted about its normal) is taken by parts of him
#                      it is not of / by its own parts (1: all of it)
#   vk_far / vk_near   the same of the lights over him: a disc so wide round
#                      the key light's way (see KEY_SPREAD)
# and K, the way to the key light in that pose (his frame).
import json
import math
import os
import sys

import bpy  # noqa: F401 (mathutils comes with it)
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

SRC, OUT = sys.argv[1], sys.argv[2]
ONLY = int(sys.argv[3]) if len(sys.argv) > 3 else 0
D = json.load(open(SRC))
NB = D["nBare"]
TRIS = np.array(D["tris"], np.int64).reshape(-1, 3)
# The parts each point is of, and each face's (a bit each: see
# meshOcclude.ts partsOf, faceParts) - a ray is stopped by a part of the
# point's own when the two share one.
MASK = np.array(D["mask"], np.int64)
FBITS = np.array(D["faceBits"], np.int64)
PART = {n: k for k, n in enumerate(D["parts"])}
HEAD_BITS = 1 << PART["head"]
HAND_BITS = [1 << PART["handR"], 1 << PART["handL"]]

N_AO = 192
N_KEY = 96
# The lights over him as he sees them: a disc this far round the key's way
# (radians) - rows of them over the floor, not one lamp.
KEY_SPREAD = math.radians(float(os.environ.get("KEY_SPREAD", "36")))
EPS = 0.004


def fib_hemi(n):
	"""n directions over the hemisphere round +z, cosine weighted."""
	i = np.arange(n) + 0.5
	r = np.sqrt(i / n)
	ph = i * math.pi * (3 - math.sqrt(5))
	return np.stack([r * np.cos(ph), r * np.sin(ph), np.sqrt(1 - r * r)], 1)


def fib_cone(n, half):
	"""n directions evenly over the cap of half-angle `half` round +z."""
	i = np.arange(n) + 0.5
	cz = 1 - (1 - math.cos(half)) * i / n
	sz = np.sqrt(1 - cz * cz)
	ph = i * math.pi * (3 - math.sqrt(5))
	return np.stack([sz * np.cos(ph), sz * np.sin(ph), cz], 1)


HEMI = fib_hemi(N_AO)
CONE = fib_cone(N_KEY, KEY_SPREAD)


def basis(n):
	a = np.array([1.0, 0, 0]) if abs(n[0]) < 0.9 else np.array([0, 1.0, 0])
	t = np.cross(n, a)
	t /= np.linalg.norm(t)
	return t, np.cross(n, t)


def icosphere(c, r, sub=2):
	t = (1 + 5**0.5) / 2
	v = [(-1, t, 0), (1, t, 0), (-1, -t, 0), (1, -t, 0), (0, -1, t), (0, 1, t), (0, -1, -t), (0, 1, -t), (t, 0, -1), (t, 0, 1), (-t, 0, -1), (-t, 0, 1)]
	f = [(0, 11, 5), (0, 5, 1), (0, 1, 7), (0, 7, 10), (0, 10, 11), (1, 5, 9), (5, 11, 4), (11, 10, 2), (10, 7, 6), (7, 1, 8), (3, 9, 4), (3, 4, 2), (3, 2, 6), (3, 6, 8), (3, 8, 9), (4, 9, 5), (2, 4, 11), (6, 2, 10), (8, 6, 7), (9, 8, 1)]
	v = [np.array(x, float) / np.linalg.norm(x) for x in v]
	for _ in range(sub):
		nf = []
		mid = {}

		def m(a, b):
			k = (min(a, b), max(a, b))
			if k not in mid:
				p = v[a] + v[b]
				v.append(p / np.linalg.norm(p))
				mid[k] = len(v) - 1
			return mid[k]

		for a, b, c2 in f:
			ab, bc, ca = m(a, b), m(b, c2), m(c2, a)
			nf += [(a, ab, ca), (b, bc, ab), (c2, ca, bc), (ab, bc, ca)]
		f = nf
	return np.array(v) * r + np.array(c), np.array(f)


def rod(a, b, r):
	"""A round-ended rod as a few balls along it (enough for rays)."""
	a, b = np.array(a), np.array(b)
	n = max(2, int(np.linalg.norm(b - a) / (r * 0.7)) + 1)
	vs, fs, o = [], [], 0
	for t in np.linspace(0, 1, n):
		v, f = icosphere(a + (b - a) * t, r, 1)
		vs.append(v)
		fs.append(f + o)
		o += len(v)
	return np.concatenate(vs), np.concatenate(fs)


res = {}
poses = D["poses"][: ONLY or None]
for pi, pose in enumerate(poses):
	P = np.array(pose["P"]).reshape(-1, 3)[:NB]
	H = pose["H"]
	rs = np.random.RandomState(pi)
	# His head, a ball; his hands, short rods (the game's own are sculpted
	# over him: near enough for what they shade).
	hv, hf = icosphere(pose["head"], pose["headR"], 2)
	verts = [P, hv]
	faces = [TRIS, hf + NB]
	fg = [FBITS, np.full(len(hf), HEAD_BITS)]
	o = NB + len(hv)
	for side, hand in enumerate(pose["hands"]):
		w, tip = np.array(hand[:3]), np.array(hand[3:])
		v, f = rod(w + (tip - w) * 0.15, w + (tip - w) * 0.8, np.linalg.norm(tip - w) * 0.2)
		verts.append(v)
		faces.append(f + o)
		fg.append(np.full(len(f), HAND_BITS[side]))
		o += len(v)
	V = np.concatenate(verts)
	F = np.concatenate(faces)
	G = np.concatenate(fg)
	tree = BVHTree.FromPolygons([tuple(p) for p in V], [tuple(int(x) for x in f) for f in F])
	# Normals (area weighted, out of him).
	fn = np.cross(P[TRIS[:, 1]] - P[TRIS[:, 0]], P[TRIS[:, 2]] - P[TRIS[:, 0]])
	Nn = np.zeros_like(P)
	for k in range(3):
		np.add.at(Nn, TRIS[:, k], fn)
	Nn /= np.maximum(np.linalg.norm(Nn, axis=1, keepdims=True), 1e-12)
	if (Nn[:, :2] * (P[:, :2] - P[:, :2].mean(0))).sum() < 0:
		Nn = -Nn
	# The key light's way: over him, toward the camera and to its left (see
	# meshGl.ts realLit) - the camera somewhere round him.
	az = rs.uniform(0, 2 * math.pi)
	hvw = np.array([math.cos(az), math.sin(az), 0.0])
	sidew = np.array([-math.sin(az), math.cos(az), 0.0])
	K = np.array([0, 0, 1.0]) + hvw * 0.35 - sidew * 0.4
	K /= np.linalg.norm(K)
	kt, kb = basis(K)
	keydirs = CONE[:, 0:1] * kt + CONE[:, 1:2] * kb + CONE[:, 2:3] * K
	ao_far = np.zeros(NB)
	ao_near = np.zeros(NB)
	vk_far = np.zeros(NB)
	vk_near = np.zeros(NB)
	cast = tree.ray_cast
	for i in range(NB):
		n = Nn[i]
		t, b = basis(n)
		ang = rs.uniform(0, 2 * math.pi)
		ca, sa = math.cos(ang), math.sin(ang)
		t2, b2 = t * ca + b * sa, b * ca - t * sa
		dirs = HEMI[:, 0:1] * t2 + HEMI[:, 1:2] * b2 + HEMI[:, 2:3] * n
		org = Vector(P[i] + n * EPS * H)
		own = int(MASK[i])
		far = near = 0
		for d in dirs:
			hit = cast(org, Vector(d))
			if hit[0] is not None:
				if own & int(G[hit[2]]):
					near += 1
				else:
					far += 1
		ao_far[i] = far / N_AO
		ao_near[i] = near / N_AO
		far = near = 0
		cnt = 0
		for d in keydirs:
			# (Only what of the lights is in front of it.)
			if d.dot(n) <= 0:
				continue
			cnt += 1
			hit = cast(org, Vector(d))
			if hit[0] is not None:
				if own & int(G[hit[2]]):
					near += 1
				else:
					far += 1
		vk_far[i] = far / max(cnt, 1)
		vk_near[i] = near / max(cnt, 1)
	res[f"N{pi}"] = Nn.astype(np.float32)
	res[f"K{pi}"] = K.astype(np.float32)
	res[f"ao_far{pi}"] = ao_far.astype(np.float32)
	res[f"ao_near{pi}"] = ao_near.astype(np.float32)
	res[f"vk_far{pi}"] = vk_far.astype(np.float32)
	res[f"vk_near{pi}"] = vk_near.astype(np.float32)
	print(pi, pose["anim"], f"ao far {ao_far.mean():.3f} near {ao_near.mean():.3f} key far {vk_far.mean():.3f} near {vk_near.mean():.3f}", file=sys.stderr, flush=True)
np.savez_compressed(OUT, n=len(poses), **res)
