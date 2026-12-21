# A TOOL, not part of the game: the shade that never leaves the body's
# creases, baked onto the body as baked (bake.py, shoes.py, garments.py) -
# under the hem of his shorts, where his sock goes into his shoe, under its
# laces and round its collar, in the folds of his uniform. Run LAST, after
# whatever else has written bodyMesh.data.ts (each of those writes the file
# over without it; the court takes a body with none as unshaded):
#
#   python3 tools/court3d-body/shade.py src/ui/views/LiveGame/court3d/bodyMesh.data.ts
#
# From every point of him at rest, rays out all round its normal (cosine
# weighted, as light falls), through the rest of him (Blender's own ray
# caster): so much of them stopped. Only by the parts of him the point is
# itself of, though (see PARTS: his trunk, each upper arm, forearm, thigh,
# shin, foot - a point of a part when the part's pieces hold PART_HOLD of
# it - and the legs of his shorts, a point of them when one of their faces
# is its): what one part takes of another's light changes as he moves, and
# the court works that out as he is posed (meshOcclude.ts, which has the
# same parts and the same rules - partsOf, faceParts: keep them alike).
#
# Twice over, for what he wears (see meshBody.ts WEAR): out of his uniform,
# and in it (a T-shirt under his jersey's own points: in it, with the tee
# on). Written as `shade`: two bytes a point (0 - 255: how much of the
# light it keeps), out of his uniform then in it.
import base64
import math
import os
import re
import sys

import bpy  # noqa: F401 (mathutils comes with it)
import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rest  # noqa: E402

OUT = sys.argv[1]
B = rest.Body(OUT)
RAYS = int(os.environ.get("RAYS", "384"))
# How far off the skin a ray starts (heights): under the thickness of a
# lace.
EPS = 0.0009
# No ray further than this (heights): a crease is what is near.
REACH = 0.12
# How many times each point's answer is evened out with its neighbors'.
SMOOTH = 1
# A point is of a part when the part's pieces hold this much of it.
PART_HOLD = 0.15
TRUNK = r"^(pelvis|spine\d|chest|neck\d|shoulder[LR])$"
PARTS = [
	("trunkR", TRUNK),
	("trunkL", TRUNK),
	("head", r"^head$"),
	("upperR", r"^(upperR|shoulderR)$"),
	("upperL", r"^(upperL|shoulderL)$"),
	("foreR", r"^(foreR|handR)$"),
	("foreL", r"^(foreL|handL)$"),
	("handR", r"^handR$"),
	("handL", r"^handL$"),
	("thighR", r"^thighR$"),
	("thighL", r"^thighL$"),
	("shinR", r"^shinR$"),
	("shinL", r"^shinL$"),
	("footR", r"^footR$"),
	("footL", r"^footL$"),
	("shortsR", r"^thighR$"),
	("shortsL", r"^thighL$"),
]
NAMES = [n for n, _ in PARTS]
SHORTS = {"R": 1 << NAMES.index("shortsR"), "L": 1 << NAMES.index("shortsL")}
SHORTS_BITS = SHORTS["R"] | SHORTS["L"]
OF = np.array([[re.match(pat, b) is not None for b in B.BONES] for _, pat in PARTS])

# The parts each point is of (a bit each; of his shorts, see shade_of), and
# the piece that holds most of it.
mask = np.zeros(B.N, np.int64)
most = np.zeros(B.N, np.int64)
for i in range(B.N):
	rows = B.rows(i)
	most[i] = max(rows, key=lambda r: r[1])[0]
	for k in range(len(PARTS)):
		if sum(w for b, w in rows if OF[k, b]) >= PART_HOLD:
			mask[i] |= 1 << k
mask &= ~SHORTS_BITS
bits_of_bone = np.array([sum(1 << k for k in range(len(PARTS)) if OF[k, b]) for b in range(len(B.BONES))], np.int64) & ~SHORTS_BITS


def fib_hemi(n):
	i = np.arange(n) + 0.5
	r = np.sqrt(i / n)
	ph = i * math.pi * (3 - math.sqrt(5))
	return np.stack([r * np.cos(ph), r * np.sin(ph), np.sqrt(1 - r * r)], 1)


HEMI = fib_hemi(RAYS)


def basis(n):
	a = np.array([1.0, 0, 0]) if abs(n[0]) < 0.9 else np.array([0, 1.0, 0])
	t = np.cross(n, a)
	t /= np.linalg.norm(t)
	return t, np.cross(n, t)


# (Which garment each point is in, of his own 0: see garments.py PART.)
THIGHS = 18
garb = B.face[:, 0] // 8


def shade_of(faces):
	"""Each point's share of the light kept (1: all), in these faces."""
	tris = B.tris[faces]
	P = B.P
	tree = BVHTree.FromPolygons([tuple(p) for p in P], [tuple(int(x) for x in t) for t in tris])
	# (His thighs as made for in his shorts are his own over again, a hair in
	# from them: his own points there are not shaded by them.)
	real = np.nonzero(garb[tris[:, 0]] != THIGHS)[0]
	own_tree = BVHTree.FromPolygons([tuple(p) for p in P], [tuple(int(x) for x in t) for t in tris[real]])
	# Each face its shorts', a face of his shorts; any other, the parts of
	# the piece that holds most of most of its corners. Each point of his
	# shorts, of them.
	kinds = [B.kind_name[f] for f in np.nonzero(faces)[0]]
	fbits = np.array(
		[SHORTS[kn[-1]] if kn.startswith("shorts") else bits_of_bone[t[1] if t[1] == t[2] else t[0]] for kn, t in zip(kinds, most[tris])],
		np.int64,
	)
	of = mask.copy()
	for kn, t in zip(kinds, tris):
		if kn.startswith("shorts"):
			of[t] |= SHORTS[kn[-1]]
	fn = np.cross(P[tris[:, 1]] - P[tris[:, 0]], P[tris[:, 2]] - P[tris[:, 0]])
	N = np.zeros_like(P)
	for k in range(3):
		np.add.at(N, tris[:, k], fn)
	ln = np.linalg.norm(N, axis=1)
	used = ln > 0
	N[used] /= ln[used, None]
	# (Out of him, whichever way round his faces go: his trunk's normals
	# point away from his spine - as gpu/men.ts has it.)
	if (N[:, :2] * P[:, :2]).sum() < 0:
		N = -N
	keep = np.ones(B.N)
	rs = np.random.RandomState(7)
	for i in np.nonzero(used)[0]:
		n = N[i]
		t, b = basis(n)
		a = rs.uniform(0, 2 * math.pi)
		ca, sa = math.cos(a), math.sin(a)
		t2, b2 = t * ca + b * sa, b * ca - t * sa
		dirs = HEMI[:, 0:1] * t2 + HEMI[:, 1:2] * b2 + HEMI[:, 2:3] * n
		org = Vector(P[i] + n * EPS)
		own = garb[i] != THIGHS
		cast = own_tree.ray_cast if own else tree.ray_cast
		mi = int(of[i])
		stopped = 0.0
		for d in dirs:
			hit = cast(org, Vector(d), REACH)
			if hit[0] is not None and (int(fbits[real[hit[2]] if own else hit[2]]) & mi):
				# (Less the further off: none at the reach.)
				stopped += 1 - hit[3] / REACH
		keep[i] = 1 - stopped / RAYS
	# Evened out a little over each point's neighbors (the rays' grain).
	for _ in range(SMOOTH):
		tot = keep.copy()
		cnt = np.ones(B.N)
		for a, b in ((0, 1), (1, 2), (2, 0)):
			np.add.at(tot, tris[:, a], keep[tris[:, b]])
			np.add.at(cnt, tris[:, a], 1)
			np.add.at(tot, tris[:, b], keep[tris[:, a]])
			np.add.at(cnt, tris[:, b], 1)
		keep = np.where(used, tot / cnt, 1.0)
	return keep, used


bare, used_b = shade_of(np.isin(B.wear, (0, 1, 5)))
worn, used_w = shade_of(np.isin(B.wear, (0, 2, 5)))
if (B.wear == 4).any():
	# (A T-shirt under his jersey, its own points: in his uniform with it.)
	tee, used_t = shade_of(np.isin(B.wear, (0, 2, 4)))
	worn = np.where(used_t & ~used_w, tee, worn)
	used_w |= used_t
out = np.stack([bare, worn], 1)
q = np.round(np.clip(out, 0, 1) * 255).astype(np.uint8)
data = open(OUT).read()
data = re.sub(r'\tshade:\s*"[^"]*",\n', "", data)
end = data.rindex("};")
b64 = base64.b64encode(np.ascontiguousarray(q).tobytes()).decode()
data = data[:end] + f'\tshade: "{b64}",\n' + data[end:]
if "shade.py" not in data[: data.index("export const")]:
	data = data.replace("Do not edit: bake it again.", "Its creases' shade by shade.py. Do not\n// edit: bake it again.", 1)
with open(OUT, "w") as o:
	o.write(data)
print(
	f"shade: {B.N} points; out of his uniform {used_b.sum()} points, mean kept {bare[used_b].mean():.3f}, under 0.7: {(bare[used_b] < 0.7).sum()};"
	f" in it {used_w.sum()} points, mean kept {worn[used_w].mean():.3f}, under 0.7: {(worn[used_w] < 0.7).sum()}",
	file=sys.stderr,
)
