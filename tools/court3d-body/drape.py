# A TOOL, not part of the game: how far each point of the players' shorts
# (garments.py) stands off his thigh as he stands - the fourth number of
# its Mesh.face (heights x 100000) - for the shorts' legs to lie on the top
# of his thighs as he sits, as cloth does (see meshBody.ts DRAPE), not
# stand off them as they hang when he stands, open in front.
#
# In place, all else of the body kept as it is (after garments.py; shoes.py
# and hand.py keep it):
#
#   python3 tools/court3d-body/drape.py src/ui/views/LiveGame/court3d/bodyMesh.data.ts
import base64
import os
import re
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rest  # noqa: E402

OUT = sys.argv[1]
B = rest.Body(OUT)
# (Which garment a point is in: see garments.py PART.)
SHORTS = 17
# (What of him it stands off: his thighs - their own faces, not his
# uniform's: those the body has its own shorts painted on, up top, too.)
OWN = (0, 1, 5)
legs = [B.KINDS.index(k) for k in ("thighR", "thighL", "shortsR", "shortsL")]
skin = np.isin(B.kind, legs) & np.isin(B.wear, OWN)
A, Bv, C = (B.P[B.tris[skin][:, k]] for k in range(3))


def nearest(p):
	"""How far p is from the nearest of those faces (heights)."""
	ab, ac, ap = Bv - A, C - A, p - A
	d1, d2 = (ab * ap).sum(1), (ac * ap).sum(1)
	bp = p - Bv
	d3, d4 = (ab * bp).sum(1), (ac * bp).sum(1)
	cp = p - C
	d5, d6 = (ab * cp).sum(1), (ac * cp).sum(1)
	va = d3 * d6 - d5 * d4
	vb = d5 * d2 - d1 * d6
	vc = d1 * d4 - d3 * d2
	den = np.where(np.abs(va + vb + vc) < 1e-18, 1e-18, va + vb + vc)
	v = vb / den
	w = vc / den
	# (Inside the face, then clamped to its edges and corners where not.)
	q = A + ab * v[:, None] + ac * w[:, None]
	out = (v < 0) | (w < 0) | (v + w > 1)
	if out.any():
		best = np.full(len(A), np.inf)
		near = np.zeros_like(A)
		for P0, P1 in ((A, Bv), (Bv, C), (C, A)):
			e = P1 - P0
			t = np.clip(((p - P0) * e).sum(1) / np.maximum((e * e).sum(1), 1e-18), 0, 1)
			x = P0 + e * t[:, None]
			dd = ((p - x) ** 2).sum(1)
			better = dd < best
			best = np.where(better, dd, best)
			near[better] = x[better]
		q = np.where(out[:, None], near, q)
	return np.sqrt(((p - q) ** 2).sum(1)).min()


face = B.face.copy()
shorts = np.where((face[:, 1] == 0) & (face[:, 0] == SHORTS * 8))[0]
for i in shorts:
	face[i, 3] = int(min(32767, round(nearest(B.P[i]) * 1e5)))
d = face[shorts, 3] / 1e5
print(
	f"drape: {len(shorts)} points of his shorts off his thighs, median {np.median(d):.4f}, 90% {np.percentile(d, 90):.4f} of his height",
	file=sys.stderr,
)
data = open(OUT).read()
b64 = base64.b64encode(np.ascontiguousarray(face.astype(np.int16)).tobytes()).decode()
data, k = re.subn(r'(face:\s*)"[^"]*"', lambda m: m.group(1) + '"' + b64 + '"', data, count=1)
assert k == 1, "no face field"
open(OUT, "w").write(data)
