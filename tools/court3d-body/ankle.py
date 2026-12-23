# A TOOL, not part of the game: his leg on down into his shoes, all round.
#
# Where the body's own shoes were taken off (shoes.py) his shin is left open
# at its bottom, its edge as ragged as the faces it was cut along: behind him
# up to 0.067 of his height off the floor, over the top of a low shoe (0.045
# at its lowest) and a mid one - a tear up the back of his sock. So every
# point of that edge is brought down to one height, well inside every shoe,
# as far in from his leg's outline there as it was. The same points and
# faces, each held as before.
#
#   python3 tools/court3d-body/ankle.py \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts
#
# (numpy. After nape.py, any number of times; after it, the coarser bodies
# again: node tools/court3d-body/lods.ts.)
import base64
import os
import re
import sys
from collections import Counter

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rest  # noqa: E402

OUT = sys.argv[1]
COURT = os.path.dirname(OUT)
B = rest.Body(OUT)
# (Heights: his leg's bottom; and what of its open edges is by his shoe.)
BOTTOM = 0.03
LOW = 0.12

local = B.local.copy()
was = []
for side in "RL":
	shin = B.tris[B.kind == B.KINDS.index("shin" + side)]
	edges = Counter(tuple(sorted(p)) for t in shin for p in ((t[0], t[1]), (t[1], t[2]), (t[2], t[0])))
	ring = sorted({p for e, n in edges.items() if n == 1 for p in e if B.P[p, 2] < LOW})
	assert len(ring) > 8, "his shin has no open bottom"
	was += [B.P[i, 2] for i in ring]
	for i in ring:
		p = B.P[i].copy()
		p[2] = min(p[2], BOTTOM)
		for j in range(B.start[i], B.start[i + 1]):
			local[j] = np.clip(np.round(B.local_of(B.bone[j], p) / B.STEP), -32767, 32767)
print(f"{len(was)} points at the bottom of his legs, {min(was):.4f} to {max(was):.4f} high: {BOTTOM} or under now")

data = open(OUT).read()
b64 = base64.b64encode(np.ascontiguousarray(local).tobytes()).decode()
data, k = re.subn(r'(\blocal:\s*)"[^"]*"', lambda m: f'{m.group(1)}"{b64}"', data, count=1)
assert k == 1
open(OUT, "w").write(data)


# The clothes made on his body (staffwear.py, streetwear.py body_sum): still so.
def body_sum(points, faces):
	h = 0
	for x in B.tris[:faces].reshape(-1):
		h = (h * 31 + (int(x) & 0xFFFF)) & 0xFFFFFFFF
	for x in local[: int(B.counts[:points].sum())].reshape(-1):
		h = (h * 31 + (int(x) & 0xFFFF)) & 0xFFFFFFFF
	return h


for other in ("staffMesh.data.ts", "streetMesh.data.ts"):
	path = os.path.join(COURT, other)
	text = open(path).read()
	m = re.search(r"body: \{ points: (\d+), faces: (\d+), sum: (\d+) \}", text)
	points, faces = int(m.group(1)), int(m.group(2))
	open(path, "w").write(text.replace(m.group(0), f"body: {{ points: {points}, faces: {faces}, sum: {body_sum(points, faces)} }}", 1))
