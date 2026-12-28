# A TOOL, not part of the game: what of gear.py's is put on a football
# player, told to court3d-body/staffwear.py (its spec) - which binds it to
# him, says what of him it hides, bakes the shade of its creases and writes
# src/ui/views/LiveGame/field3d/gridironMesh.data.ts:
#
#   blender -b --factory-startup --python tools/court3d-body/staffwear.py -- \
#     out/gear.npz src/ui/views/LiveGame/court3d/bodyMesh.data.ts \
#     src/ui/views/LiveGame/field3d/gridironMesh.data.ts \
#     tools/court3d-football/gearwear.py
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from collar import neck_cut  # noqa: E402

GARMENTS = ["pants", "jersey"]
OUTFITS = {"gridiron": ["pants", "jersey"]}
LEGS = "pants"
TUCKED = "jersey"
UNDER = {
	"pants": {"torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"},
	"jersey": {"torso", "upperR", "upperL"},
}
UNDER_IN = 0.004
NAME = "GRIDIRON_DATA"
SAYS = (
	"// A FOOTBALL PLAYER'S UNIFORM, BAKED by tools/court3d-body/staffwear.py -\n"
	"// made in Blender by tools/court3d-football/gear.py, on the players' body as\n"
	"// baked (bodyMesh.data.ts: its points and faces so many, as `body` has\n"
	"// them). Do not edit: bake it again.\n"
)


def smooth(a, b, x):
	t = np.clip((x - a) / (b - a), 0, 1)
	return t * t * (3 - 2 * t)


# HIS PADS ARE HARD: one shell over his chest, his shoulder blades and out to
# the points of his shoulders. All of it goes as his chest does, but the cups
# over the points of his shoulders, which give with them - so far out from
# his middle none of it, and all of it (heights) - and his sleeves, which go
# with his arms, all of them so far down (of the way to his elbow). What is
# under his pads, his shirt, as his trunk holds it; and round his neck it lies
# on him, as his skin goes there - less and less of that, so far from its edge.
# Under his arm, from so far round it to all the way (the share of the way
# straight down), it is his skin's too, down his side: his arm straight up, the
# shirt goes up with it, not a flap torn off his ribs. The edge of his sleeve
# goes as one ring round his arm (from so far down it).
CUP_OUT = (0.088, 0.15)
CUP_MOST = 0.7
SLEEVE = (-0.02, 0.32)
SLEEVE_ROUND = (0.085, 0.055)
UNDER_ARM = (0.1, 0.7)
CUFF = (0.38, 0.5)
SEAM = (0.13, 0.09)
SEAM_EVEN = 6
PLATE_FOOT = (0.6, 0.66)
NECK_SKIN = (0.012, 0.06)
EVEN = (30, 0.5)


def hold(name, Z, W, B):
	if name != "jersey":
		return None
	V, T = Z["jersey_made"], Z["jersey_T"]
	BI = {n: i for i, n in enumerate(B.BONES)}
	skin = own = W
	trunk = [i for n, i in BI.items() if n == "pelvis" or n == "chest" or n.startswith("spine")]
	W = np.where(np.isin(np.arange(W.shape[1]), trunk), W, 0) + 1e-9 * (np.arange(W.shape[1]) == BI["chest"])
	e = np.concatenate([T[:, [0, 1]], T[:, [1, 2]], T[:, [2, 0]]])
	e = np.unique(np.sort(e, axis=1), axis=0)
	many = np.maximum(1, np.bincount(e.ravel(), minlength=len(V))).astype(float)

	def evened(W, times=EVEN[0]):
		for _ in range(times):
			mean = np.zeros_like(W)
			np.add.at(mean, e[:, 0], W[e[:, 1]])
			np.add.at(mean, e[:, 1], W[e[:, 0]])
			W = W + EVEN[1] * (mean / many[:, None] - W)
		return W / W.sum(axis=1, keepdims=True)

	W, skin = evened(W), evened(skin)
	plate = smooth(*PLATE_FOOT, V[:, 2])[:, None]
	W = W * (1 - plate) + plate * (np.arange(W.shape[1]) == BI["chest"])
	for side, sg in (("R", -1), ("L", 1)):
		h, elbow = B.J["shoulder" + side], B.J["elbow" + side]
		ax = elbow - h
		a = (V - h) @ ax / (ax @ ax)
		rr = np.linalg.norm(V - h - np.outer(a, ax), axis=1)
		on = V[:, 1] * sg > 0
		arm = on * smooth(*SLEEVE, a) * smooth(*SLEEVE_ROUND, rr)
		cup = on * (1 - arm) * CUP_MOST * smooth(*CUP_OUT, V[:, 1] * sg) * smooth(0.62, 0.67, V[:, 2])
		W = W * (1 - arm - cup)[:, None]
		W[:, BI["upper" + side]] += arm
		W[:, BI["shoulder" + side]] += cup
		# (Under his arm, his shirt on him: as his own skin there goes.)
		off = V - h - np.outer(a, ax)
		n = np.array([0, -sg, -1]) / np.sqrt(2)
		cuff = smooth(*CUFF, a) * smooth(*SLEEVE_ROUND, rr)
		under = on * (1 - cuff) * smooth(*UNDER_ARM, off @ n / np.maximum(rr, 1e-6))
		W = W + under[:, None] * (own - W)
		# (And all of it round there evened out, the edge of his sleeve one ring.)
		round_ = on * (1 - cuff) * smooth(*SEAM, rr)
		W = W + round_[:, None] * (evened(W, SEAM_EVEN) - W)
	near = 1 - smooth(*NECK_SKIN, neck_off(V))
	return W + near[:, None] * (skin - W)


def neck_off(V):
	"""How far each point is from his jersey's neck, over it."""
	return np.maximum(0, neck_cut(V))


def mark(name, Z, B):
	"""For the paint: on his pants, how far under their top (his belt); on
	his jersey, how far from the edge of its neck (its collar) - heights."""
	M = Z[name + "_made"]
	if name == "pants":
		return np.maximum(0, M[:, 2].max() - M[:, 2])
	return np.minimum(0.3, neck_off(M))
