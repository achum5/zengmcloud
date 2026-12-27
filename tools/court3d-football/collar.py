"""THE NECK OF A FOOTBALL JERSEY, as it is cut (gear.py), held (gearwear.py)
and painted (src/ui/views/LiveGame/field3d/gridironKit.ts NECK: the same
numbers)."""

import numpy as np

# His collar, lying on his pads: how wide the hole for his neck is (each way
# out from its middle), where its middle is, and the V in front: its point's
# height, and how far up it is at the hole's sides. (And nowhere up his neck
# past here: at the back of it, and at its sides.)
NECK = dict(s=0.0595, f=0.053, at=-0.006, v=0.7225, rise=0.0295, back=0.739, side=0.768)


def neck_cut(X):
	"""How far outside his neck's hole each of X is (heights; below 0, in
	it)."""
	f, s, u = X[:, 0] - NECK["at"], np.abs(X[:, 1]), X[:, 2]
	hole = (np.hypot(s / NECK["s"], f / NECK["f"]) - 1) * 0.057
	hole = np.where(u > 0.66, hole, 1.0)
	wide = np.minimum(1, s / NECK["s"])
	line = NECK["v"] + NECK["rise"] * wide**1.35
	slope = NECK["rise"] / NECK["s"] * 1.2
	v = np.where((f > 0) & (s < NECK["s"]), (line - u) / np.sqrt(1 + slope * slope), 1.0)
	top = NECK["back"] + (NECK["side"] - NECK["back"]) * wide**2
	top = np.where(f > 0, NECK["side"], top)
	# (Round his neck, that: not over his pads.)
	top = top + np.maximum(0, np.hypot(s / NECK["s"], f / NECK["f"]) - 1.1) * 0.25
	return np.minimum(np.minimum(hole, v), top - u)
