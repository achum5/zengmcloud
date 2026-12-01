# A TOOL, not part of the game: where the game paints his jersey on him (see
# sculptGl.ts torsoAt, sculpt.ts cut - a man drawn from the mesh), for a
# point of him at rest: how far inside the jersey's cut it is (feet; below
# 0 his skin shows), and his frame there.
import numpy as np

# The body the mesh is made from (meshMasses.test.ts, MESH_BUILD).
H = 6.5
TORSO = 1.755
DEPTH = 0.68200761079299
SW = 0.6623343143278078
THIGH_R = 0.30821497795452435
CUT = dict(
	waist=TORSO * 0.2,
	band=H * 0.016,
	strap=SW * 0.69,
	side=SW * 1.14,
	top=TORSO + DEPTH * 0.4,
	pit=TORSO - H * 0.085,
	neckIn=SW * 0.515,
	vAt=H * 0.068,
	backAt=H * 0.036,
	trim=H * 0.0085,
)


def usf(P, J):
	"""(up the spine from his pelvis, his left, forward) in feet."""
	r = (P - J["pelvis"]) * H
	return r[..., 2], r[..., 1], r[..., 0]


def edge(U, S, F, c=CUT):
	"""How far inside his jersey's neck and armholes (feet)."""
	aS = np.abs(S)
	wN = np.minimum(1.0, aS / c["neckIn"])
	front = F >= 0
	neckDrop = np.where(front, c["vAt"] * (1 - wN), c["backAt"] * (1 - wN * wN))
	slope = np.where(front, c["vAt"] / c["neckIn"], 2 * c["backAt"] * wN / c["neckIn"])
	below = (c["top"] - neckDrop - U) / np.sqrt(1 + slope * slope)
	dNeck = np.where(aS >= c["neckIn"], np.maximum(aS - c["neckIn"], below), np.where(below > 0, below, np.maximum(below, aS - c["neckIn"])))
	sx = np.minimum(aS, c["side"])
	uy = np.minimum(U, c["top"])
	ea = c["side"] - c["strap"]
	eb = c["top"] - c["pit"]
	gx = (sx - c["side"]) / ea
	gy = (uy - c["top"]) / eb
	g = gx * gx + gy * gy - 1
	gl = 2 * np.sqrt((gx / ea) ** 2 + (gy / eb) ** 2)
	dArm = g / np.where(gl == 0, 1, gl)
	return np.minimum(dArm, dNeck)
