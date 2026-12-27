# A TOOL, not part of the game: a football player's uniform, made in Blender
# over the same body as every man on the court (tools/court3d-body), for
# court3d-body/staffwear.py to put on him (with gearwear.py saying what is
# in it) - as staff.py makes the officials' clothes.
#
#   pants  - from the waistband down over his knees, tight as they are worn,
#            the pads in them standing out: on his thighs, his knees, his
#            hips, his tailbone.
#   jersey - over his shoulder pads: their arch over each shoulder, a cup
#            down over the point of it, plates on his chest and his shoulder
#            blades; short sleeves that end on his upper arm, tucked into the
#            pants.
#
# Saved as an .npz (heights, his own frame: f forward, s his left, u up), as
# staff.py saves its own.
#
#   blender -b --factory-startup --python tools/court3d-football/gear.py -- \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts out_dir
import os
import sys

import bpy
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "court3d-body"))
import clothkit as ck  # noqa: E402
import cut  # noqa: E402
import rest  # noqa: E402
from clothkit import THS, hull2, hull_round, smax, smin, smooth01  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
DATA, OUT = argv[0], argv[1]
os.makedirs(OUT, exist_ok=True)
B = rest.Body(DATA)
J = B.J
HF = cut.H
G = float(os.environ.get("GRID", "0.0028"))
ONLY = [g for g in os.environ.get("ONLY", "").split(",") if g]
KIND = list(B.KINDS)

PELVIS_U = J["pelvis"][2]
BAND_U = PELVIS_U + (cut.CUT["waist"] + cut.CUT["band"]) / HF
TOP_U = cut.CUT["top"] / HF + PELVIS_U
HIP_U = J["hipR"][2]
# (What part each point is in: meshBody.ts GARB's numbers go on from the
# officials' and the coaches' 24 - 28, a player's street clothes' after
# them. These are a sport's own: see court3d/ownKit.ts.)
PART = {"jersey": 29, "pants": 30}


def kinds(*names):
	return ck.kinds_mask(B, set(names))


def axis(a, b):
	ax = J[b] - J[a]
	L = np.linalg.norm(ax)
	return J[a], ax / L, L


def along(X, a, b):
	"""How far along a limb each of X is (0 at a, 1 at b), how far from its
	axis, and how far forward of it and to his left."""
	h, ax, L = axis(a, b)
	d = X - h
	t = d @ ax
	off = d - np.outer(t, ax)
	return t / L, np.linalg.norm(off, axis=1), off


def ring(lo_u, hi_u):
	pts = np.unique(B.tris[kinds("torso")])
	P = B.P[pts]
	keep = (B.arm[pts] < 128) & (P[:, 2] >= lo_u) & (P[:, 2] <= hi_u)
	return hull_round(hull2(P[keep][:, :2]), THS)


def round_at(R, X):
	return np.interp(np.arctan2(X[:, 1], X[:, 0]), THS, R)


def far_from(names, X, near):
	"""Signed distance off these parts of him, where it is under `near`
	(else `near`): measured only close by, first on a coarse grid."""
	skin = ck.tree_of(B, kinds(*names))
	P = skin.P
	lo, hi = P.min(axis=0) - near, P.max(axis=0) + near
	d = np.full(len(X), near)
	on = ((X > lo) & (X < hi)).all(axis=1)
	# (Which cells have any of him within reach.)
	c = 0.012
	cell = np.floor((P - lo) / c).astype(int)
	dims = np.ceil((hi - lo) / c).astype(int) + 1
	has = np.zeros(dims, bool)
	has[tuple(cell.T)] = True
	reach = int(np.ceil(near / c)) + 1
	for ax in range(3):
		out = has.copy()
		for k in range(1, reach + 1):
			a = np.roll(has, k, ax)
			b = np.roll(has, -k, ax)
			out |= a | b
		has = out
	xc = np.clip(np.floor((X - lo) / c).astype(int), 0, dims - 1)
	on &= has[tuple(xc.T)]
	i = np.nonzero(on)[0]
	d[i] = np.minimum(near, ck.signed(skin, X[i]))
	return d


def pad(X, at, axes, size, high, edge=0.45):
	"""A pad under the cloth: how much it stands out (heights) at each of X -
	`high` over its middle, down to nothing at its edge: a rounded box round
	`at`, so far each way (axes: the two or three ways it is measured)."""
	d = X - np.asarray(at)
	r = np.zeros(len(X))
	for a, s in zip(axes, size):
		r += np.abs((d @ np.asarray(a)) / s) ** 3
	r = r ** (1 / 3)
	return high * smooth01(1.0, 1.0 - edge, r)


def solid(name, F, lo, shape, cut_f, faces, longest=None):
	V, T = ck.nets(F.reshape(shape).astype(np.float32), lo, shape, G)
	V, T = ck.clip(V, T, cut_f(V))
	V, T = ck.largest(V, T)
	ob = ck.make(name, V, T)
	ck.tidy(ob, faces, longest=longest)
	# (Its faces outward: Blender's own say for a cloth open at both ends
	# can be all of them inward.)
	V, T = ck.mesh_of(ob)
	a, b, c = V[T[:, 0]], V[T[:, 1]], V[T[:, 2]]
	if (np.cross(b - a, c - a) * (a - V.mean(axis=0))).sum() < 0:
		ob.data.flip_normals()
	return ob


# ---- pants -----------------------------------------------------------------------
# (So far off his skin, his waistband this much prouder; to this far down his
# shin - of the way from his knee to his ankle.)
P_EASE = 0.0032
P_BAND = 0.0028
P_HEM = 0.19
P_HEM_OFF = 0.0035
P_FACES = int(os.environ.get("P_FACES", "2300"))
X_F, X_S, X_U = np.eye(3)


def pants():
	hem_u = J["kneeR"][2] - 0.07
	lo, shape, X = ck.grid((-0.12, -0.17, hem_u - 0.01), (0.12, 0.17, BAND_U + 0.015), G)
	print("pants grid", shape, len(X), flush=True)
	d = far_from(["torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"], X, 0.03)
	ease = np.full(len(X), P_EASE)
	u = X[:, 2]
	r = np.hypot(X[:, 0], X[:, 1])
	for side, sg in (("R", -1), ("L", 1)):
		on = X[:, 1] * sg > 0
		a, _, off = along(X, "hip" + side, "knee" + side)
		h, ax, L = axis("hip" + side, "knee" + side)
		k = J["knee" + side]
		front = smooth01(0.0, 0.025, off[:, 0])
		# His thigh pad: a board on the front of his thigh, a little to its
		# outside.
		ease += on * front * pad(X, h + ax * L * 0.56 + X_S * sg * 0.008, (ax, X_S), (0.05, 0.03), 0.0052)
		# His knee pad.
		ease += on * front * pad(X, k + np.array([0, 0, 0.002]), (X_U, X_S), (0.036, 0.024), 0.0055)
		# His hip pad.
		ease += on * pad(X, (0.0, sg * 0.1, HIP_U + 0.035), (X_F, X_U), (0.028, 0.026), 0.0035)
	# (Its hems off his calves and the backs of his knees, which swell as he
	# bends them.)
	ease += P_HEM_OFF * smooth01(J["kneeR"][2] + 0.01, J["kneeR"][2] - 0.02, u)
	# His tailbone's.
	ease += (X[:, 0] < 0) * pad(X, (-0.06, 0, HIP_U + 0.045), (X_S, X_U), (0.02, 0.03), 0.0035)
	# (Across the hollow between his buttocks, as tight cloth goes: his seat
	# taken round, not into it.)
	F = d - ease
	Rw = round_at(ring(BAND_U - 0.008, BAND_U + 0.008), X) + P_EASE + P_BAND
	band = np.maximum(r - Rw, np.maximum(BAND_U - 0.02 - u, u - BAND_U - 0.01))
	F = smin(F, band, 0.006)
	F3 = F.reshape(shape)
	# (Drawn smooth: his muscles and his skin's own small hollows are not
	# in tight knit cloth over pads.)
	for _ in range(3):
		for ax_ in range(3):
			F3 = np.concatenate([np.take(F3, [0], ax_), F3, np.take(F3, [-1], ax_)], ax_)
			n = F3.shape[ax_]
			F3 = (np.take(F3, range(0, n - 2), ax_) + 2 * np.take(F3, range(1, n - 1), ax_) + np.take(F3, range(2, n), ax_)) / 4
	F = F3.reshape(-1)

	def cut_f(V):
		f = (BAND_U - V[:, 2]) * HF
		for side in "RL":
			a, _, _ = along(V, "knee" + side, "ankle" + side)
			_, _, L = axis("knee" + side, "ankle" + side)
			on = V[:, 1] < 0 if side == "R" else V[:, 1] >= 0
			f = np.where(on, np.minimum(f, (P_HEM - a) * L * HF), f)
		return f

	return solid("pants", F, lo, shape, cut_f, P_FACES)


# ---- the jersey over his pads --------------------------------------------------------
J_EASE = 0.0045
J_OFF = 0.0105
J_TUCK = 0.012
J_SLEEVE_TO = 0.5
J_FACES = int(os.environ.get("J_FACES", "2400"))
# (None of its edges longer: a long thin face bends badly, and what is printed
# on it with it.)
J_LONGEST = 0.021


def box(X, at, axes, half, rnd):
	"""How far outside a rounded box each of X is."""
	d = X - np.asarray(at)
	q = np.stack([np.abs(d @ np.asarray(a)) - (h - rnd) for a, h in zip(axes, half)], axis=1)
	return np.linalg.norm(np.maximum(q, 0), axis=1) + np.minimum(q.max(axis=1), 0) - rnd


def ell(X, at, axes, half):
	d = X - np.asarray(at)
	q = np.stack([(d @ np.asarray(a)) / h for a, h in zip(axes, half)], axis=1)
	k = np.linalg.norm(q, axis=1)
	return (k - 1) * min(half)


def shoulder_pads(X):
	"""His shoulder pads, as a solid: how far outside them each of X is."""
	F = np.full(len(X), 1.0)
	for sg in (-1, 1):
		sh = J["shoulderR"] * np.array([1, sg * -1, 1])
		# (The arch over his shoulder, from beside his neck to its point: a
		# plate that rises from his collarbone to clear it, level or a
		# little down going out.)
		out = np.array([0, sg * np.cos(0.24), -np.sin(0.24)])
		up = np.array([0, sg * np.sin(0.24), np.cos(0.24)])
		arch = box(X, (-0.004, sg * 0.088, 0.727), (X_F, out, up), (0.05, 0.047, 0.024), 0.022)
		# (The cup hung off its end, over the point of his shoulder, out and
		# down over the top of his arm.)
		dn = np.array([0, sg * np.sin(0.62), -np.cos(0.62)])
		ow = np.array([0, sg * np.cos(0.62), np.sin(0.62)])
		cup = ell(X, sh + np.array([-0.002, sg * 0.022, 0.006]), (X_F, ow, dn), (0.05, 0.031, 0.052))
		F = smin(F, smin(arch, cup, 0.022), 0.012)
		# (Its plate on his chest, and the one on his shoulder blade.)
		F = smin(F, box(X, (0.036, sg * 0.046, 0.672), (X_F, X_S, X_U), (0.03, 0.05, 0.045), 0.024), 0.03)
		F = smin(F, box(X, (-0.05, sg * 0.046, 0.675), (X_F, X_S, X_U), (0.03, 0.054, 0.048), 0.024), 0.03)
	return F


def sleeve_r(a):
	return np.interp(a, [0.0, 0.2, 0.35, 0.5, 0.7], [0.044, 0.0445, 0.041, 0.0355, 0.034])


# His collar, lying on his pads: how wide the hole for his neck is (each way
# out from its middle), where its middle is, and the V in front: its point's
# height, and how far up it is at the hole's sides.
NECK = dict(s=0.0595, f=0.053, at=-0.006, v=0.7225, rise=0.0295)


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
	return np.minimum(hole, v)


def jersey():
	hem = BAND_U - J_TUCK
	lo, shape, X = ck.grid((-0.14, -0.24, hem - 0.03), (0.14, 0.24, TOP_U + 0.05), G)
	print("jersey grid", shape, len(X), flush=True)
	d = far_from(["torso", "neck", "upperR", "upperL", "foreR", "foreL"], X, 0.05)
	r = np.hypot(X[:, 0], X[:, 1])
	u = X[:, 2]
	Rc = ck.chest_round(B, u, np.arctan2(X[:, 1], X[:, 0])) + J_EASE
	# (Close to him where it goes in under his waistband.)
	ease = 0.0015 + (J_EASE - 0.0015) * smooth01(BAND_U, BAND_U + 0.03, u)
	Rw = round_at(ring(BAND_U - 0.01, BAND_U + 0.01), X) + 0.001
	R = np.where(u < ck.HANG_TOP, ck.tucked(Rc, Rw, u, ck.HANG_TOP, BAND_U - 0.004), Rc)
	# (And held off him round his neck, by the pads it lies on there.)
	ease += J_OFF * (1 - smooth01(0.02, 0.06, neck_cut(X))) * smooth01(0.64, 0.68, u)
	body = d - ease
	F = smin(body, ck.hung(r, R, u), 0.006)
	pads = shoulder_pads(X)
	F = smin(F, pads - 0.002, 0.03)
	for side in "RL":
		a, rr, _ = along(X, "shoulder" + side, "elbow" + side)
		_, _, L = axis("shoulder" + side, "elbow" + side)
		S = np.maximum(rr - sleeve_r(np.minimum(a, 1)), np.maximum(0.1 - a, a - J_SLEEVE_TO - 0.12) * L)
		F = smin(F, S, 0.016)

	def cut_f(V):
		f = np.minimum(neck_cut(V), V[:, 2] - hem)
		for side in "RL":
			a, rr, _ = along(V, "shoulder" + side, "elbow" + side)
			_, _, L = axis("shoulder" + side, "elbow" + side)
			f = np.minimum(f, np.maximum((J_SLEEVE_TO - a) * L, rr - (sleeve_r(np.minimum(a, 1.0)) + 0.02)))
		return f * HF

	return solid("jersey", F, lo, shape, cut_f, J_FACES, longest=J_LONGEST)


bpy.ops.wm.read_factory_settings(use_empty=True)
MAKE = {"jersey": jersey, "pants": pants}
HELD_BY = {
	"pants": {"torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"},
	"jersey": {"torso", "neck", "upperR", "upperL"},
}


def kind_of(name, V, T):
	c = V[T].mean(axis=1)
	k = np.full(len(T), KIND.index("torso"))
	for side in "RL":
		if name == "pants":
			a, _, _ = along(c, "hip" + side, "knee" + side)
			on = (c[:, 1] < 0) if side == "R" else (c[:, 1] >= 0)
			k = np.where(on & (a > 0.12) & (c[:, 2] < HIP_U - 0.03), KIND.index("thigh" + side), k)
			k = np.where(on & (a > 1.0), KIND.index("shin" + side), k)
		else:
			a, rr, _ = along(c, "shoulder" + side, "elbow" + side)
			k = np.where((rr < 0.075) & (a > 0.15), KIND.index("upper" + side), k)
	return k if name == "pants" else ck.of_a_piece(T, k, KIND.index("torso"))


garments = {}
for name, make in MAKE.items():
	if ONLY and name not in ONLY:
		continue
	ob = make()
	V, T = ck.mesh_of(ob)
	kind = kind_of(name, V, T)
	bf, bc = ck.bound_round(B, V, T, kind, HELD_BY[name], KIND)
	dist = ck.edge_dist(V, T, lambda p: True)
	garments[name] = dict(V=V, T=T, kind=kind, part=np.full(len(V), PART[name]), dist=dist, bface=bf, bary=bc, made=V)
	print(name, "points", len(V), "faces", len(T), flush=True)
np.savez(
	os.path.join(OUT, "gear.npz"),
	names=np.array(list(garments)),
	**{f"{g}_{k}": v for g, d in garments.items() for k, v in d.items()},
)
print("saved", OUT)
