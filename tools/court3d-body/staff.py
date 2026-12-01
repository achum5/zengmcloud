# A TOOL, not part of the game: what the officials and the coaches wear,
# made in Blender as cloth of its own over the body as baked (bake.py,
# shoes.py, garments.py), for staffwear.py to put on them - as clothes.py
# makes the players' uniform (see clothkit.py for how a garment is made).
#
#   trousers   - an official's and a coach's: from the waist, straight down
#                each leg to his shoes, the hem resting on them.
#   refShirt   - an official's: short raglan sleeves, a V at the neck,
#                tucked into his trousers.
#   jacket     - a coach's suit jacket: long sleeves, open down the front
#                to its button at his waist and cut away below it, down over
#                his seat.
#   quarterZip - a coach's pullover: long sleeves gathered at his wrists, a
#                collar standing round his neck open in a V at its zip, its
#                hem banded at his hips.
#   collar     - the shirt collar round his neck under a jacket.
#
# Saved as an .npz (heights, his own frame: f forward, s his left, u up):
# each garment's points and faces, what each face is (the body's kinds),
# which part of it each point is (meshBody.ts GARB), how far from its open
# edges, the point of his skin under each (for its weights: see
# staffwear.py) and where each was as made, before it hung (where its print
# is).
#
#   blender -b --factory-startup --python tools/court3d-body/staff.py -- \
#     src/ui/views/LiveGame/court3d/bodyMesh.data.ts out_dir
import os
import sys

import bpy
import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import clothkit as ck  # noqa: E402
import cut  # noqa: E402
import rest  # noqa: E402
from clothkit import smax, smin, smooth01  # noqa: E402

argv = sys.argv[sys.argv.index("--") + 1 :]
DATA, OUT = argv[0], argv[1]
os.makedirs(OUT, exist_ok=True)
B = rest.Body(DATA)
J = B.J
HF = cut.H
# The grid the solids are taken off (heights).
G = float(os.environ.get("GRID", "0.0028"))
SIM = os.environ.get("SIM", "1") == "1"
FRAMES = int(os.environ.get("FRAMES", "48"))
ONLY = [g for g in os.environ.get("ONLY", "").split(",") if g]

# ---- heights up him (his height 1) -------------------------------------------
PELVIS_U = J["pelvis"][2]
WAIST_U = PELVIS_U + cut.CUT["waist"] / HF
BAND_U = WAIST_U + cut.CUT["band"] / HF
TOP_U = cut.CUT["top"] / HF + PELVIS_U
HIP_U = J["hipR"][2]
THIGH_R = cut.THIGH_R / HF
KIND = list(B.KINDS)

# What part of each garment each point is (see meshBody.ts GARB): what the
# game paints it as.
PART = {"trousers": 24, "refShirt": 25, "jacket": 26, "quarterZip": 27, "collar": 28}


def kinds(*names):
	return ck.kinds_mask(B, set(names))


def hull2(P):
	"""The convex hull of points in a plane, counterclockwise."""
	P = sorted(map(tuple, P))

	def half(pts):
		h = []
		for p in pts:
			while len(h) >= 2 and (h[-1][0] - h[-2][0]) * (p[1] - h[-2][1]) - (h[-1][1] - h[-2][1]) * (p[0] - h[-2][0]) <= 0:
				h.pop()
			h.append(p)
		return h

	lo, hi = half(P), half(P[::-1])
	return np.array(lo[:-1] + hi[:-1])


def hull_round(H2, th):
	"""How far from his spine the hull is, each way th."""
	d = np.stack([np.cos(th), np.sin(th)], axis=1)
	best = np.full(len(th), 0.0)
	for k in range(len(H2)):
		a, b = H2[k], H2[(k + 1) % len(H2)]
		e = b - a
		den = d[:, 0] * (-e[1]) - d[:, 1] * (-e[0])
		ok = np.abs(den) > 1e-12
		den = np.where(ok, den, 1)
		t = (a[0] * (-e[1]) - a[1] * (-e[0])) / den
		s = (d[:, 0] * a[1] - d[:, 1] * a[0]) / den
		hit = ok & (s >= -1e-9) & (s <= 1 + 1e-9) & (t > 0)
		best = np.where(hit, np.maximum(best, t), best)
	return best


THS = np.linspace(-np.pi, np.pi, 721)


def ring(lo_u, hi_u):
	"""His trunk (not his arms) between these heights, as a hull round his
	spine: how far out it is each way (THS)."""
	pts = np.unique(B.tris[kinds("torso")])
	P = B.P[pts]
	keep = (B.arm[pts] < 128) & (P[:, 2] >= lo_u) & (P[:, 2] <= hi_u)
	return hull_round(hull2(P[keep][:, :2]), THS)


def round_at(R, X):
	"""A ring's radius (THS) at the angle of each of X round his spine."""
	return np.interp(np.arctan2(X[:, 1], X[:, 0]), THS, R)


def axis(a, b):
	"""A limb's axis: from a to b, and how long."""
	ax = J[b] - J[a]
	L = np.linalg.norm(ax)
	return J[a], ax / L, L


def along(X, a, b):
	"""How far along a limb each of X is (0 at a, 1 at b) and how far from
	its axis."""
	h, ax, L = axis(a, b)
	d = X - h
	t = d @ ax
	return t / L, np.linalg.norm(d - np.outer(t, ax), axis=1)


def neck_cut(X, neck_in, v_at, back_at):
	"""How far inside a neckline each of X is (heights; below 0, out of it):
	a V in front this deep at its middle, scooped at the back, this wide
	(see cut.py edge, its neck)."""
	U, S, F = cut.usf(X, J)
	top = cut.CUT["top"]
	aS = np.abs(S)
	wN = np.minimum(1.0, aS / neck_in)
	front = F >= 0
	drop = np.where(front, v_at * (1 - wN), back_at * (1 - wN * wN))
	slope = np.where(front, v_at / neck_in, 2 * back_at * wN / neck_in)
	below = (top - drop - U) / np.sqrt(1 + slope * slope)
	d = np.where(aS >= neck_in, np.maximum(aS - neck_in, below), np.where(below > 0, below, np.maximum(below, aS - neck_in)))
	return d / HF


def solid(name, F, lo, shape, cut_f, faces):
	"""The skin of a solid (F, on a grid) cut where cut_f(points) < 0,
	tidied to so many faces, into Blender."""
	V, T = ck.nets(F.reshape(shape).astype(np.float32), lo, shape, G)
	V, T = ck.clip(V, T, cut_f(V))
	V, T = ck.largest(V, T)
	ob = ck.make(name, V, T)
	ck.tidy(ob, faces)
	return ob


# ---- the body, for the cloth to hang on ------------------------------------------
# (As he is in them: the body's own shorts off - his thighs under them, as
# round as a thigh is, in their place (see clothes.py thighs).)
THIGH_RINGS = 14
THIGH_ROUND = 18


def thigh_r(a):
	a = np.clip(a, 0, 1)
	return THIGH_R * (0.98 - 0.24 * a**1.3 - 0.1 * smooth01(0.83, 0.89, a))


def thigh_tubes():
	V, T = [], []
	for side in "RL":
		hip, ax, L = axis("hip" + side, "knee" + side)
		f = np.array([1.0, 0, 0]) - ax * ax[0]
		f /= np.linalg.norm(f)
		s_ = np.cross(ax, f)
		first = len(V)
		for i in range(THIGH_RINGS):
			a = 0.9 * i / (THIGH_RINGS - 1)
			for k in range(THIGH_ROUND):
				t = 2 * np.pi * k / THIGH_ROUND
				V.append(hip + ax * a * L + (f * np.cos(t) + s_ * np.sin(t)) * thigh_r(a))
		for i in range(THIGH_RINGS - 1):
			for k in range(THIGH_ROUND):
				a = first + i * THIGH_ROUND + k
				b = first + i * THIGH_ROUND + (k + 1) % THIGH_ROUND
				T += [(a, b, b + THIGH_ROUND), (a, b + THIGH_ROUND, a + THIGH_ROUND)]
	return np.array(V), np.array(T)


def body_colliders():
	low = (B.P[B.tris][:, :, 2].max(axis=1) < BAND_U - 0.01) & kinds("torso")
	keep = np.isin(B.wear, ck.BODY_WEAR) & ~kinds("shortsR", "shortsL") & ~low
	ck.collider("body", B.P, B.tris[keep])
	ck.collider("thighs", *thigh_tubes())


# ---- trousers ----------------------------------------------------------------------
# (From the top of his waistband round his waist, this much off him, the
# band this much prouder; a seat from round both his thighs at his crotch
# up to it; a leg round each, straight down from his hip to his ankle -
# this far round at his hip, his knee, his ankle (along the way down) -
# cut square to his shin where it rests on his shoe.)
T_EASE = 0.0045
T_BAND = 0.0035
T_CROTCH = 0.034
T_LEG = ([0.0, 0.25, 0.51, 0.9, 1.1], [0.057, 0.052, 0.046, 0.043, 0.043])
T_HEM = 0.9
T_FACES = int(os.environ.get("T_FACES", "2600"))


def trousers():
	hem_u = J["ankleR"][2]
	lo, shape, X = ck.grid((-0.13, -0.25, hem_u - 0.02), (0.13, 0.25, BAND_U + 0.02), G)
	print("trousers grid", shape, len(X), flush=True)
	r = np.hypot(X[:, 0], X[:, 1])
	u = X[:, 2]
	crotch_u = HIP_U - T_CROTCH
	legs = np.concatenate([
		np.stack([J["hip" + sd][0] + THIGH_R * 1.1 * np.cos(t), J["hip" + sd][1] + THIGH_R * 1.1 * np.sin(t)], axis=1)
		for sd in "RL"
		for t in [np.linspace(0, 2 * np.pi, 48, endpoint=False)]
	])
	Rc = round_at(hull_round(hull2(legs), THS), X)
	Rw = round_at(ring(BAND_U - 0.008, BAND_U + 0.008), X) + T_EASE
	t = smooth01(crotch_u, BAND_U + 0.01, u) ** 1.4
	proud = T_BAND * smooth01(BAND_U - 0.03, BAND_U - 0.014, u)
	F = np.maximum(r - (Rc + (Rw - Rc) * t + proud), crotch_u - 0.02 - u)
	for side in "RL":
		a, rr = along(X, "hip" + side, "ankle" + side)
		_, _, L = axis("hip" + side, "ankle" + side)
		R = np.interp(a, *T_LEG)
		leg = np.maximum(rr - R, np.maximum(-0.1 - a, a - 1.05) * L)
		F = smin(F, leg, 0.02)

	def cut_f(V):
		f = (BAND_U - V[:, 2]) * HF
		for side in "RL":
			a, _ = along(V, "hip" + side, "ankle" + side)
			_, _, L = axis("hip" + side, "ankle" + side)
			on = V[:, 1] < 0 if side == "R" else V[:, 1] >= 0
			f = np.where(on, np.minimum(f, (T_HEM - a) * L * HF), f)
		return f

	return solid("trousers", F, lo, shape, cut_f, T_FACES)


# ---- shirts and jackets: his trunk -------------------------------------------------
# (His trunk let out this much; hanging straight down from his chest and
# his shoulder blades - round him as they are, across the hollows between
# them - narrowing a little toward his waist, and from there gathered in to
# `gather` at `to` (his waistband, tucked) or hanging on down to `to` as
# round as his hips (`seat`: a jacket over his seat).)
CHEST = (0.585, 0.665)
HANG_TOP = 0.635
# (A jacket or a pullover over his trousers' waistband: this far off it.)
OVER_BAND = 0.006


def trunk_solid(X, ease, taper, to, gather=None, seat=0.0):
	# (His arms whole down to his wrists - an arm cut off at the elbow is
	# open there, and the way out of it was taken for in - and nothing of
	# him past his wrists.)
	tree = ck.tree_of(B, kinds("torso", "neck", "upperR", "upperL", "foreR", "foreL"))
	d = ck.signed(tree, X)
	for side in "RL":
		a2, _ = along(X, "elbow" + side, "wrist" + side)
		_, _, L2 = axis("elbow" + side, "wrist" + side)
		d = np.maximum(d, (a2 - 0.97) * L2)
	body = d - ease
	r = np.hypot(X[:, 0], X[:, 1])
	u = X[:, 2]
	Rc = round_at(ring(*CHEST), X) + ease
	down = np.clip((HANG_TOP - u) / (HANG_TOP - to), 0, 1)
	R = Rc * (1 - taper * down)
	if gather is not None:
		Rw = round_at(ring(BAND_U - 0.01, BAND_U + 0.01), X) + ease
		R = Rw + (R - Rw) * smooth01(BAND_U - 0.004, gather, u)
	if seat:
		# (Out over his hips and seat - the trousers' seat, let out - and
		# over their waistband.)
		Rh = round_at(ring(HIP_U - 0.01, HIP_U + 0.03), X) + seat
		Rb = round_at(ring(BAND_U - 0.008, BAND_U + 0.008), X) + T_EASE + T_BAND + OVER_BAND
		# (Let out to them gradually, from well above: no ledge at his waist.)
		out = np.maximum(Rh * smooth01(WAIST_U + 0.05, WAIST_U - 0.04, u), Rb * smooth01(BAND_U + 0.08, BAND_U, u))
		R = smax(R, out, 0.01)
	hang = smax(r - R, u - HANG_TOP, 0.012)
	return smin(body, hang, 0.006)


# (A sleeve begins this far down his arm: above it, his trunk let out is the
# shirt over his shoulder.)
SLEEVE_FROM = 0.12


def sleeve(X, side, R_at, a_to, upper_only):
	"""A sleeve round his arm: from inside his shoulder down past `a_to` of
	the way from his shoulder to his elbow (or, if not upper_only, to his
	wrist: 1 his elbow, 2 his wrist), this far round (R_at(a))."""
	a1, r1 = along(X, "shoulder" + side, "elbow" + side)
	_, _, L1 = axis("shoulder" + side, "elbow" + side)
	F = np.maximum(r1 - R_at(np.minimum(a1, 1.0)), np.maximum(SLEEVE_FROM - a1, a1 - (min(a_to, 1.0) + 0.12)) * L1)
	if not upper_only:
		a2, r2 = along(X, "elbow" + side, "wrist" + side)
		_, _, L2 = axis("elbow" + side, "wrist" + side)
		lower = np.maximum(r2 - R_at(1 + np.clip(a2, 0, None)), np.maximum(-0.1 - a2, a2 - (a_to - 1 + 0.12)) * L2)
		F = smin(F, lower, 0.01)
	return F


def sleeve_cut(V, side, R_at, a_to):
	"""How far up a sleeve from its hem each of V is (heights; below 0, past
	it) - only round the arm: his side under it is no part of it."""
	if a_to <= 1:
		a, rr = along(V, "shoulder" + side, "elbow" + side)
		_, _, L = axis("shoulder" + side, "elbow" + side)
		return np.maximum((a_to - a) * L, rr - (R_at(np.minimum(a, 1.0)) + 0.02))
	a, rr = along(V, "elbow" + side, "wrist" + side)
	_, _, L = axis("elbow" + side, "wrist" + side)
	return np.maximum((a_to - 1 - a) * L, rr - (R_at(1 + np.clip(a, 0, None)) + 0.02))


# ---- an official's shirt ---------------------------------------------------------
REF_EASE = 0.0038
REF_TAPER = 0.03
REF_TUCK = 0.008
REF_SLEEVE_TO = 0.5
REF_FACES = int(os.environ.get("REF_FACES", "2600"))


def ref_sleeve_r(a):
	return np.interp(a, [0.0, 0.15, 0.3, 0.5, 0.7], [0.038, 0.04, 0.043, 0.044, 0.044])


def ref_shirt():
	hem = BAND_U - REF_TUCK
	lo, shape, X = ck.grid((-0.17, -0.235, hem - 0.03), (0.17, 0.235, TOP_U + 0.03), G)
	print("refShirt grid", shape, len(X), flush=True)
	F = trunk_solid(X, REF_EASE, REF_TAPER, BAND_U + 0.024, gather=BAND_U + 0.024)
	for side in "RL":
		F = smin(F, sleeve(X, side, ref_sleeve_r, REF_SLEEVE_TO, True), 0.02)

	def cut_f(V):
		f = np.minimum(neck_cut(V, cut.SW * 0.42, HF * 0.05, HF * 0.022), V[:, 2] - hem)
		for side in "RL":
			f = np.minimum(f, sleeve_cut(V, side, ref_sleeve_r, REF_SLEEVE_TO))
		return f * HF

	return solid("refShirt", F, lo, shape, cut_f, REF_FACES)


# ---- a coach's suit jacket ---------------------------------------------------------
# (Over his shirt, so far off him; down over his seat to its hem, as round
# as his hips let out there; long sleeves down to his wrist bone, a little
# of his shirt's cuff showing. Open down the front from his collar to its
# button at his waist - his shirt and tie in the V - and cut away below it,
# the fronts parting down to the hem. Its collar stands up the back of his
# neck.)
JK_EASE = 0.0075
JK_TAPER = 0.025
JK_SEAT = 0.012
JK_HEM = 0.392
JK_BUTTON = WAIST_U + 0.028
JK_OPEN = (0.043, 0.004, 0.04)
JK_SLEEVE_TO = 1.86
JK_FACES = int(os.environ.get("JK_FACES", "3200"))


def jk_sleeve_r(a):
	return np.interp(a, [0.0, 0.15, 0.4, 1.0, 1.5, 2.0], [0.039, 0.04, 0.04, 0.036, 0.031, 0.029])


def front_open(V, button, top_w, button_w, hem_w, hem_u, top_u):
	"""How far out of a front opening each of V is (heights; below 0, in
	it): a V from top_w either side at top_u down to button_w at the
	button, then parting again to hem_w at the hem. Only in front of him."""
	u = V[:, 2]
	above = button_w + (top_w - button_w) * np.clip((u - button) / (top_u - button), 0, 1)
	below = button_w + (hem_w - button_w) * smooth01(button, hem_u, u)
	w = np.where(u >= button, above, below)
	return np.where(V[:, 0] > 0.0, np.abs(V[:, 1]) - w, 1.0)


def jacket():
	lo, shape, X = ck.grid((-0.17, -0.335, JK_HEM - 0.03), (0.17, 0.335, TOP_U + 0.035), G)
	print("jacket grid", shape, len(X), flush=True)
	F = trunk_solid(X, JK_EASE, JK_TAPER, JK_HEM, seat=JK_SEAT)
	for side in "RL":
		F = smin(F, sleeve(X, side, jk_sleeve_r, JK_SLEEVE_TO, False), 0.02)

	def cut_f(V):
		f = np.minimum(neck_cut(V, cut.SW * 0.46, 0.0, HF * 0.006), V[:, 2] - JK_HEM)
		f = np.minimum(f, front_open(V, JK_BUTTON, *JK_OPEN, JK_HEM, TOP_U - 0.015))
		for side in "RL":
			f = np.minimum(f, sleeve_cut(V, side, jk_sleeve_r, JK_SLEEVE_TO))
		return f * HF

	return solid("jacket", F, lo, shape, cut_f, JK_FACES)


# ---- his shirt collar, under a jacket -------------------------------------------
# (Round the base of his neck, standing a little proud of the jacket's
# collar behind; open in front at his tie's knot.)
CO_R = 0.0045
CO_U = (TOP_U - 0.045, TOP_U + 0.012)
CO_FACES = int(os.environ.get("CO_FACES", "300"))
CO_REACH = 0.056


def collar():
	lo, shape, X = ck.grid((-0.08, -0.08, CO_U[0] - 0.02), (0.08, 0.08, CO_U[1] + 0.02), G * 0.6)
	tree = ck.tree_of(B, kinds("neck", "torso"))
	F = ck.signed(tree, X) - CO_R

	def cut_f(V):
		u = V[:, 2]
		# (Lower in front, down to the knot.)
		front = smooth01(0.0, 0.04, V[:, 0])
		top = CO_U[1] - 0.018 * front
		f = np.minimum(u - (CO_U[0] + 0.01 * (1 - front)), top - u)
		# (Round his neck only, not out over his shoulders.)
		nb, nh = J["chest"], J["head"]
		ax = (nh - nb) / np.linalg.norm(nh - nb)
		d = V - nb
		rr = np.linalg.norm(d - np.outer(d @ ax, ax), axis=1)
		f = np.minimum(f, CO_REACH - rr)
		return np.minimum(f, np.where(V[:, 0] > 0, np.abs(V[:, 1]) - 0.008 * front, 1.0)) * HF

	V, T = ck.nets(F.reshape(shape).astype(np.float32), lo, shape, G * 0.6)
	V, T = ck.clip(V, T, cut_f(V))
	V, T = ck.largest(V, T)
	ob = ck.make("collar", V, T)
	ck.tidy(ob, CO_FACES, smooth=1)
	return ob


# ---- a coach's quarter-zip ----------------------------------------------------------
# (A pullover, so far off him, hanging straight down over his waistband to
# its hem at his hips, banded in a little there; long sleeves gathered at
# his wrists; a collar standing round his neck, open in a V at its zip.)
QZ_EASE = 0.0058
QZ_TAPER = 0.0
QZ_HEM = HIP_U + 0.012
QZ_BAND = (0.016, 0.0025)
QZ_SLEEVE_TO = 1.97
QZ_COLLAR = (0.049, TOP_U + 0.024, TOP_U + 0.014)
QZ_ZIP = (0.017, TOP_U - 0.06)
QZ_FACES = int(os.environ.get("QZ_FACES", "3000"))


def qz_sleeve_r(a):
	return np.interp(a, [0.0, 0.15, 0.4, 1.0, 1.5, 1.85, 2.0], [0.039, 0.04, 0.039, 0.035, 0.03, 0.027, 0.022])


def quarter_zip():
	lo, shape, X = ck.grid((-0.17, -0.335, QZ_HEM - 0.03), (0.17, 0.335, QZ_COLLAR[1] + 0.03), G)
	print("quarterZip grid", shape, len(X), flush=True)
	F = trunk_solid(X, QZ_EASE, QZ_TAPER, QZ_HEM, seat=QZ_EASE + 0.009)
	# (Banded in at the hem.)
	F = F + QZ_BAND[1] * smooth01(QZ_HEM + QZ_BAND[0], QZ_HEM, X[:, 2])
	for side in "RL":
		F = smin(F, sleeve(X, side, qz_sleeve_r, QZ_SLEEVE_TO, False), 0.02)
	# (Its collar: a ring up his neck.)
	nb, nh = J["chest"], J["head"]
	ax = (nh - nb) / np.linalg.norm(nh - nb)
	d = X - nb
	rr = np.linalg.norm(d - np.outer(d @ ax, ax), axis=1)
	ring_ = np.maximum(rr - QZ_COLLAR[0], np.maximum(TOP_U - 0.05 - X[:, 2], X[:, 2] - QZ_COLLAR[1] - 0.02))
	F = smin(F, ring_, 0.012)

	def cut_f(V):
		front = smooth01(-0.01, 0.03, V[:, 0])
		top = QZ_COLLAR[1] + (QZ_COLLAR[2] - QZ_COLLAR[1]) * front
		f = np.minimum(top - V[:, 2], V[:, 2] - QZ_HEM)
		# (Its zip, open.)
		w = QZ_ZIP[0] * np.clip((V[:, 2] - QZ_ZIP[1]) / (QZ_COLLAR[2] - QZ_ZIP[1]), 0, 1) + 0.0015
		f = np.minimum(f, np.where((V[:, 0] > 0) & (V[:, 2] > QZ_ZIP[1] - 0.003), np.abs(V[:, 1]) - w, 1.0))
		for side in "RL":
			f = np.minimum(f, sleeve_cut(V, side, qz_sleeve_r, QZ_SLEEVE_TO))
		return f * HF

	return solid("quarterZip", F, lo, shape, cut_f, QZ_FACES)


# ---- hung -------------------------------------------------------------------------
def held_top(p):
	"""Held over the tops of his shoulders."""
	return smooth01(TOP_U - 0.03, TOP_U - 0.012, p[2])


made = {}
built = {}
bpy.ops.wm.read_factory_settings(use_empty=True)
body_colliders()


def want(name):
	return not ONLY or name in ONLY


if want("trousers") or want("refShirt") or want("jacket") or want("quarterZip"):
	tro = trousers()
	made["trousers"] = ck.mesh_of(tro)[0]
	if SIM:
		# (Their seat sits on his hips and his crotch: the seat as made, a
		# little in from it, under it.)
		ck.shell_of(tro, "trouserHips", 0.005, below=HIP_U - T_CROTCH - 0.01)
		ck.hang(
			tro,
			lambda p: smooth01(BAND_U - 0.02, BAND_U - 0.008, p[2]),
			lambda p: 0.6 * smooth01(0.2, 0.1, p[2]),
			FRAMES,
		)
		ck.run(FRAMES)
		ck.apply(tro, tro.modifiers["cloth"])
	built["trousers"] = tro

if want("refShirt"):
	ref = ref_shirt()
	made["refShirt"] = ck.mesh_of(ref)[0]
	if SIM:
		ck.hang(
			ref,
			lambda p: max(held_top(p), 1 - smooth01(BAND_U - 0.004, BAND_U + 0.004, p[2])),
			lambda p: smooth01(HANG_TOP, BAND_U + 0.024, p[2]) * smooth01(BAND_U, BAND_U + 0.024, p[2]),
			FRAMES,
		)
		ck.run(FRAMES)
		ck.apply(ref, ref.modifiers["cloth"])
	built["refShirt"] = ref

def sleeve_held(p):
	"""Held as made down a long sleeve, from halfway down his upper arm: so
	much of a sleeve hanging off his arm, slanted out from him as it is as
	the body is made, would fall into a heap at his wrist."""
	q = p[None, :]
	best = 0.0
	for side in "RL":
		a, rr = along(q, "shoulder" + side, "elbow" + side)
		a2, rr2 = along(q, "elbow" + side, "wrist" + side)
		arm = float(smooth01(0.25, 0.6, a[0])) if rr[0] < 0.075 else 0.0
		fore = 1.0 if rr2[0] < 0.06 and a2[0] > 0 else 0.0
		best = max(best, arm, fore)
	return best


def hang_top(ob, name, hem_u, frames=FRAMES, front=None):
	"""A garment that hangs from his shoulders to a free hem, sleeves and
	all, onto him and his trousers - and held as made along its front's
	edges where front(point) says (a jacket's: buttoned, its lapels
	pressed)."""
	made[name] = ck.mesh_of(ob)[0]
	if SIM:
		ck.hang(
			ob,
			lambda p: max(held_top(p), sleeve_held(p), front(p) if front else 0.0),
			lambda p: 0.5 * smooth01(HANG_TOP, hem_u, p[2]),
			frames,
		)
		ck.run(frames)
		ck.apply(ob, ob.modifiers["cloth"])
	built[name] = ob


if want("jacket") or want("quarterZip"):
	# (What hangs over his trousers rests on them as they hang: on them,
	# no further in - the cloth keeps its own distance off what it rests
	# on.)
	ck.shell_of(built["trousers"], "trouserShell", 0.0)

if want("jacket"):
	jk = jacket()

	def jk_front(p):
		if p[0] <= 0:
			return 0.0
		w = front_open(p[None, :], JK_BUTTON, *JK_OPEN, JK_HEM, TOP_U - 0.015)[0]
		return float(smooth01(0.03, 0.012, w)) if p[2] > JK_BUTTON - 0.06 else 0.0

	hang_top(jk, "jacket", JK_HEM, front=jk_front)
	co = collar()
	made["collar"] = ck.mesh_of(co)[0]
	built["collar"] = co

if want("quarterZip"):
	qz = quarter_zip()
	hang_top(qz, "quarterZip", QZ_HEM)

# ---- out --------------------------------------------------------------------------
# The faces of him each is held by (its weights his there - staffwear.py).
HELD_BY = {
	"trousers": {"torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"},
	"refShirt": {"torso", "neck", "upperR", "upperL"},
	"jacket": {"torso", "neck", "upperR", "upperL", "foreR", "foreL"},
	"quarterZip": {"torso", "neck", "upperR", "upperL", "foreR", "foreL"},
	"collar": {"neck", "torso"},
}


def kind_of(name, V, T):
	"""What each face is, as the body's: his trunk, or the limb it goes round."""
	c = V[T].mean(axis=1)
	k = np.full(len(T), KIND.index("torso"))
	if name == "trousers":
		for side in "RL":
			a, _ = along(c, "hip" + side, "ankle" + side)
			on = (c[:, 1] < 0) if side == "R" else (c[:, 1] >= 0)
			k = np.where(on & (a > 0.1) & (c[:, 2] < HIP_U - T_CROTCH), KIND.index("thigh" + side), k)
			k = np.where(on & (a > 0.51), KIND.index("shin" + side), k)
		return k
	for side in "RL":
		a, rr = along(c, "shoulder" + side, "elbow" + side)
		arm = (rr < 0.075) & (a > 0.15)
		k = np.where(arm, KIND.index("upper" + side), k)
		a2, rr2 = along(c, "elbow" + side, "wrist" + side)
		k = np.where((rr2 < 0.06) & (a2 > 0.0), KIND.index("fore" + side), k)
	return k


garments = {}
for name, ob in built.items():
	if name not in made:
		continue
	for p in ob.data.polygons:
		p.use_smooth = True
	V, T = ck.mesh_of(ob)
	if SIM:
		V, made[name] = ck.settled(V, made[name], T)
		ob.data.vertices.foreach_set("co", np.asarray(ck.to_b(V), np.float32).ravel())
	bf, bc = ck.bound(B, V, ck.kinds_mask(B, HELD_BY[name]))
	kind = kind_of(name, made[name], T)
	if name == "trousers":
		dist = ck.edge_dist(V, T, lambda p: p[2] < HIP_U)
	else:
		dist = ck.edge_dist(V, T, lambda p: True)
	garments[name] = dict(V=V, T=T, kind=kind, part=np.full(len(V), PART[name]), dist=dist, bface=bf, bary=bc, made=made[name])
	print(name, "points", len(V), "faces", len(T), "kinds", sorted({KIND[k] for k in kind}), flush=True)
bpy.ops.wm.save_as_mainfile(filepath=os.path.join(OUT, "staff.blend"))
np.savez(
	os.path.join(OUT, "staff.npz"),
	names=np.array(list(garments)),
	**{f"{g}_{k}": v for g, d in garments.items() for k, v in d.items()},
)
print("saved", OUT)
