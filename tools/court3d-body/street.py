# A TOOL, not part of the game: what a player wears off the floor - out
# hurt on the bench, on the team's plane, in the locker room - made in
# Blender as cloth of its own over the body as baked (bake.py, shoes.py,
# garments.py), for streetwear.py to put on him: the store's casual clothes
# (2K's, for their fit only - no marks of anyone's on them), a top and a
# bottom at a time (see streetWear.ts). As staff.py makes the officials' and
# the coaches' (see clothkit.py for how a garment is made).
#
#   tee      - a T-shirt worn out: short sleeves halfway to his elbow, a
#              crew collar, hanging straight to below his hips.
#   crew     - a sweatshirt: long sleeves, ribbed cuffs gathered at his
#              wrists, a ribbed crew collar, its hem banded at his hips.
#   hoodie   - a pullover hoodie: as the sweatshirt, roomier, longer, its
#              hood down - a cowl round his neck crossing at his throat,
#              lying over his shoulder blades.
#   joggers  - from the waist, roomy at his thighs, narrowing down his shin
#              to a cuff gathered over his ankle, the cloth over it stacked.
#   jeans    - from the waist, straight down each leg, the hem resting on
#              his shoes with a little break in it.
#   shorts   - from the waist, roomy, the hem a hand above his knee.
#
# Saved as an .npz (heights, his own frame: f forward, s his left, u up):
# each garment's points and faces, what each face is (the body's kinds),
# which part of it each point is (meshBody.ts GARB - streetWear.ts
# STREET_GARB), how far from its open edges, the point of his skin under
# each (for its weights: see streetwear.py) and where each was as made,
# before it hung (where its print is).
#
#   blender -b --factory-startup --python tools/court3d-body/street.py -- \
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

# What part of each garment each point is (see streetWear.ts STREET_GARB):
# what the game paints it as.
PART = {"tee": 32, "crew": 33, "hoodie": 34, "joggers": 40, "jeans": 41, "shorts": 42}
TOPS = ("tee", "crew", "hoodie")
BOTTOMS = ("joggers", "jeans", "shorts")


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


def solid(name, F, lo, shape, cut_f, faces, smooth=2):
	"""The skin of a solid (F, on a grid) cut where cut_f(points) < 0,
	tidied to so many faces, into Blender."""
	V, T = ck.nets(F.reshape(shape).astype(np.float32), lo, shape, G)
	V, T = ck.clip(V, T, cut_f(V))
	V, T = ck.largest(V, T)
	ob = ck.make(name, V, T)
	ck.tidy(ob, faces, smooth)
	return ob


# ---- the body, for the cloth to hang on ------------------------------------------
# (As he is in them: the body's own shorts off - his thighs under them, as
# round as a thigh is, in their place - as staff.py has him.)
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


# ---- what he wears on his legs --------------------------------------------------------
# (From the top of the waistband round his waist, this much off him, the
# band this much prouder; a seat from round both his thighs at his crotch
# up to it; a leg round each straight down from his hip (as far along from
# his hip to his ankle: 0.51 his knee) this far round along the way down,
# to its hem - cut square to his leg.)
CROTCH = 0.034
BOTTOM = {
	# ease, band, leg (along, round), hem (along), faces
	"joggers": (0.0055, 0.004, ([0.0, 0.25, 0.51, 0.8, 0.93, 1.0], [0.062, 0.056, 0.047, 0.04, 0.035, 0.034]), 0.935, 2000),
	"jeans": (0.0042, 0.0035, ([0.0, 0.25, 0.51, 0.9, 1.1], [0.056, 0.05, 0.045, 0.043, 0.043]), 0.915, 1900),
	"shorts": (0.006, 0.004, ([0.0, 0.2, 0.4, 0.5], [0.066, 0.064, 0.062, 0.062]), 0.37, 1300),
}


def bottom(name):
	ease, band, leg, hem, faces = BOTTOM[name]
	hem_u = J["ankleR"][2] + (J["hipR"][2] - J["ankleR"][2]) * (1 - hem) - 0.02
	lo, shape, X = ck.grid((-0.13, -0.25, hem_u - 0.02), (0.13, 0.25, BAND_U + 0.02), G)
	print(name, "grid", shape, len(X), flush=True)
	r = np.hypot(X[:, 0], X[:, 1])
	u = X[:, 2]
	crotch_u = HIP_U - CROTCH
	legs = np.concatenate([
		np.stack([J["hip" + sd][0] + THIGH_R * 1.1 * np.cos(t), J["hip" + sd][1] + THIGH_R * 1.1 * np.sin(t)], axis=1)
		for sd in "RL"
		for t in [np.linspace(0, 2 * np.pi, 48, endpoint=False)]
	])
	Rc = round_at(hull_round(hull2(legs), THS), X)
	Rw = round_at(ring(BAND_U - 0.008, BAND_U + 0.008), X) + ease
	t = smooth01(crotch_u, BAND_U + 0.01, u) ** 1.4
	proud = band * smooth01(BAND_U - 0.03, BAND_U - 0.014, u)
	F = np.maximum(r - (Rc + (Rw - Rc) * t + proud), crotch_u - 0.02 - u)
	for side in "RL":
		a, rr = along(X, "hip" + side, "ankle" + side)
		_, _, L = axis("hip" + side, "ankle" + side)
		R = np.interp(a, *leg)
		lg = np.maximum(rr - R, np.maximum(-0.1 - a, a - (hem + 0.12)) * L)
		F = smin(F, lg, 0.02)

	def cut_f(V):
		f = (BAND_U - V[:, 2]) * HF
		for side in "RL":
			a, _ = along(V, "hip" + side, "ankle" + side)
			_, _, L = axis("hip" + side, "ankle" + side)
			on = V[:, 1] < 0 if side == "R" else V[:, 1] >= 0
			f = np.where(on, np.minimum(f, (hem - a) * L * HF), f)
		return f

	return solid(name, F, lo, shape, cut_f, faces)


def cuffed(p):
	"""A jogger's cuff, held round his ankle as made."""
	q = p[None, :]
	best = 0.0
	for side in "RL":
		a, rr = along(q, "hip" + side, "ankle" + side)
		if rr[0] < 0.08:
			best = max(best, float(smooth01(BOTTOM["joggers"][3] - 0.035, BOTTOM["joggers"][3] - 0.012, a[0])))
	return best


# ---- tops: his trunk ---------------------------------------------------------------
# (His trunk let out this much; hanging straight down from his chest and
# his shoulder blades - round him as they are, across the hollows between
# them - and from his waist on down over his hips and the waistband of
# what he wears under it, to its hem.)
CHEST = (0.585, 0.665)
HANG_TOP = 0.635
OVER_BAND = 0.007
T_EASE = 0.0045


def trunk_solid(X, ease, to, seat, taper=0.0):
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
	# (Out over his hips and seat, and over the waistband of what he wears
	# under it - the roomiest's: see BOTTOM - let out to them all the way
	# down from his chest: no ledge at his waist.)
	Rh = round_at(ring(HIP_U - 0.01, HIP_U + 0.03), X) + seat
	Rb = round_at(ring(BAND_U - 0.008, BAND_U + 0.008), X) + max(b[0] + b[1] for b in BOTTOM.values()) + OVER_BAND
	R = R + np.maximum(0, np.maximum(Rh, Rb) - R) * smooth01(HANG_TOP, BAND_U - 0.01, u)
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


def crew_cut(V, at, tilt, reach):
	"""How far under a crew collar each of V is (heights): a plane round
	the foot of his neck, lower at his throat than at his nape (clothes.py
	T_NECK) - all of the solid above it, so near his neck's axis, his neck
	let out; out past that, his shoulders."""
	_, _, rr = neck_axis(V)
	return np.maximum(at - tilt * V[:, 0] - V[:, 2], rr - reach)


# Each top: how far off him, its hem (heights up him), how far out over his
# seat, its sleeves (round along his arm: 0 his shoulder, 1 his elbow, 2 his
# wrist; and how far down), its hem and cuffs banded in (how tall, how much
# in), its collar (crew_cut), faces.
TOP = {
	"tee": dict(
		ease=0.0072,
		hem=HIP_U - 0.024,
		seat=0.0135,
		sleeve=([0.0, 0.15, 0.3, 0.5, 0.7], [0.041, 0.044, 0.047, 0.048, 0.048]),
		to=0.52,
		band=None,
		collar=(0.7275, 0.32, 0.062),
		faces=1900,
	),
	"crew": dict(
		ease=0.0095,
		hem=HIP_U + 0.004,
		seat=0.0145,
		sleeve=([0.0, 0.15, 0.4, 1.0, 1.5, 1.82, 1.9, 2.0], [0.043, 0.045, 0.045, 0.041, 0.036, 0.033, 0.027, 0.025]),
		to=1.95,
		band=(0.017, 0.0034),
		collar=(0.7315, 0.3, 0.06),
		faces=2300,
	),
	"hoodie": dict(
		ease=0.0125,
		hem=HIP_U - 0.006,
		seat=0.0175,
		sleeve=([0.0, 0.15, 0.4, 1.0, 1.5, 1.82, 1.9, 2.0], [0.046, 0.048, 0.048, 0.044, 0.039, 0.036, 0.028, 0.026]),
		to=1.95,
		band=(0.019, 0.004),
		collar=None,
		faces=2700,
	),
}
# A hoodie's hood, down: a cowl round his neck (so far out from its axis;
# its top so high over his shoulders' at his nape, at his sides, and at his
# throat; its two sides crossing there so wide), and the rest of it lying
# down his back - wide across his shoulders, rounded at its foot (so wide
# either side of his spine, from so high, so long down him; so thick at its
# top and at its foot, its edge rounded over so wide).
HOOD_COWL = (0.06, (0.012, -0.008, -0.036), 0.014)
HOOD_BAG = dict(half=0.074, top=TOP_U - 0.008, long=0.15, thick=(0.017, 0.009), edge=0.009)


def cowl_top(V):
	"""How high a hood's cowl comes round his neck (heights up him)."""
	back = smooth01(-0.0, -0.05, V[:, 0])
	front = smooth01(0.0, 0.045, V[:, 0])
	b, sd, fr = HOOD_COWL[1]
	return TOP_U + sd + (b - sd) * back + (fr - sd) * front


def neck_axis(X):
	nb, nh = J["chest"], J["head"]
	ax = (nh - nb) / np.linalg.norm(nh - nb)
	d = X - nb
	return nb, ax, np.linalg.norm(d - np.outer(d @ ax, ax), axis=1)


def hood_in(X):
	"""How far into the hood lying down his back each of X is, across his
	back (heights; less than none, out of it) - and how far it stands off
	him there."""
	H = HOOD_BAG
	du = np.maximum(H["top"] - X[:, 2], 0)
	e = np.sqrt((X[:, 1] / H["half"]) ** 2 + (du / H["long"]) ** 2)
	g = np.minimum((1 - e) * min(H["half"], H["long"]), H["top"] + 0.004 - X[:, 2])
	g = np.where(X[:, 0] < -0.012, g, -1.0)
	t = H["thick"][0] + (H["thick"][1] - H["thick"][0]) * np.clip(du / H["long"], 0, 1)
	return g, t * smooth01(0, H["edge"], g) * smooth01(-0.012, -0.03, X[:, 0])


def hood_solid(X):
	_, _, rr = neck_axis(X)
	u = X[:, 2]
	return np.maximum(rr - HOOD_COWL[0], np.maximum(TOP_U - 0.055 - u, u - (TOP_U + HOOD_COWL[1][0])))


def hood_mark(V):
	"""How far into the hood each of V is (its cowl round his neck and the
	rest of it down his back; heights, less than none out of it)."""
	_, _, rr = neck_axis(V)
	g, _ = hood_in(V)
	cowl = np.where(rr < HOOD_COWL[0] + 0.02, V[:, 2] - (TOP_U - 0.045), -1.0)
	return np.maximum(g, cowl)


def top(name):
	S = TOP[name]
	lo_u = S["hem"] - 0.03
	hi_u = TOP_U + (0.07 if name == "hoodie" else 0.035)
	lo, shape, X = ck.grid((-0.19, -0.335, lo_u), (0.17, 0.335, hi_u), G)
	print(name, "grid", shape, len(X), flush=True)
	F = trunk_solid(X, S["ease"], S["hem"], S["seat"])
	if S["band"]:
		F = F + S["band"][1] * smooth01(S["hem"] + S["band"][0], S["hem"], X[:, 2])
	lp, lr = S["sleeve"]

	def R_at(a):
		return np.interp(a, lp, lr)

	for side in "RL":
		F = smin(F, sleeve(X, side, R_at, S["to"], S["to"] <= 1), 0.02)
	if name == "hoodie":
		F = smin(F, hood_solid(X), 0.012)
		F = F - hood_in(X)[1]

	def cut_f(V):
		f = V[:, 2] - S["hem"]
		if name == "hoodie":
			# (The cowl's top, and its front open down to where its two
			# sides cross, at the foot of his throat.)
			_, _, rr = neck_axis(V)
			f = np.minimum(f, np.maximum(cowl_top(V) - V[:, 2], rr - (HOOD_COWL[0] + 0.012)))
			v_w = HOOD_COWL[2] * np.clip((V[:, 2] - (TOP_U - 0.045)) / 0.06, 0, 1)
			f = np.minimum(f, np.where((V[:, 0] > 0.01) & (V[:, 2] > TOP_U - 0.05), np.abs(V[:, 1]) - v_w, 1.0))
			# (Nothing of it inside the cowl: his neck let out is no part of
			# it.)
			f = np.minimum(f, np.where(V[:, 2] > TOP_U - 0.03, rr - 0.036, 1.0))
		else:
			f = np.minimum(f, crew_cut(V, *S["collar"]))
		for side in "RL":
			f = np.minimum(f, sleeve_cut(V, side, R_at, S["to"]))
		return f * HF

	return solid(name, F, lo, shape, cut_f, S["faces"])


# ---- hung -------------------------------------------------------------------------
def held_top(p):
	"""Held over the tops of his shoulders."""
	return smooth01(TOP_U - 0.03, TOP_U - 0.012, p[2])


def sleeve_held(p):
	"""Held as made down a long sleeve, from halfway down his upper arm: so
	much of a sleeve hanging off his arm, slanted out from him as it is as
	the body is made, would fall into a heap at his wrist."""
	q = p[None, :]
	best = 0.0
	for side in "RL":
		a, rr = along(q, "shoulder" + side, "elbow" + side)
		a2, rr2 = along(q, "elbow" + side, "wrist" + side)
		arm = float(smooth01(0.25, 0.6, a[0])) if rr[0] < 0.08 else 0.0
		fore = 1.0 if rr2[0] < 0.065 and a2[0] > 0 else 0.0
		best = max(best, arm, fore)
	return best


def hood_held(p):
	"""A hood's cowl, and the rest of it down his back, held as made."""
	_, _, rr = neck_axis(p[None, :])
	g, _ = hood_in(p[None, :])
	cowl = float(smooth01(TOP_U - 0.06, TOP_U - 0.035, p[2])) if rr[0] < 0.09 else 0.0
	return max(cowl, float(smooth01(-0.004, 0.01, g[0])))


made = {}
built = {}
bpy.ops.wm.read_factory_settings(use_empty=True)
body_colliders()


def want(name):
	return not ONLY or name in ONLY


for name in BOTTOMS:
	if not want(name) and not (name == "joggers" and any(want(t) for t in TOPS)):
		continue
	ob = bottom(name)
	made[name] = ck.mesh_of(ob)[0]
	if SIM:
		# (Their seat sits on his hips and his crotch: the seat as made, a
		# little in from it, under it.)
		hips = ck.shell_of(ob, name + "Hips", 0.005, below=HIP_U - CROTCH - 0.01)
		held = (lambda p: max(smooth01(BAND_U - 0.02, BAND_U - 0.008, p[2]), cuffed(p))) if name == "joggers" else (lambda p: smooth01(BAND_U - 0.02, BAND_U - 0.008, p[2]))
		# (Joggers fuller down his shin, stacked over their cuff; jeans a
		# little over his shoes.)
		fuller = {
			"joggers": lambda p: 0.75 * smooth01(0.26, 0.12, p[2]),
			"jeans": lambda p: 0.55 * smooth01(0.16, 0.08, p[2]),
			"shorts": lambda p: 0.0,
		}[name]
		ck.hang(ob, held, fuller, FRAMES)
		ck.run(FRAMES)
		ck.apply(ob, ob.modifiers["cloth"])
		bpy.data.objects.remove(hips, do_unlink=True)
	built[name] = ob

if any(want(t) for t in TOPS):
	# (What hangs over them rests on them as they hang - the roomiest's
	# waistband, the joggers': on it, no further in.)
	ck.shell_of(built["joggers"], "bottomShell", 0.0, below=HIP_U - 0.05)

for name in TOPS:
	if not want(name):
		continue
	ob = top(name)
	made[name] = ck.mesh_of(ob)[0]
	if SIM:
		S = TOP[name]
		long_ = S["to"] > 1
		ck.hang(
			ob,
			lambda p: max(held_top(p), sleeve_held(p) if long_ else 0.0, hood_held(p) if name == "hoodie" else 0.0),
			lambda p: (0.22 if name == "tee" else 0.4) * smooth01(HANG_TOP, S["hem"], p[2]),
			FRAMES,
		)
		ck.run(FRAMES)
		ck.apply(ob, ob.modifiers["cloth"])
	built[name] = ob

# ---- out --------------------------------------------------------------------------
# The faces of him each is held by (its weights his there - streetwear.py).
HELD_BY = {
	"tee": {"torso", "neck", "upperR", "upperL"},
	"crew": {"torso", "neck", "upperR", "upperL", "foreR", "foreL"},
	"hoodie": {"torso", "neck", "upperR", "upperL", "foreR", "foreL"},
	"joggers": {"torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"},
	"jeans": {"torso", "shortsR", "shortsL", "thighR", "thighL", "shinR", "shinL"},
	"shorts": {"torso", "shortsR", "shortsL", "thighR", "thighL"},
}


def kind_of(name, V, T):
	"""What each face is, as the body's: his trunk, or the limb it goes round."""
	c = V[T].mean(axis=1)
	k = np.full(len(T), KIND.index("torso"))
	if name in BOTTOMS:
		for side in "RL":
			a, _ = along(c, "hip" + side, "ankle" + side)
			on = (c[:, 1] < 0) if side == "R" else (c[:, 1] >= 0)
			k = np.where(on & (a > 0.1) & (c[:, 2] < HIP_U - CROTCH), KIND.index("thigh" + side), k)
			k = np.where(on & (a > 0.51), KIND.index("shin" + side), k)
		return k
	for side in "RL":
		a, rr = along(c, "shoulder" + side, "elbow" + side)
		arm = (rr < 0.08) & (a > 0.15)
		k = np.where(arm, KIND.index("upper" + side), k)
		a2, rr2 = along(c, "elbow" + side, "wrist" + side)
		k = np.where((rr2 < 0.065) & (a2 > 0.0), KIND.index("fore" + side), k)
	return k


garments = {}
for name, ob in built.items():
	if not want(name):
		continue
	for p in ob.data.polygons:
		p.use_smooth = True
	V, T = ck.mesh_of(ob)
	if SIM:
		V, made[name] = ck.settled(V, made[name], T)
		ob.data.vertices.foreach_set("co", np.asarray(ck.to_b(V), np.float32).ravel())
	bf, bc = ck.bound(B, V, ck.kinds_mask(B, HELD_BY[name]))
	kind = kind_of(name, made[name], T)
	if name in BOTTOMS:
		dist = ck.edge_dist(V, T, lambda p: p[2] < HIP_U)
	else:
		dist = ck.edge_dist(V, T, lambda p: True)
	garments[name] = dict(V=V, T=T, kind=kind, part=np.full(len(V), PART[name]), dist=dist, bface=bf, bary=bc, made=made[name])
	if name == "hoodie":
		garments[name]["hood"] = hood_mark(made[name])
	print(name, "points", len(V), "faces", len(T), "kinds", sorted({KIND[k] for k in kind}), flush=True)
bpy.ops.wm.save_as_mainfile(filepath=os.path.join(OUT, "street.blend"))
np.savez(
	os.path.join(OUT, "street.npz"),
	names=np.array(list(garments)),
	**{f"{g}_{k}": v for g, d in garments.items() for k, v in d.items()},
)
print("saved", OUT)
