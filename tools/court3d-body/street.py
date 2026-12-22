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
# And jackets, each worn as it is worn on its own (zipped up, or open over
# a T-shirt or a long-sleeve made with it, one cloth - what shows of the
# one under it marked: see MARK):
#
#   track    - a track jacket: trim, zipped, a stand collar, ribbed cuffs
#              and hem (its stripes down each sleeve painted).
#   bomber   - roomy, gathered into a deep ribbed hem at his waist and ribbed
#              cuffs at his wrists, a knit collar standing.
#   puffer   - a down jacket: quilted in rows round him and round each
#              arm, a tall stand collar, zipped.
#   varsity  - wool, snapped shut, gathered into its ribbed hem, the
#              collar and cuffs ribbed (its sleeves another color).
#   denim    - a jean jacket open over a T-shirt, to the top of his
#              waistband, its collar round the back of his neck.
#   vest     - a quilted vest zipped over a long-sleeve.
#
# And a top worn over his uniform, before the game (see figure.ts
# Outfit.over), hung on what of his uniform it goes over - its shorts'
# waistband (see kit_shorts):
#
#   shooter  - a shooting shirt: a light knit long-sleeve, close to him
#              (his chest, his shoulders, down his arms), a plain crew
#              collar, its cuffs and its hem hemmed, not ribbed - hanging
#              straight over his shorts' waistband to below his hips.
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
PART = {
	"tee": 32,
	"crew": 33,
	"hoodie": 34,
	"track": 35,
	"bomber": 36,
	"puffer": 37,
	"varsity": 38,
	"denim": 39,
	"vest": 40,
	"shooter": 41,
	"joggers": 48,
	"jeans": 49,
	"shorts": 50,
}
TOPS = ("tee", "crew", "hoodie", "track", "bomber", "puffer", "varsity", "denim", "vest", "shooter")
BOTTOMS = ("joggers", "jeans", "shorts")


def kinds(*names):
	return ck.kinds_mask(B, set(names))


THS, hull2, hull_round = ck.THS, ck.hull2, ck.hull_round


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


# (No edge of a top longer than this - see clothkit.py tidy: flattest
# round his waist, where its lower part, or what a jacket is worn over below
# its hem, is brought down to a few long faces from his ribs to his hips.)
LONGEST = 0.035


def solid(name, F, lo, shape, cut_f, faces, smooth=2, longest=None):
	"""The skin of a solid (F, on a grid) cut where cut_f(points) < 0,
	tidied to so many faces, into Blender."""
	V, T = ck.nets(F.reshape(shape).astype(np.float32), lo, shape, G)
	V, T = ck.clip(V, T, cut_f(V))
	V, T = ck.largest(V, T)
	ob = ck.make(name, V, T)
	ck.tidy(ob, faces, smooth, longest)
	return ob


# ---- what he wears on his legs --------------------------------------------------------
# (From the top of the waistband round his waist, this much off him, the
# band this much prouder; a seat from round both his thighs at his crotch
# up to it; a leg round each straight down from his hip (as far along from
# his hip to his ankle: 0.51 his knee) this far round along the way down,
# to its hem - cut square to his leg.)
CROTCH = 0.034
BOTTOM = {
	# ease, band, leg (along, round), hem (along), faces
	"joggers": (0.0055, 0.004, ([0.0, 0.25, 0.51, 0.8, 0.93, 1.0], [0.06, 0.054, 0.044, 0.037, 0.0335, 0.033]), 0.935, 2000),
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
	F = ck.over_legs(B, F, X, hem_u, BAND_U)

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
# (His trunk let out this much; hanging straight down off his chest - see
# clothkit.chest_round - to lie on what he wears under it, down to its hem.)
HANG_TOP = ck.HANG_TOP


_FAR = {}


def body_far(X):
	"""How far out of him each of X is (his trunk, neck and arms whole down
	to his wrists - an arm cut off at the elbow is open there, and the way
	out of it was taken for in - and nothing of him past his wrists): kept
	for the grid it was found on, for the next of a garment's layers."""
	if _FAR.get("X") is not X:
		tree = ck.tree_of(B, kinds("torso", "neck", "upperR", "upperL", "foreR", "foreL"))
		d = ck.signed(tree, X)
		for side in "RL":
			a2, _ = along(X, "elbow" + side, "wrist" + side)
			_, _, L2 = axis("elbow" + side, "wrist" + side)
			d = np.maximum(d, (a2 - 0.97) * L2)
		_FAR.update(X=X, d=d)
	return _FAR["d"]


# WHAT OF HIS UNIFORM A TOP WORN OVER IT GOES OVER (see figure.ts
# Outfit.over): his jersey never seen under it (see meshBody.ts streetIn),
# his shorts' waistband all of it under it - their cloth as baked (the
# uniform's, wear 2; its shorts' points so marked: meshBody.ts GARB).
KIT_SHORTS = 17


def kit_shorts():
	"""The faces of his uniform's shorts (B's points and these of its
	faces)."""
	garb = B.face[:, 0] // 8
	return B.tris[(B.wear == 2) & (garb[B.tris[:, 0]] == KIT_SHORTS)]


# A TOP LIES ON WHAT IT IS WORN OVER, one cloth over another: as far off it
# as a layer of the top is thick (`lies`, heights: a shooting shirt's 0.003,
# about 1/4 in on a 6-4 man), and moves with it (see streetwear.py
# cloth_hold), so it needs no more room than that. Wherever it goes over the
# shorts or the trousers under it, it rests on them, hanging straight down
# from the widest of them above (their waistband over his hips), and is
# fallen in to his own shape above their waistband - from so far above it,
# EASE_UP. A top over his uniform lies on its shorts; street clothes on the
# roomiest of the bottoms they are worn with, as those hang. (Stood off the
# bottoms instead, 1 1/4 - 2 1/4 in of air all the way round so that his legs
# never came through as he sat, every man in his street clothes was a third
# wider at his hips than he is: 2026-12-22.)
EASE_UP = 0.025
RINGS = np.arange(0.3, 0.62, 0.004)


def rings_of(cloths):
	"""How far out these cloths (points, faces) are each way (THS) at each
	height of RINGS - and so far as what hangs straight down from the widest
	of them above does (none where there are none of them that high) - and
	the top of them."""
	R = np.zeros((len(RINGS), len(THS)))
	for k, u in enumerate(RINGS):
		at = [ck.crossing(P, T, P[:, 2] - u)[:, :2] for P, T in cloths]
		at = np.concatenate(at)
		if len(at) >= 3:
			R[k] = hull_round(hull2(at), THS)
	# (Hanging straight down: never in from what is above.)
	for k in range(len(RINGS) - 2, -1, -1):
		R[k] = np.maximum(R[k], R[k + 1])
	return R, float(RINGS[int(np.nonzero(R.max(axis=1) > 0)[0].max())])


_UNDER = {}


def under_rings(over):
	"""The rings of what a top is worn over: his uniform's shorts ("kit"),
	or his street clothes' bottoms as they hang."""
	if over not in _UNDER:
		_UNDER[over] = rings_of([(B.P, kit_shorts())] if over == "kit" else [ck.mesh_of(built[b]) for b in BOTTOMS])
	return _UNDER[over]


def round_mesh(over, lo_u):
	"""What a top is worn over as one round of it, from lo_u up: its points
	and faces."""
	R, top = under_rings(over)
	ks = [k for k, u in enumerate(RINGS) if lo_u <= u <= top]
	n = 72
	way = np.linspace(-np.pi, np.pi, n, endpoint=False)
	r = np.stack([np.interp(way, THS, R[k]) for k in ks])
	V = np.stack([r * np.cos(way), r * np.sin(way), np.repeat(RINGS[ks][:, None], n, axis=1)], axis=-1).reshape(-1, 3)
	T = []
	for i in range(len(ks) - 1):
		for j in range(n):
			a, b = i * n + j, i * n + (j + 1) % n
			T += [(a, b, b + n), (a, b + n, a + n)]
	return V, np.array(T)


def round_under(X, over):
	"""How far out what a top is worn over is under each of X (round his
	spine, at its height - hanging straight down from its widest above), and
	the top of it."""
	R, top = under_rings(over)
	u = np.clip(X[:, 2], RINGS[0], top)
	k = np.clip(np.searchsorted(RINGS, u) - 1, 0, len(RINGS) - 2)
	t = (u - RINGS[k]) / (RINGS[k + 1] - RINGS[k])
	a = (np.arctan2(X[:, 1], X[:, 0]) - THS[0]) / (THS[1] - THS[0])
	j = np.clip(a.astype(int), 0, len(THS) - 2)
	w = a - j
	ring_at = lambda kk: R[kk, j] * (1 - w) + R[kk, j + 1] * w  # noqa: E731
	return ring_at(k) * (1 - t) + ring_at(k + 1) * t, top


def trunk_solid(X, ease, to, lies, taper=0.0, over=None):
	body = body_far(X) - ease
	r = np.hypot(X[:, 0], X[:, 1])
	u = X[:, 2]
	Rc = ck.chest_round(B, u, np.arctan2(X[:, 1], X[:, 0])) + ease
	down = np.clip((HANG_TOP - u) / (HANG_TOP - to), 0, 1)
	R = Rc * (1 - taper * down)
	# (On what it is worn over: see EASE_UP.)
	Ru, top = round_under(X, over)
	R = R + np.maximum(0, Ru + lies - R) * smooth01(top + EASE_UP, top, u)
	hang = ck.hung(r, R, u)
	# (Under the top of what it is worn over, only that: none of his skin,
	# or its shape showed at the front of a T-shirt's hem, through whatever
	# he had on.)
	return smin(np.maximum(body, top - u), hang, 0.006)


def resting(X, lies, over=None):
	"""The solid of what a top is worn over, so much of the top round it:
	none of the top - its hem gathered in - goes in under this."""
	Ru, top = round_under(X, over)
	return np.maximum(np.hypot(X[:, 0], X[:, 1]) - (Ru + lies), X[:, 2] - top)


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


# A SLEEVE IS SO MUCH ROOMIER THAN HIS ARM: how far round a knit close to it
# is all the way down (his upper arm, his elbow bending in it, his forearm, to
# his wrist - along his arm: 0 his shoulder, 1 his elbow, 2 his wrist), and
# each garment's so much more than that (`more`) - gathered, if it is, into
# a cuff so far round. (Each cut on its own before, a T-shirt's was 24 in
# round an arm of 14, a jean jacket's 27: twice a real one's, 2026-12-22.)
CLOSE = (
	[0.0, 0.15, 0.35, 0.6, 0.85, 1.0, 1.25, 1.5, 1.75, 1.9, 2.0],
	[0.039, 0.0395, 0.0365, 0.0355, 0.031, 0.0305, 0.0318, 0.028, 0.0245, 0.0228, 0.022],
)


def long_sleeve(more=0.0, cuff=None):
	at, r = CLOSE
	r = [x + more for x in r]
	if cuff:
		# (As full to right over the cuff, and in at it.)
		at, r = at[:-2] + [1.82, 1.9, 2.0], r[:-2] + [r[-3], cuff + 0.0015, cuff]
	return (at, r)


# Each top: how far off him, its hem (heights up him), how far off what it is
# worn over (see EASE_UP), its sleeves (see CLOSE; and how far down), its hem
# and cuffs banded in (how tall, how much in), drawn in so much of its round
# from his chest down (taper), its collar (crew_cut), faces.
TOP = {
	"tee": dict(
		ease=0.0068,
		hem=HIP_U - 0.024,
		lies=0.004,
		sleeve=([0.0, 0.15, 0.3, 0.5, 0.7], [0.0395, 0.0405, 0.0395, 0.039, 0.039]),
		to=0.52,
		band=None,
		taper=0.05,
		collar=(0.7275, 0.32, 0.062),
		faces=1800,
	),
	"crew": dict(
		ease=0.0085,
		hem=HIP_U + 0.004,
		lies=0.005,
		sleeve=long_sleeve(0.003, 0.0245),
		to=1.95,
		band=(0.017, 0.0034),
		taper=0.04,
		collar=(0.7315, 0.3, 0.06),
		faces=2200,
	),
	"hoodie": dict(
		ease=0.0105,
		hem=HIP_U - 0.006,
		lies=0.006,
		sleeve=long_sleeve(0.0045, 0.0255),
		to=1.95,
		band=(0.019, 0.004),
		taper=0.04,
		collar=None,
		faces=2600,
	),
}


# A stand collar: up from where a crew collar would be (the tee's: CREW),
# so tall at his nape and at his throat, round his neck so far out from its
# axis.
def stand(back, front, r):
	return dict(back=back, front=front, r=r)


CREW = (0.7275, 0.32)
# Jackets (see the top of this): as the tops, and - quilt: rows so far apart
# (heights), pinched in so deep between them; open: its front open (so wide
# either side of his middle at his chest, and at its hem); sleeveless: its
# armholes (so far out onto his arm from where it meets his trunk); inner:
# what it is worn over, made with it (as a top), the jacket never nearer
# him than so far out over that (thick); fuller: as it hangs (see
# below); cloth: how stiff (see clothkit.py hang); hung: "below" - only
# what it is worn over below its hem hung as cloth, the jacket held as made
# (stiff, and over what it is worn over: hung, its fronts and its hem
# crumple against what is made under them).
TOP.update(
	track=dict(
		ease=0.0075,
		hem=HIP_U + 0.002,
		lies=0.0045,
		sleeve=long_sleeve(0.003, 0.0245),
		to=1.95,
		band=(0.014, 0.003),
		taper=0.05,
		collar=stand(0.032, 0.024, 0.047),
		faces=2300,
	),
	bomber=dict(
		ease=0.0125,
		hem=HIP_U + 0.016,
		lies=0.006,
		sleeve=long_sleeve(0.0065, 0.0255),
		to=1.95,
		band=(0.026, 0.009),
		collar=stand(0.022, 0.018, 0.05),
		faces=2600,
		fuller=0.35,
	),
	puffer=dict(
		ease=0.018,
		hem=HIP_U - 0.004,
		lies=0.0105,
		sleeve=long_sleeve(0.0115, 0.029),
		to=1.95,
		band=(0.012, 0.004),
		collar=stand(0.04, 0.034, 0.056),
		quilt=(0.05, 0.0055),
		faces=3700,
		fuller=0.06,
		cloth=dict(bend=8.0, mass=0.16),
	),
	varsity=dict(
		ease=0.011,
		hem=HIP_U + 0.01,
		lies=0.006,
		sleeve=long_sleeve(0.0045, 0.0255),
		to=1.95,
		band=(0.024, 0.007),
		collar=stand(0.02, 0.016, 0.048),
		faces=2500,
		fuller=0.3,
		cloth=dict(bend=4.0),
	),
	denim=dict(
		ease=0.0095,
		hem=HIP_U + 0.034,
		lies=0.007,
		sleeve=long_sleeve(0.0045, 0.026),
		to=1.93,
		band=(0.016, 0.0015),
		taper=0.05,
		thick=0.003,
		collar=stand(0.026, 0.0, 0.05),
		open=dict(top=TOP_U - 0.04, hem=HIP_U + 0.034, w=(0.024, 0.05)),
		inner=TOP["tee"],
		faces=2900,
		hung="below",
		fuller=0.2,
	),
	vest=dict(
		ease=0.0165,
		hem=HIP_U + 0.0,
		lies=0.0115,
		sleeve=None,
		to=0.0,
		band=(0.012, 0.004),
		thick=0.005,
		collar=stand(0.04, 0.034, 0.054),
		quilt=(0.05, 0.0055),
		sleeveless=0.004,
		inner=dict(
			ease=0.006,
			hem=HIP_U - 0.02,
			lies=0.004,
			sleeve=long_sleeve(0.001),
			to=1.95,
			band=None,
			collar=CREW + (0.062,),
		),
		# (Its quilting fine enough: cut more, as hung it ruffles at its
		# hem.)
		longest=None,
		faces=3300,
		fuller=0.08,
		cloth=dict(bend=6.0, mass=0.14),
	),
)
# A shooting shirt (see the top of this): a light knit, close to him - his
# trunk let out a little over half a T-shirt's ease, its sleeves round his
# arm a little over it all the way down (his upper arm, his elbow bending
# in it, his forearm, to a cuff hemmed at his wrist), taken in a little
# down from his chest (taper) - hemmed below his hips
# over his uniform's shorts (over: see kit_shorts), hanging straight, a little
# fuller than made; lighter than a sweatshirt and as soft.
TOP["shooter"] = dict(
	ease=0.0046,
	hem=HIP_U - 0.036,
	lies=0.003,
	sleeve=long_sleeve(),
	to=1.95,
	band=None,
	collar=(0.7335, 0.32, 0.058),
	faces=2200,
	taper=0.07,
	fuller=0.16,
	cloth=dict(mass=0.1, bend=1.4),
	over="kit",
)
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


def collar_base(V):
	"""Where a crew collar would be cut round his neck (heights up him)."""
	return CREW[0] - CREW[1] * V[:, 0]


def stand_tall(V, C, slot=None):
	"""How tall a stand collar is over collar_base (none where its front is
	open: slot, 0 - 1)."""
	h = C["back"] + (C["front"] - C["back"]) * smooth01(-0.03, 0.03, V[:, 0])
	return h if slot is None else h * (1 - slot)


def stand_solid(X, C):
	_, _, rr = neck_axis(X)
	base = collar_base(X)
	return np.maximum(rr - C["r"], np.maximum(base - 0.04 - X[:, 2], X[:, 2] - (base + stand_tall(X, C) + 0.012)))


def stand_cut(V, C, slot=None):
	"""How far under a stand collar's top each of V is (heights), near his
	neck; out past it, his shoulders."""
	_, _, rr = neck_axis(V)
	return np.maximum(collar_base(V) + stand_tall(V, C, slot) - V[:, 2], rr - (C["r"] + 0.016))


QUILT_FROM = HIP_U + 0.03


def quilt(X, period, depth):
	"""How far in a quilted jacket is pinched at each of X: in rows round
	him, and in rings round each arm from his shoulder."""
	u = X[:, 2]
	# (Its rows' seams clear of the top of what he wears under it, there
	# more of it than anywhere: a seam pinched in over the waistband is
	# through it sat down.)
	body = (1 - np.abs(np.sin(np.pi * (u - QUILT_FROM) / period))) ** 6
	w = np.zeros(len(X))
	arm = np.zeros(len(X))
	for side in "RL":
		a1, r1 = along(X, "shoulder" + side, "elbow" + side)
		_, _, L1 = axis("shoulder" + side, "elbow" + side)
		a2, r2 = along(X, "elbow" + side, "wrist" + side)
		down = np.where(a1 < 1, a1 * L1, L1 + np.maximum(a2, 0) * axis("elbow" + side, "wrist" + side)[2])
		ws = np.maximum(smooth01(0.2, 0.35, a1) * smooth01(0.1, 0.08, r1) * (a1 < 1.1), (a2 > 0) * smooth01(0.09, 0.07, r2))
		ring_ = (1 - np.abs(np.sin(np.pi * (down - SLEEVE_FROM * L1) / (period * 0.9)))) ** 6
		arm = np.where(ws > w, ring_, arm)
		w = np.maximum(w, ws)
	# (Not into its hem's band, nor up its collar.)
	keep = smooth01(TOP_U - 0.004, TOP_U - 0.02, u)
	return depth * (body * (1 - w) + arm * w) * keep


def slot_in(X, O):
	"""How far into a jacket's open front each of X is (heights; > 0 in
	it)."""
	u = X[:, 2]
	t = np.clip((O["top"] - u) / (O["top"] - O["hem"]), 0, 1)
	g = O["w"][0] + (O["w"][1] - O["w"][0]) * t - np.abs(X[:, 1])
	return np.where(X[:, 0] > 0.0, g, -1.0)


# (Where his arm meets his trunk, as a sleeveless jacket is cut there: a
# smooth line round it, not the edges of the faces of him that happen to
# meet there - its armholes were torn along those. Found on a grid of its
# own, this far apart, and evened out over so many of them.)
ARMHOLE = dict(step=0.006, even=3, lo=(-0.14, -0.21, 0.5), hi=(0.14, 0.21, 0.76))
_ARMHOLE = {}


def armholes(X, out):
	"""How far onto his arms from his trunk each of X is (heights; > 0 on
	them), past `out`."""
	A = ARMHOLE
	if not _ARMHOLE:
		at = [np.arange(l, h, A["step"]) for l, h in zip(A["lo"], A["hi"])]
		P = np.stack(np.meshgrid(*at, indexing="ij"), axis=-1).reshape(-1, 3)
		arms = ck.tree_of(B, kinds("upperR", "upperL", "foreR", "foreL"))
		trunk = ck.tree_of(B, kinds("torso", "neck"))
		# (Unsigned: neither is closed - the sign of the far side of an open
		# piece is whatever the nearest face's way out says.)
		g = (np.abs(ck.signed(trunk, P)) - np.abs(ck.signed(arms, P))).reshape([len(x) for x in at])
		for _ in range(A["even"]):
			for k in range(3):
				g = np.moveaxis(g, k, 0)
				up = np.concatenate([g[:1], g, g[-1:]])
				g = np.moveaxis((up[:-2] + 2 * up[1:-1] + up[2:]) / 4, 0, k)
		_ARMHOLE.update(at=at, g=g)
	at, g = _ARMHOLE["at"], _ARMHOLE["g"]
	i0, t = [], []
	for k in range(3):
		x = np.clip((X[:, k] - at[k][0]) / A["step"], 0, len(at[k]) - 1.001)
		i0.append(x.astype(int))
		t.append(x - i0[-1])
	got = np.zeros(len(X))
	for c in range(8):
		d = [(c >> k) & 1 for k in range(3)]
		w = np.prod([t[k] if d[k] else 1 - t[k] for k in range(3)], axis=0)
		got += w * g[i0[0] + d[0], i0[1] + d[1], i0[2] + d[2]]
	return got - out


def layer(X, S, name):
	"""One layer of a top: the solid round him (less than none in it)."""
	F = trunk_solid(X, S["ease"], S["hem"], S["lies"], S.get("taper", 0.0), S.get("over"))
	if S["band"]:
		F = F + S["band"][1] * smooth01(S["hem"] + S["band"][0], S["hem"], X[:, 2])
		F = smin(F, resting(X, S["lies"], S.get("over")), 0.004)
	if S["sleeve"]:
		lp, lr = S["sleeve"]
		for side in "RL":
			F = smin(F, sleeve(X, side, lambda a: np.interp(a, lp, lr), S["to"], S["to"] <= 1), 0.02)
	C = S["collar"]
	if isinstance(C, dict):
		F = smin(F, stand_solid(X, C), 0.008)
	if name == "hoodie":
		F = smin(F, hood_solid(X), 0.012)
		F = F - hood_in(X)[1]
	if S.get("quilt"):
		F = F + quilt(X, *S["quilt"])
	return F


def off_outer(X, S):
	"""How far past the edges of a jacket worn over another top each of X is
	(heights; less than none, that far in on the jacket): under its hem, in
	its open front, out on his arm where it has no sleeves."""
	g = S["hem"] - X[:, 2]
	if S.get("open"):
		g = np.maximum(g, slot_in(X, S["open"]))
	if S.get("sleeveless") is not None:
		g = np.maximum(g, armholes(X, S["sleeveless"]))
	return g


def outer_of(X, S, name, inner):
	"""A jacket worn over another top made with it (`inner`): the jacket
	alone, out over that all the way - the top under it nowhere through it -
	and ending at its hem, its front open."""
	F = np.minimum(layer(X, S, name), inner - S["thick"])
	F = np.maximum(F, S["hem"] - X[:, 2])
	if S.get("open"):
		F = np.maximum(F, slot_in(X, S["open"]))
	if S.get("sleeveless") is not None:
		F = np.maximum(F, armholes(X, S["sleeveless"]))
	return F


def top(name):
	S = TOP[name]
	I = S.get("inner")
	hem = min(S["hem"], I["hem"]) if I else S["hem"]
	lo_u = hem - 0.03
	hi_u = TOP_U + (0.07 if name == "hoodie" else 0.055 if isinstance(S["collar"], dict) else 0.035)
	lo, shape, X = ck.grid((-0.2, -0.34, lo_u), (0.18, 0.34, hi_u), G)
	print(name, "grid", shape, len(X), flush=True)
	if I:
		inner = layer(X, I, name + "Inner")
		F = np.minimum(outer_of(X, S, name, inner), inner)
	else:
		F = layer(X, S, name)
	# (Its cuffs: its own sleeves', or what it is worn over's.)
	SL = I if S["sleeve"] is None else S
	lp, lr = SL["sleeve"]

	def R_at(a):
		return np.interp(a, lp, lr)

	def cut_f(V):
		f = V[:, 2] - hem
		C = S["collar"]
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
		elif isinstance(C, dict):
			slot = smooth01(-0.002, 0.004, slot_in(V, S["open"])) if S.get("open") else None
			f = np.minimum(f, stand_cut(V, C, slot))
		else:
			f = np.minimum(f, crew_cut(V, *C))
		for side in "RL":
			f = np.minimum(f, sleeve_cut(V, side, R_at, SL["to"]))
		return f * HF

	return solid(name, F, lo, shape, cut_f, S["faces"], longest=S.get("longest", LONGEST))


# (How far to either side of a jacket's edges `inner_mark` says how far from
# them a point is.)
MARK_TO = 0.05


def inner_mark(name, V):
	"""Of a jacket made with what it is worn over: each of V (as made) on
	that - out past the jacket's edges, below -0.1 - or on the jacket, over
	-0.1: by how far from the edge it is (heights). So where -0.1 falls
	across a face is the jacket's own edge, straight, however big the face -
	as a man further off is drawn with. (Told by which of the two each point
	was nearer, the edge went round whichever points those were: torn along
	it, and all over his front in a coarser body - Alex, 2026-12-22.)"""
	return -0.1 - np.clip(off_outer(V, TOP[name]), -MARK_TO, MARK_TO)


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


def garment_lies(S):
	"""How far off what is under it a top lies (see EASE_UP): its inmost
	layer."""
	return min(L["lies"] for L in (S, S.get("inner") or S))


made = {}
built = {}
bpy.ops.wm.read_factory_settings(use_empty=True)
ck.body_colliders(B, BAND_U)


def want(name):
	return not ONLY or name in ONLY


for name in BOTTOMS:
	if not want(name) and not any(want(t) for t in TOPS):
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
			"joggers": lambda p: 0.5 * smooth01(0.26, 0.12, p[2]),
			"jeans": lambda p: 0.55 * smooth01(0.16, 0.08, p[2]),
			"shorts": lambda p: 0.0,
		}[name]
		ck.hang(ob, held, fuller, FRAMES)
		ck.run(FRAMES)
		ck.apply(ob, ob.modifiers["cloth"])
		bpy.data.objects.remove(hips, do_unlink=True)
	built[name] = ob

if any(want(t) for t in TOPS):
	# (What hangs over them rests on them as they hang, a layer of it off
	# them: one round of all of them, each the roomiest somewhere - on the
	# joggers alone, a T-shirt was let out half an inch all round again to
	# clear the shorts. Down to where the legs part.)
	bottom_shell = ck.collider("bottomShell", *round_mesh(None, HIP_U - 0.05))

for name in TOPS:
	if not want(name):
		continue
	ob = top(name)
	made[name] = ck.mesh_of(ob)[0]
	if SIM:
		S = TOP[name]
		lies = garment_lies(S)
		bottom_shell.collision.thickness_outer = max(0.0005, lies * ck.M - ck.CLOTH_GAP)
		# (One worn over his uniform rests on its shorts as baked, not on
		# these - only while it hangs.)
		kit_shell = None
		if S.get("over") == "kit":
			T = kit_shorts()
			kit_shell = ck.collider("kitShell", B.P, T[B.P[T][:, :, 2].max(axis=1) >= HIP_U - 0.05], thick=S["lies"] * ck.M - ck.CLOTH_GAP)
			bottom_shell.collision.use = False
		long_ = (S if S["sleeve"] else S["inner"])["to"] > 1
		full = S.get("fuller", 0.22 if name == "tee" else 0.4)
		below = S.get("hung") == "below"
		ck.hang(
			ob,
			lambda p: max(
				held_top(p),
				sleeve_held(p) if long_ else 0.0,
				hood_held(p) if name == "hoodie" else 0.0,
				smooth01(S["hem"] - 0.004, S["hem"] + 0.006, p[2]) if below else 0.0,
			),
			lambda p: full * (smooth01(S["hem"], S["inner"]["hem"], p[2]) if below else smooth01(HANG_TOP, S["hem"], p[2])),
			FRAMES,
			**S.get("cloth", {}),
		)
		ck.run(FRAMES)
		ck.apply(ob, ob.modifiers["cloth"])
		if kit_shell:
			bpy.data.objects.remove(kit_shell, do_unlink=True)
			bottom_shell.collision.use = True
	built[name] = ob

# ---- out --------------------------------------------------------------------------
# The faces of him each is held by (its weights his there - streetwear.py).
HELD_BY = {
	"tee": {"torso", "neck", "upperR", "upperL"},
	"crew": {"torso", "neck", "upperR", "upperL", "foreR", "foreL"},
	"hoodie": {"torso", "neck", "upperR", "upperL", "foreR", "foreL"},
	**{j: {"torso", "neck", "upperR", "upperL", "foreR", "foreL"} for j in ("track", "bomber", "puffer", "varsity", "denim", "vest", "shooter")},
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
	return ck.of_a_piece(T, k, KIND.index("torso"))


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
	kind = kind_of(name, made[name], T)
	bf, bc = ck.bound_round(B, V, T, kind, HELD_BY[name], KIND)
	if name in BOTTOMS:
		dist = ck.edge_dist(V, T, lambda p: p[2] < HIP_U)
	else:
		dist = ck.edge_dist(V, T, lambda p: True)
	garments[name] = dict(V=V, T=T, kind=kind, part=np.full(len(V), PART[name]), dist=dist, bface=bf, bary=bc, made=made[name])
	if name == "hoodie":
		garments[name]["hood"] = hood_mark(made[name])
	if name in TOPS:
		# (How far off what it is worn over - see streetwear.py.)
		garments[name]["lies"] = np.array(garment_lies(TOP[name]))
		# (And how round that is, each way at each height: see rings_of.)
		garments[name]["under"] = under_rings(TOP[name].get("over"))[0]
	if name in TOPS and TOP[name].get("over"):
		# (Worn over his uniform: what of it to rest over - see streetwear.py.)
		garments[name]["over"] = np.array(TOP[name]["over"])
	if name in TOPS and TOP[name].get("inner"):
		garments[name]["mark"] = inner_mark(name, made[name])
		print(name, "worn over", int((garments[name]["mark"] < -0.1).sum()), "points", flush=True)
	print(name, "points", len(V), "faces", len(T), "kinds", sorted({KIND[k] for k in kind}), flush=True)
bpy.ops.wm.save_as_mainfile(filepath=os.path.join(OUT, "street.blend"))
np.savez(
	os.path.join(OUT, "street.npz"),
	names=np.array(list(garments)),
	ringsAt=RINGS,
	**{f"{g}_{k}": v for g, d in garments.items() for k, v in d.items()},
)
print("saved", OUT)
