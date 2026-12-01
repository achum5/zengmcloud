# A TOOL, not part of the game: the players' basketball shoe - a real
# shoe's shape round his foot (the body's own ankle and toe joints), not
# the rounded block the body was made with: its last (narrow heel, wide forefoot, the arch cut
# in, the toe a touch to the big toe's side), toe spring, the midsole's
# sidewall and the outsole's edge wrapped up round the toe, the heel
# counter, a padded collar dipping under his ankle bone and rolled in round
# his ankle, the tongue standing up the front of his ankle, the laces
# crossed over it, a pull tab.
#
# Everything in heights (his height 1), the right shoe in his own frame (f
# forward, s his left, u up); the left is its mirror. Each point is on one
# part of the shoe (PARTS) - no point shared by two, so each is painted as
# one thing (see sculptGl.ts shoePart) - and a point of its sole also says
# how far it is above the outsole's top edge (`tread`: below 0, outsole).
#
#   python3 tools/court3d-body/shoe.py out_dir [low|mid|high]
import math
import os
import sys

import numpy as np

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else sys.argv[1:]
OUT = argv[0] if argv else "."
CUT = argv[1] if len(argv) > 1 else "mid"
os.makedirs(OUT, exist_ok=True)

# (As meshBody.ts SHOE_PARTS has them: the same, in the same order.)
PARTS = ["upper", "sole", "lining", "tongue", "lace", "tab"]
P_UPPER, P_SOLE, P_LINING, P_TONGUE, P_LACE, P_TAB = range(len(PARTS))

# His right ankle (bodyMesh.meta.ts joints): the shoe is made round it.
ANKLE = np.array([0.0, -0.14679, 0.03])

# ---- the shoe's shape ---------------------------------------------------------
# Along it, heel (0) to toe (1): its back and its tip (f, from his ankle).
XH, XT = -0.047, 0.121
LEN = XT - XH


def interp(p, pts):
	"""A smooth curve through (p, value) points (monotone cubic)."""
	xs = np.array([q[0] for q in pts], float)
	ys = np.array([q[1] for q in pts], float)
	p = np.clip(np.asarray(p, float), xs[0], xs[-1])
	h = np.diff(xs)
	d = np.diff(ys) / h
	m = np.zeros_like(ys)
	safe = lambda v: np.where(v == 0, 1e-9, v)
	m[1:-1] = np.where(d[:-1] * d[1:] > 0, 2 / (1 / safe(d[:-1]) + 1 / safe(d[1:])), 0)
	m[0], m[-1] = d[0], d[-1]
	i = np.clip(np.searchsorted(xs, p) - 1, 0, len(h) - 1)
	t = (p - xs[i]) / h[i]
	t2, t3 = t * t, t * t * t
	return (2 * t3 - 3 * t2 + 1) * ys[i] + (t3 - 2 * t2 + t) * h[i] * m[i] + (-2 * t3 + 3 * t2) * ys[i + 1] + (t3 - t2) * h[i] * m[i + 1]


def smoothstep(a, b, x):
	t = np.clip((np.asarray(x, float) - a) / (b - a), 0, 1)
	return t * t * (3 - 2 * t)


# Half its width each side of the foot's line where the upper meets the
# sole - out (his little toe's side) and in (his arch's) - before its ends
# are rounded.
LAT = [(0.0, 0.0215), (0.12, 0.0245), (0.30, 0.0240), (0.45, 0.0245), (0.60, 0.0268), (0.72, 0.0284), (0.84, 0.0264), (0.93, 0.0222), (1.0, 0.0175)]
MED = [(0.0, 0.0215), (0.12, 0.0250), (0.30, 0.0236), (0.45, 0.0222), (0.60, 0.0262), (0.72, 0.0290), (0.84, 0.0282), (0.93, 0.0250), (1.0, 0.0200)]
HEEL_ROUND, TOE_ROUND = 0.10, 0.13


def round_end(p):
	p = np.asarray(p, float)
	e = np.ones_like(p)
	a = p < HEEL_ROUND
	e[a] = np.sqrt(np.clip(1 - ((HEEL_ROUND - p[a]) / HEEL_ROUND) ** 2, 0, 1))
	b = p > 1 - TOE_ROUND
	e[b] = np.sqrt(np.clip(1 - ((p[b] - (1 - TOE_ROUND)) / TOE_ROUND) ** 2.2, 0, 1))
	return e


def half_widths(p):
	e = round_end(p)
	return interp(p, LAT) * e, interp(p, MED) * e


# The foot's line: in from his ankle's under his leg (his leg leans in, his
# knees in over his feet), its toe to his big toe's side.
def center_y(p):
	return 0.0035 - 0.0023 * smoothstep(0.35, 0.6, p) + 0.0030 * smoothstep(0.72, 1.0, p)


# The floor under it: its heel rounded off, its toe sprung up.
def z_bottom(p):
	p = np.asarray(p, float)
	z = np.zeros_like(p)
	h = p < 0.07
	z[h] = 0.0035 * ((0.07 - p[h]) / 0.07) ** 2
	t = p > 0.62
	z[t] = 0.0088 * ((p[t] - 0.62) / 0.38) ** 2.1
	return z


# How thick its sole is: more at the heel.
def thick(p):
	return interp(p, [(0.0, 0.0158), (0.30, 0.0154), (0.62, 0.0120), (1.0, 0.0105)])


def z_mid(p):
	return z_bottom(p) + thick(p)


# Where its collar opens round his ankle and where it is laced up.
P_COLLAR = 0.465  # the top eyelets, in front of his ankle: laced from here to
P_THROAT = 0.70  # the toe box, closed over his toes from here
LACE_GAP = 0.0070  # half the gap between the eyestays

# The collar's top edge round his ankle, seen from above: round his leg,
# with room for its padding - from the back of his heel (s 0) round each
# side to the top eyelets (s 1), meeting the eyestays there. (His leg leans
# in: wider round it on the inside.)
COLLAR_BACK = -0.0295
COLLAR_FRONT = XH + P_COLLAR * LEN - 0.001
COLLAR_HW = {-1: 0.0245, 1: 0.0345}
_collar = {}
for _sgn, _hw in COLLAR_HW.items():
	_cy0, _cy1 = float(center_y(0.0)), float(center_y(P_COLLAR))
	_phi_end = math.asin(LACE_GAP / _hw)
	_ax = (COLLAR_FRONT - COLLAR_BACK) / (1 + math.cos(_phi_end))
	_collar[_sgn] = (_phi_end, _ax, COLLAR_BACK + _ax, _hw, _cy0, _cy1)


def collar_xy(s, sgn):
	phi_end, ax, xc, hw, cy0, cy1 = _collar[sgn]
	phi = math.pi - s * (math.pi - phi_end)
	cy = cy0 + (cy1 - cy0) * float(smoothstep(0.5, 1.0, s))
	return np.array([xc + ax * math.cos(phi), cy + sgn * hw * math.sin(phi)])


# How high its collar is round there (s as above): the heel up for its
# padding and pull tab, down under his ankle bone, up to the top eyelets.
CUTS = {
	"low": [(0.0, 0.054), (0.15, 0.055), (0.5, 0.045), (0.8, 0.051), (1.0, 0.060)],
	"mid": [(0.0, 0.066), (0.15, 0.067), (0.5, 0.0585), (0.8, 0.064), (1.0, 0.072)],
	"high": [(0.0, 0.086), (0.15, 0.087), (0.5, 0.083), (0.8, 0.085), (1.0, 0.089)],
}
COLLAR = CUTS[CUT]


def collar_z(s):
	return float(interp(s, COLLAR))


# The lace line, from the top eyelets down to the toe box.
def eyestay(p):
	z0 = collar_z(1.0)
	return interp(p, [(P_COLLAR, z0), ((P_COLLAR + P_THROAT) / 2, z0 - (z0 - 0.0515) * 0.6), (P_THROAT, 0.0515)])


# Over his toes: the toe box's top along the foot's line.
def ridge(p):
	return interp(p, [(P_THROAT, 0.0505), (0.78, 0.0455), (0.88, 0.0395), (0.95, 0.0335), (1.0, 0.0262)])


# How square the upper is round, station by station: its heel counter's
# walls straight up, rounder over his instep and toes (a superellipse's
# power: 2 round).
def squareness(p):
	return interp(p, [(0.0, 3.0), (0.3, 2.7), (0.48, 2.2), (1.0, 2.15)])


# ---- stations along it ---------------------------------------------------------
S = 22
u = np.linspace(0, 1, S + 1)
# (Closer together at its ends, where it rounds.)
PS = 0.7 * (0.5 - 0.5 * np.cos(np.pi * u)) + 0.3 * u
K = 6  # rows up the upper

verts = []
faces = []  # (indices, part)
tread = {}  # sole point: how far above the outsole's edge


def vid(v):
	verts.append(np.asarray(v, float))
	return len(verts) - 1


def copy(ids):
	return [vid(verts[i].copy()) for i in ids]


def quad(a, b, c, d, part):
	faces.append(((a, b, c, d), part))


def tri(a, b, c, part):
	faces.append(((a, b, c), part))


lat_w, med_w = half_widths(PS)
XS = XH + PS * LEN
ZM = z_mid(PS)
ZB = z_bottom(PS)
CY = center_y(PS)


def collar_s(p):
	return min(1.0, p / P_COLLAR)


def column_end(i, sgn):
	"""Where the upper's column at station i ends (x, y, z), and whether it
	is closed (the toe box: both sides meet over his toes)."""
	p = PS[i]
	if p >= P_THROAT:
		return np.array([XS[i], CY[i], ridge(p)]), True
	if p >= P_COLLAR:
		return np.array([XS[i], CY[i] + sgn * LACE_GAP, eyestay(p)]), False
	s = collar_s(p)
	xy = collar_xy(s, sgn)
	return np.array([xy[0], xy[1], collar_z(s)]), False


def arc(base, end, n, k):
	"""Row k of a column from `base` up round to `end`: a quarter
	superellipse, straight up from the sole and over to its top."""
	th = k / (K - 1) * math.pi / 2
	c = math.cos(th) ** (2 / n)
	s_ = math.sin(th) ** (2 / n)
	xy = end[:2] + (base[:2] - end[:2]) * c
	return np.array([xy[0], xy[1], base[2] + (end[2] - base[2]) * s_])


def column(i, sgn):
	p = PS[i]
	w = med_w[i] if sgn > 0 else lat_w[i]
	base = np.array([XS[i], CY[i] + sgn * w, ZM[i] - 0.0006])
	end, closed = column_end(i, sgn)
	pts = []
	for k in range(K):
		q = arc(base, end, squareness(p), k)
		a = k / (K - 1)
		if not closed and p < P_COLLAR and a > 0.55:
			# (The collar's padding, round the top.)
			q[1] += sgn * 0.0024 * math.sin(math.pi * (a - 0.55) / 0.45) ** 0.7
		pts.append(q)
	return pts, closed


def end_column(i):
	"""The heel's back and the toe's tip: along the foot's line."""
	p = PS[i]
	base = np.array([XS[i], CY[i], ZM[i] - 0.0006])
	if i == 0:
		end = np.array([COLLAR_BACK, CY[i], collar_z(0.0)])
		pts = []
		for k in range(K):
			q = arc(base, end, squareness(0.0), k)
			a = k / (K - 1)
			# (The heel bone's round low down; the padding behind his
			# Achilles up top.)
			q[0] -= 0.0012 * math.sin(math.pi * a) * (1 - a) + 0.0018 * math.sin(math.pi * max(0.0, a - 0.55) / 0.45) ** 0.7
			pts.append(q)
		return pts
	end = np.array([XS[i] - 0.0018, CY[i], ridge(1.0)])
	return [arc(base, end, 2.0, k) for k in range(K)]


# ---- the upper -------------------------------------------------------------------
# Columns round it: heel, out side heel to toe, toe, in side toe to heel.
heel_col = [vid(q) for q in end_column(0)]
closed_at, lat_cols, med_cols = {}, {}, {}
for i in range(1, S):
	pts, closed = column(i, -1)
	lat_cols[i] = [vid(q) for q in pts]
	closed_at[i] = closed
toe_col = [vid(q) for q in end_column(S)]
for i in range(1, S):
	med_cols[i] = [vid(q) for q in column(i, 1)[0]]
order = [heel_col] + [lat_cols[i] for i in range(1, S)] + [toe_col] + [med_cols[i] for i in range(S - 1, 0, -1)]
for c in range(len(order)):
	a, b = order[c], order[(c + 1) % len(order)]
	for k in range(K - 1):
		quad(a[k], b[k], b[k + 1], a[k + 1], P_UPPER)
# (Over the toe box its two sides' tops are one point.)
first_closed = min(i for i in range(1, S) if closed_at[i])
same = {med_cols[i][-1]: lat_cols[i][-1] for i in range(first_closed, S)}
# (The throat's front: the last laced station's tops to the toe box's.)
last_open = first_closed - 1
tri(lat_cols[last_open][-1], lat_cols[first_closed][-1], med_cols[last_open][-1], P_UPPER)
tri(med_cols[last_open][-1], lat_cols[first_closed][-1], med_cols[first_closed][-1], P_UPPER)

# The open top - the collar and the eyestays - rolled in over its padding,
# down inside round his ankle: its lining (points of its own).
open_st = [i for i in range(1, S) if not closed_at[i]]
edge_lat = [heel_col[-1]] + [lat_cols[i][-1] for i in open_st]
edge_med = [heel_col[-1]] + [med_cols[i][-1] for i in open_st]
# (His leg's middle, round the collar.)
LEG_Y = 0.0085
LINING_ROWS = ((0.0038, 0.0018), (0.0044, 0.0180))


def lining(ids):
	rows = [copy(ids)]
	for inset, drop in LINING_ROWS:
		row = []
		for v in ids:
			P = verts[v]
			# (In toward his leg; down the throat, toward its middle.)
			to = LEG_Y if P[0] < COLLAR_FRONT - 0.002 else float(center_y((P[0] - XH) / LEN))
			d = np.array([0.0, to - P[1], 0.0])
			if abs(d[1]) < 1e-6:
				d = np.array([1.0, 0.0, 0.0])
			d /= np.linalg.norm(d)
			row.append(vid(P + d * inset - np.array([0, 0, drop])))
		rows.append(row)
	return rows


lat_l = lining(edge_lat)
med_l = lining(edge_med)
for r in range(len(med_l)):
	med_l[r][0] = lat_l[r][0]
for rows, flip in ((lat_l, False), (med_l, True)):
	for r in range(len(rows) - 1):
		for j in range(len(rows[r]) - 1):
			a, b = rows[r][j], rows[r][j + 1]
			c, d = rows[r + 1][j + 1], rows[r + 1][j]
			if flip:
				quad(a, d, c, b, P_LINING)
			else:
				quad(a, b, c, d, P_LINING)

# ---- the sole -------------------------------------------------------------------
# Rings round it, bottom to top: its tread's edge, the outsole's rounded
# edge, its top edge, the midsole's fullest, its lip tucked in under the
# upper.
SOLE_ROWS = [
	# (how much wider than the upper's line, how far up the sole)
	(-0.0005, 0.0),
	(0.0018, 0.16),
	(0.0028, 0.50),
	(0.0022, 1.0),
	(0.0003, 1.05),
]


# How far up its sole the outsole comes: a third of the way, up round the
# toe (its toe bumper) and a little up the heel.
def tread_top(p):
	return 0.30 + 0.75 * smoothstep(0.91, 0.995, p) + 0.12 * (1 - smoothstep(0.0, 0.08, p))


def sole_point(i, side, grow, up):
	if side == 0:
		x = XS[i] + (-grow if i == 0 else grow)
		y = CY[i]
	else:
		w = med_w[i] if side > 0 else lat_w[i]
		x = XS[i]
		y = CY[i] + side * (w + grow)
	return np.array([x, y, ZB[i] + thick(PS[i]) * up])


sole_rings = []
for grow, up in SOLE_ROWS:
	stations = [(0, 0)] + [(i, -1) for i in range(1, S)] + [(S, 0)] + [(i, 1) for i in range(S - 1, 0, -1)]
	r = []
	for i, side in stations:
		v = vid(sole_point(i, side, grow, up))
		tread[v] = up - tread_top(PS[i])
		r.append(v)
	sole_rings.append(r)
NS = len(sole_rings[0])
for k in range(len(SOLE_ROWS) - 1):
	a, b = sole_rings[k], sole_rings[k + 1]
	for c in range(NS):
		d = (c + 1) % NS
		quad(a[c], a[d], b[d], b[c], P_SOLE)


# Its bottom (the outsole): across it. (Inside, under his foot, nothing:
# his leg fills the collar.)
def cap(r, part, down):
	lat = r[1:S]
	med = r[S + 1 :][::-1]
	heel, toe_ = r[0], r[S]
	if down:
		tri(heel, med[0], lat[0], part)
		for i in range(S - 2):
			quad(lat[i], med[i], med[i + 1], lat[i + 1], part)
		tri(lat[-1], med[-1], toe_, part)
	else:
		tri(heel, lat[0], med[0], part)
		for i in range(S - 2):
			quad(lat[i], lat[i + 1], med[i + 1], med[i], part)
		tri(lat[-1], toe_, med[-1], part)


cap(sole_rings[0], P_SOLE, True)

# ---- the tongue -------------------------------------------------------------------
# Padded, from under the laces at the toe box up the front of his ankle,
# standing up past the top eyelets.
TW = 0.0128
# (Its line, toe to top: down the throat under the laces to the top
# eyelets, then up the front of his ankle.)
path = []
for p in np.linspace(P_THROAT + 0.02, P_COLLAR, 6):
	path.append((XH + p * LEN, float(eyestay(min(p, P_THROAT))) - 0.0016, float(p)))
x1, z1, _ = path[-1]
path.append((x1 - 0.0012, z1 + 0.0065, P_COLLAR))
path.append((x1 - 0.0026, z1 + 0.0125, P_COLLAR))
NT = len(path)
tongue_top, tongue_bot = [], []
for j, (x, z, p) in enumerate(path):
	a = j / (NT - 1)
	up = j >= NT - 2
	w = TW * (1.0 if not up else 1.05)
	cy = float(center_y(p))
	ys = np.linspace(-w, w, 5) + cy
	puff = (0.0024 if not up else 0.0034) * (1 - np.linspace(-1, 1, 5) ** 2)
	if up:
		# (Standing up: its face forward, padded out.)
		tongue_top.append([vid(np.array([x + pf, y, z])) for y, pf in zip(ys, puff)])
		tongue_bot.append([vid(np.array([x - 0.0034, y, z - 0.001 * (j - NT + 3)])) for y in ys])
	else:
		tongue_top.append([vid(np.array([x, y, z + pf])) for y, pf in zip(ys, puff)])
		tongue_bot.append([vid(np.array([x - 0.0012 * a, y, z - 0.0034])) for y in ys])
for j in range(NT - 1):
	for k in range(4):
		quad(tongue_top[j][k], tongue_top[j][k + 1], tongue_top[j + 1][k + 1], tongue_top[j + 1][k], P_TONGUE)
		quad(tongue_bot[j][k], tongue_bot[j + 1][k], tongue_bot[j + 1][k + 1], tongue_bot[j][k + 1], P_TONGUE)
	quad(tongue_top[j][0], tongue_top[j + 1][0], tongue_bot[j + 1][0], tongue_bot[j][0], P_TONGUE)
	quad(tongue_top[j][4], tongue_bot[j][4], tongue_bot[j + 1][4], tongue_top[j + 1][4], P_TONGUE)
for k in range(4):
	j = NT - 1
	quad(tongue_top[j][k], tongue_top[j][k + 1], tongue_bot[j][k + 1], tongue_bot[j][k], P_TONGUE)

# ---- the laces -------------------------------------------------------------------
# Across the throat, eyestay to eyestay, crossed: each a flat strip, a
# little thick.
NE = 6  # eyelets up each side


def bar(A, B, wide=0.0017, thin=0.0006, part=P_LACE):
	A, B = np.asarray(A, float), np.asarray(B, float)
	d = (B - A) / np.linalg.norm(B - A)
	sx = np.cross(d, np.array([0.0, 0.0, 1.0]))
	sx /= np.linalg.norm(sx)
	sz = np.cross(sx, d)
	# (Its long way across: across his foot, flat on top of it.)
	ra, rb = [], []
	for k in range(4):
		ang = k * math.pi / 2 + math.pi / 4
		o = sx * math.cos(ang) * wide * 1.414 + sz * math.sin(ang) * thin * 1.414
		ra.append(vid(A + o))
		rb.append(vid(B + o))
	for k in range(4):
		k2 = (k + 1) % 4
		quad(ra[k], rb[k], rb[k2], ra[k2], part)
	# (Closed at its ends: so a body drawn coarser - him far off - can let
	# it go, as it can't the open edge of a part.)
	quad(ra[3], ra[2], ra[1], ra[0], part)
	quad(rb[0], rb[1], rb[2], rb[3], part)


def eyelet(j, sgn):
	a = j / (NE - 1)
	p = P_COLLAR + 0.015 + a * (P_THROAT - P_COLLAR - 0.04)
	return np.array([XH + p * LEN, float(center_y(p)) + sgn * (LACE_GAP + 0.0014), eyestay(p) + 0.0004])


for j in range(NE - 1):
	lift = np.array([0, 0, 0.0010])
	bar(eyelet(j, -1), eyelet(j + 1, 1) + lift)
	bar(eyelet(j, 1) + lift, eyelet(j + 1, -1) + lift * 2)
bar(eyelet(0, -1) + np.array([0, 0, 0.0006]), eyelet(0, 1) + np.array([0, 0, 0.0006]))

# ---- the pull tab -------------------------------------------------------------------
hb = verts[heel_col[-1]]
TAB_W = 0.0034
tab = [
	vid(hb + np.array([0.0010, -TAB_W, -0.007])),
	vid(hb + np.array([0.0010, TAB_W, -0.007])),
	vid(hb + np.array([-0.0018, TAB_W, 0.0072])),
	vid(hb + np.array([-0.0018, -TAB_W, 0.0072])),
	vid(hb + np.array([0.0030, -TAB_W, -0.007])),
	vid(hb + np.array([0.0030, TAB_W, -0.007])),
	vid(hb + np.array([0.0006, TAB_W, 0.0072])),
	vid(hb + np.array([0.0006, -TAB_W, 0.0072])),
]
quad(tab[0], tab[1], tab[2], tab[3], P_TAB)
quad(tab[4], tab[7], tab[6], tab[5], P_TAB)
quad(tab[3], tab[2], tab[6], tab[7], P_TAB)
quad(tab[0], tab[3], tab[7], tab[4], P_TAB)
quad(tab[1], tab[5], tab[6], tab[2], P_TAB)

# ---- out ----------------------------------------------------------------------------
V = np.array(verts)
F = [list(f) for f, _ in faces]
part_f = np.array([p for _, p in faces], np.int64)
remap = np.arange(len(V))
for a, b in same.items():
	remap[a] = b
F = [[int(remap[i]) for i in f] for f in F]
# Each point's part (and every face's points of one part).
part_v = np.full(len(V), -1)
for f, p in zip(F, part_f):
	for i in f:
		assert part_v[i] in (-1, p), f"point {i} on two parts"
		part_v[i] = p
tread_v = np.zeros(len(V))
for v, t in tread.items():
	tread_v[remap[v]] = t
used = np.unique([i for f in F for i in f])
new = -np.ones(len(V), int)
new[used] = np.arange(len(used))
V, part_v, tread_v = V[used], part_v[used], tread_v[used]
F = [[int(new[i]) for i in f] for f in F]
# Placed on his foot: the foot's line through his ankle.
V[:, 0] += ANKLE[0]
V[:, 1] += ANKLE[1]

# The shoe's top along it, heel to toe (of its highest), for its pictures
# (see shoeArt.ts SHOE_PROFILE): the collar, the lace line, the toe box.
prof = []
for p in np.linspace(0, 1, 11):
	if p >= P_THROAT:
		prof.append(float(ridge(p)))
	elif p >= P_COLLAR:
		prof.append(float(eyestay(p)) + 0.0015)
	else:
		# (The collar's highest round there: its back, or its sides.)
		x = XH + p * LEN
		prof.append(max([collar_z(s) for s in np.linspace(0, 1, 41) if collar_xy(s, 1)[0] <= x + 0.004] or [collar_z(0.0)]))
prof = np.array(prof)

tris = []
tri_part = []
for f, p in zip(F, part_f):
	tris.append([f[0], f[1], f[2]])
	tri_part.append(p)
	if len(f) == 4:
		tris.append([f[0], f[2], f[3]])
		tri_part.append(p)
np.savez(
	f"{OUT}/shoe-{CUT}.npz",
	V=V,
	F=np.array([f + ([-1] if len(f) == 3 else []) for f in F], np.int64),
	part=part_f,
	parts=np.array(PARTS),
	part_v=part_v,
	tread_v=tread_v,
	tris=np.array(tris, np.int64),
	tri_part=np.array(tri_part, np.int64),
	profile=prof,
	length=np.array([XH, XT]),
)
print(f"shoe {CUT}: {len(V)} points, {len(tris)} triangles, top {prof.max():.4f}, profile {np.round(prof / prof.max(), 3).tolist()}")
