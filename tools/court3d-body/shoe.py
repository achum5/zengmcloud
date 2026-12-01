# A TOOL, not part of the game: the players' basketball shoes, built in
# Blender, round the baked body's own foot and leg.
#
# One shoe, made point for point the same four ways (its cuts), so the
# court can carry one and move its points to make any of the others:
#
#   mid     today's basketball shoe: a cupsole - its midsole up round the
#           heel, flared out under it, a groove round it, the outsole's
#           rubber up over the toe - a toe box, a mudguard round it, a heel
#           counter, eyestays, a padded collar dipping under his ankle bone
#           and fitted round his leg as it is there, a padded tongue,
#           crossed laces tied in a bow, a pull tab
#   low     the same cut down under his ankle bone
#   high    the same cut up over his ankle
#   canvas  the old canvas high-top: a thin flat rubber sole and its
#           foxing, a rubber toe cap, little padding, a narrow toe
#
# Everything in heights (his height 1), the right shoe in his own frame (f
# forward, s his left, u up); the left is its mirror. Each point is on one
# part of the shoe (PARTS) - no point shared by two, so each is painted as
# one thing (see sculptGl.ts shoePart) - and says more of where it is on
# it (`tread`): on its sole, how far above the outsole's top edge (below
# 0, the outsole); on a panel, which panel. And on the sole how far up it
# it is (`up`: 0 its bottom, 1 its top) - where the canvas shoe's foxing
# stripe goes.
#
#   blender -b --factory-startup --python tools/court3d-body/shoe.py -- out_dir bodyMesh.data.ts
#
# writes out_dir/shoe-{mid,low,high,canvas}.npz, and prints each one's top
# and profile for shoeArt.ts.
import math
import os
import sys

import numpy as np

argv = sys.argv[sys.argv.index("--") + 1 :] if "--" in sys.argv else sys.argv[1:]
OUT = argv[0] if argv else "."
BODY = argv[1] if len(argv) > 1 else "src/ui/views/LiveGame/court3d/bodyMesh.data.ts"
ONLY = argv[2].split(",") if len(argv) > 2 else None
os.makedirs(OUT, exist_ok=True)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rest  # noqa: E402

try:
	import bpy  # noqa: F401
except ImportError:  # (the laces are swept in Blender: see lace_mesh)
	bpy = None

# (As meshBody.ts SHOE_PARTS has them: the same, in the same order.)
PARTS = ["upper", "sole", "lining", "tongue", "lace", "tab", "panel", "eyelet"]
P_UPPER, P_SOLE, P_LINING, P_TONGUE, P_LACE, P_TAB, P_PANEL, P_EYELET = range(len(PARTS))
# Which panel a panel's point is on (its `tread`; see meshBody.ts
# SHOE_PANEL).
PANELS = {"toe": 1, "heel": 2, "stay": 3}

# ---- the body it goes on ---------------------------------------------------------
B = rest.Body(BODY)
ANKLE = B.J["ankleR"]
FOOT = float(B.J["toeR"][0] - ANKLE[0])
# Along it, heel to toe, of the way from his ankle to his toe (meshBody.ts
# SHOE_ALONG).
ALONG = (-0.435, 1.12)
XH, XT = ALONG[0] * FOOT, ALONG[1] * FOOT
LEN = XT - XH


# His leg as it goes into the shoe: its outline round, height by height,
# from the middle of it (sliced from the baked body's own shin).
def _leg():
	k = B.KINDS.index("shinR")
	T = B.tris[B.kind == k]
	P = B.P - np.array([ANKLE[0], ANKLE[1], 0.0])
	zs = np.arange(0.044, 0.1301, 0.002)
	angs = np.linspace(0, 2 * np.pi, 73)[:-1]
	cen = np.zeros((len(zs), 2))
	rad = np.zeros((len(zs), len(angs)))
	for zi, z in enumerate(zs):
		segs = []
		for t in T:
			q = P[t]
			d = q[:, 2] - z
			pts = []
			for a, b in ((0, 1), (1, 2), (2, 0)):
				if (d[a] < 0) != (d[b] < 0):
					s = d[a] / (d[a] - d[b])
					pts.append((q[a] + (q[b] - q[a]) * s)[:2])
			if len(pts) == 2:
				segs.append(pts)
		S = np.array(segs)
		if len(S) < 6:
			cen[zi] = np.nan
			continue
		flat = S.reshape(-1, 2)
		c = (flat.min(0) + flat.max(0)) / 2
		cen[zi] = c
		# (Out along each way from its middle: the farthest of it there.)
		for ai, ang in enumerate(angs):
			d = np.array([math.cos(ang), math.sin(ang)])
			best = 0.0
			for a, b in S:
				e = b - a
				den = d[0] * -e[1] - d[1] * -e[0]
				if abs(den) < 1e-12:
					continue
				w = a - c
				t = (w[0] * -e[1] - w[1] * -e[0]) / den
				u = (d[0] * w[1] - d[1] * w[0]) / den
				if t > 0 and -1e-6 <= u <= 1 + 1e-6:
					best = max(best, t)
			rad[zi, ai] = best
	# (Under where the shin is whole round - its open end slants, and its
	# last ring is drawn in under the old shoe's collar - as it is there.)
	ok = ~np.isnan(cen[:, 0])
	whole = ok & (np.nan_to_num(rad.min(axis=1)) > 0.6 * np.nanmedian(rad[ok]))
	first = np.argmax(whole)
	cen[:first] = cen[first]
	rad[:first] = rad[first]
	return zs, angs, cen, rad


LEG_Z, LEG_A, LEG_C, LEG_R = _leg()


def leg_at(z):
	"""His leg's middle (f, s from his ankle) at height z, and its outline's
	reach each way round (LEG_A)."""
	z = float(np.clip(z, LEG_Z[0], LEG_Z[-1]))
	i = min(len(LEG_Z) - 2, int((z - LEG_Z[0]) / (LEG_Z[1] - LEG_Z[0])))
	t = (z - LEG_Z[i]) / (LEG_Z[1] - LEG_Z[0])
	return LEG_C[i] * (1 - t) + LEG_C[i + 1] * t, LEG_R[i] * (1 - t) + LEG_R[i + 1] * t


def leg_reach(z, ang):
	c, r = leg_at(z)
	a = (ang % (2 * np.pi)) / (LEG_A[1] - LEG_A[0])
	i = int(a) % len(LEG_A)
	t = a - int(a)
	return c, r[i] * (1 - t) + r[(i + 1) % len(LEG_A)] * t


# ---- a smooth curve, a smooth step ----------------------------------------------------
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


def bump(a, b, x):
	"""0 outside a - b, 1 in its middle, smooth."""
	x = np.asarray(x, float)
	return smoothstep(a, (a + b) / 2, x) * (1 - smoothstep((a + b) / 2, b, x))


# ---- the cuts -------------------------------------------------------------------------
# What differs from one cut to another: how high its collar is round his
# ankle, heel (0) round each side to the top eyelets (1); how thick its
# padding; its sole; its toe.
CUT_OF = {
	"mid": dict(
		collar=[(0.0, 0.066), (0.15, 0.067), (0.5, 0.0585), (0.8, 0.064), (1.0, 0.072)],
	),
	"low": dict(
		collar=[(0.0, 0.054), (0.15, 0.055), (0.5, 0.045), (0.8, 0.051), (1.0, 0.060)],
	),
	"high": dict(
		collar=[(0.0, 0.088), (0.15, 0.087), (0.5, 0.083), (0.8, 0.085), (1.0, 0.089)],
	),
	"canvas": dict(
		collar=[(0.0, 0.085), (0.15, 0.085), (0.5, 0.082), (0.8, 0.084), (1.0, 0.087)],
		canvas=True,
	),
}
ORDER = ["mid", "low", "high", "canvas"]


class Cut:
	def __init__(self, name):
		c = CUT_OF[name]
		self.name = name
		self.canvas = c.get("canvas", False)
		cv = self.canvas
		self.COLLAR = c["collar"]
		# Its padding round the collar (thickness), and its sides' pillows
		# under his ankle bones.
		self.PAD = 0.0012 if cv else 0.0040
		self.PILLOW = 0.0 if cv else 0.0016
		# Half its width each side of the foot's line where the upper meets
		# the sole - out (his little toe's side) and in (his arch's).
		w = 0.94 if cv else 1.0
		self.LAT = [(p, v * w) for p, v in [(0.0, 0.0215), (0.12, 0.0245), (0.30, 0.0238), (0.45, 0.0243), (0.60, 0.0266), (0.72, 0.0282), (0.84, 0.0262), (0.93, 0.0220), (1.0, 0.0175)]]
		self.MED = [(p, v * w) for p, v in [(0.0, 0.0215), (0.12, 0.0250), (0.30, 0.0234), (0.45, 0.0220), (0.60, 0.0260), (0.72, 0.0288), (0.84, 0.0282), (0.93, 0.0252), (1.0, 0.0204)]]
		self.HEEL_ROUND = 0.10
		self.TOE_ROUND = 0.17 if cv else 0.13
		# The sole: how thick (heel to toe), the floor under it (its heel
		# rounded off, its toe sprung up), how far it rises up round the heel
		# and the arch, how far out it flares past the upper.
		self.THICK = [(0.0, 0.0128), (0.5, 0.0121), (1.0, 0.0117)] if cv else [(0.0, 0.0160), (0.30, 0.0155), (0.62, 0.0121), (1.0, 0.0106)]
		self.HEEL_UP = 0.0012 if cv else 0.0035
		self.TOE_SPRING = 0.0042 if cv else 0.0088
		self.WRAP = 0.0 if cv else 1.0
		self.FLARE = 0.25 if cv else 1.0
		# Over his toes: the toe box's top along the foot's line.
		self.RIDGE = (
			[(0.70, 0.0395), (0.78, 0.0355), (0.88, 0.0305), (0.95, 0.0262), (1.0, 0.0215)]
			if cv
			else [(0.70, 0.0425), (0.78, 0.0380), (0.88, 0.0322), (0.95, 0.0275), (1.0, 0.0228)]
		)
		# The lace line, top eyelets to toe box: down to here at the throat.
		self.THROAT_Z = 0.0405 if cv else 0.0435
		# How square the upper is round, station by station.
		self.SQUARE = [(0.0, 3.0), (0.3, 2.7), (0.48, 2.3), (1.0, 2.2)] if not cv else [(0.0, 3.2), (0.3, 3.0), (0.48, 2.6), (1.0, 2.4)]

	# -- the last, the sole --------------------------------------------------------
	def round_end(self, p):
		p = np.asarray(p, float)
		e = np.ones_like(p)
		a = p < self.HEEL_ROUND
		e[a] = np.sqrt(np.clip(1 - ((self.HEEL_ROUND - p[a]) / self.HEEL_ROUND) ** 2, 0, 1))
		b = p > 1 - self.TOE_ROUND
		e[b] = np.sqrt(np.clip(1 - ((p[b] - (1 - self.TOE_ROUND)) / self.TOE_ROUND) ** 2.2, 0, 1))
		return e

	def half_width(self, p, sgn):
		return interp(p, self.MED if sgn > 0 else self.LAT) * self.round_end(p)

	def center_y(self, p):
		return 0.0035 - 0.0023 * smoothstep(0.35, 0.6, p) + 0.0030 * smoothstep(0.72, 1.0, p)

	def z_bottom(self, p):
		p = np.asarray(p, float)
		z = np.zeros_like(p)
		h = p < 0.07
		z[h] = self.HEEL_UP * ((0.07 - p[h]) / 0.07) ** 2
		t = p > 0.62
		z[t] = self.TOE_SPRING * ((p[t] - 0.62) / 0.38) ** 2.1
		return z

	def thick(self, p):
		return interp(p, self.THICK)

	def wrap(self, p, sgn):
		"""How far up past its footbed the sole comes: round his heel (a
		cupsole's heel cup), under his arch, out under his little toe."""
		p = np.asarray(p, float)
		w = 0.0052 * (1 - smoothstep(0.03, 0.34, p))
		if sgn > 0:
			w = w + 0.0018 * bump(0.30, 0.62, p)
		elif sgn < 0:
			w = w + 0.0010 * bump(0.55, 0.88, p)
		return w * self.WRAP

	def sole_top(self, p, sgn):
		return self.z_bottom(p) + self.thick(p) + self.wrap(p, sgn)

	# -- the collar -------------------------------------------------------------------
	def collar_z(self, s):
		return float(interp(s, self.COLLAR))

	def eyestay(self, p):
		z0 = self.collar_z(1.0)
		return interp(p, [(P_COLLAR, z0), ((P_COLLAR + P_THROAT) / 2, z0 - (z0 - self.THROAT_Z) * 0.6), (P_THROAT, self.THROAT_Z)])

	def ridge(self, p):
		return interp(p, self.RIDGE)

	def squareness(self, p):
		return interp(p, self.SQUARE)

	def collar_xy(self, s, sgn, inset=0.0):
		"""The collar's top edge round his ankle, seen from above (s 0 the back
		of his heel round to 1 the top eyelets): round his leg as it is at the
		collar's height there, with room for its padding (`inset` in from
		that, toward his leg)."""
		z = self.collar_z(s)
		# (Round him: from straight back (pi) round his side to the front.)
		front = np.array([COLLAR_FRONT, float(self.center_y(P_COLLAR)) + sgn * LACE_GAP])
		ang = math.pi - s * math.pi * 0.86
		dirn = np.array([math.cos(ang), sgn * math.sin(ang)])
		c, r = leg_reach(z, math.atan2(dirn[1], dirn[0]))
		pad = LEG_GAP + self.PAD * (1 - 0.45 * float(smoothstep(0.75, 1.0, s))) - inset
		pt = c + dirn * (r + pad)
		# (Toward the top eyelets its last stretch is drawn to them.)
		k = float(smoothstep(0.72, 1.0, s))
		return pt * (1 - k) + front * k


# Where its collar opens round his ankle and where it is laced up (along
# it, heel 0 to toe 1).
P_COLLAR = 0.465  # the top eyelets, in front of his ankle: laced from here to
P_THROAT = 0.70  # the toe box, closed over his toes from here
LACE_GAP = 0.0068  # half the gap between the eyestays
COLLAR_FRONT = XH + P_COLLAR * LEN - 0.001
# (Between his leg - his sock - and the shoe's lining.)
LEG_GAP = 0.0012
# How far down inside the upper its lining goes from the collar, and how far
# in from the upper there.
LINING_DEEP = 0.030
# (Down the upper, how far its push out from his leg fades away.)
LEG_FADE = 0.014
LINING_IN = 0.0025

# ---- stations along it, rows up it --------------------------------------------------------
S = 24
_u = np.linspace(0, 1, S + 1)
# (Closer together at its ends, where it rounds.)
PS = 0.66 * (0.5 - 0.5 * np.cos(np.pi * _u)) + 0.34 * _u
K = 9  # rows up the upper
# (Closer together low down - where it turns up off the sole - and at the
# top, where it rolls over its padding.)
_a = np.linspace(0, 1, K)
AS = 0.5 * _a + 0.5 * (0.5 - 0.5 * np.cos(np.pi * _a))


FLIPS = {"made": [], "replay": None}


class Mesh:
	def __init__(self):
		self.V = []
		self.F = []  # (indices, part)
		self.tread = {}
		self.up = {}

	def v(self, p):
		self.V.append(np.asarray(p, float))
		return len(self.V) - 1

	def quad(self, a, b, c, d, part):
		self.F.append(((a, b, c, d), part))

	def tri(self, a, b, c, part):
		self.F.append(((a, b, c), part))

	def orient(self, f0, ref=None, inward=False):
		"""The faces made since f0 turned all one way: out of the shoe - away
		from ref(point) - or, with no ref, out of what they close round."""
		if f0 >= len(self.F):
			return
		tot = 0.0
		cen_all = np.mean([self.V[i] for f, _ in self.F[f0:] for i in f], axis=0)
		for f, _ in self.F[f0:]:
			P = [self.V[i] for i in f]
			n = np.cross(P[1] - P[0], P[2] - P[0])
			if len(P) == 4:
				n = n + np.cross(P[2] - P[0], P[3] - P[0])
			c = np.mean(P, axis=0)
			tot += float(np.dot(n, c - (ref(c) if ref else cen_all)))
		# (Decided on the mid shoe, and each other cut turned the same: so
		# every cut has the same faces.)
		if FLIPS["replay"] is None:
			flip = (tot < 0) != inward
			FLIPS["made"].append(flip)
		else:
			flip = FLIPS["replay"].pop(0)
		if flip:
			self.F[f0:] = [(tuple(f[::-1]), p) for f, p in self.F[f0:]]

	def match(self, f0, f1=None, same=None):
		"""The faces f0 - f1 turned to go round the way the faces they meet go
		(each edge they share gone along the other way)."""
		f1 = len(self.F) if f1 is None else f1
		look = (lambda i: i) if same is None else (lambda i: same.get(i, i))
		other = set()
		for k, (f, _) in enumerate(self.F):
			if f0 <= k < f1:
				continue
			f = [look(i) for i in f]
			for j in range(len(f)):
				other.add((f[j], f[(j + 1) % len(f)]))
		agree = clash = 0
		for f, _ in self.F[f0:f1]:
			f = [look(i) for i in f]
			for j in range(len(f)):
				e = (f[j], f[(j + 1) % len(f)])
				clash += e in other
				agree += (e[1], e[0]) in other
		assert agree + clash > 0, "faces that meet none"
		if FLIPS["replay"] is None:
			flip = clash > agree
			FLIPS["made"].append(flip)
		else:
			flip = FLIPS["replay"].pop(0)
		if flip:
			self.F[f0:f1] = [(tuple(f[::-1]), p) for f, p in self.F[f0:f1]]

	def grid(self, rows, part, flip=False, close=False):
		"""Quads between each row of points and the next (each row a list of
		indices, all as long)."""
		for r in range(len(rows) - 1):
			a, b = rows[r], rows[r + 1]
			n = len(a) if close else len(a) - 1
			for j in range(n):
				j2 = (j + 1) % len(a)
				if flip:
					self.quad(a[j], b[j], b[j2], a[j2], part)
				else:
					self.quad(a[j], a[j2], b[j2], b[j], part)


def build(cut):
	C = Cut(cut)
	M = Mesh()
	XS = XH + PS * LEN
	CY = C.center_y(PS)

	# (A point inside the shoe under any point of it: on the foot's line.)
	def axis(c):
		x = float(np.clip(c[0], XH + 0.03, XT - 0.035))
		return np.array([x, float(C.center_y((x - XH) / LEN)), 0.026])

	# ---- the upper -------------------------------------------------------------
	# A column up from the sole at each station, each side: a quarter of a
	# rounded square from where it meets the sole (`base`) up and over to
	# its top (`end`): the collar, the eyestay, or the toe box's ridge.
	def column_end(i, sgn):
		p = PS[i]
		if p >= P_THROAT:
			return np.array([XS[i], CY[i], float(C.ridge(p))]), True
		if p >= P_COLLAR:
			return np.array([XS[i], CY[i] + sgn * LACE_GAP, float(C.eyestay(p))]), False
		s = min(1.0, p / P_COLLAR)
		xy = C.collar_xy(s, sgn)
		return np.array([xy[0], xy[1], C.collar_z(s)]), False

	def base_of(i, sgn):
		p = PS[i]
		w = float(C.half_width(p, sgn))
		return np.array([XS[i], CY[i] + sgn * w, float(C.sole_top(p, sgn)) - 0.0004])

	def column(i, sgn):
		p = PS[i]
		base = base_of(i, sgn)
		end, closed = column_end(i, sgn)
		if i == 0:
			end = np.array([float(C.collar_xy(0.0, 1)[0]), CY[0], C.collar_z(0.0)])
		if i == S:
			end = np.array([XS[i] - 0.0020, CY[i], float(C.ridge(1.0))])
		n = float(C.squareness(p)) if i < S else 2.0
		pts = []
		for a in AS:
			th = a * math.pi / 2
			cc = math.cos(th) ** (2 / n)
			ss = math.sin(th) ** (2 / n)
			q = np.empty(3)
			q[:2] = end[:2] + (base[:2] - end[:2]) * cc
			q[2] = base[2] + (end[2] - base[2]) * ss
			if not closed and p < P_COLLAR + 0.04 and a > 0.5:
				# (Its padding round the collar, and the pillows under his
				# ankle bones, out round the top.)
				k = math.sin(math.pi * (a - 0.5) / 0.5) ** 0.7
				pil = C.PILLOW * float(bump(0.12, 0.62, p / P_COLLAR))
				if i == 0:
					q[0] -= (0.0018 * (C.PAD / 0.004)) * k
				else:
					q[1] += sgn * (0.0018 * (C.PAD / 0.004) + pil) * k
			if i == 0:
				# (The heel bone's round low down.)
				q[0] -= 0.0014 * math.sin(math.pi * min(1.0, a / 0.6))
			pts.append(q)
		return pts, closed

	heel_col = [M.v(q) for q in column(0, 1)[0]]
	lat_cols, med_cols, closed_at = {}, {}, {}
	for i in range(1, S):
		pts, closed = column(i, -1)
		lat_cols[i] = [M.v(q) for q in pts]
		closed_at[i] = closed
	toe_col = [M.v(q) for q in column(S, 1)[0]]
	for i in range(1, S):
		med_cols[i] = [M.v(q) for q in column(i, 1)[0]]
	order = [heel_col] + [lat_cols[i] for i in range(1, S)] + [toe_col] + [med_cols[i] for i in range(S - 1, 0, -1)]
	upper_faces_from = len(M.F)
	for c in range(len(order)):
		a, b = order[c], order[(c + 1) % len(order)]
		for k in range(K - 1):
			M.quad(a[k], b[k], b[k + 1], a[k + 1], P_UPPER)
	first_closed = min(i for i in range(1, S) if closed_at[i])
	M.orient(upper_faces_from, axis)
	same = {med_cols[i][-1]: lat_cols[i][-1] for i in range(first_closed, S)}
	# (The throat's front: the last laced station's tops to the toe box's.)
	last_open = first_closed - 1
	M.tri(lat_cols[last_open][-1], lat_cols[first_closed][-1], med_cols[last_open][-1], P_UPPER)
	M.match(len(M.F) - 1, same=same)

	# Where a point of the upper is, at any station p (between them) and way
	# up a: for the panels laid over it.
	def upper_at(p, a, sgn):
		p = float(np.clip(p, 0, 1))
		i = int(np.clip(np.searchsorted(PS, p) - 1, 0, S - 1))
		t = (p - PS[i]) / (PS[i + 1] - PS[i])
		k = int(np.clip(np.searchsorted(AS, a) - 1, 0, K - 2))
		u = (a - AS[k]) / (AS[k + 1] - AS[k])

		def col(j):
			if j == 0:
				return heel_col
			if j == S:
				return toe_col
			return med_cols[j] if sgn > 0 else lat_cols[j]

		def at(j):
			c = col(j)
			return M.V[c[k]] * (1 - u) + M.V[c[k + 1]] * u

		return at(i) * (1 - t) + at(i + 1) * t

	def upper_normal(p, a, sgn):
		e = 1e-3
		dp = upper_at(min(1, p + e), a, sgn) - upper_at(max(0, p - e), a, sgn)
		da = upper_at(p, min(1, a + e), sgn) - upper_at(p, max(0, a - e), sgn)
		n = np.cross(dp, da) * (1 if sgn > 0 else -1)
		if np.linalg.norm(n) < 1e-12:
			# (At its very heel or toe: straight out back, or ahead.)
			n = np.array([-1.0 if p < 0.5 else 1.0, 0, 0])
		n /= np.linalg.norm(n)
		# (Out of the shoe, whichever way the stations run.)
		mid = np.array([XH + 0.5 * LEN, float(C.center_y(0.5)), 0.03])
		if np.dot(n, upper_at(p, a, sgn) - mid) < 0:
			n = -n
		return n

	# His leg must stay in it: no point of the upper inside his leg (and
	# his sock), up its collar. Each column of it pushed out as far as its
	# points most need, all of it from there up and less on down it - and
	# the columns either side of one pushed out part of the way too, so its
	# collar rounds out smoothly past his ankle bones, never in steps.
	ring = [heel_col] + [lat_cols[i] for i in range(1, S)] + [toe_col] + [med_cols[i] for i in range(S - 1, 0, -1)]

	def short_of(P):
		"""How far a point of the upper is in from where it must be, and
		the way out from his leg there."""
		c, _ = leg_at(P[2])
		d = P[:2] - c
		ang = math.atan2(d[1], d[0])
		c2, r = leg_reach(P[2], ang)
		e = P[:2] - c2
		dist = np.linalg.norm(e)
		if dist < 1e-6:
			return 0.0, np.zeros(2)
		return r + LEG_GAP + 0.0010 - dist, e / dist

	ring_at = {col[0]: i for i, col in enumerate(ring)}
	want = np.zeros(len(ring))
	low_z = np.full(len(ring), 1.0)
	for ci, col in enumerate(ring):
		for v in col:
			P = M.V[v]
			if P[2] < 0.046:
				continue
			k, _ = short_of(P)
			if k > 0:
				want[ci] = max(want[ci], k)
				low_z[ci] = min(low_z[ci], P[2])
	for _ in range(4):
		near = 0.3 * np.roll(want, 1) + 0.4 * want + 0.3 * np.roll(want, -1)
		low_n = np.minimum(np.roll(low_z, 1), np.roll(low_z, -1))
		low_z = np.where(near > want, np.minimum(low_z, low_n), low_z)
		want = np.maximum(want, near)
	if os.environ.get("SHOE_DEBUG"):
		for ci, col in enumerate(ring):
			print(C.name, ci, round(float(M.V[col[-1]][2]), 4), round(float(want[ci]), 4), round(float(low_z[ci]), 4))
	for ci, col in enumerate(ring):
		if want[ci] <= 0:
			continue
		for v in col:
			P = M.V[v]
			f = float(smoothstep(low_z[ci] - LEG_FADE, low_z[ci], P[2]))
			if f <= 0:
				continue
			_, way = short_of(P)
			M.V[v][:2] = P[:2] + way * want[ci] * f
		# (And no point of it still in his leg.)
		for v in col:
			P = M.V[v]
			if P[2] >= 0.046:
				k, way = short_of(P)
				if k > 0:
					M.V[v][:2] = P[:2] + way * k

	# ---- its lining: the top rolled in over its padding, down round his leg ----
	open_st = [i for i in range(1, S) if not closed_at[i]]
	edge_lat = [heel_col] + [lat_cols[i] for i in open_st]
	edge_med = [heel_col] + [med_cols[i] for i in open_st]

	def down_col(col, z):
		"""Where a column of the upper is at height z (its points bottom up)."""
		pts = [M.V[v] for v in col]
		for a, b in zip(pts, pts[1:]):
			if a[2] <= z <= b[2] and b[2] > a[2]:
				return a + (b - a) * ((z - a[2]) / (b[2] - a[2]))
		return pts[0] if z < pts[0][2] else pts[-1]

	def inward(col, z, q):
		"""In off the upper square to it at height z (as the columns either
		side of it have it there - not along it), at its point q."""
		at = ring_at[col[0]]
		e = down_col(ring[(at + 1) % len(ring)], z)[:2] - down_col(ring[at - 1], z)[:2]
		n = np.array([-e[1], e[0]])
		nl = np.linalg.norm(n)
		mid = np.array([q[0], float(C.center_y((q[0] - XH) / LEN))])
		if nl < 1e-9:
			n = mid - q[:2]
			nl = max(np.linalg.norm(n), 1e-9)
		n /= nl
		if np.dot(n, mid - q[:2]) < 0:
			n = -n
		return n, np.linalg.norm(mid - q[:2])

	def lining(cols, sgn):
		# Rows: over the top of the padding, its inside face round his leg,
		# down it into the shoe - and on down inside the upper (as the upper
		# goes), so nothing is seen through the shoe past his leg.
		ids = [col[-1] for col in cols]
		rows = [[M.v(M.V[v].copy()) for v in ids]]
		for over, drop in ((0.5, -0.0016),):
			row = []
			for col, v in zip(cols, ids):
				P = M.V[v]
				if P[0] < COLLAR_FRONT - 0.002:
					c, _ = leg_at(P[2])
					d = c - P[:2]
					d /= max(np.linalg.norm(d), 1e-9)
					inset = (C.PAD + 0.0006) * over
				else:
					d, _ = inward(col, P[2], P)
					inset = 0.0030 * over
				q = P.copy()
				q[:2] += d * inset
				q[2] -= drop
				row.append(M.v(q))
			rows.append(row)
		for drop, deep in ((0.0012, False), (0.0065, False), (0.0140, False), (LINING_DEEP, True)):
			row = []
			for col, v in zip(cols, ids):
				P = M.V[v]
				z = P[2] - drop
				q = down_col(col, z).copy()
				if not deep and P[0] < COLLAR_FRONT - 0.002:
					# Round his leg: close round it (his sock), never out
					# through the upper.
					c, _ = leg_at(z)
					d = q[:2] - c
					cur = np.linalg.norm(d)
					c2, r = leg_reach(z, math.atan2(d[1], d[0]))
					d = q[:2] - c2
					cur = np.linalg.norm(d)
					if cur > 1e-6:
						q[:2] = c2 + d / cur * min(cur - 0.0012, r + LEG_GAP * 0.5)
					row.append(M.v(q))
					continue
				n, room = inward(col, z, q)
				inset = (
					LINING_IN
					if deep
					else (C.PAD + 0.0006 if drop < 0.005 else max(C.PAD + 0.0006, 0.0028))
					if P[0] < COLLAR_FRONT - 0.002
					else 0.0030
				)
				q[:2] += n * min(inset, room * 0.5)
				row.append(M.v(q))
			rows.append(row)
		return rows

	lat_l = lining(edge_lat, -1)
	med_l = lining(edge_med, 1)
	for r in range(len(med_l)):
		med_l[r][0] = lat_l[r][0]
	for side, (rows, flip) in enumerate(((lat_l, False), (med_l, True))):
		f0 = len(M.F)
		for r in range(len(rows) - 1):
			for j in range(len(rows[r]) - 1):
				a, b = rows[r][j], rows[r][j + 1]
				c, d = rows[r + 1][j + 1], rows[r + 1][j]
				if flip:
					M.quad(a, d, c, b, P_LINING)
				else:
					M.quad(a, b, c, d, P_LINING)
		# (Seen from in round his leg; its two sides alike.)
		if side == 0:
			M.orient(f0, axis, inward=True)
		else:
			M.match(f0)

	# ---- the sole ---------------------------------------------------------------
	# Round it, heel round the outside to the toe and back round the inside:
	# where the upper meets it, and which way is out from there.
	stations = [(0, 0)] + [(i, -1) for i in range(1, S)] + [(S, 0)] + [(i, 1) for i in range(S - 1, 0, -1)]
	line = np.array([[XS[i], CY[i] + (sgn * float(C.half_width(PS[i], sgn)) if sgn else 0.0)] for i, sgn in stations])
	NS = len(line)
	out = np.zeros_like(line)
	for j in range(NS):
		t = line[(j + 1) % NS] - line[j - 1]
		n = np.array([t[1], -t[0]])
		out[j] = n / np.linalg.norm(n)
	# (Out of it, whichever way round.)
	if np.dot(out[1], line[1] - line.mean(0)) < 0:
		out = -out
	# Rings round it, bottom to top: its tread's edge, the outsole's rounded
	# edge, its top edge, the groove at the outsole's seam, the midsole up
	# its side, a groove round it, its fullest, its top edge rounded over,
	# its lip tucked in under the upper. (How far out past the upper's line,
	# how far up the sole.)
	SOLE_ROWS = [
		(-0.0006, 0.0),
		(0.0014, 0.07),
		(0.0020, 0.26),
		(0.0015, 0.31),
		(0.0027, 0.50),
		(0.0024, 0.64),
		(0.0028, 0.78),
		(0.0015, 0.98),
		(0.0000, 1.04),
	]
	# (A cupsole flares more under his heel and out under his little toe.)
	flare = np.array([1.0 + 0.55 * float(1 - smoothstep(0.0, 0.22, PS[i])) + (0.35 * float(bump(0.55, 0.9, PS[i])) if sgn < 0 else 0.0) for i, sgn in stations])

	def tread_top(p):
		# How far up its sole the outsole comes: a third of the way, up round
		# the toe (its toe bumper) and a little up the heel. (The same for
		# every cut: so is each point's tread.)
		return 0.30 + 0.72 * float(smoothstep(0.90, 0.995, p)) + 0.10 * float(1 - smoothstep(0.0, 0.08, p))

	sole_from = len(M.F)
	rings = []
	for grow, up in SOLE_ROWS:
		r = []
		for j, (i, sgn) in enumerate(stations):
			g = grow * (flare[j] if grow > 0 else 1.0) * (C.FLARE if grow > 0 else 1.0)
			if C.canvas and grow > 0:
				# (Canvas: a straight rubber band round it, no flare.)
				g = 0.0006 if 0.04 < up < 1.0 else grow * 0.5
			xy = line[j] + out[j] * g
			zb = float(C.z_bottom(PS[i]))
			zt = float(C.sole_top(PS[i], sgn))
			v = M.v([xy[0], xy[1], zb + (zt - zb) * up])
			M.tread[v] = up - tread_top(PS[i])
			M.up[v] = up
			r.append(v)
		rings.append(r)
	for k in range(len(rings) - 1):
		a, b = rings[k], rings[k + 1]
		for c in range(NS):
			d = (c + 1) % NS
			M.quad(a[c], a[d], b[d], b[c], P_SOLE)
	# Its bottom: across it, station by station (its tread).
	ACROSS = 3
	bottom = rings[0]
	rowsb = []
	for i in range(1, S):
		lat = bottom[stations.index((i, -1))]
		med = bottom[stations.index((i, 1))]
		row = [lat]
		for j in range(1, ACROSS + 1):
			t = j / (ACROSS + 1)
			v = M.v(M.V[lat] * (1 - t) + M.V[med] * t)
			M.tread[v] = -1.0
			M.up[v] = 0.0
			row.append(v)
		row.append(med)
		rowsb.append(row)
	heel, toe_ = bottom[0], bottom[stations.index((S, 0))]
	for j in range(ACROSS + 1):
		M.tri(heel, rowsb[0][j + 1], rowsb[0][j], P_SOLE)
		M.tri(toe_, rowsb[-1][j], rowsb[-1][j + 1], P_SOLE)
	for r in range(len(rowsb) - 1):
		for j in range(ACROSS + 1):
			a, b = rowsb[r][j], rowsb[r][j + 1]
			c, d = rowsb[r + 1][j + 1], rowsb[r + 1][j]
			M.quad(a, b, c, d, P_SOLE)
	M.orient(sole_from, axis)
	# Its footbed, inside it, across its top: up into the shoe. (Its own
	# points, just in from the sole's.)
	top = [M.v(M.V[v] + np.array([*(-out[j] * 0.0004), -0.0004])) for j, v in enumerate(rings[-1])]
	rowst = []
	for i in range(1, S):
		lat = top[stations.index((i, -1))]
		med = top[stations.index((i, 1))]
		rowst.append([lat, med])
	bed_from = len(M.F)
	heel, toe_ = top[0], top[stations.index((S, 0))]
	M.tri(heel, rowst[0][1], rowst[0][0], P_LINING)
	M.tri(toe_, rowst[-1][0], rowst[-1][1], P_LINING)
	for r in range(len(rowst) - 1):
		for j in range(1):
			a, b = rowst[r][j], rowst[r][j + 1]
			c, d = rowst[r + 1][j + 1], rowst[r + 1][j]
			M.quad(a, b, c, d, P_LINING)
	M.orient(bed_from, lambda c: c - np.array([0.0, 0.0, 1.0]))

	# ---- panels over the upper ---------------------------------------------------
	# Each: columns along it (p, each side), rows from the sole up to its
	# edge (`top`, of the way up the upper there); laid on the upper, so
	# thick, a wall round its edge down onto the upper.
	def panel(name, p0, p1, top, thick, nrow, wraps, from_a=None):
		"""Laid on the upper's own columns from p0 to p1 (each side; round
		the toe or the heel as one), its rows up them from the sole - or from
		from_a - to its edge, `top` (of the way up the upper there; where it
		is 0 the panel is down at the sole, out of sight)."""
		code = PANELS[name]
		inside = [i for i in range(1, S) if p0 <= PS[i] <= p1]
		if wraps == "toe":
			groups = [[(-1, i) for i in inside] + [(1, S)] + [(1, i) for i in inside[::-1]]]
		elif wraps == "heel":
			groups = [[(-1, i) for i in inside[::-1]] + [(1, 0)] + [(1, i) for i in inside]]
		else:
			groups = [[(sgn, i) for i in inside] for sgn in (-1, 1)]
		for cols in groups:
			grid = []
			for r in range(nrow):
				row = []
				for sgn, i in cols:
					p = PS[i]
					hi = float(top(p))
					lo = 0.0 if from_a is None else float(from_a(p))
					a = lo + (hi - lo) * r / (nrow - 1)
					q = upper_at(p, a, sgn) + upper_normal(p, a, sgn) * thick
					v = M.v(q)
					M.tread[v] = float(code)
					row.append(v)
				grid.append(row)
			f0 = len(M.F)
			M.grid(grid, P_PANEL)
			M.orient(f0, axis)
			# (Its edge: a wall from it down onto the upper.)
			edge = grid[-1] if from_a is None else grid[0]
			wall = []
			for (sgn, i), v in zip(cols, edge):
				p = PS[i]
				a = float(top(p)) if from_a is None else float(from_a(p))
				q = upper_at(p, a, sgn) - upper_normal(p, a, sgn) * 0.0002
				w = M.v(q)
				M.tread[w] = float(code)
				wall.append(w)
			f0 = len(M.F)
			M.grid([edge, wall], P_PANEL)
			M.match(f0)

	# (Where the toe's and the heel's panels may reach, in every cut: each
	# cut's own edge says how far each goes.)
	TOE_FROM, HEEL_TO = 0.46, 0.36
	if C.canvas:
		# The rubber toe cap, over the front of his toes; the heel's own
		# little rubber patch, low on it.
		panel("toe", TOE_FROM, 1.0, lambda p: 0.46 * float(smoothstep(0.76, 0.93, p)) + 0.04 * float(smoothstep(0.93, 1.0, p)), 0.0010, 5, "toe")
		panel("heel", 0.0, HEEL_TO, lambda p: 0.20 * (1 - float(smoothstep(0.03, 0.13, p))), 0.0005, 5, "heel")
	else:
		# The mudguard, round his toes and low along both sides; the heel
		# counter, round his heel and up the back of it.
		panel("toe", TOE_FROM, 1.0, lambda p: 0.36 * float(smoothstep(0.47, 0.96, p)) ** 0.7 + 0.06 * float(smoothstep(0.93, 1.0, p)), 0.0005, 5, "toe")
		panel("heel", 0.0, HEEL_TO, lambda p: 0.62 * (1 - float(smoothstep(0.0, 0.35, p)) ** 0.8), 0.0006, 5, "heel")
	# The eyestays, down each side of the laces.
	STAY_W = 0.0062

	def stay_from(p):
		# (Of the way up the upper there: so far down from its edge.)
		end, _ = column_end(int(np.clip(np.searchsorted(PS, p), 1, S - 1)), 1)
		h = max(1e-6, float(C.eyestay(min(p, P_THROAT))) - float(C.sole_top(p, 1)))
		return 1.0 - min(0.45, STAY_W / h)

	panel("stay", P_COLLAR - 0.02, P_THROAT - 0.001, lambda p: 1.0, 0.0004, 2, None, from_a=stay_from)

	# ---- the tongue -----------------------------------------------------------------
	# Padded, from under the laces at the toe box up the front of his ankle,
	# standing up past the top eyelets.
	TW = 0.0124
	path = []
	for p in np.linspace(P_THROAT + 0.02, P_COLLAR, 7):
		path.append((XH + p * LEN, float(C.eyestay(min(p, P_THROAT))) - 0.0016, float(p)))
	x1, z1, _ = path[-1]
	stand = 0.006 if not C.canvas else 0.004
	path.append((x1 - 0.0012, z1 + stand * 0.55, P_COLLAR))
	path.append((x1 - 0.0024, z1 + stand, P_COLLAR))
	NT = len(path)
	across = np.linspace(-1, 1, 5)
	tongue_top, tongue_bot = [], []
	puff_k = 0.6 if C.canvas else 1.0
	for j, (x, z, p) in enumerate(path):
		a = j / (NT - 1)
		upright = j >= NT - 2
		w = TW * (1.0 if not upright else 1.04)
		cy = float(C.center_y(p))
		ys = across * w + cy
		puff = (0.0022 if not upright else 0.0032) * puff_k * (1 - across**2) ** 0.6
		if upright:
			tongue_top.append([M.v([x + pf, y, z]) for y, pf in zip(ys, puff)])
			tongue_bot.append([M.v([x - 0.0030 * puff_k, y, z - 0.001 * (j - NT + 3)]) for y in ys])
		else:
			tongue_top.append([M.v([x, y, z + pf]) for y, pf in zip(ys, puff)])
			tongue_bot.append([M.v([x - 0.0012 * a, y, z - 0.0030]) for y in ys])
	n_ac = len(across)
	tongue_from = len(M.F)
	for j in range(NT - 1):
		for k in range(n_ac - 1):
			M.quad(tongue_top[j][k], tongue_top[j][k + 1], tongue_top[j + 1][k + 1], tongue_top[j + 1][k], P_TONGUE)
			M.quad(tongue_bot[j][k], tongue_bot[j + 1][k], tongue_bot[j + 1][k + 1], tongue_bot[j][k + 1], P_TONGUE)
		M.quad(tongue_top[j][0], tongue_top[j + 1][0], tongue_bot[j + 1][0], tongue_bot[j][0], P_TONGUE)
		M.quad(tongue_top[j][-1], tongue_bot[j][-1], tongue_bot[j + 1][-1], tongue_top[j + 1][-1], P_TONGUE)
	for k in range(n_ac - 1):
		j = NT - 1
		M.quad(tongue_top[j][k], tongue_top[j][k + 1], tongue_bot[j][k + 1], tongue_bot[j][k], P_TONGUE)
	M.orient(tongue_from)
	tongue_z = lambda p: float(C.eyestay(min(p, P_THROAT))) - 0.0016 + 0.0022 * puff_k

	# ---- eyelets, laces -----------------------------------------------------------
	NE = 6  # eyelets up each side

	def eyelet(j, sgn):
		a = j / (NE - 1)
		p = P_THROAT - 0.012 - a * (P_THROAT - P_COLLAR - 0.022)
		lo = stay_from(p)
		q = upper_at(p, (1 + lo) / 2, sgn) + upper_normal(p, (1 + lo) / 2, sgn) * 0.0006
		return q, upper_normal(p, (1 + lo) / 2, sgn), p

	eyes = {(j, sgn): eyelet(j, sgn) for j in range(NE) for sgn in (-1, 1)}
	# Each a little ring on its eyestay.
	for (j, sgn), (q, n, p) in eyes.items():
		t1 = np.cross(n, [0, 0, 1.0])
		t1 /= np.linalg.norm(t1)
		t2 = np.cross(n, t1)
		# (A disc: its hole in the middle - `tread` 1 there, 0 round its rim:
		# see sculptGl.ts - its rim a little down onto the eyestay.)
		R1 = 0.0021
		hole = M.v(q)
		M.tread[hole] = 1.0
		rim = []
		for k in range(6):
			ang = k * math.pi / 3
			d = t1 * math.cos(ang) + t2 * math.sin(ang)
			rim.append(M.v(q + d * R1 - n * 0.0004))
		f0 = len(M.F)
		for k in range(6):
			M.tri(hole, rim[k], rim[(k + 1) % 6], P_EYELET)
		M.orient(f0, lambda c, q=q, n=n: q - n * 0.01)

	laces = []  # each: the points a lace runs through
	lift = lambda P, h: P + np.array([0, 0, h])
	for j in range(NE - 1):
		for sgn, lo in ((-1, 0.0), (1, 0.0010)):
			A = eyes[(j, sgn)][0]
			Bp = eyes[(j + 1, -sgn)][0]
			pm = (eyes[(j, sgn)][2] + eyes[(j + 1, -sgn)][2]) / 2
			mid = (A + Bp) / 2
			mid[2] = max(mid[2], tongue_z(pm) + 0.0012 + lo)
			laces.append([A, mid, Bp])
	A, Bp = eyes[(0, -1)][0], eyes[(0, 1)][0]
	mid = (A + Bp) / 2
	mid[2] = max(mid[2], tongue_z(eyes[(0, 1)][2]) + 0.0008)
	laces.append([A, mid, Bp])
	# The bow at the top: a loop out to each side, and its two ends hanging.
	top_l, top_r = eyes[(NE - 1, -1)][0], eyes[(NE - 1, 1)][0]
	knot = (top_l + top_r) / 2
	knot[2] = max(knot[2], tongue_z(P_COLLAR) + 0.0016)
	knot[0] -= 0.0006
	for sgn in (-1, 1):
		loop_out = knot + np.array([0.0046, sgn * 0.0105, -0.0034])
		loop_up = knot + np.array([0.0015, sgn * 0.0055, 0.0034])
		loop_dn = knot + np.array([0.0060, sgn * 0.0060, -0.0016])
		laces.append([knot, loop_up, loop_out, loop_dn, knot + np.array([0.0006, sgn * 0.0008, 0.0])])
		tail_a = knot + np.array([0.0030, sgn * 0.0030, -0.0022])
		tail_b = knot + np.array([0.0080, sgn * 0.0052, -0.0060])
		laces.append([knot, tail_a, tail_b])
	lace_mesh(M, laces, flat=not C.canvas)

	# ---- the pull tab -----------------------------------------------------------------
	hb = M.V[heel_col[-1]]
	TAB_W = 0.0036
	h = 0.0060 if not C.canvas else 0.0
	tab = [
		M.v(hb + np.array([0.0010, -TAB_W, -0.0070])),
		M.v(hb + np.array([0.0010, TAB_W, -0.0070])),
		M.v(hb + np.array([-0.0016, TAB_W, h + 0.0012])),
		M.v(hb + np.array([-0.0016, -TAB_W, h + 0.0012])),
		M.v(hb + np.array([0.0028, -TAB_W, -0.0070])),
		M.v(hb + np.array([0.0028, TAB_W, -0.0070])),
		M.v(hb + np.array([0.0004, TAB_W, h + 0.0012])),
		M.v(hb + np.array([0.0004, -TAB_W, h + 0.0012])),
	]
	tab_from = len(M.F)
	M.quad(tab[0], tab[1], tab[2], tab[3], P_TAB)
	M.quad(tab[4], tab[7], tab[6], tab[5], P_TAB)
	M.quad(tab[3], tab[2], tab[6], tab[7], P_TAB)
	M.quad(tab[0], tab[3], tab[7], tab[4], P_TAB)
	M.quad(tab[1], tab[5], tab[6], tab[2], P_TAB)
	M.orient(tab_from)
	return C, M, same


def lace_mesh(M, laces, flat=True):
	"""The laces swept along their lines in Blender (curves, with a flat
	lace's section - a rounder, thinner one's on canvas), turned into faces;
	each end closed (the same way whatever the cut, so every cut's laces
	have the same faces)."""
	W = 0.0013 if flat else 0.0008
	T = 0.00045 if flat else 0.00055
	if bpy is None:
		raise SystemExit("shoe.py: run it in Blender (its laces are Blender curves)")
	for ob in list(bpy.data.objects):
		bpy.data.objects.remove(ob)
	# (Its section: a flat lace's, four points round - a diamond as wide as
	# the lace, as thick.)
	prof = bpy.data.curves.new("section", "CURVE")
	ps = prof.splines.new("POLY")
	ps.points.add(3)
	for pt, c in zip(ps.points, [(-W, 0, 0, 1), (0, T, 0, 1), (W, 0, 0, 1), (0, -T, 0, 1)]):
		pt.co = c
	ps.use_cyclic_u = True
	section = bpy.data.objects.new("section", prof)
	bpy.context.scene.collection.objects.link(section)
	for pts in laces:
		cu = bpy.data.curves.new("lace", "CURVE")
		cu.dimensions = "3D"
		cu.twist_mode = "Z_UP"
		sp = cu.splines.new("BEZIER")
		sp.bezier_points.add(len(pts) - 1)
		for bp, p in zip(sp.bezier_points, pts):
			bp.co = tuple(float(x) for x in p)
			bp.handle_left_type = bp.handle_right_type = "AUTO"
		cu.resolution_u = 2
		cu.bevel_mode = "OBJECT"
		cu.bevel_object = section
		cu.use_fill_caps = False
		ob = bpy.data.objects.new("lace", cu)
		bpy.context.scene.collection.objects.link(ob)
		dg = bpy.context.evaluated_depsgraph_get()
		me = ob.evaluated_get(dg).to_mesh()
		base = len(M.V)
		f0 = len(M.F)
		Vl = np.array([v.co[:] for v in me.vertices], float)
		for v in Vl:
			M.V.append(v)
		edges = {}
		directed = set()
		for poly in me.polygons:
			ids = list(poly.vertices)
			for k in range(len(ids)):
				directed.add((ids[k], ids[(k + 1) % len(ids)]))
			for k in range(len(ids)):
				e = tuple(sorted((ids[k], ids[(k + 1) % len(ids)])))
				edges[e] = edges.get(e, 0) + 1
			ids = [base + i for i in ids]
			if len(ids) == 4:
				M.quad(*ids, P_LACE)
			else:
				for k in range(1, len(ids) - 1):
					M.tri(ids[0], ids[k], ids[k + 1], P_LACE)
		# (Its two open ends: each ring closed round from its first point.)
		open_e = [e for e, n in edges.items() if n == 1]
		nbr = {}
		for a, b in open_e:
			nbr.setdefault(a, []).append(b)
			nbr.setdefault(b, []).append(a)
		seen = set()
		for start in sorted(nbr):
			if start in seen:
				continue
			loop = [start]
			seen.add(start)
			prev, cur = None, start
			while True:
				nx = [x for x in nbr[cur] if x != prev and x not in seen]
				if not nx:
					break
				prev, cur = cur, min(nx)
				loop.append(cur)
				seen.add(cur)
			# (Round the way its tube's faces don't go along their edge.)
			if (loop[0], loop[1]) in directed:
				loop = loop[::-1]
			for k in range(1, len(loop) - 1):
				M.tri(base + loop[0], base + loop[k], base + loop[k + 1], P_LACE)
		M.orient(f0)
		ob.evaluated_get(dg).to_mesh_clear()
		bpy.data.objects.remove(ob)


def finish(C, M, same):
	V = np.array(M.V)
	F = [list(f) for f, _ in M.F]
	part_f = np.array([p for _, p in M.F], np.int64)
	remap = np.arange(len(V))
	for a, b in same.items():
		remap[a] = b
	F = [[int(remap[i]) for i in f] for f in F]
	part_v = np.full(len(V), -1)
	for f, p in zip(F, part_f):
		for i in f:
			assert part_v[i] in (-1, p), f"point {i} on two parts"
			part_v[i] = p
	tread_v = np.zeros(len(V))
	up_v = np.zeros(len(V))
	for v, t in M.tread.items():
		tread_v[remap[v]] = t
	for v, t in M.up.items():
		up_v[remap[v]] = t
	used = np.unique([i for f in F for i in f])
	new = -np.ones(len(V), int)
	new[used] = np.arange(len(used))
	V, part_v, tread_v, up_v = V[used], part_v[used], tread_v[used], up_v[used]
	F = [[int(new[i]) for i in f] for f in F]
	V[:, 0] += ANKLE[0]
	V[:, 1] += ANKLE[1]
	# The shoe's top along it, heel to toe, for its pictures (shoeArt.ts).
	prof = []
	for p in np.linspace(0, 1, 11):
		x = XH + p * LEN + ANKLE[0]
		near = (np.abs(V[:, 0] - x) < LEN / 20) & np.isin(part_v, [P_UPPER, P_PANEL])
		prof.append(float(V[near, 2].max()))
	prof = np.array(prof)
	tris, tri_part = [], []
	for f, p in zip(F, part_f):
		for k in range(1, len(f) - 1):
			tris.append([f[0], f[k], f[k + 1]])
			tri_part.append(p)
	return dict(
		V=V,
		part_v=part_v,
		tread_v=tread_v,
		up_v=up_v,
		tris=np.array(tris, np.int64),
		tri_part=np.array(tri_part, np.int64),
		parts=np.array(PARTS),
		profile=prof,
		length=np.array([XH, XT]),
	)


made = {}
for cut in ONLY or ORDER:
	if cut != (ONLY or ORDER)[0]:
		FLIPS["replay"] = list(FLIPS["first"])
	C, M, same = build(cut)
	if FLIPS["replay"] is None:
		FLIPS["first"] = list(FLIPS["made"])
	assert not FLIPS["replay"], "a cut turned fewer faces than the first"
	made[cut] = finish(C, M, same)
	d = made[cut]
	np.savez(f"{OUT}/shoe-{cut}.npz", **d)
	pr = d["profile"]
	print(f"shoe {cut}: {len(d['V'])} points, {len(d['tris'])} triangles, top {pr.max():.4f}, profile {np.round(pr / pr.max(), 3).tolist()}")
# (Each cut the mid shoe's points moved: the same points, faces, parts.)
for cut, d in made.items():
	m = made.get("mid")
	if m is None:
		continue
	assert d["V"].shape == m["V"].shape, f"{cut}: {d['V'].shape} points, mid {m['V'].shape}"
	for k in ("tris", "part_v", "tread_v", "up_v"):
		assert np.array_equal(d[k], m[k]), f"{cut}: not the mid shoe's {k}"
