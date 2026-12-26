# A TOOL, not part of the game: his jersey and his shorts hung on him as
# cloth through his moves (extended position-based dynamics: each frame in
# `sub` steps, every edge kept its length, every fold its bend, no point in
# his skin, the ones sewn or tucked where they are held). Its pattern is the
# uniform as baked, the shorts' legs wider and a little longer, the jersey
# fuller and longer than from his shoulders to his waistband, so it blouses
# over it - and it is cut for him as the game makes him (`torso`, below), not
# as baked. As it goes (opts, Wearer): how far each gives (aE stretched, aC
# pressed together, aB, aBs bent - none, stiff), how it rubs on him (mu), the
# air (drag).
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from body import *
from ras import normals
import cut
from numba import njit

GR = 32.2

def edges_of(T):
	E = {}
	for t in range(len(T)):
		for k in range(3):
			a, b, c = int(T[t, k]), int(T[t, (k + 1) % 3]), int(T[t, (k + 2) % 3])
			E.setdefault((min(a, b), max(a, b)), []).append(c)
	e = np.array(list(E), np.int64)
	rim = np.array([len(v) == 1 for v in E.values()])
	bend = np.array([v for v in E.values() if len(v) == 2], np.int64)
	bend = bend[bend[:, 0] != bend[:, 1]]
	return e, rim, bend

class Garment:
	"""One garment as cloth: welded points, its pattern's lengths, what holds it."""
	def __init__(s, m, g, pattern, H):
		s.idx = np.where(m.garb == g)[0]
		# (Points baked twice where two kinds meet are one in the cloth.)
		made = m.P[s.idx] + m.made[s.idx]
		key = np.round((m.baked[s.idx] + m.made[s.idx]) * 1e5).astype(np.int64)
		_, first, inv = np.unique(key, axis=0, return_index=True, return_inverse=True)
		s.weld = inv.reshape(-1); s.first = first
		s.n = len(first)
		s.gi = s.idx[first]
		remap = -np.ones(m.N, np.int64); remap[s.idx] = s.weld
		T = m.tris[(m.wear == 2) & (m.garb[m.tris[:, 0]] == g)]
		T = remap[T]
		s.T = T[(T[:, 0] != T[:, 1]) & (T[:, 1] != T[:, 2]) & (T[:, 0] != T[:, 2])]
		s.made = made[first]
		s.pat = pattern(s.made) * H
		s.E, s.rim, s.B = edges_of(s.T)
		s.L = np.linalg.norm(s.pat[s.E[:, 0]] - s.pat[s.E[:, 1]], axis=1)
		s.BL = np.linalg.norm(s.pat[s.B[:, 0]] - s.pat[s.B[:, 1]], axis=1)
		A = np.linalg.norm(np.cross(s.pat[s.T[:, 1]] - s.pat[s.T[:, 0]], s.pat[s.T[:, 2]] - s.pat[s.T[:, 0]]), axis=1) / 2
		s.mass = np.zeros(s.n)
		for k in range(3): np.add.at(s.mass, s.T[:, k], A / 3)
		s.im = 1 / np.maximum(s.mass, np.median(s.mass) * 0.15)

@njit(cache=True)
def near3(x, cand, cs, P, N, out_i, out_w):
	for i in range(len(x)):
		b0 = b1 = b2 = 1e9; i0 = i1 = i2 = cand[cs[i]]
		for k in range(cs[i], cs[i + 1]):
			c = cand[k]
			d = (x[i, 0] - P[c, 0]) ** 2 + (x[i, 1] - P[c, 1]) ** 2 + (x[i, 2] - P[c, 2]) ** 2
			# (Not a point of him it is on the far side of, unless near.)
			if d < b0: b2 = b1; i2 = i1; b1 = b0; i1 = i0; b0 = d; i0 = c
			elif d < b1: b2 = b1; i2 = i1; b1 = d; i1 = c
			elif d < b2: b2 = d; i2 = c
		out_i[i, 0] = i0; out_i[i, 1] = i1; out_i[i, 2] = i2
		w0 = 1 / (b0 + 1e-6); w1 = 1 / (b1 + 1e-6); w2 = 1 / (b2 + 1e-6); t = w0 + w1 + w2
		out_w[i, 0] = w0 / t; out_w[i, 1] = w1 / t; out_w[i, 2] = w2 / t

@njit(cache=True)
def step(x, v, im, E, L, aE, aC, B, BL, aB, pin, pw, pt0, pt1, P0, P1, N1, ci, cw, clear, mu, dt, sub, drag, nt, T, ls, li, lap, shelf, sn, so0, so1, vn, lh):
	"""One frame: x, v on; held points go pt0 to pt1, his skin P0 to P1."""
	h = dt / sub
	n = len(x)
	p = x.copy()
	for s in range(sub):
		f = (s + 1) / sub
		for i in range(n):
			p[i] = x[i]
			v[i, 2] -= GR * h
			k = max(0.0, 1 - drag * h)
			v[i] *= k
			x[i] += v[i] * h
		a = aE / (h * h); ac = aC / (h * h)
		for e in range(len(E)):
			i, j = E[e]
			d0 = x[i, 0] - x[j, 0]; d1 = x[i, 1] - x[j, 1]; d2 = x[i, 2] - x[j, 2]
			l = np.sqrt(d0 * d0 + d1 * d1 + d2 * d2) + 1e-12
			C = l - L[e]
			q = -C / (im[i] + im[j] + (a if C > 0 else ac)) / l
			x[i, 0] += im[i] * q * d0; x[i, 1] += im[i] * q * d1; x[i, 2] += im[i] * q * d2
			x[j, 0] -= im[j] * q * d0; x[j, 1] -= im[j] * q * d1; x[j, 2] -= im[j] * q * d2
		a = aB / (h * h)
		for e in range(len(B)):
			i, j = B[e]
			d0 = x[i, 0] - x[j, 0]; d1 = x[i, 1] - x[j, 1]; d2 = x[i, 2] - x[j, 2]
			l = np.sqrt(d0 * d0 + d1 * d1 + d2 * d2) + 1e-12
			q = -(l - BL[e]) / (im[i] + im[j] + a) / l
			x[i, 0] += im[i] * q * d0; x[i, 1] += im[i] * q * d1; x[i, 2] += im[i] * q * d2
			x[j, 0] -= im[j] * q * d0; x[j, 1] -= im[j] * q * d1; x[j, 2] -= im[j] * q * d2
		if lap > 0:
			for i in range(n):
				a0 = ls[i]; a1 = ls[i + 1]
				if a1 == a0: continue
				g0 = 0.0; g1 = 0.0; g2 = 0.0
				for k in range(a0, a1):
					c = li[k]; g0 += x[c, 0]; g1 += x[c, 1]; g2 += x[c, 2]
				t = a1 - a0
				g = lap * ((g0 / t - x[i, 0]) * vn[i, 0] + (g1 / t - x[i, 1]) * vn[i, 1] + (g2 / t - x[i, 2]) * vn[i, 2] - lh[i])
				x[i, 0] += g * vn[i, 0]; x[i, 1] += g * vn[i, 1]; x[i, 2] += g * vn[i, 2]
		for i in range(n):
			if shelf[i] > -1e3:
				q0 = so0[0] + (so1[0] - so0[0]) * f; q1 = so0[1] + (so1[1] - so0[1]) * f; q2 = so0[2] + (so1[2] - so0[2]) * f
				g = shelf[i] - ((x[i, 0] - q0) * sn[0] + (x[i, 1] - q1) * sn[1] + (x[i, 2] - q2) * sn[2])
				if g > 0: x[i, 0] += sn[0] * g; x[i, 1] += sn[1] * g; x[i, 2] += sn[2] * g
		for i in range(n):
			sd = 0.0; m0 = 0.0; m1 = 0.0; m2 = 0.0; u0 = 0.0; u1 = 0.0; u2 = 0.0
			for k in range(3):
				c = ci[i, k]; w = cw[i, k]
				q0 = P0[c, 0] + (P1[c, 0] - P0[c, 0]) * f; q1 = P0[c, 1] + (P1[c, 1] - P0[c, 1]) * f; q2 = P0[c, 2] + (P1[c, 2] - P0[c, 2]) * f
				sd += w * ((x[i, 0] - q0) * N1[c, 0] + (x[i, 1] - q1) * N1[c, 1] + (x[i, 2] - q2) * N1[c, 2])
				m0 += w * N1[c, 0]; m1 += w * N1[c, 1]; m2 += w * N1[c, 2]
				u0 += w * (P1[c, 0] - P0[c, 0]) / sub; u1 += w * (P1[c, 1] - P0[c, 1]) / sub; u2 += w * (P1[c, 2] - P0[c, 2]) / sub
			l = np.sqrt(m0 * m0 + m1 * m1 + m2 * m2) + 1e-9
			m0 /= l; m1 /= l; m2 /= l
			g = clear[i] - sd
			if g > 0:
				g = min(g, 0.25)
				x[i, 0] += m0 * g; x[i, 1] += m1 * g; x[i, 2] += m2 * g
				# (Rubbing on him: goes along with his skin.)
				r0 = x[i, 0] - p[i, 0] - u0; r1 = x[i, 1] - p[i, 1] - u1; r2 = x[i, 2] - p[i, 2] - u2
				rn = r0 * m0 + r1 * m1 + r2 * m2
				r0 -= rn * m0; r1 -= rn * m1; r2 -= rn * m2
				rl = np.sqrt(r0 * r0 + r1 * r1 + r2 * r2) + 1e-12
				k = min(1.0, mu * g / rl)
				x[i, 0] -= r0 * k; x[i, 1] -= r1 * k; x[i, 2] -= r2 * k
		for k in range(len(pin)):
			i = pin[k]
			for c in range(3):
				g = pt0[k, c] + (pt1[k, c] - pt0[k, c]) * f
				x[i, c] += (g - x[i, c]) * pw[k]
		for i in range(n):
			for c in range(3):
				v[i, c] = (x[i, c] - p[i, c]) / h
			s2 = v[i, 0] ** 2 + v[i, 1] ** 2 + v[i, 2] ** 2
			if s2 > 3600: v[i] *= 60 / np.sqrt(s2)

class Wearer:
	def __init__(s, H, opts=None):
		o = dict(shorts_r=1.15, shorts_len=0.0, seat=1.0, jersey_r=1.05, blouse=0.018, aE=2e-7, aB=4e-2, sub=14, drag=1.2, mu=0.1, strap=0.3, cap=0.0, lap=0.05, laps=0.15, shelf=0.004, rim=0.4, rim2=0.1, aBs=3e-3, aC=1e-1, aCs=3e-3, side=0.0, part=0.02, torso=1.0)
		o.update(opts or {}); s.o = o
		m = s.m = Man(); s.H = H
		raw = B64(m.B, "paint")
		m.made = np.zeros((m.N, 3)); m.made[m.garb >= 0] = raw
		s.posed = Posed(m, H)
		J = m.B.J
		WA = J["pelvis"][2] + cut.CUT["waist"] / cut.H; s.BAND = BAND = WA + cut.CUT["band"] / cut.H
		hu = s.hu = J["hipR"][2]
		def shorts_pat(V):
			V = V.copy()
			for sd in "RL":
				hip, knee = J["hip" + sd], J["knee" + sd]
				ax = knee - hip; Ln = np.linalg.norm(ax); ax = ax / Ln
				on = (V[:, 1] < 0) if sd == "R" else (V[:, 1] >= 0)
				d = V[on] - hip; a = d @ ax / Ln
				q = np.clip(a / 0.84, 0, 1)
				r = d - np.outer(d @ ax, ax)
				k = s.o["seat"] + (s.o["shorts_r"] - s.o["seat"]) * q
				lo = np.clip(a / 0.15, 0, 1)
				k = 1 + (k - 1) * lo
				V[on] = hip + np.outer(d @ ax, ax) * (1 + s.o["shorts_len"] * q)[:, None] + r * k[:, None]
			# (His seat let out too, all round, from under the waistband.)
			w = np.clip((BAND - 0.02 - V[:, 2]) / 0.03, 0, 1) * np.clip((V[:, 2] - hu + 0.06) / 0.05, 0, 1)
			V[:, :2] *= (1 + (s.o["seat"] - 1) * w)[:, None]
			return V
		def jersey_pat(V):
			V = V.copy()
			w = np.clip((V[:, 2] - BAND) / 0.04, 0, 1) * np.clip((0.645 - V[:, 2]) / 0.11, 0, 1)
			V[:, :2] *= (1 + (s.o["jersey_r"] - 1) * w)[:, None]
			# (Longer than from his shoulders to his waistband: it blouses over it.)
			t = np.clip((BAND + 0.07 - V[:, 2]) / 0.07, 0, 1)
			# (And as long as his trunk is in the game, `torso` of what it was
			# baked: cut for the baked one it was two inches too long for him,
			# and stood on his waistband with its straps up off his shoulders.)
			V[:, 2] = hu + (V[:, 2] - hu) * s.o["torso"] - s.o["blouse"] * t
			return V
		s.g = {"jersey": Garment(m, 16, jersey_pat, H), "shorts": Garment(m, 17, shorts_pat, H)}
		bare = np.isin(m.wear, (0, 1, 5)) & (m.garb[m.tris[:, 0]] < 0)
		s.skinT = m.tris[bare]
		kin = {k: np.unique(m.tris[bare & (m.kn == k)]) for k in set(m.kn)}
		tor = kin["torso"]
		G = s.g["jersey"]
		arm = np.zeros(m.N, bool)
		sets = {}
		ja = np.unique(np.concatenate([tor, kin["neck"]]))
		jb = np.unique(np.concatenate([tor, kin["neck"], kin["upperR"], kin["upperL"]]))
		G.cand = [(lambda c: c[np.linalg.norm(m.P[c] - p, axis=1) < 0.085])(jb if p[2] > J["shoulderR"][2] + s.o["cap"] else ja) for p in G.made]
		G.clear = np.full(G.n, 0.022)
		# (Over the band of his shorts, out from it.)
		near = np.clip((BAND + 0.012 - G.made[:, 2]) / 0.008, 0, 1)
		G.clear += near * 0.045
		U, S, F = cut.usf(G.made, J)
		G.pin = np.where(G.made[:, 2] < BAND - 0.001)[0]
		G.pw = np.full(len(G.pin), 1.0)
		top = cut.CUT["top"] / cut.H + J["pelvis"][2]
		sh = np.where(G.made[:, 2] > top - 0.028)[0]
		G.pin = np.concatenate([G.pin, sh]); G.pw = np.concatenate([G.pw, s.o["strap"] * np.clip((G.made[sh, 2] - top + 0.028) / 0.02, 0.05, 1)])
		# (The rims of his armholes and neck keep near where they are cut, the ring next to them a little.)
		re = G.E[G.rim]; rimp = np.unique(re); rimp = rimp[G.made[rimp, 2] > BAND + 0.03]
		isr = np.zeros(G.n, bool); isr[rimp] = True
		nx = np.zeros(G.n, bool); q = isr[G.E]; nx[G.E[q[:, 0], 1]] = True; nx[G.E[q[:, 1], 0]] = True; nx &= ~isr
		pw = np.zeros(G.n); np.maximum.at(pw, G.pin, G.pw)
		pw[isr] = np.maximum(pw[isr], s.o["rim"]); pw[nx] = np.maximum(pw[nx], s.o["rim2"])
		G.pin = np.where(pw > 0)[0]; G.pw = pw[G.pin]
		# (On his shoulders and round his neck it lies on him - yoke.py LAID,
		# HUG - no further off him than cloth is thick: held a finger's width
		# off, his straps stood up from his shoulders as he stood. And round
		# his neck it goes as he does, the nearer it is to it the more: what is
		# past the neck his team's is cut at is painted his own skin.)
		on = np.clip((G.made[:, 2] - 0.655) / 0.045, 0, 1); on = on * on * (3 - 2 * on)
		G.clear += (0.0085 - G.clear) * on
		near = 1 - np.clip((m.cover[G.gi] - 0.012) / 0.05, 0, 1); near *= on
		G.clear -= 0.05 * np.clip((near - 0.8) / 0.15, 0, 1)
		pw = np.zeros(G.n); pw[G.pin] = G.pw; pw = np.maximum(pw, near)
		G.pin = np.where(pw > 0)[0]; G.pw = pw[G.pin]
		G = s.g["shorts"]
		low = tor[m.P[tor, 2] < BAND + 0.03]
		G.cand = []
		# (Kept out of him the way it was hung on him: by skin that faces as it
		# does there, none that faces the other way. By whichever was nearest,
		# cloth his thigh had gone past the middle of came out behind him: his
		# leg out through the front of his shorts.)
		NB, NG = normals(m.P * H, s.skinT), normals(G.made * H, G.T)
		faces = lambda c, i: c[NB[c] @ NG[i] > s.o["side"]]
		for i, p in enumerate(G.made):
			sd = "R" if p[1] < 0 else "L"
			# (By where his legs part, both of them: side by side, one point of
			# it on this leg and the next on that one, it was pulled in two.)
			own = np.unique(np.concatenate([kin[k + q] for q in ("RL" if abs(p[1]) < s.o["part"] else sd) for k in ("shorts", "thigh", "shin")]))
			own = own[(np.linalg.norm(m.P[own] - p, axis=1) < 0.13)]
			lw = low[np.linalg.norm(m.P[low] - p, axis=1) < 0.09]
			G.cand.append(faces(np.concatenate([own, lw]), i))
		G.clear = np.full(G.n, 0.028)
		# (Out over the tail of his jersey, tucked in under the band.)
		tail = s.g["jersey"].made[:, 2].min()
		ci = np.zeros((G.n, 3), np.int64); cw = np.zeros((G.n, 3)); cs = np.concatenate([[0], np.cumsum([len(c) for c in G.cand])])
		N0 = normals(m.P * H, s.skinT); near3(G.made * H, np.concatenate(G.cand), cs, m.P * H, N0, ci, cw)
		sd = (((G.made * H)[:, None] - (m.P * H)[ci]) * N0[ci]).sum(2) * cw
		sd = sd.sum(1); on = G.made[:, 2] > tail - 0.012
		G.clear[on] = np.maximum(0.028, sd[on] * 0.98)
		G.pin = np.where(G.made[:, 2] > BAND - 0.016)[0]
		G.pw = np.full(len(G.pin), 1.0)
		for k, G in s.g.items():
			rimp = np.zeros(G.n, bool); rimp[G.E[G.rim]] = True; rs = set(map(tuple, G.E[G.rim])); nb = [[] for _ in range(G.n)]
			for a, b in G.E:
				r = (min(a, b), max(a, b)) in rs
				if not rimp[a]: nb[a].append(b)
				if not rimp[b]: nb[b].append(a)
			G.ls = np.concatenate([[0], np.cumsum([len(x) for x in nb])]); G.li = np.array([c for x in nb for c in x], np.int64)
			pn_ = normals(G.pat, G.T); G.lh = np.array([((G.pat[x].mean(0) - G.pat[i]) @ pn_[i]) if x else 0.0 for i, x in enumerate(nb)])
			# (His jersey's blouse rests on the waistband, no lower.)
			G.shelf = np.full(G.n, -1e4)
			if k == "jersey" and s.o["shelf"] is not None: G.shelf[G.made[:, 2] > BAND + 0.001] = ((BAND - hu) * s.o["torso"] + s.o["shelf"]) * H
		for G in s.g.values():
			assert min(len(c) for c in G.cand) >= 3
			G.cs = np.concatenate([[0], np.cumsum([len(c) for c in G.cand])]); G.cand = np.concatenate(G.cand)
	def world(s, X, hd):
		c, n = np.cos(hd[7]), np.sin(hd[7])
		return np.stack([X[:, 0] * c + X[:, 1] * n + hd[4], -X[:, 0] * n + X[:, 1] * c - hd[5], X[:, 2] + hd[6]], 1)
	def local(s, W, hd):
		c, n = np.cos(hd[7]), np.sin(hd[7])
		d = W - np.array([hd[4], -hd[5], hd[6]])
		return np.stack([d[:, 0] * c - d[:, 1] * n, d[:, 0] * n + d[:, 1] * c, d[:, 2]], 1)
	def run(s, heads, bones, settle=50, only=None, dt=1 / 60):
		"""The cloth at each frame (his frame, feet), settled on the first."""
		out = {k: np.zeros((len(heads), G.n, 3), np.float32) for k, G in s.g.items()}
		bodies = []
		st = {}
		prev = None; pprev = None; m = s.m; hz = s.hu
		seq = [0] * settle + list(range(len(heads)))
		for k, f in enumerate(seq):
			o, q = s.posed(bones[f])
			PB = bones[f]; c_, n_ = np.cos(heads[f][7]), np.sin(heads[f][7])
			P0_ = PB[0, 2:5] + 0; R0 = m.RF[0]; hp = P0_ + PB[0, 5:8] * ((hz - R0[2]) * s.H); ph = s.world(hp[None], heads[f])[0]
			a_ = PB[0, 5:8]; pn = np.array([a_[0] * c_ + a_[1] * n_, -a_[0] * n_ + a_[1] * c_, a_[2]])
			W = s.world(o, heads[f]); N = normals(W, s.skinT)
			for name, G in s.g.items():
				if name not in st:
					x = W[G.gi].copy(); st[name] = [x, np.zeros_like(x), W[G.gi[G.pin]].copy()]
				x, v, pt = st[name]
				pt1 = W[G.gi[G.pin]]
				ci = np.zeros((G.n, 3), np.int64); cw = np.zeros((G.n, 3))
				near3(x, G.cand, G.cs, W if prev is None else prev, N, ci, cw)
				step(x, v, G.im, G.E, G.L, s.o["aE"], s.o["aCs"] if name == "shorts" else s.o["aC"], G.B, G.BL, s.o["aBs"] if name == "shorts" else s.o["aB"], G.pin, G.pw, pt, pt1, W if prev is None else prev, W, N, ci, cw, G.clear, s.o["mu"], dt, s.o["sub"], s.o["drag"] if k >= settle else 8.0, None, G.T, G.ls, G.li, s.o['laps'] if name == 'shorts' else s.o['lap'], G.shelf, pn, ph if prev is None else pprev, ph, normals(x, G.T), G.lh)
				st[name][2] = pt1.copy()
				if k >= settle: out[name][k - settle] = s.local(x, heads[f])
			prev = W; pprev = ph
			if k >= settle: bodies.append(o)
		return out, bodies

def B64(B, name):
	import re, base64
	t = open(DATA).read()
	return np.frombuffer(base64.b64decode(re.search(name + r':\s*"([^"]*)"', t).group(1)), np.int16).reshape(-1, 3) * B.STEP

def smoother(G, keep, its=2, lam=0.5, mu=-0.52):
	"""Taubin smoothing of a garment's points; keep = share each stays put."""
	import scipy.sparse as sp
	i = np.concatenate([G.E[:, 0], G.E[:, 1]]); k = np.concatenate([G.E[:, 1], G.E[:, 0]])
	# (A rim is smoothed along itself.)
	rimp = np.zeros(G.n, bool); rimp[G.E[G.rim]] = True
	re = set(map(tuple, G.E[G.rim]))
	ok = np.array([not rimp[a] or (min(a, b), max(a, b)) in re for a, b in zip(i, k)])
	A = sp.csr_matrix((np.ones(ok.sum()), (i[ok], k[ok])), (G.n, G.n)); D = sp.diags(1 / np.maximum(np.asarray(A.sum(1)).ravel(), 1))
	L = D @ A - sp.eye(G.n); L = sp.diags(1 - keep) @ L
	M = sp.eye(G.n)
	for _ in range(its): M = (sp.eye(G.n) + mu * L) @ (sp.eye(G.n) + lam * L) @ M
	return sp.csr_matrix(M)
